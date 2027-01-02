"""Extracting new organizations: which text each sends, the second pass, and what is saved (no calls, no database)."""

import json
from contextlib import nullcontext

import pandas as pd
import pytest

from vdl_tools.shared_tools.activity_extraction.pipeline import ExtractionResult, build_result
from vdl_tools.shared_tools.taxonomy_mapping.engine import extraction
from vdl_tools.shared_tools.taxonomy_mapping.engine.inputs import FALLBACK, build_inputs, read_extraction

SITE_TEXTS = {"solar.org": "SITE solar", "empty.org": "SITE empty", "other.org": "SITE other", "gone.org": "SITE gone"}


def filled_in(model, **values):
    """A value for every field of an answer: the one given, else its first allowed choice, else "not stated"."""
    row = {}
    for name, field in model.model_fields.items():
        choices = getattr(field.annotation, "__args__", None) or ["not stated"]
        row[name] = values.get(name, choices[0])
    return row


def answer(activities=(), site_matches="yes"):
    """A model answer with these activities."""
    lines = [filled_in(extraction.PROMPT.activity_model, activity=activity) for activity in activities]
    return json.dumps(filled_in(extraction.PROMPT.response_model, activities=lines,
                                site_matches_organization=site_matches))


def new_organizations(rows):
    """Organizations from {uid: (website, description)}."""
    return pd.DataFrame([{"uid": uid, "Organization": uid.title(), "Website": site, "Description": description}
                         for uid, (site, description) in rows.items()])


@pytest.fixture
def earlier_extraction(tmp_path):
    """The folder of an extraction made with the same prompt, with nothing in it."""
    folder = tmp_path / "earlier_extraction"
    build_result([], [], {}, {}, run_id="earlier", prompt=extraction.PROMPT).save(folder)
    pd.DataFrame(columns=["uid", "source", "Website"], dtype=str).to_parquet(folder / "texts_sent.parquet")
    return str(folder)


@pytest.fixture
def extract(monkeypatch, tmp_path, earlier_extraction, fake_cache):
    """Run the step on {uid: (website, description)}, with ``stored`` = {request id: (text, answer)}; ``first``
    starts from no extraction."""
    def run(rows, stored, first=False, **kwargs):
        monkeypatch.setattr(extraction, "stored_website_texts",
                            lambda sites, prompt: {s: SITE_TEXTS[s] for s in sites if s in SITE_TEXTS})
        monkeypatch.setattr(extraction, "open_session", nullcontext)
        stored = {request_id: (f"ORGANIZATION: {request_id.split('#')[0].title()}\n\n{text}", reply)
                  for request_id, (text, reply) in stored.items()}
        monkeypatch.setattr(extraction, "extraction_cache", lambda session: fake_cache(stored))
        earlier = (None, None) if first else (earlier_extraction, read_extraction(earlier_extraction))
        return extraction.extract_new_organizations(new_organizations(rows), *earlier, tmp_path / "new", **kwargs)

    return run


def test_a_website_without_lines_of_work_is_replaced_by_the_description(extract, tmp_path):
    rows = {"solar": ("solar.org", "Sells panels"), "empty": ("empty.org", "Plants oaks"),
            "other": ("other.org", "Grows rice"), "nosite": (None, "Fixes boats"), "nothing": (None, None)}
    summary = extract(rows, {
        "solar": ("SITE solar", answer(["Sells solar"])),
        "empty": ("SITE empty", answer()),
        "other": ("SITE other", answer(["Runs a casino"], site_matches="no")),
        "nosite": ("URL: unknown\nTEXT: Fixes boats", answer(["Fixes boats"])),
        # the second text has its own id, so the website's answer stays in the cache
        "empty#description": ("URL: empty.org\nTEXT: Plants oaks", answer(["Plants oaks"])),
        "other#description": ("URL: other.org\nTEXT: Grows rice", answer(["Grows rice"]))})
    assert summary["text_sent"] == {"website": 3, "description": 1, "none": 1}
    assert summary["description_fallback"] == 2
    assert summary["answers_from"] == {"cache": 6, "new calls": 0, "not answered": 0}

    ext_orgs, lines, sent = read_extraction(str(tmp_path / "new/extraction"))
    assert ext_orgs["text_source"].value_counts().to_dict() == {"website or description": 4, FALLBACK: 2}
    # an organization with nothing to send is listed, so the run doesn't try it again
    assert sent.set_index("uid").loc["nothing", "source"] == "none"

    # and the mapping's inputs read it as they read a published extraction
    pool = new_organizations(rows).assign(**{"Org Type": "x", "Funding": 1.0})
    orgs, units = build_inputs(pool, ext_orgs, lines, sent)
    texts = units[units["unit_kind"] == "line of work"].set_index("activity_id")["activity"].to_dict()
    assert texts == {"solar#d1": "Sells solar", "empty#f1": "Plants oaks", "other#f1": "Grows rice",
                     "nosite#d1": "Fixes boats"}
    assert orgs.set_index("uid").loc["nothing", ["text_status", "first_text"]].tolist() == ["no text sent", "none"]


def test_a_first_extraction_starts_from_none(extract, tmp_path):
    summary = extract({"solar": ("solar.org", "Sells panels"), "nosite": (None, "Fixes boats")},
                      {"solar": ("SITE solar", answer(["Sells solar"])),
                       "nosite": ("URL: unknown\nTEXT: Fixes boats", answer(["Fixes boats"]))}, first=True)
    assert summary["added_to"] is None
    ext_orgs, lines, sent = read_extraction(str(tmp_path / "new/extraction"))
    assert sorted(ext_orgs["uid"]) == sorted(sent["uid"]) == ["nosite", "solar"]
    assert sorted(lines["activity"]) == ["Fixes boats", "Sells solar"]


def test_a_first_extraction_without_lines_of_work_is_saved(extract, tmp_path):
    extract({"oaks": (None, "Plants oaks")}, {"oaks": ("URL: unknown\nTEXT: Plants oaks", answer())}, first=True)
    ext_orgs, lines, _ = read_extraction(str(tmp_path / "new/extraction"))
    assert ext_orgs["n_activities"].tolist() == [0]
    assert lines.empty


def test_nothing_is_called_or_saved_without_approval(extract, tmp_path, capsys):
    rows = {"solar": ("solar.org", "Sells panels")}
    assert extract(rows, {}) is None
    assert "1 to call" in capsys.readouterr().out
    with pytest.raises(ValueError, match="no approved cap"):
        extract(rows, {}, run=True)
    assert not (tmp_path / "new/extraction").exists()


def test_an_excluded_website_is_not_read(extract, tmp_path):
    exclusions = tmp_path / "exclusions.csv"
    exclusions.write_text("uid,website_usable\nsolar,False\n")
    summary = extract({"solar": ("solar.org", "Sells panels")},
                      {"solar": ("URL: solar.org\nTEXT: Sells panels", answer(["Sells panels"]))},
                      website_exclusions=exclusions)
    assert summary["text_sent"] == {"description": 1}


def test_an_extraction_made_with_another_prompt_is_not_added_to(tmp_path):
    empty = pd.DataFrame({"uid": ["a"]})
    lineage = build_result([], [], {}, {}, run_id="x", prompt=extraction.PROMPT).lineage
    ExtractionResult(empty, empty, lineage | {"prompt_sha256": "older"}).save(tmp_path / "older")
    with pytest.raises(ValueError, match="another prompt_sha256"):
        extraction.stop_if_other_prompt(str(tmp_path / "older"))
