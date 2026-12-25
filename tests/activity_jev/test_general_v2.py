"""The v2 extraction prompt: built from v1, with the new per-activity fields."""

import re

from vdl_tools.shared_tools.activity_extraction.general import (
    GENERAL_EXTRACTION_PROMPT,
    GENERAL_EXTRACTION_PROMPT_V2,
    GENERAL_PROMPT_TEXT,
    GENERAL_PROMPT_TEXT_V2,
    GeneralActivityProfileV2,
)
from vdl_tools.shared_tools.activity_extraction.pipeline import extract_frame
from vdl_tools.shared_tools.taxonomy_mapping.activity_jev.activities import (
    STATE_FIELDS_V2,
    build_activity_subjects,
)
from vdl_tools.shared_tools.tools.unique_ids import create_deterministic_sha256

# v1's text is the cache identity of every existing extraction: it must not change.
V1_PROMPT_SHA256 = "949ac68e5ac05f0d82b9256e6a322415cb7cbff2795f808809af0990019892c3"


def test_v1_prompt_text_is_unchanged():
    assert create_deterministic_sha256(GENERAL_PROMPT_TEXT) == V1_PROMPT_SHA256


def test_v2_keeps_v1_text_outside_the_field_list():
    head = GENERAL_PROMPT_TEXT.split("FOR EACH ACTIVITY, REPORT")[0]
    tail = GENERAL_PROMPT_TEXT.split("ALSO REPORT, FOR THE ORGANIZATION AS A WHOLE")[1]
    v2_tail = GENERAL_PROMPT_TEXT_V2.split("ALSO REPORT, FOR THE ORGANIZATION AS A WHOLE")[1]
    assert GENERAL_PROMPT_TEXT_V2.startswith(head)
    # The only change after the field list is the added "not applicable" sentence in RULES
    assert '"not applicable"' in v2_tail
    assert v2_tail.split("- Never assert")[0] == tail.split("- Never assert")[0]
    assert v2_tail.split("- Respond in English.")[1] == tail.split("- Respond in English.")[1]
    assert GENERAL_EXTRACTION_PROMPT_V2.prompt_name != GENERAL_EXTRACTION_PROMPT.prompt_name


def test_v2_field_list_matches_its_schema_in_order():
    # Every numbered field in the prompt ("6. subject —") is a schema field, in schema order
    numbered = re.findall(r"^\d+\. (\w+) —", GENERAL_PROMPT_TEXT_V2, flags=re.MULTILINE)
    assert numbered == list(GENERAL_EXTRACTION_PROMPT_V2.activity_model.model_fields)
    assert "sector" not in numbered


def v2_profile():
    return GeneralActivityProfileV2(
        summary="A battery company.",
        activities=[{
            "activity": "battery manufacturing",
            "what_happens": "Designs and manufactures grid batteries.",
            "subject": "battery storage",
            "specificity": "specific",
            "aim": "Store renewable power",
            "methods": "designs and manufactures",
            "who_carries_it_out": "Own factories",
            "who_it_serves": "utilities",
            "geography": "not stated",
            "evidence": "We build grid batteries",
            "certainty": "high",
            "prominence": "core",
            "recurrence": "ongoing",
        }],
        geographic_orientation_evidence="not stated",
        site_matches_organization="yes",
        site_match_evidence="Name matches.",
        coverage="adequate",
    )


def test_v2_extraction_feeds_subject_into_the_jev_text(use_extraction, organizations):
    use_extraction(lambda inputs, prompt, **kw: {uid: v2_profile() for uid, _ in inputs})
    result = extract_frame(
        organizations.iloc[:1],
        run_id="v2",
        id_col="id",
        name_col="Organization",
        url_col="Website",
        website_texts={"1": "We build grid batteries."},
        prompt=GENERAL_EXTRACTION_PROMPT_V2,
    )
    acts = result.activities
    assert {"subject", "specificity", "who_it_serves"} <= set(acts)
    assert "sector" not in acts
    state = build_activity_subjects(acts, state_fields=STATE_FIELDS_V2).state.iloc[0]
    assert "Subject: battery storage" in state
    assert "Who it serves: utilities" in state
    assert state.endswith("Geography: not stated")
    assert "Specificity" not in state


class _FakeCache:
    """Stands in for InstructorPRC: records how it was built and what it was sent."""

    built, sent = {}, {}

    def __init__(self, **kwargs):
        _FakeCache.built = kwargs

    def bulk_get_parsed(self, given_ids_texts, **kwargs):
        _FakeCache.sent = kwargs
        return {}


def _run_with_fake_cache(monkeypatch, prompt):
    import contextlib

    from vdl_tools.shared_tools.activity_extraction import extraction
    from vdl_tools.shared_tools.database_cache import database_utils
    from vdl_tools.shared_tools.openai import prompt_response_cache_instructor

    monkeypatch.setattr(database_utils, "get_session", lambda: contextlib.nullcontext(None))
    monkeypatch.setattr(prompt_response_cache_instructor, "InstructorPRC", _FakeCache)
    extraction.run_extraction_prompt([("1", "text")], prompt)
    return _FakeCache.built, _FakeCache.sent


def test_openai_prompts_send_the_same_request_as_before(monkeypatch):
    # No backend or output cap is added for OpenAI, so existing cache keys still match
    built, sent = _run_with_fake_cache(monkeypatch, GENERAL_EXTRACTION_PROMPT_V2)
    assert built["api_backend"] == "openai"
    assert set(sent) - {"read_from_cache", "write_to_cache", "n_per_commit", "max_workers", "max_errors"} == {"reasoning"}


def test_deepseek_prompt_goes_to_baseten(monkeypatch):
    from vdl_tools.shared_tools.activity_extraction.general import GENERAL_EXTRACTION_PROMPT_V2_DEEPSEEK

    built, sent = _run_with_fake_cache(monkeypatch, GENERAL_EXTRACTION_PROMPT_V2_DEEPSEEK)
    assert built["api_backend"] == "baseten"
    assert built["model"] == "deepseek-ai/DeepSeek-V4.1-Flash-1017"
    assert sent["max_output_tokens"] == 24_000
    assert "reasoning" not in sent
    # Same prompt text and schema as v2: only the model differs
    assert GENERAL_EXTRACTION_PROMPT_V2_DEEPSEEK.text == GENERAL_EXTRACTION_PROMPT_V2.text
