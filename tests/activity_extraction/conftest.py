import pandas as pd
import pytest

from vdl_tools.shared_tools.activity_extraction import pipeline
from vdl_tools.shared_tools.activity_extraction.general import GeneralActivityProfile
from vdl_tools.shared_tools.activity_extraction.pipeline import extract_frame


@pytest.fixture(autouse=True)
def offline_config(tmp_path, monkeypatch):
    config = tmp_path / "offline.ini"
    config.write_text(
        "[postgres]\nhost=localhost\nport=1\nuser=offline\npassword=offline\ndatabase=offline\n"
    )
    monkeypatch.setenv("VDL_GLOBAL_CONFIG_PATH", str(config))


@pytest.fixture
def use_extraction(monkeypatch):
    """Answer extraction requests with ``fake(given_ids_texts, prompt, **kw) -> {uid: profile}``."""
    return lambda fake: monkeypatch.setattr(pipeline, "run_extraction_prompt", fake)


def profile(activities=2):
    return GeneralActivityProfile(
        summary="A solar organization installs panels and trains installers.",
        activities=[
            {
                "activity": f"solar work {i}",
                "what_happens": "Installs rooftop solar panels.",
                "who_carries_it_out": "Own crews",
                "aim": "Clean energy",
                "sector": "electricity",
                "methods": "rooftop solar",
                "geography": "not stated",
                "evidence": "Installs rooftop solar panels",
                "certainty": "high",
                "prominence": "core" if i == 0 else "minor",
                "recurrence": "ongoing",
            }
            for i in range(activities)
        ],
        geographic_orientation_evidence="not stated",
        site_matches_organization="yes",
        site_match_evidence="The organization runs this site.",
        coverage="adequate",
    )


@pytest.fixture
def organizations():
    return pd.DataFrame(
        [
            {"id": "1", "Organization": "Solar", "Website": "https://solar.example", "Sector": "CB"},
            {"id": "2", "Organization": "Missing", "Website": None, "Sector": "CB"},
            {"id": "3", "Organization": "Failed", "Website": "https://failed.example", "Sector": "CB"},
            {"id": "4", "Organization": "Empty", "Website": "https://empty.example", "Sector": "CB"},
        ]
    )


COLUMNS = {"id_col": "id", "name_col": "Organization"}


def website_texts(organizations):
    """Fixture website text keyed by organization ID, for every organization with a URL."""
    return {
        uid: "URL: " + url + "/\nTEXT: Our own crews install rooftop solar panels on homes. We also train solar installers."
        for uid, url in zip(organizations.id, organizations.Website, strict=True)
        if url
    }


@pytest.fixture
def extraction(organizations, use_extraction):
    use_extraction(lambda *a, **kw: {"1": profile(), "4": profile(0)})
    return extract_frame(
        organizations,
        run_id="fixture",
        **COLUMNS,
        url_col="Website",
        website_texts=website_texts(organizations),
    )
