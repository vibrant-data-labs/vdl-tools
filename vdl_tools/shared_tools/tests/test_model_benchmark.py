"""The model benchmark feeds each org's stored combined text as the summarizer gets it."""

import pandas as pd

from vdl_tools.shared_tools.web_summarization import model_benchmark as mb


def test_stored_combined_text_goes_in_as_is_and_csv_pages_are_packed():
    combined = "## Mission\nWe restore wetlands across the Gulf Coast. " * 5
    pages = pd.DataFrame([
        {"source": "https://v2.org", "subpath": "/", "text": combined, "type": "combined", "n_pages": 4},
        {"source": "https://csv.org", "subpath": "/", "text": "<p>" + "Home of a solar co-op serving rural members. " * 30 + "</p>", "type": "home"},
        {"source": "https://csv.org", "subpath": "/about", "text": "<p>" + "Founded in 2010 by members of the valley. " * 30 + "</p>", "type": "about"},
    ])

    inputs = {i["source"]: i for i in mb.build_inputs(pages, max_input_tokens=10_000)}

    assert inputs["https://v2.org"]["text"] == combined
    assert inputs["https://v2.org"]["n_pages"] == 4
    assert inputs["https://csv.org"]["n_pages"] == 2
    assert "Founded in 2010" in inputs["https://csv.org"]["text"]


def _rejudge_setup(tmp_path, monkeypatch, saved_tokens):
    """A saved results CSV for two orgs, and today's stored text for both."""
    texts = {"https://a.org": "Alpha restores wetlands. " * 20, "https://b.org": "Beta builds solar. " * 20}
    monkeypatch.setattr(mb, "load_pages_for_sources", lambda sources: pd.DataFrame([
        {"source": s, "subpath": "/", "text": texts[s], "type": "combined", "n_pages": 3} for s in sources
    ]))
    saved = pd.DataFrame([
        {"model": "m", "source": s, "summary": "x", "full_tokens": saved_tokens.get(s, mb.count_tokens(texts[s]))}
        for s in texts
    ])
    path = tmp_path / "results.csv"
    saved.to_csv(path, index=False)
    return str(path)


def test_rejudge_drops_orgs_whose_source_text_changed(tmp_path, monkeypatch):
    path = _rejudge_setup(tmp_path, monkeypatch, {"https://b.org": 5})
    summaries, inputs, _ = mb.load_for_rejudge(path, 10_000)
    assert [i["source"] for i in inputs] == ["https://a.org"]
    assert summaries["source"].tolist() == ["https://a.org"]


def test_rejudge_stops_when_every_org_changed_unless_allowed(tmp_path, monkeypatch):
    import pytest

    path = _rejudge_setup(tmp_path, monkeypatch, {"https://a.org": 5, "https://b.org": 5})
    with pytest.raises(SystemExit, match="allow-source-drift"):
        mb.load_for_rejudge(path, 10_000)
    _, inputs, _ = mb.load_for_rejudge(path, 10_000, allow_source_drift=True)
    assert len(inputs) == 2
