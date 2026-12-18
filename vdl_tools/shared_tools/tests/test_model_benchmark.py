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
