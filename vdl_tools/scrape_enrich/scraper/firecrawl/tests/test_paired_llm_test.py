"""The D3 measures: the numbers the adoption decision rests on come from these helpers."""

import json

import numpy as np
import pandas as pd

from vdl_tools.scrape_enrich.scraper.firecrawl.validation import paired_llm_test as d3


def test_jaccard_treats_two_empty_sets_as_identical():
    assert d3._jaccard([], []) == 1.0
    assert d3._jaccard(["a"], []) == 0.0
    assert d3._jaccard(["a", "b"], ["b", "c"]) == 1 / 3


def test_level_values_parse_from_lists_json_and_pipes():
    assert d3._as_list(["Solar", " Wind ", "Solar"]) == ["Solar", "Wind"]
    assert d3._as_list('["Wind", "Solar"]') == ["Solar", "Wind"]
    assert d3._as_list("Wind|Solar") == ["Solar", "Wind"]
    assert d3._as_list(None) == [] and d3._as_list(float("nan")) == [] and d3._as_list("") == []


def test_membership_needs_relevance_and_the_adaptation_filter():
    assert d3._member(None, {"label": "both"}) is True                       # relevance not re-read
    assert d3._member({"prediction": 0}, {"label": "mitigation"}) is False
    assert d3._member({"prediction": 1}, {"label": "neither"}) is False
    assert d3._member({"prediction": 1}, None) is None


def test_compare_reports_the_paired_difference_and_noise_tail():
    rng = np.random.default_rng(0)
    noise = rng.uniform(0.95, 1.0, 400)
    vendor = noise - 0.05
    df = pd.DataFrame({"v": vendor, "n": noise})
    out = d3._compare(df, "cos", "v", "n", "similarity")
    assert out["n"] == 400
    assert abs(out["diff"] + 0.05) < 1e-9
    assert out["ci_low"] <= out["diff"] <= out["ci_high"]
    assert out["below_noise_p05"] > 0.5      # most vendor values sit below the noise floor's 5th percentile
    flips = pd.DataFrame({"v": [True, False, False, False], "n": [False, False, False, False]})
    out = d3._compare(flips, "flip", "v", "n", "flip")
    assert out["vendor"] == 0.25 and out["noise"] == 0.0 and np.isnan(out["below_noise_p05"])
    sets = pd.DataFrame({"v": [1.0, 0.5, 1.0, 0.0], "n": [1.0, 1.0, 1.0, 0.5]})
    out = d3._compare(sets, "jaccard", "v", "n", "set")
    assert out["changed_vendor"] == 0.5 and out["changed_noise"] == 0.25


def test_order_key_is_stable():
    assert d3._order_key("abc") == d3._order_key("abc") != d3._order_key("abd")


def test_seed_inhouse_chains_copies_only_the_in_house_rows(tmp_path):
    src, dst = tmp_path / "d3", tmp_path / "rerun"
    src.mkdir()
    dst.mkdir()
    rows = [{"chain": "firecrawl", "org_id": "a"}, {"chain": "inhouse", "org_id": "a"},
            {"chain": "inhouse_rerun", "org_id": "a"}]
    emb = [{"chain": "ws:firecrawl", "org_id": "a"}, {"chain": "ws:inhouse", "org_id": "a"}]
    (src / "ws.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    (src / "emb.jsonl").write_text("\n".join(json.dumps(r) for r in emb) + "\n")
    (src / "judge.jsonl").write_text(json.dumps({"chain": "pair", "org_id": "a"}) + "\n")

    d3.seed_inhouse_chains(src, dst)

    assert [json.loads(x)["chain"] for x in (dst / "ws.jsonl").read_text().splitlines()] == ["inhouse", "inhouse_rerun"]
    assert [json.loads(x)["chain"] for x in (dst / "emb.jsonl").read_text().splitlines()] == ["ws:inhouse"]
    assert not (dst / "judge.jsonl").exists()


def test_seeding_fills_in_a_run_started_without_it(tmp_path):
    src, dst = tmp_path / "d3", tmp_path / "rerun"
    src.mkdir()
    dst.mkdir()
    (src / "ws.jsonl").write_text(json.dumps({"chain": "inhouse", "org_id": "a"}) + "\n"
                                  + json.dumps({"chain": "inhouse", "org_id": "b"}) + "\n")
    (dst / "ws.jsonl").write_text(json.dumps({"chain": "firecrawl", "org_id": "a"}) + "\n"
                                  + json.dumps({"chain": "inhouse", "org_id": "b", "kept": True}) + "\n")

    d3.seed_inhouse_chains(src, dst)

    rows = [json.loads(x) for x in (dst / "ws.jsonl").read_text().splitlines()]
    assert [(r["chain"], r["org_id"]) for r in rows] == [("firecrawl", "a"), ("inhouse", "b"), ("inhouse", "a")]
    assert rows[1].get("kept")
