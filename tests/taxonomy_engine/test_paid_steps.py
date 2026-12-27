"""The quote, cap and spending record of a paid step (no calls, no database)."""

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from vdl_tools.shared_tools.taxonomy_mapping.engine import paid_steps
from vdl_tools.shared_tools.taxonomy_mapping.engine.paid_steps import (
    MAX_ERRORS,
    PRICES,
    RequestGroup,
    run_paid_step,
    usage_row,
)

# $1 per million output tokens and nothing else, so a call's cost is easy to read
PRICE = {"input": 0.0, "output": 1.0, "cache_read": 0.0, "cache_write": 0.0}


def now():
    """UTC without a time zone, like the cache's own dates."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


class FakeCache:
    """Stands in for the prompt cache: every call costs ``usd`` and fails if its id is in ``failing``."""

    def __init__(self, usd=1.0, failing=(), cache_read_tokens=0):
        self.usd, self.failing, self.cache_read_tokens = usd, set(failing), cache_read_tokens
        self.rows, self.errors, self.called = {}, {}, []

    def store(self, given_id, text, saved_at):
        usage = {"input_tokens": self.cache_read_tokens, "output_tokens": int(self.usd * 1e6),
                 "input_tokens_details": {"cached_tokens": self.cache_read_tokens}}
        self.rows[given_id] = {"given_id": given_id, "input_text": text, "response_text": "yes",
                               "response_full": {"usage": usage}, "date_added": saved_at, "date_updated": saved_at}

    def get_prompt_response_obj_bulk(self, given_ids_texts, request_kwargs=None):
        texts = {t for _, t in given_ids_texts}
        # like the real lookup: every row with one of these texts, whatever its given_id
        rows = [SimpleNamespace(**row, to_dict=row.copy) for row in self.rows.values() if row["input_text"] in texts]
        found = {(row.given_id, row.input_text) for row in rows}
        return rows, {(g, t): self.errors.get(g, 0) for g, t in given_ids_texts if (g, t) not in found}

    def bulk_get_cache_or_run(self, given_ids_texts, max_errors=1, **kwargs):
        new = {}
        for given_id, text in given_ids_texts:
            if self.errors.get(given_id, 0) >= max_errors:
                continue
            self.called.append(given_id)
            if given_id in self.failing:
                self.errors[given_id] = self.errors.get(given_id, 0) + 1
            else:
                self.store(given_id, text, now())
                new[given_id] = {**self.rows[given_id], "date_added": None, "date_updated": None}
        return new


def group(cache, n, quoted=1.0):
    """``n`` requests named r0, r1, ..., each quoted at ``quoted`` dollars."""
    requests = [(f"r{i}", f"text {i}") for i in range(n)]
    return RequestGroup(cache, requests, {given_id: quoted for given_id, _ in requests})


def step(groups, folder, cap, run=True, **kwargs):
    return run_paid_step("check", groups, PRICE, cap, folder, run=run, **{"margin": 1.0, "batch_size": 2, **kwargs})


def record_in(folder):
    return json.loads((folder / "paid_check.json").read_text())


# ---------------------------------------------------------------------------
# Stopping before any call
# ---------------------------------------------------------------------------

def test_without_run_it_only_quotes(tmp_path, capsys):
    cache = FakeCache()
    assert step([group(cache, 3)], tmp_path, cap=10, run=False) is None
    assert cache.called == []
    assert "quote about $3.00" in capsys.readouterr().out
    assert not (tmp_path / "paid_check.json").exists()


def test_no_call_without_an_approved_cap(tmp_path):
    cache = FakeCache()
    with pytest.raises(ValueError, match="no approved cap"):
        step([group(cache, 3)], tmp_path, cap=None)
    assert cache.called == []


def test_no_call_when_the_quote_with_its_margin_is_above_the_cap(tmp_path):
    cache = FakeCache()
    with pytest.raises(ValueError, match="above the approved"):
        step([group(cache, 3)], tmp_path, cap=4, margin=1.5)
    assert cache.called == []
    # exactly at the cap is allowed
    assert len(step([group(cache, 3)], tmp_path, cap=4.5, margin=1.5)["answers"][0]) == 3


def test_a_repeated_id_is_refused(tmp_path):
    cache = FakeCache()
    repeated = RequestGroup(cache, [("a", "one"), ("a", "two")], {"a": 1.0})
    with pytest.raises(ValueError, match="appears twice"):
        step([repeated], tmp_path, cap=10)
    assert cache.called == []


# ---------------------------------------------------------------------------
# Steps under $1 run without approval
# ---------------------------------------------------------------------------

def test_only_a_step_under_a_dollar_runs_without_approval(tmp_path, monkeypatch):
    monkeypatch.setattr(paid_steps, "SMALL_STEP_USD", 1.0)
    small = FakeCache(usd=0.25)
    result = step([group(small, 3, quoted=0.25)], tmp_path / "small", cap=None, run=False, margin=1.5)
    assert len(result["answers"][0]) == 3 and result["record"]["cap_usd"] == 1

    # exactly $1 is not under $1
    large = FakeCache(usd=0.25)
    assert step([group(large, 4, quoted=0.25)], tmp_path / "large", cap=None, run=False) is None
    with pytest.raises(ValueError, match="no approved cap"):
        step([group(large, 4, quoted=0.25)], tmp_path / "large", cap=None)
    # a cap of 0 keeps a small step from running
    assert step([group(large, 1, quoted=0.25)], tmp_path / "large", cap=0, run=False) is None
    assert large.called == []


def test_a_small_step_stops_at_a_dollar_and_then_needs_approval(tmp_path, monkeypatch):
    monkeypatch.setattr(paid_steps, "SMALL_STEP_USD", 1.0)
    cache = FakeCache(usd=0.4)      # quoted at $0.10 a call, really $0.40
    with pytest.raises(RuntimeError, match="would pass the"):
        step([group(cache, 6, quoted=0.1)], tmp_path, cap=None, run=False)
    assert len(cache.called) == 2
    # what is left is quoted at $0.40, but $0.80 is spent already
    assert step([group(cache, 6, quoted=0.1)], tmp_path, cap=None, run=False) is None
    assert len(cache.called) == 2


# ---------------------------------------------------------------------------
# The cap while the calls run
# ---------------------------------------------------------------------------

def test_stops_mid_run_when_calls_cost_more_than_quoted(tmp_path):
    # quoted $1 a call, really $2: ten calls would cost $20 against a cap of $11
    cache = FakeCache(usd=2.0)
    with pytest.raises(RuntimeError, match="would pass the"):
        step([group(cache, 10)], tmp_path, cap=11)
    # two batches cost $8; a third, priced at the real $2 a call, would make $12
    assert len(cache.called) == 4
    record = record_in(tmp_path)
    assert record["spent_usd"] == 8 and record["n_not_answered"] == 6


def test_one_cap_covers_every_group(tmp_path):
    first, second = FakeCache(usd=2.0), FakeCache(usd=2.0)
    with pytest.raises(RuntimeError, match="would pass the"):
        step([group(first, 2), group(second, 4)], tmp_path, cap=7)
    assert len(first.called) == 2 and second.called == []


# ---------------------------------------------------------------------------
# Restarts
# ---------------------------------------------------------------------------

def test_a_restart_counts_what_earlier_tries_spent(tmp_path):
    cache = FakeCache(failing=["r2", "r3"])
    first = step([group(cache, 4)], tmp_path, cap=4)
    assert first["record"]["spent_usd"] == 2 and len(first["failed"]) == 2

    # the two calls left are quoted at $2: with the $2 spent, that is above $3.50 though $2 alone is not
    cache.failing = set()
    with pytest.raises(ValueError, match=r"\$2.00 already spent"):
        step([group(cache, 4)], tmp_path, cap=3.5)

    second = step([group(cache, 4)], tmp_path, cap=4)
    assert cache.called == ["r0", "r1", "r2", "r3", "r2", "r3"]      # answered calls are not made again
    assert second["record"]["spent_usd"] == 4
    assert [t["spent_usd"] for t in second["record"]["tries"]] == [2, 2]
    assert len(second["failed"]) == 0


def test_a_crash_does_not_lose_spending(tmp_path):
    cache = FakeCache()
    real_call = cache.bulk_get_cache_or_run

    def answers_then_crashes(batch, **kwargs):
        real_call(batch, **kwargs)
        raise ConnectionError("network dropped")

    cache.bulk_get_cache_or_run = answers_then_crashes
    with pytest.raises(ConnectionError):
        step([group(cache, 4)], tmp_path, cap=10)
    assert record_in(tmp_path)["spent_usd"] == 0      # the record never heard of those two answers

    cache.bulk_get_cache_or_run = real_call
    assert step([group(cache, 4)], tmp_path, cap=10)["record"]["spent_usd"] == 4


def test_answers_from_before_this_step_are_free(tmp_path):
    cache = FakeCache()
    cache.store("r0", "text 0", now() - timedelta(days=3))
    result = step([group(cache, 3)], tmp_path, cap=2)      # only two calls to pay for
    assert cache.called == ["r1", "r2"] and result["record"]["spent_usd"] == 2
    # everything is answered now: no --run and no cap needed, and still $2 spent
    again = step([group(cache, 3)], tmp_path, cap=None, run=False)
    assert len(again["answers"][0]) == 3 and again["record"]["spent_usd"] == 2
    assert len(again["record"]["tries"]) == 1


def test_an_answer_to_another_text_is_not_used(tmp_path):
    cache = FakeCache()
    # r0 was answered for the text that r1 sends now
    cache.store("r0", "text 1", now() - timedelta(days=3))
    step([group(cache, 2)], tmp_path, cap=10)
    assert sorted(cache.called) == ["r0", "r1"]


# ---------------------------------------------------------------------------
# Failed calls
# ---------------------------------------------------------------------------

def test_failed_calls_are_listed_and_tried_three_times_in_all(tmp_path, capsys):
    cache = FakeCache(failing=["r1"])
    for run_number in (1, 2, 3):
        result = step([group(cache, 2)], tmp_path, cap=10)
        assert result["failed"][["given_id", "n_errors"]].values.tolist() == [["r1", run_number]]
    assert cache.called.count("r1") == MAX_ERRORS

    capsys.readouterr()
    result = step([group(cache, 2)], tmp_path, cap=10, run=False)      # nothing left to call
    assert cache.called.count("r1") == MAX_ERRORS and list(result["failed"]["given_id"]) == ["r1"]
    out = capsys.readouterr().out
    assert "1 failed 3 times and not tried again" in out and "WARNING: 1 have no answer; 0 will be tried" in out


def test_an_outage_stops_the_step_and_keeps_the_other_tries(tmp_path):
    cache = FakeCache(failing=[f"r{i}" for i in range(6)])
    with pytest.raises(RuntimeError, match="none of the last 2 calls was answered"):
        step([group(cache, 6)], tmp_path, cap=10)
    assert cache.called == ["r0", "r1"]


# ---------------------------------------------------------------------------
# The model's own prompt cache, and reading usage
# ---------------------------------------------------------------------------

def test_warm_up_stops_when_the_second_call_reads_no_prompt_cache(tmp_path):
    cold = FakeCache(cache_read_tokens=0)
    with pytest.raises(RuntimeError, match="read nothing"):
        step([group(cold, 6)], tmp_path / "cold", cap=10, warm_up=True)
    assert cold.called == ["r0", "r1"]

    warm = FakeCache(cache_read_tokens=500)
    assert len(step([group(warm, 6)], tmp_path / "warm", cap=10, warm_up=True)["answers"][0]) == 6


def test_usage_row_prices_each_kind_of_token():
    price = PRICES["anthropic/claude-sonnet-5.5"]
    full = {"usage": {"input_tokens": 6000, "output_tokens": 200,
                      "input_tokens_details": {"cached_tokens": 4000, "cache_write_tokens": 1900}}}
    row = usage_row("a", json.dumps(full), price)
    assert row["plain_input_tokens"] == 100
    # 100 x $2 + 200 x $10 + 4,000 x $0.10 + 1,900 x $2.50, per million
    assert row["cost_usd"] == pytest.approx((200 + 2000 + 400 + 4750) / 1e6)
    assert not usage_row("a", {}, price)["has_usage"]
