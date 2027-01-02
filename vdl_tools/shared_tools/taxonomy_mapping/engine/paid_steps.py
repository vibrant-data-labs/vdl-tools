"""
Quote, cap and spending record for every paid step
==================================================

Extraction, the Jev passes, the labeller and the checker all pay per call. Each of them hands its
calls to ``run_paid_step``, which:

1. looks every request up in the prompt cache, and quotes only what is not answered yet;
2. stops there unless given ``run=True`` (when nothing is left to pay for, it returns the answers). A step
   under $1 needs neither ``run=True`` nor an approved cap: it runs at once, with a cap of $1;
3. stops before any call if earlier spending plus the quote is above the approved cap;
4. makes the calls in batches, and stops before a batch that would take the real cost past the cap;
5. lists what still has no answer, and writes ``paid_<step>.json`` in the run's folder.

**What counts as spent.** The first try writes its start time in the record. Answers saved in the
cache since then were paid for by this step, so a restart counts them, even after a crash. Give each
run its own folder: an old record would count its spending toward the new run's cap.

**What it can't see.** A failed call is counted as free, because the cache keeps no token counts for it.
So is a batch lost to a crash before it was saved. Compare large runs with the provider's own bill.

This file makes no calls when opened and run; the scripts of each step import it.
"""

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

# List prices in dollars per million tokens. Re-check before a large run.
PRICES = {
    # Vercel gateway, read 2026-11-14 and 15 (https://ai-gateway.vercel.sh/v1/models)
    "anthropic/claude-opus-5.5": {"input": 4.00, "output": 20.00, "cache_read": 0.20, "cache_write": 5.00},
    "anthropic/claude-sonnet-5.5": {"input": 2.00, "output": 10.00, "cache_read": 0.10, "cache_write": 2.50},
    # prompts under 100,000 tokens only
    "anthropic/claude-haiku-5.5": {"input": 0.10, "output": 0.50, "cache_read": 0.01, "cache_write": 0.125},
    "openai/gpt-5.6-sol": {"input": 4.00, "output": 20.00, "cache_read": 0.40, "cache_write": 5.00},
    # Baseten, re-checked 2026-12-13
    "deepseek-ai/DeepSeek-V4.1-Flash-1017": {"input": 0.30, "output": 1.20, "cache_read": 0.007, "cache_write": 0.30},
    # Jev charges for input only, December 2026
    "typesafe-ai/jev": {"input": 0.042, "output": 0.0, "cache_read": 0.042, "cache_write": 0.042},
}

# A request is tried once per run, until it has failed this many times in all. The cache's own default
# of 1 never retries: in December 2026 a restart silently skipped 7,357 of 7,558 missing calls.
MAX_ERRORS = 3

# Requests per batch. The real cost is checked against the cap between batches.
BATCH_SIZE = 200

# A step that costs less than this in all runs without approval (Eric, 2026-12-26)
SMALL_STEP_USD = 1.00

# Asks the Vercel gateway to use Claude's prompt cache, so the instructions cost less after the first call.
# It is part of the cache's key, like every option of a call.
GATEWAY_CACHING = {"providerOptions": {"gateway": {"caching": "auto"}}}

# For the quotes: characters per token for Claude
CHARS_PER_TOKEN = 3.0

# Requests per cache lookup, so one database query never holds a whole run's texts.
LOOKUP_SIZE = 5000


@dataclass
class RequestGroup:
    """Requests that share one prompt cache. Most steps have one group; the deep pass has one per parent."""

    cache: Any                        # a PromptResponseCacheSQL, or one of its subclasses
    requests: list[tuple[str, str]]   # (given_id, text); each given_id once
    quoted_usd: dict[str, float]      # given_id -> what its call is expected to cost
    call_kwargs: dict = field(default_factory=dict)   # e.g. reasoning, max_output_tokens


# ---------------------------------------------------------------------------
# Tokens and dollars
# ---------------------------------------------------------------------------

def token_cost(price: dict, plain_input: float = 0, output: float = 0,
               cache_read: float = 0, cache_write: float = 0) -> float:
    """Dollars for these token counts at ``price`` (one entry of ``PRICES``)."""
    return (plain_input * price["input"] + output * price["output"]
            + cache_read * price["cache_read"] + cache_write * price["cache_write"]) / 1e6


def quote_claude_calls(requests: dict[str, str], instructions: str, output_tokens: dict[str, float],
                       price: dict) -> dict[str, float]:
    """
    What each call to a Claude model is expected to cost, when all of them start with the same instructions.

    The first call writes the instructions to the model's prompt cache and the others read them. The
    gateway writes every request to it as well, so the requests are priced as cache writes.

    Parameters:
        requests: {request id: text}, without the instructions.
        instructions: The fixed first part of every call.
        output_tokens: {request id: the output tokens expected}.
        price: The model's entry in PRICES.
    """
    fixed = len(instructions) / CHARS_PER_TOKEN
    dollars = {request_id: token_cost(price, cache_read=fixed, cache_write=len(text) / CHARS_PER_TOKEN,
                                      output=output_tokens[request_id])
               for request_id, text in requests.items()}
    if requests:
        first = next(iter(requests))
        dollars[first] += token_cost(price, cache_write=fixed) - token_cost(price, cache_read=fixed)
    return dollars


def usage_row(given_id: str, response_full: Any, price: dict) -> dict:
    """Tokens and dollars of one stored response. ``has_usage`` is False if it holds no token counts."""
    full = json.loads(response_full) if isinstance(response_full, str) else (response_full or {})
    usage = full.get("usage") or {}
    details = usage.get("input_tokens_details") or {}
    cache_read = details.get("cached_tokens") or 0
    cache_write = details.get("cache_write_tokens") or 0
    # input_tokens includes the tokens read from and written to the model's prompt cache
    plain_input = (usage.get("input_tokens") or 0) - cache_read - cache_write
    output = usage.get("output_tokens") or 0
    return {"given_id": given_id, "plain_input_tokens": plain_input, "cache_read_tokens": cache_read,
            "cache_write_tokens": cache_write, "output_tokens": output, "has_usage": bool(usage),
            "cost_usd": token_cost(price, plain_input, output, cache_read, cache_write)}


# ---------------------------------------------------------------------------
# What is already answered, and what it cost
# ---------------------------------------------------------------------------

def open_session():
    """A session on the prompt cache's database, for a ``with`` block."""
    # imported here because the database module needs config.ini, which the test runner doesn't have
    from vdl_tools.shared_tools.database_cache.database_utils import get_session
    return get_session()


def claude_cache(session, instructions: str, model: str, name: str):
    """The prompt cache for these instructions and this Claude model. The name is only a label."""
    from vdl_tools.shared_tools.openai.prompt_response_cache_sql import PromptResponseCacheSQL
    return PromptResponseCacheSQL(session, prompt_str=instructions, model=model, prompt_name=name,
                                  api_backend="vercel", filter_by_model=True)


def needed_fields(response: dict) -> dict:
    """What a step uses of a stored response. A full pass has 87,355 of them, too big to keep whole."""
    full = response["response_full"]
    full = json.loads(full) if isinstance(full, str) else (full or {})
    return {"response_text": response["response_text"], "response_full": {"usage": full.get("usage")},
            "date_added": response["date_added"], "date_updated": response["date_updated"]}


def look_up(group: RequestGroup) -> tuple[dict[str, dict], dict[str, int]]:
    """
    Read a group's stored answers, without making any call.

    Returns:
        answers: given_id -> the stored response (needed_fields), for the same text only.
        n_errors: given_id -> how many times it has failed, for requests with no answer.
    """
    text_of = dict(group.requests)
    if len(text_of) != len(group.requests):
        # the cache keeps one answer per given_id, so the second would replace the first
        raise ValueError("A given_id appears twice in one group. No calls made.")

    answers, n_errors = {}, {}
    for start in range(0, len(group.requests), LOOKUP_SIZE):
        part = group.requests[start:start + LOOKUP_SIZE]
        rows, unanswered = group.cache.get_prompt_response_obj_bulk(part, request_kwargs=group.call_kwargs)
        for row in rows:
            # the lookup matches on text, so it can also return another id that has the same text
            if text_of.get(row.given_id) == row.input_text:
                answers[row.given_id] = needed_fields(row.to_dict())
        for (given_id, _), errors in unanswered.items():
            n_errors[given_id] = errors or 0
    return answers, n_errors


def spent_since(answers: dict[str, dict], started_at: datetime, price: dict) -> float:
    """Dollars of the stored answers that were saved at or after ``started_at`` (UTC, no time zone)."""
    total = 0.0
    for given_id, response in answers.items():
        saved_at = response["date_updated"] or response["date_added"]
        if saved_at >= started_at:
            total += usage_row(given_id, response["response_full"], price)["cost_usd"]
    return total


# ---------------------------------------------------------------------------
# The cap
# ---------------------------------------------------------------------------

def is_small(quote_usd: float, spent_usd: float, cap_usd: float | None) -> bool:
    """Whether a step may run without approval: no cap was given, and it costs less than SMALL_STEP_USD in all."""
    return cap_usd is None and spent_usd + quote_usd < SMALL_STEP_USD


def stop_unless_approved(step: str, quote_usd: float, spent_usd: float, cap_usd: float | None,
                         margin: float) -> None:
    """Stop unless a cap is approved, and what was spent plus the quote (times ``margin``) fits it."""
    if cap_usd is None:
        raise ValueError(f"{step} (quote ${quote_usd:,.2f}) has no approved cap. No calls made.")
    needed = spent_usd + quote_usd * margin
    if needed > cap_usd:
        raise ValueError(f"{step}: ${spent_usd:,.2f} already spent, plus the quote of ${quote_usd:,.2f} x{margin}, "
                         f"is ${needed:,.2f}. That is above the approved ${cap_usd:,.2f}. No calls made.")


# ---------------------------------------------------------------------------
# The paid step
# ---------------------------------------------------------------------------

def stop_if_unfinished(step: str, not_answered: pd.DataFrame) -> None:
    """Stop when requests failed that another try could still answer."""
    n_again = int((not_answered["n_errors"] < MAX_ERRORS).sum())
    if n_again:
        raise RuntimeError(f"{step}: {n_again:,} requests failed. Run again to retry them; answers so far are kept.")


def make_batches(to_call: list[tuple[str, str]], batch_size: int, warm_up: bool) -> list[list[tuple[str, str]]]:
    """Split requests into batches. With ``warm_up``, the first two go one at a time."""
    singles = [[request] for request in to_call[:2]] if warm_up else []
    rest = to_call[len(singles):]
    return singles + [rest[i:i + batch_size] for i in range(0, len(rest), batch_size)]


def run_paid_step(step: str, groups: list[RequestGroup], price: dict, cap_usd: float | None, folder: Path,
                  run: bool = False, margin: float = 1.5, max_workers: int = 8, batch_size: int = BATCH_SIZE,
                  warm_up: bool = False) -> dict | None:
    """
    Quote a paid step; with ``run``, make its calls inside the approved cap and record the spending.

    Parameters:
        step: Short name, used in messages and in the record's file name (paid_<step>.json).
        groups: The step's requests, one RequestGroup per prompt cache. The cap covers all of them.
        price: The model's entry in PRICES.
        cap_usd: The most this step may cost over all its tries, as approved. None means not approved: only a
            step under SMALL_STEP_USD runs. With a cap, ``run`` decides, so a cap of 0 only quotes.
        folder: This run's own folder, where the record is written.
        run: False prints the quote and makes no calls, except for a small step without a cap.
        margin: The quote times this must fit the cap.
        max_workers: Calls in flight at once.
        batch_size: Calls between two checks of the real cost.
        warm_up: True for models that charge less for a repeated first part (Claude, through the gateway).
            The first two calls of a group then go one at a time, and the step stops if the second one
            read nothing from the model's prompt cache, since every later call would pay full price.

    Returns:
        None if it only quoted. Otherwise a dict with:
        "answers": one dict per group, given_id -> response (needed_fields);
        "failed": DataFrame of the requests with no answer (group, given_id, n_errors);
        "n_from_cache" and "n_new": how many answers were stored already, and how many this try paid for;
        "record": what was written to the record file.
    """
    record_file = Path(folder) / f"paid_{step}.json"
    record = json.loads(record_file.read_text()) if record_file.exists() else {"step": step, "tries": []}

    # 1. what is already answered, what is left to call, and what has failed too often to try again
    answers, n_errors, to_call = [], [], []
    for group in groups:
        found, errors = look_up(group)
        answers.append(found)
        n_errors.append(errors)
        to_call.append([(g, t) for g, t in group.requests if g not in found and errors.get(g, 0) < MAX_ERRORS])
    n_requests = sum(len(group.requests) for group in groups)
    n_found = sum(len(found) for found in answers)
    n_to_call = sum(len(requests) for requests in to_call)
    n_given_up = n_requests - n_found - n_to_call
    quote_usd = float(sum(group.quoted_usd[g] for group, requests in zip(groups, to_call) for g, _ in requests))

    # what earlier tries of this step spent: read from the cache (right after a crash), or the last figure
    # in the record if that is higher (right if the list of requests has changed since)
    spent_usd = 0.0
    if record["tries"]:
        started_at = datetime.fromisoformat(record["tries"][0]["started_at"])
        in_cache = sum(spent_since(found, started_at, price) for found in answers)
        spent_usd = max(in_cache, record["spent_usd"])

    # a small step needs no approval; its quote needs no margin, because the calls stop at the cap
    if n_to_call and is_small(quote_usd, spent_usd, cap_usd):
        print(f"\n{step}: under ${SMALL_STEP_USD:,.2f}, so it runs without approval")
        run, cap_usd, margin = True, SMALL_STEP_USD, 1.0

    cap_text = "not approved" if cap_usd is None else f"${cap_usd:,.2f}"
    print(f"\n{step}: {n_requests:,} requests, {n_found:,} already answered, {n_to_call:,} to call"
          + (f", {n_given_up:,} failed {MAX_ERRORS} times and not tried again" if n_given_up else ""))
    print(f"  quote about ${quote_usd:,.2f} (x{margin} = ${quote_usd * margin:,.2f}); "
          f"earlier tries spent ${spent_usd:,.2f}; cap: {cap_text}")

    # 2. and 3. stop here without approval to pay
    if n_to_call and not run:
        first_ids = [g for requests in to_call for g, _ in requests][:5]
        print("  Not answered yet, first ones: " + ", ".join(first_ids))
        print("  No calls made. Add --run to the Parameters to make them (needs an approved cap).")
        return None
    if n_to_call:
        stop_unless_approved(step, quote_usd, spent_usd, cap_usd, margin)

    # the record is written before the first call, so a crash can't lose the start time
    # (UTC without a time zone, like the cache's own dates)
    this_try = {"started_at": datetime.now(timezone.utc).replace(tzinfo=None).isoformat(),
                "quote_usd": quote_usd, "cap_usd": cap_usd, "n_new_answers": 0, "spent_usd": 0.0}
    if n_to_call:
        record["tries"].append(this_try)

    def write_record() -> None:
        """Bring the record up to date and save it."""
        n_answered = sum(len(found) for found in answers)
        record.update({"n_requests": n_requests, "n_answered": n_answered, "n_not_answered": n_requests - n_answered,
                       "cap_usd": cap_usd, "spent_usd": spent_usd})
        record_file.parent.mkdir(parents=True, exist_ok=True)
        record_file.write_text(json.dumps(record, indent=2))

    write_record()

    # 4. the calls, batch by batch
    n_called = 0
    quoted_so_far = 0.0       # what the quote said the answered calls would cost
    n_without_usage = 0
    for i, group in enumerate(groups):
        previous_answered = False
        for b, batch in enumerate(make_batches(to_call[i], batch_size, warm_up)):
            # price the batch at the quote, or higher if the calls so far cost more than quoted
            batch_quote = sum(group.quoted_usd[g] for g, _ in batch)
            overrun = max(1.0, this_try["spent_usd"] / quoted_so_far) if quoted_so_far else 1.0
            if spent_usd + batch_quote * overrun > cap_usd:
                raise RuntimeError(f"{step} stopped: ${spent_usd:,.2f} spent, and the next {len(batch)} calls would "
                                   f"pass the ${cap_usd:,.2f} cap. {n_to_call - n_called:,} calls not made. "
                                   "Answers so far are saved.")

            new = group.cache.bulk_get_cache_or_run(batch, max_workers=max_workers, max_errors=MAX_ERRORS,
                                                    n_per_commit=len(batch), **group.call_kwargs)
            n_called += len(batch)
            usage = [usage_row(g, response["response_full"], price) for g, response in new.items()]
            cost = sum(row["cost_usd"] for row in usage)
            n_without_usage += sum(not row["has_usage"] for row in usage)
            quoted_so_far += sum(group.quoted_usd[g] for g in new)
            answers[i].update({given_id: needed_fields(response) for given_id, response in new.items()})
            for given_id, _ in batch:
                if given_id not in new:
                    n_errors[i][given_id] = n_errors[i].get(given_id, 0) + 1
            spent_usd += cost
            this_try["spent_usd"] += cost
            this_try["n_new_answers"] += len(new)
            write_record()
            print(f"  {n_called:,} of {n_to_call:,} calls, ${spent_usd:,.2f} spent", flush=True)

            # a whole batch without an answer means an outage, no credit left, or the Stop button: going on
            # would use up one of the few tries every remaining request has
            if not new and n_called < n_to_call:
                raise RuntimeError(f"{step} stopped: none of the last {len(batch)} calls was answered. "
                                   f"{n_to_call - n_called:,} calls not made. Run again once the cause is fixed.")
            if warm_up and b == 1 and previous_answered and usage and usage[0]["cache_read_tokens"] == 0:
                raise RuntimeError(f"{step} stopped: the second call read nothing from the model's prompt cache, so "
                                   "every call would pay the full input price.")
            previous_answered = bool(new)

    # 5. what still has no answer
    failed = pd.DataFrame([{"group": i, "given_id": g, "n_errors": n_errors[i].get(g, 0)}
                           for i, group in enumerate(groups) for g, _ in group.requests if g not in answers[i]],
                          columns=["group", "given_id", "n_errors"])
    print(f"  done: {n_requests - len(failed):,} of {n_requests:,} answered, ${spent_usd:,.2f} spent in all")
    if len(failed):
        n_again = int((failed["n_errors"] < MAX_ERRORS).sum())
        print(f"  WARNING: {len(failed):,} have no answer; {n_again:,} will be tried again on the next run. "
              "First ones: " + ", ".join(failed["given_id"].head(5)))
    if n_without_usage:
        print(f"  WARNING: {n_without_usage:,} new answers have no token counts, so the spending shown is too low")
    return {"answers": answers, "failed": failed, "n_from_cache": n_found, "n_new": this_try["n_new_answers"],
            "record": record}
