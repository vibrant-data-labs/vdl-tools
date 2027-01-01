import json
from unittest.mock import MagicMock

import pytest


def test_bulk_get_parsed_validates_rows_and_raises_on_corrupt_cache(offline_config, monkeypatch):
    from pydantic import BaseModel, ValidationError

    from vdl_tools.shared_tools.database_cache.database_models.prompt import Prompt
    from vdl_tools.shared_tools.openai.prompt_response_cache_instructor import InstructorPRC
    from vdl_tools.shared_tools.openai.prompt_response_cache_sql import PromptResponseCacheSQL

    class Answer(BaseModel):
        capital: str

    monkeypatch.setattr(
        PromptResponseCacheSQL,
        "_set_prompt_obj",
        lambda self, **kw: Prompt(prompt_str=kw["prompt_str"]),
    )
    rows = {"fr": {"response_text": json.dumps({"capital": "Paris"})}}
    monkeypatch.setattr(InstructorPRC, "bulk_get_cache_or_run", lambda self, pairs, **kw: rows)
    cache = InstructorPRC(session=MagicMock(), prompt_str="Capital?", response_model=Answer)
    # A failed request ("de") is absent from the result, never invented.
    assert cache.bulk_get_parsed([("fr", "France"), ("de", "Germany")]) == {
        "fr": Answer(capital="Paris")
    }
    rows["de"] = {"response_text": json.dumps({"city": "Berlin"})}
    with pytest.raises(ValidationError):
        cache.bulk_get_parsed([("de", "Germany")])
