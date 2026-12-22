"""An artifact a run never wrote is reported as missing, not as an error."""
from vdl_tools.shared_tools.why_not import Source
from vdl_tools.shared_tools.why_not import index as ix


def test_an_s3_artifact_that_was_never_written_is_missing(monkeypatch):
    def not_found(src, uri):
        raise FileNotFoundError(uri)

    monkeypatch.setattr(ix, "_read", not_found)
    src = Source("granters", "hits removed by the granter rule", "frame", uri="s3://bucket/run/granters.parquet")
    log = []
    obj, artifact, lineage = ix.load_source(src, log.append)
    assert obj is None and lineage == {}
    assert artifact.status == "missing" and artifact.note is None
    assert log[-1] == "  granters: missing (s3://bucket/run/granters.parquet)"


def test_an_unreadable_artifact_is_still_an_error(monkeypatch):
    def broken(src, uri):
        raise ValueError("not a parquet file")

    monkeypatch.setattr(ix, "_read", broken)
    src = Source("granters", "hits removed by the granter rule", "frame", uri="s3://bucket/run/granters.parquet")
    obj, artifact, _ = ix.load_source(src, lambda line: None)
    assert obj is None and artifact.status == "error" and "not a parquet file" in artifact.note
