"""make_gt_client: env vars, then [gt_datamart], then the shared datamart server."""

import configparser

import pytest

from vdl_tools.portfolio_comparison import gt_client
from vdl_tools.shared_tools.tools import config_utils

POSTGRES = """
[postgres]
host = cache-host
port = 5432
user = vdl
password = secret
database = vdl_cache
"""


class _FakeClient:
    """Stands in for GtDatamartClient: no arguments means 'read the env vars'."""

    env_set = False

    def __init__(self, **kwargs):
        if not kwargs and not self.env_set:
            raise RuntimeError("GT_DATAMART_PG_* not set")
        self.kwargs = kwargs


@pytest.fixture
def fake_client(monkeypatch):
    import givingtuesday_datamart.client.client as client_module

    monkeypatch.setattr(client_module, "GtDatamartClient", _FakeClient)
    monkeypatch.setattr(_FakeClient, "env_set", False)
    return _FakeClient


def _use_config(monkeypatch, text):
    config = configparser.ConfigParser()
    config.read_string(text)
    monkeypatch.setattr(config_utils, "get_configuration", lambda *a, **k: config)


def test_env_vars_win(monkeypatch, fake_client):
    monkeypatch.setattr(fake_client, "env_set", True)
    _use_config(monkeypatch, POSTGRES + "\n[postgres_datamart]\nhost = datamart-host\n")
    assert gt_client.make_gt_client().kwargs == {}


def test_gt_datamart_section_wins_over_the_shared_server(monkeypatch, fake_client):
    _use_config(
        monkeypatch,
        POSTGRES
        + "\n[postgres_datamart]\nhost = datamart-host\n"
        + "\n[gt_datamart]\nhost = own-host\nuser = reader\npassword = pw\n",
    )
    assert gt_client.make_gt_client().kwargs == {
        "host": "own-host", "port": 5432, "user": "reader", "password": "pw",
        "database": "gt_datamart"}


def test_neither_set_follows_postgres_datamart(monkeypatch, fake_client):
    _use_config(monkeypatch, POSTGRES + "\n[postgres_datamart]\nhost = datamart-host\n")
    assert gt_client.make_gt_client().kwargs == {
        "host": "datamart-host", "port": 5432, "user": "vdl", "password": "secret",
        "database": "gt_datamart"}


def test_neither_set_and_no_datamart_section_reads_postgres(monkeypatch, fake_client):
    _use_config(monkeypatch, POSTGRES)
    assert gt_client.make_gt_client().kwargs["host"] == "cache-host"
