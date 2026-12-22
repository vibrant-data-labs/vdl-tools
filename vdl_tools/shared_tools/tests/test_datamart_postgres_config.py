"""The datamart clients connect to [postgres_datamart], with the rest from [postgres]."""

import configparser

import pytest

from vdl_tools.shared_tools.tools.config_utils import get_datamart_postgres_config


def _config(text: str) -> configparser.ConfigParser:
    config = configparser.ConfigParser()
    config.read_string(text)
    return config


POSTGRES = """
[postgres]
host = cache-host
port = 5432
user = vdl
password = secret
database = vdl_cache
"""


def test_host_from_datamart_section_rest_from_postgres():
    config = _config(POSTGRES + "\n[postgres_datamart]\nhost = datamart-host\n")
    assert get_datamart_postgres_config(config) == {
        "host": "datamart-host", "port": 5432, "user": "vdl", "password": "secret"}


def test_datamart_section_overrides_any_setting_it_gives():
    config = _config(POSTGRES + "\n[postgres_datamart]\nhost = datamart-host\nport = 6543\nuser = reader\n")
    assert get_datamart_postgres_config(config) == {
        "host": "datamart-host", "port": 6543, "user": "reader", "password": "secret"}


def test_no_database_key_the_caller_pins_it():
    config = _config(POSTGRES + "\n[postgres_datamart]\nhost = datamart-host\ndatabase = other\n")
    assert "database" not in get_datamart_postgres_config(config)


def test_missing_section_raises_instead_of_using_the_old_server():
    with pytest.raises(ValueError, match=r"\[postgres_datamart\]"):
        get_datamart_postgres_config(_config(POSTGRES))
