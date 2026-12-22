"""The datamart clients read an optional [postgres_datamart] section laid over [postgres]."""

import configparser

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


def test_empty_value_in_datamart_section_is_inherited():
    config = _config(POSTGRES + "\n[postgres_datamart]\nhost = datamart-host\nport =\nuser =\n")
    assert get_datamart_postgres_config(config) == {
        "host": "datamart-host", "port": 5432, "user": "vdl", "password": "secret"}


def test_without_the_section_the_postgres_server_is_used():
    assert get_datamart_postgres_config(_config(POSTGRES)) == {
        "host": "cache-host", "port": 5432, "user": "vdl", "password": "secret"}
