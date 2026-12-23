# Copyright (c) 2020 Aiven, Helsinki, Finland. https://aiven.io/

from aiven_db_migrate.migrate.pgutils import (
    create_connection_string, find_pgbin_dir, parse_connection_string_libpq, validate_pg_identifier_length
)
from pathlib import Path
from psycopg2.extensions import parse_dsn
from test.utils import random_string

import pytest
import tempfile


def test_pgbin_dir_exists_for_supported_versions():
    for pgversion in ("13", "14", "15", "16", "17"):
        find_pgbin_dir(pgversion)
    for pgversion in ("12345", "12345.6"):
        with pytest.raises(ValueError, match=f"Couldn't find bin dir for pg version '{pgversion}'.*"):
            find_pgbin_dir(pgversion)


@pytest.mark.parametrize("pg_dir", ["pgsql-12", "pgsql-12.4", "lib/postgresql/12", "lib/postgresql/12.4"])
def test_find_pgbin_dir(pg_dir):
    with tempfile.TemporaryDirectory() as temp_dir:
        usr_dir = Path(temp_dir)
        pgbin_12 = usr_dir / pg_dir / "bin"
        pgbin_12.mkdir(parents=True)
        with pytest.raises(ValueError):
            find_pgbin_dir("10", usr_dir=usr_dir)
        with pytest.raises(ValueError):
            find_pgbin_dir("10", max_pgversion="11", usr_dir=usr_dir)
        assert find_pgbin_dir("10", max_pgversion="12", usr_dir=usr_dir) == pgbin_12
        assert find_pgbin_dir("10", max_pgversion="13", usr_dir=usr_dir) == pgbin_12
        assert find_pgbin_dir("12", usr_dir=usr_dir) == pgbin_12
        assert find_pgbin_dir("12", max_pgversion="13", usr_dir=usr_dir) == pgbin_12
        assert find_pgbin_dir("12.2", usr_dir=usr_dir) == pgbin_12
        assert find_pgbin_dir("12.2", max_pgversion="13", usr_dir=usr_dir) == pgbin_12
        with pytest.raises(ValueError):
            assert find_pgbin_dir("13", usr_dir=usr_dir)
        with pytest.raises(ValueError):
            assert find_pgbin_dir("13", max_pgversion="14", usr_dir=usr_dir)


def test_find_pgbin_dir_prefers_oldest():
    with tempfile.TemporaryDirectory() as temp_dir:
        usr_dir = Path(temp_dir)
        pgbin_12 = usr_dir / "pgsql-12/bin"
        pgbin_12.mkdir(parents=True)
        pgbin_13 = usr_dir / "pgsql-13/bin"
        pgbin_13.mkdir(parents=True)
        assert find_pgbin_dir("10", max_pgversion="13", usr_dir=usr_dir) == pgbin_12
        assert find_pgbin_dir("11", max_pgversion="13", usr_dir=usr_dir) == pgbin_12
        assert find_pgbin_dir("12", max_pgversion="13", usr_dir=usr_dir) == pgbin_12


def test_validate_pg_identifier_length():
    validate_pg_identifier_length(random_string(length=63))
    ident = random_string(length=64)
    with pytest.raises(ValueError) as err:
        validate_pg_identifier_length(ident)
    assert str(err.value) == f"PostgreSQL max identifier length is 63, len('{ident}') = 64"


@pytest.mark.parametrize(
    "value",
    [
        "plain",
        "with 'single quotes'",
        "with \\backslash",
        "trailing\\",
        "\\'",
        "with \\'both\\' and spaces",
    ],
)
def test_create_connection_string_escapes_libpq_values(value: str):
    conn_info = {"host": "db.example.com", "dbname": value}
    conn_str = create_connection_string(conn_info)
    # parse_dsn uses libpq's own connection string parser
    assert parse_dsn(conn_str) == conn_info
    assert parse_connection_string_libpq(conn_str) == conn_info


@pytest.mark.parametrize(
    "conn_str",
    [
        "application_name=demo\\tag host=db.example.com",
        "dbname=foo\\ bar host=db.example.com",
        "dbname=foo\\ ",
        "dbname=a\\\\b host=db.example.com",
        "dbname='a\\tb' host='db.example.com'",
        "dbname='a\\\\b' host='db.example.com'",
        "host= db.example.com dbname=test",
        "host = db.example.com dbname=test",
        "password=\u00a0abc",
    ],
)
def test_connection_string_round_trip(conn_str: str):
    expected = parse_dsn(conn_str)
    parsed = parse_connection_string_libpq(conn_str)
    assert parsed == expected
    assert parse_dsn(create_connection_string(parsed)) == expected
