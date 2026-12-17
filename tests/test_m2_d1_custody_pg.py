"""Custody condition 2 on PostgreSQL (analysis/m2_d1_custody.py): read only, never the writer role, never a superuser.

Runs on the throwaway CI database (``GRID_TEST_DB_URL``); with ``REQUIRE_M2_CUSTODY_PG=1`` (the CI contract step) a
skip is a failure. It creates two login roles with a test password in that database only: a NOINHERIT member of the
writer (accepted unless it becomes the writer) and an INHERIT member (refused: it holds the writer's privileges).
No bar is read.
"""

from __future__ import annotations

import os
from datetime import UTC, date, datetime

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError

from analysis import m2_d1_custody as C

_REQUIRE_ENV = "REQUIRE_M2_PG"
READER = "m2_custody_reader"
HEIR = "m2_custody_heir"
S = [date(2027, 1, 4), date(2027, 1, 5)]


@pytest.fixture(scope="module")
def engines():
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        if os.environ.get(_REQUIRE_ENV) == "1":
            pytest.fail("GRID_TEST_DB_URL is unset but the custody PostgreSQL contract is required")
        pytest.skip("GRID_TEST_DB_URL is required for the custody PostgreSQL proof")
    admin = create_engine(url)
    with admin.begin() as conn:
        conn.execute(text("DO $$ BEGIN "
                          "IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid_d1_writer') "
                          "THEN CREATE ROLE grid_d1_writer NOLOGIN; END IF; "
                          "IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'm2_custody_reader') "
                          "THEN CREATE ROLE m2_custody_reader LOGIN NOINHERIT PASSWORD 'testpass'; END IF; "
                          "IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'm2_custody_heir') "
                          "THEN CREATE ROLE m2_custody_heir LOGIN INHERIT PASSWORD 'testpass'; END IF; END $$"))
        conn.execute(text("GRANT grid_d1_writer TO m2_custody_reader"))
        conn.execute(text("GRANT grid_d1_writer TO m2_custody_heir"))
    reader = create_engine(make_url(url).set(username=READER, password="testpass"))
    heir = create_engine(make_url(url).set(username=HEIR, password="testpass"))
    yield admin, reader, heir
    reader.dispose()
    heir.dispose()
    with admin.begin() as conn:
        conn.execute(text("REVOKE grid_d1_writer FROM m2_custody_reader"))
        conn.execute(text("REVOKE grid_d1_writer FROM m2_custody_heir"))
    admin.dispose()


def test_reader_role_in_a_read_only_transaction_is_accepted_and_cannot_write(engines) -> None:
    _, reader, _ = engines
    with C.readonly_engine(reader).connect() as conn:
        assert C.check_connection(conn) == {"current_user": READER, "session_user": READER, "read_only": True}
        with pytest.raises(DBAPIError, match="read-only transaction"):
            conn.execute(text("CREATE TEMP TABLE m2_custody_probe (x int)"))


def test_a_writable_transaction_is_refused(engines) -> None:
    _, reader, _ = engines
    with reader.connect() as conn, pytest.raises(C.CustodyError, match="not READ ONLY"):
        C.check_connection(conn)


def test_the_writer_role_is_refused_even_by_set_role(engines) -> None:
    _, reader, _ = engines
    with C.readonly_engine(reader).connect() as conn:
        conn.execute(text("SET ROLE grid_d1_writer"))
        with pytest.raises(C.CustodyError, match="grid_d1_writer"):
            C.check_connection(conn)


def test_a_superuser_session_is_refused(engines) -> None:
    admin, _, _ = engines
    with C.readonly_engine(admin).connect() as conn:
        if not conn.execute(text("SELECT rolsuper FROM pg_roles WHERE rolname = session_user")).scalar_one():
            pytest.skip("the CI database user is not a superuser")
        with pytest.raises(C.CustodyError, match="superuser"):
            C.check_connection(conn)


def test_read_fund_bars_checks_the_real_connection_before_the_reader(engines) -> None:
    admin, reader, _ = engines
    seen = []

    def fake_reader(engine, ids, first, last, sessions, at, accepted):
        seen.append(engine.get_execution_options().get("postgresql_readonly"))
        return {}
    got = C.read_fund_bars(reader, ["SPY"], S, at=datetime(2027, 7, 15, 12, tzinfo=UTC), w0=S[0],
                           accepted=["p"], reader=fake_reader)
    assert seen == [True] and all(b.state == C.UNAVAILABLE_PRICE for b in got["SPY"].values())
    with C.readonly_engine(admin).connect() as conn:
        is_super = conn.execute(text("SELECT rolsuper FROM pg_roles WHERE rolname = session_user")).scalar_one()
    if is_super:
        with pytest.raises(C.CustodyError):
            C.read_fund_bars(admin, ["SPY"], S, at=datetime(2027, 7, 15, 12, tzinfo=UTC), w0=S[0], accepted=["p"],
                             reader=fake_reader)
        assert seen == [True]


def test_an_inherit_member_of_the_writer_is_refused(engines) -> None:
    _, _, heir = engines
    with C.readonly_engine(heir).connect() as conn:
        assert conn.execute(text("SELECT pg_has_role(current_user, 'grid_d1_writer', 'USAGE')")).scalar_one()
        assert conn.execute(text("SELECT current_user")).scalar_one() == HEIR
        with pytest.raises(C.CustodyError, match="inherits grid_d1_writer"):
            C.check_connection(conn)
    calls = []
    with pytest.raises(C.CustodyError, match="inherits"):
        C.read_fund_bars(heir, ["SPY"], S, at=datetime(2027, 7, 15, 12, tzinfo=UTC), w0=S[0], accepted=["p"],
                         reader=lambda *a: calls.append(a))
    assert calls == []
