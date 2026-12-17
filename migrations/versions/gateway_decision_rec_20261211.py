"""gateway_decision_records: one insert-only row per decision-gateway call (GRID #1422).

Revision ID: gateway_decision_rec_20261211
Revises: op_rescores_no_data_20261203

Why
---
``intelligence.decision_gateway.should_i_trade`` built its input (an
``EnsemblePrediction``: ensemble confidence, direction, ``as_of``, head votes
with weights, Shapley share) fresh on every call and stored none of it, nor
the price, red-team risk, pattern confidence, adjuster layers or the
scorecards the provenance report consulted. No decision could be replayed or
audited (measured read-only on 2026-11-24: none of 247 jsonb columns held a
gateway verdict, a provenance report or a vote weight).

What upgrade() does
-------------------
Creates ``gateway_decision_records``. Each row is one gateway decision:
typed columns for the ticker, horizon, caller, the wall clock when the
response was assembled (``generated_at``; not the decision clock), the
decision clock: the prediction's ``as_of`` when it is a timezone-aware
instant (``decision_as_of``, else NULL with the refusal code in
``decision_clock_status``), the unified and provenance verdicts, whether a
ticket was issued, the price and its source; and ``record``, the full JSON
record (schema ``gateway-decision-record/1``, ``intelligence/
gateway_decision_record.py``). ``record_sha256`` is the sha256 of the
record's canonical JSON and is UNIQUE.

``recorded_at`` defaults to ``clock_timestamp()``, the insert statement's
clock. It is not a commit time and is not a visibility witness (M2 protocol
§2.2). The BIGSERIAL ``id`` is sequence order, not commit order.

The table is insert-only: UPDATE, DELETE and TRUNCATE raise
(``grid_reject_gateway_decision_record_mutation``), in line with the
decision-journal rule. A record is never corrected; a later decision is a new
row.

GRANT footer per ``migrations/_TEMPLATE.sql``: ``grid`` gets SELECT, INSERT on
the table and USAGE, SELECT on its id sequence (no UPDATE or DELETE grant).
The grant narrows ``grid`` only where another role owns the table; where the
migration runs as ``grid`` (the owner holds every privilege), insert-only
rests on the triggers.

downgrade() drops the table and its function only while the table is empty.
It first takes an ACCESS EXCLUSIVE lock, so an insert still in flight
commits (and is counted) before the check; if any record exists it refuses,
so a downgrade never deletes a stored decision.
"""

import sqlalchemy as sa
from alembic import op

revision = "gateway_decision_rec_20261211"
down_revision = "op_rescores_no_data_20261203"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '60s'")
    op.execute("""
        CREATE TABLE IF NOT EXISTS gateway_decision_records (
            id                    BIGSERIAL PRIMARY KEY,
            schema_version        TEXT NOT NULL,
            record_sha256         TEXT NOT NULL UNIQUE CHECK (record_sha256 ~ '^[0-9a-f]{64}$'),
            ticker                TEXT NOT NULL,
            horizon_days          INTEGER NOT NULL,
            caller                TEXT NOT NULL,
            generated_at          TIMESTAMPTZ NOT NULL,
            decision_as_of        TIMESTAMPTZ,
            decision_clock_status TEXT NOT NULL,
            unified_verdict       TEXT NOT NULL
                                  CHECK (unified_verdict IN ('no_trade', 'low', 'medium', 'high')),
            provenance_verdict    TEXT
                                  CHECK (provenance_verdict IS NULL
                                         OR provenance_verdict IN ('no_trade', 'low', 'medium', 'high')),
            ticket_issued         BOOLEAN NOT NULL,
            ticket_not_attempted  TEXT,
            price_used            DOUBLE PRECISION,
            price_source          TEXT,
            record                JSONB NOT NULL,
            recorded_at           TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            CHECK ((decision_as_of IS NULL) = (decision_clock_status <> 'aware')),
            CHECK (NOT (ticket_issued AND ticket_not_attempted IS NOT NULL))
        )
    """)
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_gateway_decision_records_ticker_time
        ON gateway_decision_records (ticker, generated_at DESC)
    """)
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_gateway_decision_records_time
        ON gateway_decision_records (generated_at DESC)
    """)
    op.execute("""
        CREATE OR REPLACE FUNCTION grid_reject_gateway_decision_record_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION '% is insert-only: % refused (a decision record is never changed)',
                TG_TABLE_NAME, TG_OP USING ERRCODE = 'restrict_violation';
        END
        $$
    """)
    op.execute("DROP TRIGGER IF EXISTS trg_gateway_decision_records_insert_only ON gateway_decision_records")
    op.execute("""
        CREATE TRIGGER trg_gateway_decision_records_insert_only
        BEFORE UPDATE OR DELETE ON gateway_decision_records
        FOR EACH ROW EXECUTE FUNCTION grid_reject_gateway_decision_record_mutation()
    """)
    op.execute("DROP TRIGGER IF EXISTS trg_gateway_decision_records_no_truncate ON gateway_decision_records")
    op.execute("""
        CREATE TRIGGER trg_gateway_decision_records_no_truncate
        BEFORE TRUNCATE ON gateway_decision_records
        FOR EACH STATEMENT EXECUTE FUNCTION grid_reject_gateway_decision_record_mutation()
    """)
    # ====== GRANT FOOTER (REQUIRED — DO NOT SKIP) ======
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid') THEN
                EXECUTE 'GRANT SELECT, INSERT ON gateway_decision_records TO grid';
                EXECUTE 'GRANT USAGE, SELECT ON SEQUENCE gateway_decision_records_id_seq TO grid';
            END IF;
        END
        $$
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    bind = op.get_bind()
    if bind.execute(sa.text("SELECT to_regclass('gateway_decision_records')")).scalar() is not None:
        # Lock first: a COUNT alone cannot see an insert that has not yet
        # committed, and DROP would then wait for it and drop it.
        op.execute("LOCK TABLE gateway_decision_records IN ACCESS EXCLUSIVE MODE")
        rows = bind.execute(sa.text("SELECT COUNT(*) FROM gateway_decision_records")).scalar()
        if rows:
            # The triggers stop TRUNCATE but not DROP: refuse here, so a
            # downgrade can never delete stored decisions.
            raise RuntimeError(
                f"downgrade refused: gateway_decision_records holds {rows} decision records; "
                "they are insert-only and are never deleted"
            )
    op.execute("DROP TABLE IF EXISTS gateway_decision_records")
    op.execute("DROP FUNCTION IF EXISTS grid_reject_gateway_decision_record_mutation()")
