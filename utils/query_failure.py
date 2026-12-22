"""One definition of "is this failed query a schema fault?", and its log level.

A reader that wraps each source query so that one unavailable table cannot
take down the rest needs to say why a query failed. Until 2026-09-12 the
handlers in ``intelligence/entity_resolver.py`` logged every cause at
``log.warning``, and a query that named columns ``analytical_snapshots`` has
never had ("actor", "title", "source_id") raised ``UndefinedColumn`` on every
call and was reported as "Could not scan snapshots" — so the 556k-row snapshot
corpus was skipped entirely and the index build reported zero snapshot names
with nothing in errors.jsonl to say why.

CLAUDE.md reserves ``log.error`` for unhandled application bugs and
``log.warning`` for transient/operational faults. SQL that names a column the
table does not have is the former: it cannot succeed on any retry, on any
host, at any time. Classify on that line so the next schema drift is loud.
"""

from __future__ import annotations

import re

from loguru import logger as log

# SQLSTATEs that mean "this statement named something the schema lacks".
_SCHEMA_FAULT_SQLSTATES: frozenset[str] = frozenset({
    "42703",  # undefined_column
    "42883",  # undefined_function
    "42P10",  # invalid_column_reference
})

# Fallback for DBAPIs that expose no SQLSTATE (sqlite, some drivers). Kept
# deliberately narrow: a missing *table* is NOT a schema fault here, because
# an optional corpus that was never loaded is a legitimate runtime state on a
# fresh database, whereas a missing column means the query text is wrong.
_SCHEMA_FAULT_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r'column\s+"?[\w.]+"?\s+(?:of\s+relation\s+"?\w+"?\s+)?does not exist',
        re.IGNORECASE,
    ),
    re.compile(r"no such column", re.IGNORECASE),
    # The PL/pgSQL form: a BEFORE INSERT trigger assigning a field the record
    # type lacks, which is how the same phantom shape took analytical_snapshots
    # offline for writes on 2026-09-11.
    re.compile(r'record\s+"\w+"\s+has no field', re.IGNORECASE),
)


def is_schema_fault(exc: BaseException) -> bool:
    """True when a query failed because it named a column the table lacks.

    Args:
        exc: The exception raised by the failed query.

    Returns:
        True for a fault no retry can fix (undefined column, undefined
        function, invalid column reference); False for anything else,
        including an undefined table.
    """
    sqlstate = getattr(getattr(exc, "orig", None), "pgcode", None)
    if sqlstate in _SCHEMA_FAULT_SQLSTATES:
        return True
    message = str(exc)
    return any(pattern.search(message) for pattern in _SCHEMA_FAULT_PATTERNS)


def log_query_failure(where: str, exc: BaseException) -> None:
    """Log a failed source query at the level its cause deserves.

    Schema faults go to `log.error` so they reach `.server-logs/errors.jsonl`
    and `scripts/audit_error_log.py`; everything else stays a warning so that
    file keeps its signal (CLAUDE.md, "Log levels").

    Args:
        where: Human-readable description of the query that failed.
        exc: The exception it raised.
    """
    if is_schema_fault(exc):
        log.error(
            "{where} names a column the live schema does not have: {e}",
            where=where, e=exc,
        )
    else:
        log.warning("{where} failed: {e}", where=where, e=exc)
