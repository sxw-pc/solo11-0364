"""Compare original command outputs and full business projections after replay."""
import sqlite3

from .contracts import Refused, decode, require
from .store import digest, dispatch, reading, writable


JOURNAL = {"journal_head", "command_journal"}


def tables(connection):
    return {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'"
    )} - JOURNAL


def quoted(identifier):
    return '"' + identifier.replace('"', '""') + '"'


def projection(connection, table):
    columns = connection.execute(f"PRAGMA table_info({quoted(table)})").fetchall()
    ordering = ",".join(str(index + 1) for index in range(len(columns)))
    return [dict(row) for row in connection.execute(f"SELECT * FROM {quoted(table)} ORDER BY {ordering}")]


def snapshot(path, table):
    with reading(path) as connection:
        available = tables(connection)
        if table is None:
            return {key: projection(connection, key) for key in sorted(available)}
        require(table in available, "unknown_projection", projection=table)
        return {"projection": table, "rows": projection(connection, table)}


def replay(source, rebuilt, handlers):
    differences = []
    previous = ""
    count = 0
    sequence = 0
    for row in source.execute("SELECT * FROM command_journal ORDER BY sequence"):
        count += 1
        current = row["sequence"]
        request = row["request_id"]
        action = row["action"]
        arguments = row["arguments"]
        outcome = row["outcome"]
        fingerprint = digest(previous, current, request, action, arguments, outcome)
        if current != sequence + 1 or fingerprint != row["digest"]:
            differences.append({"journal_sequence": current, "code": "input_or_outcome_chain_mismatch"})
        sequence = current
        previous = row["digest"]
        try:
            regenerated = dispatch(rebuilt, handlers, request, action, decode(arguments))
        except (ValueError, TypeError, Refused, sqlite3.Error) as error:
            differences.append({"request": request, "code": "replay_error", "detail": str(error)})
            continue
        if regenerated != outcome:
            differences.append({"request": request, "code": "original_outcome_mismatch"})
    head = source.execute("SELECT sequence, digest FROM journal_head WHERE singleton=1").fetchone()
    if head is None or tuple(head) != (count, previous):
        differences.append({"code": "journal_head_mismatch"})
    return count, differences


def audit(path, handlers):
    try:
        with reading(path) as source, writable(":memory:") as rebuilt:
            count, differences = replay(source, rebuilt, handlers)
            expected = tables(rebuilt)
            actual = tables(source)
            for table in sorted(expected | actual):
                if table not in expected or table not in actual:
                    differences.append({"table": table, "code": "projection_schema_mismatch"})
                elif projection(source, table) != projection(rebuilt, table):
                    differences.append({"table": table, "code": "projection_rows_mismatch"})
            return {"verified": not differences, "commands": count,
                    "projections": sorted(expected), "differences": differences}
    except (sqlite3.Error, ValueError, TypeError) as error:
        return {"verified": False, "differences": [{"code": "unreadable_ledger", "detail": str(error)}]}
