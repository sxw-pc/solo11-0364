"""Transactions, idempotent command receipts, and journal envelope."""
from contextlib import contextmanager
import hashlib
from pathlib import Path
import sqlite3

from .contracts import Refused, encode, name, require


SCHEMA = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")


def _open(location, **options):
    connection = sqlite3.connect(location, timeout=10, isolation_level=None, **options)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


@contextmanager
def writable(location):
    connection = _open(location)
    try:
        connection.executescript(SCHEMA)
        yield connection
    finally:
        connection.close()


@contextmanager
def reading(path):
    connection = _open(Path(path).resolve().as_uri() + "?mode=ro", uri=True)
    try:
        connection.execute("PRAGMA query_only = ON")
        connection.execute("BEGIN")
        yield connection
    finally:
        connection.close()


def digest(previous, sequence, request_id, action, arguments, outcome):
    envelope = encode([previous, sequence, request_id, action, arguments, outcome])
    return hashlib.sha256(envelope.encode("utf-8")).hexdigest()


def rejection(error):
    return {"ok": False, "code": error.code, **error.facts}


def dispatch(connection, handlers, request_id, action, arguments):
    """A rejected business operation keeps its receipt and rolls back domain writes."""
    name(request_id)
    encoded = encode(arguments)
    connection.execute("BEGIN IMMEDIATE")
    try:
        earlier = connection.execute(
            "SELECT action, arguments, outcome FROM command_journal WHERE request_id=?", (request_id,)
        ).fetchone()
        if earlier is not None:
            require((earlier["action"], earlier["arguments"]) == (action, encoded),
                    "request_id_conflict", request_id=request_id)
            connection.commit()
            return earlier["outcome"]
        connection.execute("SAVEPOINT business")
        try:
            require(action in handlers, "unknown_action", action=action)
            value = handlers[action](connection, arguments)
            outcome = {"ok": True, **value}
        except Refused as error:
            connection.execute("ROLLBACK TO business")
            outcome = rejection(error)
        connection.execute("RELEASE business")
        text = encode(outcome)
        head = connection.execute("SELECT sequence, digest FROM journal_head WHERE singleton=1").fetchone()
        sequence = head["sequence"] + 1
        fingerprint = digest(head["digest"], sequence, request_id, action, encoded, text)
        connection.execute("INSERT INTO command_journal VALUES (?,?,?,?,?,?)",
                           (sequence, request_id, action, encoded, text, fingerprint))
        connection.execute("UPDATE journal_head SET sequence=?, digest=? WHERE singleton=1",
                           (sequence, fingerprint))
        connection.commit()
        return text
    except BaseException:
        connection.rollback()
        raise
