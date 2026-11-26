"""Synthetic application writers and a transaction checkpoint shared by each volume."""
import hashlib

from .contracts import decode, encode, fields, integer, items, name, one, require, unique


MAX_KEYS = 128


def fingerprint(value):
    return hashlib.sha256(encode(value).encode("ascii")).hexdigest()


def app_row(connection, app):
    return one(connection, "SELECT * FROM applications WHERE app=?", (app,), "unknown_application", app=app)


def parse_values(value):
    require(isinstance(value, dict) and len(value) <= MAX_KEYS, "invalid_volume_data")
    return {name(key): integer(amount, -2**40) for key, amount in value.items()}


def create(connection, args):
    fields(args, "app", "owner", "writers", "volumes")
    app, owner = name(args["app"]), name(args["owner"])
    require(connection.execute("SELECT 1 FROM applications WHERE app=?", (app,)).fetchone() is None,
            "application_exists")
    writers = []
    for registration in items(args["writers"], high=16):
        fields(registration, "writer", "agent")
        writers.append((name(registration["writer"]), name(registration["agent"])))
    unique([writer for writer, _ in writers], "duplicate_writer")
    volumes = []
    for definition in items(args["volumes"], low=2, high=16):
        fields(definition, "volume", "data")
        volumes.append((name(definition["volume"]), parse_values(definition["data"])))
    unique([volume for volume, _ in volumes], "duplicate_volume")
    connection.execute("INSERT INTO applications VALUES (?,?,0)", (app, owner))
    connection.executemany("INSERT INTO app_writers VALUES (?,?,?,?,NULL)",
                           ((app, writer, position, agent) for position, (writer, agent) in enumerate(writers)))
    connection.executemany("INSERT INTO app_volumes VALUES (?,?,?)",
                           ((app, volume, encode({"epoch": 0, "data": data})) for volume, data in volumes))
    return {"app": app, "epoch": 0, "freeze_order": [row[0] for row in writers],
            "volumes": sorted(volume for volume, _ in volumes)}


def writer_row(connection, app, writer):
    return one(connection, "SELECT * FROM app_writers WHERE app=? AND writer=?", (app, writer),
               "unknown_writer", writer=writer)


def member_images(connection, app):
    return {row["volume"]: decode(row["image"]) for row in connection.execute(
        "SELECT volume, image FROM app_volumes WHERE app=? ORDER BY volume", (app,))}


def transaction(connection, args):
    fields(args, "app", "writer", "agent", "transaction", "expected_epoch", "changes")
    app, writer, agent, identity = (name(args[key]) for key in ("app", "writer", "agent", "transaction"))
    epoch = integer(args["expected_epoch"])
    current = app_row(connection, app)
    role = writer_row(connection, app, writer)
    require(role["agent"] == agent, "wrong_writer_agent")
    require(role["frozen_by"] is None, "writer_frozen", writer=writer, run=role["frozen_by"])
    require(epoch == current["epoch"], "application_epoch_conflict", current_epoch=current["epoch"])
    require(connection.execute("SELECT 1 FROM app_commits WHERE transaction_id=?", (identity,)).fetchone() is None,
            "transaction_exists")
    images = member_images(connection, app)
    changes = args["changes"]
    require(isinstance(changes, dict) and changes and set(changes) <= images.keys(), "unknown_write_volume")
    normalized = {volume: parse_values(patch) for volume, patch in changes.items()}
    for volume, image in images.items():
        updates = normalized.get(volume, {})
        data = {**image["data"], **updates}
        require(len(data) <= MAX_KEYS, "volume_key_limit", volume=volume)
        updated = {"epoch": epoch + 1, "data": data}
        connection.execute("UPDATE app_volumes SET image=? WHERE app=? AND volume=?", (encode(updated), app, volume))
    connection.execute("UPDATE applications SET epoch=? WHERE app=?", (epoch + 1, app))
    connection.execute("INSERT INTO app_commits VALUES (?,?,?,?,?)", (identity, app, writer, epoch + 1, encode(normalized)))
    return {"app": app, "transaction": identity, "epoch": epoch + 1, "changed_volumes": sorted(normalized)}
