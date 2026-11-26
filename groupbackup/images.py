"""Bind every provider image to the same pinned application checkpoint."""
import re

from . import application, freezing
from .contracts import fields, integer, name, one, require


def digest(value):
    require(isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value), "invalid_digest")
    return value


def capture(connection, args):
    fields(args, "run", "volume", "image", "provider", "at", "observed_epoch", "observed_digest")
    run, volume, image, provider = (name(args[key]) for key in ("run", "volume", "image", "provider"))
    at, epoch = integer(args["at"]), integer(args["observed_epoch"])
    observed_digest = digest(args["observed_digest"])
    row = freezing.run_row(connection, run)
    require(row["state"] == "frozen", "freeze_barrier_incomplete", state=row["state"])
    freezing.within_window(row, at)
    require(provider == "snapshot-provider", "wrong_snapshot_provider")
    expected = one(connection, "SELECT * FROM frozen_members WHERE run=? AND volume=?", (run, volume),
                   "not_a_frozen_member", volume=volume)
    require((epoch, observed_digest) == (expected["epoch"], expected["digest"]), "image_checkpoint_mismatch",
            expected_epoch=expected["epoch"], expected_digest=expected["digest"])
    require(connection.execute("SELECT 1 FROM member_images WHERE image_id=?", (image,)).fetchone() is None,
            "image_id_reused", image=image)
    require(connection.execute("SELECT 1 FROM member_images WHERE run=? AND volume=?", (run, volume)).fetchone() is None,
            "member_already_captured", volume=volume)
    connection.execute("INSERT INTO member_images VALUES (?,?,?,?,?,?)", (image, run, volume, at, provider, observed_digest))
    freezing.stamp(connection, run, at)
    return {"run": run, "volume": volume, "image": image, "epoch": epoch, "digest": observed_digest}


def seal(connection, args):
    fields(args, "run", "backup", "owner", "at")
    run, backup, owner = (name(args[key]) for key in ("run", "backup", "owner"))
    at = integer(args["at"])
    row = freezing.run_row(connection, run)
    require(application.app_row(connection, row["app"])["owner"] == owner, "wrong_application_owner")
    require(row["state"] == "frozen", "freeze_barrier_incomplete", state=row["state"])
    freezing.within_window(row, at)
    require(connection.execute("SELECT 1 FROM manifests WHERE backup=?", (backup,)).fetchone() is None, "backup_exists")
    members = connection.execute("""
        SELECT f.volume, i.image_id, i.digest
        FROM frozen_members f LEFT JOIN member_images i USING (run, volume)
        WHERE f.run=? ORDER BY f.volume
    """, (run,)).fetchall()
    missing = [member["volume"] for member in members if member["image_id"] is None]
    require(not missing, "snapshot_members_missing", missing=missing)
    epoch = row["barrier_epoch"]
    manifest_digest = application.fingerprint({"app": row["app"], "epoch": epoch,
                                               "members": [dict(member) for member in members]})
    connection.execute("INSERT INTO manifests VALUES (?,?,?,?,?)", (backup, run, epoch, at, manifest_digest))
    connection.executemany("INSERT INTO manifest_members VALUES (?,?,?,?)",
                           ((backup, *tuple(member)) for member in members))
    connection.execute("UPDATE capture_runs SET state='sealed', disposition='sealed', last_tick=? WHERE run=?", (at, run))
    return {"run": run, "backup": backup, "epoch": epoch, "digest": manifest_digest,
            "members": [member["volume"] for member in members]}


def manifest(connection, backup):
    return one(connection, "SELECT * FROM manifests WHERE backup=?", (backup,), "unknown_backup", backup=backup)


def members(connection, backup):
    return {row["volume"]: row for row in connection.execute("""
        SELECT m.volume, m.digest, f.image, m.image_id FROM manifest_members m
        JOIN member_images i ON i.image_id=m.image_id
        JOIN frozen_members f ON f.run=i.run AND f.volume=i.volume
        WHERE m.backup=? ORDER BY m.volume
    """, (backup,))}
