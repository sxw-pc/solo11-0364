"""Use released synthetic ingress to read or change the restored application."""
from . import application, restore
from .contracts import decode, encode, fields, integer, name, one, require


def publication(connection, target):
    return one(connection, "SELECT * FROM restore_publications WHERE target=?", (target,), "restore_not_released")


def read(connection, args):
    fields(args, "target", "volume", "key")
    target, volume, key = (name(args[field]) for field in ("target", "volume", "key"))
    channel = publication(connection, target)
    row = one(connection, "SELECT image FROM restored_volumes WHERE target=? AND volume=?", (target, volume),
              "volume_not_restored", volume=volume)
    image = decode(row["image"])
    require(key in image["data"], "application_key_missing", key=key)
    return {"target": target, "volume": volume, "key": key, "epoch": image["epoch"],
            "value": image["data"][key], "ingress": channel["ingress"]}


def write(connection, args):
    fields(args, "target", "owner", "operation", "expected_epoch", "changes")
    target, owner, operation = (name(args[field]) for field in ("target", "owner", "operation"))
    expected = integer(args["expected_epoch"])
    channel = publication(connection, target)
    require(restore.target_row(connection, target)["owner"] == owner, "wrong_target_owner")
    require(channel["ingress"] == "read-write", "restore_writes_fenced")
    restored = {volume: decode(data) for volume, data in connection.execute(
        "SELECT volume,image FROM restored_volumes WHERE target=? ORDER BY volume", (target,))}
    current = connection.execute("SELECT max(epoch) FROM restored_writes WHERE target=?", (target,)).fetchone()[0]
    epoch = channel["epoch"] if current is None else max(channel["epoch"], current)
    require(epoch == expected, "restored_epoch_conflict", current_epoch=epoch)
    require(connection.execute("SELECT 1 FROM restored_writes WHERE target=? AND operation=?",
                               (target, operation)).fetchone() is None, "restored_operation_reused")
    changes = args["changes"]
    require(isinstance(changes, dict) and changes and set(changes) <= restored.keys(), "unknown_write_volume")
    parsed = {volume: application.parse_values(patch) for volume, patch in changes.items()}
    before = {volume: {key: restored[volume]["data"][key] for key in patch if key in restored[volume]["data"]}
              for volume, patch in parsed.items()}
    for volume, image in restored.items():
        updated = {**image["data"], **parsed.get(volume, {})}
        require(len(updated) <= application.MAX_KEYS, "volume_key_limit", volume=volume)
        connection.execute("UPDATE restored_volumes SET image=? WHERE target=? AND volume=?",
                           (encode({"epoch": epoch + 1, "data": updated}), target, volume))
    connection.execute("INSERT INTO restored_writes VALUES (?,?,?,?,?)",
                       (target, epoch + 1, operation, encode(parsed), encode(before)))
    return {"target": target, "epoch": epoch + 1, "operation": operation, "changed_volumes": sorted(parsed)}
