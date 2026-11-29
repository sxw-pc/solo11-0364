"""Observe synthetic application hooks and open the authorized ingress."""
from . import images, restore
from .contracts import choice, decode, encode, fields, integer, items, name, one, require, unique


HOOKS = {"inspection": ("inspect-data", "observe-write-fence"),
         "service": ("inspect-data", "observe-transaction-probe")}
INGRESS = {"inspection": "read-only", "service": "read-write"}


def staged_view(connection, job):
    return {row["target_volume"]: decode(row["image"]) for row in connection.execute("""
        SELECT m.target_volume, s.image FROM staged_members s JOIN restore_mappings m USING(job,source_volume)
        WHERE s.job=? ORDER BY m.target_volume
    """, (job,))}


def volume_names(raw):
    return sorted(unique([name(value) for value in items(raw, low=0, high=32)]))


def validate_observation(hook, observations, staged, epoch):
    volumes = sorted(staged)
    if hook == "inspect-data":
        fields(observations, "checkpoints", "totals")
        checkpoints = observations["checkpoints"]
        totals = observations["totals"]
        require(isinstance(checkpoints, dict) and isinstance(totals, dict), "invalid_hook_observation")
        expected_totals = {volume: sum(image["data"].values()) for volume, image in staged.items()}
        seen = {name(volume): integer(value) for volume, value in checkpoints.items()}
        seen_totals = {name(volume): integer(value, -(2**50), 2**50) for volume, value in totals.items()}
        expected_checkpoints = {volume: epoch for volume in volumes}
        return (all(image["epoch"] == epoch for image in staged.values())
                and seen == expected_checkpoints and seen_totals == expected_totals)
    if hook == "observe-write-fence":
        fields(observations, "refused_writes", "granted_writes")
        return volume_names(observations["refused_writes"]) == volumes and not volume_names(observations["granted_writes"])
    fields(observations, "written", "before_epoch", "probe_epoch", "rollback_epoch")
    return (volume_names(observations["written"]) == volumes
            and integer(observations["before_epoch"]) == epoch
            and integer(observations["probe_epoch"]) == epoch + 1
            and integer(observations["rollback_epoch"]) == epoch)


def observe(connection, args):
    fields(args, "job", "agent", "receipt", "hook", "at", "observations")
    job, agent, receipt = (name(args[k]) for k in ("job", "agent", "receipt"))
    hook = choice(args["hook"], "inspect-data", "observe-write-fence", "observe-transaction-probe")
    at = integer(args["at"])
    row = restore.job_row(connection, job)
    target = restore.target_row(connection, row["target"])
    require(target["hook_agent"] == agent, "wrong_readiness_agent")
    require(row["state"] == "checking", "restore_cannot_check", state=row["state"])
    restore.tick(row, at)
    route = restore.verify_route(connection, row["permit"], row["backup"], row["target"])
    sequence = HOOKS[route["contract"]]
    verified = {item[0] for item in connection.execute("""
        SELECT hook FROM restore_hook_runs WHERE job=? AND verdict='verified'
    """, (job,))}
    required = next(item for item in sequence if item not in verified)
    require(hook == required, "restore_hook_order", expected=required)
    require(connection.execute("SELECT 1 FROM restore_hook_runs WHERE receipt=?", (receipt,)).fetchone() is None,
            "readiness_receipt_reused")
    staged = staged_view(connection, job)
    epoch = images.manifest(connection, row["backup"])["epoch"]
    observations = args["observations"]
    passed = validate_observation(hook, observations, staged, epoch)
    verdict = "verified" if passed else "failed"
    connection.execute("INSERT INTO restore_hook_runs VALUES (?,?,?,?,?,?)",
                       (receipt, job, hook, at, verdict, encode(observations)))
    state = "ready" if passed and hook == sequence[-1] else "checking"
    connection.execute("UPDATE restore_jobs SET last_tick=?, state=? WHERE job=?", (at, state, job))
    return {"job": job, "hook": hook, "verdict": verdict, "state": state}


def release(connection, args):
    fields(args, "job", "owner", "at")
    job, owner, at = name(args["job"]), name(args["owner"]), integer(args["at"])
    row = restore.job_row(connection, job)
    target = restore.target_row(connection, row["target"])
    require(target["owner"] == owner, "wrong_target_owner")
    require(row["state"] == "ready", "restore_not_ready", state=row["state"])
    restore.tick(row, at)
    route = restore.verify_route(connection, row["permit"], row["backup"], row["target"])
    ingress = INGRESS[route["contract"]]
    if row["mode"] == "switch":
        return switch(connection, row, route, ingress, at)
    epoch = images.manifest(connection, row["backup"])["epoch"]
    connection.execute("INSERT INTO restore_publications VALUES (?,?,?,?,?)", (row["target"], job, epoch, at, ingress))
    connection.executemany("INSERT INTO restored_volumes VALUES (?,?,?)",
                           ((row["target"], volume, encode(data)) for volume, data in staged_view(connection, job).items()))
    connection.execute("UPDATE restore_jobs SET last_tick=?, state='released' WHERE job=?", (at, job))
    return {"job": job, "target": row["target"], "epoch": epoch, "state": "released", "ingress": ingress,
            "mode": "fresh", "serving_job": job}


def accepted_writes(connection, target, from_epoch):
    return connection.execute("""
        SELECT epoch, operation, changes, before FROM restored_writes
        WHERE target=? AND epoch > ? ORDER BY epoch
    """, (target, from_epoch)).fetchall()


def carry(base, writes):
    """Apply accepted writes in commit order; split when an old value was a precondition.

    An assignment may overwrite a candidate value only when the value the old service
    held immediately before the write still matches; otherwise the whole transaction
    depended on the old value and the switch must be refused.
    """
    working = {volume: {"epoch": image["epoch"], "data": dict(image["data"])}
               for volume, image in base.items()}
    conflicts, carried = [], []
    for write in writes:
        changes = decode(write["changes"])
        before = decode(write["before"])
        for volume in sorted(changes):
            prior = before.get(volume, {})
            image = working[volume]
            for key in sorted(changes[volume]):
                if key in prior:
                    current = image["data"].get(key)
                    if key not in image["data"] or current != prior[key]:
                        conflicts.append({"operation": write["operation"], "epoch": write["epoch"],
                                          "volume": volume, "key": key, "staged": current,
                                          "accepted": prior[key]})
            image["data"].update(changes[volume])
        carried.append({"operation": write["operation"], "epoch": write["epoch"],
                        "changes": changes})
    return working, carried, conflicts


def switch(connection, row, route, ingress, at):
    target = row["target"]
    channel = one(connection, "SELECT * FROM restore_publications WHERE target=?", (target,),
                  "restore_not_released")
    previous = row["previous_job"]
    require(channel["job"] == previous, "previous_job_not_current", serving_job=channel["job"])
    accepted = row["accepted_epoch"]
    latest = restore.serving_epoch(connection, target, channel)
    writes = accepted_writes(connection, target, accepted)
    base = staged_view(connection, row["job"])
    archive_epoch = images.manifest(connection, row["backup"])["epoch"]
    working, carried, conflicts = carry(base, writes)
    require(not conflicts, "switch_conflict", serving_job=previous, serving_epoch=latest,
            accepted_epoch=accepted, archive_epoch=archive_epoch, conflicts=conflicts)
    epoch = max(latest, archive_epoch) + 1
    working = {volume: {"epoch": epoch, "data": image["data"]} for volume, image in working.items()}
    connection.execute("INSERT INTO restore_switches VALUES (?,?,?,?,?,?,?,?,?)",
                       (row["job"], target, previous, accepted, latest, archive_epoch, epoch, at, ingress))
    connection.executemany("INSERT INTO carried_changes VALUES (?,?,?,?,?,?)",
                           ((row["job"], entry["operation"], entry["epoch"], volume, key, value)
                            for entry in carried for volume in sorted(entry["changes"])
                            for key, value in sorted(entry["changes"][volume].items())))
    connection.execute("UPDATE restore_publications SET job=?, epoch=?, at=?, ingress=? WHERE target=?",
                       (row["job"], epoch, at, ingress, target))
    connection.execute("DELETE FROM restored_volumes WHERE target=?", (target,))
    connection.executemany("INSERT INTO restored_volumes VALUES (?,?,?)",
                           ((target, volume, encode(image)) for volume, image in working.items()))
    connection.execute("UPDATE restore_jobs SET last_tick=?, state='released' WHERE job=?", (at, row["job"]))
    return {"job": row["job"], "target": target, "epoch": epoch, "state": "released", "ingress": ingress,
            "mode": "switch", "serving_job": row["job"], "previous_job": previous,
            "accepted_epoch": accepted, "previous_epoch": latest, "archive_epoch": archive_epoch,
            "carried": [{key: entry[key] for key in ("operation", "epoch", "changes")} for entry in carried]}
