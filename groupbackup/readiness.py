"""Observe synthetic application hooks and open the authorized ingress."""
from . import images, restore
from .contracts import choice, decode, encode, fields, integer, items, name, require, unique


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
    epoch = images.manifest(connection, row["backup"])["epoch"]
    ingress = INGRESS[route["contract"]]
    connection.execute("INSERT INTO restore_publications VALUES (?,?,?,?,?)", (row["target"], job, epoch, at, ingress))
    connection.executemany("INSERT INTO restored_volumes VALUES (?,?,?)",
                           ((row["target"], volume, encode(data)) for volume, data in staged_view(connection, job).items()))
    connection.execute("UPDATE restore_jobs SET last_tick=?, state='released' WHERE job=?", (at, job))
    return {"job": job, "target": row["target"], "epoch": epoch, "state": "released", "ingress": ingress}
