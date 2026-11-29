"""Reserve new restore targets, validate exact mappings, and stage readbacks."""
from . import application, images
from .contracts import choice, encode, fields, integer, items, name, one, require


ISSUERS = {"inspection": "archive-owner", "service": "recovery-owner"}


def target_row(connection, target):
    return one(connection, "SELECT * FROM restore_targets WHERE target=?", (target,), "unknown_target", target=target)


def job_row(connection, job):
    return one(connection, "SELECT * FROM restore_jobs WHERE job=?", (job,), "unknown_job", job=job)


def permit_row(connection, permit):
    return one(connection, "SELECT * FROM restore_permits WHERE permit=?", (permit,), "unknown_restore_permit")


def serving_epoch(connection, target, channel):
    """The checkpoint the serving job currently exposes, including its accepted writes."""
    latest = connection.execute("SELECT max(epoch) FROM restored_writes WHERE target=?", (target,)).fetchone()[0]
    return channel["epoch"] if latest is None else max(channel["epoch"], latest)


def register_target(connection, args):
    fields(args, "target", "owner", "copy_agent", "hook_agent", "volumes")
    target, owner, copy_agent, hook_agent = (name(args[k]) for k in ("target", "owner", "copy_agent", "hook_agent"))
    require(copy_agent != hook_agent, "restore_observer_must_be_independent")
    require(connection.execute("SELECT 1 FROM restore_targets WHERE target=?", (target,)).fetchone() is None,
            "restore_target_exists")
    volumes = {}
    for row in items(args["volumes"], low=2, high=32):
        fields(row, "volume", "capacity")
        volume = name(row["volume"])
        require(volume not in volumes, "duplicate_target_volume", volume=volume)
        volumes[volume] = integer(row["capacity"], 1)
    connection.execute("INSERT INTO restore_targets VALUES (?,?,?,?)", (target, owner, copy_agent, hook_agent))
    connection.executemany("INSERT INTO target_volumes VALUES (?,?,?)",
                           ((target, volume, capacity) for volume, capacity in volumes.items()))
    return {"target": target, "volumes": sorted(volumes)}


def authorize(connection, args):
    fields(args, "permit", "backup", "target", "contract", "issuer")
    permit, backup, target, issuer = (name(args[k]) for k in ("permit", "backup", "target", "issuer"))
    contract = choice(args["contract"], *ISSUERS)
    require(ISSUERS[contract] == issuer, "wrong_restore_authority", contract=contract)
    images.manifest(connection, backup)
    target_row(connection, target)
    require(connection.execute("SELECT 1 FROM restore_permits WHERE permit=?", (permit,)).fetchone() is None,
            "restore_permit_exists")
    connection.execute("INSERT INTO restore_permits VALUES (?,?,?,?,?,1)", (permit, backup, target, issuer, contract))
    return {"permit": permit, "contract": contract, "target": target}


def revoke(connection, args):
    fields(args, "permit", "issuer")
    permit, issuer = name(args["permit"]), name(args["issuer"])
    route = permit_row(connection, permit)
    require(route["issuer"] == issuer, "wrong_restore_authority")
    require(route["active"], "restore_permit_revoked")
    connection.execute("UPDATE restore_permits SET active=0 WHERE permit=?", (permit,))
    return {"permit": permit, "state": "revoked"}


def verify_route(connection, permit, backup, target):
    auth = permit_row(connection, permit)
    require(auth["backup"] == backup and auth["target"] == target, "restore_permit_scope_mismatch")
    require(auth["active"], "restore_permit_revoked")
    return auth


def same_application(connection, first, second):
    return connection.execute("""
        SELECT 1 FROM manifests a JOIN capture_runs ra ON ra.run=a.run,
                      manifests b JOIN capture_runs rb ON rb.run=b.run
        WHERE a.backup=? AND b.backup=? AND ra.app=rb.app
    """, (first, second)).fetchone() is not None


def build_mapping(connection, backup, target, raw):
    sources = images.members(connection, backup)
    capacity = dict(connection.execute("SELECT volume, capacity FROM target_volumes WHERE target=?", (target,)))
    require(isinstance(raw, dict) and set(raw) == sources.keys(), "restore_mapping_incomplete",
            required=sorted(sources))
    normal = {source: name(destination) for source, destination in raw.items()}
    require(len(set(normal.values())) == len(normal), "restore_target_alias")
    for source, destination in sorted(normal.items()):
        require(destination in capacity, "unknown_target_volume", volume=destination)
        length = len(sources[source]["image"].encode("utf-8"))
        require(capacity[destination] >= length, "insufficient_target_capacity",
                volume=destination, needed_bytes=length)
    return normal


def start(connection, args):
    fields(args, "job", "permit", "backup", "target", "owner", "mapping", "at", "previous", "switch")
    job, permit, backup, target, owner = (name(args[k]) for k in ("job", "permit", "backup", "target", "owner"))
    at = integer(args["at"])
    is_switch = args["switch"]
    require(type(is_switch) is bool, "invalid_switch")
    previous = None if args["previous"] is None else name(args["previous"])
    if is_switch:
        require(previous is not None, "switch_requires_previous_job")
    else:
        require(previous is None, "switch_requires_flag")
    target_info = target_row(connection, target)
    require(target_info["owner"] == owner, "wrong_target_owner")
    route = verify_route(connection, permit, backup, target)
    manifest = images.manifest(connection, backup)
    require(connection.execute("SELECT 1 FROM restore_jobs WHERE job=?", (job,)).fetchone() is None,
            "restore_job_exists")
    mapping = build_mapping(connection, backup, target, args["mapping"])
    published = connection.execute("SELECT * FROM restore_publications WHERE target=?", (target,)).fetchone()
    if is_switch:
        prior = one(connection, "SELECT * FROM restore_jobs WHERE job=?", (previous,), "unknown_previous_job",
                    job=previous)
        require(prior["target"] == target, "previous_job_not_on_target", target=target)
        require(prior["state"] == "released", "previous_job_not_current", state=prior["state"])
        require(published is not None and published["job"] == previous, "previous_job_not_current")
        require(route["contract"] == "service", "switch_requires_service_route")
        require(same_application(connection, prior["backup"], backup), "switch_application_mismatch")
        prior_mapping = {row["source_volume"]: row["target_volume"] for row in connection.execute(
            "SELECT source_volume, target_volume FROM restore_mappings WHERE job=?", (previous,))}
        require(prior_mapping == mapping, "switch_mapping_mismatch")
        require(connection.execute("SELECT 1 FROM restore_jobs WHERE target=? AND mode='switch' "
                                   "AND state NOT IN ('cancelled','released')", (target,)).fetchone() is None,
                "restore_switch_pending", target=target)
    else:
        require(published is None, "restore_target_published")
        require(connection.execute("SELECT 1 FROM restore_jobs WHERE target=? AND state NOT IN ('cancelled','released')",
                                   (target,)).fetchone() is None, "restore_target_claimed", target=target)
    accepted_epoch = serving_epoch(connection, target, published) if published is not None else None
    connection.execute("""INSERT INTO restore_jobs
        (job,permit,backup,target,manifest_digest,last_tick,state,mode,previous_job,accepted_epoch)
        VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (job, permit, backup, target, manifest["digest"], at, "copying", "switch" if is_switch else "fresh",
         previous, accepted_epoch))
    connection.executemany("INSERT INTO restore_mappings VALUES (?,?,?)",
                           ((job, source, destination) for source, destination in mapping.items()))
    return {"job": job, "manifest": manifest["digest"], "state": "copying", "mapping": mapping,
            "mode": "switch" if is_switch else "fresh",
            "previous_job": previous, "accepted_epoch": accepted_epoch}


def tick(row, at):
    require(at >= row["last_tick"], "restore_tick_regression", last_tick=row["last_tick"])


def cancel(connection, args):
    fields(args, "job", "owner", "at")
    job, owner, at = name(args["job"]), name(args["owner"]), integer(args["at"])
    row = job_row(connection, job)
    require(target_row(connection, row["target"])["owner"] == owner, "wrong_target_owner")
    require(row["state"] in ("copying", "checking", "ready"), "restore_cannot_cancel", state=row["state"])
    tick(row, at)
    connection.execute("UPDATE restore_jobs SET state='cancelled', last_tick=? WHERE job=?", (at, job))
    return {"job": job, "state": "cancelled"}


def copy_member(connection, args):
    fields(args, "job", "source", "destination", "receipt", "agent", "at", "observed_image")
    job, source, dest, receipt, agent = (name(args[k]) for k in ("job", "source", "destination", "receipt", "agent"))
    at = integer(args["at"])
    row = job_row(connection, job)
    require(target_row(connection, row["target"])["copy_agent"] == agent, "wrong_copy_agent")
    require(row["state"] == "copying", "restore_cannot_copy", state=row["state"])
    tick(row, at)
    mapping = one(connection, "SELECT target_volume FROM restore_mappings WHERE job=? AND source_volume=?",
                  (job, source), "source_not_mapped")
    require(mapping["target_volume"] == dest, "wrong_copy_destination", expected=mapping["target_volume"])
    require(connection.execute("SELECT 1 FROM staged_members WHERE receipt=?", (receipt,)).fetchone() is None,
            "copy_receipt_reused")
    require(connection.execute("SELECT 1 FROM staged_members WHERE job=? AND source_volume=?",
                               (job, source)).fetchone() is None, "member_already_staged")
    image = fields(args["observed_image"], "epoch", "data")
    image = {"epoch": integer(image["epoch"]), "data": application.parse_values(image["data"])}
    compared = images.members(connection, row["backup"])[source]["digest"]
    digest = application.fingerprint(image)
    require(digest == compared, "restore_readback_mismatch", expected=compared, observed=digest)
    connection.execute("INSERT INTO staged_members VALUES (?,?,?,?,?,?)", (job, source, receipt, at, encode(image), digest))
    missing = [entry[0] for entry in connection.execute("""
        SELECT m.source_volume FROM restore_mappings m LEFT JOIN staged_members s USING(job,source_volume)
        WHERE m.job=? AND s.receipt IS NULL ORDER BY m.source_volume
    """, (job,))]
    state = "copying" if missing else "checking"
    connection.execute("UPDATE restore_jobs SET last_tick=?, state=? WHERE job=?", (at, state, job))
    return {"job": job, "state": state, "missing": missing, "destination": dest}
