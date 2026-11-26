"""An ordered, timed application barrier with recorded thaw and abort paths."""
from . import application
from .contracts import choice, encode, fields, integer, name, one, require


def run_row(connection, run):
    return one(connection, "SELECT * FROM capture_runs WHERE run=?", (run,), "unknown_capture", run=run)


def at_or_after(row, at):
    require(at >= row["last_tick"], "capture_tick_regression", last_tick=row["last_tick"])


def within_window(row, at):
    at_or_after(row, at)
    require(at <= row["deadline"], "freeze_window_expired", deadline=row["deadline"])


def stamp(connection, run, at):
    connection.execute("UPDATE capture_runs SET last_tick=? WHERE run=?", (at, run))


def start(connection, args):
    fields(args, "run", "app", "owner", "at", "freeze_budget")
    run, app, owner = (name(args[key]) for key in ("run", "app", "owner"))
    at = integer(args["at"])
    budget = integer(args["freeze_budget"], 1, 1000)
    require(application.app_row(connection, app)["owner"] == owner, "wrong_application_owner")
    require(connection.execute("SELECT 1 FROM capture_runs WHERE run=?", (run,)).fetchone() is None, "capture_exists")
    active = connection.execute("SELECT run FROM capture_runs WHERE app=? AND state <> 'closed'", (app,)).fetchone()
    require(active is None, "application_capture_active", active_run=active["run"] if active else None)
    connection.execute("INSERT INTO capture_runs VALUES (?,?,?,?,?,NULL,'freezing',NULL)",
                       (run, app, at, at + budget, at))
    return {"run": run, "state": "freezing", "deadline": at + budget}


def get_observation(connection, args, action):
    fields(args, "run", "writer", "agent", "receipt", "at", "observed_epoch", "verdict")
    run, writer, agent, receipt = (name(args[key]) for key in ("run", "writer", "agent", "receipt"))
    at, epoch = integer(args["at"]), integer(args["observed_epoch"])
    verdict = choice(args["verdict"], "busy", "quiesced" if action == "freeze" else "resumed")
    row = run_row(connection, run)
    app = application.app_row(connection, row["app"])
    role = application.writer_row(connection, row["app"], writer)
    require(agent == role["agent"], "wrong_hook_agent")
    require(epoch == app["epoch"], "stale_hook_checkpoint", observed=epoch, current=app["epoch"])
    require(connection.execute("SELECT 1 FROM capture_hooks WHERE receipt=?", (receipt,)).fetchone() is None,
            "hook_receipt_reused")
    return row, role, receipt, at, epoch, verdict


def save_hook(connection, row, role, receipt, at, epoch, verdict, action):
    connection.execute("INSERT INTO capture_hooks VALUES (?,?,?,?,?,?,?,?)",
                       (receipt, row["run"], role["writer"], role["agent"], action, verdict, at, epoch))
    stamp(connection, row["run"], at)


def next_unfrozen(connection, app):
    return connection.execute("""
        SELECT writer FROM app_writers WHERE app=? AND frozen_by IS NULL ORDER BY position LIMIT 1
    """, (app,)).fetchone()


def freeze(connection, args):
    row, role, receipt, at, epoch, verdict = get_observation(connection, args, "freeze")
    run, app, writer = row["run"], row["app"], role["writer"]
    require(row["state"] == "freezing", "capture_cannot_freeze", state=row["state"])
    within_window(row, at)
    next_writer = next_unfrozen(connection, app)["writer"]
    require(writer == next_writer, "freeze_order_violation", expected=next_writer)
    save_hook(connection, row, role, receipt, at, epoch, verdict, "freeze")
    if verdict == "busy":
        return {"run": run, "writer": writer, "decision": "freeze_blocked", "state": "freezing"}
    connection.execute("UPDATE app_writers SET frozen_by=? WHERE app=? AND writer=?", (run, app, writer))
    if next_unfrozen(connection, app) is not None:
        return {"run": run, "writer": writer, "state": "freezing"}
    images = application.member_images(connection, app)
    for volume, image in images.items():
        require(image["epoch"] == epoch, "inconsistent_application_checkpoint", volume=volume)
        connection.execute("INSERT INTO frozen_members VALUES (?,?,?,?,?)",
                           (run, volume, epoch, encode(image), application.fingerprint(image)))
    connection.execute("UPDATE capture_runs SET state='frozen', barrier_epoch=? WHERE run=?", (epoch, run))
    return {"run": run, "writer": writer, "state": "frozen", "barrier_epoch": epoch,
            "members": {volume: application.fingerprint(image) for volume, image in images.items()}}


def next_frozen(connection, run):
    return connection.execute("SELECT writer FROM app_writers WHERE frozen_by=? ORDER BY position DESC LIMIT 1",
                              (run,)).fetchone()


def abort(connection, args):
    fields(args, "run", "owner", "at")
    run, owner, at = name(args["run"]), name(args["owner"]), integer(args["at"])
    row = run_row(connection, run)
    require(application.app_row(connection, row["app"])["owner"] == owner, "wrong_application_owner")
    require(row["state"] in ("freezing", "frozen"), "capture_cannot_abort", state=row["state"])
    at_or_after(row, at)
    state = "aborting" if next_frozen(connection, run) else "closed"
    connection.execute("UPDATE capture_runs SET state=?, disposition='aborted', last_tick=? WHERE run=?", (state, at, run))
    return {"run": run, "state": state, "disposition": "aborted"}


def thaw(connection, args):
    row, role, receipt, at, epoch, verdict = get_observation(connection, args, "thaw")
    run, app, writer = row["run"], row["app"], role["writer"]
    require(row["state"] in ("sealed", "aborting"), "capture_cannot_thaw", state=row["state"])
    at_or_after(row, at)
    expected = next_frozen(connection, run)["writer"]
    require(writer == expected, "thaw_order_violation", expected=expected)
    save_hook(connection, row, role, receipt, at, epoch, verdict, "thaw")
    if verdict == "busy":
        return {"run": run, "writer": writer, "decision": "thaw_blocked", "state": row["state"]}
    connection.execute("UPDATE app_writers SET frozen_by=NULL WHERE app=? AND writer=?", (app, writer))
    if next_frozen(connection, run) is not None:
        return {"run": run, "writer": writer, "state": row["state"]}
    connection.execute("UPDATE capture_runs SET state='closed' WHERE run=?", (run,))
    return {"run": run, "writer": writer, "state": "closed", "disposition": row["disposition"]}
