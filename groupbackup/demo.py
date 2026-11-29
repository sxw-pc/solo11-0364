"""Synthetic group capture and restore with observable refusals and recovery."""
from .application import fingerprint
from .contracts import decode
from .service import HANDLERS
from .store import dispatch


APP = {"app": "billing", "owner": "app-owner",
       "writers": [{"writer": "ingress", "agent": "front-agent"}, {"writer": "worker", "agent": "worker-agent"}],
       "volumes": [{"volume": "ledger", "data": {"revenue": 11}},
                   {"volume": "receipts", "data": {"issued": 1}}]}
TARGET = {"target": "disaster", "owner": "restore-owner", "copy_agent": "copyer", "hook_agent": "observer",
          "volumes": [{"volume": "dst-ledger", "capacity": 1024}, {"volume": "dst-receipts", "capacity": 1024}]}
MAPPING = {"ledger": "dst-ledger", "receipts": "dst-receipts"}
INITIAL = {item["volume"]: {"epoch": 0, "data": item["data"]} for item in APP["volumes"]}
COMMITTED = {"ledger": {"epoch": 1, "data": {"revenue": 16}},
             "receipts": {"epoch": 1, "data": {"issued": 2}}}


def hook_args(run, writer, at, epoch, verdict="quiesced", receipt=None):
    agents = {row["writer"]: row["agent"] for row in APP["writers"]}
    return {"run": run, "writer": writer, "agent": agents[writer], "at": at, "observed_epoch": epoch,
            "receipt": receipt or f"{run}-{writer}-{at}", "verdict": verdict}


def image_args(run, volume, at, content, image=None):
    return {"run": run, "volume": volume, "image": image or f"{run}-{volume}", "provider": "snapshot-provider",
            "at": at, "observed_epoch": content["epoch"], "observed_digest": fingerprint(content)}


def copy_args(job, volume, at, content, receipt=None):
    return {"job": job, "source": volume, "destination": MAPPING[volume], "receipt": receipt or f"{job}-{volume}",
            "agent": "copyer", "at": at, "observed_image": content}


def inspect(content):
    return {"checkpoints": {MAPPING[volume]: image["epoch"] for volume, image in content.items()},
            "totals": {MAPPING[volume]: sum(image["data"].values()) for volume, image in content.items()}}


def observe_args(job, hook, at, facts, receipt=None):
    return {"job": job, "agent": "observer", "receipt": receipt or f"{job}-{hook}-{at}",
            "hook": hook, "at": at, "observations": facts}


def demo(connection):
    results = {}

    def step(label, action, expected=None, **arguments):
        output = decode(dispatch(connection, HANDLERS, "demo-" + label, action, arguments))
        if output.get("code") != expected or output["ok"] != (expected is None):
            raise RuntimeError(f"unexpected fixture outcome for {label}: {output}")
        results[label] = output
        return output

    step("register", "create-application", **APP)
    step("capture", "start-capture", run="nightly", app="billing", owner="app-owner", at=1, freeze_budget=12)
    step("out-of-order", "observe-freeze", "freeze_order_violation", **hook_args("nightly", "worker", 2, 0))
    step("freeze-first", "observe-freeze", **hook_args("nightly", "ingress", 2, 0))
    step("premature-image", "capture-member", "freeze_barrier_incomplete", **image_args("nightly", "ledger", 3, INITIAL["ledger"]))
    step("late-commit", "write-application", app="billing", writer="worker", agent="worker-agent", transaction="invoice-2",
         expected_epoch=0, changes={"ledger": {"revenue": 16}, "receipts": {"issued": 2}})
    step("worker-busy", "observe-freeze", **hook_args("nightly", "worker", 4, 1, "busy"))
    step("freeze-barrier", "observe-freeze", **hook_args("nightly", "worker", 5, 1))
    step("old-image", "capture-member", "image_checkpoint_mismatch", **image_args("nightly", "ledger", 6, INITIAL["ledger"]))
    step("image-ledger", "capture-member", **image_args("nightly", "ledger", 6, COMMITTED["ledger"]))
    step("incomplete-seal", "seal-backup", "snapshot_members_missing", run="nightly", backup="set-1", owner="app-owner", at=7)
    step("image-receipts", "capture-member", **image_args("nightly", "receipts", 8, COMMITTED["receipts"]))
    step("seal", "seal-backup", run="nightly", backup="set-1", owner="app-owner", at=9)
    step("thaw-worker", "observe-thaw", **hook_args("nightly", "worker", 10, 1, "resumed"))
    step("thaw-ingress", "observe-thaw", **hook_args("nightly", "ingress", 11, 1, "resumed"))
    step("target", "register-target", **TARGET)
    step("authorize", "authorize-restore", permit="service", backup="set-1", target="disaster",
         contract="service", issuer="recovery-owner")
    step("restore", "start-restore", job="repair", permit="service", backup="set-1", target="disaster",
         owner="restore-owner", mapping=MAPPING, at=20, switch=False, previous=None)
    step("stale-copy", "copy-member", "restore_readback_mismatch", **copy_args("repair", "ledger", 21, INITIAL["ledger"]))
    for idx, (volume, image) in enumerate(COMMITTED.items()):
        step(f"copy-{volume}", "copy-member", **copy_args("repair", volume, 22 + idx, image))
    step("inspect", "observe-readiness", **observe_args("repair", "inspect-data", 24, inspect(COMMITTED)))
    probe = {"written": sorted(MAPPING.values()), "before_epoch": 1, "probe_epoch": 2, "rollback_epoch": 1}
    step("failed-probe", "observe-readiness", **observe_args("repair", "observe-transaction-probe", 25, {**probe, "rollback_epoch": 2}))
    step("blocked-release", "release-restore", "restore_not_ready", job="repair", owner="restore-owner", at=26)
    step("ready", "observe-readiness", **observe_args("repair", "observe-transaction-probe", 27, probe))
    step("released", "release-restore", job="repair", owner="restore-owner", at=28)
    step("available", "read-restored", target="disaster", volume="dst-ledger", key="revenue")
    return results
