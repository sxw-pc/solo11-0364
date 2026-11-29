from groupbackup.audit import audit
from groupbackup.contracts import decode
from groupbackup.demo import COMMITTED, INITIAL, MAPPING, copy_args, inspect, observe_args
from groupbackup.service import HANDLERS
from groupbackup.store import dispatch, writable
from tests.support import LedgerCase


class VerticalBackup(LedgerCase):
    def test_late_writer_checkpoint_flows_into_all_images_then_ready_restore(self):
        self.app()
        self.start()
        self.hook("worker", 2, code="freeze_order_violation")
        self.hook("ingress", 2)
        self.capture("ledger", at=3, code="freeze_barrier_incomplete")
        changes = {volume: image["data"] for volume, image in COMMITTED.items()}
        self.act("write-application", "writer_frozen", app="billing", writer="ingress", agent="front-agent",
                 transaction="tx", expected_epoch=0, changes=changes)
        self.act("write-application", app="billing", writer="worker", agent="worker-agent", transaction="tx",
                 expected_epoch=0, changes=changes)
        self.hook("worker", 4, code="stale_hook_checkpoint")
        self.assertEqual(self.hook("worker", 5, 1)["barrier_epoch"], 1)
        self.capture("ledger", at=6, code="image_checkpoint_mismatch")
        self.capture("ledger", at=6, content=COMMITTED["ledger"])
        self.seal(at=7, code="snapshot_members_missing")
        self.capture("receipts", at=8, content=COMMITTED["receipts"])
        saved = self.seal(at=9)
        self.assertEqual(saved["epoch"], 1)
        self.hook("ingress", 10, 1, action="observe-thaw", verdict="resumed", code="thaw_order_violation")
        self.hook("worker", 10, 1, action="observe-thaw", verdict="resumed")
        self.act("write-application", app="billing", writer="worker", agent="worker-agent", transaction="tx-later",
                 expected_epoch=1, changes={"ledger": {"revenue": 100}})
        self.hook("ingress", 11, 2, action="observe-thaw", verdict="resumed")
        self.target()
        self.permit()
        self.restore()
        self.copy("ledger", code="restore_readback_mismatch")
        self.copy("ledger", content=COMMITTED["ledger"])
        self.copy("receipts", at=23, content=COMMITTED["receipts"])
        wrong = {**inspect(COMMITTED), "totals": {"dst-ledger": 100, "dst-receipts": 2}}
        result = self.act("observe-readiness", **observe_args("job", "inspect-data", 24, wrong))
        self.assertEqual(result["verdict"], "failed")
        self.release(at=25, code="restore_not_ready")
        self.act("observe-readiness", **observe_args("job", "inspect-data", 26, inspect(COMMITTED)))
        probe = {"written": ["dst-ledger", "dst-receipts"], "before_epoch": 1, "probe_epoch": 2, "rollback_epoch": 1}
        self.act("observe-readiness", **observe_args("job", "observe-transaction-probe", 27, probe))
        self.assertEqual(self.release()["epoch"], 1)
        restored = self.act("read-restored", target="disaster", volume="dst-ledger", key="revenue")
        self.assertEqual(restored["value"], 16)
        self.assertTrue(audit(self.database, HANDLERS)["verified"])

    def test_partial_expired_group_aborts_and_only_fresh_group_can_restore(self):
        self.app()
        self.start(budget=5)
        self.hook("ingress", 2)
        self.hook("worker", 3)
        self.capture("ledger", at=4)
        self.capture("receipts", at=7, code="freeze_window_expired")
        self.seal(at=7, code="freeze_window_expired")
        self.act("abort-capture", run="run", owner="app-owner", at=7)
        self.start(run="retry", at=8, code="application_capture_active")
        self.hook("worker", 8, action="observe-thaw", verdict="busy")
        self.hook("worker", 9, action="observe-thaw", verdict="resumed")
        self.hook("ingress", 10, action="observe-thaw", verdict="resumed")
        self.target()
        self.act("authorize-restore", "unknown_backup", permit="service", backup="backup", target="disaster",
                 contract="service", issuer="recovery-owner")
        self.start(run="retry", at=11)
        self.hook("ingress", 12, run="retry")
        self.hook("worker", 13, run="retry")
        self.capture("ledger", at=14, run="retry")
        self.seal(run="retry", at=15, code="snapshot_members_missing")
        self.capture("receipts", at=16, run="retry")
        self.seal(run="retry", at=17)
        self.permit()
        self.assertEqual(self.restore()["state"], "copying")
        self.assertEqual([tuple(row) for row in self.connection.execute(
            "SELECT run, disposition FROM capture_runs ORDER BY run")], [("retry", "sealed"), ("run", "aborted")])

    def test_same_group_and_target_authorize_different_real_restored_access(self):
        self.backup()
        self.target()
        self.permit("inspection")
        self.permit("service")
        request = {"job": "job", "backup": "backup", "target": "disaster", "owner": "restore-owner",
                   "mapping": MAPPING, "at": 30, "switch": False, "previous": None}
        write = {"target": "disaster", "owner": "restore-owner", "operation": "a1", "expected_epoch": 0,
                 "changes": {"dst-ledger": {"revenue": 31}}}
        for route, hook, details, ingress, allowed, final in (
            ("inspection", "observe-write-fence", {"refused_writes": sorted(MAPPING.values()), "granted_writes": []},
             "read-only", False, 11),
            ("service", "observe-transaction-probe", {"written": sorted(MAPPING.values()), "before_epoch": 0,
                                                      "probe_epoch": 1, "rollback_epoch": 0}, "read-write", True, 31),
        ):
            with self.subTest(route=route), writable(":memory:") as branch:
                self.connection.backup(branch)

                def action(request_id, action, arguments):
                    return decode(dispatch(branch, HANDLERS, request_id, action, arguments))

                self.assertTrue(action("start", "start-restore", {**request, "permit": route})["ok"])
                for volume, image in INITIAL.items():
                    self.assertTrue(action("copy-" + volume, "copy-member", copy_args("job", volume, 31, image))["ok"])
                self.assertEqual(action("inspect", "observe-readiness", observe_args("job", "inspect-data", 32,
                                                                                   inspect(INITIAL)))["verdict"], "verified")
                self.assertEqual(action("prove", "observe-readiness", observe_args("job", hook, 33, details))["state"], "ready")
                self.assertEqual(action("release", "release-restore", {"job": "job", "owner": "restore-owner", "at": 34})
                                 ["ingress"], ingress)
                output = action("write", "write-restored", write)
                self.assertEqual(output["ok"], allowed)
                self.assertEqual(output.get("code"), None if allowed else "restore_writes_fenced")
                readback = action("read", "read-restored", {"target": "disaster", "volume": "dst-ledger", "key": "revenue"})
                self.assertEqual(readback["value"], final)
                self.assertEqual(readback["epoch"], int(allowed))
                original = branch.execute("SELECT image FROM frozen_members WHERE volume='ledger'").fetchone()[0]
                self.assertEqual(decode(original)["data"]["revenue"], 11)
