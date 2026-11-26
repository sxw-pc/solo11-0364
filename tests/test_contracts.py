from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from groupbackup.audit import audit
from groupbackup.contracts import decode
from groupbackup.demo import INITIAL, MAPPING, inspect, observe_args
from groupbackup.service import HANDLERS
from groupbackup.store import dispatch, writable
from tests.support import LedgerCase


class BackupContracts(LedgerCase):
    def test_failed_multi_volume_write_rolls_back_first_member_and_checkpoint(self):
        self.app({"volume": "ledger", "data": {"x": 0}},
                 {"volume": "receipts", "data": {f"key{i}": i for i in range(128)}})
        values = {"app": "billing", "writer": "ingress", "agent": "front-agent", "transaction": "new",
                  "expected_epoch": 0}
        self.act("write-application", "volume_key_limit", **values, changes={"ledger": {"x": 99}, "receipts": {"extra": 1}})
        self.assertEqual(decode(self.connection.execute("SELECT image FROM app_volumes WHERE volume='ledger'")
                                .fetchone()[0]), {"epoch": 0, "data": {"x": 0}})
        self.assertEqual(self.connection.execute("SELECT count(*) FROM app_commits").fetchone()[0], 0)
        self.act("write-application", **values, changes={"ledger": {"x": 99}})
        for volume, image in self.connection.execute("SELECT volume,image FROM app_volumes"):
            self.assertEqual(decode(image)["epoch"], 1, volume)

    def test_concurrent_freeze_and_final_writer_have_one_valid_barrier(self):
        self.app()
        self.start()
        self.hook("ingress", 2)
        from groupbackup.demo import hook_args
        barrier = Barrier(2, timeout=5)

        def execute(command):
            action, arguments = command
            with writable(self.database) as connection:
                barrier.wait()
                return decode(dispatch(connection, HANDLERS, action, action, arguments))

        commands = [("observe-freeze", hook_args("run", "worker", 3, 0)),
                    ("write-application", {"app": "billing", "writer": "worker", "agent": "worker-agent",
                                           "transaction": "concurrent", "expected_epoch": 0,
                                           "changes": {"ledger": {"revenue": 22}}})]
        with ThreadPoolExecutor(max_workers=2) as workers:
            freeze, write = workers.map(execute, commands)
        self.assertNotEqual(freeze["ok"], write["ok"])
        if write["ok"]:
            self.assertEqual(freeze["code"], "stale_hook_checkpoint")
            self.hook("worker", 4, 1)
        else:
            self.assertEqual(write["code"], "writer_frozen")
        self.assertEqual({epoch for (epoch,) in self.connection.execute("SELECT epoch FROM frozen_members")},
                         {int(write["ok"])})
        self.assertTrue(audit(self.database, HANDLERS)["verified"])

    def test_target_mapping_scope_capacity_and_reservation(self):
        self.backup()
        self.target()
        self.target(target="small", volumes=[{"volume": "dst-ledger", "capacity": 1},
                                              {"volume": "dst-receipts", "capacity": 200}])
        self.permit()
        self.permit("inspection", target="small")
        self.restore(target="small", code="restore_permit_scope_mismatch")
        self.restore(target="small", permit="inspection", code="insufficient_target_capacity")
        self.restore(mapping={"ledger": "dst-ledger"}, code="restore_mapping_incomplete")
        self.restore(mapping={"ledger": "dst-ledger", "receipts": "dst-ledger"}, code="restore_target_alias")
        self.restore()
        self.restore(job="racer", code="restore_target_claimed")
        self.copy("ledger")
        self.act("cancel-restore", job="job", owner="restore-owner", at=23)
        self.restore(job="racer", at=24)
        self.copy("ledger", job="job", at=25, code="restore_cannot_copy")
        self.copy("ledger", job="racer", at=25)
        self.assertEqual(self.connection.execute("SELECT count(*) FROM staged_members").fetchone()[0], 2)

    def test_revoked_readiness_permit_blocks_publication_and_allows_fresh_claim(self):
        self.backup()
        self.target()
        self.permit()
        self.permit("inspection")
        self.restore()
        self.copy("ledger")
        self.copy("receipts", at=23)
        proof = {"written": sorted(MAPPING.values()), "before_epoch": 0, "probe_epoch": 1, "rollback_epoch": 0}
        self.act("observe-readiness", "restore_hook_order", **observe_args("job", "observe-transaction-probe", 24, proof))
        inspection = observe_args("job", "inspect-data", 24, inspect(INITIAL))
        self.act("observe-readiness", "wrong_readiness_agent", **{**inspection, "agent": "copyer"})
        self.act("observe-readiness", **inspection)
        self.act("observe-readiness", **observe_args("job", "observe-transaction-probe", 25, proof))
        self.act("revoke-restore", permit="service", issuer="recovery-owner")
        self.release(code="restore_permit_revoked")
        self.act("read-restored", "restore_not_released", target="disaster", volume="dst-ledger", key="revenue")
        self.act("cancel-restore", job="job", owner="restore-owner", at=30)
        self.restore(job="inspection", permit="inspection", at=31)

    def test_provider_image_identity_and_exact_capture_window(self):
        self.app()
        self.start(budget=7)
        self.hook("ingress", 2)
        self.hook("worker", 3, verdict="busy")
        self.hook("worker", 2, code="capture_tick_regression")
        self.hook("worker", 4)
        self.capture("ledger", at=5)
        from groupbackup.demo import image_args
        duplicate = image_args("run", "receipts", 6, INITIAL["receipts"], image="run-ledger")
        self.act("capture-member", "image_id_reused", **duplicate)
        self.capture("receipts", at=8)
        self.seal(at=8)
        self.hook("worker", 9, action="observe-thaw", verdict="resumed")
        self.hook("ingress", 15, action="observe-thaw", verdict="resumed")
        self.assertEqual(self.connection.execute("SELECT state FROM capture_runs").fetchone()[0], "closed")
