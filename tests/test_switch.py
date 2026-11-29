from groupbackup.audit import audit
from groupbackup.demo import (COMMITTED, INITIAL, MAPPING, copy_args, hook_args, image_args, inspect,
                              observe_args)
from groupbackup.service import HANDLERS
from tests.support import LedgerCase

# Candidate archive at checkpoint 2: ledger holds revenue 12 and recovery_marker 9.
CANDIDATE = {"ledger": {"epoch": 2, "data": {"revenue": 12, "recovery_marker": 9}},
             "receipts": {"epoch": 2, "data": {"issued": 2}}}
CANDIDATE_MARKER = 9
FIRST_PROBE = {"written": sorted(MAPPING.values()), "before_epoch": 1, "probe_epoch": 2, "rollback_epoch": 1}
SWITCH_PROBE = {"written": sorted(MAPPING.values()), "before_epoch": 2, "probe_epoch": 3, "rollback_epoch": 2}


class SwitchFixture(LedgerCase):
    def served_old(self):
        """Publish the demo 'repair' job at checkpoint 1, then write revenue=31 and marker=3."""
        self.app()
        self.start(run="first", at=1)
        self.hook("ingress", 2, run="first")
        self.act("write-application", app="billing", writer="worker", agent="worker-agent",
                 transaction="late", expected_epoch=0,
                 changes={"ledger": {"revenue": 16}, "receipts": {"issued": 2}})
        self.hook("worker", 3, 1, run="first")
        self.capture("ledger", at=4, run="first", content=COMMITTED["ledger"])
        self.capture("receipts", at=5, run="first", content=COMMITTED["receipts"])
        self.seal(run="first", backup="old", at=6)
        self.hook("worker", 7, 1, run="first", action="observe-thaw", verdict="resumed")
        self.hook("ingress", 8, 1, run="first", action="observe-thaw", verdict="resumed")
        self.target()
        self.act("authorize-restore", permit="first", backup="old", target="disaster",
                 contract="service", issuer="recovery-owner")
        self.restore(job="repair", permit="first", backup="old", at=20)
        for index, (volume, image) in enumerate(COMMITTED.items()):
            self.act("copy-member", **copy_args("repair", volume, 21 + index, image))
        self.act("observe-readiness", **observe_args("repair", "inspect-data", 23, inspect(COMMITTED)))
        self.act("observe-readiness", **observe_args("repair", "observe-transaction-probe", 24, FIRST_PROBE))
        self.assertEqual(self.act("release-restore", job="repair", owner="restore-owner", at=25)["epoch"], 1)
        seed = self.act("write-restored", target="disaster", owner="restore-owner", operation="seed",
                        expected_epoch=1, changes={"dst-ledger": {"revenue": 31, "recovery_marker": 3}})
        self.assertEqual(seed["epoch"], 2)
        self.assertEqual(self.old_values(), ([31, 3, 2], {2}))

    def archived_candidate(self):
        """Seal a checkpoint-2 backup of the same application while the old job keeps serving."""
        self.act("write-application", app="billing", writer="worker", agent="worker-agent",
                 transaction="candidate", expected_epoch=1,
                 changes={"ledger": {"revenue": 12, "recovery_marker": CANDIDATE_MARKER}})
        self.start(run="second", at=30)
        self.hook("ingress", 31, 2, run="second")
        self.hook("worker", 32, 2, run="second")
        self.act("capture-member", **image_args("second", "ledger", 33, CANDIDATE["ledger"]))
        self.act("capture-member", **image_args("second", "receipts", 34, CANDIDATE["receipts"]))
        self.seal(run="second", backup="candidate", at=35)
        self.hook("worker", 36, 2, run="second", action="observe-thaw", verdict="resumed")
        self.hook("ingress", 37, 2, run="second", action="observe-thaw", verdict="resumed")
        self.act("authorize-restore", permit="second", backup="candidate", target="disaster",
                 contract="service", issuer="recovery-owner")

    def ready_switch(self, at=40, ledger_only=False):
        """Accept the switch; publication must be refused until every readback and probe exists."""
        result = self.restore(job="switch", permit="second", backup="candidate", at=at,
                              switch=True, previous="repair")
        self.assertEqual((result["accepted_epoch"], result["previous_job"]), (2, "repair"))
        self.act("copy-member", **copy_args("switch", "ledger", at + 1, CANDIDATE["ledger"]))
        if ledger_only:
            self.release(job="switch", at=at + 2, code="restore_not_ready")
            self.assertEqual(self.old_values(), ([31, 3, 2], {2}))
            self.assertEqual(self.connection.execute(
                "SELECT job FROM restore_publications").fetchone()[0], "repair")
        self.act("copy-member", **copy_args("switch", "receipts", at + 3, CANDIDATE["receipts"]))
        self.act("observe-readiness", **observe_args("switch", "inspect-data", at + 4, inspect(CANDIDATE)))
        self.act("observe-readiness", **observe_args("switch", "observe-transaction-probe", at + 5, SWITCH_PROBE))

    def old_values(self):
        rows = [self.act("read-restored", target="disaster", volume=volume, key=key)
                for volume, key in (("dst-ledger", "revenue"), ("dst-ledger", "recovery_marker"),
                                    ("dst-receipts", "issued"))]
        return [row["value"] for row in rows], {row["epoch"] for row in rows}


class GroupSwitch(SwitchFixture):
    def test_switch_carries_confirmed_old_service_writes_in_one_commit(self):
        self.served_old()
        self.archived_candidate()
        self.ready_switch(ledger_only=True)
        marker = self.act("write-restored", target="disaster", owner="restore-owner", operation="issued-7",
                          expected_epoch=2, changes={"dst-receipts": {"issued": 7}})
        self.assertEqual(marker["epoch"], 3)
        self.assertEqual(self.old_values(), ([31, 3, 7], {3}))
        published = self.act("release-restore", job="switch", owner="restore-owner", at=50)
        self.assertEqual((published["mode"], published["serving_job"], published["previous_job"]),
                         ("switch", "switch", "repair"))
        self.assertEqual((published["accepted_epoch"], published["previous_epoch"], published["archive_epoch"]),
                         (2, 3, 2))
        self.assertEqual(published["epoch"], 4)
        self.assertEqual([entry["operation"] for entry in published["carried"]], ["issued-7"])
        self.assertEqual(self.old_values(), ([12, CANDIDATE_MARKER, 7], {4}))
        # A stale checkpoint is refused; a fresh one advances both volumes together.
        self.act("write-restored", "restored_epoch_conflict", target="disaster", owner="restore-owner",
                 operation="stale", expected_epoch=3, changes={"dst-receipts": {"issued": 8}})
        self.assertEqual(self.old_values(), ([12, CANDIDATE_MARKER, 7], {4}))
        moved = self.act("write-restored", target="disaster", owner="restore-owner", operation="issued-8",
                         expected_epoch=4, changes={"dst-receipts": {"issued": 8}})
        self.assertEqual(moved["epoch"], 5)
        self.assertEqual(self.old_values(), ([12, CANDIDATE_MARKER, 8], {5}))
        self.assertTrue(audit(self.database, HANDLERS)["verified"])

    def test_switch_refuses_whole_transaction_when_old_value_was_a_precondition(self):
        self.served_old()
        self.archived_candidate()
        self.ready_switch()
        combined = self.act("write-restored", target="disaster", owner="restore-owner", operation="bulk",
                            expected_epoch=2, changes={"dst-ledger": {"revenue": 40},
                                                       "dst-receipts": {"issued": 7}})
        self.assertEqual(combined["epoch"], 3)
        refused = self.release(job="switch", at=50, code="switch_conflict")
        self.assertEqual(refused["serving_job"], "repair")
        self.assertEqual([(row["operation"], row["volume"], row["key"], row["staged"], row["accepted"])
                          for row in refused["conflicts"]], [("bulk", "dst-ledger", "revenue", 12, 31)])
        # The old job keeps serving at checkpoint 3 with its own values.
        self.assertEqual(self.old_values(), ([40, 3, 7], {3}))
        self.assertEqual(self.connection.execute("SELECT job FROM restore_publications").fetchone()[0], "repair")

    def test_only_one_pending_switch_and_only_the_target_owner_may_name_the_serving_job(self):
        self.served_old()
        self.archived_candidate()
        wrong_owner = self.act("start-restore", "wrong_target_owner", job="switch", permit="second",
                               backup="candidate", target="disaster", owner="other", mapping=MAPPING,
                               at=40, switch=True, previous="repair")
        self.assertIsNone(wrong_owner.get("accepted_epoch"))
        self.restore(job="switch", permit="second", backup="candidate", at=40, switch=True, previous=None,
                     code="switch_requires_previous_job")
        self.restore(job="switch", permit="second", backup="candidate", at=40, switch=True, previous="ghost",
                     code="unknown_previous_job")
        self.restore(job="switch", permit="second", backup="candidate", at=40, switch=True, previous="repair")
        self.restore(job="switch-again", permit="second", backup="candidate", at=41, switch=True,
                     previous="repair", code="restore_switch_pending")
        self.restore(job="fresh", permit="second", backup="candidate", at=42, code="restore_target_published")

    def test_cancelled_pending_switch_leaves_the_old_job_serving(self):
        self.served_old()
        self.archived_candidate()
        self.restore(job="switch", permit="second", backup="candidate", at=40, switch=True, previous="repair")
        self.act("cancel-restore", job="switch", owner="restore-owner", at=41)
        self.assertEqual(self.old_values(), ([31, 3, 2], {2}))
        self.assertEqual(self.connection.execute("SELECT job FROM restore_publications").fetchone()[0], "repair")
        # The slot is free and the old checkpoint is still the acceptance point.
        again = self.restore(job="retry-switch", permit="second", backup="candidate", at=42,
                             switch=True, previous="repair")
        self.assertEqual(again["accepted_epoch"], 2)

    def test_switch_scope_requires_same_application_mapping_and_service_route(self):
        self.served_old()
        self.archived_candidate()
        self.act("authorize-restore", permit="inspect", backup="candidate", target="disaster",
                 contract="inspection", issuer="archive-owner")
        self.restore(job="switch", permit="inspect", backup="candidate", at=40, switch=True,
                     previous="repair", code="switch_requires_service_route")
        self.restore(job="switch", permit="second", backup="candidate", at=40, switch=True, previous="repair",
                     mapping={"ledger": "dst-receipts", "receipts": "dst-ledger"}, code="switch_mapping_mismatch")
        self.restore(job="switch", permit="second", backup="candidate", at=40, switch=True, previous="repair")
        self.restore(job="second-switch", permit="second", backup="candidate", at=43, switch=True,
                     previous="repair", code="restore_switch_pending")

    def test_switch_refuses_a_backup_from_a_different_application(self):
        self.served_old()
        self.archived_candidate()
        other = {"app": "other", "owner": "app-owner",
                 "writers": [{"writer": "w", "agent": "a"}],
                 "volumes": [{"volume": "ledger", "data": {"revenue": 1}}, {"volume": "receipts", "data": {"issued": 1}}]}
        self.act("create-application", **other)
        self.act("start-capture", run="foreign", app="other", owner="app-owner", at=38, freeze_budget=40)
        self.act("observe-freeze", run="foreign", writer="w", agent="a", receipt="foreign-freeze", at=39,
                 observed_epoch=0, verdict="quiesced")
        self.act("capture-member", **image_args("foreign", "ledger", 40, {"epoch": 0, "data": {"revenue": 1}}))
        self.act("capture-member", **image_args("foreign", "receipts", 41, {"epoch": 0, "data": {"issued": 1}}))
        self.act("seal-backup", run="foreign", backup="foreign", owner="app-owner", at=42)
        self.act("authorize-restore", permit="foreign", backup="foreign", target="disaster",
                 contract="service", issuer="recovery-owner")
        self.restore(job="switch", permit="foreign", backup="foreign", at=43, switch=True,
                     previous="repair", code="switch_application_mismatch")
