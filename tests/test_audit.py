from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


class OfflineLedger(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.db = self.root / "demo.sqlite"

    def cli(self, *arguments, path=None, status=0):
        result = subprocess.run([sys.executable, "-B", "-m", "groupbackup", "--db", str(path or self.db), *arguments],
                                capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, status, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def tamper(self, statement, params=()):
        clone = self.root / "probe.sqlite"
        clone.write_bytes(self.db.read_bytes())
        with closing(sqlite3.connect(clone)) as connection:
            connection.execute(statement, params)
            connection.commit()
        before = clone.read_bytes()
        result = self.cli("audit", path=clone, status=1)
        self.assertFalse(result["verified"])
        self.assertEqual(clone.read_bytes(), before)
        return result["differences"]

    def test_demo_replays_every_decision_and_read_commands_leave_bytes_alone(self):
        demo = self.cli("demo")
        self.assertEqual(demo["incomplete-seal"]["code"], "snapshot_members_missing")
        self.assertEqual(demo["failed-probe"]["verdict"], "failed")
        self.assertEqual(demo["available"]["value"], 16)
        before = self.db.read_bytes()
        original = self.cli("snapshot")
        report = self.cli("audit")
        self.assertEqual(report["commands"], len(demo))
        self.assertEqual(report["projections"], sorted(original))
        self.assertEqual(self.cli("snapshot"), original)
        self.assertEqual(self.db.read_bytes(), before)
        self.assertEqual(self.cli("demo"), demo)
        self.assertEqual(self.cli("audit"), report)

    def test_audit_detects_projection_deletion_and_original_tampering(self):
        self.cli("demo")
        for table in ("app_commits", "capture_hooks", "restore_hook_runs"):
            differences = self.tamper(f"DELETE FROM {table}")
            self.assertIn({"table": table, "code": "projection_rows_mismatch"}, differences)
        codes = {row["code"] for row in self.tamper("DELETE FROM command_journal WHERE sequence = 1")}
        self.assertIn("journal_head_mismatch", codes)
        codes = {row["code"] for row in self.tamper(
            "UPDATE command_journal SET outcome=? WHERE sequence = 1", ('{"ok":true}',))}
        self.assertIn("original_outcome_mismatch", codes)
        codes = {row["code"] for row in self.tamper(
            "DELETE FROM command_journal WHERE sequence = (SELECT max(sequence) FROM command_journal)")}
        self.assertIn("journal_head_mismatch", codes)

    def test_snapshot_never_creates_database_and_unknown_requests_are_idempotent(self):
        self.cli("snapshot", status=2)
        self.assertFalse(self.db.exists())
        bad = self.cli("command", "release-restore", "request-1", '{"owner":"a","job":"x","at":1}', status=2)
        retry = self.cli("command", "release-restore", "request-1", '{"at":1,"job":"x","owner":"a"}', status=2)
        self.assertEqual(bad, retry)
        self.assertEqual(self.cli("command", "release-restore", "request-1", '{}', status=2)["code"], "request_id_conflict")
        self.assertEqual(self.cli("audit")["commands"], 1)
