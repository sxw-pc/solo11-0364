from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from groupbackup.contracts import decode
from groupbackup.demo import APP, INITIAL, MAPPING, TARGET, copy_args, hook_args, image_args
from groupbackup.service import HANDLERS
from groupbackup.store import dispatch, writable


class LedgerCase(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.database = Path(directory.name) / "case.sqlite"
        self.connection = self.enterContext(writable(self.database))
        self.sequence = 0

    def act(self, action, code=None, **arguments):
        self.sequence += 1
        result = decode(dispatch(self.connection, HANDLERS, f"test-{self.sequence}", action, arguments))
        self.assertEqual(result.get("code"), code, result)
        self.assertEqual(result["ok"], code is None, result)
        return result

    def app(self, *volumes):
        self.act("create-application", **(APP if not volumes else {**APP, "volumes": list(volumes)}))

    def start(self, run="run", at=1, budget=40, code=None):
        return self.act("start-capture", code, run=run, app="billing", owner="app-owner", at=at, freeze_budget=budget)

    def hook(self, writer, tick, epoch=0, run="run", action="observe-freeze", verdict="quiesced", code=None):
        return self.act(action, code, **hook_args(run, writer, tick, epoch, verdict, f"capture-{self.sequence}"))

    def seal(self, run="run", backup="backup", at=10, code=None):
        return self.act("seal-backup", code, run=run, backup=backup, owner="app-owner", at=at)

    def capture(self, volume, at=8, run="run", content=None, code=None):
        return self.act("capture-member", code, **image_args(run, volume, at, content or INITIAL[volume]))

    def backup(self, run="run", backup="backup"):
        self.app()
        self.start(run=run)
        self.hook("ingress", 2, run=run)
        self.hook("worker", 3, run=run)
        self.capture("ledger", at=4, run=run)
        self.capture("receipts", at=5, run=run)
        self.seal(run=run, backup=backup)
        self.hook("worker", 11, run=run, action="observe-thaw", verdict="resumed")
        self.hook("ingress", 12, run=run, action="observe-thaw", verdict="resumed")

    def target(self, **overrides):
        return self.act("register-target", **{**TARGET, **overrides})

    def permit(self, contract="service", backup="backup", target="disaster"):
        authority = "archive-owner" if contract == "inspection" else "recovery-owner"
        return self.act("authorize-restore", permit=contract, backup=backup, target=target, contract=contract,
                        issuer=authority)

    def restore(self, job="job", permit="service", backup="backup", mapping=MAPPING, target="disaster", at=21,
                switch=False, previous=None, code=None):
        return self.act("start-restore", code, job=job, permit=permit, backup=backup, target=target,
                        owner="restore-owner", mapping=mapping, at=at, switch=switch, previous=previous)

    def copy(self, volume, at=22, job="job", content=None, code=None):
        return self.act("copy-member", code, **copy_args(job, volume, at, content or INITIAL[volume], f"copy-{self.sequence}"))

    def release(self, job="job", at=40, code=None):
        return self.act("release-restore", code, job=job, owner="restore-owner", at=at)
