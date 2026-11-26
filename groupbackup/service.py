"""Original commands used by operators and by audit replay."""
from . import application, freezing, images, ingress, readiness, restore


HANDLERS = {
    "create-application": application.create,
    "write-application": application.transaction,
    "start-capture": freezing.start,
    "observe-freeze": freezing.freeze,
    "capture-member": images.capture,
    "seal-backup": images.seal,
    "abort-capture": freezing.abort,
    "observe-thaw": freezing.thaw,
    "register-target": restore.register_target,
    "authorize-restore": restore.authorize,
    "revoke-restore": restore.revoke,
    "start-restore": restore.start,
    "cancel-restore": restore.cancel,
    "copy-member": restore.copy_member,
    "observe-readiness": readiness.observe,
    "release-restore": readiness.release,
    "read-restored": ingress.read,
    "write-restored": ingress.write,
}
