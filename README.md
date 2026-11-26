# Application-Consistent Backup Groups

An offline runbook simulator for capturing a multi-volume application under ordered writer hooks and returning a staged restore to service. It uses synthetic application data, separate hook identities, and integer observation ticks. All changes occur in the local SQLite database.

## Run locally

```sh
python -B -m groupbackup --db demo.sqlite demo
python -B -m groupbackup --db demo.sqlite snapshot manifest_members
python -B -m groupbackup --db demo.sqlite snapshot restore_publications
python -B -m groupbackup --db demo.sqlite audit
python -B -m unittest discover -s tests -t . -v
```

Python 3.11+ and bundled SQLite are sufficient. Run `python -B -m groupbackup --db FILE command ACTION REQUEST_ID JSON` for a command. Supply `-` to read JSON from stdin. An identical request ID returns its original receipt, including rejection. A changed input needs a new request ID. Refusals exit 2 and audit mismatches exit 1.

## Application and capture

| Command | JSON fields |
| --- | --- |
| `create-application` | `app`, `owner`, `writers`, `volumes` |
| `write-application` | `app`, `writer`, `agent`, `transaction`, `expected_epoch`, `changes` |
| `start-capture` | `run`, `app`, `owner`, `at`, `freeze_budget` |
| `observe-freeze` and `observe-thaw` | `run`, `writer`, `agent`, `receipt`, `at`, `observed_epoch`, `verdict` |
| `capture-member` | `run`, `volume`, `image`, `provider`, `at`, `observed_epoch`, `observed_digest` |
| `seal-backup` | `run`, `backup`, `owner`, `at` |
| `abort-capture` | `run`, `owner`, `at` |

`writers` is a list of `{writer, agent}` in freeze order. `volumes` is a list of `{volume, data}` with at least two members. Each `data` is a map of named integer values. `changes` maps volume names to the keys and values to update. A successful write advances the shared application checkpoint on every volume atomically. Writers may continue until their own freeze receipt arrives.

Use `quiesced` to acknowledge a freeze and `resumed` to acknowledge a thaw. `busy` records a negative hook result without advancing the hook order. A freeze acknowledgment observes the current application checkpoint. The final acknowledgment pins every volume at that checkpoint. Member image receipts are accepted from `snapshot-provider` and must match the pinned volume's digest and epoch. The digest is SHA-256 over compact, sorted JSON for `{epoch, data}`, as returned by the final freeze. Each member has its own immutable image ID. A complete manifest is sealed within the freeze window, including its last tick. After sealing or abort, thaw in reverse order. Aborting preserves partial evidence. Thaw remains available after expiry. A second group waits for all held writers to resume.

## Restore and ingress

| Command | JSON fields |
| --- | --- |
| `register-target` | `target`, `owner`, `copy_agent`, `hook_agent`, `volumes` |
| `authorize-restore` | `permit`, `backup`, `target`, `contract`, `issuer` |
| `revoke-restore` | `permit`, `issuer` |
| `start-restore` | `job`, `permit`, `backup`, `target`, `owner`, `mapping`, `at` |
| `cancel-restore` | `job`, `owner`, `at` |
| `copy-member` | `job`, `source`, `destination`, `receipt`, `agent`, `at`, `observed_image` |
| `observe-readiness` | `job`, `agent`, `receipt`, `hook`, `at`, `observations` |
| `release-restore` | `job`, `owner`, `at` |
| `read-restored` | `target`, `volume`, `key` |
| `write-restored` | `target`, `owner`, `operation`, `expected_epoch`, `changes` |

Target volumes declare `{volume, capacity}` in canonical image bytes. A job maps each source member to a distinct destination with enough capacity. It claims the target until cancelled or published. A cancelled job preserves its staged evidence and cannot reopen. Readback uses the full `{epoch, data}` image and must match the corresponding manifest digest. A target's copy agent and application hook agent have different identities.

After all copies, the first readiness hook is `inspect-data`. Its `observations` include `checkpoints` and `totals`, each keyed by destination volume. A failed observation remains in the record while the same hook can be retried with a fresh receipt. A route authorized by `archive-owner` requires `observe-write-fence` with `refused_writes` covering every destination and empty `granted_writes`. Releasing it opens read-only inspection. A route authorized by `recovery-owner` requires `observe-transaction-probe` with `written`, `before_epoch`, `probe_epoch`, and `rollback_epoch`. A successful probe reaches every destination and rolls back to the original checkpoint. Releasing it opens read-write service. Publication rechecks permission and exposes the complete staged set atomically. Subsequent writes change the restored copy and advance its checkpoint. The archived group remains immutable.

Snapshot uses a read-only transaction and accepts one table name, or returns all business projections. Audit replays original commands in an empty database and compares the archived outputs, journal envelope, and all projections against the original. It reports differences without changing the source database.
