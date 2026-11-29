CREATE TABLE IF NOT EXISTS journal_head (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1), sequence INTEGER NOT NULL, digest TEXT NOT NULL
);
INSERT OR IGNORE INTO journal_head VALUES (1,0,'');
CREATE TABLE IF NOT EXISTS command_journal (
    sequence INTEGER PRIMARY KEY, request_id TEXT NOT NULL UNIQUE, action TEXT NOT NULL,
    arguments TEXT NOT NULL, outcome TEXT NOT NULL, digest TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS applications (
    app TEXT PRIMARY KEY, owner TEXT NOT NULL, epoch INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS app_writers (
    app TEXT NOT NULL REFERENCES applications(app), writer TEXT NOT NULL, position INTEGER NOT NULL,
    agent TEXT NOT NULL, frozen_by TEXT,
    PRIMARY KEY(app, writer), UNIQUE(app, position)
);
CREATE TABLE IF NOT EXISTS app_volumes (
    app TEXT NOT NULL REFERENCES applications(app), volume TEXT NOT NULL, image TEXT NOT NULL,
    PRIMARY KEY(app, volume)
);
CREATE TABLE IF NOT EXISTS app_commits (
    transaction_id TEXT PRIMARY KEY, app TEXT NOT NULL, writer TEXT NOT NULL, epoch INTEGER NOT NULL,
    changes TEXT NOT NULL, UNIQUE(app, epoch), FOREIGN KEY(app,writer) REFERENCES app_writers(app,writer)
);

CREATE TABLE IF NOT EXISTS capture_runs (
    run TEXT PRIMARY KEY, app TEXT NOT NULL REFERENCES applications(app), started INTEGER NOT NULL,
    deadline INTEGER NOT NULL, last_tick INTEGER NOT NULL, barrier_epoch INTEGER,
    state TEXT NOT NULL CHECK(state IN ('freezing','frozen','sealed','aborting','closed')),
    disposition TEXT CHECK(disposition IN ('sealed','aborted'))
);
CREATE UNIQUE INDEX IF NOT EXISTS open_capture ON capture_runs(app) WHERE state <> 'closed';
CREATE TABLE IF NOT EXISTS capture_hooks (
    receipt TEXT PRIMARY KEY, run TEXT NOT NULL REFERENCES capture_runs(run), writer TEXT NOT NULL,
    agent TEXT NOT NULL, action TEXT NOT NULL CHECK(action IN ('freeze','thaw')),
    verdict TEXT NOT NULL, at INTEGER NOT NULL, observed_epoch INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS frozen_members (
    run TEXT NOT NULL REFERENCES capture_runs(run), volume TEXT NOT NULL, epoch INTEGER NOT NULL,
    image TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(run, volume)
);
CREATE TABLE IF NOT EXISTS member_images (
    image_id TEXT PRIMARY KEY, run TEXT NOT NULL, volume TEXT NOT NULL, captured_at INTEGER NOT NULL,
    provider TEXT NOT NULL, digest TEXT NOT NULL, UNIQUE(run,volume),
    FOREIGN KEY(run,volume) REFERENCES frozen_members(run,volume)
);
CREATE TABLE IF NOT EXISTS manifests (
    backup TEXT PRIMARY KEY, run TEXT NOT NULL UNIQUE REFERENCES capture_runs(run),
    epoch INTEGER NOT NULL, at INTEGER NOT NULL, digest TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS manifest_members (
    backup TEXT NOT NULL REFERENCES manifests(backup), volume TEXT NOT NULL,
    image_id TEXT NOT NULL REFERENCES member_images(image_id), digest TEXT NOT NULL,
    PRIMARY KEY(backup,volume)
);

CREATE TABLE IF NOT EXISTS restore_targets (
    target TEXT PRIMARY KEY, owner TEXT NOT NULL, copy_agent TEXT NOT NULL, hook_agent TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS target_volumes (
    target TEXT NOT NULL REFERENCES restore_targets(target), volume TEXT NOT NULL, capacity INTEGER NOT NULL,
    PRIMARY KEY(target,volume)
);
CREATE TABLE IF NOT EXISTS restore_permits (
    permit TEXT PRIMARY KEY, backup TEXT NOT NULL REFERENCES manifests(backup),
    target TEXT NOT NULL REFERENCES restore_targets(target), issuer TEXT NOT NULL,
    contract TEXT NOT NULL CHECK(contract IN ('inspection','service')), active INTEGER NOT NULL CHECK(active IN (0,1))
);
CREATE TABLE IF NOT EXISTS restore_jobs (
    job TEXT PRIMARY KEY, permit TEXT NOT NULL REFERENCES restore_permits(permit),
    backup TEXT NOT NULL REFERENCES manifests(backup), target TEXT NOT NULL REFERENCES restore_targets(target),
    manifest_digest TEXT NOT NULL, last_tick INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('copying','checking','ready','released','cancelled')),
    mode TEXT NOT NULL DEFAULT 'fresh' CHECK(mode IN ('fresh','switch')),
    previous_job TEXT REFERENCES restore_jobs(job), accepted_epoch INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS claimed_target ON restore_jobs(target)
    WHERE state NOT IN ('cancelled','released');
CREATE UNIQUE INDEX IF NOT EXISTS pending_switch ON restore_jobs(target)
    WHERE mode='switch' AND state NOT IN ('cancelled','released');
CREATE TABLE IF NOT EXISTS restore_mappings (
    job TEXT NOT NULL REFERENCES restore_jobs(job), source_volume TEXT NOT NULL, target_volume TEXT NOT NULL,
    PRIMARY KEY(job,source_volume), UNIQUE(job,target_volume)
);
CREATE TABLE IF NOT EXISTS staged_members (
    job TEXT NOT NULL, source_volume TEXT NOT NULL, receipt TEXT NOT NULL UNIQUE, at INTEGER NOT NULL,
    image TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(job,source_volume),
    FOREIGN KEY(job,source_volume) REFERENCES restore_mappings(job,source_volume)
);
CREATE TABLE IF NOT EXISTS restore_hook_runs (
    receipt TEXT PRIMARY KEY, job TEXT NOT NULL REFERENCES restore_jobs(job), hook TEXT NOT NULL, at INTEGER NOT NULL,
    verdict TEXT NOT NULL CHECK(verdict IN ('verified','failed')), observation TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS restore_publications (
    target TEXT PRIMARY KEY REFERENCES restore_targets(target), job TEXT NOT NULL UNIQUE REFERENCES restore_jobs(job),
    epoch INTEGER NOT NULL, at INTEGER NOT NULL, ingress TEXT NOT NULL CHECK(ingress IN ('read-only','read-write'))
);
CREATE TABLE IF NOT EXISTS restored_volumes (
    target TEXT NOT NULL REFERENCES restore_publications(target), volume TEXT NOT NULL, image TEXT NOT NULL,
    PRIMARY KEY(target,volume), FOREIGN KEY(target,volume) REFERENCES target_volumes(target,volume)
);
CREATE TABLE IF NOT EXISTS restored_writes (
    target TEXT NOT NULL REFERENCES restore_publications(target), epoch INTEGER NOT NULL, operation TEXT NOT NULL,
    changes TEXT NOT NULL, before TEXT NOT NULL, PRIMARY KEY(target,epoch), UNIQUE(target,operation)
);CREATE TABLE IF NOT EXISTS restore_switches (
    job TEXT PRIMARY KEY REFERENCES restore_jobs(job), target TEXT NOT NULL REFERENCES restore_targets(target),
    previous_job TEXT NOT NULL REFERENCES restore_jobs(job), accepted_epoch INTEGER NOT NULL,
    previous_epoch INTEGER NOT NULL, archive_epoch INTEGER NOT NULL, epoch INTEGER NOT NULL, at INTEGER NOT NULL,
    ingress TEXT NOT NULL CHECK(ingress IN ('read-only','read-write'))
);
CREATE TABLE IF NOT EXISTS carried_changes (
    job TEXT NOT NULL REFERENCES restore_switches(job), operation TEXT NOT NULL, epoch INTEGER NOT NULL,
    volume TEXT NOT NULL, key TEXT NOT NULL, value INTEGER NOT NULL, PRIMARY KEY(job,operation,volume,key)
);
