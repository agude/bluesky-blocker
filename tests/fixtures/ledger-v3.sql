-- The schema of version 0.4.0. Never change it, because ledgers in use have it.
CREATE TABLE ledger_meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        owner_did TEXT,
        created_at INTEGER NOT NULL,
        listed_at INTEGER,
        worker_error TEXT,
        worker_error_at INTEGER,
        sign_in_handle TEXT,
        sign_in_ends_at INTEGER
    ) STRICT;
CREATE TABLE jobs (
        id INTEGER PRIMARY KEY,
        action TEXT NOT NULL CHECK (action IN ('block', 'revert')),
        note TEXT,
        rule TEXT,
        record_created_at TEXT UNIQUE,
        reverts_job_id INTEGER REFERENCES jobs (id),
        reverts_post_id INTEGER REFERENCES posts (id),
        include_overlapping INTEGER NOT NULL DEFAULT 0 CHECK (include_overlapping IN (0, 1)),
        status TEXT NOT NULL CHECK (status IN ('preview', 'queued', 'running', 'cancelling', 'cancelled', 'completed', 'failed')),
        error TEXT,
        created_at INTEGER NOT NULL,
        started_at INTEGER,
        finished_at INTEGER,
        blocks_to_delete INTEGER,
        allows_large INTEGER NOT NULL DEFAULT 0 CHECK (allows_large IN (0, 1)),
        CHECK ((action = 'revert') = (reverts_job_id IS NOT NULL)),
        -- A job can be cancelled before or after it starts.
        CHECK (status = 'cancelled' OR (status = 'preview') = (started_at IS NULL))
    ) STRICT;
CREATE TABLE posts (
        id INTEGER PRIMARY KEY,
        job_id INTEGER NOT NULL REFERENCES jobs (id),
        url TEXT NOT NULL,
        reason TEXT NOT NULL,
        UNIQUE (job_id, url)
    ) STRICT;
CREATE TABLE items (
        id INTEGER PRIMARY KEY,
        job_id INTEGER NOT NULL REFERENCES jobs (id),
        operation TEXT NOT NULL CHECK (operation IN ('create', 'delete')),
        source_item_id INTEGER REFERENCES items (id),
        subject_did TEXT,
        handle TEXT,
        -- Set once, when a candidates file is saved. The exclusion cannot replace it, because
        -- it holds only the first reason that applies.
        is_target_author INTEGER NOT NULL DEFAULT 0 CHECK (is_target_author IN (0, 1)),
        choice TEXT CHECK (choice IN ('selected', 'deselected')),
        exclusion TEXT CHECK (exclusion IN ('deselected', 'self', 'not_found', 'following', 'target_author', 'already_blocked')),
        rkey TEXT,
        batch_id INTEGER REFERENCES batches (id),
        status TEXT NOT NULL CHECK (status IN ('pending', 'in_flight', 'applied', 'skipped', 'failed', 'reverted')),
        note TEXT,
        error TEXT,
        is_followed INTEGER NOT NULL DEFAULT 0 CHECK (is_followed IN (0, 1)),
        is_blocked INTEGER NOT NULL DEFAULT 0 CHECK (is_blocked IN (0, 1)),
        -- A delete names the record to remove and the create item that owned it.
        CHECK ((operation = 'delete') = (source_item_id IS NOT NULL)),
        CHECK (operation = 'create' OR rkey IS NOT NULL),
        CHECK (operation = 'create' OR status <> 'reverted'),
        CHECK (operation = 'create' OR is_target_author = 0),
        -- Only a handle that did not resolve has no DID.
        CHECK (subject_did IS NOT NULL OR (status = 'skipped' AND handle IS NOT NULL)),
        CHECK ((operation = 'create' AND status = 'skipped') = (exclusion IS NOT NULL)),
        CHECK (status NOT IN ('in_flight', 'applied') OR rkey IS NOT NULL),
        CHECK (status <> 'in_flight' OR batch_id IS NOT NULL)
    ) STRICT;
CREATE TABLE item_sources (
        item_id INTEGER NOT NULL REFERENCES items (id),
        post_id INTEGER NOT NULL REFERENCES posts (id),
        kind TEXT NOT NULL CHECK (kind IN ('reply', 'quote', 'repost', 'like', 'follower', 'member')),
        PRIMARY KEY (item_id, post_id, kind)
    ) STRICT, WITHOUT ROWID;
CREATE TABLE batches (
        id INTEGER PRIMARY KEY,
        job_id INTEGER NOT NULL REFERENCES jobs (id),
        resend_of INTEGER REFERENCES batches (id),
        sent_at INTEGER NOT NULL,
        points INTEGER NOT NULL CHECK (points > 0),
        outcome TEXT CHECK (outcome IN ('applied', 'rate_limited', 'token_refused', 'rejected', 'uncertain')),
        error TEXT,
        limit_remaining INTEGER,
        limit_reset_at INTEGER,
        CHECK ((outcome IS 'rejected') = (error IS NOT NULL)),
        CHECK ((limit_remaining IS NULL) = (limit_reset_at IS NULL))
    ) STRICT;
CREATE UNIQUE INDEX creates_by_account ON items (subject_did, job_id)
    WHERE operation = 'create';
CREATE UNIQUE INDEX deletes_by_job_and_record ON items (job_id, rkey)
    WHERE operation = 'delete';
CREATE INDEX items_by_job_and_status ON items (job_id, status);
CREATE INDEX items_by_record_key ON items (rkey);
CREATE INDEX batches_by_time ON batches (sent_at);
CREATE TABLE tasks (
        id INTEGER PRIMARY KEY,
        operation TEXT NOT NULL,
        arguments TEXT,
        status TEXT NOT NULL CHECK (status IN ('pending', 'done', 'failed')),
        result TEXT,
        error TEXT,
        created_at INTEGER NOT NULL,
        finished_at INTEGER, request TEXT, progress TEXT,
        CHECK ((status = 'pending') = (arguments IS NOT NULL)),
        CHECK ((status = 'pending') = (finished_at IS NULL)),
        CHECK ((status = 'done') = (result IS NOT NULL)),
        CHECK ((status = 'failed') = (error IS NOT NULL))
    ) STRICT;
CREATE TABLE api_tokens (
        name TEXT PRIMARY KEY,
        token_hash TEXT NOT NULL UNIQUE,
        created_at INTEGER NOT NULL
    ) STRICT;
CREATE TABLE browser_sessions (
        secret_hash TEXT PRIMARY KEY,
        ends_at INTEGER NOT NULL
    ) STRICT;
CREATE TABLE connections (
        id INTEGER PRIMARY KEY,
        status TEXT NOT NULL
            CHECK (status IN ('requested', 'ready', 'answered', 'done', 'failed')),
        link TEXT,
        state TEXT UNIQUE,
        answer TEXT,
        error TEXT,
        created_at INTEGER NOT NULL,
        CHECK ((status = 'ready') = (link IS NOT NULL)),
        CHECK ((status = 'answered') = (answer IS NOT NULL)),
        CHECK ((status = 'failed') = (error IS NOT NULL))
    ) STRICT;
PRAGMA user_version = 3;
