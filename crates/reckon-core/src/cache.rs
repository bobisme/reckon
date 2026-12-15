use std::fs;
use std::path::Path;
use std::time::Duration;

use rusqlite::{Connection, Result};

const CACHE_SCHEMA_VERSION: i32 = 5;

/// v5 derives Claude and Pi project names from each session's recorded `cwd`
/// instead of the lossy folder-name decoding. Forget those sources' file
/// offsets so the next scan re-reads every file from the start: the re-read
/// events replace cached rows on `(source, dedup_key)`. Events whose session
/// logs are already gone keep their rows, under the old project name.
const V5_RESCAN_PROJECT_NAMES: &str = "DELETE FROM source_files WHERE source IN ('claude', 'pi');";

/// # Panics
///
/// Panics if the cache database cannot be opened, migrated, or configured.
#[must_use]
pub fn open_cache(path: &Path) -> Connection {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).unwrap_or_else(|error| {
            panic!(
                "failed to create cache directory {}: {error}",
                parent.display()
            )
        });
    }

    let conn = Connection::open(path).unwrap_or_else(|error| {
        panic!("failed to open cache database {}: {error}", path.display())
    });
    conn.busy_timeout(Duration::from_mins(1))
        .expect("failed to configure cache busy timeout");

    apply_wal_and_schema(&conn);
    conn
}

fn apply_wal_and_schema(conn: &Connection) {
    set_wal_mode(conn).expect("failed to enable WAL mode");
    conn.execute_batch("PRAGMA foreign_keys = ON")
        .expect("failed to enable foreign keys");
    conn.execute_batch("BEGIN IMMEDIATE")
        .expect("failed to acquire cache schema migration lock");

    migrate_schema_under_lock(conn);

    conn.execute_batch("COMMIT")
        .expect("failed to commit cache schema migration");
}

fn migrate_schema_under_lock(conn: &Connection) {
    let current = current_user_version(conn).expect("failed to read cache schema version");

    match current {
        CACHE_SCHEMA_VERSION => {}
        0 => {
            create_schema_v4(conn);
        }
        1 => {
            // v1 -> v2 added known_cost_usd / byok_usage_inference.
            // v2 -> v3 added timestamp_secs. v4 adds JSONL prefix identity
            // and marks Codex for an atomic reader rebuild.
            let event_columns = event_column_migration(conn, true);
            let identity_columns = source_file_identity_migration(conn);
            conn.execute_batch(&format!(
                "{event_columns}
                {identity_columns}
                INSERT OR REPLACE INTO source_files
                    (source, path, mtime_ns, size_bytes, last_offset, prefix_hash, change_ns)
                    VALUES ('codex', '__reckon_source_rebuild_v4__', -1, -1, 0, NULL, -1);
                {V5_RESCAN_PROJECT_NAMES}
                PRAGMA user_version = {CACHE_SCHEMA_VERSION};"
            ))
            .unwrap_or_else(|error| panic!("failed to migrate cache schema to v5: {error}"));
        }
        2 => {
            // Existing rows default to 0, which
            // would re-bucket everything to 1970-01 if we trusted it for
            // display. Callers must therefore prefer the legacy `month` column
            // when `timestamp_secs` is 0. The CLI's TZ re-bucketing pass
            // implements that fallback. See report.rs `bucket_month_with_tz`.
            let event_columns = event_column_migration(conn, false);
            let identity_columns = source_file_identity_migration(conn);
            conn.execute_batch(&format!(
                "{event_columns}
                {identity_columns}
                INSERT OR REPLACE INTO source_files
                    (source, path, mtime_ns, size_bytes, last_offset, prefix_hash, change_ns)
                    VALUES ('codex', '__reckon_source_rebuild_v4__', -1, -1, 0, NULL, -1);
                {V5_RESCAN_PROJECT_NAMES}
                PRAGMA user_version = {CACHE_SCHEMA_VERSION};"
            ))
            .unwrap_or_else(|error| panic!("failed to migrate cache schema to v5: {error}"));
        }
        3 => {
            let identity_columns = source_file_identity_migration(conn);
            conn.execute_batch(&format!(
                "{identity_columns}
                INSERT OR REPLACE INTO source_files
                    (source, path, mtime_ns, size_bytes, last_offset, prefix_hash, change_ns)
                    VALUES ('codex', '__reckon_source_rebuild_v4__', -1, -1, 0, NULL, -1);
                {V5_RESCAN_PROJECT_NAMES}
                PRAGMA user_version = {CACHE_SCHEMA_VERSION};"
            ))
            .unwrap_or_else(|error| panic!("failed to migrate cache schema to v5: {error}"));
        }
        4 => {
            conn.execute_batch(&format!(
                "{V5_RESCAN_PROJECT_NAMES}
                PRAGMA user_version = {CACHE_SCHEMA_VERSION};"
            ))
            .unwrap_or_else(|error| panic!("failed to migrate cache schema to v5: {error}"));
        }
        other => {
            panic!("unsupported cache schema version: {other}");
        }
    }
}

fn create_schema_v4(conn: &Connection) {
    conn.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS source_files (
            source TEXT NOT NULL,
            path TEXT NOT NULL,
            mtime_ns INTEGER NOT NULL,
            size_bytes INTEGER NOT NULL,
            last_offset INTEGER NOT NULL,
            prefix_hash BLOB,
            change_ns INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (source, path)
        );

        CREATE TABLE IF NOT EXISTS events (
            source TEXT NOT NULL,
            dedup_key TEXT NOT NULL,
            month TEXT NOT NULL,
            timestamp_secs INTEGER NOT NULL DEFAULT 0,
            model TEXT NOT NULL,
            provider TEXT NOT NULL,
            project TEXT,
            input INTEGER NOT NULL DEFAULT 0,
            output INTEGER NOT NULL DEFAULT 0,
            cache_read INTEGER NOT NULL DEFAULT 0,
            cache_write INTEGER NOT NULL DEFAULT 0,
            reasoning INTEGER NOT NULL DEFAULT 0,
            known_cost_usd REAL,
            byok_usage_inference INTEGER,
            PRIMARY KEY (source, dedup_key)
        );

        CREATE INDEX IF NOT EXISTS events_month ON events(month);
        ",
    )
    .unwrap_or_else(|error| panic!("failed to create cache schema: {error}"));

    conn.pragma_update(None, "user_version", CACHE_SCHEMA_VERSION)
        .expect("failed to set cache schema version");
}

fn source_file_identity_migration(conn: &Connection) -> String {
    let mut statements = String::new();
    if !table_has_column(conn, "source_files", "prefix_hash") {
        statements.push_str("ALTER TABLE source_files ADD COLUMN prefix_hash BLOB;");
    }
    if !table_has_column(conn, "source_files", "change_ns") {
        statements
            .push_str("ALTER TABLE source_files ADD COLUMN change_ns INTEGER NOT NULL DEFAULT 0;");
    }
    statements
}

fn event_column_migration(conn: &Connection, include_cost_columns: bool) -> String {
    let mut statements = String::new();
    if include_cost_columns && !table_has_column(conn, "events", "known_cost_usd") {
        statements.push_str("ALTER TABLE events ADD COLUMN known_cost_usd REAL;");
    }
    if include_cost_columns && !table_has_column(conn, "events", "byok_usage_inference") {
        statements.push_str("ALTER TABLE events ADD COLUMN byok_usage_inference INTEGER;");
    }
    if !table_has_column(conn, "events", "timestamp_secs") {
        statements
            .push_str("ALTER TABLE events ADD COLUMN timestamp_secs INTEGER NOT NULL DEFAULT 0;");
    }
    statements
}

fn table_has_column(conn: &Connection, table: &str, column: &str) -> bool {
    let mut statement = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .expect("prepare table-info query");
    statement
        .query_map([], |row| row.get::<_, String>(1))
        .expect("query table columns")
        .any(|name| name.is_ok_and(|name| name == column))
}

fn current_user_version(conn: &Connection) -> Result<i32> {
    conn.query_row("PRAGMA user_version", [], |row| row.get::<_, i32>(0))
}

fn set_wal_mode(conn: &Connection) -> Result<()> {
    let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| {
        row.get::<_, String>(0)
    })?;

    if mode.to_lowercase() != "wal" {
        return Err(rusqlite::Error::ExecuteReturnedResults);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::params;
    use std::path::PathBuf;
    use std::sync::mpsc;
    use std::thread;

    use tempfile::tempdir;

    #[test]
    fn first_run_creates_db_and_sets_version() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("index.sqlite");

        assert!(!path.exists());

        let conn = open_cache(&path);
        assert!(path.exists());

        let version: i32 = conn
            .query_row("PRAGMA user_version", [], |row| row.get::<_, i32>(0))
            .expect("read user_version");
        assert_eq!(version, CACHE_SCHEMA_VERSION);

        let count: i64 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('source_files','events')",
                [],
                |row| row.get::<_, i64>(0),
            )
            .expect("count schema tables");
        assert_eq!(count, 2);

        let wal: String = conn
            .query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
            .expect("read journal mode");
        assert_eq!(wal.to_lowercase(), "wal");

        conn.close().expect("close db");
    }

    #[test]
    fn v3_migration_marks_codex_for_atomic_rebuild() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("index.sqlite");
        {
            let conn = Connection::open(&path).expect("open legacy cache");
            conn.execute_batch(
                "
                CREATE TABLE source_files (
                    source TEXT NOT NULL,
                    path TEXT NOT NULL,
                    mtime_ns INTEGER NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    last_offset INTEGER NOT NULL,
                    PRIMARY KEY (source, path)
                );
                CREATE TABLE events (
                    source TEXT NOT NULL,
                    dedup_key TEXT NOT NULL,
                    month TEXT NOT NULL,
                    timestamp_secs INTEGER NOT NULL DEFAULT 0,
                    model TEXT NOT NULL,
                    provider TEXT NOT NULL,
                    project TEXT,
                    input INTEGER NOT NULL DEFAULT 0,
                    output INTEGER NOT NULL DEFAULT 0,
                    cache_read INTEGER NOT NULL DEFAULT 0,
                    cache_write INTEGER NOT NULL DEFAULT 0,
                    reasoning INTEGER NOT NULL DEFAULT 0,
                    known_cost_usd REAL,
                    byok_usage_inference INTEGER,
                    PRIMARY KEY (source, dedup_key)
                );
                PRAGMA user_version = 3;
                ",
            )
            .expect("create v3 schema");
            for source in ["codex", "claude"] {
                conn.execute(
                    "INSERT INTO source_files
                     (source, path, mtime_ns, size_bytes, last_offset)
                     VALUES (?1, ?2, 1, 1, 1)",
                    params![source, format!("/tmp/{source}.jsonl")],
                )
                .expect("insert source file");
                conn.execute(
                    "INSERT INTO events (source, dedup_key, month, model, provider)
                     VALUES (?1, ?2, '2026-07', 'model', 'provider')",
                    params![source, format!("{source}-event")],
                )
                .expect("insert event");
            }
        }

        let conn = open_cache(&path);
        let codex_events: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE source = 'codex'",
                [],
                |row| row.get(0),
            )
            .expect("count Codex events");
        let marker: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM source_files
                 WHERE source = 'codex' AND path = '__reckon_source_rebuild_v4__'",
                [],
                |row| row.get(0),
            )
            .expect("count rebuild marker");
        let claude_files: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM source_files WHERE source = 'claude'",
                [],
                |row| row.get(0),
            )
            .expect("count Claude files");
        assert_eq!(
            codex_events, 1,
            "migration deleted the fallback Codex event"
        );
        let claude_events: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE source = 'claude'",
                [],
                |row| row.get(0),
            )
            .expect("count Claude events");
        assert_eq!(marker, 1, "migration did not request a Codex rebuild");
        // v5 resets Claude cursors so project names are re-derived; it must
        // not drop the cached Claude events themselves.
        assert_eq!(claude_files, 0, "v5 did not reset the Claude cursor");
        assert_eq!(claude_events, 1, "migration deleted a cached Claude event");
    }

    #[test]
    fn partially_applied_v3_identity_migration_is_restart_safe() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("index.sqlite");
        let conn = Connection::open(&path).expect("open legacy cache");
        conn.execute_batch(
            "
            CREATE TABLE source_files (
                source TEXT NOT NULL,
                path TEXT NOT NULL,
                mtime_ns INTEGER NOT NULL,
                size_bytes INTEGER NOT NULL,
                last_offset INTEGER NOT NULL,
                prefix_hash BLOB,
                PRIMARY KEY (source, path)
            );
            CREATE TABLE events (source TEXT NOT NULL);
            PRAGMA user_version = 3;
            ",
        )
        .expect("create partially migrated v3 cache");
        drop(conn);

        let conn = open_cache(&path);
        let version = current_user_version(&conn).expect("read migrated version");
        assert_eq!(version, CACHE_SCHEMA_VERSION);
        assert!(table_has_column(&conn, "source_files", "prefix_hash"));
        assert!(table_has_column(&conn, "source_files", "change_ns"));
    }

    #[test]
    fn concurrent_migration_rechecks_version_after_write_lock() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("index.sqlite");
        let setup = Connection::open(&path).expect("open legacy cache");
        setup
            .execute_batch(
                "
                CREATE TABLE source_files (
                    source TEXT NOT NULL,
                    path TEXT NOT NULL,
                    mtime_ns INTEGER NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    last_offset INTEGER NOT NULL,
                    PRIMARY KEY (source, path)
                );
                CREATE TABLE events (source TEXT NOT NULL);
                PRAGMA user_version = 3;
                ",
            )
            .expect("create v3 cache");
        drop(setup);

        let first = Connection::open(&path).expect("open first migrator");
        first
            .busy_timeout(Duration::from_mins(1))
            .expect("set first busy timeout");
        set_wal_mode(&first).expect("enable WAL");
        first
            .execute_batch("BEGIN IMMEDIATE")
            .expect("hold migration lock");
        migrate_schema_under_lock(&first);

        let (started_tx, started_rx) = mpsc::channel();
        let (finished_tx, finished_rx) = mpsc::channel();
        let second_path = path.clone();
        let handle = thread::spawn(move || {
            started_tx.send(()).expect("signal second migrator");
            let second = open_cache(&second_path);
            let version = current_user_version(&second).expect("read second version");
            finished_tx.send(version).expect("signal second completion");
        });

        started_rx.recv().expect("second migrator started");
        assert!(
            finished_rx
                .recv_timeout(Duration::from_millis(100))
                .is_err(),
            "second migration completed before the first released its lock"
        );
        first
            .execute_batch("COMMIT")
            .expect("commit first migration");
        assert_eq!(
            finished_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("second migration completed"),
            CACHE_SCHEMA_VERSION
        );
        handle.join().expect("second migration thread");
    }

    #[test]
    fn partially_applied_v1_migration_is_restart_safe() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("index.sqlite");
        let conn = Connection::open(&path).expect("open legacy cache");
        conn.execute_batch(
            "
            CREATE TABLE source_files (
                source TEXT NOT NULL,
                path TEXT NOT NULL,
                mtime_ns INTEGER NOT NULL,
                size_bytes INTEGER NOT NULL,
                last_offset INTEGER NOT NULL,
                prefix_hash BLOB,
                PRIMARY KEY (source, path)
            );
            CREATE TABLE events (
                source TEXT NOT NULL,
                known_cost_usd REAL
            );
            PRAGMA user_version = 1;
            ",
        )
        .expect("create partially migrated v1 cache");
        drop(conn);

        let conn = open_cache(&path);
        let version = current_user_version(&conn).expect("read migrated version");
        assert_eq!(version, CACHE_SCHEMA_VERSION);
        assert!(table_has_column(&conn, "events", "known_cost_usd"));
        assert!(table_has_column(&conn, "events", "byok_usage_inference"));
        assert!(table_has_column(&conn, "events", "timestamp_secs"));
        assert!(table_has_column(&conn, "source_files", "prefix_hash"));
        assert!(table_has_column(&conn, "source_files", "change_ns"));
    }

    #[test]
    fn v1_database_is_noop_on_reopen() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("index.sqlite");

        {
            let conn = open_cache(&path);
            conn.close().expect("close db");
        }

        {
            let conn = Connection::open(&path).expect("open db direct");
            conn.execute("PRAGMA user_version = 0", [])
                .expect("set version to 0");
            conn.close().expect("close db");
        }

        let conn = open_cache(&path);
        let version: i32 = conn
            .query_row("PRAGMA user_version", [], |row| row.get::<_, i32>(0))
            .expect("read user_version");
        assert_eq!(version, CACHE_SCHEMA_VERSION);

        let events_index = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='events_month'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .expect("query events index");
        assert_eq!(events_index, 1);

        conn.close().expect("close db");
    }

    #[test]
    fn user_version_zero_runs_migration() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("index.sqlite");

        let conn = open_cache(&path);
        conn.pragma_update(None, "user_version", 0)
            .expect("set version to 0");
        conn.close().expect("close db");

        let conn = open_cache(&path);
        let version: i32 = conn
            .query_row("PRAGMA user_version", [], |row| row.get::<_, i32>(0))
            .expect("read user_version");
        assert_eq!(version, CACHE_SCHEMA_VERSION);
        let mode: String = conn
            .query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
            .expect("read journal mode");
        assert_eq!(mode.to_lowercase(), "wal");
        conn.close().expect("close db");
    }

    #[test]
    fn v4_migration_rescans_claude_and_pi_but_keeps_events() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("index.sqlite");

        {
            let conn = open_cache(&path);
            for source in ["claude", "pi", "codex"] {
                conn.execute(
                    "INSERT INTO source_files (source, path, mtime_ns, size_bytes, last_offset) \
                     VALUES (?1, ?2, 1, 10, 10)",
                    params![source, format!("/logs/{source}.jsonl")],
                )
                .expect("insert source file");
                conn.execute(
                    "INSERT INTO events (source, dedup_key, month, model, provider, project) \
                     VALUES (?1, 'req_1', '2026-05', 'm', 'p', '/home/bob/advent/of/code')",
                    params![source],
                )
                .expect("insert event");
            }
            conn.pragma_update(None, "user_version", 4)
                .expect("set version to 4");
            conn.close().expect("close db");
        }

        let conn = open_cache(&path);
        let version = current_user_version(&conn).expect("read migrated version");
        assert_eq!(version, CACHE_SCHEMA_VERSION);

        let tracked: Vec<String> = conn
            .prepare("SELECT source FROM source_files ORDER BY source")
            .expect("prepare source files query")
            .query_map([], |row| row.get(0))
            .expect("query source files")
            .collect::<Result<_>>()
            .expect("read source files");
        assert_eq!(tracked, ["codex"], "only claude and pi offsets are reset");

        let events: i64 = conn
            .query_row("SELECT count(*) FROM events", [], |row| row.get(0))
            .expect("count events");
        assert_eq!(events, 3, "no cached events are deleted");
        conn.close().expect("close db");
    }

    #[test]
    fn concurrent_opens_do_not_corrupt_db() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("index.sqlite");

        let path_for_thread1: PathBuf = path.clone();
        let path_for_thread2: PathBuf = path.clone();
        let path_for_thread3: PathBuf = path;

        let (ready_tx, ready_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (opened_tx, opened_rx) = mpsc::channel::<()>();

        let thread1 = thread::spawn(move || {
            let conn = open_cache(&path_for_thread1);
            ready_tx.send(()).expect("signal ready");
            release_rx.recv().expect("wait release");
            conn.execute(
                "INSERT INTO source_files (source, path, mtime_ns, size_bytes, last_offset) VALUES (?1, ?2, ?3, ?4, ?5)",
                params!["claude", "/tmp/test", 0, 0, 0],
            )
            .expect("insert row");
            drop(conn);
        });

        ready_rx.recv().expect("thread1 ready");

        let thread2 = thread::spawn(move || {
            let conn2 = open_cache(&path_for_thread2);
            opened_tx.send(()).expect("thread2 opened");
            conn2
                .execute(
                    "INSERT INTO source_files (source, path, mtime_ns, size_bytes, last_offset) VALUES (?1, ?2, ?3, ?4, ?5)",
                    params!["codex", "/tmp/test", 1, 1, 1],
                )
                .expect("insert row");

            conn2.close().expect("close db");
        });

        opened_rx.recv().expect("thread2 opened");
        release_tx.send(()).expect("release thread1");

        thread1.join().expect("thread1 panic");
        thread2.join().expect("thread2 panic");

        let conn3 = open_cache(&path_for_thread3);
        let exists: i64 = conn3
            .query_row("SELECT count(*) FROM source_files", [], |row| {
                row.get::<_, i64>(0)
            })
            .expect("count source_files");
        assert_eq!(exists, 2);
        conn3.close().expect("close db");
    }
}
