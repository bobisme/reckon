//! Reader for Google Antigravity's CLI (`agy`).
//!
//! `agy` keeps one `SQLite` database per conversation at
//! `~/.gemini/antigravity-cli/conversations/<uuid>.db`. Two tables matter:
//!
//! - `gen_metadata(idx, data)`: one protobuf blob per model call. The blob
//!   has no published schema; the layout below was reverse-engineered and
//!   checked against `agy --output-format json`'s own `usage` block.
//! - `steps(idx, metadata)`: one row per trajectory step. The first field of
//!   `metadata` is a protobuf `Timestamp`, which gives us event times.
//!
//! Blob layout (field numbers):
//!
//! ```text
//! 1 {                       // generation
//!   4 {                     // usage
//!     2: input tokens       // uncached prompt tokens
//!     3: output tokens      // INCLUDES thinking tokens
//!     5: cache read tokens
//!     9: thinking tokens
//!     10: response tokens   // 3 == 9 + 10
//!   }
//!   19: "model-name"
//!   20 { 1: key  2: value } // repeated; key "last_step_index" -> steps.idx
//! }
//! ```
//!
//! The project path comes from `conversation_summaries.db` in the same
//! directory (`workspace_uris`), when present.

use std::collections::HashMap;
use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use asupersync::{Cx, Outcome};
use async_trait::async_trait;
use reckon_core::model_map;
use reckon_core::{Source, TokenCounts, UsageEvent, YearMonth};
use rusqlite::{Connection, OpenFlags};

use crate::{CacheStrategy, Reader, ReaderError, Sink, SinkError};

pub struct AgyReader {
    root: PathBuf,
}

impl Default for AgyReader {
    fn default() -> Self {
        Self::new()
    }
}

impl AgyReader {
    #[must_use]
    pub fn new() -> Self {
        let root = env::var("AGY_HOME").map_or_else(
            |_| {
                let mut p = home_dir();
                p.push(".gemini");
                p.push("antigravity-cli");
                p
            },
            PathBuf::from,
        );
        Self { root }
    }

    #[must_use]
    pub const fn with_root(root: PathBuf) -> Self {
        Self { root }
    }

    fn conversations_dir(&self) -> PathBuf {
        self.root.join("conversations")
    }
}

fn home_dir() -> PathBuf {
    env::var("HOME").map(PathBuf::from).expect("HOME not set")
}

#[async_trait]
impl Reader for AgyReader {
    fn source(&self) -> Source {
        Source::Agy
    }

    async fn scan(&self, cx: &Cx, sink: &Sink) -> Outcome<(), ReaderError> {
        let dir = self.conversations_dir();
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Outcome::ok(()),
            Err(e) => {
                return Outcome::Err(ReaderError::new(format!("reading {}: {e}", dir.display())));
            }
        };

        let mut files: Vec<PathBuf> = entries
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("db"))
            .collect();
        files.sort();

        let projects = load_projects(&self.root.join("conversation_summaries.db"));

        for path in files {
            let Some(conversation_id) = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .map(str::to_owned)
            else {
                continue;
            };

            // A conversation DB we cannot read (mid-write by a running agy,
            // unknown schema version) must not abort the whole report.
            let Ok(generations) = read_generations(&path) else {
                continue;
            };

            let fallback_ts = file_mtime_secs(&path).unwrap_or(0);
            let project = projects.get(&conversation_id).cloned();

            for generation in generations {
                let timestamp_secs = generation.timestamp_secs.unwrap_or(fallback_ts);
                let event = UsageEvent {
                    source: Source::Agy,
                    month: YearMonth::from_utc(timestamp_secs),
                    timestamp_secs,
                    model: model_map::canonical(Source::Agy, &generation.model, Some("google")),
                    provider: "google".into(),
                    project: project.clone(),
                    tokens: generation.tokens,
                    dedup_key: format!("{conversation_id}:{}", generation.idx),
                    known_cost_usd: None,
                    byok_usage_inference: None,
                };
                match sink.send(cx, event).await {
                    Ok(()) => {}
                    Err(SinkError::Cancelled) => {
                        return Outcome::Cancelled(
                            cx.cancel_reason()
                                .unwrap_or_else(asupersync::CancelReason::shutdown),
                        );
                    }
                    Err(_) => return Outcome::ok(()),
                }
            }

            if let Ok(metadata) = fs::metadata(&path)
                && let Ok(modified) = metadata.modified()
                && let Ok(mtime_ns) = file_modified_nanos(modified)
            {
                let size_bytes = i64::try_from(metadata.len()).unwrap_or(i64::MAX);
                sink.record_source_file(Source::Agy, &path, mtime_ns, size_bytes, size_bytes);
            }
        }

        Outcome::ok(())
    }

    fn cache_strategy(&self) -> CacheStrategy {
        CacheStrategy::NeverCache
    }
}

/// One model call, decoded.
#[derive(Debug, PartialEq, Eq)]
struct Generation {
    idx: i64,
    model: String,
    tokens: TokenCounts,
    timestamp_secs: Option<i64>,
}

fn open_readonly(path: &Path) -> rusqlite::Result<Connection> {
    Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
}

fn read_generations(path: &Path) -> rusqlite::Result<Vec<Generation>> {
    let conn = open_readonly(path)?;

    // step idx -> unix seconds
    let mut step_times: Vec<(i64, i64)> = Vec::new();
    {
        let mut stmt = conn.prepare("SELECT idx, metadata FROM steps ORDER BY idx")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Option<Vec<u8>>>(1)?))
        })?;
        for row in rows {
            let (idx, metadata) = row?;
            if let Some(secs) = metadata.as_deref().and_then(step_timestamp_secs) {
                step_times.push((idx, secs));
            }
        }
    }

    let mut stmt = conn.prepare("SELECT idx, data FROM gen_metadata ORDER BY idx")?;
    let rows = stmt.query_map([], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, Option<Vec<u8>>>(1)?))
    })?;

    let mut generations = Vec::new();
    for row in rows {
        let (idx, data) = row?;
        let Some(data) = data else { continue };
        if let Some(parsed) = parse_generation(&data) {
            let timestamp_secs = parsed
                .last_step_index
                .and_then(|step| step_time_at_or_before(&step_times, step));
            generations.push(Generation {
                idx,
                model: parsed.model,
                tokens: parsed.tokens,
                timestamp_secs,
            });
        }
    }
    Ok(generations)
}

/// Time of the step `step`, or of the closest earlier step that has one.
fn step_time_at_or_before(step_times: &[(i64, i64)], step: i64) -> Option<i64> {
    step_times
        .iter()
        .rev()
        .find(|(idx, _)| *idx <= step)
        .map(|(_, secs)| *secs)
}

/// Map conversation id -> first workspace path, from `conversation_summaries.db`.
fn load_projects(path: &Path) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let Ok(conn) = open_readonly(path) else {
        return map;
    };
    let Ok(mut stmt) = conn.prepare("SELECT conversation_id, workspace_uris FROM conversation_summaries")
    else {
        return map;
    };
    let Ok(rows) = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    }) else {
        return map;
    };
    for (id, uris) in rows.flatten() {
        if let Some(project) = first_workspace_path(&uris) {
            map.insert(id, project);
        }
    }
    map
}

/// `workspace_uris` is a JSON array of `file://` URIs.
fn first_workspace_path(uris: &str) -> Option<String> {
    let parsed: Vec<String> = serde_json::from_str(uris).ok()?;
    let first = parsed.into_iter().next()?;
    let path = first.strip_prefix("file://").unwrap_or(&first);
    (!path.is_empty()).then(|| path.to_owned())
}

#[derive(Debug, PartialEq, Eq)]
struct ParsedGeneration {
    model: String,
    tokens: TokenCounts,
    last_step_index: Option<i64>,
}

/// Decode one `gen_metadata` blob. Returns `None` when the blob carries no
/// usage, no model, or an all-zero usage record.
fn parse_generation(blob: &[u8]) -> Option<ParsedGeneration> {
    let generation = Fields::new(blob).find_map(|f| match f {
        (1, Value::Bytes(bytes)) => Some(bytes),
        _ => None,
    })?;

    let mut usage: Option<&[u8]> = None;
    let mut model: Option<String> = None;
    let mut last_step_index: Option<i64> = None;

    for (field, value) in Fields::new(generation) {
        match (field, value) {
            (4, Value::Bytes(bytes)) => usage = Some(bytes),
            (19, Value::Bytes(bytes)) => model = String::from_utf8(bytes.to_vec()).ok(),
            (20, Value::Bytes(bytes)) => {
                let mut key = None;
                let mut val = None;
                for (f, v) in Fields::new(bytes) {
                    match (f, v) {
                        (1, Value::Bytes(b)) => key = std::str::from_utf8(b).ok(),
                        (2, Value::Bytes(b)) => val = std::str::from_utf8(b).ok(),
                        _ => {}
                    }
                }
                if key == Some("last_step_index") {
                    last_step_index = val.and_then(|v| v.parse().ok());
                }
            }
            _ => {}
        }
    }

    let usage = usage?;
    let model = model.filter(|m| !m.is_empty())?;

    let (mut input, mut output_total, mut cache_read, mut thinking) = (0, 0, 0, 0);
    for (field, value) in Fields::new(usage) {
        if let Value::Varint(n) = value {
            match field {
                2 => input = n,
                3 => output_total = n,
                5 => cache_read = n,
                9 => thinking = n,
                _ => {}
            }
        }
    }

    // `output_total` already includes thinking. reckon keeps reasoning in its
    // own bucket, so split it out to avoid counting it twice.
    let reasoning = thinking.min(output_total);
    let tokens = TokenCounts {
        input,
        output: output_total - reasoning,
        cache_read,
        cache_write: 0,
        reasoning,
    };
    if tokens.total() == 0 {
        return None;
    }

    Some(ParsedGeneration {
        model,
        tokens,
        last_step_index,
    })
}

/// `steps.metadata` starts with `1 { 1: <unix seconds> 2: <nanos> }`.
fn step_timestamp_secs(metadata: &[u8]) -> Option<i64> {
    let timestamp = Fields::new(metadata).find_map(|f| match f {
        (1, Value::Bytes(bytes)) => Some(bytes),
        _ => None,
    })?;
    Fields::new(timestamp).find_map(|f| match f {
        (1, Value::Varint(secs)) => i64::try_from(secs).ok(),
        _ => None,
    })
}

#[derive(Debug, Clone, Copy)]
enum Value<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
    /// Fixed-width fields; present so the iterator can skip them.
    Fixed,
}

/// Minimal protobuf wire-format iterator: yields `(field_number, value)` and
/// stops at the first malformed byte instead of panicking.
struct Fields<'a> {
    buf: &'a [u8],
}

impl<'a> Fields<'a> {
    const fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    fn varint(&mut self) -> Option<u64> {
        let mut result = 0u64;
        for shift in (0..64).step_by(7) {
            let (&byte, rest) = self.buf.split_first()?;
            self.buf = rest;
            result |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(result);
            }
        }
        None
    }

    const fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.buf.len() < n {
            return None;
        }
        let (head, rest) = self.buf.split_at(n);
        self.buf = rest;
        Some(head)
    }
}

impl<'a> Iterator for Fields<'a> {
    type Item = (u64, Value<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        if self.buf.is_empty() {
            return None;
        }
        let tag = self.varint()?;
        let field = tag >> 3;
        let value = match tag & 7 {
            0 => Value::Varint(self.varint()?),
            1 => {
                self.take(8)?;
                Value::Fixed
            }
            2 => {
                let len = usize::try_from(self.varint()?).ok()?;
                Value::Bytes(self.take(len)?)
            }
            5 => {
                self.take(4)?;
                Value::Fixed
            }
            _ => {
                // Groups and unknown wire types: give up on this message.
                self.buf = &[];
                return None;
            }
        };
        Some((field, value))
    }
}

fn file_mtime_secs(path: &Path) -> Option<i64> {
    let modified = fs::metadata(path).ok()?.modified().ok()?;
    let secs = modified.duration_since(UNIX_EPOCH).ok()?.as_secs();
    i64::try_from(secs).ok()
}

fn file_modified_nanos(modified: SystemTime) -> Result<i64, io::Error> {
    modified
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_nanos()
        .try_into()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "mtime too large for i64"))
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use asupersync::lab::{LabConfig, LabRuntime};
    use asupersync::{Budget, Cx};
    use futures::future::BoxFuture;

    use crate::run_readers;

    use super::*;

    // ---- tiny protobuf encoder for building fixtures ----

    fn varint(mut n: u64) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let byte = (n & 0x7f) as u8;
            n >>= 7;
            if n == 0 {
                out.push(byte);
                return out;
            }
            out.push(byte | 0x80);
        }
    }

    fn field_varint(field: u64, n: u64) -> Vec<u8> {
        let mut out = varint(field << 3);
        out.extend(varint(n));
        out
    }

    fn field_bytes(field: u64, bytes: &[u8]) -> Vec<u8> {
        let mut out = varint(field << 3 | 2);
        out.extend(varint(bytes.len() as u64));
        out.extend_from_slice(bytes);
        out
    }

    fn kv(key: &str, value: &str) -> Vec<u8> {
        let mut inner = field_bytes(1, key.as_bytes());
        inner.extend(field_bytes(2, value.as_bytes()));
        field_bytes(20, &inner)
    }

    /// `(input, output_total, cache_read, thinking)` -> gen_metadata blob.
    fn gen_blob(model: &str, usage: (u64, u64, u64, u64), last_step: i64) -> Vec<u8> {
        let (input, output_total, cache_read, thinking) = usage;
        let mut u = field_varint(1, 1535); // constant noise field
        u.extend(field_varint(2, input));
        u.extend(field_varint(3, output_total));
        u.extend(field_varint(5, cache_read));
        u.extend(field_varint(6, 24)); // constant noise field
        u.extend(field_varint(9, thinking));
        u.extend(field_varint(10, output_total - thinking));

        let mut generation = field_bytes(4, &u);
        generation.extend(field_bytes(19, model.as_bytes()));
        generation.extend(kv("request_id", "abc-1"));
        generation.extend(kv("last_step_index", &last_step.to_string()));

        let mut blob = field_bytes(2, &field_bytes(1, &[])); // sibling noise
        blob.extend(field_bytes(1, &generation));
        blob.extend(field_bytes(4, b"trajectory-id"));
        blob
    }

    fn step_meta(secs: u64) -> Vec<u8> {
        let mut ts = field_varint(1, secs);
        ts.extend(field_varint(2, 123_456_789));
        field_bytes(1, &ts)
    }

    fn make_conversation(path: &Path, gens: &[(i64, Vec<u8>)], steps: &[(i64, Vec<u8>)]) {
        let conn = Connection::open(path).expect("create db");
        conn.execute_batch(
            "CREATE TABLE steps (idx integer PRIMARY KEY, metadata blob);
             CREATE TABLE gen_metadata (idx integer PRIMARY KEY, data blob, size integer NOT NULL DEFAULT 0);",
        )
        .expect("schema");
        for (idx, meta) in steps {
            conn.execute(
                "INSERT INTO steps (idx, metadata) VALUES (?1, ?2)",
                rusqlite::params![idx, meta],
            )
            .expect("insert step");
        }
        for (idx, data) in gens {
            conn.execute(
                "INSERT INTO gen_metadata (idx, data) VALUES (?1, ?2)",
                rusqlite::params![idx, data],
            )
            .expect("insert gen");
        }
    }

    fn run_on_lab<T, F>(seed: u64, f: F) -> T
    where
        T: Send + 'static,
        F: FnOnce(Cx) -> BoxFuture<'static, T> + Send + 'static,
    {
        let mut runtime = LabRuntime::new(LabConfig::new(seed));
        let region = runtime.state.create_root_region(Budget::INFINITE);
        let slot = Arc::new(Mutex::new(None));
        let slot_clone = Arc::clone(&slot);
        let (task_id, _handle) = runtime
            .state
            .create_task(region, Budget::INFINITE, async move {
                let cx = Cx::current().expect("task cx");
                let value = f(cx).await;
                *slot_clone.lock().expect("slot mutex poisoned") = Some(value);
            })
            .expect("create task");
        runtime
            .scheduler
            .lock()
            .schedule(task_id, Budget::INFINITE.priority);
        runtime.run_until_quiescent();
        slot.lock()
            .expect("slot mutex poisoned")
            .take()
            .expect("task result")
    }

    // ---- tests ----

    #[test]
    fn parses_usage_and_splits_thinking_out_of_output() {
        // Values taken from a real `agy -p --output-format json` run:
        // input 2112, output 26 (incl. 24 thinking), cache_read 11985.
        let blob = gen_blob("gemini-4-neon", (2112, 26, 11985, 24), 0);
        let parsed = parse_generation(&blob).expect("parsed");
        assert_eq!(parsed.model, "gemini-4-neon");
        assert_eq!(parsed.last_step_index, Some(0));
        assert_eq!(
            parsed.tokens,
            TokenCounts {
                input: 2112,
                output: 2,
                cache_read: 11985,
                cache_write: 0,
                reasoning: 24,
            }
        );
    }

    #[test]
    fn skips_blobs_without_usage_model_or_tokens() {
        assert_eq!(parse_generation(&[]), None);
        assert_eq!(parse_generation(&field_bytes(1, &[])), None);

        // usage present, model missing
        let usage = field_bytes(4, &field_varint(2, 10));
        assert_eq!(parse_generation(&field_bytes(1, &usage)), None);

        // all-zero usage
        let blob = gen_blob("gemini-3.8-flash", (0, 0, 0, 0), 1);
        assert_eq!(parse_generation(&blob), None);
    }

    #[test]
    fn truncated_blob_does_not_panic() {
        let blob = gen_blob("gemini-3.8-flash", (5, 5, 5, 1), 1);
        for cut in 0..blob.len() {
            let _ = parse_generation(&blob[..cut]);
        }
    }

    #[test]
    fn step_timestamp_decodes_seconds() {
        assert_eq!(step_timestamp_secs(&step_meta(1_796_067_188)), Some(1_796_067_188));
        assert_eq!(step_timestamp_secs(&[]), None);
    }

    #[test]
    fn step_lookup_falls_back_to_earlier_step() {
        let times = [(0, 100), (2, 200), (4, 300)];
        assert_eq!(step_time_at_or_before(&times, 4), Some(300));
        assert_eq!(step_time_at_or_before(&times, 3), Some(200));
        assert_eq!(step_time_at_or_before(&times, 99), Some(300));
        assert_eq!(step_time_at_or_before(&times, -1), None);
    }

    #[test]
    fn workspace_uri_becomes_project_path() {
        assert_eq!(
            first_workspace_path(r#"["file:///home/bob/src/teapot"]"#),
            Some("/home/bob/src/teapot".into())
        );
        assert_eq!(first_workspace_path("[]"), None);
        assert_eq!(first_workspace_path("not json"), None);
    }

    #[test]
    fn scan_yields_events_with_project_and_timestamps() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path().join("antigravity-cli");
        let conv_dir = root.join("conversations");
        fs::create_dir_all(&conv_dir).expect("conversations dir");

        // 2026-10-31T23:30:00 UTC and 2026-11-01T00:30:00 UTC
        let (oct, nov) = (1_793_489_400_u64, 1_793_493_000_u64);
        let id = "78db8741-2da5-430b-996b-d0366f2da0fe";
        make_conversation(
            &conv_dir.join(format!("{id}.db")),
            &[
                (0, gen_blob("gemini-3-flash-preview", (100, 30, 50, 10), 0)),
                (1, gen_blob("gemini-4-neon", (7, 3, 0, 0), 2)),
                (2, vec![0xff, 0xff]), // garbage blob is ignored
            ],
            &[(0, step_meta(oct)), (2, step_meta(nov))],
        );
        // A non-database file with a .db name must not break the scan.
        fs::write(conv_dir.join("broken.db"), b"not sqlite").expect("write broken");

        let summaries = Connection::open(root.join("conversation_summaries.db")).expect("db");
        summaries
            .execute_batch(
                "CREATE TABLE conversation_summaries (conversation_id text PRIMARY KEY, workspace_uris text NOT NULL);",
            )
            .expect("schema");
        summaries
            .execute(
                "INSERT INTO conversation_summaries VALUES (?1, ?2)",
                rusqlite::params![id, r#"["file:///home/bob/src/teapot"]"#],
            )
            .expect("insert");
        drop(summaries);

        let reader = AgyReader::with_root(root);
        let mut events: Vec<UsageEvent> = run_on_lab(7, move |cx| {
            Box::pin(async move { run_readers(&cx, vec![Box::new(reader)]).await })
        });
        events.sort_by(|a, b| a.dedup_key.cmp(&b.dedup_key));

        assert_eq!(events.len(), 2, "expected 2 events, got {events:?}");

        let first = &events[0];
        assert_eq!(first.source, Source::Agy);
        assert_eq!(first.dedup_key, format!("{id}:0"));
        assert_eq!(first.model.as_str(), "gemini-3-flash-preview");
        assert_eq!(first.provider, "google");
        assert_eq!(first.project, Some("/home/bob/src/teapot".into()));
        assert_eq!(first.timestamp_secs, i64::try_from(oct).unwrap());
        assert_eq!(first.month, YearMonth::new(2026, 10));
        assert_eq!(first.tokens.input, 100);
        assert_eq!(first.tokens.output, 20);
        assert_eq!(first.tokens.reasoning, 10);
        assert_eq!(first.tokens.cache_read, 50);

        let second = &events[1];
        assert_eq!(second.dedup_key, format!("{id}:1"));
        assert_eq!(second.model.as_str(), "google/gemini-4-neon");
        assert_eq!(second.timestamp_secs, i64::try_from(nov).unwrap());
        assert_eq!(second.month, YearMonth::new(2026, 11));
        assert_eq!(second.tokens.output, 3);
    }

    #[test]
    fn missing_root_yields_no_events() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let reader = AgyReader::with_root(tmp.path().join("nope"));
        let events: Vec<UsageEvent> = run_on_lab(7, move |cx| {
            Box::pin(async move { run_readers(&cx, vec![Box::new(reader)]).await })
        });
        assert!(events.is_empty());
    }
}
