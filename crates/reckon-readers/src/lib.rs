pub mod agy;
pub mod claude;
pub mod codex;
pub mod gemini;
pub mod opencode;
pub mod openrouter;
pub mod pi;

use std::collections::HashMap;
use std::fmt;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use asupersync::channel::mpsc;
use asupersync::{Cx, Outcome};
use async_trait::async_trait;
use futures::future;
use futures::stream::{FuturesUnordered, StreamExt};
use reckon_core::{ModelSlug, Source, TokenCounts, UsageEvent, YearMonth, open_cache};
use rusqlite::params;

use rusqlite::Connection;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheStrategy {
    JsonlTail,
    SqlCursor,
    NeverCache,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaderError {
    message: String,
}

impl ReaderError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ReaderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ReaderError {}

#[derive(Debug)]
pub struct ReaderRunError {
    errors: Vec<ReaderError>,
}

impl fmt::Display for ReaderRunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, error) in self.errors.iter().enumerate() {
            if index > 0 {
                f.write_str("; ")?;
            }
            error.fmt(f)?;
        }
        Ok(())
    }
}

impl std::error::Error for ReaderRunError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SinkError {
    Closed,
    Disconnected,
    Cancelled,
    Full,
}

impl fmt::Display for SinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("sink closed"),
            Self::Disconnected => f.write_str("sink disconnected"),
            Self::Cancelled => f.write_str("sink send cancelled"),
            Self::Full => f.write_str("sink full"),
        }
    }
}

impl std::error::Error for SinkError {}

#[async_trait]
pub trait Reader: Send + Sync {
    fn source(&self) -> Source;
    async fn scan(&self, cx: &Cx, sink: &Sink) -> Outcome<(), ReaderError>;
    fn cache_strategy(&self) -> CacheStrategy;
}

const EVENT_BATCH_SIZE: usize = 5_000;
const REBUILD_MARKER_PATH: &str = "__reckon_source_rebuild_v4__";

#[derive(Debug, Clone)]
pub(crate) struct SourceFileState {
    mtime_ns: i64,
    size_bytes: i64,
    last_offset: i64,
    prefix_hash: Option<Vec<u8>>,
    change_ns: i64,
}

pub(crate) struct SourceFileIdentity {
    pub(crate) prefix_hash: Vec<u8>,
    pub(crate) change_ns: i64,
}

#[derive(Default)]
struct SourceRebuild {
    events: Vec<UsageEvent>,
    source_files: HashMap<String, SourceFileState>,
}

struct SinkCache {
    conn: Connection,
    events: Vec<UsageEvent>,
    source_files: HashMap<(Source, String), SourceFileState>,
    source_rebuilds: HashMap<Source, SourceRebuild>,
}

#[derive(Clone)]
pub struct Sink {
    inner: Arc<Mutex<Option<mpsc::Sender<UsageEvent>>>>,
    cache: Option<Arc<Mutex<SinkCache>>>,
}

impl fmt::Debug for Sink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sink")
            .field("cached", &self.cache.is_some())
            .finish_non_exhaustive()
    }
}

impl Sink {
    pub const CAPACITY: usize = 1024;

    #[must_use]
    pub fn new(tx: mpsc::Sender<UsageEvent>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Some(tx))),
            cache: None,
        }
    }

    #[must_use]
    /// # Panics
    ///
    /// Panics if the cache cannot open or its scan transaction cannot start.
    pub fn new_cached(tx: mpsc::Sender<UsageEvent>, cache_path: &Path) -> Self {
        let conn = open_cache(cache_path);
        conn.execute_batch("BEGIN IMMEDIATE")
            .expect("failed to begin cache scan transaction");
        let source_files = load_source_files(&conn);
        Self {
            inner: Arc::new(Mutex::new(Some(tx))),
            cache: Some(Arc::new(Mutex::new(SinkCache {
                conn,
                events: Vec::new(),
                source_files,
                source_rebuilds: HashMap::new(),
            }))),
        }
    }

    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    ///
    /// # Errors
    ///
    /// Returns `SinkError` if the channel is closed, disconnected, cancelled, or full.
    pub async fn send(&self, cx: &Cx, event: UsageEvent) -> Result<(), SinkError> {
        let tx = self.inner.lock().expect("sink mutex poisoned").clone();
        let Some(tx) = tx else {
            return Err(SinkError::Closed);
        };

        if let Some(cache) = self.cache.as_ref() {
            let mut guard = cache.lock().expect("sink cache mutex poisoned");
            if let Some(rebuild) = guard.source_rebuilds.get_mut(&event.source) {
                rebuild.events.push(event);
                return if cx.is_cancel_requested() {
                    Err(SinkError::Cancelled)
                } else {
                    Ok(())
                };
            }
            guard.events.push(event.clone());
            if guard.events.len() >= EVENT_BATCH_SIZE {
                let state = &mut *guard;
                persist_events(&state.conn, &mut state.events);
            }
            drop(guard);
        }

        match tx.send(cx, event).await {
            Ok(()) => Ok(()),
            Err(mpsc::SendError::Disconnected(_)) => Err(SinkError::Disconnected),
            Err(mpsc::SendError::Cancelled(_)) => Err(SinkError::Cancelled),
            Err(mpsc::SendError::Full(_)) => Err(SinkError::Full),
        }
    }

    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    pub fn record_source_file(
        &self,
        source: Source,
        path: &Path,
        mtime_ns: i64,
        size_bytes: i64,
        last_offset: i64,
    ) {
        self.record_source_file_with_hash(source, path, mtime_ns, size_bytes, last_offset, None);
    }

    /// Record a source cursor and the digest of the bytes it covers.
    pub(crate) fn record_source_file_with_hash(
        &self,
        source: Source,
        path: &Path,
        mtime_ns: i64,
        size_bytes: i64,
        last_offset: i64,
        identity: Option<SourceFileIdentity>,
    ) {
        if let Some(cache) = self.cache.as_ref() {
            let mut state = cache.lock().expect("sink cache mutex poisoned");
            let path = path.to_string_lossy().to_string();
            let key = (source, path.clone());
            let previous = state.source_files.get(&key);
            let file_state = SourceFileState {
                mtime_ns,
                size_bytes,
                last_offset,
                prefix_hash: identity
                    .as_ref()
                    .map(|value| value.prefix_hash.clone())
                    .or_else(|| previous.and_then(|row| row.prefix_hash.clone())),
                change_ns: identity.map_or_else(
                    || previous.map_or(0, |row| row.change_ns),
                    |value| value.change_ns,
                ),
            };
            if let Some(rebuild) = state.source_rebuilds.get_mut(&source) {
                rebuild.source_files.insert(path, file_state);
            } else {
                state.source_files.insert(key, file_state);
            }
        }
    }

    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    pub(crate) fn source_file_state(&self, source: Source, path: &Path) -> Option<SourceFileState> {
        let cache = self.cache.as_ref()?;
        let state = cache.lock().expect("sink cache mutex poisoned");
        if state.source_rebuilds.contains_key(&source) {
            return None;
        }
        state
            .source_files
            .get(&(source, path.to_string_lossy().to_string()))
            .cloned()
    }

    /// Return true when a cache migration left a source rebuild marker.
    pub(crate) fn source_rebuild_required(&self, source: Source) -> bool {
        let Some(cache) = self.cache.as_ref() else {
            return false;
        };
        let state = cache.lock().expect("sink cache mutex poisoned");
        state
            .source_files
            .contains_key(&(source, REBUILD_MARKER_PATH.to_string()))
    }

    /// Return true when the persistent cache contains events for one source.
    pub(crate) fn source_has_cached_events(&self, source: Source) -> bool {
        let Some(cache) = self.cache.as_ref() else {
            return false;
        };
        let state = cache.lock().expect("sink cache mutex poisoned");
        state
            .conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM events WHERE source = ?1)",
                params![source.to_string()],
                |row| row.get(0),
            )
            .expect("query cached source events")
    }

    /// Stage one source's replacement rows until its scan succeeds.
    ///
    /// # Panics
    ///
    /// Panics if the cache mutex is poisoned or a rebuild is already active.
    pub(crate) fn begin_source_rebuild(&self, source: Source) {
        let Some(cache) = self.cache.as_ref() else {
            return;
        };
        let mut state = cache.lock().expect("sink cache mutex poisoned");
        assert!(
            state
                .source_rebuilds
                .insert(source, SourceRebuild::default())
                .is_none(),
            "source rebuild already active"
        );
        drop(state);
    }

    /// Commit a staged source replacement atomically, or discard it on failure.
    ///
    /// # Panics
    ///
    /// Panics if the cache mutex is poisoned, no rebuild is active, or `SQLite` fails.
    pub(crate) fn finish_source_rebuild(&self, source: Source, success: bool) {
        let Some(cache) = self.cache.as_ref() else {
            return;
        };
        let mut state = cache.lock().expect("sink cache mutex poisoned");
        let rebuild = state
            .source_rebuilds
            .remove(&source)
            .expect("source rebuild not active");
        if !success {
            return;
        }
        state
            .conn
            .execute(
                "DELETE FROM events WHERE source = ?1",
                params![source.to_string()],
            )
            .expect("failed to delete replaced events");
        state
            .conn
            .execute(
                "DELETE FROM source_files WHERE source = ?1",
                params![source.to_string()],
            )
            .expect("failed to delete replaced source files");
        for event in &rebuild.events {
            insert_event(&state.conn, event);
        }
        for (path, file_state) in &rebuild.source_files {
            insert_source_file(&state.conn, source, path, file_state);
        }
        state
            .source_files
            .retain(|(cached_source, _), _| *cached_source != source);
        state.source_files.extend(
            rebuild
                .source_files
                .into_iter()
                .map(|(path, file_state)| ((source, path), file_state)),
        );
        drop(state);
    }

    /// # Panics
    ///
    /// Panics if the internal mutexes are poisoned.
    pub fn close(&self) {
        self.close_with_success(true);
    }

    /// Close the event channel and commit or roll back the cached scan.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutexes are poisoned or `SQLite` rejects completion.
    fn close_with_success(&self, success: bool) {
        let _ = self.inner.lock().expect("sink mutex poisoned").take();

        if let Some(cache) = self.cache.as_ref() {
            let mut guard = cache.lock().expect("sink cache mutex poisoned");
            if success {
                let state = &mut *guard;
                persist_events(&state.conn, &mut state.events);
                persist_source_files(&state.conn, &state.source_files);
                state
                    .conn
                    .execute_batch("COMMIT")
                    .expect("failed to commit cache scan transaction");
            } else {
                guard.events.clear();
                guard.source_rebuilds.clear();
                guard
                    .conn
                    .execute_batch("ROLLBACK")
                    .expect("failed to roll back cache scan transaction");
            }
            drop(guard);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonlScanPlan {
    Skip {
        mtime_ns: i64,
        size_bytes: i64,
    },
    ReadFrom {
        start_offset: i64,
        mtime_ns: i64,
        size_bytes: i64,
    },
}

pub(crate) fn plan_jsonl_scan(
    sink: &Sink,
    source: Source,
    path: &Path,
    mtime_ns: i64,
    size_bytes: i64,
) -> JsonlScanPlan {
    let Some(previous) = sink.source_file_state(source, path) else {
        return JsonlScanPlan::ReadFrom {
            start_offset: 0,
            mtime_ns,
            size_bytes,
        };
    };

    if previous.mtime_ns == mtime_ns && previous.size_bytes == size_bytes {
        return JsonlScanPlan::Skip {
            mtime_ns,
            size_bytes,
        };
    }

    if size_bytes > previous.size_bytes && mtime_ns >= previous.mtime_ns {
        return JsonlScanPlan::ReadFrom {
            start_offset: previous.last_offset.min(size_bytes),
            mtime_ns,
            size_bytes,
        };
    }

    JsonlScanPlan::ReadFrom {
        start_offset: 0,
        mtime_ns,
        size_bytes,
    }
}

/// Parse an ISO 8601 UTC timestamp (`YYYY-MM-DDTHH:MM:SS[.fff]Z`) into epoch
/// seconds. Fractional seconds and timezone suffix are ignored — callers that
/// need sub-second resolution must do their own parsing.
pub(crate) fn parse_iso8601_to_epoch(s: &str) -> Option<i64> {
    if s.len() < 19 {
        return None;
    }
    let year: i32 = s.get(0..4)?.parse().ok()?;
    let month: u32 = s.get(5..7)?.parse().ok()?;
    let day: u32 = s.get(8..10)?.parse().ok()?;
    let hour: u32 = s.get(11..13)?.parse().ok()?;
    let min: u32 = s.get(14..16)?.parse().ok()?;
    let sec: u32 = s.get(17..19)?.parse().ok()?;

    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }

    Some(civil_to_epoch(year, month, day, hour, min, sec))
}

#[expect(clippy::cast_sign_loss, clippy::cast_possible_wrap)]
pub(crate) fn civil_to_epoch(y: i32, m: u32, d: u32, h: u32, min: u32, sec: u32) -> i64 {
    let (y, m) = if m <= 2 {
        (i64::from(y) - 1, m + 9)
    } else {
        (i64::from(y), m - 3)
    };
    let era = (if y >= 0 { y } else { y - 399 }) / 400;
    let yoe = (y - era * 400) as u64;
    let doy = (153 * u64::from(m) + 2) / 5 + u64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe as i64 - 719_468;
    days * 86_400 + i64::from(h) * 3_600 + i64::from(min) * 60 + i64::from(sec)
}

pub(crate) fn read_jsonl_from_offset(path: &Path, start_offset: i64) -> io::Result<String> {
    #[cfg(test)]
    bump_jsonl_open_count();

    if start_offset == 0 {
        return std::fs::read_to_string(path);
    }

    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(u64::try_from(start_offset).map_err(
        |_| io::Error::new(io::ErrorKind::InvalidData, "negative JSONL offset"),
    )?))?;
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;
    Ok(contents)
}

fn persist_events(conn: &Connection, events: &mut Vec<UsageEvent>) {
    for chunk in events.chunks(EVENT_BATCH_SIZE) {
        for event in chunk {
            insert_event(conn, event);
        }
    }

    events.clear();
}

fn insert_event(conn: &Connection, event: &UsageEvent) {
    conn.execute(
        "INSERT OR REPLACE INTO events \
         (source, dedup_key, month, timestamp_secs, model, provider, project, input, output, cache_read, cache_write, reasoning, known_cost_usd, byok_usage_inference) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            event.source.to_string(),
            event.dedup_key.as_str(),
            event.month.to_string(),
            event.timestamp_secs,
            event.model.as_str(),
            event.provider.as_str(),
            event.project.as_deref(),
            sqlite_token_count(event.tokens.input),
            sqlite_token_count(event.tokens.output),
            sqlite_token_count(event.tokens.cache_read),
            sqlite_token_count(event.tokens.cache_write),
            sqlite_token_count(event.tokens.reasoning),
            event.known_cost_usd,
            event.byok_usage_inference,
        ],
    )
    .expect("failed to persist usage event");
}

fn sqlite_token_count(value: u64) -> i64 {
    i64::try_from(value).expect("token count exceeds SQLite INTEGER range")
}

fn load_source_files(conn: &Connection) -> HashMap<(Source, String), SourceFileState> {
    let mut stmt = conn
        .prepare(
            "SELECT source, path, mtime_ns, size_bytes, last_offset, prefix_hash, change_ns FROM source_files",
        )
        .expect("prepare source-files query");
    let rows = stmt
        .query_map([], |row| {
            let source: String = row.get(0)?;
            let source = match source.as_str() {
                "claude" => Source::Claude,
                "codex" => Source::Codex,
                "gemini" => Source::Gemini,
                "agy" => Source::Agy,
                "pi" => Source::Pi,
                "opencode" => Source::OpenCode,
                "openrouter" => Source::OpenRouter,
                _ => return Ok(None),
            };
            let path: String = row.get(1)?;
            let mtime_ns: i64 = row.get(2)?;
            let size_bytes: i64 = row.get(3)?;
            let last_offset: i64 = row.get(4)?;
            let prefix_hash: Option<Vec<u8>> = row.get(5)?;
            let change_ns: i64 = row.get(6)?;
            Ok(Some((
                (source, path),
                SourceFileState {
                    mtime_ns,
                    size_bytes,
                    last_offset,
                    prefix_hash,
                    change_ns,
                },
            )))
        })
        .expect("query source-files rows");

    let mut source_files = HashMap::new();
    for row in rows {
        if let Some((key, state)) = row.expect("read source-files row") {
            source_files.insert(key, state);
        }
    }
    source_files
}

fn load_events(conn: &Connection) -> Vec<UsageEvent> {
    let mut stmt = conn
        .prepare(
            "SELECT source, dedup_key, month, timestamp_secs, model, provider, project, \
             input, output, cache_read, cache_write, reasoning, \
             known_cost_usd, byok_usage_inference FROM events",
        )
        .expect("prepare events query");
    let rows = stmt
        .query_map([], |row| {
            let source: String = row.get(0)?;
            let source = match source.as_str() {
                "claude" => Source::Claude,
                "codex" => Source::Codex,
                "gemini" => Source::Gemini,
                "agy" => Source::Agy,
                "pi" => Source::Pi,
                "opencode" => Source::OpenCode,
                "openrouter" => Source::OpenRouter,
                _ => return Ok(None),
            };
            let dedup_key: String = row.get(1)?;
            let month: String = row.get(2)?;
            let Ok(month) = YearMonth::from_str(&month) else {
                return Ok(None);
            };
            let timestamp_secs: i64 = row.get(3)?;
            let model: String = row.get(4)?;
            let provider: String = row.get(5)?;
            let project: Option<String> = row.get(6)?;
            let input: i64 = row.get(7)?;
            let output: i64 = row.get(8)?;
            let cache_read: i64 = row.get(9)?;
            let cache_write: i64 = row.get(10)?;
            let reasoning: i64 = row.get(11)?;
            let known_cost_usd: Option<f64> = row.get(12)?;
            let byok_usage_inference: Option<bool> = row.get(13)?;
            let to_u64 = |v: i64| u64::try_from(v).unwrap_or(0);
            Ok(Some(UsageEvent {
                source,
                month,
                timestamp_secs,
                model: ModelSlug::new(model),
                provider,
                project,
                tokens: TokenCounts {
                    input: to_u64(input),
                    output: to_u64(output),
                    cache_read: to_u64(cache_read),
                    cache_write: to_u64(cache_write),
                    reasoning: to_u64(reasoning),
                },
                dedup_key,
                known_cost_usd,
                byok_usage_inference,
            }))
        })
        .expect("query events rows");

    let mut events = Vec::new();
    for row in rows {
        if let Some(event) = row.expect("read events row") {
            events.push(event);
        }
    }
    events
}

fn persist_source_files(
    conn: &Connection,
    source_files: &HashMap<(Source, String), SourceFileState>,
) {
    if source_files.is_empty() {
        return;
    }

    for ((source, path), state) in source_files {
        insert_source_file(conn, *source, path, state);
    }
}

fn insert_source_file(conn: &Connection, source: Source, path: &str, state: &SourceFileState) {
    conn.execute(
        "INSERT INTO source_files
         (source, path, mtime_ns, size_bytes, last_offset, prefix_hash, change_ns)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(source, path) DO UPDATE
         SET mtime_ns = excluded.mtime_ns,
             size_bytes = excluded.size_bytes,
             last_offset = excluded.last_offset,
             prefix_hash = excluded.prefix_hash,
             change_ns = excluded.change_ns",
        params![
            source.to_string(),
            path,
            state.mtime_ns,
            state.size_bytes,
            state.last_offset,
            state.prefix_hash,
            state.change_ns,
        ],
    )
    .expect("failed to persist source file state");
}

pub async fn run_readers(cx: &Cx, readers: Vec<Box<dyn Reader>>) -> Vec<UsageEvent> {
    let (tx, mut rx) = mpsc::channel(Sink::CAPACITY);
    let sink = Sink::new(tx);

    run_readers_inner(cx, readers, sink, &mut rx)
        .await
        .unwrap_or_default()
}

pub async fn run_readers_with_cache(
    cx: &Cx,
    readers: Vec<Box<dyn Reader>>,
    cache_path: &Path,
) -> Vec<UsageEvent> {
    try_run_readers_with_cache(cx, readers, cache_path)
        .await
        .unwrap_or_default()
}

/// Run readers with persistent caching and fail without returning partial rows.
///
/// # Errors
///
/// Returns all reader failures after the cache transaction rolls back.
pub async fn try_run_readers_with_cache(
    cx: &Cx,
    readers: Vec<Box<dyn Reader>>,
    cache_path: &Path,
) -> Result<Vec<UsageEvent>, ReaderRunError> {
    let (tx, mut rx) = mpsc::channel(Sink::CAPACITY);
    let sink = Sink::new_cached(tx, cache_path);

    let fresh = run_readers_inner(cx, readers, sink, &mut rx).await?;

    // Replay persisted events from prior runs so totals don't decay to deltas.
    // Fresh events from this scan win on (source, dedup_key) collision (they
    // may carry corrected fields). The cache uses INSERT OR REPLACE keyed by
    // (source, dedup_key); we mirror that key shape here so cross-source
    // dedup_key collisions (e.g., a Claude request_id matching an OpenCode
    // message id) don't cause one event to overwrite the other.
    let persisted = load_events(&open_cache(cache_path));
    let mut merged: HashMap<(Source, String), UsageEvent> =
        HashMap::with_capacity(persisted.len() + fresh.len());
    for event in persisted {
        merged.insert((event.source, event.dedup_key.clone()), event);
    }
    for event in fresh {
        merged.insert((event.source, event.dedup_key.clone()), event);
    }
    Ok(merged.into_values().collect())
}

async fn run_readers_inner(
    cx: &Cx,
    readers: Vec<Box<dyn Reader>>,
    sink: Sink,
    rx: &mut mpsc::Receiver<UsageEvent>,
) -> Result<Vec<UsageEvent>, ReaderRunError> {
    let mut scans = FuturesUnordered::new();
    for reader in readers {
        let cx = cx.clone();
        let sink = sink.clone();
        let source = reader.source();
        scans.push(async move { (source, reader.scan(&cx, &sink).await) });
    }

    let readers_done = async {
        let mut errors = Vec::new();
        while let Some((source, outcome)) = scans.next().await {
            match outcome {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => {
                    errors.push(ReaderError::new(format!("{source}: {error}")));
                }
                Outcome::Cancelled(reason) => {
                    errors.push(ReaderError::new(format!("{source}: cancelled: {reason:?}")));
                }
                Outcome::Panicked(_) => {
                    errors.push(ReaderError::new(format!("{source}: reader panicked")));
                }
            }
        }
        sink.close_with_success(errors.is_empty());
        errors
    };

    let drain = async {
        let mut events = Vec::new();
        loop {
            match rx.recv(cx).await {
                Ok(event) => events.push(event),
                Err(mpsc::RecvError::Disconnected | mpsc::RecvError::Cancelled) => break,
                Err(mpsc::RecvError::Empty) => {}
            }
        }
        events
    };

    let (errors, events) = future::join(readers_done, drain).await;
    if errors.is_empty() {
        Ok(events)
    } else {
        Err(ReaderRunError { errors })
    }
}

// Thread-local, not a process-global atomic: each test runs its readers on its
// own thread (the `LabRuntime` drives the future to quiescence synchronously on
// the calling test thread), so a thread-local counter is naturally isolated.
// A shared global would be corrupted by any other test opening a JSONL file
// concurrently, making count assertions flaky under the parallel test runner.
#[cfg(test)]
thread_local! {
    static JSONL_OPEN_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn bump_jsonl_open_count() {
    JSONL_OPEN_COUNT.with(|c| c.set(c.get() + 1));
}

#[cfg(test)]
pub(crate) fn reset_jsonl_open_count() {
    JSONL_OPEN_COUNT.with(|c| c.set(0));
}

#[cfg(test)]
pub(crate) fn jsonl_open_count() -> usize {
    JSONL_OPEN_COUNT.with(std::cell::Cell::get)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use asupersync::lab::{LabConfig, LabRuntime};
    use asupersync::{Budget, CancelReason, Cx};
    use reckon_core::{ModelSlug, TokenCounts, YearMonth, open_cache};
    use tempfile::TempDir;

    #[derive(Debug)]
    struct MockReader {
        source: Source,
        count: usize,
        cancel_after_first_send: bool,
    }

    impl MockReader {
        fn new(source: Source, count: usize) -> Self {
            Self {
                source,
                count,
                cancel_after_first_send: false,
            }
        }

        fn cancelling(source: Source, count: usize) -> Self {
            Self {
                source,
                count,
                cancel_after_first_send: true,
            }
        }
    }

    #[derive(Debug)]
    struct DuplicateKeyReader {
        source: Source,
        count: usize,
        dedup_key: String,
    }

    impl DuplicateKeyReader {
        fn new(source: Source, count: usize, dedup_key: &str) -> Self {
            Self {
                source,
                count,
                dedup_key: dedup_key.to_string(),
            }
        }
    }

    #[async_trait]
    impl Reader for MockReader {
        fn source(&self) -> Source {
            self.source
        }

        async fn scan(&self, cx: &Cx, sink: &Sink) -> Outcome<(), ReaderError> {
            for index in 0..self.count {
                match sink.send(cx, event(self.source, index)).await {
                    Ok(()) => {}
                    Err(SinkError::Cancelled) => {
                        return Outcome::Cancelled(
                            cx.cancel_reason().unwrap_or_else(CancelReason::shutdown),
                        );
                    }
                    Err(err) => return Outcome::Err(ReaderError::new(err.to_string())),
                }

                if self.cancel_after_first_send && index == 0 {
                    cx.set_cancel_reason(CancelReason::shutdown());
                }
            }

            Outcome::ok(())
        }

        fn cache_strategy(&self) -> CacheStrategy {
            CacheStrategy::NeverCache
        }
    }

    #[async_trait]
    impl Reader for DuplicateKeyReader {
        fn source(&self) -> Source {
            self.source
        }

        async fn scan(&self, cx: &Cx, sink: &Sink) -> Outcome<(), ReaderError> {
            for _ in 0..self.count {
                let mut event = event(self.source, 0);
                event.dedup_key = self.dedup_key.clone();
                match sink.send(cx, event).await {
                    Ok(()) => {}
                    Err(err) => return Outcome::Err(ReaderError::new(err.to_string())),
                }
            }

            Outcome::ok(())
        }

        fn cache_strategy(&self) -> CacheStrategy {
            CacheStrategy::NeverCache
        }
    }

    fn event(source: Source, index: usize) -> UsageEvent {
        UsageEvent {
            source,
            month: YearMonth::new(2026, 5),
            timestamp_secs: 1_777_777_777,
            model: ModelSlug::new(format!("model-{source}-{index}")),
            provider: source.to_string(),
            project: Some("test".into()),
            tokens: TokenCounts {
                input: index as u64,
                output: 1,
                cache_read: 0,
                cache_write: 0,
                reasoning: 0,
            },
            dedup_key: format!("{source}-{index}"),
            known_cost_usd: None,
            byok_usage_inference: None,
        }
    }

    fn run_on_lab<T, F>(seed: u64, f: F) -> (LabRuntime, T)
    where
        T: Send + 'static,
        F: FnOnce(Cx) -> futures::future::BoxFuture<'static, T> + Send + 'static,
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
        let value = slot
            .lock()
            .expect("slot mutex poisoned")
            .take()
            .expect("task result");
        (runtime, value)
    }

    #[test]
    fn mock_reader_runs_deterministically_under_lab_runtime() {
        let run = |seed| {
            let (_runtime, mut events) = run_on_lab(seed, |cx| {
                Box::pin(async move {
                    run_readers(&cx, vec![Box::new(MockReader::new(Source::Claude, 100))]).await
                })
            });
            events.sort_by(|a, b| a.dedup_key.cmp(&b.dedup_key));
            events
        };

        let first = run(7);
        let second = run(7);
        assert_eq!(first, second);
        assert_eq!(first.len(), 100);
    }

    #[test]
    fn cancelling_parent_mid_scan_returns_cancelled_and_quiesces() {
        let (runtime, outcome) = run_on_lab(11, |cx| {
            Box::pin(async move {
                MockReader::cancelling(Source::Pi, 100)
                    .scan(&cx, &Sink::new(mpsc::channel(Sink::CAPACITY).0))
                    .await
            })
        });

        assert!(matches!(outcome, Outcome::Cancelled(_)));
        assert!(runtime.is_quiescent());
    }

    #[test]
    fn two_readers_saturate_bounded_channel_without_drops() {
        let (_runtime, mut events) = run_on_lab(19, |cx| {
            Box::pin(async move {
                run_readers(
                    &cx,
                    vec![
                        Box::new(MockReader::new(Source::Claude, 1_500)),
                        Box::new(MockReader::new(Source::Codex, 1_500)),
                    ],
                )
                .await
            })
        });

        events.sort_by(|a, b| a.dedup_key.cmp(&b.dedup_key));
        assert_eq!(events.len(), 3_000);
        assert_eq!(
            events
                .iter()
                .filter(|event| event.source == Source::Claude)
                .count(),
            1_500
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event.source == Source::Codex)
                .count(),
            1_500
        );
    }

    #[test]
    fn cached_run_deduplicates_events_in_db() {
        let cache_dir = TempDir::new().expect("temp cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let (runtime, event_count) = run_on_lab(29, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    let events = run_readers_with_cache(
                        &cx,
                        vec![Box::new(DuplicateKeyReader::new(
                            Source::Claude,
                            12,
                            "dup-key",
                        ))],
                        &cache_path,
                    )
                    .await;

                    let conn = open_cache(&cache_path);
                    let persisted_events: i64 = conn
                        .query_row("SELECT COUNT(*) FROM events", [], |row| {
                            row.get::<_, i64>(0)
                        })
                        .expect("query events count");
                    let persisted_files: i64 = conn
                        .query_row("SELECT COUNT(*) FROM source_files", [], |row| {
                            row.get::<_, i64>(0)
                        })
                        .expect("query source files count");

                    (events.len(), persisted_events, persisted_files)
                })
            }
        });

        assert_eq!(runtime.is_quiescent(), true);
        let (event_count, persisted_events, persisted_source_files) = event_count;
        // run_readers_with_cache merges fresh + persisted events by dedup_key,
        // so all 12 sends collapse to 1 in the returned Vec.
        assert_eq!(event_count, 1);
        assert_eq!(persisted_events, 1);
        assert_eq!(persisted_source_files, 0);
    }

    #[test]
    fn failed_source_rebuild_keeps_prior_rows() {
        let cache_dir = TempDir::new().expect("temp cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let (_runtime, (models, cursor_count)) = run_on_lab(31, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    let (tx, _rx) = mpsc::channel(Sink::CAPACITY);
                    let sink = Sink::new_cached(tx, &cache_path);
                    sink.send(&cx, event(Source::Codex, 1))
                        .await
                        .expect("send prior event");
                    sink.record_source_file(Source::Codex, Path::new("/tmp/prior"), 1, 1, 1);
                    sink.close();

                    let (tx, _rx) = mpsc::channel(Sink::CAPACITY);
                    let sink = Sink::new_cached(tx, &cache_path);
                    sink.begin_source_rebuild(Source::Codex);
                    sink.send(&cx, event(Source::Codex, 2))
                        .await
                        .expect("stage replacement event");
                    sink.record_source_file(Source::Codex, Path::new("/tmp/replacement"), 2, 2, 2);
                    sink.finish_source_rebuild(Source::Codex, false);
                    sink.close();

                    let conn = open_cache(&cache_path);
                    let models = load_events(&conn)
                        .into_iter()
                        .map(|event| event.model.as_str().to_string())
                        .collect::<Vec<_>>();
                    let cursor_count: i64 = conn
                        .query_row(
                            "SELECT COUNT(*) FROM source_files WHERE path = '/tmp/prior'",
                            [],
                            |row| row.get(0),
                        )
                        .expect("count prior cursor");
                    (models, cursor_count)
                })
            }
        });

        assert_eq!(models, vec!["model-codex-1"]);
        assert_eq!(cursor_count, 1);
    }

    #[test]
    fn concurrent_cached_scans_serialize_before_loading_cursors() {
        let cache_dir = TempDir::new().expect("temp cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let (tx, _rx) = mpsc::channel(Sink::CAPACITY);
        let first = Sink::new_cached(tx, &cache_path);

        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (acquired_tx, acquired_rx) = std::sync::mpsc::channel();
        let second_path = cache_path.clone();
        let handle = std::thread::spawn(move || {
            started_tx.send(()).expect("signal second start");
            let (tx, _rx) = mpsc::channel(Sink::CAPACITY);
            let second = Sink::new_cached(tx, &second_path);
            acquired_tx.send(()).expect("signal second acquisition");
            second.close();
        });

        started_rx.recv().expect("second scan started");
        assert!(
            acquired_rx
                .recv_timeout(std::time::Duration::from_millis(100))
                .is_err(),
            "second scan acquired the cache before the first committed"
        );
        first.close();
        acquired_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("second scan acquired cache after first commit");
        handle.join().expect("second scan thread");
    }

    #[test]
    fn failed_reader_returns_no_partial_fresh_events() {
        #[derive(Debug)]
        struct EmitThenFail;

        #[async_trait]
        impl Reader for EmitThenFail {
            fn source(&self) -> Source {
                Source::Codex
            }

            async fn scan(&self, cx: &Cx, sink: &Sink) -> Outcome<(), ReaderError> {
                sink.send(cx, event(Source::Codex, 1))
                    .await
                    .expect("emit partial event");
                Outcome::Err(ReaderError::new("injected reader failure"))
            }

            fn cache_strategy(&self) -> CacheStrategy {
                CacheStrategy::JsonlTail
            }
        }

        let cache_dir = TempDir::new().expect("temp cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let (_runtime, result): (_, Result<Vec<UsageEvent>, ReaderRunError>) = run_on_lab(32, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    try_run_readers_with_cache(&cx, vec![Box::new(EmitThenFail)], &cache_path).await
                })
            }
        });

        let error = result.expect_err("reader failure must reach the caller");
        assert!(error.to_string().contains("injected reader failure"));
        let conn = open_cache(&cache_path);
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM events", [], |row| row.get(0))
            .expect("count rolled-back events");
        assert_eq!(count, 0);
    }

    #[test]
    fn cold_scan_1000_events_all_persisted() {
        let cache_dir = TempDir::new().expect("temp cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let start = std::time::Instant::now();
        let (_runtime, (event_count, db_rows)) = run_on_lab(37, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    let events = run_readers_with_cache(
                        &cx,
                        vec![Box::new(MockReader::new(Source::Claude, 1000))],
                        &cache_path,
                    )
                    .await;

                    let conn = open_cache(&cache_path);
                    let rows: i64 = conn
                        .query_row("SELECT COUNT(*) FROM events", [], |row| {
                            row.get::<_, i64>(0)
                        })
                        .expect("query events count");

                    (events.len(), rows)
                })
            }
        });
        let elapsed = start.elapsed();

        assert_eq!(event_count, 1000);
        assert_eq!(db_rows, 1000);
        assert!(
            elapsed.as_millis() < 200,
            "cold scan took {elapsed:?}, expected < 200ms"
        );
    }

    #[test]
    fn cold_scan_flushes_intermediate_batches() {
        let cache_dir = TempDir::new().expect("temp cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let (_runtime, db_rows) = run_on_lab(41, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    let _events = run_readers_with_cache(
                        &cx,
                        vec![Box::new(MockReader::new(Source::Claude, 7_500))],
                        &cache_path,
                    )
                    .await;

                    let conn = open_cache(&cache_path);
                    let rows: i64 = conn
                        .query_row("SELECT COUNT(*) FROM events", [], |row| {
                            row.get::<_, i64>(0)
                        })
                        .expect("query events count");
                    rows
                })
            }
        });

        assert_eq!(db_rows, 7_500);
    }

    #[test]
    fn replace_updates_cached_events_with_new_values() {
        let cache_dir = TempDir::new().expect("temp cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");

        let (_runtime, _) = run_on_lab(51, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    let mut event = event(Source::OpenRouter, 0);
                    event.dedup_key = "or:2026-05-01:ep-1".into();
                    event.known_cost_usd = Some(0.5);

                    let (tx, mut rx) = mpsc::channel(Sink::CAPACITY);
                    let sink = Sink::new_cached(tx, &cache_path);
                    sink.send(&cx, event).await.expect("send");
                    sink.close();
                    while rx.recv(&cx).await.is_ok() {}
                })
            }
        });

        let cost_before: f64 = {
            let conn = open_cache(&cache_path);
            conn.query_row(
                "SELECT known_cost_usd FROM events WHERE dedup_key = 'or:2026-05-01:ep-1'",
                [],
                |row| row.get(0),
            )
            .expect("query cost")
        };
        assert!((cost_before - 0.5).abs() < f64::EPSILON);

        let (_runtime, _) = run_on_lab(52, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    let mut event = event(Source::OpenRouter, 0);
                    event.dedup_key = "or:2026-05-01:ep-1".into();
                    event.known_cost_usd = Some(1.25);

                    let (tx, mut rx) = mpsc::channel(Sink::CAPACITY);
                    let sink = Sink::new_cached(tx, &cache_path);
                    sink.send(&cx, event).await.expect("send");
                    sink.close();
                    while rx.recv(&cx).await.is_ok() {}
                })
            }
        });

        let conn = open_cache(&cache_path);
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE dedup_key = 'or:2026-05-01:ep-1'",
                [],
                |row| row.get(0),
            )
            .expect("query count");
        let cost_after: f64 = conn
            .query_row(
                "SELECT known_cost_usd FROM events WHERE dedup_key = 'or:2026-05-01:ep-1'",
                [],
                |row| row.get(0),
            )
            .expect("query cost");

        assert_eq!(count, 1);
        assert!((cost_after - 1.25).abs() < f64::EPSILON);
    }

    #[derive(Debug)]
    struct NoOpReader;

    #[async_trait]
    impl Reader for NoOpReader {
        fn source(&self) -> Source {
            Source::Claude
        }

        async fn scan(&self, _cx: &Cx, _sink: &Sink) -> Outcome<(), ReaderError> {
            Outcome::ok(())
        }

        fn cache_strategy(&self) -> CacheStrategy {
            CacheStrategy::JsonlTail
        }
    }

    #[test]
    fn cached_run_replays_persisted_events_when_readers_emit_nothing() {
        let cache_dir = TempDir::new().expect("temp cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");

        // First pass: persist an event under dedup_key "kept-001" via a cached Sink.
        let (_runtime, _) = run_on_lab(61, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    let mut event = event(Source::Claude, 0);
                    event.dedup_key = "kept-001".into();
                    event.tokens.input = 12_345;
                    event.known_cost_usd = Some(0.42);
                    event.byok_usage_inference = Some(true);

                    let (tx, mut rx) = mpsc::channel(Sink::CAPACITY);
                    let sink = Sink::new_cached(tx, &cache_path);
                    sink.send(&cx, event).await.expect("send");
                    sink.close();
                    while rx.recv(&cx).await.is_ok() {}
                })
            }
        });

        // Second pass: open a fresh cached Sink against the same path and run a
        // reader that emits NO events. The returned Vec should still contain
        // "kept-001" because cached events are replayed.
        let (_runtime, events) = run_on_lab(62, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    run_readers_with_cache(&cx, vec![Box::new(NoOpReader)], &cache_path).await
                })
            }
        });

        assert_eq!(events.len(), 1);
        let kept = events
            .iter()
            .find(|e| e.dedup_key == "kept-001")
            .expect("kept-001 replayed from cache");
        assert_eq!(kept.source, Source::Claude);
        assert_eq!(kept.tokens.input, 12_345);
        assert_eq!(kept.known_cost_usd, Some(0.42));
        assert_eq!(kept.byok_usage_inference, Some(true));
        assert_eq!(kept.month, YearMonth::new(2026, 5));
    }

    #[test]
    fn cached_run_merges_fresh_and_persisted_events_fresh_wins() {
        let cache_dir = TempDir::new().expect("temp cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");

        // Persist an event with known_cost_usd=0.5.
        let (_runtime, _) = run_on_lab(71, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    let mut event = event(Source::OpenRouter, 0);
                    event.dedup_key = "or:ep-merge".into();
                    event.known_cost_usd = Some(0.5);

                    let (tx, mut rx) = mpsc::channel(Sink::CAPACITY);
                    let sink = Sink::new_cached(tx, &cache_path);
                    sink.send(&cx, event).await.expect("send");
                    sink.close();
                    while rx.recv(&cx).await.is_ok() {}
                })
            }
        });

        // Persist another event under a different dedup_key.
        let (_runtime, _) = run_on_lab(72, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    let mut event = event(Source::OpenRouter, 0);
                    event.dedup_key = "or:ep-old".into();
                    event.known_cost_usd = Some(0.1);

                    let (tx, mut rx) = mpsc::channel(Sink::CAPACITY);
                    let sink = Sink::new_cached(tx, &cache_path);
                    sink.send(&cx, event).await.expect("send");
                    sink.close();
                    while rx.recv(&cx).await.is_ok() {}
                })
            }
        });

        // Run with a reader that re-emits "or:ep-merge" with an updated cost.
        // Fresh should win; "or:ep-old" should be replayed unchanged.
        #[derive(Debug)]
        struct MergeReader;
        #[async_trait]
        impl Reader for MergeReader {
            fn source(&self) -> Source {
                Source::OpenRouter
            }
            async fn scan(&self, cx: &Cx, sink: &Sink) -> Outcome<(), ReaderError> {
                let mut event = UsageEvent {
                    source: Source::OpenRouter,
                    month: YearMonth::new(2026, 5),
                    timestamp_secs: 1_777_777_777,
                    model: ModelSlug::new("openrouter/test"),
                    provider: "openrouter".into(),
                    project: None,
                    tokens: TokenCounts::default(),
                    dedup_key: "or:ep-merge".into(),
                    known_cost_usd: Some(1.25),
                    byok_usage_inference: None,
                };
                event.dedup_key = "or:ep-merge".into();
                let _ = sink.send(cx, event).await;
                Outcome::ok(())
            }
            fn cache_strategy(&self) -> CacheStrategy {
                CacheStrategy::NeverCache
            }
        }

        let (_runtime, events) = run_on_lab(73, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    run_readers_with_cache(&cx, vec![Box::new(MergeReader)], &cache_path).await
                })
            }
        });

        assert_eq!(events.len(), 2);
        let merge = events
            .iter()
            .find(|e| e.dedup_key == "or:ep-merge")
            .expect("merge key present");
        assert_eq!(merge.known_cost_usd, Some(1.25), "fresh wins on collision");
        let old = events
            .iter()
            .find(|e| e.dedup_key == "or:ep-old")
            .expect("old key replayed");
        assert_eq!(old.known_cost_usd, Some(0.1));
    }

    /// Two events from different sources that happen to share a `dedup_key`
    /// (e.g., a Claude request_id colliding with an OpenCode message id)
    /// must both survive `run_readers_with_cache`. The cache uses
    /// `(source, dedup_key)` as its PRIMARY KEY, so the in-memory merge
    /// must mirror that — using `dedup_key` alone would let one event
    /// overwrite the other.
    #[test]
    fn cached_run_keeps_cross_source_collisions() {
        let cache_dir = TempDir::new().expect("temp cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");

        // Persist a Claude event under `shared-key` so it lives in the cache
        // for the next run.
        let (_runtime, _) = run_on_lab(81, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    let mut event = event(Source::Claude, 0);
                    event.dedup_key = "shared-key".into();
                    event.tokens.input = 111;

                    let (tx, mut rx) = mpsc::channel(Sink::CAPACITY);
                    let sink = Sink::new_cached(tx, &cache_path);
                    sink.send(&cx, event).await.expect("send");
                    sink.close();
                    while rx.recv(&cx).await.is_ok() {}
                })
            }
        });

        // A fresh OpenCode reader emits an event with the same dedup_key.
        // Both rows must end up in the merged Vec returned by
        // `run_readers_with_cache`.
        #[derive(Debug)]
        struct CollidingOpenCodeReader;
        #[async_trait]
        impl Reader for CollidingOpenCodeReader {
            fn source(&self) -> Source {
                Source::OpenCode
            }
            async fn scan(&self, cx: &Cx, sink: &Sink) -> Outcome<(), ReaderError> {
                let event = UsageEvent {
                    source: Source::OpenCode,
                    month: YearMonth::new(2026, 5),
                    timestamp_secs: 1_777_777_777,
                    model: ModelSlug::new("anthropic/claude-opus-4.7"),
                    provider: "anthropic".into(),
                    project: None,
                    tokens: TokenCounts {
                        input: 222,
                        ..TokenCounts::default()
                    },
                    dedup_key: "shared-key".into(),
                    known_cost_usd: None,
                    byok_usage_inference: None,
                };
                let _ = sink.send(cx, event).await;
                Outcome::ok(())
            }
            fn cache_strategy(&self) -> CacheStrategy {
                CacheStrategy::SqlCursor
            }
        }

        let (_runtime, events) = run_on_lab(82, {
            let cache_path = cache_path.clone();
            move |cx| {
                Box::pin(async move {
                    run_readers_with_cache(
                        &cx,
                        vec![Box::new(CollidingOpenCodeReader)],
                        &cache_path,
                    )
                    .await
                })
            }
        });

        assert_eq!(
            events.len(),
            2,
            "both events with the same dedup_key but different sources must survive merge"
        );
        let claude = events
            .iter()
            .find(|e| e.source == Source::Claude && e.dedup_key == "shared-key")
            .expect("Claude event with shared dedup_key");
        assert_eq!(claude.tokens.input, 111);
        let opencode = events
            .iter()
            .find(|e| e.source == Source::OpenCode && e.dedup_key == "shared-key")
            .expect("OpenCode event with shared dedup_key");
        assert_eq!(opencode.tokens.input, 222);
    }

    #[test]
    fn cache_strategy_correct_per_source() {
        use crate::agy::AgyReader;
        use crate::claude::ClaudeReader;
        use crate::codex::CodexReader;
        use crate::gemini::GeminiReader;
        use crate::opencode::OpenCodeReader;
        use crate::openrouter::OpenRouterReader;
        use crate::pi::PiReader;

        assert_eq!(
            ClaudeReader::new().cache_strategy(),
            CacheStrategy::JsonlTail
        );
        assert_eq!(
            CodexReader::new().cache_strategy(),
            CacheStrategy::JsonlTail
        );
        assert_eq!(PiReader::new().cache_strategy(), CacheStrategy::JsonlTail);
        assert_eq!(
            GeminiReader::new().cache_strategy(),
            CacheStrategy::NeverCache
        );
        assert_eq!(AgyReader::new().cache_strategy(), CacheStrategy::NeverCache);
        assert_eq!(
            OpenCodeReader::new().cache_strategy(),
            CacheStrategy::SqlCursor
        );
        assert_eq!(
            OpenRouterReader::new().cache_strategy(),
            CacheStrategy::NeverCache
        );
    }
}
