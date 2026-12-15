use std::ffi::OsStr;
use std::fs::File;
use std::io::Read;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use std::{env, fs, io};

use asupersync::{Cx, Outcome};
use async_trait::async_trait;
use reckon_core::model_map;
use reckon_core::{Source, TokenCounts, UsageEvent, YearMonth};
use regex::Regex;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    CacheStrategy, JsonlScanPlan, Reader, ReaderError, Sink, SinkError, SourceFileIdentity,
    plan_jsonl_scan, read_jsonl_from_offset,
};

/// Represents a Codex session file with its path, session UUID, and date.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SessionFile {
    /// Full path to the session file.
    pub path: PathBuf,
    /// Session UUID extracted from filename.
    pub session_uuid: String,
    /// Date extracted from directory structure (YYYY, MM, DD).
    pub date: (u32, u32, u32),
}

/// Enumerates Codex session files from the date-partitioned directory tree.
///
/// # Errors
///
/// Returns an error if the root directory cannot be read.
pub fn enumerate_sessions(root: &Path) -> io::Result<Vec<SessionFile>> {
    let sessions_dir = root.join("sessions");

    // Return empty list if sessions dir doesn't exist (graceful).
    if !sessions_dir.exists() {
        return Ok(Vec::new());
    }

    let mut files = Vec::new();

    // Walk YYYY directories
    for year_entry in fs::read_dir(&sessions_dir)? {
        let year_entry = year_entry?;
        let year_path = year_entry.path();
        if !year_path.is_dir() {
            continue;
        }

        let year_str = year_entry.file_name().to_string_lossy().to_string();
        let Ok(year) = year_str.parse::<u32>() else {
            continue;
        };

        // Walk MM directories
        for month_entry in fs::read_dir(&year_path)? {
            let month_entry = month_entry?;
            let month_path = month_entry.path();
            if !month_path.is_dir() {
                continue;
            }

            let month_str = month_entry.file_name().to_string_lossy().to_string();
            let Ok(month) = month_str.parse::<u32>() else {
                continue;
            };

            // Walk DD directories
            for day_entry in fs::read_dir(&month_path)? {
                let day_entry = day_entry?;
                let day_path = day_entry.path();
                if !day_path.is_dir() {
                    continue;
                }

                let day_str = day_entry.file_name().to_string_lossy().to_string();
                let Ok(day) = day_str.parse::<u32>() else {
                    continue;
                };

                // Scan for rollout-*.jsonl files
                for file_entry in fs::read_dir(&day_path)? {
                    let file_entry = file_entry?;
                    let file_path = file_entry.path();
                    if !file_path.is_file() {
                        continue;
                    }

                    let file_name = file_entry.file_name().to_string_lossy().to_string();

                    // Only match rollout-*.jsonl files
                    if !file_name.starts_with("rollout-") {
                        continue;
                    }
                    let has_jsonl_ext = Path::new(&file_name)
                        .extension()
                        .is_some_and(|ext| ext.eq_ignore_ascii_case(OsStr::new("jsonl")));
                    if !has_jsonl_ext {
                        continue;
                    }

                    // Extract UUID from filename: rollout-YYYY-MM-DDTHH-MM-SS-<UUID>.jsonl
                    if let Some(uuid) = extract_uuid(&file_name) {
                        files.push(SessionFile {
                            path: file_path,
                            session_uuid: uuid,
                            date: (year, month, day),
                        });
                    }
                }
            }
        }
    }

    // The path contains the full timestamp, so this also gives deterministic
    // ordering for duplicate session IDs on the same day.
    files.sort_by(|left, right| left.path.cmp(&right.path));

    Ok(files)
}

/// Extracts the session UUID from a Codex filename.
///
/// Expected format: `rollout-YYYY-MM-DDTHH-MM-SS-<UUID>.jsonl`
/// The UUID is everything after the timestamp and the final dash, before `.jsonl`.
fn extract_uuid(filename: &str) -> Option<String> {
    // Match: rollout-YYYY-MM-DDTHH-MM-SS-<UUID>.jsonl
    // The UUID portion is after the final dash, before .jsonl
    let name_without_ext = filename.strip_suffix(".jsonl")?;

    // Look for the pattern: rollout-YYYY-MM-DDTHH-MM-SS-<UUID>
    // We need to find where the UUID starts (after the ISO timestamp and final dash)
    let re = Regex::new(r"^rollout-\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}-(.+)$").ok()?;
    let caps = re.captures(name_without_ext)?;
    caps.get(1).map(|m| m.as_str().to_string())
}

pub struct CodexReader {
    root: PathBuf,
}

impl Default for CodexReader {
    fn default() -> Self {
        Self::new()
    }
}

impl CodexReader {
    #[must_use]
    pub fn new() -> Self {
        let root = env::var("CODEX_HOME").map_or_else(
            |_| {
                let mut p = home_dir();
                p.push(".codex");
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

    /// Enumerates all Codex session files in chronological order.
    ///
    /// # Errors
    ///
    /// Returns an error if the sessions directory cannot be read.
    pub fn enumerate(&self) -> io::Result<Vec<SessionFile>> {
        enumerate_sessions(&self.root)
    }
}

fn home_dir() -> PathBuf {
    env::var("HOME").map(PathBuf::from).expect("HOME not set")
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct CodexSessionState {
    previous_totals: Option<RawTokenUsage>,
    active_model: Option<String>,
    provider: Option<String>,
    project: Option<String>,
    rollout_id: String,
    token_event_index: u64,
}

impl CodexSessionState {
    fn for_path(path: &Path) -> Self {
        let rollout_id = path
            .file_name()
            .and_then(OsStr::to_str)
            .map_or_else(|| path.to_string_lossy().into_owned(), str::to_owned);
        Self {
            rollout_id,
            ..Self::default()
        }
    }

    fn on_session_meta(&mut self, payload: SessionMetaPayload) {
        self.previous_totals = None;
        self.active_model = None;
        if self.rollout_id.is_empty()
            && let Some(id) = payload.id
        {
            self.rollout_id = id;
        }
        self.provider = payload.model_provider;
        self.project = payload.cwd;
    }

    fn on_turn_context(&mut self, payload: TurnContextPayload) {
        if let Some(model) = payload.model {
            self.active_model = Some(model);
        }
        if let Some(cwd) = payload.cwd {
            self.project = Some(cwd);
        }
    }

    fn on_token_count(
        &mut self,
        timestamp: &str,
        timestamp_secs: i64,
        info: &TokenCountInfo,
        replay: &mut ReplayFilter,
    ) -> Option<UsageEvent> {
        let token_event_index = self.token_event_index;
        self.token_event_index = self.token_event_index.saturating_add(1);
        let raw_model = info.model.clone().or_else(|| self.active_model.clone())?;
        let usage = select_token_usage(info, &mut self.previous_totals)?;
        let timestamp_ms = parse_iso8601_to_epoch_millis(timestamp)?;
        if !replay.accept(timestamp_ms, usage) {
            return None;
        }

        let tokens = usage.reported_counts();
        if tokens.total() == 0 {
            return None;
        }

        let model = model_map::canonical(Source::Codex, &raw_model, None);

        Some(UsageEvent {
            source: Source::Codex,
            month: YearMonth::from_utc(timestamp_secs),
            timestamp_secs,
            model,
            provider: self.provider.clone().unwrap_or_else(|| "openai".into()),
            project: self.project.clone(),
            tokens,
            // The rollout and token-event ordinal identify one logged request.
            // Proven fork replays are suppressed before an event reaches here.
            dedup_key: format!("{}:{token_event_index}", self.rollout_id),
            known_cost_usd: None,
            byok_usage_inference: None,
        })
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct RawTokenUsage {
    input: u64,
    cache_read: u64,
    cache_write: u64,
    output: u64,
    reasoning: u64,
}

impl RawTokenUsage {
    const fn reported_counts(self) -> TokenCounts {
        TokenCounts {
            // Codex input is inclusive of cache reads. Reckon's v1 contract
            // does not expose Codex cache creation, so keep it in input.
            input: self.input.saturating_sub(self.cache_read),
            output: self.output,
            cache_read: self.cache_read,
            cache_write: 0,
            reasoning: self.reasoning,
        }
    }

    fn delta_from(self, previous: Option<Self>) -> Self {
        let previous = previous.unwrap_or(Self {
            input: 0,
            cache_read: 0,
            cache_write: 0,
            output: 0,
            reasoning: 0,
        });
        Self {
            input: self.input.saturating_sub(previous.input),
            cache_read: self.cache_read.saturating_sub(previous.cache_read),
            cache_write: self.cache_write.saturating_sub(previous.cache_write),
            output: self.output.saturating_sub(previous.output),
            reasoning: self.reasoning.saturating_sub(previous.reasoning),
        }
        .normalized()
    }

    const fn normalized(mut self) -> Self {
        self.cache_read = if self.cache_read < self.input {
            self.cache_read
        } else {
            self.input
        };
        let available_for_write = self.input.saturating_sub(self.cache_read);
        self.cache_write = if self.cache_write < available_for_write {
            self.cache_write
        } else {
            available_for_write
        };
        self
    }

    const fn is_empty(self) -> bool {
        self.input == 0
            && self.cache_read == 0
            && self.cache_write == 0
            && self.output == 0
            && self.reasoning == 0
    }
}

#[derive(Deserialize)]
struct JsonlEntry {
    timestamp: Option<String>,
    #[serde(rename = "type")]
    entry_type: String,
    payload: Value,
}

#[derive(Deserialize)]
struct SessionMetaPayload {
    id: Option<String>,
    cwd: Option<String>,
    model_provider: Option<String>,
}

#[derive(Deserialize)]
struct TurnContextPayload {
    model: Option<String>,
    cwd: Option<String>,
}

#[derive(Deserialize)]
struct EventPayload {
    #[serde(rename = "type")]
    payload_type: String,
    info: Option<TokenCountInfo>,
}

#[derive(Deserialize)]
struct TokenCountInfo {
    total_token_usage: Option<TotalTokenUsage>,
    last_token_usage: Option<TotalTokenUsage>,
    model: Option<String>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[expect(clippy::struct_field_names)]
struct TotalTokenUsage {
    input_tokens: Option<u64>,
    cached_input_tokens: Option<u64>,
    cache_write_input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    reasoning_output_tokens: Option<u64>,
}

impl From<TotalTokenUsage> for RawTokenUsage {
    fn from(value: TotalTokenUsage) -> Self {
        let input = value.input_tokens.unwrap_or(0);
        let cache_read = value.cached_input_tokens.unwrap_or(0).min(input);
        let cache_write = value
            .cache_write_input_tokens
            .unwrap_or(0)
            .min(input.saturating_sub(cache_read));
        Self {
            input,
            cache_read,
            cache_write,
            output: value.output_tokens.unwrap_or(0),
            reasoning: value.reasoning_output_tokens.unwrap_or(0),
        }
    }
}

fn select_token_usage(
    info: &TokenCountInfo,
    previous_totals: &mut Option<RawTokenUsage>,
) -> Option<RawTokenUsage> {
    let total = info.total_token_usage.map(RawTokenUsage::from);
    let cumulative_advanced = total.is_none_or(|current| Some(current) != *previous_totals);
    let usage = info
        .last_token_usage
        .map(RawTokenUsage::from)
        .filter(|_| cumulative_advanced)
        .or_else(|| total.map(|current| current.delta_from(*previous_totals)));
    if let Some(total) = total {
        *previous_totals = Some(total);
    }
    usage.filter(|usage| !usage.is_empty())
}

struct ReplayContext {
    rewritten_at_ms: Option<i64>,
    rewritten_burst_start_ms: Option<i64>,
}

enum ReplayFilter {
    Filtering {
        rewritten_at_ms: Option<i64>,
        rewritten_burst_previous_ms: Option<i64>,
    },
    Done,
}

impl ReplayFilter {
    fn new(context: Option<&ReplayContext>) -> Self {
        context.map_or(Self::Done, |context| Self::Filtering {
            rewritten_at_ms: context.rewritten_at_ms,
            rewritten_burst_previous_ms: context.rewritten_burst_start_ms,
        })
    }

    fn accept(&mut self, timestamp_ms: i64, _usage: RawTokenUsage) -> bool {
        loop {
            match self {
                Self::Filtering {
                    rewritten_at_ms,
                    rewritten_burst_previous_ms,
                } => {
                    if rewritten_at_ms.is_some_and(|rewritten| timestamp_ms == rewritten) {
                        return false;
                    }
                    if let Some(previous_ms) = rewritten_burst_previous_ms
                        && (0..=REWRITTEN_BURST_PAUSE_MS)
                            .contains(&timestamp_ms.saturating_sub(*previous_ms))
                    {
                        *previous_ms = timestamp_ms;
                        return false;
                    }
                    *self = Self::Done;
                }
                Self::Done => return true,
            }
        }
    }
}

enum ScanError {
    Sink(SinkError),
    Io(io::Error),
}

async fn scan_rollout_file(path: &Path, cx: &Cx, sink: &Sink) -> Result<(), ScanError> {
    let metadata = fs::metadata(path).map_err(ScanError::Io)?;
    let mtime_ns =
        file_modified_nanos(metadata.modified().map_err(ScanError::Io)?).map_err(ScanError::Io)?;
    let size_bytes = i64::try_from(metadata.len()).expect("file size too large");
    let change_ns = file_change_nanos(&metadata);
    let previous = sink.source_file_state(Source::Codex, path);

    let start_offset = match plan_jsonl_scan(sink, Source::Codex, path, mtime_ns, size_bytes) {
        JsonlScanPlan::Skip { .. } => {
            if previous
                .as_ref()
                .is_some_and(|previous| previous.change_ns != change_ns)
            {
                return Err(ScanError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Codex rollout identity changed after cache preflight",
                )));
            }
            return Ok(());
        }
        JsonlScanPlan::ReadFrom { start_offset, .. } => start_offset,
    };

    let contents = read_jsonl_from_offset(path, 0).map_err(ScanError::Io)?;
    let after = fs::metadata(path).map_err(ScanError::Io)?;
    let after_mtime_ns =
        file_modified_nanos(after.modified().map_err(ScanError::Io)?).map_err(ScanError::Io)?;
    let after_size_bytes = i64::try_from(after.len()).expect("file size too large");
    let after_change_ns = file_change_nanos(&after);
    if (mtime_ns, size_bytes, change_ns) != (after_mtime_ns, after_size_bytes, after_change_ns)
        || i64::try_from(contents.len()).ok() != Some(size_bytes)
    {
        return Err(ScanError::Io(io::Error::new(
            io::ErrorKind::Interrupted,
            "Codex rollout changed while it was read",
        )));
    }

    let complete_len = contents.rfind('\n').map_or(0, |index| index + 1);
    let complete_contents = &contents[..complete_len];
    let prefix_hash = Sha256::digest(complete_contents.as_bytes()).to_vec();
    let replay_context = build_replay_context(complete_contents);
    let mut state = CodexSessionState::for_path(path);
    let mut replay = ReplayFilter::new(replay_context.as_ref());
    let tail = if start_offset == 0 {
        complete_contents
    } else {
        let offset = usize::try_from(start_offset).map_err(|_| {
            ScanError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                "negative Codex rollout offset",
            ))
        })?;
        let prefix = complete_contents.get(..offset).ok_or_else(|| {
            ScanError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                "Codex rollout offset is not a UTF-8 boundary",
            ))
        })?;
        let actual_prefix_hash = Sha256::digest(prefix.as_bytes());
        if previous.as_ref().and_then(|row| row.prefix_hash.as_deref())
            != Some(actual_prefix_hash.as_slice())
        {
            return Err(ScanError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                "Codex rollout prefix changed after cache preflight",
            )));
        }
        apply_rollout_contents(prefix, &mut state, &mut replay, None, cx).await?;
        complete_contents
            .get(offset..)
            .expect("validated UTF-8 boundary")
    };

    apply_rollout_contents(tail, &mut state, &mut replay, Some(sink), cx).await?;

    sink.record_source_file_with_hash(
        Source::Codex,
        path,
        mtime_ns,
        size_bytes,
        i64::try_from(complete_len).expect("complete JSONL prefix too large"),
        Some(SourceFileIdentity {
            prefix_hash,
            change_ns,
        }),
    );

    Ok(())
}

async fn apply_rollout_contents(
    contents: &str,
    state: &mut CodexSessionState,
    replay: &mut ReplayFilter,
    emit_to: Option<&Sink>,
    cx: &Cx,
) -> Result<(), ScanError> {
    for line in contents.lines() {
        if line.is_empty()
            || !(line.contains(r#""type":"session_meta""#)
                || line.contains(r#""type": "session_meta""#)
                || line.contains(r#""type":"turn_context""#)
                || line.contains(r#""type": "turn_context""#)
                || line.contains(r#""type":"token_count""#)
                || line.contains(r#""type": "token_count""#))
        {
            continue;
        }

        let entry: JsonlEntry = match serde_json::from_str(line) {
            Ok(entry) => entry,
            Err(_) => continue,
        };

        match entry.entry_type.as_str() {
            "session_meta" => {
                let Ok(payload) = serde_json::from_value::<SessionMetaPayload>(entry.payload)
                else {
                    continue;
                };
                state.on_session_meta(payload);
            }
            "turn_context" => {
                let Ok(payload) = serde_json::from_value::<TurnContextPayload>(entry.payload)
                else {
                    continue;
                };
                state.on_turn_context(payload);
            }
            "event_msg" => {
                let Ok(payload) = serde_json::from_value::<EventPayload>(entry.payload) else {
                    continue;
                };
                if payload.payload_type != "token_count" {
                    continue;
                }
                let Some(info) = payload.info else {
                    continue;
                };
                let Some(timestamp) = entry.timestamp.as_deref() else {
                    continue;
                };
                let Some(timestamp_secs) = parse_iso8601_to_epoch(timestamp) else {
                    continue;
                };
                if let Some(event) = state.on_token_count(timestamp, timestamp_secs, &info, replay)
                    && let Some(emit_to) = emit_to
                {
                    emit_to.send(cx, event).await.map_err(ScanError::Sink)?;
                }
            }
            "token_count" => {
                let Ok(payload) = serde_json::from_value::<EventPayload>(entry.payload) else {
                    continue;
                };
                let Some(info) = payload.info else {
                    continue;
                };
                let Some(timestamp) = entry.timestamp.as_deref() else {
                    continue;
                };
                let Some(timestamp_secs) = parse_iso8601_to_epoch(timestamp) else {
                    continue;
                };
                if let Some(event) = state.on_token_count(timestamp, timestamp_secs, &info, replay)
                    && let Some(emit_to) = emit_to
                {
                    emit_to.send(cx, event).await.map_err(ScanError::Sink)?;
                }
            }
            _ => {}
        }
    }

    Ok(())
}

fn file_modified_nanos(modified: SystemTime) -> Result<i64, io::Error> {
    modified
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_nanos()
        .try_into()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "mtime too large for i64"))
}

#[cfg(unix)]
fn file_change_nanos(metadata: &fs::Metadata) -> i64 {
    metadata
        .ctime()
        .saturating_mul(1_000_000_000)
        .saturating_add(metadata.ctime_nsec())
}

/// Windows has no inode change time; the last-write time serves the same
/// cache-invalidation purpose.
#[cfg(not(unix))]
fn file_change_nanos(metadata: &fs::Metadata) -> i64 {
    metadata.modified().ok().and_then(|m| file_modified_nanos(m).ok()).unwrap_or(0)
}

fn parse_iso8601_to_epoch(s: &str) -> Option<i64> {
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

fn parse_iso8601_to_epoch_millis(s: &str) -> Option<i64> {
    let seconds = parse_iso8601_to_epoch(s)?;
    let millis = s
        .get(19..)
        .and_then(|suffix| suffix.strip_prefix('.'))
        .map_or(0, |fraction| {
            let mut value = 0_i64;
            let mut digits = 0;
            for byte in fraction.bytes().take_while(u8::is_ascii_digit).take(3) {
                value = value * 10 + i64::from(byte - b'0');
                digits += 1;
            }
            value * 10_i64.pow(3_u32.saturating_sub(digits))
        });
    seconds.checked_mul(1_000)?.checked_add(millis)
}

#[expect(clippy::cast_sign_loss, clippy::cast_possible_wrap)]
fn civil_to_epoch(y: i32, m: u32, d: u32, h: u32, min: u32, sec: u32) -> i64 {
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

#[async_trait]
impl Reader for CodexReader {
    fn source(&self) -> Source {
        Source::Codex
    }

    async fn scan(&self, cx: &Cx, sink: &Sink) -> Outcome<(), ReaderError> {
        let sessions = match self.enumerate() {
            Ok(sessions) => sessions,
            Err(e) => {
                return Outcome::Err(ReaderError::new(format!(
                    "reading {}: {e}",
                    self.root.join("sessions").display()
                )));
            }
        };
        let migration_rebuild = sink.source_rebuild_required(Source::Codex);
        if migration_rebuild && sessions.is_empty() && sink.source_has_cached_events(Source::Codex)
        {
            return Outcome::Err(ReaderError::new(
                "refusing to replace cached Codex history from an empty session inventory",
            ));
        }
        let rebuild = migration_rebuild
            || sessions
                .iter()
                .any(|session| cached_rollout_requires_rebuild(&session.path, sink));
        if rebuild {
            sink.begin_source_rebuild(Source::Codex);
        }
        let outcome = scan_sessions(&sessions, cx, sink).await;
        if rebuild {
            sink.finish_source_rebuild(Source::Codex, matches!(&outcome, Outcome::Ok(())));
        }
        outcome
    }

    fn cache_strategy(&self) -> CacheStrategy {
        CacheStrategy::JsonlTail
    }
}

async fn scan_sessions(sessions: &[SessionFile], cx: &Cx, sink: &Sink) -> Outcome<(), ReaderError> {
    for session in sessions {
        match scan_rollout_file(&session.path, cx, sink).await {
            Ok(()) => {}
            Err(ScanError::Sink(SinkError::Cancelled)) => {
                return Outcome::Cancelled(
                    cx.cancel_reason()
                        .unwrap_or_else(asupersync::CancelReason::shutdown),
                );
            }
            Err(ScanError::Sink(_)) => return Outcome::ok(()),
            Err(ScanError::Io(e)) => {
                return Outcome::Err(ReaderError::new(format!(
                    "reading {}: {e}",
                    session.path.display()
                )));
            }
        }
    }

    Outcome::ok(())
}

#[derive(Default)]
struct SessionReplayMetadata {
    parent_id: Option<String>,
    forked_at_ms: Option<i64>,
    has_rewritten_history: bool,
}

fn read_session_replay_metadata(contents: &str) -> SessionReplayMetadata {
    let mut lines = contents.lines();
    let Some(line) = lines.next() else {
        return SessionReplayMetadata::default();
    };
    let Ok(entry) = serde_json::from_str::<Value>(line) else {
        return SessionReplayMetadata::default();
    };
    if entry.get("type").and_then(Value::as_str) != Some("session_meta") {
        return SessionReplayMetadata::default();
    }
    let Some(payload) = entry.get("payload") else {
        return SessionReplayMetadata::default();
    };
    let parent_id = payload
        .get("forked_from_id")
        .and_then(Value::as_str)
        .or_else(|| {
            payload
                .pointer("/source/subagent/thread_spawn/parent_thread_id")
                .and_then(Value::as_str)
        })
        .filter(|id| !id.is_empty())
        .map(str::to_string);
    let mut has_rewritten_history = false;
    for line in lines.take(8) {
        if serde_json::from_str::<Value>(line)
            .ok()
            .and_then(|entry| {
                entry
                    .get("type")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .as_deref()
            .is_some_and(|entry_type| entry_type == "compacted" || entry_type == "world_state")
        {
            has_rewritten_history = true;
            break;
        }
    }
    SessionReplayMetadata {
        parent_id,
        forked_at_ms: entry
            .get("timestamp")
            .and_then(Value::as_str)
            .and_then(parse_iso8601_to_epoch_millis),
        has_rewritten_history,
    }
}

const REWRITTEN_BURST_PAUSE_MS: i64 = 1_000;

fn detect_rewritten_burst(contents: &str) -> Option<i64> {
    let mut timestamps = Vec::with_capacity(2);
    for line in contents.lines() {
        let line = line.as_bytes();
        if line.len() > MAX_USAGE_LINE_BYTES {
            continue;
        }
        if !line
            .windows(20)
            .any(|window| window == br#""type":"token_count""#)
            && !line
                .windows(21)
                .any(|window| window == br#""type": "token_count""#)
        {
            continue;
        }
        let Ok(entry) = serde_json::from_slice::<JsonlEntry>(line) else {
            continue;
        };
        if entry.entry_type != "event_msg" && entry.entry_type != "token_count" {
            continue;
        }
        let Ok(payload) = serde_json::from_value::<EventPayload>(entry.payload) else {
            continue;
        };
        if entry.entry_type == "event_msg" && payload.payload_type != "token_count" {
            continue;
        }
        if payload.info.is_none() {
            continue;
        }
        let Some(timestamp_ms) = entry
            .timestamp
            .as_deref()
            .and_then(parse_iso8601_to_epoch_millis)
        else {
            continue;
        };
        timestamps.push(timestamp_ms);
        if timestamps.len() == 2 {
            break;
        }
    }
    let first = *timestamps.first()?;
    let second = *timestamps.get(1)?;
    (0..=REWRITTEN_BURST_PAUSE_MS)
        .contains(&second.saturating_sub(first))
        .then_some(first)
}

const MAX_USAGE_LINE_BYTES: usize = 256 * 1024;

fn cached_rollout_requires_rebuild(path: &Path, sink: &Sink) -> bool {
    let Some(previous) = sink.source_file_state(Source::Codex, path) else {
        return false;
    };
    let Ok(metadata) = fs::metadata(path) else {
        return true;
    };
    let Ok(modified) = metadata.modified() else {
        return true;
    };
    let Ok(mtime_ns) = file_modified_nanos(modified) else {
        return true;
    };
    let Ok(size_bytes) = i64::try_from(metadata.len()) else {
        return true;
    };
    let change_ns = file_change_nanos(&metadata);
    if previous.mtime_ns == mtime_ns
        && previous.size_bytes == size_bytes
        && previous.change_ns == change_ns
    {
        return false;
    }
    if size_bytes <= previous.size_bytes || mtime_ns < previous.mtime_ns {
        return true;
    }
    let offset = previous.last_offset.min(size_bytes);
    let Some(expected_hash) = previous.prefix_hash.as_deref() else {
        return true;
    };
    hash_file_prefix(path, offset).map_or(true, |actual_hash| actual_hash != expected_hash)
}

fn hash_file_prefix(path: &Path, end_offset: i64) -> io::Result<Vec<u8>> {
    let length = u64::try_from(end_offset)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "negative JSONL offset"))?;
    let mut reader = File::open(path)?.take(length);
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 16 * 1024];
    let mut remaining = length;
    while remaining > 0 {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "JSONL prefix ended before cached offset",
            ));
        }
        hasher.update(&buffer[..read]);
        remaining = remaining.saturating_sub(read as u64);
    }
    Ok(hasher.finalize().to_vec())
}

fn build_replay_context(contents: &str) -> Option<ReplayContext> {
    let metadata = read_session_replay_metadata(contents);
    metadata.parent_id.as_deref()?;
    Some(ReplayContext {
        // Codex can rewrite copied history to the exact fork instant.
        // Exact equality plus explicit fork metadata identifies those events
        // without suppressing later rapid child requests.
        rewritten_at_ms: metadata.forked_at_ms,
        // `compacted` and `world_state` records explicitly identify restored
        // history. Only those formats may use this fallback.
        rewritten_burst_start_ms: metadata
            .has_rewritten_history
            .then(|| detect_rewritten_burst(contents))
            .flatten(),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use asupersync::Budget;
    use asupersync::lab::{LabConfig, LabRuntime};
    use filetime::FileTime;
    use proptest::prelude::*;

    use super::*;
    use crate::{ReaderRunError, run_readers, run_readers_with_cache, try_run_readers_with_cache};

    fn run_on_lab<T, F>(seed: u64, f: F) -> T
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
        slot.lock()
            .expect("slot mutex poisoned")
            .take()
            .expect("task result")
    }

    #[test]
    fn extract_uuid_basic() {
        let filename = "rollout-2026-05-10T14-30-45-abc123def456.jsonl";
        let uuid = extract_uuid(filename);
        assert_eq!(uuid, Some("abc123def456".to_string()));
    }

    #[test]
    fn extract_uuid_with_dashes_in_uuid() {
        let filename = "rollout-2026-05-10T14-30-45-abc-123-def.jsonl";
        let uuid = extract_uuid(filename);
        assert_eq!(uuid, Some("abc-123-def".to_string()));
    }

    #[test]
    fn extract_uuid_no_jsonl_extension() {
        let filename = "rollout-2026-05-10T14-30-45-abc123def456.txt";
        let uuid = extract_uuid(filename);
        assert_eq!(uuid, None);
    }

    #[test]
    fn extract_uuid_wrong_prefix() {
        let filename = "session-2026-05-10T14-30-45-abc123def456.jsonl";
        let uuid = extract_uuid(filename);
        assert_eq!(uuid, None);
    }

    #[test]
    fn enumerate_empty_root() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let reader = CodexReader::with_root(tmp.path().to_path_buf());
        let sessions = reader.enumerate().expect("enumerate");
        assert!(sessions.is_empty());
    }

    #[test]
    fn enumerate_nonexistent_root() {
        let root = PathBuf::from("/tmp/nonexistent_codex_root_12345");
        let reader = CodexReader::with_root(root);
        let sessions = reader.enumerate().expect("enumerate");
        assert!(sessions.is_empty());
    }

    #[test]
    fn enumerate_partial_tree() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let sessions_dir = tmp.path().join("sessions");

        // Create only 2026/05 (no 06, no day subdirs initially)
        fs::create_dir_all(sessions_dir.join("2026/05/10")).expect("create 2026/05/10");
        fs::create_dir_all(sessions_dir.join("2026/05/11")).expect("create 2026/05/11");

        // Add rollout files to 2026/05/10
        fs::write(
            sessions_dir.join("2026/05/10/rollout-2026-05-10T10-00-00-session1.jsonl"),
            "dummy",
        )
        .expect("write");
        fs::write(
            sessions_dir.join("2026/05/10/rollout-2026-05-10T11-00-00-session2.jsonl"),
            "dummy",
        )
        .expect("write");

        // Add rollout file to 2026/05/11
        fs::write(
            sessions_dir.join("2026/05/11/rollout-2026-05-11T09-00-00-session3.jsonl"),
            "dummy",
        )
        .expect("write");

        let reader = CodexReader::with_root(tmp.path().to_path_buf());
        let sessions = reader.enumerate().expect("enumerate");

        assert_eq!(sessions.len(), 3);
        // Verify chronological order
        assert_eq!(sessions[0].date, (2026, 5, 10));
        assert_eq!(sessions[1].date, (2026, 5, 10));
        assert_eq!(sessions[2].date, (2026, 5, 11));
    }

    #[test]
    fn enumerate_skip_non_jsonl_files() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let sessions_dir = tmp.path().join("sessions");
        fs::create_dir_all(sessions_dir.join("2026/05/10")).expect("create");

        // Add rollout JSONL file
        fs::write(
            sessions_dir.join("2026/05/10/rollout-2026-05-10T10-00-00-session1.jsonl"),
            "dummy",
        )
        .expect("write");

        // Add non-JSONL files
        fs::write(sessions_dir.join("2026/05/10/logs_2.sqlite"), "dummy").expect("write");
        fs::write(sessions_dir.join("2026/05/10/other-file.txt"), "dummy").expect("write");
        fs::write(
            sessions_dir.join("2026/05/10/session-2026-05-10T10-00-00-session2.jsonl"),
            "dummy",
        )
        .expect("write"); // Wrong prefix, should skip

        let reader = CodexReader::with_root(tmp.path().to_path_buf());
        let sessions = reader.enumerate().expect("enumerate");

        // Should only find the rollout-*.jsonl file
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].session_uuid, "session1");
    }

    #[test]
    fn enumerate_chronological_order_across_days() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let sessions_dir = tmp.path().join("sessions");

        // Create files in reverse order to verify sorting
        let files = vec![
            (
                "2026/05/15/rollout-2026-05-15T10-00-00-c.jsonl",
                (2026, 5, 15),
            ),
            (
                "2026/05/10/rollout-2026-05-10T10-00-00-a.jsonl",
                (2026, 5, 10),
            ),
            (
                "2026/05/12/rollout-2026-05-12T10-00-00-b.jsonl",
                (2026, 5, 12),
            ),
        ];

        for (path, _) in &files {
            let full_path = sessions_dir.join(path);
            fs::create_dir_all(full_path.parent().expect("parent")).expect("create");
            fs::write(&full_path, "dummy").expect("write");
        }

        let reader = CodexReader::with_root(tmp.path().to_path_buf());
        let sessions = reader.enumerate().expect("enumerate");

        assert_eq!(sessions.len(), 3);
        // Verify chronological order
        assert_eq!(sessions[0].date, (2026, 5, 10));
        assert_eq!(sessions[0].session_uuid, "a");
        assert_eq!(sessions[1].date, (2026, 5, 12));
        assert_eq!(sessions[1].session_uuid, "b");
        assert_eq!(sessions[2].date, (2026, 5, 15));
        assert_eq!(sessions[2].session_uuid, "c");
    }

    #[test]
    fn rollout_sample_yields_known_events() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let fixture_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("tests")
            .join("fixtures")
            .join("codex");
        let session_path = tmp
            .path()
            .join("sessions")
            .join("2026")
            .join("05")
            .join("10")
            .join("rollout-2026-05-10T12-00-00-session-123.jsonl");
        fs::create_dir_all(session_path.parent().expect("parent")).expect("create sessions dir");
        fs::copy(fixture_dir.join("rollout-sample.jsonl"), &session_path).expect("copy fixture");

        let events: Vec<UsageEvent> = run_on_lab(42, move |cx| {
            let root = tmp.path().to_path_buf();
            Box::pin(async move {
                let _tmp = tmp;
                run_readers(&cx, vec![Box::new(CodexReader::with_root(root))]).await
            })
        });

        // Fixture cumulative readings (input_tokens is inclusive of cached):
        //   reading 1: input=100, cached=10  -> uncached=90,  cache_read=10
        //   reading 2: input=150, cached=15  -> uncached=135, cache_read=15
        //   reading 3: input=190, cached=20  -> uncached=170, cache_read=20
        // Emitted deltas:
        //   event 1: input=90,  cache_read=10, output=20, reasoning=5
        //   event 2: input=45,  cache_read=5,  output=10, reasoning=1
        //   event 3: input=35,  cache_read=5,  output=20, reasoning=2
        assert_eq!(events.len(), 3);
        assert_eq!(
            events,
            vec![
                UsageEvent {
                    source: Source::Codex,
                    month: YearMonth::new(2026, 5),
                    timestamp_secs: 1_778_414_402,
                    model: model_map::canonical(Source::Codex, "gpt-5.2", None),
                    provider: "openai".into(),
                    project: Some("/home/bob/src/reckon".into()),
                    tokens: TokenCounts {
                        input: 90,
                        output: 20,
                        cache_read: 10,
                        cache_write: 0,
                        reasoning: 5,
                    },
                    dedup_key: "rollout-2026-05-10T12-00-00-session-123.jsonl:0".into(),
                    known_cost_usd: None,
                    byok_usage_inference: None,
                },
                UsageEvent {
                    source: Source::Codex,
                    month: YearMonth::new(2026, 5),
                    timestamp_secs: 1_778_414_404,
                    model: model_map::canonical(Source::Codex, "gpt-5.2", None),
                    provider: "openai".into(),
                    project: Some("/home/bob/src/reckon".into()),
                    tokens: TokenCounts {
                        input: 45,
                        output: 10,
                        cache_read: 5,
                        cache_write: 0,
                        reasoning: 1,
                    },
                    dedup_key: "rollout-2026-05-10T12-00-00-session-123.jsonl:1".into(),
                    known_cost_usd: None,
                    byok_usage_inference: None,
                },
                UsageEvent {
                    source: Source::Codex,
                    month: YearMonth::new(2026, 5),
                    timestamp_secs: 1_778_414_406,
                    model: model_map::canonical(Source::Codex, "gpt-5.2-codex", None),
                    provider: "openai".into(),
                    project: Some("/home/bob/src/reckon".into()),
                    tokens: TokenCounts {
                        input: 35,
                        output: 20,
                        cache_read: 5,
                        cache_write: 0,
                        reasoning: 2,
                    },
                    dedup_key: "rollout-2026-05-10T12-00-00-session-123.jsonl:2".into(),
                    known_cost_usd: None,
                    byok_usage_inference: None,
                },
            ]
        );
    }

    #[test]
    fn rollout_missing_token_count_yields_zero_events() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let session_path = tmp
            .path()
            .join("sessions")
            .join("2026")
            .join("05")
            .join("10")
            .join("rollout-2026-05-10T12-00-00-session-123.jsonl");
        fs::create_dir_all(session_path.parent().expect("parent")).expect("create sessions dir");
        fs::write(
            &session_path,
            concat!(
                "{\"timestamp\":\"2026-05-10T12:00:00.000Z\",\"type\":\"session_meta\",\"payload\":{\"id\":\"session-123\",\"cwd\":\"/home/bob/src/reckon\",\"model_provider\":\"openai\"}}\n",
                "{\"timestamp\":\"2026-05-10T12:00:01.000Z\",\"type\":\"turn_context\",\"payload\":{\"model\":\"gpt-5.2\",\"cwd\":\"/home/bob/src/reckon\"}}\n"
            ),
        )
        .expect("write fixture");

        let events: Vec<UsageEvent> = run_on_lab(7, move |cx| {
            let root = tmp.path().to_path_buf();
            Box::pin(async move {
                let _tmp = tmp;
                run_readers(&cx, vec![Box::new(CodexReader::with_root(root))]).await
            })
        });

        assert!(events.is_empty());
    }

    #[test]
    fn larger_ascii_rewrite_replaces_stale_cached_events() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_dir = tempfile::tempdir().expect("cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let session_path = tmp
            .path()
            .join("sessions/2026/09/03/rollout-2026-09-03T12-00-00-rewritten.jsonl");
        fs::create_dir_all(session_path.parent().expect("parent")).expect("create sessions dir");

        let initial = format!(
            "{}{{\"padding\":\"{}\"}}\n",
            concat!(
                "{\"timestamp\":\"2026-09-03T11:00:00.000Z\",\"type\":\"session_meta\",\"payload\":{\"id\":\"old-session\",\"cwd\":\"/tmp\",\"model_provider\":\"openai\"}}\n",
                "{\"timestamp\":\"2026-09-03T11:00:01.000Z\",\"type\":\"turn_context\",\"payload\":{\"model\":\"gpt-5.6-sol\"}}\n",
                "{\"timestamp\":\"2026-09-03T11:00:02.000Z\",\"type\":\"token_count\",\"payload\":{\"type\":\"token_count\",\"info\":{\"total_token_usage\":{\"input_tokens\":100,\"cached_input_tokens\":80,\"output_tokens\":10,\"reasoning_output_tokens\":1}}}}\n"
            ),
            "x".repeat(512),
        );
        fs::write(&session_path, &initial).expect("write initial rollout");
        let initial_time = FileTime::from_unix_time(100, 0);
        filetime::set_file_times(&session_path, initial_time, initial_time)
            .expect("set initial mtime");

        let root = tmp.path().to_path_buf();
        let first_cache_path = cache_path.clone();
        let first_events: Vec<UsageEvent> = run_on_lab(55, move |cx| {
            Box::pin(async move {
                run_readers_with_cache(
                    &cx,
                    vec![Box::new(CodexReader::with_root(root))],
                    &first_cache_path,
                )
                .await
            })
        });
        assert_eq!(first_events.len(), 1);
        assert_eq!(first_events[0].model.as_str(), "gpt-5.6-sol");

        // Keep this rewrite larger and entirely ASCII. Size and UTF-8 boundary
        // checks alone cannot distinguish it from an append.
        let padding = "y".repeat(initial.len() + 64);
        let updated = format!(
            concat!(
                "{{\"padding\":\"{}\"}}\n",
                "{{\"timestamp\":\"2026-09-03T12:00:00.000Z\",\"type\":\"session_meta\",\"payload\":{{\"id\":\"rewritten-session\",\"cwd\":\"/tmp\",\"model_provider\":\"openai\"}}}}\n",
                "{{\"timestamp\":\"2026-09-03T12:00:01.000Z\",\"type\":\"turn_context\",\"payload\":{{\"model\":\"gpt-6-astra\"}}}}\n",
                "{{\"timestamp\":\"2026-09-03T12:00:02.000Z\",\"type\":\"token_count\",\"payload\":{{\"type\":\"token_count\",\"info\":{{\"total_token_usage\":{{\"input_tokens\":10,\"cached_input_tokens\":0,\"output_tokens\":2,\"reasoning_output_tokens\":0}}}}}}}}\n"
            ),
            padding,
        );
        fs::write(&session_path, updated).expect("rewrite rollout");
        let updated_time = FileTime::from_unix_time(200, 0);
        filetime::set_file_times(&session_path, updated_time, updated_time)
            .expect("set updated mtime");

        let root = tmp.path().to_path_buf();
        let second_cache_path = cache_path.clone();
        let events: Vec<UsageEvent> = run_on_lab(56, move |cx| {
            Box::pin(async move {
                run_readers_with_cache(
                    &cx,
                    vec![Box::new(CodexReader::with_root(root))],
                    &second_cache_path,
                )
                .await
            })
        });

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].model.as_str(), "gpt-6-astra");
        assert_eq!(events[0].tokens.input, 10);
        assert_eq!(events[0].tokens.output, 2);
    }

    // Forges the mtime, so only the inode change time (Unix ctime) can see the
    // rewrite; Windows falls back to the last-write time (see `file_change_nanos`).
    #[cfg(unix)]
    #[test]
    fn rewrite_after_preflight_rolls_back_without_mixing_snapshots() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_dir = tempfile::tempdir().expect("cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let session_path = tmp
            .path()
            .join("sessions/2026/09/03/rollout-2026-09-03T12-00-00-race.jsonl");
        fs::create_dir_all(session_path.parent().expect("parent")).expect("create sessions dir");
        let initial = format!(
            concat!(
                "{{\"timestamp\":\"2026-09-03T11:00:00.000Z\",\"type\":\"session_meta\",\"payload\":{{\"id\":\"old-session\",\"model_provider\":\"openai\"}}}}\n",
                "{{\"timestamp\":\"2026-09-03T11:00:01.000Z\",\"type\":\"turn_context\",\"payload\":{{\"model\":\"gpt-5.6-sol\"}}}}\n",
                "{{\"timestamp\":\"2026-09-03T11:00:02.000Z\",\"type\":\"token_count\",\"payload\":{{\"type\":\"token_count\",\"info\":{{\"total_token_usage\":{{\"input_tokens\":100,\"output_tokens\":10}}}}}}}}\n",
                "{{\"padding\":\"{}\"}}\n"
            ),
            "x".repeat(256),
        );
        fs::write(&session_path, &initial).expect("write initial rollout");
        let root = tmp.path().to_path_buf();
        let first_cache = cache_path.clone();
        let _: Vec<UsageEvent> = run_on_lab(61, move |cx| {
            Box::pin(async move {
                run_readers_with_cache(
                    &cx,
                    vec![Box::new(CodexReader::with_root(root))],
                    &first_cache,
                )
                .await
            })
        });

        let (tx, _rx) = asupersync::channel::mpsc::channel(Sink::CAPACITY);
        let sink = Sink::new_cached(tx, &cache_path);
        assert!(!cached_rollout_requires_rebuild(&session_path, &sink));
        let updated = format!(
            concat!(
                "{{\"timestamp\":\"2026-09-03T12:00:00.000Z\",\"type\":\"session_meta\",\"payload\":{{\"id\":\"new-session\",\"model_provider\":\"openai\"}}}}\n",
                "{{\"timestamp\":\"2026-09-03T12:00:01.000Z\",\"type\":\"turn_context\",\"payload\":{{\"model\":\"gpt-6-astra\"}}}}\n",
                "{{\"timestamp\":\"2026-09-03T12:00:02.000Z\",\"type\":\"token_count\",\"payload\":{{\"type\":\"token_count\",\"info\":{{\"total_token_usage\":{{\"input_tokens\":200,\"output_tokens\":20}}}}}}}}\n",
                "{{\"padding\":\"{}\"}}\n"
            ),
            "y".repeat(initial.len()),
        );
        fs::write(&session_path, updated).expect("rewrite after preflight");

        let race_path = session_path.clone();
        let failed = run_on_lab(62, move |cx| {
            Box::pin(async move {
                let result = scan_rollout_file(&race_path, &cx, &sink).await;
                sink.close_with_success(result.is_ok());
                result.is_err()
            })
        });
        assert!(failed);

        let conn = reckon_core::open_cache(&cache_path);
        let model: String = conn
            .query_row(
                "SELECT model FROM events WHERE source = 'codex'",
                [],
                |row| row.get(0),
            )
            .expect("load preserved event");
        assert_eq!(model, "gpt-5.6-sol");
    }

    #[test]
    fn split_jsonl_record_is_read_after_completion() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_dir = tempfile::tempdir().expect("cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let session_path = tmp
            .path()
            .join("sessions/2026/09/03/rollout-2026-09-03T12-00-00-split.jsonl");
        fs::create_dir_all(session_path.parent().expect("parent")).expect("create sessions dir");
        let complete_prefix = concat!(
            "{\"timestamp\":\"2026-09-03T12:00:00.000Z\",\"type\":\"session_meta\",\"payload\":{\"id\":\"split\",\"model_provider\":\"openai\"}}\n",
            "{\"timestamp\":\"2026-09-03T12:00:01.000Z\",\"type\":\"turn_context\",\"payload\":{\"model\":\"gpt-6-astra\"}}\n",
        );
        let partial = "{\"timestamp\":\"2026-09-03T12:00:02.000Z\",\"type\":\"token_count\",\"payload\":{\"type\":\"token_count\",\"info\":{\"total_token_usage\":{\"input_tokens\":100";
        let initial = format!("{complete_prefix}{partial}");
        fs::write(&session_path, &initial).expect("write partial rollout");

        let first_root = tmp.path().to_path_buf();
        let first_cache = cache_path.clone();
        let first: Vec<UsageEvent> = run_on_lab(63, move |cx| {
            Box::pin(async move {
                run_readers_with_cache(
                    &cx,
                    vec![Box::new(CodexReader::with_root(first_root))],
                    &first_cache,
                )
                .await
            })
        });
        assert!(first.is_empty());

        fs::write(
            &session_path,
            format!("{initial},\"cached_input_tokens\":80,\"output_tokens\":10}}}}}}}}\n"),
        )
        .expect("complete rollout record");
        let second_root = tmp.path().to_path_buf();
        let second: Vec<UsageEvent> = run_on_lab(64, move |cx| {
            Box::pin(async move {
                run_readers_with_cache(
                    &cx,
                    vec![Box::new(CodexReader::with_root(second_root))],
                    &cache_path,
                )
                .await
            })
        });

        assert_eq!(second.len(), 1);
        assert_eq!(second[0].tokens.input, 20);
        assert_eq!(second[0].tokens.cache_read, 80);
        assert_eq!(second[0].tokens.output, 10);
    }

    #[test]
    fn rewritten_file_does_not_reuse_stale_replay_metadata() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let session_path = tmp
            .path()
            .join("sessions/2026/09/03/rollout-2026-09-03T12-00-00-replay-race.jsonl");
        fs::create_dir_all(session_path.parent().expect("parent")).expect("create sessions dir");
        let stale = concat!(
            "{\"timestamp\":\"2026-09-03T12:00:00.000Z\",\"type\":\"session_meta\",\"payload\":{\"id\":\"old\",\"forked_from_id\":\"parent\",\"model_provider\":\"openai\"}}\n",
            "{\"timestamp\":\"2026-09-03T12:00:00.000Z\",\"type\":\"world_state\",\"payload\":{}}\n",
        );
        fs::write(&session_path, stale).expect("write stale fork metadata");
        assert!(
            build_replay_context(&fs::read_to_string(&session_path).expect("read stale snapshot"))
                .is_some()
        );

        fs::write(
            &session_path,
            concat!(
                "{\"timestamp\":\"2026-09-03T12:00:00.000Z\",\"type\":\"session_meta\",\"payload\":{\"id\":\"fresh\",\"model_provider\":\"openai\"}}\n",
                "{\"timestamp\":\"2026-09-03T12:00:00.000Z\",\"type\":\"turn_context\",\"payload\":{\"model\":\"gpt-6-astra\"}}\n",
                "{\"timestamp\":\"2026-09-03T12:00:00.000Z\",\"type\":\"token_count\",\"payload\":{\"type\":\"token_count\",\"info\":{\"total_token_usage\":{\"input_tokens\":100,\"cached_input_tokens\":80,\"output_tokens\":10}}}}\n"
            ),
        )
        .expect("replace with fresh rollout");

        let root = tmp.path().to_path_buf();
        let events: Vec<UsageEvent> = run_on_lab(65, move |cx| {
            Box::pin(
                async move { run_readers(&cx, vec![Box::new(CodexReader::with_root(root))]).await },
            )
        });
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].tokens.output, 10);
    }

    // Forges the mtime, so only the inode change time (Unix ctime) can see the
    // rewrite; Windows falls back to the last-write time (see `file_change_nanos`).
    #[cfg(unix)]
    #[test]
    fn same_size_and_mtime_rewrite_requires_rebuild() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_path = tmp.path().join("index.sqlite");
        let rollout = tmp.path().join("rollout.jsonl");
        fs::write(&rollout, "aaaa").expect("write initial file");
        let fixed_time = FileTime::from_unix_time(100, 0);
        filetime::set_file_times(&rollout, fixed_time, fixed_time).expect("set initial mtime");
        let metadata = fs::metadata(&rollout).expect("initial metadata");
        let mtime_ns =
            file_modified_nanos(metadata.modified().expect("initial mtime")).expect("mtime nanos");
        let change_ns = file_change_nanos(&metadata);
        let (tx, _rx) = asupersync::channel::mpsc::channel(Sink::CAPACITY);
        let sink = Sink::new_cached(tx, &cache_path);
        sink.record_source_file_with_hash(
            Source::Codex,
            &rollout,
            mtime_ns,
            4,
            4,
            Some(SourceFileIdentity {
                prefix_hash: Sha256::digest(b"aaaa").to_vec(),
                change_ns,
            }),
        );
        sink.close();

        fs::write(&rollout, "bbbb").expect("rewrite same-size file");
        filetime::set_file_times(&rollout, fixed_time, fixed_time).expect("restore mtime");
        let (tx, _rx) = asupersync::channel::mpsc::channel(Sink::CAPACITY);
        let sink = Sink::new_cached(tx, &cache_path);
        assert!(cached_rollout_requires_rebuild(&rollout, &sink));
        sink.close_with_success(false);
    }

    #[test]
    fn migration_rebuild_keeps_cached_history_when_inventory_is_empty() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_dir = tempfile::tempdir().expect("cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let conn = reckon_core::open_cache(&cache_path);
        conn.execute(
            "INSERT INTO events
             (source, dedup_key, month, timestamp_secs, model, provider, input, output)
             VALUES ('codex', 'prior', '2026-07', 1780000000, 'gpt-5.6-sol', 'openai', 10, 2)",
            [],
        )
        .expect("insert prior event");
        conn.execute(
            "INSERT INTO source_files
             (source, path, mtime_ns, size_bytes, last_offset, change_ns)
             VALUES ('codex', '__reckon_source_rebuild_v4__', -1, -1, 0, -1)",
            [],
        )
        .expect("insert rebuild marker");
        drop(conn);

        let root = tmp.path().to_path_buf();
        let scan_cache_path = cache_path.clone();
        let result: Result<Vec<UsageEvent>, ReaderRunError> = run_on_lab(59, move |cx| {
            Box::pin(async move {
                try_run_readers_with_cache(
                    &cx,
                    vec![Box::new(CodexReader::with_root(root))],
                    &scan_cache_path,
                )
                .await
            })
        });

        assert!(result.is_err(), "missing inventory must fail the scan");
        let conn = reckon_core::open_cache(&cache_path);
        let (dedup_key, input): (String, i64) = conn
            .query_row(
                "SELECT dedup_key, input FROM events WHERE source = 'codex'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("load preserved Codex history");
        assert_eq!(dedup_key, "prior");
        assert_eq!(input, 10);
    }

    #[test]
    fn last_usage_prevents_machine_cumulative_total_from_becoming_session_usage() {
        let mut state = CodexSessionState::default();
        state.on_session_meta(SessionMetaPayload {
            id: Some("session-global-total".into()),
            cwd: Some("/tmp/project".into()),
            model_provider: Some("openai".into()),
        });
        state.on_turn_context(TurnContextPayload {
            model: Some("gpt-5.6-sol".into()),
            cwd: None,
        });
        let info = TokenCountInfo {
            total_token_usage: Some(TotalTokenUsage {
                input_tokens: Some(1_425_927_076),
                cached_input_tokens: Some(1_406_663_168),
                cache_write_input_tokens: Some(0),
                output_tokens: Some(2_350_722),
                reasoning_output_tokens: Some(955_258),
            }),
            last_token_usage: Some(TotalTokenUsage {
                input_tokens: Some(23_008),
                cached_input_tokens: Some(18_944),
                cache_write_input_tokens: Some(0),
                output_tokens: Some(428),
                reasoning_output_tokens: Some(235),
            }),
            model: None,
        };

        let event = emit_test_event(&mut state, 1_778_414_400, info).expect("usage event");

        assert_eq!(event.tokens.input, 4_064);
        assert_eq!(event.tokens.cache_read, 18_944);
        assert_eq!(event.tokens.output, 428);
        assert_eq!(event.tokens.reasoning, 235);
    }

    #[test]
    fn forked_session_does_not_count_replayed_parent_usage() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_dir = tempfile::tempdir().expect("cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let parent_path = tmp
            .path()
            .join("sessions/2026/07/01/rollout-2026-07-01T12-00-00-parent-session.jsonl");
        let child_path = tmp
            .path()
            .join("sessions/2026/07/01/rollout-2026-07-01T12-01-00-child-session.jsonl");
        fs::create_dir_all(parent_path.parent().expect("parent directory"))
            .expect("create sessions directory");
        fs::write(
            &parent_path,
            concat!(
                "{\"timestamp\":\"2026-07-01T12:00:00.000Z\",\"type\":\"session_meta\",\"payload\":{\"id\":\"parent-session\",\"cwd\":\"/tmp\",\"model_provider\":\"openai\"}}\n",
                "{\"timestamp\":\"2026-07-01T12:00:01.000Z\",\"type\":\"turn_context\",\"payload\":{\"model\":\"gpt-5.6-sol\"}}\n",
                "{\"timestamp\":\"2026-07-01T12:00:02.000Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"token_count\",\"info\":{\"total_token_usage\":{\"input_tokens\":100,\"cached_input_tokens\":80,\"output_tokens\":10},\"last_token_usage\":{\"input_tokens\":100,\"cached_input_tokens\":80,\"output_tokens\":10}}}}\n",
                "{\"timestamp\":\"2026-07-01T12:00:04.000Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"token_count\",\"info\":{\"total_token_usage\":{\"input_tokens\":150,\"cached_input_tokens\":120,\"output_tokens\":15},\"last_token_usage\":{\"input_tokens\":50,\"cached_input_tokens\":40,\"output_tokens\":5}}}}\n"
            ),
        )
        .expect("write parent rollout");
        fs::write(
            &child_path,
            concat!(
                "{\"timestamp\":\"2026-07-01T12:01:00.000Z\",\"type\":\"session_meta\",\"payload\":{\"id\":\"child-session\",\"forked_from_id\":\"parent-session\",\"cwd\":\"/tmp\",\"model_provider\":\"openai\"}}\n",
                "{\"timestamp\":\"2026-07-01T12:01:00.000Z\",\"type\":\"world_state\",\"payload\":{}}\n",
                "{\"timestamp\":\"2026-07-01T12:01:00.010Z\",\"type\":\"turn_context\",\"payload\":{\"model\":\"gpt-5.6-sol\"}}\n",
                "{\"timestamp\":\"2026-07-01T12:01:00.020Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"token_count\",\"info\":{\"total_token_usage\":{\"input_tokens\":100,\"cached_input_tokens\":80,\"output_tokens\":10},\"last_token_usage\":{\"input_tokens\":100,\"cached_input_tokens\":80,\"output_tokens\":10}}}}\n",
                "{\"timestamp\":\"2026-07-01T12:01:00.030Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"token_count\",\"info\":{\"total_token_usage\":{\"input_tokens\":150,\"cached_input_tokens\":120,\"output_tokens\":15},\"last_token_usage\":{\"input_tokens\":50,\"cached_input_tokens\":40,\"output_tokens\":5}}}}\n",
                "{\"timestamp\":\"2026-07-01T12:01:05.000Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"token_count\",\"info\":{\"total_token_usage\":{\"input_tokens\":175,\"cached_input_tokens\":140,\"output_tokens\":18},\"last_token_usage\":{\"input_tokens\":25,\"cached_input_tokens\":20,\"output_tokens\":3}}}}\n"
            ),
        )
        .expect("write child rollout");

        let root = tmp.path().to_path_buf();
        let events: Vec<UsageEvent> = run_on_lab(57, move |cx| {
            Box::pin(async move {
                run_readers_with_cache(
                    &cx,
                    vec![Box::new(CodexReader::with_root(root))],
                    &cache_path,
                )
                .await
            })
        });

        assert_eq!(events.len(), 3);
        let total = events
            .iter()
            .fold(TokenCounts::default(), |mut sum, event| {
                sum += event.tokens;
                sum
            });
        assert_eq!(total.input, 35);
        assert_eq!(total.cache_read, 140);
        assert_eq!(total.output, 18);
    }

    #[test]
    fn distinct_sessions_keep_identical_request_tuples() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_dir = tempfile::tempdir().expect("cache dir");
        let cache_path = cache_dir.path().join("index.sqlite");
        let parent_path = tmp
            .path()
            .join("sessions/2026/07/01/rollout-2026-07-01T12-00-00-shared-session.jsonl");
        let child_path = tmp
            .path()
            .join("sessions/2026/07/01/rollout-2026-07-01T12-01-00-shared-session.jsonl");
        fs::create_dir_all(parent_path.parent().expect("parent directory"))
            .expect("create sessions directory");
        fs::write(
            &parent_path,
            concat!(
                "{\"timestamp\":\"2026-07-01T12:00:00.000Z\",\"type\":\"session_meta\",\"payload\":{\"id\":\"shared-session\",\"cwd\":\"/tmp\",\"model_provider\":\"openai\"}}\n",
                "{\"timestamp\":\"2026-07-01T12:00:01.000Z\",\"type\":\"turn_context\",\"payload\":{\"model\":\"gpt-5.6-sol\"}}\n",
                "{\"timestamp\":\"2026-07-01T12:00:02.000Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"token_count\",\"info\":{\"last_token_usage\":{\"input_tokens\":100,\"cached_input_tokens\":80,\"output_tokens\":10}}}}\n"
            ),
        )
        .expect("write parent rollout");
        fs::write(
            &child_path,
            concat!(
                "{\"timestamp\":\"2026-07-01T12:01:00.000Z\",\"type\":\"session_meta\",\"payload\":{\"id\":\"shared-session\",\"cwd\":\"/tmp\",\"model_provider\":\"openai\"}}\n",
                "{\"timestamp\":\"2026-07-01T12:01:01.000Z\",\"type\":\"turn_context\",\"payload\":{\"model\":\"gpt-5.6-sol\"}}\n",
                "{\"timestamp\":\"2026-07-01T12:00:02.000Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"token_count\",\"info\":{\"last_token_usage\":{\"input_tokens\":100,\"cached_input_tokens\":80,\"output_tokens\":10}}}}\n"
            ),
        )
        .expect("write child rollout");

        let root = tmp.path().to_path_buf();
        let events: Vec<UsageEvent> = run_on_lab(60, move |cx| {
            Box::pin(async move {
                run_readers_with_cache(
                    &cx,
                    vec![Box::new(CodexReader::with_root(root))],
                    &cache_path,
                )
                .await
            })
        });

        assert_eq!(events.len(), 2);
        assert_eq!(
            events.iter().map(|event| event.tokens.output).sum::<u64>(),
            20
        );
    }

    #[test]
    fn missing_parent_does_not_suppress_rapid_child_usage() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let child_path = tmp
            .path()
            .join("sessions/2026/07/01/rollout-2026-07-01T12-01-00-child-session.jsonl");
        fs::create_dir_all(child_path.parent().expect("parent directory"))
            .expect("create sessions directory");
        fs::write(
            &child_path,
            concat!(
                "{\"timestamp\":\"2026-07-01T12:01:00.000Z\",\"type\":\"session_meta\",\"payload\":{\"id\":\"child-session\",\"forked_from_id\":\"missing-parent\",\"cwd\":\"/tmp\",\"model_provider\":\"openai\"}}\n",
                "{\"timestamp\":\"2026-07-01T12:01:00.010Z\",\"type\":\"turn_context\",\"payload\":{\"model\":\"gpt-5.6-sol\"}}\n",
                "{\"timestamp\":\"2026-07-01T12:01:00.020Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"token_count\",\"info\":{\"total_token_usage\":{\"input_tokens\":100,\"cached_input_tokens\":80,\"output_tokens\":10},\"last_token_usage\":{\"input_tokens\":100,\"cached_input_tokens\":80,\"output_tokens\":10}}}}\n",
                "{\"timestamp\":\"2026-07-01T12:01:00.030Z\",\"type\":\"event_msg\",\"payload\":{\"type\":\"token_count\",\"info\":{\"total_token_usage\":{\"input_tokens\":150,\"cached_input_tokens\":120,\"output_tokens\":15},\"last_token_usage\":{\"input_tokens\":50,\"cached_input_tokens\":40,\"output_tokens\":5}}}}\n"
            ),
        )
        .expect("write child rollout");

        let root = tmp.path().to_path_buf();
        let events: Vec<UsageEvent> = run_on_lab(58, move |cx| {
            Box::pin(
                async move { run_readers(&cx, vec![Box::new(CodexReader::with_root(root))]).await },
            )
        });

        assert_eq!(events.len(), 2);
        assert_eq!(
            events.iter().map(|event| event.tokens.output).sum::<u64>(),
            15
        );
    }

    /// Build a `token_count` event payload via `TokenCountInfo` so we exercise
    /// the same path as the rollout parser without going through JSON.
    fn make_info(input_tokens: u64, cached_input_tokens: u64) -> TokenCountInfo {
        TokenCountInfo {
            total_token_usage: Some(TotalTokenUsage {
                input_tokens: Some(input_tokens),
                cached_input_tokens: Some(cached_input_tokens),
                cache_write_input_tokens: Some(0),
                output_tokens: Some(0),
                reasoning_output_tokens: Some(0),
            }),
            last_token_usage: None,
            model: None,
        }
    }

    fn info_from_counts(counts: TokenCounts) -> TokenCountInfo {
        TokenCountInfo {
            total_token_usage: Some(TotalTokenUsage {
                input_tokens: Some(counts.input + counts.cache_read),
                cached_input_tokens: Some(counts.cache_read),
                cache_write_input_tokens: Some(0),
                output_tokens: Some(counts.output),
                reasoning_output_tokens: Some(counts.reasoning),
            }),
            last_token_usage: None,
            model: None,
        }
    }

    fn emit_test_event(
        state: &mut CodexSessionState,
        timestamp_secs: i64,
        info: TokenCountInfo,
    ) -> Option<UsageEvent> {
        let mut replay = ReplayFilter::Done;
        state.on_token_count(
            "2026-05-10T12:00:00.000Z",
            timestamp_secs,
            &info,
            &mut replay,
        )
    }

    #[test]
    fn repeated_session_metadata_keeps_file_wide_event_identity() {
        let mut state = CodexSessionState::default();
        let configure = |state: &mut CodexSessionState| {
            state.on_session_meta(SessionMetaPayload {
                id: Some("repeated-session".into()),
                cwd: Some("/tmp/project".into()),
                model_provider: Some("openai".into()),
            });
            state.on_turn_context(TurnContextPayload {
                model: Some("gpt-5.6-sol".into()),
                cwd: None,
            });
        };

        configure(&mut state);
        let first =
            emit_test_event(&mut state, 1_778_414_400, make_info(100, 80)).expect("first event");
        configure(&mut state);
        let second =
            emit_test_event(&mut state, 1_778_414_400, make_info(100, 80)).expect("second event");

        assert_eq!(first.dedup_key, "repeated-session:0");
        assert_eq!(second.dedup_key, "repeated-session:1");
    }

    #[test]
    fn token_counts_subtracts_cached_from_input() {
        // OpenAI reports input_tokens inclusive of cached. We must subtract.
        let counts =
            RawTokenUsage::from(make_info(1000, 800).total_token_usage.expect("total usage"))
                .reported_counts();
        assert_eq!(counts.input, 200, "input must be non-cached only");
        assert_eq!(
            counts.cache_read, 800,
            "cache_read must equal cached_input_tokens"
        );
    }

    #[test]
    fn token_counts_saturates_when_cached_exceeds_input() {
        // Pathological ordering — shouldn't happen, but we don't underflow.
        let counts =
            RawTokenUsage::from(make_info(50, 100).total_token_usage.expect("total usage"))
                .reported_counts();
        assert_eq!(counts.input, 0);
        assert_eq!(counts.cache_read, 50);
    }

    #[test]
    fn cumulative_readings_emit_non_cached_delta() {
        // Two cumulative token_count payloads:
        //   reading 1: input=1000, cached=800  -> uncached=200, cache=800
        //   reading 2: input=1500, cached=1100 -> uncached=400, cache=1100
        // Expected emitted delta on reading 2:
        //   tokens.input      = 400 - 200 = 200
        //   tokens.cache_read = 1100 - 800 = 300
        let mut state = CodexSessionState::default();
        state.on_session_meta(SessionMetaPayload {
            id: Some("session-cache".into()),
            cwd: Some("/tmp/project".into()),
            model_provider: Some("openai".into()),
        });
        state.on_turn_context(TurnContextPayload {
            model: Some("gpt-5.2".into()),
            cwd: None,
        });

        let event1 =
            emit_test_event(&mut state, 1_778_414_400, make_info(1000, 800)).expect("first event");
        assert_eq!(event1.tokens.input, 200, "first delta is the full reading");
        assert_eq!(event1.tokens.cache_read, 800);

        let event2 = emit_test_event(&mut state, 1_778_414_460, make_info(1500, 1100))
            .expect("second event");
        assert_eq!(
            event2.tokens.input, 200,
            "delta of non-cached input across two readings (400 - 200)"
        );
        assert_eq!(
            event2.tokens.cache_read, 300,
            "delta of cached input across two readings (1100 - 800)"
        );
    }

    proptest! {
        #[test]
        fn cumulative_deltas_sum_to_final_totals(
            increments in prop::collection::vec(
                (0u16..5000, 0u16..5000, 0u16..1000, 0u16..1000),
                1..20,
            ),
            model_switches in prop::collection::vec(any::<bool>(), 1..20),
        ) {
            let mut state = CodexSessionState::default();
            state.on_session_meta(SessionMetaPayload {
                id: Some("session-prop".into()),
                cwd: Some("/tmp/project".into()),
                model_provider: Some("openai".into()),
            });

            let mut sum = TokenCounts::default();
            let mut final_totals = TokenCounts::default();

            for (index, (input, output, cache_read, reasoning)) in increments.iter().copied().enumerate() {
                let model = if model_switches[index % model_switches.len()] {
                    "gpt-5.2-codex"
                } else {
                    "gpt-5.2"
                };
                state.on_turn_context(TurnContextPayload {
                    model: Some(model.into()),
                    cwd: None,
                });

                final_totals.input += u64::from(input);
                final_totals.output += u64::from(output);
                final_totals.cache_read += u64::from(cache_read);
                final_totals.reasoning += u64::from(reasoning);

                let event = emit_test_event(
                    &mut state,
                    1_778_414_400,
                    info_from_counts(final_totals),
                )
                    .expect("strictly increasing totals should emit an event");
                sum += event.tokens;
            }

            prop_assert_eq!(sum, final_totals);
        }

        #[test]
        fn negative_deltas_clamp_to_zero(
            previous in (1u16..5000, 1u16..5000, 1u16..1000, 1u16..1000),
            smaller in (0u16..4999, 0u16..4999, 0u16..999, 0u16..999),
        ) {
            let mut state = CodexSessionState::default();
            state.on_session_meta(SessionMetaPayload {
                id: Some("session-prop".into()),
                cwd: Some("/tmp/project".into()),
                model_provider: Some("openai".into()),
            });
            state.on_turn_context(TurnContextPayload {
                model: Some("gpt-5.2".into()),
                cwd: None,
            });

            let previous_totals = TokenCounts {
                input: u64::from(previous.0),
                output: u64::from(previous.1),
                cache_read: u64::from(previous.2),
                cache_write: 0,
                reasoning: u64::from(previous.3),
            };
            let smaller_totals = TokenCounts {
                input: u64::from(smaller.0.min(previous.0.saturating_sub(1))),
                output: u64::from(smaller.1.min(previous.1.saturating_sub(1))),
                cache_read: u64::from(smaller.2.min(previous.2.saturating_sub(1))),
                cache_write: 0,
                reasoning: u64::from(smaller.3.min(previous.3.saturating_sub(1))),
            };

            let _ = emit_test_event(
                &mut state,
                1_778_414_400,
                info_from_counts(previous_totals),
            )
            .expect("first event");
            let event = emit_test_event(
                &mut state,
                1_778_414_401,
                info_from_counts(smaller_totals),
            );

            prop_assert_eq!(event, None);
        }
    }
}
