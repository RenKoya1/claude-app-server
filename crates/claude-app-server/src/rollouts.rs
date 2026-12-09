//! JSONL rollout persistence. Mirrors codex semantics: every thread has a
//! `$CLAUDE_HOME/sessions/<thread_id>.jsonl` file. Each line is one
//! `RolloutEvent` capturing a meaningful state transition (thread created,
//! turn started/completed, item added, archived, etc.). On restart, threads
//! are reconstructed by replaying the file.
//!
//! Concurrent writers per thread are serialized through a `Mutex` so the
//! file stays line-aligned. Reads scan once on startup; subsequent listing
//! uses the in-memory `ThreadStore`.

use chrono::Utc;
use claude_app_server_protocol::{
    InputChunk, Item, Thread, ThreadSettings, ThreadStatus, Turn, TurnStatus,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::Mutex;
use tracing::warn;

#[derive(Debug, Error)]
pub enum RolloutError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("encode: {0}")]
    Encode(#[from] serde_json::Error),
}

/// Per-event record written to the rollout file.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RolloutEvent {
    ThreadCreated {
        thread: Thread,
        model: String,
        system_prompt: Option<String>,
        cwd: Option<String>,
        /// SDK options the thread was started with (permission mode,
        /// allowed tools, bridges, ...). Absent in files written before
        /// 0.6, which replay with no customization.
        #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
        customization: serde_json::Map<String, serde_json::Value>,
        ts: i64,
    },
    NameSet { name: String, ts: i64 },
    TurnStarted { turn_id: String, input: Vec<InputChunk>, ts: i64 },
    ItemAppended { turn_id: String, item: Item, ts: i64 },
    TurnCompleted {
        turn_id: String,
        status: TurnStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// SDK message UUIDs for this turn, used for rollback.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        user_message_uuid: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_message_uuid: Option<String>,
        ts: i64,
    },
    /// Full snapshot of the thread's SDK customization after a change.
    CustomizationSet {
        customization: serde_json::Map<String, serde_json::Value>,
        ts: i64,
    },
    /// Full snapshot of `thread/settings/update` state after a change.
    SettingsSet { settings: ThreadSettings, ts: i64 },
    /// The last `turns` turns were rolled back.
    RolledBack { turns: u32, ts: i64 },
    /// The thread's SDK session UUID changed (a rollback left nothing to
    /// resume, so the next session starts fresh under a new id).
    SdkSessionSet {
        #[serde(default)]
        sdk_session_uuid: Option<String>,
        ts: i64,
    },
    Archived { ts: i64 },
    Unarchived { ts: i64 },
    Closed { ts: i64 },
}

/// Most rollout files kept open for appending at once. Beyond this the
/// least-recently-written handle is closed; it is reopened (append mode) on
/// its thread's next write. Keeps a long-running server clear of EMFILE.
const MAX_OPEN_ROLLOUT_HANDLES: usize = 64;

/// Bounded, LRU-evicted set of open rollout files. All appends go through
/// one lock, so a line is never interleaved with another writer's and a
/// handle is never evicted mid-write.
struct HandleCache {
    files: HashMap<String, CachedHandle>,
    tick: u64,
    max_open: usize,
}

struct CachedHandle {
    file: File,
    last_used: u64,
}

impl HandleCache {
    fn new(max_open: usize) -> Self {
        Self { files: HashMap::new(), tick: 0, max_open: max_open.max(1) }
    }

    fn get_or_open(&mut self, thread_id: &str, path: &Path) -> std::io::Result<&mut File> {
        self.tick += 1;
        let tick = self.tick;
        if !self.files.contains_key(thread_id) && self.files.len() >= self.max_open {
            let oldest = self
                .files
                .iter()
                .min_by_key(|(_, h)| h.last_used)
                .map(|(k, _)| k.clone());
            if let Some(oldest) = oldest {
                self.files.remove(&oldest);
            }
        }
        let handle = match self.files.entry(thread_id.to_string()) {
            std::collections::hash_map::Entry::Occupied(o) => o.into_mut(),
            std::collections::hash_map::Entry::Vacant(v) => {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let file = OpenOptions::new().create(true).append(true).open(path)?;
                v.insert(CachedHandle { file, last_used: tick })
            }
        };
        handle.last_used = tick;
        Ok(&mut handle.file)
    }
}

#[derive(Clone)]
pub struct RolloutStore {
    dir: PathBuf,
    handles: Arc<Mutex<HandleCache>>,
}

impl RolloutStore {
    pub fn open(dir: PathBuf) -> Result<Self, RolloutError> {
        if let Err(e) = std::fs::create_dir_all(&dir) {
            warn!("rollout dir {} could not be created: {e}", dir.display());
        }
        Ok(Self {
            dir,
            handles: Arc::new(Mutex::new(HandleCache::new(MAX_OPEN_ROLLOUT_HANDLES))),
        })
    }

    pub fn dir(&self) -> &Path { &self.dir }

    pub fn thread_path(&self, thread_id: &str) -> PathBuf {
        self.dir.join(format!("{thread_id}.jsonl"))
    }

    /// Append one event to the thread's rollout. Errors are logged but not
    /// propagated upward — persistence failures must not break live RPC.
    pub async fn append(&self, thread_id: &str, event: RolloutEvent) {
        if let Err(e) = self.append_inner(thread_id, event).await {
            warn!("rollout append for {thread_id} failed: {e}");
        }
    }

    async fn append_inner(
        &self,
        thread_id: &str,
        event: RolloutEvent,
    ) -> Result<(), RolloutError> {
        let mut line = serde_json::to_string(&event)?;
        line.push('\n');
        let path = self.thread_path(thread_id);
        let mut cache = self.handles.lock().await;
        let file = cache.get_or_open(thread_id, &path)?;
        let written = file.write_all(line.as_bytes()).and_then(|()| file.flush());
        if written.is_err() {
            // Don't keep a broken handle around; the next append reopens.
            cache.files.remove(thread_id);
        }
        written?;
        Ok(())
    }

    /// Drop the cached file handle so the next append reopens. Used after
    /// archive/unarchive so the file path stays correct.
    pub async fn forget(&self, thread_id: &str) {
        self.handles.lock().await.files.remove(thread_id);
    }

    /// Replay every rollout file under the dir and reconstruct stored
    /// threads. Returns the rebuilt `StoredThread` records.
    pub fn replay_all(&self) -> Result<Vec<RebuiltThread>, RolloutError> {
        let mut out = Vec::new();
        if !self.dir.exists() {
            return Ok(out);
        }
        for entry in std::fs::read_dir(&self.dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
                continue;
            }
            match Self::replay_one(&path) {
                Ok(Some(thread)) => out.push(thread),
                Ok(None) => {}
                Err(e) => warn!("could not replay rollout {}: {e}", path.display()),
            }
        }
        Ok(out)
    }

    fn replay_one(path: &Path) -> Result<Option<RebuiltThread>, RolloutError> {
        let file = File::open(path)?;
        let reader = BufReader::new(file);
        let mut thread: Option<Thread> = None;
        let mut model = String::new();
        let mut system_prompt: Option<String> = None;
        let mut cwd: Option<String> = None;
        let mut name: Option<String> = None;
        let mut turns: Vec<Turn> = Vec::new();
        let mut archived = false;
        let mut customization = serde_json::Map::new();
        let mut settings = ThreadSettings::default();
        let mut turn_uuids: HashMap<String, TurnUuids> = HashMap::new();
        let mut sdk_session_uuid: Option<String> = None;

        for line in reader.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let event: RolloutEvent = match serde_json::from_str(&line) {
                Ok(e) => e,
                Err(e) => {
                    warn!("skipping invalid rollout line in {}: {e}", path.display());
                    continue;
                }
            };
            match event {
                RolloutEvent::ThreadCreated {
                    thread: t,
                    model: m,
                    system_prompt: sp,
                    cwd: c,
                    customization: cz,
                    ..
                } => {
                    thread = Some(t);
                    model = m;
                    system_prompt = sp;
                    cwd = c;
                    customization = cz;
                }
                RolloutEvent::NameSet { name: n, .. } => name = Some(n),
                RolloutEvent::TurnStarted { turn_id, input, .. } => {
                    turns.push(Turn {
                        id: turn_id.clone(),
                        status: TurnStatus::InProgress,
                        items: vec![Item::UserMessage { id: turn_id, content: input }],
                        error: None,
                    });
                }
                RolloutEvent::ItemAppended { turn_id, item, .. } => {
                    if let Some(t) = turns.iter_mut().find(|t| t.id == turn_id) {
                        t.items.push(item);
                    }
                }
                RolloutEvent::TurnCompleted {
                    turn_id, status, error, user_message_uuid, last_message_uuid, ..
                } => {
                    if let Some(t) = turns.iter_mut().find(|t| t.id == turn_id) {
                        t.status = status;
                        t.error = error;
                    }
                    if user_message_uuid.is_some() || last_message_uuid.is_some() {
                        turn_uuids.insert(turn_id, TurnUuids {
                            user_message: user_message_uuid,
                            last_message: last_message_uuid,
                        });
                    }
                }
                RolloutEvent::CustomizationSet { customization: cz, .. } => customization = cz,
                RolloutEvent::SettingsSet { settings: st, .. } => {
                    if let Some(m) = &st.model { model = m.clone(); }
                    if st.system_prompt.is_some() { system_prompt = st.system_prompt.clone(); }
                    if st.cwd.is_some() { cwd = st.cwd.clone(); }
                    settings = st;
                }
                RolloutEvent::RolledBack { turns: n, .. } => {
                    let keep = turns.len().saturating_sub(n as usize);
                    turns.truncate(keep);
                }
                RolloutEvent::SdkSessionSet { sdk_session_uuid: u, .. } => {
                    sdk_session_uuid = u;
                }
                RolloutEvent::Archived { .. } => archived = true,
                RolloutEvent::Unarchived { .. } => archived = false,
                RolloutEvent::Closed { .. } => {}
            }
        }

        let Some(mut thread) = thread else { return Ok(None); };
        // A turn still in progress when the server stopped can never finish.
        for t in turns.iter_mut() {
            if matches!(t.status, TurnStatus::InProgress) {
                t.status = TurnStatus::Interrupted;
                t.error.get_or_insert_with(|| "server stopped before the turn finished".into());
            }
        }
        turn_uuids.retain(|id, _| turns.iter().any(|t| &t.id == id));
        thread.turns = turns.clone();
        thread.status = ThreadStatus::NotLoaded;
        thread.updated_at = Some(Utc::now().timestamp());
        Ok(Some(RebuiltThread {
            thread,
            turns,
            model,
            system_prompt,
            cwd,
            name,
            archived,
            customization,
            settings,
            turn_uuids,
            sdk_session_uuid,
        }))
    }

    pub fn now() -> i64 { Utc::now().timestamp() }
}

#[derive(Debug, Clone)]
pub struct RebuiltThread {
    pub thread: Thread,
    pub turns: Vec<Turn>,
    pub model: String,
    pub system_prompt: Option<String>,
    pub cwd: Option<String>,
    pub name: Option<String>,
    pub archived: bool,
    pub customization: serde_json::Map<String, serde_json::Value>,
    pub settings: ThreadSettings,
    pub turn_uuids: HashMap<String, TurnUuids>,
    pub sdk_session_uuid: Option<String>,
}

/// Resolve the rollout directory: `$CLAUDE_APP_SERVER_SESSIONS_DIR` if set,
/// else `$CLAUDE_HOME/sessions`, else `~/.claude/sessions`, else `./sessions`.
pub fn default_dir() -> PathBuf {
    if let Ok(p) = std::env::var("CLAUDE_APP_SERVER_SESSIONS_DIR") {
        return PathBuf::from(p);
    }
    let home = std::env::var("CLAUDE_HOME")
        .or_else(|_| std::env::var("HOME").map(|h| format!("{h}/.claude")))
        .unwrap_or_else(|_| ".claude".into());
    PathBuf::from(home).join("sessions")
}

/// SDK message UUIDs recorded for one turn.
#[derive(Debug, Clone, Default)]
pub struct TurnUuids {
    pub user_message: Option<String>,
    pub last_message: Option<String>,
}

#[cfg(test)]
mod handle_cache_tests {
    use super::*;

    fn scratch_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("cas-rollout-test-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn store_with_cap(dir: &Path, max_open: usize) -> RolloutStore {
        RolloutStore {
            dir: dir.to_path_buf(),
            handles: Arc::new(Mutex::new(HandleCache::new(max_open))),
        }
    }

    fn lines(store: &RolloutStore, thread_id: &str) -> Vec<RolloutEvent> {
        std::fs::read_to_string(store.thread_path(thread_id))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).expect("valid JSONL line"))
            .collect()
    }

    #[tokio::test]
    async fn open_handles_are_bounded_and_reopen_appends() {
        let dir = scratch_dir();
        let store = store_with_cap(&dir, 2);
        for i in 0..5 {
            store.append(&format!("t{i}"), RolloutEvent::Archived { ts: i }).await;
            assert!(store.handles.lock().await.files.len() <= 2);
        }
        // t0 was evicted long ago; writing again must reopen in append mode.
        store.append("t0", RolloutEvent::Closed { ts: 99 }).await;
        assert_eq!(store.handles.lock().await.files.len(), 2);

        let t0 = lines(&store, "t0");
        assert_eq!(t0.len(), 2);
        assert!(matches!(t0[0], RolloutEvent::Archived { ts: 0 }));
        assert!(matches!(t0[1], RolloutEvent::Closed { ts: 99 }));
        for i in 1..5 {
            assert_eq!(lines(&store, &format!("t{i}")).len(), 1);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn least_recently_written_handle_is_evicted() {
        let dir = scratch_dir();
        let store = store_with_cap(&dir, 2);
        store.append("a", RolloutEvent::Archived { ts: 1 }).await;
        store.append("b", RolloutEvent::Archived { ts: 2 }).await;
        store.append("a", RolloutEvent::Unarchived { ts: 3 }).await; // a is now fresher
        store.append("c", RolloutEvent::Archived { ts: 4 }).await; // evicts b
        {
            let cache = store.handles.lock().await;
            assert!(cache.files.contains_key("a"));
            assert!(cache.files.contains_key("c"));
            assert!(!cache.files.contains_key("b"));
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn default_store_caps_open_handles() {
        let dir = scratch_dir();
        let store = RolloutStore::open(dir.clone()).unwrap();
        for i in 0..(MAX_OPEN_ROLLOUT_HANDLES + 20) {
            store.append(&format!("t{i}"), RolloutEvent::Closed { ts: i as i64 }).await;
        }
        assert_eq!(store.handles.lock().await.files.len(), MAX_OPEN_ROLLOUT_HANDLES);
        store.forget("t0").await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
