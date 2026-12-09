//! Thread + goal + archive state. Backed by an in-memory hash map for hot
//! access and (optionally) by `RolloutStore` for JSONL persistence so the
//! server survives restarts the same way `codex app-server` does.

use crate::rollouts::{RolloutEvent, RolloutStore, TurnUuids};
use chrono::Utc;
use claude_app_server_protocol::{
    InputChunk, Item, Thread, ThreadGoal, ThreadStatus, Turn, TurnStatus,
};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use uuid::Uuid;

/// Per-thread Claude Agent SDK option overrides. Stored as an opaque
/// JSON map so that **any** SDK option works — including options the
/// frontend has never heard of. The processor adds ergonomic defaults
/// (`permissionMode: "bypassPermissions"`, `includePartialMessages:
/// true`) only when the user did not supply them.
pub type ThreadCustomization = serde_json::Map<String, serde_json::Value>;

#[derive(Debug, Clone)]
pub struct StoredThread {
    pub thread: Thread,
    pub turns: Vec<Turn>,
    pub model: String,
    pub system_prompt: Option<String>,
    pub cwd: Option<String>,
    pub name: Option<String>,
    pub goal: Option<ThreadGoal>,
    pub subscribed: bool,
    pub git_info: Option<claude_app_server_protocol::GitInfo>,
    pub memory_mode: Option<String>,
    pub settings: claude_app_server_protocol::ThreadSettings,
    pub customization: ThreadCustomization,
    /// SDK message UUIDs per turn id (rollback points).
    pub turn_uuids: HashMap<String, TurnUuids>,
    /// SDK session UUID override. `None` means the UUID part of the thread
    /// id. Replaced when a rollback leaves nothing to resume.
    pub sdk_session_uuid: Option<String>,
}

impl StoredThread {
    /// The SDK session UUID this thread's conversation lives in.
    pub fn sdk_session_uuid(&self) -> Option<String> {
        self.sdk_session_uuid
            .clone()
            .or_else(|| sdk_uuid_for_thread(&self.thread.id))
    }

    /// Where the SDK transcript is resumed: the last main-thread message
    /// of the newest turn that recorded one. Pinning it every time a
    /// session is opened makes rollback (turns dropped), fork (snapshot at
    /// fork time) and plain resume all follow the same rule.
    pub fn resume_point(&self) -> Option<String> {
        self.turns
            .iter()
            .rev()
            .find_map(|t| self.turn_uuids.get(&t.id).and_then(|u| u.last_message.clone()))
    }

    fn is_persisted(&self) -> bool {
        !self.thread.ephemeral.unwrap_or(false)
    }
}

/// `thr_<uuid>` -> `<uuid>`; `None` for ids that do not embed a UUID.
pub fn sdk_uuid_for_thread(thread_id: &str) -> Option<String> {
    let raw = thread_id.strip_prefix("thr_")?;
    Uuid::parse_str(raw).ok().map(|u| u.to_string())
}

/// Result of `ThreadStore::rollback`.
pub struct RollbackOutcome {
    pub thread: Thread,
    /// User-message UUID of the earliest dropped turn (file rewind target).
    pub first_dropped_user_message: Option<String>,
}

#[derive(Clone, Default)]
pub struct ThreadStore {
    inner: Arc<Mutex<Inner>>,
    rollouts: Option<RolloutStore>,
}

#[derive(Default)]
struct Inner {
    threads: HashMap<String, StoredThread>,
    archived: HashMap<String, StoredThread>,
}

impl ThreadStore {
    pub fn new() -> Self { Self::default() }

    pub fn with_rollouts(rollouts: RolloutStore) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::default())),
            rollouts: Some(rollouts),
        }
    }

    /// Rebuild in-memory state from rollout files. Call once at startup
    /// after constructing the store. Threads come back in `notLoaded`
    /// status; the first `thread/resume` will lift them to `idle`.
    pub async fn replay_rollouts(&self) {
        let Some(rollouts) = &self.rollouts else { return; };
        let rebuilt = match rollouts.replay_all() {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!("rollout replay failed: {e}");
                return;
            }
        };
        let mut guard = self.inner.lock().await;
        for r in rebuilt {
            let stored = StoredThread {
                thread: r.thread.clone(),
                turns: r.turns,
                model: r.model,
                system_prompt: r.system_prompt,
                cwd: r.cwd,
                name: r.name,
                goal: None,
                subscribed: false,
                git_info: None,
                memory_mode: None,
                settings: r.settings,
                customization: r.customization,
                turn_uuids: r.turn_uuids,
                sdk_session_uuid: r.sdk_session_uuid,
            };
            if r.archived {
                guard.archived.insert(r.thread.id.clone(), stored);
            } else {
                guard.threads.insert(r.thread.id.clone(), stored);
            }
        }
    }

    pub async fn create(
        &self,
        model: String,
        cwd: Option<String>,
        system_prompt: Option<String>,
        ephemeral: bool,
    ) -> Thread {
        self.create_with_customization(
            model,
            cwd,
            system_prompt,
            ephemeral,
            ThreadCustomization::default(),
        )
        .await
    }

    pub async fn create_with_customization(
        &self,
        model: String,
        cwd: Option<String>,
        system_prompt: Option<String>,
        ephemeral: bool,
        customization: ThreadCustomization,
    ) -> Thread {
        let id = format!("thr_{}", Uuid::now_v7());
        let thread = Thread {
            id: id.clone(),
            preview: String::new(),
            model_provider: "anthropic".into(),
            created_at: Utc::now().timestamp(),
            updated_at: Some(Utc::now().timestamp()),
            ephemeral: Some(ephemeral),
            path: self
                .rollouts
                .as_ref()
                .filter(|_| !ephemeral)
                .map(|r| r.thread_path(&id).to_string_lossy().into_owned()),
            session_id: Some(id.clone()),
            forked_from_id: None,
            status: ThreadStatus::Idle,
            turns: vec![],
        };
        let mut guard = self.inner.lock().await;
        guard.threads.insert(id.clone(), StoredThread {
            thread: thread.clone(),
            turns: vec![],
            model: model.clone(),
            system_prompt: system_prompt.clone(),
            cwd: cwd.clone(),
            name: None,
            goal: None,
            subscribed: true,
            git_info: None,
            memory_mode: None,
            settings: Default::default(),
            customization: customization.clone(),
            turn_uuids: HashMap::new(),
            sdk_session_uuid: None,
        });
        drop(guard);

        if !ephemeral {
            if let Some(rollouts) = &self.rollouts {
                rollouts
                    .append(&id, RolloutEvent::ThreadCreated {
                        thread: thread.clone(),
                        model,
                        system_prompt,
                        cwd,
                        customization,
                        ts: RolloutStore::now(),
                    })
                    .await;
            }
        }
        thread
    }

    pub async fn get(&self, id: &str) -> Option<StoredThread> {
        let guard = self.inner.lock().await;
        guard.threads.get(id).cloned()
    }

    pub async fn list(&self) -> Vec<Thread> {
        let guard = self.inner.lock().await;
        let mut out: Vec<Thread> = guard.threads.values().map(|s| s.thread.clone()).collect();
        out.sort_by_key(|t| -t.created_at);
        out
    }

    pub async fn list_loaded_ids(&self) -> Vec<String> {
        let guard = self.inner.lock().await;
        guard.threads.keys().cloned().collect()
    }

    pub async fn fork(&self, source_id: &str, ephemeral: bool) -> Option<Thread> {
        let mut guard = self.inner.lock().await;
        let Some(src) = guard.threads.get(source_id).cloned() else { return None; };
        let new_id = format!("thr_{}", Uuid::now_v7());
        let mut forked = src.thread.clone();
        forked.id = new_id.clone();
        forked.created_at = Utc::now().timestamp();
        forked.updated_at = Some(Utc::now().timestamp());
        forked.forked_from_id = Some(source_id.to_string());
        forked.session_id = Some(new_id.clone());
        forked.ephemeral = Some(ephemeral);
        forked.turns = src.turns.clone();
        forked.path = self
            .rollouts
            .as_ref()
            .filter(|_| !ephemeral)
            .map(|r| r.thread_path(&new_id).to_string_lossy().into_owned());
        let stored = StoredThread {
            thread: forked.clone(),
            turns: src.turns.clone(),
            model: src.model.clone(),
            system_prompt: src.system_prompt.clone(),
            cwd: src.cwd.clone(),
            name: None,
            goal: None,
            subscribed: true,
            git_info: None,
            memory_mode: src.memory_mode.clone(),
            // A fork keeps the source's restrictions (permission mode,
            // allowed tools, bridges): dropping them would silently
            // widen what the forked thread may do.
            settings: src.settings.clone(),
            customization: src.customization.clone(),
            turn_uuids: src.turn_uuids.clone(),
            sdk_session_uuid: None,
        };
        guard.threads.insert(new_id.clone(), stored);
        drop(guard);
        if !ephemeral {
            if let Some(rollouts) = &self.rollouts {
                rollouts
                    .append(&new_id, RolloutEvent::ThreadCreated {
                        thread: forked.clone(),
                        model: src.model,
                        system_prompt: src.system_prompt,
                        cwd: src.cwd,
                        customization: src.customization.clone(),
                        ts: RolloutStore::now(),
                    })
                    .await;
                if src.settings.model.is_some()
                    || src.settings.system_prompt.is_some()
                    || src.settings.permission_mode.is_some()
                    || src.settings.cwd.is_some()
                {
                    rollouts
                        .append(&new_id, RolloutEvent::SettingsSet {
                            settings: src.settings.clone(),
                            ts: RolloutStore::now(),
                        })
                        .await;
                }
                // Copy the source's history so resumes look identical.
                for turn in &src.turns {
                    let user_input: Vec<InputChunk> = turn
                        .items
                        .iter()
                        .filter_map(|item| match item {
                            Item::UserMessage { content, .. } => Some(content.clone()),
                            _ => None,
                        })
                        .flatten()
                        .collect();
                    rollouts
                        .append(&new_id, RolloutEvent::TurnStarted {
                            turn_id: turn.id.clone(),
                            input: user_input,
                            ts: RolloutStore::now(),
                        })
                        .await;
                    for item in &turn.items {
                        if matches!(item, Item::UserMessage { .. }) { continue; }
                        rollouts
                            .append(&new_id, RolloutEvent::ItemAppended {
                                turn_id: turn.id.clone(),
                                item: item.clone(),
                                ts: RolloutStore::now(),
                            })
                            .await;
                    }
                    let uuids = src.turn_uuids.get(&turn.id).cloned().unwrap_or_default();
                    rollouts
                        .append(&new_id, RolloutEvent::TurnCompleted {
                            turn_id: turn.id.clone(),
                            status: turn.status,
                            error: turn.error.clone(),
                            user_message_uuid: uuids.user_message,
                            last_message_uuid: uuids.last_message,
                            ts: RolloutStore::now(),
                        })
                        .await;
                }
            }
        }
        Some(forked)
    }

    pub async fn archive(&self, id: &str) -> Option<Thread> {
        let mut guard = self.inner.lock().await;
        let Some(stored) = guard.threads.remove(id) else { return None; };
        let thread = stored.thread.clone();
        guard.archived.insert(id.to_string(), stored);
        drop(guard);
        if let Some(rollouts) = &self.rollouts {
            rollouts
                .append(id, RolloutEvent::Archived { ts: RolloutStore::now() })
                .await;
        }
        Some(thread)
    }

    pub async fn unarchive(&self, id: &str) -> Option<Thread> {
        let mut guard = self.inner.lock().await;
        let Some(stored) = guard.archived.remove(id) else { return None; };
        let thread = stored.thread.clone();
        guard.threads.insert(id.to_string(), stored);
        drop(guard);
        if let Some(rollouts) = &self.rollouts {
            rollouts
                .append(id, RolloutEvent::Unarchived { ts: RolloutStore::now() })
                .await;
        }
        Some(thread)
    }

    pub async fn set_name(&self, id: &str, name: String) -> Option<String> {
        let mut guard = self.inner.lock().await;
        let stored = guard.threads.get_mut(id)?;
        stored.name = Some(name.clone());
        stored.thread.updated_at = Some(Utc::now().timestamp());
        drop(guard);
        if let Some(rollouts) = &self.rollouts {
            rollouts
                .append(id, RolloutEvent::NameSet { name: name.clone(), ts: RolloutStore::now() })
                .await;
        }
        Some(name)
    }

    pub async fn unsubscribe(&self, id: &str) -> UnsubscribeStatus {
        let mut guard = self.inner.lock().await;
        let Some(stored) = guard.threads.get_mut(id) else { return UnsubscribeStatus::NotLoaded; };
        if !stored.subscribed {
            return UnsubscribeStatus::NotSubscribed;
        }
        stored.subscribed = false;
        UnsubscribeStatus::Unsubscribed
    }

    pub async fn set_goal(
        &self,
        thread_id: &str,
        objective: Option<String>,
        status: Option<String>,
        token_budget: Option<u64>,
    ) -> Option<ThreadGoal> {
        let mut guard = self.inner.lock().await;
        let stored = guard.threads.get_mut(thread_id)?;
        let now = Utc::now().timestamp();
        let goal = stored.goal.get_or_insert(ThreadGoal {
            thread_id: thread_id.to_string(),
            objective: String::new(),
            status: "active".into(),
            token_budget: None,
            tokens_used: 0,
            time_used_seconds: 0,
            created_at: now,
            updated_at: now,
        });
        if let Some(o) = objective { goal.objective = o; }
        if let Some(s) = status { goal.status = s; }
        if token_budget.is_some() { goal.token_budget = token_budget; }
        goal.updated_at = now;
        Some(goal.clone())
    }

    pub async fn get_goal(&self, thread_id: &str) -> Option<ThreadGoal> {
        let guard = self.inner.lock().await;
        guard.threads.get(thread_id)?.goal.clone()
    }

    /// Drop the last `n` turns and point the thread's SDK session at the
    /// matching point in its transcript, so the model forgets them too.
    pub async fn rollback(&self, thread_id: &str, n: u32) -> Option<RollbackOutcome> {
        let mut guard = self.inner.lock().await;
        let stored = guard.threads.get_mut(thread_id)?;
        let drop_count = (n as usize).min(stored.turns.len());
        let new_len = stored.turns.len() - drop_count;
        let first_dropped_user_message = stored
            .turns
            .get(new_len)
            .and_then(|t| stored.turn_uuids.get(&t.id))
            .and_then(|u| u.user_message.clone());
        let dropped: Vec<String> = stored.turns[new_len..].iter().map(|t| t.id.clone()).collect();
        stored.turns.truncate(new_len);
        for id in &dropped {
            stored.turn_uuids.remove(id);
        }
        // The resume point now falls on the newest kept turn. If no kept
        // turn recorded one, there is nothing to resume: start a fresh SDK
        // session instead of resuming the full (un-rolled-back) transcript.
        let fresh_session = drop_count > 0 && stored.resume_point().is_none();
        if fresh_session {
            stored.sdk_session_uuid = Some(Uuid::now_v7().to_string());
        }
        stored.thread.turns = stored.turns.clone();
        stored.thread.updated_at = Some(Utc::now().timestamp());
        let outcome = RollbackOutcome {
            thread: stored.thread.clone(),
            first_dropped_user_message,
        };
        let persist = stored.is_persisted() && drop_count > 0;
        let sdk_session_uuid = stored.sdk_session_uuid.clone();
        drop(guard);
        if persist {
            if let Some(rollouts) = &self.rollouts {
                rollouts
                    .append(thread_id, RolloutEvent::RolledBack { turns: drop_count as u32, ts: RolloutStore::now() })
                    .await;
                if fresh_session {
                    rollouts
                        .append(thread_id, RolloutEvent::SdkSessionSet {
                            sdk_session_uuid,
                            ts: RolloutStore::now(),
                        })
                        .await;
                }
            }
        }
        Some(outcome)
    }

    async fn persist_customization(&self, thread_id: &str) {
        let snapshot = {
            let guard = self.inner.lock().await;
            match guard.threads.get(thread_id) {
                Some(s) if s.is_persisted() => s.customization.clone(),
                _ => return,
            }
        };
        if let Some(rollouts) = &self.rollouts {
            rollouts
                .append(thread_id, RolloutEvent::CustomizationSet {
                    customization: snapshot,
                    ts: RolloutStore::now(),
                })
                .await;
        }
    }

    pub async fn update_metadata(
        &self,
        thread_id: &str,
        git_info: Option<claude_app_server_protocol::GitInfo>,
    ) -> Option<Thread> {
        let mut guard = self.inner.lock().await;
        let stored = guard.threads.get_mut(thread_id)?;
        if let Some(gi) = git_info {
            stored.git_info = Some(gi);
        }
        stored.thread.updated_at = Some(Utc::now().timestamp());
        Some(stored.thread.clone())
    }

    pub async fn update_settings(
        &self,
        thread_id: &str,
        patch: claude_app_server_protocol::ThreadSettings,
    ) -> Option<claude_app_server_protocol::ThreadSettings> {
        let mut guard = self.inner.lock().await;
        let stored = guard.threads.get_mut(thread_id)?;
        if let Some(m) = patch.model { stored.settings.model = Some(m); stored.model = stored.settings.model.clone().unwrap(); }
        if let Some(sp) = patch.system_prompt { stored.settings.system_prompt = Some(sp.clone()); stored.system_prompt = Some(sp); }
        if let Some(pm) = patch.permission_mode { stored.settings.permission_mode = Some(pm); }
        if let Some(c) = patch.cwd { stored.settings.cwd = Some(c.clone()); stored.cwd = Some(c); }
        let settings = stored.settings.clone();
        let persist = stored.is_persisted();
        drop(guard);
        if persist {
            if let Some(rollouts) = &self.rollouts {
                rollouts
                    .append(thread_id, RolloutEvent::SettingsSet {
                        settings: settings.clone(),
                        ts: RolloutStore::now(),
                    })
                    .await;
            }
        }
        Some(settings)
    }

    /// Insert / replace a single key in a thread's SDK customization
    /// blob. Used by `agent/define`, `mcpServer/set`, runtime model
    /// changes, etc., so the next session create picks the new value up
    /// without having to round-trip through `thread/start sdk_options`.
    pub async fn upsert_customization_key(
        &self,
        thread_id: &str,
        key: &str,
        value: serde_json::Value,
    ) -> bool {
        let mut guard = self.inner.lock().await;
        let Some(stored) = guard.threads.get_mut(thread_id) else { return false; };
        stored.customization.insert(key.to_string(), value);
        stored.thread.updated_at = Some(Utc::now().timestamp());
        drop(guard);
        self.persist_customization(thread_id).await;
        true
    }

    /// Add or replace one entry in the thread's `agents` customization
    /// map. The SDK reads the whole map at session create time, so any
    /// already-live session must be recreated for the new agent to take
    /// effect. The processor handles the recreate cycle.
    pub async fn upsert_agent(
        &self,
        thread_id: &str,
        name: &str,
        agent_json: serde_json::Value,
    ) -> bool {
        let mut guard = self.inner.lock().await;
        let Some(stored) = guard.threads.get_mut(thread_id) else { return false; };
        let map = stored
            .customization
            .entry("agents".to_string())
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
        match map {
            serde_json::Value::Object(obj) => {
                obj.insert(name.to_string(), agent_json);
            }
            _ => {
                let mut obj = serde_json::Map::new();
                obj.insert(name.to_string(), agent_json);
                *map = serde_json::Value::Object(obj);
            }
        }
        stored.thread.updated_at = Some(Utc::now().timestamp());
        drop(guard);
        self.persist_customization(thread_id).await;
        true
    }

    pub async fn remove_agent(&self, thread_id: &str, name: &str) -> bool {
        let mut guard = self.inner.lock().await;
        let Some(stored) = guard.threads.get_mut(thread_id) else { return false; };
        let Some(serde_json::Value::Object(obj)) = stored.customization.get_mut("agents") else {
            return false;
        };
        let removed = obj.remove(name).is_some();
        stored.thread.updated_at = Some(Utc::now().timestamp());
        drop(guard);
        if removed {
            self.persist_customization(thread_id).await;
        }
        removed
    }

    pub async fn set_memory_mode(&self, thread_id: &str, mode: String) -> bool {
        let mut guard = self.inner.lock().await;
        if let Some(stored) = guard.threads.get_mut(thread_id) {
            stored.memory_mode = Some(mode);
            return true;
        }
        if let Some(stored) = guard.archived.get_mut(thread_id) {
            stored.memory_mode = Some(mode);
            return true;
        }
        false
    }

    pub async fn clear_goal(&self, thread_id: &str) -> bool {
        let mut guard = self.inner.lock().await;
        let Some(stored) = guard.threads.get_mut(thread_id) else { return false; };
        if stored.goal.take().is_some() {
            stored.thread.updated_at = Some(Utc::now().timestamp());
            true
        } else {
            false
        }
    }

    pub async fn start_turn(&self, thread_id: &str, input: Vec<InputChunk>) -> Option<Turn> {
        let mut guard = self.inner.lock().await;
        let stored = guard.threads.get_mut(thread_id)?;
        let turn_id = format!("turn_{}", Uuid::now_v7());
        let user_item = Item::UserMessage {
            id: turn_id.clone(),
            content: input.clone(),
        };
        let turn = Turn {
            id: turn_id.clone(),
            status: TurnStatus::InProgress,
            items: vec![user_item],
            error: None,
        };
        stored.turns.push(turn.clone());
        stored.thread.turns = stored.turns.clone();
        stored.thread.status = ThreadStatus::Active { active_flags: vec![] };
        let ephemeral = stored.thread.ephemeral.unwrap_or(false);
        drop(guard);
        if !ephemeral {
            if let Some(rollouts) = &self.rollouts {
                rollouts
                    .append(thread_id, RolloutEvent::TurnStarted {
                        turn_id: turn.id.clone(),
                        input,
                        ts: RolloutStore::now(),
                    })
                    .await;
            }
        }
        Some(turn)
    }

    pub async fn complete_turn(
        &self,
        thread_id: &str,
        turn_id: &str,
        agent_text: String,
        status: TurnStatus,
    ) -> Option<Turn> {
        self.finish_turn(thread_id, turn_id, TurnOutcome {
            agent_text,
            status,
            ..Default::default()
        })
        .await
    }

    /// Complete a turn: status, optional error, SDK message UUIDs. A turn
    /// that is no longer in progress is left alone (returns it unchanged),
    /// so racing completion paths cannot double-complete it.
    pub async fn finish_turn(
        &self,
        thread_id: &str,
        turn_id: &str,
        outcome: TurnOutcome,
    ) -> Option<Turn> {
        let TurnOutcome { agent_text, status, error, user_message_uuid, last_message_uuid } = outcome;
        let mut guard = self.inner.lock().await;
        let stored = guard.threads.get_mut(thread_id)?;
        let appended_item = if agent_text.is_empty() {
            None
        } else {
            Some(Item::AgentMessage {
                id: format!("msg_{}", Uuid::now_v7()),
                text: agent_text.clone(),
            })
        };
        let updated_turn = {
            let turn = stored.turns.iter_mut().find(|t| t.id == turn_id)?;
            if !matches!(turn.status, TurnStatus::InProgress) {
                return Some(turn.clone());
            }
            turn.status = status;
            turn.error = error.clone();
            if let Some(item) = appended_item.clone() {
                turn.items.push(item);
            }
            turn.clone()
        };
        if user_message_uuid.is_some() || last_message_uuid.is_some() {
            stored.turn_uuids.insert(turn_id.to_string(), TurnUuids {
                user_message: user_message_uuid.clone(),
                last_message: last_message_uuid.clone(),
            });
        }
        let still_active = stored
            .turns
            .iter()
            .any(|t| matches!(t.status, TurnStatus::InProgress));
        if !still_active {
            stored.thread.status = ThreadStatus::Idle;
        }
        if !agent_text.is_empty() {
            stored.thread.preview = agent_text.chars().take(80).collect();
        }
        stored.thread.updated_at = Some(Utc::now().timestamp());
        stored.thread.turns = stored.turns.clone();
        let ephemeral = stored.thread.ephemeral.unwrap_or(false);
        drop(guard);
        if !ephemeral {
            if let Some(rollouts) = &self.rollouts {
                if let Some(item) = appended_item {
                    rollouts
                        .append(thread_id, RolloutEvent::ItemAppended {
                            turn_id: turn_id.to_string(),
                            item,
                            ts: RolloutStore::now(),
                        })
                        .await;
                }
                rollouts
                    .append(thread_id, RolloutEvent::TurnCompleted {
                        turn_id: turn_id.to_string(),
                        status,
                        error,
                        user_message_uuid,
                        last_message_uuid,
                        ts: RolloutStore::now(),
                    })
                    .await;
            }
        }
        Some(updated_turn)
    }

    /// Is the thread's latest turn still running?
    pub async fn active_turn(&self, thread_id: &str) -> Option<String> {
        let guard = self.inner.lock().await;
        guard
            .threads
            .get(thread_id)?
            .turns
            .iter()
            .rev()
            .find(|t| matches!(t.status, TurnStatus::InProgress))
            .map(|t| t.id.clone())
    }
}

/// Everything known about how a turn ended.
#[derive(Debug, Clone)]
pub struct TurnOutcome {
    pub agent_text: String,
    pub status: TurnStatus,
    pub error: Option<String>,
    pub user_message_uuid: Option<String>,
    pub last_message_uuid: Option<String>,
}

impl Default for TurnOutcome {
    fn default() -> Self {
        Self {
            agent_text: String::new(),
            status: TurnStatus::Completed,
            error: None,
            user_message_uuid: None,
            last_message_uuid: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sdk_uuid_is_derived_from_thread_id() {
        let u = Uuid::now_v7();
        assert_eq!(sdk_uuid_for_thread(&format!("thr_{u}")), Some(u.to_string()));
        assert_eq!(sdk_uuid_for_thread("thr_not-a-uuid"), None);
        assert_eq!(sdk_uuid_for_thread(&u.to_string()), None);
    }

    async fn thread_with_turns(store: &ThreadStore, n: usize) -> String {
        let t = store.create("m".into(), None, None, true).await;
        for i in 0..n {
            let turn = store.start_turn(&t.id, vec![]).await.unwrap();
            store
                .finish_turn(&t.id, &turn.id, TurnOutcome {
                    agent_text: format!("a{i}"),
                    user_message_uuid: Some(format!("u{i}")),
                    last_message_uuid: Some(format!("m{i}")),
                    ..Default::default()
                })
                .await;
        }
        t.id
    }

    #[tokio::test]
    async fn rollback_resumes_at_last_kept_message() {
        let store = ThreadStore::new();
        let id = thread_with_turns(&store, 3).await;
        let out = store.rollback(&id, 1).await.unwrap();
        assert_eq!(out.thread.turns.len(), 2);
        assert_eq!(out.first_dropped_user_message.as_deref(), Some("u2"));
        let s = store.get(&id).await.unwrap();
        assert_eq!(s.resume_point().as_deref(), Some("m1"));
        assert_eq!(s.sdk_session_uuid(), sdk_uuid_for_thread(&id));
    }

    #[tokio::test]
    async fn rollback_to_empty_starts_fresh_sdk_session() {
        let store = ThreadStore::new();
        let id = thread_with_turns(&store, 2).await;
        store.rollback(&id, 5).await.unwrap();
        let s = store.get(&id).await.unwrap();
        assert!(s.turns.is_empty());
        assert!(s.resume_point().is_none());
        assert_ne!(s.sdk_session_uuid(), sdk_uuid_for_thread(&id));
    }

    #[tokio::test]
    async fn resume_point_follows_newest_turn_and_skips_turns_without_one() {
        let store = ThreadStore::new();
        let id = thread_with_turns(&store, 2).await;
        store.rollback(&id, 1).await.unwrap();
        let turn = store.start_turn(&id, vec![]).await.unwrap();
        store
            .finish_turn(&id, &turn.id, TurnOutcome {
                last_message_uuid: Some("m-new".into()),
                ..Default::default()
            })
            .await;
        assert_eq!(store.get(&id).await.unwrap().resume_point().as_deref(), Some("m-new"));
        // A failed turn that never got an answer does not move the point.
        let failed = store.start_turn(&id, vec![]).await.unwrap();
        store
            .finish_turn(&id, &failed.id, TurnOutcome { status: TurnStatus::Failed, ..Default::default() })
            .await;
        assert_eq!(store.get(&id).await.unwrap().resume_point().as_deref(), Some("m-new"));
    }

    #[tokio::test]
    async fn fork_snapshots_the_resume_point_at_fork_time() {
        let store = ThreadStore::new();
        let id = thread_with_turns(&store, 1).await;
        let fork = store.fork(&id, true).await.unwrap();
        let turn = store.start_turn(&id, vec![]).await.unwrap();
        store
            .finish_turn(&id, &turn.id, TurnOutcome {
                last_message_uuid: Some("m-later".into()),
                ..Default::default()
            })
            .await;
        assert_eq!(store.get(&fork.id).await.unwrap().resume_point().as_deref(), Some("m0"));
    }

    #[tokio::test]
    async fn finished_turn_is_not_completed_twice() {
        let store = ThreadStore::new();
        let t = store.create("m".into(), None, None, true).await;
        let turn = store.start_turn(&t.id, vec![]).await.unwrap();
        store
            .finish_turn(&t.id, &turn.id, TurnOutcome {
                status: TurnStatus::Failed,
                error: Some("boom".into()),
                ..Default::default()
            })
            .await;
        let again = store
            .finish_turn(&t.id, &turn.id, TurnOutcome::default())
            .await
            .unwrap();
        assert!(matches!(again.status, TurnStatus::Failed));
        assert_eq!(again.error.as_deref(), Some("boom"));
    }

    #[tokio::test]
    async fn fork_keeps_customization_and_settings() {
        let store = ThreadStore::new();
        let mut cz = ThreadCustomization::new();
        cz.insert("permissionMode".into(), serde_json::json!("plan"));
        let t = store.create_with_customization("m".into(), None, None, true, cz).await;
        store
            .update_settings(&t.id, claude_app_server_protocol::ThreadSettings {
                permission_mode: Some("acceptEdits".into()),
                ..Default::default()
            })
            .await;
        let forked = store.fork(&t.id, true).await.unwrap();
        let f = store.get(&forked.id).await.unwrap();
        assert_eq!(f.customization.get("permissionMode"), Some(&serde_json::json!("plan")));
        assert_eq!(f.settings.permission_mode.as_deref(), Some("acceptEdits"));
        assert_eq!(f.thread.forked_from_id.as_deref(), Some(t.id.as_str()));
    }
}

#[derive(Debug, Clone, Copy)]
pub enum UnsubscribeStatus {
    Unsubscribed,
    NotSubscribed,
    NotLoaded,
}

impl UnsubscribeStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Unsubscribed => "unsubscribed",
            Self::NotSubscribed => "notSubscribed",
            Self::NotLoaded => "notLoaded",
        }
    }
}
