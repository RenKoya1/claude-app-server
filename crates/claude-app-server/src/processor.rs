//! JSON-RPC dispatcher. Mirrors codex `MessageProcessor`. All model-loop work
//! is delegated to the TypeScript sidecar via `SidecarClient`.

use crate::exec::ExecRegistry;
use crate::fs::{self as fs_ops, FsWatchRegistry};
use crate::outgoing::OutgoingSender;
use crate::sidecar::{
    build_session_options, SidecarClient, SidecarEvent, SidecarSessionOptions, TurnInput,
};
use crate::sessions::SessionRegistry;
use crate::thread_store::{StoredThread, ThreadStore, TurnOutcome, UnsubscribeStatus};
use futures_util::FutureExt;
use claude_app_server_protocol as proto;
use proto::{
    ItemAgentMessageDeltaEvent, ItemCompletedEvent, ItemStartedEvent, JsonRpcMessage,
    JsonRpcRequest, ModelDescriptor, ModelListResult, ThreadListResult, ThreadReadResult,
    ThreadStartResult, ThreadStartedEvent, ThreadStatus, ThreadStatusChangedEvent,
    TurnCompletedEvent, TurnStartResult, TurnStartedEvent, TurnStatus,
};
use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tracing::{error, warn};
use uuid::Uuid;

pub struct MessageProcessor {
    out: OutgoingSender,
    store: ThreadStore,
    sidecar: SidecarClient,
    initialized: Arc<Mutex<bool>>,
    /// Model for threads that do not name one. `None` lets the SDK pick
    /// (the user's Claude Code settings / `ANTHROPIC_MODEL`).
    default_model: Option<String>,
    /// Live sidecar sessions, shared by every connection. Sessions are
    /// created lazily on a thread's first turn and recreated (resuming the
    /// SDK transcript) if they end.
    sessions: Arc<SessionRegistry>,
    /// Threads this connection started, resumed, forked or ran a turn on.
    /// With several WebSocket clients, ambient events (approval requests,
    /// hooks, reasoning deltas) go only to connections attached to the
    /// thread.
    attached: Mutex<HashSet<String>>,
    /// stdio has one client: it sees everything.
    filter_ambient: bool,
    fs_watches: FsWatchRegistry,
    exec_registry: ExecRegistry,
}

impl MessageProcessor {
    pub fn new(
        out: OutgoingSender,
        sidecar: SidecarClient,
        default_model: Option<String>,
        store: ThreadStore,
        sessions: Arc<SessionRegistry>,
        filter_ambient: bool,
    ) -> Self {
        Self {
            out,
            store,
            sidecar,
            initialized: Arc::new(Mutex::new(false)),
            default_model,
            sessions,
            attached: Mutex::new(HashSet::new()),
            filter_ambient,
            fs_watches: FsWatchRegistry::new(),
            exec_registry: ExecRegistry::new(),
        }
    }

    async fn attach(&self, thread_id: &str) {
        if self.filter_ambient {
            self.attached.lock().await.insert(thread_id.to_string());
        }
    }

    /// Handle one inbound message. Requests run on their own task so a
    /// slow one (`command/exec`, a sidecar round trip) never blocks the
    /// connection, and a panic in a handler becomes an error response
    /// instead of killing the server.
    pub async fn handle(self: Arc<Self>, msg: JsonRpcMessage) {
        match msg {
            JsonRpcMessage::Request(req) => {
                // Requests are handled in arrival order, as in codex, so a
                // client may pipeline dependent requests (create a directory,
                // then write into it). Handlers return once the work is
                // started: turns stream from background listeners and
                // `command/exec` waits for its process in a background task,
                // so a long request never blocks the ones behind it.
                let id = req.id.clone();
                let method = req.method.clone();
                let out = self.out.clone();
                let run = AssertUnwindSafe(self.dispatch_request(req)).catch_unwind();
                if run.await.is_err() {
                    error!("handler for {method} panicked");
                    out.error(id, proto::INTERNAL_ERROR, format!("internal error handling {method}")).await;
                }
            }
            JsonRpcMessage::Notification(n) => {
                if n.method == proto::notification::INITIALIZED {
                    *self.initialized.lock().await = true;
                }
            }
            JsonRpcMessage::Response(_) | JsonRpcMessage::Error(_) => {
                warn!("server received response message; ignoring");
            }
        }
    }

    async fn dispatch_request(self: Arc<Self>, req: JsonRpcRequest) {
        let id = req.id.clone();
        let method = req.method.as_str();

        if method != proto::request::INITIALIZE {
            if !*self.initialized.lock().await {
                // Same code as codex app-server (invalid request).
                self.out.error(id, proto::INVALID_REQUEST, "Not initialized").await;
                return;
            }
        }

        let params = req.params.clone().unwrap_or(serde_json::Value::Null);

        match method {
            // Lifecycle
            proto::request::INITIALIZE => self.handle_initialize(id, params).await,

            // Threads
            proto::request::THREAD_START => self.handle_thread_start(id, params).await,
            proto::request::THREAD_RESUME => self.handle_thread_resume(id, params).await,
            proto::request::THREAD_FORK => self.handle_thread_fork(id, params).await,
            proto::request::THREAD_LIST => self.handle_thread_list(id, params).await,
            proto::request::THREAD_LOADED_LIST => self.handle_thread_loaded_list(id).await,
            proto::request::THREAD_READ => self.handle_thread_read(id, params).await,
            proto::request::THREAD_ARCHIVE => self.handle_thread_archive(id, params).await,
            proto::request::THREAD_UNARCHIVE => self.handle_thread_unarchive(id, params).await,
            proto::request::THREAD_UNSUBSCRIBE => self.handle_thread_unsubscribe(id, params).await,
            proto::request::THREAD_NAME_SET => self.handle_thread_name_set(id, params).await,
            proto::request::THREAD_INJECT_ITEMS => self.handle_thread_inject_items(id, params).await,
            proto::request::THREAD_COMPACT_START => self.handle_thread_compact(id, params).await,
            proto::request::THREAD_GOAL_SET => self.handle_goal_set(id, params).await,
            proto::request::THREAD_GOAL_GET => self.handle_goal_get(id, params).await,
            proto::request::THREAD_GOAL_CLEAR => self.handle_goal_clear(id, params).await,

            // Turns
            proto::request::TURN_START => self.handle_turn_start(id, params).await,
            proto::request::TURN_INTERRUPT => self.handle_turn_interrupt(id, params).await,
            proto::request::TURN_STEER => self.handle_turn_steer(id, params).await,

            // Models / config
            proto::request::MODEL_LIST => self.handle_model_list(id).await,
            proto::request::CONFIG_READ => self.handle_config_read(id).await,

            // Skills / hooks
            proto::request::SKILLS_LIST => self.handle_skills_list(id, params).await,
            proto::request::HOOKS_LIST => self.handle_hooks_list(id, params).await,

            // MCP
            proto::request::MCP_SERVER_STATUS_LIST => self.handle_mcp_status_list(id).await,
            proto::request::MCP_SERVER_TOOL_CALL => self.handle_mcp_tool_call(id, params).await,

            // Filesystem
            proto::request::FS_READ_FILE => self.handle_fs_read_file(id, params).await,
            proto::request::FS_WRITE_FILE => self.handle_fs_write_file(id, params).await,
            proto::request::FS_CREATE_DIRECTORY => self.handle_fs_create_dir(id, params).await,
            proto::request::FS_GET_METADATA => self.handle_fs_metadata(id, params).await,
            proto::request::FS_READ_DIRECTORY => self.handle_fs_read_dir(id, params).await,
            proto::request::FS_REMOVE => self.handle_fs_remove(id, params).await,
            proto::request::FS_COPY => self.handle_fs_copy(id, params).await,
            proto::request::FS_WATCH => self.handle_fs_watch(id, params).await,
            proto::request::FS_UNWATCH => self.handle_fs_unwatch(id, params).await,

            // Command exec
            proto::request::COMMAND_EXEC => self.handle_command_exec(id, params).await,
            proto::request::COMMAND_EXEC_WRITE => self.handle_command_exec_write(id, params).await,
            proto::request::COMMAND_EXEC_TERMINATE => {
                self.handle_command_exec_terminate(id, params).await
            }

            // v0.4.0 additions
            proto::request::THREAD_TURNS_LIST => self.handle_thread_turns_list(id, params).await,
            proto::request::THREAD_TURNS_ITEMS_LIST => {
                self.handle_thread_turns_items_list(id, params).await
            }
            proto::request::THREAD_METADATA_UPDATE => self.handle_thread_metadata_update(id, params).await,
            proto::request::THREAD_SETTINGS_UPDATE => self.handle_thread_settings_update(id, params).await,
            proto::request::THREAD_ROLLBACK => self.handle_thread_rollback(id, params).await,
            proto::request::THREAD_SHELL_COMMAND => self.handle_thread_shell_command(id, params).await,
            proto::request::THREAD_BACKGROUND_TERMINALS_CLEAN => {
                self.handle_thread_bg_terminals_clean(id, params).await
            }
            proto::request::THREAD_MEMORY_MODE_SET => self.handle_thread_memory_mode_set(id, params).await,
            proto::request::MEMORY_RESET => self.handle_memory_reset(id).await,
            proto::request::PERMISSION_PROFILE_LIST => self.handle_permission_profile_list(id).await,
            proto::request::EXPERIMENTAL_FEATURE_LIST => self.handle_experimental_feature_list(id).await,
            proto::request::COLLABORATION_MODE_LIST => self.handle_collaboration_mode_list(id).await,
            proto::request::MODEL_PROVIDER_CAPABILITIES_READ => {
                self.handle_model_provider_capabilities(id).await
            }
            proto::request::REVIEW_START => self.handle_review_start(id, params).await,

            // --- Account -------------------------------------------------
            proto::request::ACCOUNT_READ => self.handle_account_read(id, params).await,

            // --- canUseTool / hook bridge responses ---------------------
            proto::request::PERMISSION_RESPOND => self.handle_permission_respond(id, params).await,
            proto::request::HOOK_RESPOND => self.handle_hook_respond(id, params).await,

            // --- Agent registry -----------------------------------------
            proto::request::AGENT_DEFINE => self.handle_agent_define(id, params).await,
            proto::request::AGENT_LIST => self.handle_agent_list(id, params).await,
            proto::request::AGENT_REMOVE => self.handle_agent_remove(id, params).await,

            // --- MCP runtime steering -----------------------------------
            proto::request::MCP_SERVERS_SET => self.handle_mcp_servers_set(id, params).await,

            // --- Per-thread runtime model + thinking-token steering -----
            proto::request::THREAD_MODEL_SET => self.handle_thread_model_set(id, params).await,
            proto::request::THREAD_MAX_THINKING_TOKENS_SET => {
                self.handle_thread_max_thinking_tokens_set(id, params).await
            }

            other => {
                self.out
                    .error(
                        id,
                        proto::METHOD_NOT_FOUND,
                        format!("Method not supported: {other}"),
                    )
                    .await;
            }
        }
    }

    async fn handle_initialize(&self, id: proto::RequestId, params: serde_json::Value) {
        let mut init = self.initialized.lock().await;
        if *init {
            self.out.error(id, proto::ALREADY_INITIALIZED, "Already initialized").await;
            return;
        }
        let _parsed: proto::InitializeParams = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(e) => {
                self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await;
                return;
            }
        };
        let claude_home = std::env::var("CLAUDE_HOME")
            .or_else(|_| std::env::var("HOME").map(|h| format!("{h}/.claude")))
            .unwrap_or_else(|_| ".claude".into());
        let result = proto::InitializeResult {
            // The npm package version (set by the launcher); the crate
            // version when the binary is run directly.
            user_agent: format!(
                "claude-app-server/{}",
                std::env::var("CLAUDE_APP_SERVER_VERSION")
                    .ok()
                    .filter(|v| !v.is_empty())
                    .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string())
            ),
            codex_home: claude_home,
            platform_family: std::env::consts::FAMILY.into(),
            platform_os: std::env::consts::OS.into(),
        };
        *init = true;
        drop(init);
        self.out.respond(id, &result).await;
    }

    async fn handle_thread_start(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadStartParams = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(e) => {
                self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await;
                return;
            }
        };
        // Empty = unset: the SDK uses the user's configured default model.
        let model = p.model.or_else(|| self.default_model.clone()).unwrap_or_default();
        let customization: crate::thread_store::ThreadCustomization = p.sdk_options.into_iter().collect();
        let thread = self.store
            .create_with_customization(
                model,
                p.cwd,
                p.system_prompt,
                p.ephemeral.unwrap_or(false),
                customization,
            )
            .await;
        self.attach(&thread.id).await;
        let result = ThreadStartResult { thread: thread.clone() };
        self.out.respond(id, &result).await;
        self.out
            .thread_started(&ThreadStartedEvent { thread })
            .await;
    }

    async fn handle_thread_resume(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadResumeParams = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(e) => {
                self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await;
                return;
            }
        };
        let Some(mut stored) = self.store.get(&p.thread_id).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        };
        self.attach(&p.thread_id).await;
        if p.exclude_turns.unwrap_or(false) {
            stored.thread.turns = vec![];
        } else {
            stored.thread.turns = stored.turns.clone();
        }
        let result = ThreadStartResult { thread: stored.thread.clone() };
        self.out.respond(id, &result).await;
        self.out
            .thread_started(&ThreadStartedEvent { thread: stored.thread })
            .await;
    }

    async fn handle_thread_fork(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadForkParams = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(e) => {
                self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await;
                return;
            }
        };
        let Some(thread) = self.store.fork(&p.thread_id, p.ephemeral.unwrap_or(false)).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Source thread not found").await;
            return;
        };
        self.attach(&thread.id).await;
        let result = ThreadStartResult { thread: thread.clone() };
        self.out.respond(id, &result).await;
        self.out.thread_started(&ThreadStartedEvent { thread }).await;
    }

    async fn handle_thread_list(&self, id: proto::RequestId, _params: serde_json::Value) {
        let data = self.store.list().await;
        let result = ThreadListResult { data, next_cursor: None, backwards_cursor: None };
        self.out.respond(id, &result).await;
    }

    async fn handle_thread_read(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadReadParams = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(e) => {
                self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await;
                return;
            }
        };
        let Some(stored) = self.store.get(&p.thread_id).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        };
        let mut thread = stored.thread.clone();
        if !p.include_turns {
            thread.turns = vec![];
        }
        let result = ThreadReadResult { thread };
        self.out.respond(id, &result).await;
    }

    async fn handle_thread_archive(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadArchiveParams = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(e) => {
                self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await;
                return;
            }
        };
        // Best-effort: ask the sidecar to drop its session too.
        self.sessions.close(&self.sidecar, &p.thread_id).await;
        let archived = self.store.archive(&p.thread_id).await;
        self.out.respond_empty(id).await;
        if archived.is_some() {
            self.handle_thread_archive_emit(&p.thread_id).await;
        }
    }

    async fn handle_model_list(&self, id: proto::RequestId) {
        // Prefer the live SDK list (Query.supportedModels()). Pick any live
        // session — model list is global. Fall back to a hardcoded list if
        // no session is open yet.
        let live_session_id = self.sessions.any_live().await;
        if let Some(sid) = live_session_id {
            if let Ok(value) = self.sidecar.supported_models(&sid).await {
                if let Some(arr) = value.get("data").and_then(|v| v.as_array()) {
                    let data: Vec<ModelDescriptor> = arr
                        .iter()
                        .filter_map(|m| {
                            let value = m.get("value").and_then(|v| v.as_str())?;
                            let display = m
                                .get("displayName")
                                .and_then(|v| v.as_str())
                                .unwrap_or(value);
                            Some(ModelDescriptor {
                                id: value.to_string(),
                                display_name: display.to_string(),
                                hidden: false,
                            })
                        })
                        .collect();
                    if !data.is_empty() {
                        self.out.respond(id, &ModelListResult { data }).await;
                        return;
                    }
                }
            }
        }
        // No live session to ask: the current Claude model family.
        let data = [
            ("claude-opus-5-5", "Claude Opus 5.5"),
            ("claude-sonnet-5-5", "Claude Sonnet 5.5"),
            ("claude-haiku-5-5", "Claude Haiku 5.5"),
            ("claude-fable-5-2", "Claude Fable 5.2"),
        ]
        .into_iter()
        .map(|(id, name)| ModelDescriptor {
            id: id.into(),
            display_name: name.into(),
            hidden: false,
        })
        .collect();
        self.out.respond(id, &ModelListResult { data }).await;
    }

    async fn handle_turn_interrupt(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::TurnInterruptParams = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(e) => {
                self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await;
                return;
            }
        };
        match self.sidecar.interrupt(&p.thread_id, &p.turn_id).await {
            Ok(()) => self.out.respond_empty(id).await,
            Err(e) => self.out.error(id, proto::INTERNAL_ERROR, format!("interrupt failed: {e}")).await,
        }
    }

    /// Make sure the thread has a live sidecar session, creating it (and
    /// resuming its SDK transcript) if needed.
    async fn ensure_session(
        &self,
        thread_id: &str,
        stored: &StoredThread,
        overrides: &SessionOverrides<'_>,
    ) -> anyhow::Result<()> {
        let opts = session_options_for(stored, overrides);
        let sidecar = self.sidecar.clone();
        self.sessions
            .ensure(thread_id, || async move { sidecar.create_session(thread_id, Some(opts)).await })
            .await
            .map(|_| ())
    }

    /// Start a turn in the sidecar. If the session died between our last
    /// look and now ("no such session"), recreate it once and retry.
    async fn send_turn(
        &self,
        thread_id: &str,
        stored: &StoredThread,
        overrides: &SessionOverrides<'_>,
        turn_id: &str,
        inputs: Vec<TurnInput>,
    ) -> anyhow::Result<()> {
        self.ensure_session(thread_id, stored, overrides).await?;
        match self.sidecar.turn(thread_id, turn_id, inputs.clone()).await {
            Err(e) if e.to_string().contains("no such session") => {
                self.sessions.remove(thread_id).await;
                self.ensure_session(thread_id, stored, overrides).await?;
                self.sidecar.turn(thread_id, turn_id, inputs).await
            }
            other => other,
        }
    }

    async fn handle_turn_start(self: Arc<Self>, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::TurnStartParams = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(e) => {
                self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await;
                return;
            }
        };
        let Some(stored) = self.store.get(&p.thread_id).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        };
        if let Some(active) = self.store.active_turn(&p.thread_id).await {
            self.out
                .error(
                    id,
                    proto::INVALID_REQUEST,
                    format!("thread {} already has an active turn {active}; use turn/steer or turn/interrupt", p.thread_id),
                )
                .await;
            return;
        }
        self.attach(&p.thread_id).await;

        let Some(turn) = self.store.start_turn(&p.thread_id, p.input.clone()).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Could not start turn").await;
            return;
        };

        // Subscribe BEFORE issuing the turn so we don't miss the first
        // delta. The receiver buffers until the listener task drains it.
        let events = self.sidecar.subscribe();
        let inputs: Vec<TurnInput> = p.input.clone().into_iter().map(Into::into).collect();
        let overrides = SessionOverrides {
            model: p.model.as_deref(),
            cwd: p.cwd.as_deref(),
            system_prompt: p.system_prompt.as_deref(),
            per_turn: &p.sdk_options,
        };
        if let Err(e) = self.send_turn(&p.thread_id, &stored, &overrides, &turn.id, inputs).await {
            let message = format!("could not start turn: {e}");
            self.store
                .finish_turn(&p.thread_id, &turn.id, TurnOutcome {
                    status: TurnStatus::Failed,
                    error: Some(message.clone()),
                    ..Default::default()
                })
                .await;
            self.out.error(id, proto::INTERNAL_ERROR, message).await;
            return;
        }

        let result = TurnStartResult { turn: turn.clone() };
        self.out.respond(id, &result).await;
        self.out
            .turn_started(&TurnStartedEvent {
                thread_id: p.thread_id.clone(),
                turn: turn.clone(),
            })
            .await;
        self.out
            .thread_status_changed(&ThreadStatusChangedEvent {
                thread_id: p.thread_id.clone(),
                status: ThreadStatus::Active { active_flags: vec![] },
            })
            .await;
        spawn_turn_listener(events, self.store.clone(), self.out.clone(), p.thread_id.clone(), turn.id.clone());
    }

    // --- New endpoints (v0.2.0) ----------------------------------------

    async fn handle_thread_loaded_list(&self, id: proto::RequestId) {
        let data = self.store.list_loaded_ids().await;
        self.out
            .respond(id, &proto::ThreadLoadedListResult { data })
            .await;
    }

    async fn handle_thread_unsubscribe(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadUnsubscribeParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let status = self.store.unsubscribe(&p.thread_id).await;
        self.out
            .respond(
                id,
                &proto::ThreadUnsubscribeResult {
                    status: status.as_str().to_string(),
                },
            )
            .await;
        if matches!(status, UnsubscribeStatus::Unsubscribed) {
            // Best-effort: tell the sidecar to drop the session.
            self.sessions.close(&self.sidecar, &p.thread_id).await;
            self.out
                .notify(
                    proto::notification::THREAD_CLOSED,
                    &serde_json::json!({ "threadId": p.thread_id }),
                )
                .await;
        }
    }

    async fn handle_thread_unarchive(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadArchiveParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let Some(thread) = self.store.unarchive(&p.thread_id).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Archived thread not found").await;
            return;
        };
        self.out
            .respond(id, &serde_json::json!({ "thread": thread }))
            .await;
        self.out
            .notify(
                proto::notification::THREAD_UNARCHIVED,
                &serde_json::json!({ "threadId": p.thread_id }),
            )
            .await;
    }

    async fn handle_thread_name_set(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadNameSetParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        if self.store.set_name(&p.thread_id, p.name.clone()).await.is_none() {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        }
        self.out.respond_empty(id).await;
        self.out
            .notify(
                proto::notification::THREAD_NAME_UPDATED,
                &serde_json::json!({ "threadId": p.thread_id, "name": p.name }),
            )
            .await;
    }

    async fn handle_thread_inject_items(
        self: Arc<Self>,
        id: proto::RequestId,
        params: serde_json::Value,
    ) {
        let p: proto::ThreadInjectItemsParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        if !self.sessions.is_live(&p.thread_id).await {
            self.out
                .error(id, proto::INTERNAL_ERROR, "thread has no active sidecar session")
                .await;
            return;
        }
        if let Err(e) = self.sidecar.inject_items(&p.thread_id, p.items).await {
            self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await;
            return;
        }
        self.out.respond_empty(id).await;
    }

    async fn handle_thread_compact(
        self: Arc<Self>,
        id: proto::RequestId,
        params: serde_json::Value,
    ) {
        let p: proto::ThreadCompactStartParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        if !self.sessions.is_live(&p.thread_id).await {
            self.out
                .error(id, proto::INTERNAL_ERROR, "thread has no active sidecar session")
                .await;
            return;
        }
        if let Err(e) = self.sidecar.compact(&p.thread_id).await {
            self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await;
            return;
        }
        self.out.respond_empty(id).await;
    }

    async fn handle_goal_set(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadGoalSetParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let goal = self
            .store
            .set_goal(&p.thread_id, p.objective, p.status, p.token_budget)
            .await;
        let Some(goal) = goal else {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        };
        self.out
            .respond(id, &proto::ThreadGoalResult { goal: Some(goal.clone()) })
            .await;
        self.out
            .notify(
                proto::notification::THREAD_GOAL_UPDATED,
                &serde_json::json!({ "threadId": p.thread_id, "goal": goal }),
            )
            .await;
    }

    async fn handle_goal_get(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadGoalGetParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let goal = self.store.get_goal(&p.thread_id).await;
        self.out.respond(id, &proto::ThreadGoalResult { goal }).await;
    }

    async fn handle_goal_clear(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadGoalClearParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let cleared = self.store.clear_goal(&p.thread_id).await;
        self.out
            .respond(id, &proto::ThreadGoalClearResult { cleared })
            .await;
        if cleared {
            self.out
                .notify(
                    proto::notification::THREAD_GOAL_CLEARED,
                    &serde_json::json!({ "threadId": p.thread_id }),
                )
                .await;
        }
    }

    async fn handle_turn_steer(
        self: Arc<Self>,
        id: proto::RequestId,
        params: serde_json::Value,
    ) {
        let p: proto::TurnSteerParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let inputs: Vec<TurnInput> = p.input.into_iter().map(Into::into).collect();
        if let Err(e) = self.sidecar.steer_turn(&p.thread_id, &p.expected_turn_id, inputs).await {
            self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await;
            return;
        }
        self.out
            .respond(
                id,
                &proto::TurnSteerResult { turn_id: p.expected_turn_id },
            )
            .await;
    }

    async fn handle_config_read(&self, id: proto::RequestId) {
        let claude_home = std::env::var("CLAUDE_HOME")
            .or_else(|_| std::env::var("HOME").map(|h| format!("{h}/.claude")))
            .unwrap_or_else(|_| ".claude".into());
        let cwd = std::env::current_dir().ok().map(|p| p.to_string_lossy().into_owned());
        let result = proto::ConfigReadResult {
            // Empty: no server default; the SDK uses the user's configured model.
            model: self.default_model.clone().unwrap_or_default(),
            claude_home,
            platform_family: std::env::consts::FAMILY.into(),
            platform_os: std::env::consts::OS.into(),
            cwd,
        };
        self.out.respond(id, &result).await;
    }

    async fn handle_skills_list(self: Arc<Self>, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::SkillsListParams = serde_json::from_value(params).unwrap_or_default();
        match self.sidecar.list_skills(p.cwds).await {
            Ok(value) => self.out.raw_response(id, value).await,
            Err(e) => self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await,
        }
    }

    async fn handle_hooks_list(self: Arc<Self>, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::HooksListParams = serde_json::from_value(params).unwrap_or_default();
        match self.sidecar.list_hooks(p.cwds).await {
            Ok(value) => self.out.raw_response(id, value).await,
            Err(e) => self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await,
        }
    }

    async fn handle_mcp_status_list(self: Arc<Self>, id: proto::RequestId) {
        // Prefer Query.mcpServerStatus() against any live session for a
        // truthful snapshot of connection state. Falls back to the
        // sidecar's stateless aggregation (also Query-driven internally).
        let sid = self.sessions.any_live().await;
        if let Some(sid) = sid {
            if let Ok(value) = self.sidecar.mcp_server_status(&sid).await {
                self.out.raw_response(id, value).await;
                return;
            }
        }
        match self.sidecar.list_mcp_servers(None).await {
            Ok(value) => self.out.raw_response(id, value).await,
            Err(e) => self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await,
        }
    }

    async fn handle_mcp_tool_call(
        self: Arc<Self>,
        id: proto::RequestId,
        params: serde_json::Value,
    ) {
        let p: proto::McpServerToolCallParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match self
            .sidecar
            .call_mcp_tool(p.thread_id, p.server, p.tool, p.arguments)
            .await
        {
            Ok(value) => self.out.raw_response(id, value).await,
            Err(e) => self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await,
        }
    }

    // --- Filesystem ----------------------------------------------------

    async fn handle_fs_read_file(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::FsReadFileParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match fs_ops::read_file(p) {
            Ok(r) => self.out.respond(id, &r).await,
            Err(e) => self.out.error(id, e.error_code(), format!("{e}")).await,
        }
    }

    async fn handle_fs_write_file(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::FsWriteFileParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match fs_ops::write_file(p) {
            Ok(()) => self.out.respond_empty(id).await,
            Err(e) => self.out.error(id, e.error_code(), format!("{e}")).await,
        }
    }

    async fn handle_fs_create_dir(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::FsCreateDirectoryParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match fs_ops::create_directory(p) {
            Ok(()) => self.out.respond_empty(id).await,
            Err(e) => self.out.error(id, e.error_code(), format!("{e}")).await,
        }
    }

    async fn handle_fs_metadata(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::FsMetadataParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match fs_ops::get_metadata(p) {
            Ok(r) => self.out.respond(id, &r).await,
            Err(e) => self.out.error(id, e.error_code(), format!("{e}")).await,
        }
    }

    async fn handle_fs_read_dir(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::FsReadDirectoryParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match fs_ops::read_directory(p) {
            Ok(r) => self.out.respond(id, &r).await,
            Err(e) => self.out.error(id, e.error_code(), format!("{e}")).await,
        }
    }

    async fn handle_fs_remove(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::FsRemoveParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match fs_ops::remove(p) {
            Ok(()) => self.out.respond_empty(id).await,
            Err(e) => self.out.error(id, e.error_code(), format!("{e}")).await,
        }
    }

    async fn handle_fs_copy(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::FsCopyParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match fs_ops::copy(p) {
            Ok(()) => self.out.respond_empty(id).await,
            Err(e) => self.out.error(id, e.error_code(), format!("{e}")).await,
        }
    }

    async fn handle_fs_watch(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::FsWatchParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match self.fs_watches.watch(p, self.out.clone()).await {
            Ok(r) => self.out.respond(id, &r).await,
            Err(e) => self.out.error(id, e.error_code(), format!("{e}")).await,
        }
    }

    async fn handle_fs_unwatch(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::FsUnwatchParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match self.fs_watches.unwatch(p).await {
            Ok(()) => self.out.respond_empty(id).await,
            Err(e) => self.out.error(id, e.error_code(), format!("{e}")).await,
        }
    }

    // --- Command exec --------------------------------------------------

    async fn handle_command_exec(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::CommandExecParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        // Register and spawn inline, so a pipelined command/exec/write or
        // terminate for this processId finds it; wait in the background.
        let wait = match self.exec_registry.start(p, self.out.clone()) {
            Ok(wait) => wait,
            Err(e) => {
                self.out.error(id, e.error_code(), format!("{e}")).await;
                return;
            }
        };
        let out = self.out.clone();
        tokio::spawn(async move {
            match AssertUnwindSafe(wait).catch_unwind().await {
                Ok(Ok(r)) => out.respond(id, &r).await,
                Ok(Err(e)) => out.error(id, e.error_code(), format!("{e}")).await,
                Err(_) => {
                    error!("command/exec panicked");
                    out.error(id, proto::INTERNAL_ERROR, "internal error handling command/exec").await;
                }
            }
        });
    }

    async fn handle_command_exec_write(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::CommandExecWriteParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match self.exec_registry.write(p).await {
            Ok(()) => self.out.respond_empty(id).await,
            Err(e) => self.out.error(id, e.error_code(), format!("{e}")).await,
        }
    }

    async fn handle_command_exec_terminate(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::CommandExecTerminateParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match self.exec_registry.terminate(p).await {
            Ok(()) => self.out.respond_empty(id).await,
            Err(e) => self.out.error(id, e.error_code(), format!("{e}")).await,
        }
    }

    async fn handle_thread_archive_emit(&self, thread_id: &str) {
        // Emit `thread/archived` (codex parity) after a successful archive.
        self.out
            .notify(
                proto::notification::THREAD_ARCHIVED,
                &serde_json::json!({ "threadId": thread_id }),
            )
            .await;
    }

    // --- v0.4.0 handlers -----------------------------------------------

    async fn handle_thread_turns_list(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadTurnsListParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let Some(stored) = self.store.get(&p.thread_id).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        };
        let descending = p.sort_direction.as_deref() != Some("asc");
        let items_view = p.items_view.as_deref().unwrap_or("summary").to_string();
        let limit = p.limit.unwrap_or(50).max(1) as usize;
        let offset = p.cursor.as_deref().and_then(|c| c.parse::<usize>().ok()).unwrap_or(0);
        let total = stored.turns.len();
        let mut all: Vec<_> = stored.turns.clone();
        if descending { all.reverse(); }
        let end = offset.saturating_add(limit).min(total);
        let slice = &all[offset.min(total)..end];
        let data: Vec<proto::TurnPage> = slice.iter().map(|t| {
            let items = if items_view == "full" {
                t.items.clone()
            } else if items_view == "notLoaded" {
                vec![]
            } else {
                // summary: keep only top-level assistant text + tool use names
                t.items.iter().filter(|i| matches!(
                    i,
                    proto::Item::AgentMessage { .. }
                        | proto::Item::UserMessage { .. }
                        | proto::Item::ToolUse { .. }
                )).cloned().collect()
            };
            proto::TurnPage {
                id: t.id.clone(),
                status: t.status,
                items,
                items_view: items_view.clone(),
            }
        }).collect();
        let next_cursor = if end < total { Some(end.to_string()) } else { None };
        let backwards_cursor = if offset > 0 { Some(offset.to_string()) } else { None };
        self.out
            .respond(id, &proto::ThreadTurnsListResult { data, next_cursor, backwards_cursor })
            .await;
    }

    async fn handle_thread_metadata_update(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadMetadataUpdateParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let Some(thread) = self.store.update_metadata(&p.thread_id, p.git_info).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        };
        self.out.respond(id, &serde_json::json!({ "thread": thread })).await;
        self.out
            .notify(
                proto::notification::THREAD_METADATA_UPDATED,
                &serde_json::json!({ "threadId": p.thread_id }),
            )
            .await;
    }

    async fn handle_thread_settings_update(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadSettingsUpdateParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let settings_clone = p.settings.clone();
        let Some(settings) = self.store.update_settings(&p.thread_id, p.settings).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        };
        // If a sidecar session is live, push the runtime-mutable subset
        // through Query.setX so it takes effect mid-session without
        // forcing a fork. Stored value is the source of truth on the
        // next recreate.
        let live = self.sessions.is_live(&p.thread_id).await;
        if live {
            if let Some(m) = settings_clone.model.clone() {
                if let Err(e) = self.sidecar.set_model(&p.thread_id, Some(m)).await {
                    warn!("setModel runtime apply failed: {e}");
                }
            }
            if let Some(pm) = settings_clone.permission_mode.clone() {
                if let Err(e) = self.sidecar.set_permission_mode(&p.thread_id, &pm).await {
                    warn!("setPermissionMode runtime apply failed: {e}");
                }
            }
        }
        self.out.respond_empty(id).await;
        self.out
            .notify(
                proto::notification::THREAD_SETTINGS_UPDATED,
                &serde_json::json!({ "threadId": p.thread_id, "threadSettings": settings }),
            )
            .await;
    }

    async fn handle_thread_rollback(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadRollbackParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        if let Some(active) = self.store.active_turn(&p.thread_id).await {
            self.out
                .error(id, proto::INVALID_REQUEST, format!("cannot roll back while turn {active} is running"))
                .await;
            return;
        }
        let live = self.sessions.is_live(&p.thread_id).await;
        let checkpointing = self
            .store
            .get(&p.thread_id)
            .await
            .map(|s| s.customization.get("enableFileCheckpointing") == Some(&serde_json::Value::Bool(true)))
            .unwrap_or(false);
        let Some(outcome) = self.store.rollback(&p.thread_id, p.turns).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        };
        // With file checkpointing on, restore files to their state before
        // the earliest dropped turn (needs the live session).
        let mut rewound: Option<serde_json::Value> = None;
        if live && checkpointing {
            if let Some(user_msg) = &outcome.first_dropped_user_message {
                match self.sidecar.rewind_files(&p.thread_id, user_msg, None).await {
                    Ok(v) => rewound = Some(v),
                    Err(e) => warn!("rewindFiles failed: {e}"),
                }
            }
        }
        // Recreate the session so the model's context is cut to match: the
        // next session resumes the transcript only up to the kept turns.
        self.maybe_recreate_session(&p.thread_id).await;
        let thread = outcome.thread;
        let payload = if let Some(r) = rewound {
            serde_json::json!({ "thread": thread, "rewindFiles": r })
        } else {
            serde_json::json!({ "thread": thread })
        };
        self.out.respond(id, &payload).await;
    }

    async fn handle_thread_shell_command(self: Arc<Self>, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadShellCommandParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let stored = self.store.get(&p.thread_id).await;
        let cwd = stored.as_ref().and_then(|s| s.cwd.clone());
        self.out.respond_empty(id).await;
        let store = self.store.clone();
        let out = self.out.clone();
        let exec = self.exec_registry.clone();
        let thread_id = p.thread_id.clone();
        let command = p.command.clone();
        tokio::spawn(async move {
            // Emit synthetic item flow for the ! command: started → output → completed.
            let item_id = format!("cmd_{}", Uuid::now_v7());
            let user_item = proto::Item::UserMessage {
                id: item_id.clone(),
                content: vec![proto::InputChunk::Text { text: format!("! {command}") }],
            };
            out.item_started(&proto::ItemStartedEvent {
                thread_id: thread_id.clone(),
                turn_id: item_id.clone(),
                item: user_item.clone(),
            }).await;
            let params = proto::CommandExecParams {
                command: vec!["bash".into(), "-lc".into(), command],
                process_id: Some(item_id.clone()),
                cwd,
                env: Default::default(),
                timeout_ms: None,
                disable_timeout: false,
                output_bytes_cap: None,
                disable_output_cap: false,
                stream_stdout_stderr: false,
                // Keep the processId (terminate) but give the shell EOF on
                // stdin, so commands that read stdin don't hang.
                stream_stdin: Some(false),
            };
            let turn = store
                .start_turn(&thread_id, vec![proto::InputChunk::Text { text: format!("! {}", params.command.last().cloned().unwrap_or_default()) }])
                .await;
            let result = exec.run(params, out.clone()).await;
            let completed_item = match &result {
                Ok(r) => proto::Item::AgentMessage {
                    id: format!("msg_{}", Uuid::now_v7()),
                    text: format!("$ exit {}\n{}{}", r.exit_code, r.stdout, r.stderr),
                },
                Err(e) => proto::Item::AgentMessage {
                    id: format!("msg_{}", Uuid::now_v7()),
                    text: format!("$ exec failed: {e}"),
                },
            };
            out.item_completed(&proto::ItemCompletedEvent {
                thread_id: thread_id.clone(),
                turn_id: item_id.clone(),
                item: completed_item.clone(),
            }).await;
            // Record it as a finished turn (persisted when rollouts are on).
            if let Some(turn) = turn {
                let (text, status, error) = match &completed_item {
                    proto::Item::AgentMessage { text, .. } => match &result {
                        Ok(_) => (text.clone(), TurnStatus::Completed, None),
                        Err(e) => (text.clone(), TurnStatus::Failed, Some(e.to_string())),
                    },
                    _ => (String::new(), TurnStatus::Completed, None),
                };
                store
                    .finish_turn(&thread_id, &turn.id, TurnOutcome {
                        agent_text: text,
                        status,
                        error,
                        ..Default::default()
                    })
                    .await;
            }
        });
    }

    async fn handle_thread_bg_terminals_clean(&self, id: proto::RequestId, params: serde_json::Value) {
        let _p: proto::ThreadBackgroundTerminalsCleanParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        // The Claude Agent SDK manages its own background tool processes;
        // we cannot reach into them from outside the sidecar today.
        // Acknowledge the request so clients can call it without erroring.
        self.out.respond_empty(id).await;
    }

    async fn handle_thread_memory_mode_set(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadMemoryModeSetParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        if !self.store.set_memory_mode(&p.thread_id, p.mode.clone()).await {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        }
        self.out.respond_empty(id).await;
        self.out
            .notify(
                proto::notification::THREAD_MEMORY_MODE_CHANGED,
                &serde_json::json!({ "threadId": p.thread_id, "mode": p.mode }),
            )
            .await;
    }

    async fn handle_memory_reset(&self, id: proto::RequestId) {
        let home = std::env::var("CLAUDE_HOME")
            .or_else(|_| std::env::var("HOME").map(|h| format!("{h}/.claude")))
            .unwrap_or_else(|_| ".claude".into());
        let memories_dir = std::path::PathBuf::from(home).join("memories");
        if memories_dir.exists() {
            if let Err(e) = std::fs::remove_dir_all(&memories_dir) {
                self.out
                    .error(id, proto::INTERNAL_ERROR, format!("could not remove memories: {e}"))
                    .await;
                return;
            }
        }
        let _ = std::fs::create_dir_all(&memories_dir);
        self.out.respond_empty(id).await;
    }

    async fn handle_permission_profile_list(&self, id: proto::RequestId) {
        let data = vec![
            proto::PermissionProfileDescriptor {
                id: "default".into(),
                description: Some("Prompt before destructive tool use.".into()),
            },
            proto::PermissionProfileDescriptor {
                id: "acceptEdits".into(),
                description: Some("Auto-approve file edits, prompt for other tools.".into()),
            },
            proto::PermissionProfileDescriptor {
                id: "bypassPermissions".into(),
                description: Some("Skip permission prompts (used by app-server by default).".into()),
            },
            proto::PermissionProfileDescriptor {
                id: "plan".into(),
                description: Some("Plan-only mode; no tool execution.".into()),
            },
            proto::PermissionProfileDescriptor {
                id: "dontAsk".into(),
                description: Some("Never ask the user; deny anything not pre-approved.".into()),
            },
            proto::PermissionProfileDescriptor {
                id: "auto".into(),
                description: Some("SDK 0.3+: let the agent self-route permission decisions.".into()),
            },
        ];
        self.out.respond(id, &proto::PermissionProfileListResult { data }).await;
    }

    async fn handle_experimental_feature_list(&self, id: proto::RequestId) {
        let data = vec![
            proto::ExperimentalFeatureDescriptor {
                id: "websocket_transport".into(),
                stage: "stable".into(),
                enabled: true,
                description: Some("Listen on ws://HOST:PORT for multi-client connections.".into()),
            },
            proto::ExperimentalFeatureDescriptor {
                id: "jsonl_rollouts".into(),
                stage: "stable".into(),
                enabled: true,
                description: Some("Persist threads as JSONL under $CLAUDE_HOME/sessions/.".into()),
            },
            proto::ExperimentalFeatureDescriptor {
                id: "schema_export".into(),
                stage: "beta".into(),
                enabled: true,
                description: Some("Run `generate-ts` / `generate-json-schema` subcommands.".into()),
            },
        ];
        self.out.respond(id, &proto::ExperimentalFeatureListResult { data }).await;
    }

    async fn handle_collaboration_mode_list(&self, id: proto::RequestId) {
        let data = vec![
            proto::CollaborationModeDescriptor {
                id: "code".into(),
                display_name: "Code".into(),
                description: Some("Default Claude Code collaboration mode.".into()),
            },
            proto::CollaborationModeDescriptor {
                id: "plan".into(),
                display_name: "Plan".into(),
                description: Some("Plan-only; no tool execution.".into()),
            },
            proto::CollaborationModeDescriptor {
                id: "review".into(),
                display_name: "Review".into(),
                description: Some("Focused code review with structured findings.".into()),
            },
        ];
        self.out.respond(id, &proto::CollaborationModeListResult { data }).await;
    }

    async fn handle_model_provider_capabilities(&self, id: proto::RequestId) {
        let result = proto::ModelProviderCapabilities {
            name: "anthropic".into(),
            streaming: true,
            tool_use: true,
            vision: true,
            extended_thinking: true,
            prompt_caching: true,
            mcp: true,
        };
        self.out.respond(id, &result).await;
    }

    async fn handle_review_start(self: Arc<Self>, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ReviewStartParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let Some(stored) = self.store.get(&p.thread_id).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        };
        let prompt = match &p.target {
            proto::ReviewTarget::UncommittedChanges => {
                "You are reviewing the uncommitted changes in this workspace. Use git status / git diff to read them. Produce a focused review.".to_string()
            }
            proto::ReviewTarget::BaseBranch { branch } => {
                format!("Review the difference between HEAD and the base branch `{branch}`. Use `git diff $(git merge-base HEAD {branch})...HEAD` to see it.")
            }
            proto::ReviewTarget::Commit { sha, title } => match title {
                Some(t) => format!("Review commit {sha} ({t}). Use `git show {sha}`."),
                None => format!("Review commit {sha}. Use `git show {sha}`."),
            },
            proto::ReviewTarget::Custom { instructions } => instructions.clone(),
        };

        let turn = match self.store.start_turn(
            &p.thread_id,
            vec![proto::InputChunk::Text { text: prompt.clone() }],
        ).await {
            Some(t) => t,
            None => {
                self.out.error(id, proto::INTERNAL_ERROR, "Could not start review turn").await;
                return;
            }
        };

        self.out
            .respond(
                id,
                &proto::ReviewStartResult {
                    turn: turn.clone(),
                    review_thread_id: p.thread_id.clone(),
                },
            )
            .await;

        // Run the review prompt as a regular streamed turn.
        self.attach(&p.thread_id).await;
        let events = self.sidecar.subscribe();
        let no_overrides = HashMap::new();
        let overrides = SessionOverrides::none(&no_overrides);
        let inputs = vec![TurnInput::Text { text: prompt }];
        if let Err(e) = self.send_turn(&p.thread_id, &stored, &overrides, &turn.id, inputs).await {
            let message = format!("could not start review turn: {e}");
            if let Some(t) = self
                .store
                .finish_turn(&p.thread_id, &turn.id, TurnOutcome {
                    status: TurnStatus::Failed,
                    error: Some(message.clone()),
                    ..Default::default()
                })
                .await
            {
                emit_turn_failed(&self.out, &p.thread_id, t, &message).await;
            }
            return;
        }
        spawn_turn_listener(events, self.store.clone(), self.out.clone(), p.thread_id.clone(), turn.id.clone());
    }

    // --- thread/turns/items/list -------------------------------------

    async fn handle_thread_turns_items_list(&self, id: proto::RequestId, params: serde_json::Value) {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Params {
            thread_id: String,
            turn_id: String,
            #[serde(default)] cursor: Option<String>,
            #[serde(default)] limit: Option<u32>,
            #[serde(default)] sort_direction: Option<String>,
        }
        let p: Params = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let Some(stored) = self.store.get(&p.thread_id).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        };
        let Some(turn) = stored.turns.iter().find(|t| t.id == p.turn_id) else {
            self.out.error(id, proto::INTERNAL_ERROR, "Turn not found").await;
            return;
        };
        let descending = p.sort_direction.as_deref() != Some("asc");
        let limit = p.limit.unwrap_or(50).max(1) as usize;
        let offset = p.cursor.as_deref().and_then(|c| c.parse::<usize>().ok()).unwrap_or(0);
        let mut items = turn.items.clone();
        if descending { items.reverse(); }
        let total = items.len();
        let end = offset.saturating_add(limit).min(total);
        let slice = if offset < total { items[offset..end].to_vec() } else { vec![] };
        let next_cursor = if end < total { Some(end.to_string()) } else { None };
        let backwards_cursor = if offset > 0 { Some(offset.to_string()) } else { None };
        let payload = serde_json::json!({
            "data": slice,
            "nextCursor": next_cursor,
            "backwardsCursor": backwards_cursor,
        });
        self.out.respond(id, &payload).await;
    }

    // --- Account ----------------------------------------------------

    async fn handle_account_read(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::AccountReadParams = serde_json::from_value(params).unwrap_or_default();
        // Need a live session to call Query.accountInfo(). Pick the
        // requested thread, or fall back to any.
        let sid = match p.thread_id {
            Some(t) if self.sessions.is_live(&t).await => Some(t),
            _ => self.sessions.any_live().await,
        };
        let Some(sid) = sid else {
            self.out
                .error(id, proto::INTERNAL_ERROR, "no live SDK session; start a thread+turn first")
                .await;
            return;
        };
        match self.sidecar.account_info(&sid).await {
            Ok(value) => self.out.raw_response(id, value).await,
            Err(e) => self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await,
        }
    }

    // --- canUseTool / hook bridge responses -------------------------

    async fn handle_permission_respond(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::PermissionRespondParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let result = serde_json::to_value(&p.decision).unwrap_or(serde_json::json!({}));
        match self.sidecar.permission_response(&p.request_id, result).await {
            Ok(()) => self.out.respond_empty(id).await,
            Err(e) => self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await,
        }
    }

    async fn handle_hook_respond(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::HookRespondParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        match self.sidecar.hook_response(&p.request_id, p.output).await {
            Ok(()) => self.out.respond_empty(id).await,
            Err(e) => self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await,
        }
    }

    // --- Agent registry ---------------------------------------------

    /// Agents are stored in the thread's customization map under the
    /// `agents` key in the shape `Record<string, AgentDefinition>` —
    /// exactly what the SDK's `Options.agents` accepts. On the next
    /// session create, `build_session_options_for` forwards the whole
    /// customization blob, so the SDK sees them automatically. If a
    /// session is already live, we close it so the next turn picks up
    /// the new agent inventory.
    async fn handle_agent_define(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::AgentDefineParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let Some(tid) = p.thread_id else {
            self.out.error(id, proto::INVALID_PARAMS, "threadId is required").await;
            return;
        };
        let agent_json = match serde_json::to_value(&p.agent) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await; return; }
        };
        if !self
            .store
            .upsert_agent(&tid, &p.agent.name, agent_json)
            .await
        {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        }
        self.maybe_recreate_session(&tid).await;
        self.out.respond_empty(id).await;
    }

    async fn handle_agent_list(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::AgentListParams = serde_json::from_value(params).unwrap_or_default();
        let Some(tid) = p.thread_id else {
            self.out.error(id, proto::INVALID_PARAMS, "threadId is required").await;
            return;
        };
        let Some(stored) = self.store.get(&tid).await else {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread not found").await;
            return;
        };
        let mut data: Vec<proto::AgentDefinition> = vec![];
        if let Some(agents) = stored.customization.get("agents").and_then(|v| v.as_object()) {
            for (name, def) in agents {
                if let Ok(mut a) = serde_json::from_value::<proto::AgentDefinition>(def.clone()) {
                    a.name = name.clone();
                    data.push(a);
                }
            }
        }
        self.out
            .respond(id, &proto::AgentListResult { data })
            .await;
    }

    async fn handle_agent_remove(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::AgentRemoveParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let Some(tid) = p.thread_id else {
            self.out.error(id, proto::INVALID_PARAMS, "threadId is required").await;
            return;
        };
        if !self.store.remove_agent(&tid, &p.name).await {
            self.out.error(id, proto::INTERNAL_ERROR, "Thread or agent not found").await;
            return;
        }
        self.maybe_recreate_session(&tid).await;
        self.out.respond_empty(id).await;
    }

    /// Close any live sidecar session for a thread so the next turn
    /// recreates it with the latest customization (agents, mcpServers,
    /// hooks, etc).
    /// Close a live session so the next turn recreates it with the new
    /// options. The SDK transcript is resumed, so the model keeps context.
    async fn maybe_recreate_session(&self, thread_id: &str) {
        self.sessions.close(&self.sidecar, thread_id).await;
    }

    // --- MCP runtime steering ---------------------------------------

    async fn handle_mcp_servers_set(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::McpServersSetParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        // Persist into customization so the next session uses it.
        let _ = self
            .store
            .upsert_customization_key(&p.thread_id, "mcpServers", p.servers.clone())
            .await;
        // Apply to the live session if any.
        let live = self.sessions.is_live(&p.thread_id).await;
        if live {
            match self.sidecar.set_mcp_servers(&p.thread_id, p.servers).await {
                Ok(value) => self.out.raw_response(id, value).await,
                Err(e) => self.out.error(id, proto::INTERNAL_ERROR, format!("{e}")).await,
            }
        } else {
            self.out
                .respond(id, &serde_json::json!({ "added": [], "removed": [], "errors": {} }))
                .await;
        }
    }

    // --- Per-thread runtime model / max thinking tokens -------------

    async fn handle_thread_model_set(&self, id: proto::RequestId, params: serde_json::Value) {
        let p: proto::ThreadModelSetParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let live = self.sessions.is_live(&p.thread_id).await;
        if live {
            if let Err(e) = self.sidecar.set_model(&p.thread_id, p.model.clone()).await {
                self.out.error(id, proto::INTERNAL_ERROR, format!("setModel: {e}")).await;
                return;
            }
        }
        // Mirror into stored settings so a subsequent recreate keeps the value.
        let patch = claude_app_server_protocol::ThreadSettings {
            model: p.model.clone(),
            ..Default::default()
        };
        let _ = self.store.update_settings(&p.thread_id, patch).await;
        self.out.respond_empty(id).await;
    }

    async fn handle_thread_max_thinking_tokens_set(
        &self,
        id: proto::RequestId,
        params: serde_json::Value,
    ) {
        let p: proto::ThreadMaxThinkingTokensSetParams = match serde_json::from_value(params) {
            Ok(v) => v,
            Err(e) => { self.out.error(id, proto::INVALID_PARAMS, format!("{e}")).await; return; }
        };
        let live = self.sessions.is_live(&p.thread_id).await;
        if live {
            if let Err(e) = self
                .sidecar
                .set_max_thinking_tokens(&p.thread_id, p.max_thinking_tokens)
                .await
            {
                self.out
                    .error(id, proto::INTERNAL_ERROR, format!("setMaxThinkingTokens: {e}"))
                    .await;
                return;
            }
        }
        // Mirror into customization for the next recreate.
        let value = match p.max_thinking_tokens {
            Some(n) => serde_json::Value::Number(serde_json::Number::from(n)),
            None => serde_json::Value::Null,
        };
        let _ = self
            .store
            .upsert_customization_key(&p.thread_id, "maxThinkingTokens", value)
            .await;
        self.out.respond_empty(id).await;
    }

    // --- Ambient event listener -------------------------------------

    /// Subscribe to the sidecar broadcast channel and translate the
    /// non-turn-scoped events into protocol notifications. Turn-scoped
    /// events (assistant text/tool use/tool result/etc.) keep being
    /// handled per-turn in `handle_turn_start` — this listener only
    /// catches the "ambient" stream (sessionInit, reasoning deltas,
    /// token usage deltas, compact boundary, model reroute, hook
    /// lifecycle, canUseTool approval requests).
    pub fn spawn_ambient_listener(self: &Arc<Self>) {
        let mut events = self.sidecar.subscribe();
        // Weak: the listener must not keep a closed connection alive.
        let this = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                let Some(processor) = this.upgrade() else { break };
                if processor.out.is_closed() {
                    break;
                }
                if processor.filter_ambient {
                    if let Some(thread_id) = event.session_id() {
                        if !processor.attached.lock().await.contains(thread_id) {
                            continue;
                        }
                    }
                }
                let out = processor.out.clone();
                drop(processor);
                match event {
                    SidecarEvent::SessionInit {
                        session_id, sdk_session_id, model, tools, mcp_servers,
                        slash_commands, skills, agents, permission_mode, cwd,
                        claude_code_version,
                    } => {
                        let mcp_value = mcp_servers.map(|v| serde_json::Value::Array(v));
                        let ev = proto::ThreadSessionInitEvent {
                            thread_id: session_id,
                            sdk_session_id,
                            model, tools,
                            mcp_servers: mcp_value,
                            slash_commands, skills, agents,
                            permission_mode, cwd, claude_code_version,
                        };
                        out.notify(proto::notification::THREAD_SESSION_INIT, &ev).await;
                    }
                    SidecarEvent::ReasoningDelta { session_id, turn_id, item_id, delta } => {
                        let ev = proto::ItemReasoningTextDeltaEvent {
                            thread_id: session_id, turn_id, item_id, delta,
                        };
                        out.notify(proto::notification::ITEM_REASONING_TEXT_DELTA, &ev).await;
                    }
                    SidecarEvent::TokenUsageUpdated { session_id, turn_id, usage, model_usage } => {
                        let ev = proto::ThreadTokenUsageUpdatedEvent {
                            thread_id: session_id, turn_id, usage, model_usage,
                        };
                        out.notify(proto::notification::THREAD_TOKEN_USAGE_UPDATED, &ev).await;
                    }
                    SidecarEvent::CompactBoundary { session_id, trigger, pre_tokens } => {
                        let ev = proto::ThreadCompactedEvent {
                            thread_id: session_id, trigger, pre_tokens,
                        };
                        out.notify(proto::notification::THREAD_COMPACTED, &ev).await;
                    }
                    SidecarEvent::ModelRerouted { session_id, reason } => {
                        let ev = proto::ModelReroutedEvent { thread_id: session_id, reason };
                        out.notify(proto::notification::MODEL_REROUTED, &ev).await;
                    }
                    SidecarEvent::HookEvent {
                        session_id, request_id, event, tool_use_id, payload, expect_response,
                    } => {
                        let ev = proto::HookStartedEvent {
                            thread_id: session_id, request_id, event, tool_use_id,
                            payload, expect_response,
                        };
                        out.notify(proto::notification::HOOK_STARTED, &ev).await;
                    }
                    SidecarEvent::PermissionRequest {
                        session_id, request_id, tool_name, tool_use_id, input,
                        suggestions, blocked_path, decision_reason, agent_id,
                    } => {
                        let method = approval_method_for(&tool_name);
                        let ev = proto::RequestApprovalNotification {
                            request_id,
                            session_id,
                            tool_name,
                            tool_use_id,
                            input,
                            suggestions,
                            blocked_path,
                            decision_reason,
                            agent_id,
                        };
                        out.notify(method, &ev).await;
                    }
                    _ => {}
                }
            }
        });
    }
}

/// Pick the codex-compatible approval method name for a given tool. The
/// client UX may render different surfaces for command vs. file change
/// vs. generic tool approvals.
fn approval_method_for(tool_name: &str) -> &'static str {
    match tool_name {
        "Bash" | "BashOutput" | "KillShell" => proto::notification::ITEM_COMMAND_EXECUTION_REQUEST_APPROVAL,
        "Edit" | "Write" | "NotebookEdit" | "MultiEdit" => proto::notification::ITEM_FILE_CHANGE_REQUEST_APPROVAL,
        _ => proto::notification::ITEM_TOOL_REQUEST_USER_INPUT,
    }
}

/// Per-request overrides layered on top of a thread's stored options.
struct SessionOverrides<'a> {
    model: Option<&'a str>,
    cwd: Option<&'a str>,
    system_prompt: Option<&'a str>,
    per_turn: &'a HashMap<String, serde_json::Value>,
}

impl<'a> SessionOverrides<'a> {
    fn none(per_turn: &'a HashMap<String, serde_json::Value>) -> Self {
        Self { model: None, cwd: None, system_prompt: None, per_turn }
    }
}

/// Compose the SDK options for a thread's sidecar session.
///
/// Layering (last write wins):
///   1. typed defaults: model, cwd, systemPrompt, includePartialMessages,
///      and the permission mode (see below)
///   2. the thread's stored customization (`thread/start` SDK options,
///      `agent/define`, `mcpServer/set`, ...)
///   3. the per-turn `turn/start` SDK options
///   4. bridge keys that tell the sidecar which SDK session to open and
///      where to resume it (the thread's resume point: last message of its
///      newest turn), unless the client set its own `resume` /
///      `sessionId` / `continue`.
///
/// Permission mode, when nobody set `permissionMode` explicitly:
/// `thread/settings/update` wins; otherwise `default` when the client
/// asked for approval requests (`bridgeCanUseTool`), because
/// `bypassPermissions` skips them entirely; otherwise `bypassPermissions`
/// (headless clients with no approval handler would have every tool
/// denied).
fn session_options_for(stored: &StoredThread, o: &SessionOverrides<'_>) -> SidecarSessionOptions {
    let model = o
        .model
        .map(str::to_string)
        .or_else(|| stored.settings.model.clone())
        .or_else(|| Some(stored.model.clone()))
        .filter(|m| !m.is_empty());
    let cwd = o.cwd.map(str::to_string).or_else(|| stored.cwd.clone());
    let system_prompt = o.system_prompt.map(str::to_string).or_else(|| stored.system_prompt.clone());

    let explicit_mode = o.per_turn.contains_key("permissionMode")
        || stored.customization.contains_key("permissionMode");
    let bridged = o
        .per_turn
        .get("bridgeCanUseTool")
        .or_else(|| stored.customization.get("bridgeCanUseTool"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let permission_mode = if explicit_mode {
        None
    } else if let Some(pm) = &stored.settings.permission_mode {
        Some(pm.clone())
    } else if bridged {
        Some("default".to_string())
    } else {
        Some("bypassPermissions".to_string())
    };

    let mut typed: Vec<(&'static str, serde_json::Value)> =
        vec![("includePartialMessages", serde_json::Value::Bool(true))];
    if let Some(pm) = permission_mode {
        typed.push(("permissionMode", serde_json::Value::String(pm)));
    }
    if let Some(m) = model {
        typed.push(("model", serde_json::Value::String(m)));
    }
    if let Some(c) = cwd {
        typed.push(("cwd", serde_json::Value::String(c)));
    }
    if let Some(sp) = system_prompt {
        typed.push(("systemPrompt", serde_json::Value::String(sp)));
    }
    // (No systemPrompt -> the sidecar uses the claude_code preset.)
    let mut merged = build_session_options(typed, stored.customization.clone());
    for (k, v) in o.per_turn {
        merged.insert(k.clone(), v.clone());
    }
    let client_picks_session = ["resume", "sessionId", "continue"]
        .iter()
        .any(|k| merged.contains_key(*k));
    if !client_picks_session {
        if let Some(uuid) = stored.sdk_session_uuid() {
            merged.insert("bridgeSessionUuid".into(), serde_json::Value::String(uuid));
        }
        if let Some(src) = stored
            .thread
            .forked_from_id
            .as_deref()
            .and_then(crate::thread_store::sdk_uuid_for_thread)
        {
            merged.insert("bridgeForkFromUuid".into(), serde_json::Value::String(src));
        }
        if let Some(at) = stored.resume_point() {
            merged.insert("bridgeResumeAtUuid".into(), serde_json::Value::String(at));
        }
    }
    merged
}

/// Tell the client a turn ended in failure: `error` notification (codex
/// shape), `turn/completed` with the failed turn, thread back to idle.
async fn emit_turn_failed(out: &OutgoingSender, thread_id: &str, turn: proto::Turn, message: &str) {
    out.notify(
        proto::notification::ERROR,
        &serde_json::json!({
            "error": { "message": message, "codexErrorInfo": null, "additionalDetails": null },
            "willRetry": false,
            "threadId": thread_id,
            "turnId": turn.id,
        }),
    )
    .await;
    out.turn_completed(&TurnCompletedEvent {
        thread_id: thread_id.to_string(),
        turn,
        token_usage: None,
    })
    .await;
    out.thread_status_changed(&ThreadStatusChangedEvent {
        thread_id: thread_id.to_string(),
        status: ThreadStatus::Idle,
    })
    .await;
}

/// Stream one turn's sidecar events to the client until it ends. The turn
/// always ends: on `turnCompleted`, or failed if its session closes or
/// the sidecar process exits first.
fn spawn_turn_listener(
    mut events: mpsc::UnboundedReceiver<SidecarEvent>,
    store: ThreadStore,
    out: OutgoingSender,
    thread_id: String,
    turn_id: String,
) {
    tokio::spawn(async move {
        let mut last_text = String::new();
        while let Some(event) = events.recv().await {
            match event {
                SidecarEvent::AssistantDelta { session_id, turn_id: t, item_id, delta }
                    if session_id == thread_id && t == turn_id =>
                {
                    out.item_agent_message_delta(&ItemAgentMessageDeltaEvent {
                        thread_id: thread_id.clone(),
                        turn_id: turn_id.clone(),
                        item_id,
                        delta,
                    })
                    .await;
                }
                SidecarEvent::AssistantMessage { session_id, turn_id: t, item_id, text }
                    if session_id == thread_id && t == turn_id =>
                {
                    last_text = text.clone();
                    out.item_completed(&ItemCompletedEvent {
                        thread_id: thread_id.clone(),
                        turn_id: turn_id.clone(),
                        item: proto::Item::AgentMessage { id: item_id, text },
                    })
                    .await;
                }
                SidecarEvent::ToolUse { session_id, turn_id: t, tool_use_id, name, input }
                    if session_id == thread_id && t == turn_id =>
                {
                    let item = proto::Item::ToolUse {
                        id: format!("tu_{}", Uuid::now_v7()),
                        tool_use_id,
                        name,
                        input,
                    };
                    out.item_started(&ItemStartedEvent {
                        thread_id: thread_id.clone(),
                        turn_id: turn_id.clone(),
                        item: item.clone(),
                    })
                    .await;
                    out.item_completed(&ItemCompletedEvent {
                        thread_id: thread_id.clone(),
                        turn_id: turn_id.clone(),
                        item,
                    })
                    .await;
                }
                SidecarEvent::ToolResult { session_id, turn_id: t, tool_use_id, content, is_error }
                    if session_id == thread_id && t == turn_id =>
                {
                    let item = proto::Item::ToolResult {
                        id: format!("tr_{}", Uuid::now_v7()),
                        tool_use_id,
                        content,
                        is_error,
                    };
                    out.item_started(&ItemStartedEvent {
                        thread_id: thread_id.clone(),
                        turn_id: turn_id.clone(),
                        item: item.clone(),
                    })
                    .await;
                    out.item_completed(&ItemCompletedEvent {
                        thread_id: thread_id.clone(),
                        turn_id: turn_id.clone(),
                        item,
                    })
                    .await;
                }
                SidecarEvent::Reasoning { session_id, turn_id: t, item_id, text }
                    if session_id == thread_id && t == turn_id =>
                {
                    out.item_completed(&ItemCompletedEvent {
                        thread_id: thread_id.clone(),
                        turn_id: turn_id.clone(),
                        item: proto::Item::Reasoning { id: item_id, text },
                    })
                    .await;
                }
                SidecarEvent::TurnCompleted {
                    session_id, turn_id: t, is_error, interrupted, subtype, result, errors, usage,
                    user_message_uuid, last_message_uuid, ..
                } if session_id == thread_id && t == turn_id => {
                    let status = if interrupted {
                        TurnStatus::Interrupted
                    } else if is_error {
                        TurnStatus::Failed
                    } else {
                        TurnStatus::Completed
                    };
                    let error = if is_error && !interrupted {
                        Some(
                            errors
                                .as_ref()
                                .and_then(|v| v.first().cloned())
                                .or_else(|| subtype.clone())
                                .unwrap_or_else(|| "turn failed".into()),
                        )
                    } else {
                        None
                    };
                    let final_text = if is_error {
                        last_text.clone()
                    } else {
                        result.or_else(|| (!last_text.is_empty()).then(|| last_text.clone())).unwrap_or_default()
                    };
                    let token_usage = usage.and_then(parse_usage);
                    let completed = store
                        .finish_turn(&thread_id, &turn_id, TurnOutcome {
                            agent_text: final_text,
                            status,
                            error: error.clone(),
                            user_message_uuid,
                            last_message_uuid,
                        })
                        .await
                        .unwrap_or_else(|| proto::Turn {
                            id: turn_id.clone(),
                            status,
                            items: vec![],
                            error: error.clone(),
                        });
                    if let Some(message) = &error {
                        out.notify(
                            proto::notification::ERROR,
                            &serde_json::json!({
                                "error": { "message": message, "codexErrorInfo": null, "additionalDetails": null },
                                "willRetry": false,
                                "threadId": thread_id,
                                "turnId": turn_id,
                            }),
                        )
                        .await;
                    }
                    out.turn_completed(&TurnCompletedEvent {
                        thread_id: thread_id.clone(),
                        turn: completed,
                        token_usage,
                    })
                    .await;
                    out.thread_status_changed(&ThreadStatusChangedEvent {
                        thread_id: thread_id.clone(),
                        status: ThreadStatus::Idle,
                    })
                    .await;
                    return;
                }
                SidecarEvent::SessionClosed { session_id, reason, superseded }
                    if session_id == thread_id && !superseded =>
                {
                    let message = match reason {
                        Some(r) => format!("session ended before the turn finished: {r}"),
                        None => "session ended before the turn finished".to_string(),
                    };
                    fail_turn(&store, &out, &thread_id, &turn_id, &message).await;
                    return;
                }
                SidecarEvent::SidecarExited => {
                    fail_turn(&store, &out, &thread_id, &turn_id, "sidecar process exited during the turn").await;
                    return;
                }
                _ => {}
            }
        }
        fail_turn(&store, &out, &thread_id, &turn_id, "event stream closed").await;
    });
}

async fn fail_turn(store: &ThreadStore, out: &OutgoingSender, thread_id: &str, turn_id: &str, message: &str) {
    let turn = store
        .finish_turn(thread_id, turn_id, TurnOutcome {
            status: TurnStatus::Failed,
            error: Some(message.to_string()),
            ..Default::default()
        })
        .await;
    // Only report it if this call is what ended the turn.
    if let Some(turn) = turn.filter(|t| t.error.as_deref() == Some(message)) {
        emit_turn_failed(out, thread_id, turn, message).await;
    }
}

fn parse_usage(value: serde_json::Value) -> Option<proto::TokenUsage> {
    let obj = value.as_object()?;
    let input = obj.get("input_tokens").and_then(|v| v.as_u64()).unwrap_or(0);
    let output = obj.get("output_tokens").and_then(|v| v.as_u64()).unwrap_or(0);
    Some(proto::TokenUsage {
        input_tokens: input,
        output_tokens: output,
        cache_read_input_tokens: obj.get("cache_read_input_tokens").and_then(|v| v.as_u64()),
        cache_creation_input_tokens: obj.get("cache_creation_input_tokens").and_then(|v| v.as_u64()),
    })
}
