//! Which threads currently have a live sidecar (SDK) session.
//!
//! One registry is shared by every connection (stdio, or each WebSocket
//! client), because sidecar sessions are process-global. A single
//! lifecycle listener keeps it in sync with the sidecar: a session that
//! ends on its own (CLI crash, SDK error, abort) or a sidecar restart
//! removes the entry, so the next turn recreates the session — resuming
//! its SDK transcript — instead of failing with "no such session" forever.

use crate::sidecar::{SidecarClient, SidecarEvent};
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{info, warn};

#[derive(Default)]
pub struct SessionRegistry {
    live: Mutex<HashSet<String>>,
    /// Serializes creation so concurrent requests for one thread cannot
    /// create two sessions. Creation is a quick sidecar round trip.
    create: Mutex<()>,
}

impl SessionRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub async fn is_live(&self, thread_id: &str) -> bool {
        self.live.lock().await.contains(thread_id)
    }

    /// Any live session, for SDK queries that are global (model list,
    /// account info) but need a session handle.
    pub async fn any_live(&self) -> Option<String> {
        let live = self.live.lock().await;
        let mut ids: Vec<&String> = live.iter().collect();
        ids.sort();
        ids.first().map(|s| s.to_string())
    }

    /// Forget a session. Returns whether it was live.
    pub async fn remove(&self, thread_id: &str) -> bool {
        self.live.lock().await.remove(thread_id)
    }

    pub async fn clear(&self) {
        self.live.lock().await.clear();
    }

    /// Create the session with `create` unless it is already live.
    /// Returns `Ok(true)` when a session was created.
    pub async fn ensure<F, Fut>(&self, thread_id: &str, create: F) -> anyhow::Result<bool>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<()>>,
    {
        let _guard = self.create.lock().await;
        if self.is_live(thread_id).await {
            return Ok(false);
        }
        create().await?;
        self.live.lock().await.insert(thread_id.to_string());
        Ok(true)
    }

    /// Close a live session in the sidecar (best effort) and forget it.
    pub async fn close(&self, sidecar: &SidecarClient, thread_id: &str) -> bool {
        let _guard = self.create.lock().await;
        if !self.remove(thread_id).await {
            return false;
        }
        if let Err(e) = sidecar.close_session(thread_id).await {
            warn!("close_session {thread_id} failed: {e}");
        }
        true
    }
}

/// Keep `registry` in sync with sessions that end without being asked to.
pub fn spawn_lifecycle_listener(registry: Arc<SessionRegistry>, sidecar: &SidecarClient) {
    let mut events = sidecar.subscribe();
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            match event {
                SidecarEvent::SessionClosed { session_id, reason, superseded } => {
                    if superseded {
                        continue;
                    }
                    if registry.remove(&session_id).await {
                        match reason {
                            Some(r) => warn!("session {session_id} ended: {r}"),
                            None => info!("session {session_id} ended"),
                        }
                    }
                }
                SidecarEvent::SidecarExited => registry.clear().await,
                _ => {}
            }
        }
    });
}
