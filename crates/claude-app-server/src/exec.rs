//! `command/exec` endpoints. Spawn a child process, capture stdout/stderr,
//! return when it exits.
//!
//! Codex parity (subset):
//! - `command/exec` — buffered: returns final stdout/stderr/exitCode.
//! - `command/exec` with `processId` + `streamStdoutStderr: true` — streams
//!   bytes as `command/exec/outputDelta` notifications, then returns the
//!   full result when the process exits.
//! - `command/exec/write` — write base64 stdin to a running streaming process,
//!   or close stdin.
//! - `command/exec/terminate` — kill a running streaming process by id.
//!
//! Stdin is only piped when the request carries a `processId` (so it can be
//! fed via `command/exec/write`); otherwise the child gets `/dev/null` and
//! sees EOF immediately.
//!
//! On unix the child runs in its own process group. Timeout, terminate and
//! cancellation kill the whole group, so backgrounded grandchildren don't
//! outlive the request. After the leader exits, stdout/stderr are drained
//! for at most [`DRAIN_GRACE`]: a daemonized grandchild that keeps the pipes
//! open cannot wedge the response.
//!
//! No sandboxing. Mirrors codex `externalSandbox` mode where the host is
//! responsible for restricting the process. Use this only for trusted local
//! UIs.

use crate::outgoing::OutgoingSender;
use base64::{engine::general_purpose, Engine};
use claude_app_server_protocol as proto;
use proto::{
    CommandExecOutputDeltaEvent, CommandExecParams, CommandExecResult, CommandExecTerminateParams,
    CommandExecWriteParams,
};
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use thiserror::Error;
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, watch, Notify};

const DEFAULT_OUTPUT_CAP: usize = 1024 * 1024;
const DEFAULT_TIMEOUT_MS: u64 = 60_000;
/// How long to keep reading stdout/stderr after the direct child exits.
/// Bounds the wait when a backgrounded grandchild inherited the pipes.
pub const DRAIN_GRACE: Duration = Duration::from_millis(750);

#[derive(Debug, Error)]
pub enum ExecError {
    #[error("empty command")]
    EmptyCommand,
    #[error("incompatible options: {0}")]
    BadOptions(String),
    #[error("no such process: {0}")]
    NoSuchProcess(String),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("base64 decode: {0}")]
    Base64(#[from] base64::DecodeError),
}

impl ExecError {
    pub fn error_code(&self) -> i64 {
        match self {
            ExecError::EmptyCommand | ExecError::BadOptions(_) | ExecError::NoSuchProcess(_)
            | ExecError::Base64(_) => proto::INVALID_PARAMS,
            ExecError::Io(_) => proto::INTERNAL_ERROR,
        }
    }
}

struct RunningProcess {
    /// Distinguishes this run from a later one reusing the same `processId`,
    /// so a finished run only removes its own entry.
    token: u64,
    /// The only long-lived sender: when the entry is removed the stdin pump
    /// sees the channel close and drops the child's stdin.
    stdin_tx: mpsc::Sender<StdinCommand>,
    kill_signal: Arc<Notify>,
}

enum StdinCommand {
    Write(Vec<u8>),
    Close,
}

type ProcessMap = Arc<Mutex<HashMap<String, RunningProcess>>>;

fn lock_map(map: &ProcessMap) -> MutexGuard<'_, HashMap<String, RunningProcess>> {
    map.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Removes a run's registry entry when the run finishes or is cancelled.
struct Registration {
    map: ProcessMap,
    process_id: String,
    token: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut guard = lock_map(&self.map);
        if guard.get(&self.process_id).map(|p| p.token) == Some(self.token) {
            guard.remove(&self.process_id);
        }
    }
}

/// Kills the child's process group if the run is dropped before the leader
/// was reaped (e.g. the request future is cancelled). `kill_on_drop` alone
/// only reaches the direct child.
struct GroupKillGuard {
    pgid: Option<u32>,
    armed: bool,
}

impl Drop for GroupKillGuard {
    fn drop(&mut self) {
        if self.armed {
            kill_process_group(self.pgid);
        }
    }
}

/// SIGKILL every process in the group led by `pgid`. Never signals pgid 0/1
/// (0 would hit our own group).
#[cfg(unix)]
fn kill_process_group(pgid: Option<u32>) {
    let Some(pgid) = pgid.and_then(|p| libc::pid_t::try_from(p).ok()) else {
        return;
    };
    if pgid > 1 {
        // SAFETY: plain syscall; no memory is shared with the callee.
        unsafe {
            libc::killpg(pgid, libc::SIGKILL);
        }
    }
}

#[cfg(not(unix))]
fn kill_process_group(_pgid: Option<u32>) {}

#[derive(Default, Clone)]
pub struct ExecRegistry {
    inner: ProcessMap,
    next_token: Arc<AtomicU64>,
}

impl ExecRegistry {
    pub fn new() -> Self { Self::default() }

    /// Write stdin bytes, close stdin, or both (bytes first, then close —
    /// codex semantics). Never holds the registry lock across an await.
    pub async fn write(&self, params: CommandExecWriteParams) -> Result<(), ExecError> {
        let stdin_tx = {
            let guard = lock_map(&self.inner);
            guard
                .get(&params.process_id)
                .ok_or_else(|| ExecError::NoSuchProcess(params.process_id.clone()))?
                .stdin_tx
                .clone()
        };
        let bytes = match &params.data_base64 {
            Some(b64) => Some(general_purpose::STANDARD.decode(b64.as_bytes())?),
            None if params.close_stdin => None,
            None => {
                return Err(ExecError::BadOptions(
                    "dataBase64 (or deltaBase64) or closeStdin required".into(),
                ))
            }
        };
        if let Some(bytes) = bytes {
            stdin_tx.send(StdinCommand::Write(bytes)).await.map_err(|_| {
                ExecError::BadOptions(format!("stdin of process {} is closed", params.process_id))
            })?;
        }
        if params.close_stdin {
            let _ = stdin_tx.send(StdinCommand::Close).await;
        }
        Ok(())
    }

    pub async fn terminate(
        &self,
        params: CommandExecTerminateParams,
    ) -> Result<(), ExecError> {
        let guard = lock_map(&self.inner);
        let proc = guard
            .get(&params.process_id)
            .ok_or_else(|| ExecError::NoSuchProcess(params.process_id.clone()))?;
        // `notify_one` stores a permit if the run isn't parked on
        // `notified()` yet, so an early terminate is never lost.
        proc.kill_signal.notify_one();
        Ok(())
    }

    /// Reserve `process_id` (rejecting a duplicate active id) and return the
    /// handles the run needs. The entry is removed when the returned
    /// `Registration` drops.
    fn register(
        &self,
        process_id: &str,
    ) -> Result<(Registration, mpsc::Receiver<StdinCommand>, Arc<Notify>), ExecError> {
        let (stdin_tx, stdin_rx) = mpsc::channel::<StdinCommand>(16);
        let kill_signal = Arc::new(Notify::new());
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        let mut guard = lock_map(&self.inner);
        if guard.contains_key(process_id) {
            return Err(ExecError::BadOptions(format!(
                "processId already in use by a running command: {process_id}"
            )));
        }
        guard.insert(
            process_id.to_string(),
            RunningProcess { token, stdin_tx, kill_signal: kill_signal.clone() },
        );
        drop(guard);
        let registration = Registration {
            map: self.inner.clone(),
            process_id: process_id.to_string(),
            token,
        };
        Ok((registration, stdin_rx, kill_signal))
    }

    /// Spawn the command and wait for its result.
    pub async fn run(
        &self,
        params: CommandExecParams,
        out: OutgoingSender,
    ) -> Result<CommandExecResult, ExecError> {
        self.start(params, out)?.await
    }

    /// Validate, register the `processId` and spawn the child synchronously,
    /// returning a future that waits for the result. Once `start` returns,
    /// `write`/`terminate` for that id work even if the returned future
    /// hasn't been polled yet — so a dispatcher that runs requests as
    /// separate tasks should call `start` inline and spawn only the future.
    /// Must be called within a tokio runtime.
    pub fn start(
        &self,
        params: CommandExecParams,
        out: OutgoingSender,
    ) -> Result<
        impl std::future::Future<Output = Result<CommandExecResult, ExecError>> + Send + 'static,
        ExecError,
    > {
        if params.command.is_empty() {
            return Err(ExecError::EmptyCommand);
        }
        if params.disable_output_cap && params.output_bytes_cap.is_some() {
            return Err(ExecError::BadOptions(
                "disable_output_cap conflicts with output_bytes_cap".into(),
            ));
        }
        if params.disable_timeout && params.timeout_ms.is_some() {
            return Err(ExecError::BadOptions(
                "disable_timeout conflicts with timeout_ms".into(),
            ));
        }

        let cap = if params.disable_output_cap {
            usize::MAX
        } else {
            params.output_bytes_cap.unwrap_or(DEFAULT_OUTPUT_CAP)
        };
        let timeout = if params.disable_timeout {
            None
        } else {
            Some(Duration::from_millis(
                params.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS),
            ))
        };

        // Only a request with a `processId` can be fed via
        // `command/exec/write`, and `streamStdin: false` opts out; everything
        // else gets EOF on stdin.
        let process_id = params.process_id.clone();
        let stdin_open = match params.stream_stdin {
            Some(true) if process_id.is_none() => {
                return Err(ExecError::BadOptions("streamStdin requires processId".into()));
            }
            Some(open) => open,
            None => process_id.is_some(),
        };
        let registered = match &process_id {
            Some(pid) => Some(self.register(pid)?),
            None => None,
        };
        let (registration, stdin_rx, kill_signal) = match registered {
            Some((reg, rx, kill)) => (Some(reg), stdin_open.then_some(rx), kill),
            None => (None, None, Arc::new(Notify::new())),
        };

        let mut cmd = Command::new(&params.command[0]);
        cmd.args(&params.command[1..])
            .stdin(if stdin_rx.is_some() { Stdio::piped() } else { Stdio::null() })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);
        if let Some(cwd) = &params.cwd {
            cmd.current_dir(cwd);
        }
        for (k, v) in &params.env {
            match v {
                Some(v) => cmd.env(k, v),
                None => cmd.env_remove(k),
            };
        }
        let mut child = cmd.spawn()?;
        // With `process_group(0)` the leader's pid is the group id.
        let pgid = child.id();
        let group_guard = GroupKillGuard { pgid, armed: true };

        let stdin = child.stdin.take();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();

        // stdin pump: ends on Close, on a write error, or when the registry
        // entry (the only sender) is removed.
        if let (Some(mut stdin), Some(mut stdin_rx)) = (stdin, stdin_rx) {
            tokio::spawn(async move {
                while let Some(cmd) = stdin_rx.recv().await {
                    match cmd {
                        StdinCommand::Write(bytes) => {
                            if stdin.write_all(&bytes).await.is_err() {
                                break;
                            }
                            let _ = stdin.flush().await;
                        }
                        StdinCommand::Close => break,
                    }
                }
                drop(stdin);
            });
        }

        let (stop_drain_tx, stop_drain_rx) = watch::channel(false);
        let stdout_handle = capture_stream(
            "stdout",
            stdout,
            cap,
            params.stream_stdout_stderr,
            process_id.clone(),
            out.clone(),
            stop_drain_rx.clone(),
        );
        let stderr_handle = capture_stream(
            "stderr",
            stderr,
            cap,
            params.stream_stdout_stderr,
            process_id.clone(),
            out.clone(),
            stop_drain_rx,
        );

        Ok(async move {
            // Move the guards in whole: with edition-2021 disjoint captures,
            // `group_guard.armed = false` alone would capture just the bool
            // and drop (fire) the guard when `start` returns.
            let mut group_guard = group_guard;
            let registration = registration;
            let outcome = run_to_completion(&mut child, pgid, timeout, kill_signal).await;
            // Leader reaped; don't signal a group id that may be recycled later.
            group_guard.armed = false;

            // Bounded drain: a grandchild that inherited stdout/stderr (e.g. a
            // daemon started with `&`) must not hold the response hostage.
            let drain_timer = tokio::spawn(async move {
                tokio::time::sleep(DRAIN_GRACE).await;
                let _ = stop_drain_tx.send(true);
            });
            let stdout_bytes = stdout_handle.await.unwrap_or_default();
            let stderr_bytes = stderr_handle.await.unwrap_or_default();
            drain_timer.abort();

            // Unregister: the entry is removed and the stdin pump's channel
            // closes. (Also happens if this future is dropped early.)
            drop(registration);

            let (exit_code, timed_out) = match outcome {
                Outcome::Exited(code) => (code, false),
                Outcome::TimedOut => (-1, true),
                Outcome::Killed => (-1, false),
            };
            Ok(CommandExecResult {
                exit_code,
                stdout: String::from_utf8_lossy(&stdout_bytes).into_owned(),
                stderr: String::from_utf8_lossy(&stderr_bytes).into_owned(),
                timed_out,
            })
        })
    }
}

/// Read `reader` to EOF (or until `stop` flips to true / its sender drops),
/// optionally streaming each chunk as `command/exec/outputDelta`, and return
/// up to `cap` collected bytes.
fn capture_stream<R: tokio::io::AsyncRead + Unpin + Send + 'static>(
    stream_name: &'static str,
    reader: Option<R>,
    cap: usize,
    stream_to_client: bool,
    process_id: Option<String>,
    out: OutgoingSender,
    mut stop: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<Vec<u8>> {
    tokio::spawn(async move {
        let mut collected = Vec::new();
        let Some(mut r) = reader else { return collected };
        use tokio::io::AsyncReadExt;
        let mut buf = vec![0u8; 8 * 1024];
        loop {
            let n = tokio::select! {
                res = r.read(&mut buf) => match res {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                },
                _ = stop.wait_for(|stopped| *stopped) => break,
            };
            let chunk = &buf[..n];
            if stream_to_client {
                if let Some(pid) = &process_id {
                    let event = CommandExecOutputDeltaEvent {
                        process_id: pid.clone(),
                        stream: stream_name.into(),
                        delta_base64: general_purpose::STANDARD.encode(chunk),
                    };
                    out.notify(proto::notification::COMMAND_EXEC_OUTPUT_DELTA, &event)
                        .await;
                }
            }
            if collected.len() < cap {
                let room = cap.saturating_sub(collected.len());
                collected.extend_from_slice(&chunk[..n.min(room)]);
            }
        }
        collected
    })
}

enum Outcome {
    Exited(i32),
    TimedOut,
    Killed,
}

/// Wait for the leader to exit, the timeout to fire, or a terminate request.
/// On timeout/terminate the whole process group is killed before reaping.
async fn run_to_completion(
    child: &mut Child,
    pgid: Option<u32>,
    timeout: Option<Duration>,
    kill_signal: Arc<Notify>,
) -> Outcome {
    let timeout_fut: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
        if let Some(d) = timeout {
            Box::pin(tokio::time::sleep(d))
        } else {
            Box::pin(std::future::pending::<()>())
        };
    let timed_out = tokio::select! {
        wait = child.wait() => {
            return match wait {
                Ok(status) => Outcome::Exited(status.code().unwrap_or(-1)),
                Err(_) => Outcome::Killed,
            };
        }
        _ = timeout_fut => true,
        _ = kill_signal.notified() => false,
    };
    kill_process_group(pgid);
    let _ = child.start_kill();
    let _ = child.wait().await;
    if timed_out { Outcome::TimedOut } else { Outcome::Killed }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use proto::JsonRpcMessage;
    use std::time::{Duration, Instant};
    use tokio::sync::mpsc;

    fn test_out() -> (OutgoingSender, mpsc::Receiver<JsonRpcMessage>) {
        let (tx, rx) = mpsc::channel(1024);
        (OutgoingSender::new(tx), rx)
    }

    fn params(v: serde_json::Value) -> CommandExecParams {
        serde_json::from_value(v).expect("valid CommandExecParams")
    }

    /// Run `fut`, failing the test if it doesn't complete within `limit`.
    async fn within<F: std::future::Future>(limit: Duration, fut: F) -> F::Output {
        tokio::time::timeout(limit, fut)
            .await
            .unwrap_or_else(|_| panic!("did not complete within {limit:?}"))
    }

    #[tokio::test]
    async fn buffered_cat_gets_stdin_eof() {
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({ "command": ["cat"], "timeoutMs": 10_000 }));
        let r = within(Duration::from_secs(3), reg.run(p, out)).await.unwrap();
        assert_eq!(r.exit_code, 0);
        assert!(!r.timed_out);
        assert_eq!(r.stdout, "");
    }

    #[tokio::test]
    async fn stream_stdin_false_gives_eof_even_with_process_id() {
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({
            "command": ["cat"],
            "processId": "no-stdin",
            "streamStdin": false,
            "timeoutMs": 10_000,
        }));
        let r = within(Duration::from_secs(3), reg.run(p, out)).await.unwrap();
        assert_eq!(r.exit_code, 0);
        assert!(!r.timed_out);
    }

    #[tokio::test]
    async fn stream_stdin_requires_process_id() {
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({ "command": ["cat"], "streamStdin": true }));
        assert!(matches!(reg.run(p, out).await, Err(ExecError::BadOptions(_))));
    }

    #[tokio::test]
    async fn background_grandchild_does_not_wedge_response() {
        // The shell exits immediately; the backgrounded `sleep` inherits
        // stdout and would hold the pipe open for 6s (longer than the test deadline).
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({
            "command": ["sh", "-c", "sleep 6 & echo hi"],
            "timeoutMs": 1000,
        }));
        let started = Instant::now();
        let r = within(Duration::from_secs(4), reg.run(p, out)).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(3), "took {:?}", started.elapsed());
        assert_eq!(r.exit_code, 0);
        assert!(!r.timed_out);
        assert_eq!(r.stdout.trim(), "hi");
    }

    #[tokio::test]
    async fn daemonized_grandchild_with_disabled_timeout_returns() {
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({
            "command": ["sh", "-c", "sleep 6 & echo started"],
            "disableTimeout": true,
        }));
        let r = within(Duration::from_secs(4), reg.run(p, out)).await.unwrap();
        assert_eq!(r.exit_code, 0);
        assert_eq!(r.stdout.trim(), "started");
    }

    fn process_alive(pid: libc::pid_t) -> bool {
        // SAFETY: signal 0 only checks for existence.
        unsafe { libc::kill(pid, 0) == 0 }
    }

    /// Poll until `pid` is gone (the orphan is reaped by init) or 2s pass.
    async fn wait_until_dead(pid: libc::pid_t) -> bool {
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if !process_alive(pid) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        !process_alive(pid)
    }

    fn grandchild_pid(stdout: &str) -> libc::pid_t {
        stdout.trim().lines().last().unwrap().trim().parse().expect("pid line")
    }

    #[tokio::test]
    async fn timeout_kills_whole_process_group() {
        // The leader outlives the deadline and has a grandchild holding the
        // pipes; both must die so we answer promptly with timedOut: true.
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({
            "command": ["sh", "-c", "sleep 30 & echo $!; wait"],
            "timeoutMs": 1000,
        }));
        let started = Instant::now();
        let r = within(Duration::from_secs(5), reg.run(p, out)).await.unwrap();
        let elapsed = started.elapsed();
        assert!(r.timed_out, "expected timedOut: true, got {r:?}");
        assert!(elapsed >= Duration::from_millis(900), "returned early: {elapsed:?}");
        assert!(elapsed < Duration::from_secs(3), "took {elapsed:?}");
        let pid = grandchild_pid(&r.stdout);
        assert!(wait_until_dead(pid).await, "grandchild {pid} survived the timeout");
    }

    #[tokio::test]
    async fn terminate_in_flight_process() {
        let (out, mut rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({
            "command": ["sh", "-c", "sleep 30 & echo $!; wait"],
            "processId": "term-1",
            "streamStdoutStderr": true,
            "timeoutMs": 20_000,
        }));
        let reg2 = reg.clone();
        let started = Instant::now();
        let run = tokio::spawn(async move { reg2.run(p, out).await });

        // Wait for the streamed pid line so the grandchild surely exists.
        let streamed = within(Duration::from_secs(5), async {
            let mut text = String::new();
            while let Some(msg) = rx.recv().await {
                if let JsonRpcMessage::Notification(n) = msg {
                    if n.method == proto::notification::COMMAND_EXEC_OUTPUT_DELTA {
                        let b64 = n.params.unwrap()["deltaBase64"].as_str().unwrap().to_owned();
                        let bytes = general_purpose::STANDARD.decode(b64).unwrap();
                        text.push_str(&String::from_utf8_lossy(&bytes));
                        if text.ends_with('\n') {
                            return text;
                        }
                    }
                }
            }
            panic!("outgoing channel closed before pid delta");
        })
        .await;
        let pid = grandchild_pid(&streamed);
        assert!(process_alive(pid));
        // Keep draining so the stream readers never block on a full channel.
        tokio::spawn(async move { while rx.recv().await.is_some() {} });

        reg.terminate(CommandExecTerminateParams { process_id: "term-1".into() })
            .await
            .expect("terminate in-flight process");
        let r = within(Duration::from_secs(4), run).await.unwrap().unwrap();
        assert!(!r.timed_out);
        assert_eq!(r.exit_code, -1);
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(wait_until_dead(pid).await, "grandchild {pid} survived terminate");

        // Entry is gone once the process exits.
        let again = reg
            .terminate(CommandExecTerminateParams { process_id: "term-1".into() })
            .await;
        assert!(matches!(again, Err(ExecError::NoSuchProcess(_))));
    }

    #[tokio::test]
    async fn write_with_data_and_close_stdin_writes_then_closes() {
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({
            "command": ["cat"],
            "processId": "cat-1",
            "timeoutMs": 10_000,
        }));
        let reg2 = reg.clone();
        let run = tokio::spawn(async move { reg2.run(p, out).await });

        let write: CommandExecWriteParams = serde_json::from_value(serde_json::json!({
            "processId": "cat-1",
            "dataBase64": "aGVsbG8=",
            "closeStdin": true,
        }))
        .unwrap();
        within(Duration::from_secs(3), async {
            loop {
                match reg.write(write.clone()).await {
                    Err(ExecError::NoSuchProcess(_)) => {
                        tokio::time::sleep(Duration::from_millis(10)).await
                    }
                    other => break other,
                }
            }
        })
        .await
        .expect("write");
        let r = within(Duration::from_secs(3), run).await.unwrap().unwrap();
        assert_eq!(r.exit_code, 0);
        assert_eq!(r.stdout, "hello");
    }

    #[tokio::test]
    async fn env_null_unsets_inherited_var() {
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({
            "command": ["/bin/sh", "-c", "echo \"${HOME-unset}:$CAS_EXEC_TEST\""],
            "env": { "HOME": null, "CAS_EXEC_TEST": "set" },
            "timeoutMs": 5000,
        }));
        let r = within(Duration::from_secs(5), reg.run(p, out)).await.unwrap();
        assert_eq!(r.stdout.trim(), "unset:set");
    }

    #[test]
    fn env_null_map_is_accepted() {
        let p = params(serde_json::json!({ "command": ["true"], "env": null }));
        assert!(p.env.is_empty());
        let p = params(serde_json::json!({ "command": ["true"], "env": { "A": "1" } }));
        assert_eq!(p.env.get("A"), Some(&Some("1".to_string())));
    }

    #[tokio::test]
    async fn write_accepts_codex_delta_base64() {
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({
            "command": ["cat"],
            "processId": "cat-delta",
            "timeoutMs": 10_000,
        }));
        let reg2 = reg.clone();
        let run = tokio::spawn(async move { reg2.run(p, out).await });

        let write: CommandExecWriteParams = serde_json::from_value(serde_json::json!({
            "processId": "cat-delta",
            "deltaBase64": "Y29kZXg=",
        }))
        .expect("codex deltaBase64 accepted");
        assert_eq!(write.data_base64.as_deref(), Some("Y29kZXg="));
        within(Duration::from_secs(3), async {
            loop {
                match reg.write(write.clone()).await {
                    Err(ExecError::NoSuchProcess(_)) => {
                        tokio::time::sleep(Duration::from_millis(10)).await
                    }
                    other => break other,
                }
            }
        })
        .await
        .expect("write");
        reg.write(CommandExecWriteParams {
            process_id: "cat-delta".into(),
            data_base64: None,
            close_stdin: true,
        })
        .await
        .expect("close stdin");
        let r = within(Duration::from_secs(3), run).await.unwrap().unwrap();
        assert_eq!(r.stdout, "codex");
    }

    #[tokio::test]
    async fn terminate_before_run_waits_is_not_lost() {
        // A terminate that lands between registration and the run parking on
        // `notified()` must still be observed.
        let reg = ExecRegistry::new();
        let (_registration, _stdin_rx, kill_signal) = reg.register("early").unwrap();
        reg.terminate(CommandExecTerminateParams { process_id: "early".into() })
            .await
            .unwrap();
        within(Duration::from_secs(1), kill_signal.notified()).await;
    }

    #[tokio::test]
    async fn duplicate_active_process_id_is_rejected() {
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let (registration, _stdin_rx, _kill) = reg.register("dup").unwrap();
        let p = params(serde_json::json!({ "command": ["true"], "processId": "dup" }));
        let err = reg.run(p.clone(), out.clone()).await.unwrap_err();
        assert!(matches!(err, ExecError::BadOptions(_)), "{err:?}");
        // Once the first run is gone the id is free again.
        drop(registration);
        let r = within(Duration::from_secs(3), reg.run(p, out)).await.unwrap();
        assert_eq!(r.exit_code, 0);
    }

    #[tokio::test]
    async fn write_right_after_start_needs_no_retry() {
        // `start` registers synchronously, so a pipelined write can't race
        // the spawn even before the result future is polled.
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({
            "command": ["cat"],
            "processId": "pipelined",
            "timeoutMs": 10_000,
        }));
        let fut = reg.start(p, out).expect("start");
        reg.write(CommandExecWriteParams {
            process_id: "pipelined".into(),
            data_base64: Some("aGk=".into()),
            close_stdin: true,
        })
        .await
        .expect("write immediately after start");
        let r = within(Duration::from_secs(3), tokio::spawn(fut)).await.unwrap().unwrap();
        assert_eq!(r.stdout, "hi");
    }

    #[tokio::test]
    async fn terminate_right_after_start_is_honoured() {
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({
            "command": ["sleep", "30"],
            "processId": "early-term",
        }));
        let fut = reg.start(p, out).expect("start");
        reg.terminate(CommandExecTerminateParams { process_id: "early-term".into() })
            .await
            .expect("terminate immediately after start");
        let r = within(Duration::from_secs(3), fut).await.unwrap();
        assert_eq!(r.exit_code, -1);
        assert!(!r.timed_out);
    }

    #[tokio::test]
    async fn cancelled_run_unregisters() {
        let (out, _rx) = test_out();
        let reg = ExecRegistry::new();
        let p = params(serde_json::json!({
            "command": ["sleep", "30"],
            "processId": "cancel-me",
        }));
        let reg2 = reg.clone();
        let run = tokio::spawn(async move { reg2.run(p, out).await });
        within(Duration::from_secs(3), async {
            while !lock_map(&reg.inner).contains_key("cancel-me") {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        run.abort();
        let _ = run.await;
        assert!(!lock_map(&reg.inner).contains_key("cancel-me"));
    }
}
