//! End-to-end tests of the server binary against a mock sidecar
//! (`tests/fixtures/mock_sidecar.mjs`): same IPC frames, no SDK, no model
//! calls. Needs `node` on PATH.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

struct Server {
    child: Child,
    stdin: ChildStdin,
    lines: mpsc::Receiver<Value>,
    next_id: u64,
}

struct Env {
    dir: PathBuf,
}

impl Env {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("cas-test-{name}-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(dir.join("sessions")).unwrap();
        Env { dir }
    }

    fn log(&self) -> Vec<Value> {
        std::fs::read_to_string(self.dir.join("mock.log"))
            .unwrap_or_default()
            .lines()
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect()
    }

    fn creates(&self) -> Vec<Value> {
        self.log()
            .into_iter()
            .filter(|e| e["type"] == "createSession")
            .collect()
    }

    fn start(&self) -> Server {
        let mock = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_sidecar.mjs");
        let mut child = Command::new(env!("CARGO_BIN_EXE_claude-app-server"))
            .env("CLAUDE_APP_SERVER_SIDECAR", &mock)
            .env("CLAUDE_APP_SERVER_SESSIONS_DIR", self.dir.join("sessions"))
            .env("MOCK_LOG", self.dir.join("mock.log"))
            .env("RUST_LOG", "warn")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn server");
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if let Ok(v) = serde_json::from_str::<Value>(&line) {
                    if tx.send(v).is_err() {
                        break;
                    }
                }
            }
        });
        let mut server = Server { child, stdin, lines: rx, next_id: 100 };
        let init = server.request("initialize", json!({ "clientInfo": { "name": "test", "version": "0" } }));
        assert!(init.get("result").is_some(), "initialize failed: {init}");
        server.notify("initialized", json!({}));
        server
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Server {
    fn send(&mut self, v: Value) {
        writeln!(self.stdin, "{v}").unwrap();
        self.stdin.flush().unwrap();
    }

    fn notify(&mut self, method: &str, params: Value) {
        self.send(json!({ "method": method, "params": params }));
    }

    fn send_request(&mut self, method: &str, params: Value) -> u64 {
        self.next_id += 1;
        let id = self.next_id;
        self.send(json!({ "id": id, "method": method, "params": params }));
        id
    }

    /// Next message matching `pred`, skipping others. Panics after 15s.
    fn wait_for(&mut self, what: &str, pred: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.lines.recv_timeout(left) {
                Ok(v) if pred(&v) => return v,
                Ok(_) => continue,
                Err(_) => panic!("timed out waiting for {what}"),
            }
        }
    }

    fn response(&mut self, id: u64) -> Value {
        self.wait_for(&format!("response {id}"), |v| v["id"] == id)
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.send_request(method, params);
        self.response(id)
    }

    fn start_thread(&mut self, params: Value) -> String {
        let r = self.request("thread/start", params);
        r["result"]["thread"]["id"].as_str().expect("thread id").to_string()
    }

    /// Run a turn to completion; returns the `turn/completed` turn.
    fn run_turn(&mut self, thread_id: &str, text: &str) -> Value {
        let id = self.send_request(
            "turn/start",
            json!({ "threadId": thread_id, "input": [{ "type": "text", "text": text }] }),
        );
        let resp = self.response(id);
        assert!(resp.get("result").is_some(), "turn/start failed: {resp}");
        let done = self.wait_for("turn/completed", |v| {
            v["method"] == "turn/completed" && v["params"]["threadId"] == thread_id
        });
        done["params"]["turn"].clone()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn uuid_of(thread_id: &str) -> String {
    thread_id.strip_prefix("thr_").unwrap().to_string()
}

#[test]
fn requests_before_initialize_get_invalid_request() {
    let env = Env::new("preinit");
    let mock = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_sidecar.mjs");
    let mut child = Command::new(env!("CARGO_BIN_EXE_claude-app-server"))
        .env("CLAUDE_APP_SERVER_SIDECAR", &mock)
        .env("CLAUDE_APP_SERVER_SESSIONS_DIR", env.dir.join("sessions"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    writeln!(stdin, "{}", json!({ "id": 1, "method": "config/read" })).unwrap();
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let v: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(v["error"]["code"], -32600, "{v}");
    let _ = child.kill();
    let _ = child.wait();
}

#[test]
fn slow_request_does_not_block_others() {
    let env = Env::new("concurrency");
    let mut s = env.start();
    let exec = s.send_request("command/exec", json!({ "command": ["sleep", "2"] }));
    let read = s.send_request("config/read", json!({}));
    let first = s.wait_for("any response", |v| v["id"] == exec || v["id"] == read);
    assert_eq!(first["id"], read, "config/read waited behind command/exec");
    s.response(exec);
}

#[test]
fn pipelined_requests_run_in_order() {
    let env = Env::new("ordering");
    let mut s = env.start();
    let dir = env.dir.join("pipelined");
    let file = dir.join("f.txt");
    // Sent back to back without waiting: each depends on the one before.
    let mk = s.send_request("fs/createDirectory", json!({ "path": dir }));
    let wr = s.send_request("fs/writeFile", json!({ "path": file, "dataBase64": "aGk=" }));
    let rd = s.send_request("fs/readFile", json!({ "path": file }));
    let exec = s.send_request(
        "command/exec",
        json!({ "command": ["cat"], "processId": "p1", "timeoutMs": 10_000 }),
    );
    let feed = s.send_request(
        "command/exec/write",
        json!({ "processId": "p1", "deltaBase64": "b2s=", "closeStdin": true }),
    );
    let ids = [mk, wr, rd, exec, feed];
    let mut got = std::collections::HashMap::new();
    while got.len() < ids.len() {
        let r = s.wait_for("pipelined responses", |v| ids.iter().any(|id| v["id"] == *id));
        got.insert(r["id"].as_u64().unwrap(), r);
    }
    for id in ids {
        assert!(got[&id].get("result").is_some(), "{}", got[&id]);
    }
    assert_eq!(got[&rd]["result"]["dataBase64"], "aGk=");
    assert_eq!(got[&exec]["result"]["stdout"], "ok");
}

#[test]
fn huge_cursor_does_not_crash_the_server() {
    let env = Env::new("cursor");
    let mut s = env.start();
    let t = s.start_thread(json!({}));
    let r = s.request(
        "thread/turns/list",
        json!({ "threadId": t, "cursor": "18446744073709551615", "limit": 1 }),
    );
    assert!(r.get("result").is_some(), "{r}");
    assert!(s.request("config/read", json!({})).get("result").is_some());
}

#[test]
fn turn_streams_and_completes_with_session_identity() {
    let env = Env::new("identity");
    let mut s = env.start();
    let t = s.start_thread(json!({}));
    let turn = s.run_turn(&t, "hello");
    assert_eq!(turn["status"], "completed", "{turn}");

    let creates = env.creates();
    assert_eq!(creates.len(), 1);
    let opts = &creates[0]["options"];
    assert_eq!(opts["bridgeSessionUuid"], uuid_of(&t));
    assert_eq!(opts["permissionMode"], "bypassPermissions");
    assert!(opts.get("systemPrompt").is_none(), "no systemPrompt -> sidecar preset: {opts}");
    assert!(opts.get("model").is_none(), "no default model forced: {opts}");
}

#[test]
fn approval_bridge_defaults_to_default_permission_mode() {
    let env = Env::new("bridge");
    let mut s = env.start();
    let t = s.start_thread(json!({ "bridgeCanUseTool": true }));
    s.run_turn(&t, "hello");
    assert_eq!(env.creates()[0]["options"]["permissionMode"], "default");

    let t2 = s.start_thread(json!({ "bridgeCanUseTool": true, "permissionMode": "plan" }));
    s.run_turn(&t2, "hello");
    assert_eq!(env.creates()[1]["options"]["permissionMode"], "plan");
}

#[test]
fn crashed_session_fails_the_turn_and_the_next_turn_recovers() {
    let env = Env::new("crash");
    let mut s = env.start();
    let t = s.start_thread(json!({}));
    let id = s.send_request(
        "turn/start",
        json!({ "threadId": t, "input": [{ "type": "text", "text": "crash-session" }] }),
    );
    s.response(id);
    let err = s.wait_for("error notification", |v| v["method"] == "error");
    assert!(
        err["params"]["error"]["message"].as_str().unwrap().contains("simulated CLI crash"),
        "{err}"
    );
    let done = s.wait_for("turn/completed", |v| v["method"] == "turn/completed");
    assert_eq!(done["params"]["turn"]["status"], "failed");

    let turn = s.run_turn(&t, "hello again");
    assert_eq!(turn["status"], "completed", "{turn}");
    assert_eq!(env.creates().len(), 2, "session recreated after crash");
}

#[test]
fn sidecar_exit_fails_the_turn_and_the_sidecar_restarts() {
    let env = Env::new("exit");
    let mut s = env.start();
    let t = s.start_thread(json!({}));
    let turn = s.run_turn(&t, "exit-process");
    assert_eq!(turn["status"], "failed", "{turn}");
    assert!(turn["error"].as_str().unwrap().contains("sidecar process exited"), "{turn}");

    let turn = s.run_turn(&t, "after restart");
    assert_eq!(turn["status"], "completed", "{turn}");
}

#[test]
fn second_turn_while_active_is_rejected() {
    let env = Env::new("active");
    let mut s = env.start();
    let t = s.start_thread(json!({}));
    let first = s.send_request(
        "turn/start",
        json!({ "threadId": t, "input": [{ "type": "text", "text": "slow" }] }),
    );
    s.response(first);
    let second = s.request(
        "turn/start",
        json!({ "threadId": t, "input": [{ "type": "text", "text": "x" }] }),
    );
    assert_eq!(second["error"]["code"], -32600, "{second}");
    s.wait_for("turn/completed", |v| v["method"] == "turn/completed");
}

#[test]
fn restart_and_resume_reopens_the_same_sdk_session_with_options() {
    let env = Env::new("restart");
    let t = {
        let mut s = env.start();
        let t = s.start_thread(json!({ "permissionMode": "plan", "allowedTools": ["Read"] }));
        s.run_turn(&t, "remember this");
        t
    };
    let mut s = env.start();
    let r = s.request("thread/resume", json!({ "threadId": t }));
    assert!(r.get("result").is_some(), "{r}");
    s.run_turn(&t, "what did I say");
    let creates = env.creates();
    assert_eq!(creates.len(), 2);
    let opts = &creates[1]["options"];
    assert_eq!(opts["bridgeSessionUuid"], uuid_of(&t));
    // Thread restrictions survive the restart (they used to fall back to
    // bypassPermissions with no tool limits).
    assert_eq!(opts["permissionMode"], "plan");
    assert_eq!(opts["allowedTools"], json!(["Read"]));
}

#[test]
fn fork_opens_from_the_source_session() {
    let env = Env::new("fork");
    let mut s = env.start();
    let src = s.start_thread(json!({ "permissionMode": "plan" }));
    s.run_turn(&src, "hello");
    let r = s.request("thread/fork", json!({ "threadId": src }));
    let fork = r["result"]["thread"]["id"].as_str().unwrap().to_string();
    s.run_turn(&fork, "in the fork");
    let opts = &env.creates()[1]["options"];
    assert_eq!(opts["bridgeSessionUuid"], uuid_of(&fork));
    assert_eq!(opts["bridgeForkFromUuid"], uuid_of(&src));
    assert_eq!(opts["permissionMode"], "plan");
}

#[test]
fn rollback_resumes_at_the_last_kept_turn() {
    let env = Env::new("rollback");
    let mut s = env.start();
    let t = s.start_thread(json!({}));
    s.run_turn(&t, "one");
    s.run_turn(&t, "two");
    let first_last_uuid = env
        .log()
        .into_iter()
        .find(|e| e["type"] == "turnCompleted")
        .unwrap()["lastMessageUuid"]
        .clone();
    let r = s.request("thread/rollback", json!({ "threadId": t, "turns": 1 }));
    assert_eq!(r["result"]["thread"]["turns"].as_array().unwrap().len(), 1, "{r}");
    s.run_turn(&t, "three");
    let creates = env.creates();
    assert_eq!(creates.len(), 2, "session recreated after rollback");
    assert_eq!(creates[1]["options"]["bridgeResumeAtUuid"], first_last_uuid);
}
