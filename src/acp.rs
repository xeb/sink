//! Agent Client Protocol (ACP) stdio client and session supervisor.
//!
//! Talks directly to `agy acp` (or any ACP v1 stdio agent) using newline-delimited
//! JSON-RPC 2.0 over stdin/stdout pipes, replacing tmux keystroke injection and
//! scrollback scraping.

use crate::config::AcpConfigSection;
use crate::db::{Database, Message};
use crate::error::{Result, SinkError};
use base64::Engine;
use chrono::{Local, TimeZone, Utc};
use regex::Regex;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{oneshot, Mutex, RwLock as AsyncRwLock};
use tracing::{debug, error, info, warn};

const MAX_INLINE_IMAGE_BYTES: u64 = 15 * 1024 * 1024;
const INIT_TIMEOUT_SECS: u64 = 45;
const CONTROL_TIMEOUT_SECS: u64 = 45;
const COMPACT_TIMEOUT_SECS: u64 = 180;
const MAX_RECENT_TOOLS: usize = 8;
const MAX_CONTEXT_MESSAGES: usize = 6;
const MAX_CONTEXT_MSG_CHARS: usize = 600;

/// Appended to the ACP session system prompt via `_meta.antigravity.systemPrompt.append`.
/// Keeps `~/p/master/CLAUDE.md` untouched for Alexa/Index/Intern tmux bridges while
/// letting `sink` run cleanly over structured ACP turns.
const SINK_SYSTEM_PROMPT: &str = "\
[SINK IMESSAGE CHANNEL — ACP]\n\
You are serving incoming iMessages through the `sink` daemon over ACP (not tmux).\n\
- Each user turn starts with bracketed metadata tokens (`[from=...]`, optional `[name=...]`, \
`[chat=...]`, optional `[attachment=...]`, optional `[link=...]`), followed by optional \
`[Recent messages in this chat]` (which includes automated reminders/cron prompts sent outside \
this session) and `[Current message]`.\n\
- Always check `[Recent messages in this chat]` first so replies to automated reminders, \
scheduled prompts/questions, or prior messages are recognized and handled with full context \
using the matching capture/logging workflows in `CLAUDE.md` / `GEMINI.md`.\n\
- Resolve `[from=...]` against `contacts.toml` (when present) and follow all workspace rules \
and authorization policies in `CLAUDE.md` / `GEMINI.md`.\n\
- Strip metadata tokens before interpreting and NEVER echo them back.\n\
- Reply directly with your final iMessage text. Do NOT wrap replies in `[REPLY-...]` tags.\n\
- Do NOT emit narration or status updates before calling tools; run all needed tools first and \
output only the final reply text after tools finish.\n\
- NEVER call `ask_question` (there is no interactive form UI over iMessage); ask clarifying \
questions in plain text instead.\n\
- Keep replies iMessage-friendly: short prose, bare bullets, plain URLs (never markdown links \
or bold around URLs, no markdown tables or `##` headers).\n\
- Do NOT use tools to send your reply back to the sender — `sink` delivers your final text \
automatically (unless workspace rules explicitly require an out-of-band alert or the user \
explicitly asks to message someone else).";

#[derive(Debug, Clone, Serialize)]
pub struct ToolActivity {
    pub id: String,
    pub name: String,
    pub title: Option<String>,
    pub status: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ActiveTurnStatus {
    pub chat_guid: String,
    pub sender: String,
    pub sender_name: Option<String>,
    pub preview: String,
    pub started_at_ms: i64,
    pub current_tool: Option<String>,
    pub thinking: bool,
    pub tool_calls_count: u32,
    pub recent_tools: Vec<ToolActivity>,
    pub progress_notice_sent: bool,
    pub cancel_requested: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct LiveStatus {
    pub backend: String,
    pub connected: bool,
    pub pid: Option<u32>,
    pub agent_name: Option<String>,
    pub agent_version: Option<String>,
    pub configured_model: Option<String>,
    pub active_model: Option<String>,
    pub session_mode: String,
    pub session_id: Option<String>,
    pub context_used: Option<u64>,
    pub context_size: Option<u64>,
    pub state: String,
    pub active_turn: Option<ActiveTurnStatus>,
    pub last_error: Option<String>,
    pub turns_completed: u64,
    pub restarts: u64,
    pub started_at_ms: i64,
}

impl LiveStatus {
    pub fn new(backend: &str, configured_model: Option<String>, session_mode: &str) -> Self {
        Self {
            backend: backend.to_string(),
            connected: backend != "acp",
            pid: None,
            agent_name: None,
            agent_version: None,
            configured_model,
            active_model: None,
            session_mode: session_mode.to_string(),
            session_id: None,
            context_used: None,
            context_size: None,
            state: if backend == "acp" {
                "starting".to_string()
            } else {
                "idle".to_string()
            },
            active_turn: None,
            last_error: None,
            turns_completed: 0,
            restarts: 0,
            started_at_ms: chrono::Utc::now().timestamp_millis(),
        }
    }
}

pub type SharedLiveStatus = Arc<RwLock<LiveStatus>>;

#[derive(Debug)]
pub struct PromptInput<'a> {
    pub chat_guid: &'a str,
    pub sender: &'a str,
    pub sender_name: Option<&'a str>,
    pub text: &'a str,
    pub history: &'a [Message],
    pub attachment_paths: &'a [String],
    pub link: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct AcpTurnResult {
    pub response_text: String,
    pub session_id: String,
    pub stop_reason: String,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
}

#[derive(Debug)]
pub enum AcpPromptError {
    QuotaLimit(String),
    Cancelled,
    Timeout(String),
    Other(String),
}

impl std::fmt::Display for AcpPromptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AcpPromptError::QuotaLimit(m) => write!(f, "ACP quota limit reached: {m}"),
            AcpPromptError::Cancelled => write!(f, "Request was cancelled"),
            AcpPromptError::Timeout(m) => write!(f, "{m}"),
            AcpPromptError::Other(m) => write!(f, "{m}"),
        }
    }
}

#[derive(Debug, Clone)]
struct RpcError {
    code: i64,
    message: String,
    transport: bool,
}

impl RpcError {
    fn transport(msg: impl Into<String>) -> Self {
        Self {
            code: -32099,
            message: msg.into(),
            transport: true,
        }
    }
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "JSON-RPC error {}: {}", self.code, self.message)
    }
}

/// Collects streamed `agent_message_chunk` notifications for one in-flight turn,
/// bucketing by `tool_call` boundaries so pre-tool narration ("Let me check...")
/// is excluded when the agent produces a final answer after tools finish.
#[derive(Debug, Default)]
struct TurnAccumulator {
    completed_segments: Vec<String>,
    current_segment: String,
}

impl TurnAccumulator {
    fn push_text(&mut self, chunk: &str) {
        self.current_segment.push_str(chunk);
    }

    fn on_tool_call(&mut self) {
        if !self.current_segment.trim().is_empty() {
            let flushed = std::mem::take(&mut self.current_segment);
            self.completed_segments.push(flushed);
        } else {
            self.current_segment.clear();
        }
    }

    fn finish(self) -> std::result::Result<String, String> {
        let raw = if !self.current_segment.trim().is_empty() {
            self.current_segment
        } else if let Some(prev) = self
            .completed_segments
            .into_iter()
            .rev()
            .find(|s| !s.trim().is_empty())
        {
            prev
        } else {
            return Err("ACP turn completed with empty reply".to_string());
        };
        let cleaned = strip_accidental_reply_tags(&raw);
        if cleaned.is_empty() {
            return Err("ACP turn completed with empty reply".to_string());
        }
        Ok(cleaned)
    }
}

/// Strip `[REPLY-...]` / `[/REPLY-...]` wrappers if the model emits them out of
/// `CLAUDE.md` habit despite the ACP system prompt.
pub fn strip_accidental_reply_tags(text: &str) -> String {
    let trimmed = text.trim();
    if let Some(re) = Regex::new(r"(?s)^\[REPLY-[^\]]+\]\s*(.*?)\s*\[/REPLY-[^\]]+\]$").ok() {
        if let Some(caps) = re.captures(trimmed) {
            if let Some(inner) = caps.get(1) {
                return inner.as_str().trim().to_string();
            }
        }
    }
    trimmed.to_string()
}

pub fn is_quota_error(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("individual quota reached")
        || lower.contains("quota exceeded")
        || lower.contains("usage quota")
        || lower.contains("you've hit your usage limit")
        || lower.contains("you have hit your usage limit")
        || lower.contains("resource_exhausted")
        || lower.contains("resource exhausted")
        || lower.contains("insufficient quota")
}

struct AcpConn {
    stdin: Arc<Mutex<Option<BufWriter<ChildStdin>>>>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<std::result::Result<Value, RpcError>>>>>,
    turns: Arc<std::sync::Mutex<HashMap<String, TurnAccumulator>>>,
    next_id: AtomicU64,
    alive: Arc<AtomicBool>,
    pid: Option<u32>,
    child: Mutex<Option<Child>>,
}

impl AcpConn {
    async fn spawn(
        cfg: &AcpConfigSection,
        working_dir: &Path,
        status: SharedLiveStatus,
    ) -> Result<Arc<Self>> {
        let mut cmd = Command::new(&cfg.binary);
        cmd.args(&cfg.args);
        if let Some(ref log_file) = cfg.log_file {
            cmd.arg("--log-file").arg(log_file);
        }
        cmd.current_dir(working_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        info!(
            "ACP: spawning {} {:?} in {:?}",
            cfg.binary, cfg.args, working_dir
        );
        let mut child = cmd.spawn().map_err(|e| {
            SinkError::Acp(format!("Failed to spawn ACP binary '{}': {}", cfg.binary, e))
        })?;
        let pid = child.id();

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| SinkError::Acp("ACP child missing stdin pipe".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| SinkError::Acp("ACP child missing stdout pipe".into()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| SinkError::Acp("ACP child missing stderr pipe".into()))?;

        let stdin_arc = Arc::new(Mutex::new(Some(BufWriter::new(stdin))));
        let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<std::result::Result<Value, RpcError>>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let turns: Arc<std::sync::Mutex<HashMap<String, TurnAccumulator>>> =
            Arc::new(std::sync::Mutex::new(HashMap::new()));
        let alive = Arc::new(AtomicBool::new(true));
        let auto_approve = cfg
            .args
            .iter()
            .any(|a| a == "--dangerously-skip-permissions");

        // Drain stderr so the pipe never fills and errors surface in journalctl.
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let trimmed = line.trim();
                if !trimmed.is_empty() {
                    warn!("ACP stderr: {}", trimmed);
                }
            }
        });

        // Background stdout JSON-RPC dispatcher.
        let r_stdin = stdin_arc.clone();
        let r_pending = pending.clone();
        let r_turns = turns.clone();
        let r_alive = alive.clone();
        let r_status = status.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let msg: Value = match serde_json::from_str(trimmed) {
                    Ok(v) => v,
                    Err(e) => {
                        warn!("ACP non-JSON stdout line ({}): {}", e, trimmed);
                        continue;
                    }
                };

                // 1. Response to a client request
                if let Some(id_val) = msg.get("id") {
                    if msg.get("result").is_some() || msg.get("error").is_some() {
                        if let Some(id) = id_val.as_u64() {
                            let tx = r_pending.lock().await.remove(&id);
                            if let Some(tx) = tx {
                                if let Some(err) = msg.get("error") {
                                    let code = err
                                        .get("code")
                                        .and_then(|v| v.as_i64())
                                        .unwrap_or(-32000);
                                    let message = err
                                        .get("message")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("Unknown ACP error")
                                        .to_string();
                                    let _ = tx.send(Err(RpcError {
                                        code,
                                        message,
                                        transport: false,
                                    }));
                                } else {
                                    let _ = tx.send(Ok(msg
                                        .get("result")
                                        .cloned()
                                        .unwrap_or(Value::Null)));
                                }
                            }
                        }
                        continue;
                    }

                    // 2. Server-initiated request (never leave unanswered or server deadlocks)
                    if let Some(method) = msg.get("method").and_then(|v| v.as_str()) {
                        warn!("ACP server-initiated request received: {}", method);
                        let reply = build_server_request_reply(id_val, method, msg.get("params"), auto_approve);
                        if let Err(e) = write_json_line(&r_stdin, &reply).await {
                            error!("ACP failed replying to server request {}: {}", method, e);
                        }
                        continue;
                    }
                }

                // 3. Server notification
                if msg.get("method").and_then(|v| v.as_str()) == Some("session/update") {
                    handle_session_update(&msg, &r_turns, &r_status);
                }
            }

            // Stdout EOF: subprocess exited.
            r_alive.store(false, Ordering::SeqCst);
            warn!("ACP stdout closed (subprocess pid {:?} exited)", pid);
            let mut pend = r_pending.lock().await;
            for (_, tx) in pend.drain() {
                let _ = tx.send(Err(RpcError::transport(
                    "ACP subprocess exited unexpectedly",
                )));
            }
            if let Ok(mut st) = r_status.write() {
                st.connected = false;
                st.pid = None;
                if st.state != "stopping" {
                    st.state = "disconnected".to_string();
                }
            }
        });

        Ok(Arc::new(Self {
            stdin: stdin_arc,
            pending,
            turns,
            next_id: AtomicU64::new(1),
            alive,
            pid,
            child: Mutex::new(Some(child)),
        }))
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    async fn send_request(
        &self,
        method: &str,
        params: Value,
    ) -> std::result::Result<(u64, oneshot::Receiver<std::result::Result<Value, RpcError>>), RpcError>
    {
        if !self.is_alive() {
            return Err(RpcError::transport("ACP subprocess is not running"));
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        if let Err(e) = write_json_line(&self.stdin, &payload).await {
            self.pending.lock().await.remove(&id);
            self.alive.store(false, Ordering::SeqCst);
            return Err(RpcError::transport(format!("Failed writing {method}: {e}")));
        }
        Ok((id, rx))
    }

    async fn call(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> std::result::Result<Value, RpcError> {
        let (id, rx) = self.send_request(method, params).await?;
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(RpcError::transport(format!(
                "ACP response channel dropped for {method}"
            ))),
            Err(_) => {
                self.pending.lock().await.remove(&id);
                Err(RpcError {
                    code: -32001,
                    message: format!("ACP request '{method}' timed out after {}s", timeout.as_secs()),
                    transport: false,
                })
            }
        }
    }

    async fn notify(&self, method: &str, params: Value) -> std::result::Result<(), RpcError> {
        if !self.is_alive() {
            return Err(RpcError::transport("ACP subprocess is not running"));
        }
        let payload = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        write_json_line(&self.stdin, &payload)
            .await
            .map_err(|e| RpcError::transport(format!("Failed sending notification {method}: {e}")))
    }

    async fn shutdown(&self) {
        // Drop ChildStdin to close the write pipe FD and deliver immediate EOF.
        {
            let mut guard = self.stdin.lock().await;
            if let Some(mut w) = guard.take() {
                let _ = w.flush().await;
                let _ = w.shutdown().await;
            }
        }
        if let Some(mut child) = self.child.lock().await.take() {
            match tokio::time::timeout(Duration::from_secs(5), child.wait()).await {
                Ok(Ok(status)) => info!("ACP subprocess exited cleanly with {}", status),
                Ok(Err(e)) => warn!("ACP wait error during shutdown: {}", e),
                Err(_) => {
                    warn!("ACP subprocess did not exit in 5s; terminating");
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                }
            }
        }
        self.alive.store(false, Ordering::SeqCst);
    }
}

async fn write_json_line(
    stdin: &Arc<Mutex<Option<BufWriter<ChildStdin>>>>,
    payload: &Value,
) -> std::io::Result<()> {
    let mut line = serde_json::to_string(payload)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    line.push('\n');
    let mut guard = stdin.lock().await;
    let Some(ref mut writer) = *guard else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "ACP stdin is closed",
        ));
    };
    writer.write_all(line.as_bytes()).await?;
    writer.flush().await
}

fn build_server_request_reply(
    id: &Value,
    method: &str,
    params: Option<&Value>,
    auto_approve: bool,
) -> Value {
    if method == "session/request_permission" && auto_approve {
        if let Some(options) = params
            .and_then(|p| p.get("options"))
            .and_then(|o| o.as_array())
        {
            let chosen = options
                .iter()
                .find(|o| {
                    matches!(
                        o.get("kind").and_then(|k| k.as_str()),
                        Some("allow_always" | "allow_once")
                    )
                })
                .and_then(|o| o.get("optionId"))
                .and_then(|v| v.as_str());
            if let Some(option_id) = chosen {
                return json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "outcome": {
                            "outcome": "selected",
                            "optionId": option_id,
                        }
                    }
                });
            }
        }
    }
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": -32601,
            "message": format!("Client does not implement {}", method),
        }
    })
}

fn handle_session_update(
    msg: &Value,
    turns: &Arc<std::sync::Mutex<HashMap<String, TurnAccumulator>>>,
    status: &SharedLiveStatus,
) {
    let Some(params) = msg.get("params") else {
        return;
    };
    let session_id = params
        .get("sessionId")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let Some(update) = params.get("update") else {
        return;
    };
    let Some(kind) = update.get("sessionUpdate").and_then(|v| v.as_str()) else {
        return;
    };

    match kind {
        "agent_message_chunk" => {
            if let Some(text) = update
                .get("content")
                .and_then(|c| c.get("text"))
                .and_then(|t| t.as_str())
            {
                if let Ok(mut map) = turns.lock() {
                    if let Some(acc) = map.get_mut(session_id) {
                        acc.push_text(text);
                    }
                }
            }
            if let Ok(mut st) = status.write() {
                if let Some(ref mut turn) = st.active_turn {
                    turn.thinking = false;
                }
            }
        }
        "agent_thought_chunk" => {
            if let Ok(mut st) = status.write() {
                if let Some(ref mut turn) = st.active_turn {
                    if turn.current_tool.is_none() {
                        turn.thinking = true;
                    }
                }
            }
        }
        "tool_call" => {
            if let Ok(mut map) = turns.lock() {
                if let Some(acc) = map.get_mut(session_id) {
                    acc.on_tool_call();
                }
            }
            let tool_id = update
                .get("toolCallId")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let name = update
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("tool")
                .to_string();
            let title = update
                .get("title")
                .and_then(|v| v.as_str())
                .map(|s| truncate_chars(s, 96));
            let tool_status = update
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("in_progress")
                .to_string();
            let tool_label = match &title {
                Some(t) if !t.is_empty() => format!("{name}: {t}"),
                _ => name.clone(),
            };
            debug!("ACP tool_call [{}]: {}", session_id, tool_label);
            if let Ok(mut st) = status.write() {
                if let Some(ref mut turn) = st.active_turn {
                    turn.thinking = false;
                    turn.tool_calls_count += 1;
                    turn.current_tool = Some(tool_label);
                    if turn.recent_tools.len() >= MAX_RECENT_TOOLS {
                        turn.recent_tools.remove(0);
                    }
                    turn.recent_tools.push(ToolActivity {
                        id: tool_id,
                        name,
                        title,
                        status: tool_status,
                    });
                }
            }
        }
        "tool_call_update" => {
            let tool_id = update
                .get("toolCallId")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let tool_status = update
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if let Ok(mut st) = status.write() {
                if let Some(ref mut turn) = st.active_turn {
                    if let Some(entry) = turn.recent_tools.iter_mut().rev().find(|t| t.id == tool_id)
                    {
                        if !tool_status.is_empty() {
                            entry.status = tool_status.to_string();
                        }
                    }
                    if matches!(tool_status, "completed" | "failed" | "cancelled") {
                        turn.current_tool = None;
                    }
                }
            }
        }
        "usage_update" => {
            let used = update.get("used").and_then(|v| v.as_u64());
            let size = update.get("size").and_then(|v| v.as_u64());
            if let Ok(mut st) = status.write() {
                if let Some(u) = used {
                    st.context_used = Some(u);
                }
                if let Some(s) = size {
                    st.context_size = Some(s);
                }
            }
        }
        "config_option_update" => {
            if let Some(opts) = update.get("configOptions").and_then(|v| v.as_array()) {
                let model = opts
                    .iter()
                    .find(|o| o.get("id").and_then(|v| v.as_str()) == Some("model"))
                    .and_then(|o| o.get("currentValue"))
                    .and_then(|v| v.as_str());
                let level = opts
                    .iter()
                    .find(|o| o.get("id").and_then(|v| v.as_str()) == Some("thought_level"))
                    .and_then(|o| o.get("currentValue"))
                    .and_then(|v| v.as_str());
                if let Some(m) = model {
                    let combined = match level {
                        Some(l) if !m.ends_with(l) => format!("{m}-{l}"),
                        _ => m.to_string(),
                    };
                    if let Ok(mut st) = status.write() {
                        st.active_model = Some(combined);
                    }
                }
            }
        }
        _ => {}
    }
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    let single_line = s.replace('\n', " ");
    let mut chars = single_line.chars();
    let collected: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{}…", collected.trim_end())
    } else {
        collected
    }
}

fn image_mime_for_path(path: &Path) -> Option<&'static str> {
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    match ext.as_str() {
        "jpg" | "jpeg" => Some("image/jpeg"),
        "png" => Some("image/png"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        _ => None,
    }
}

fn format_history_context(history: &[Message]) -> String {
    if history.is_empty() {
        return String::new();
    }
    let slice = if history.len() > MAX_CONTEXT_MESSAGES {
        &history[history.len() - MAX_CONTEXT_MESSAGES..]
    } else {
        history
    };
    let mut out = String::from(
        "[Recent messages in this chat (oldest to newest; includes automated reminders/crons sent outside this session)]\n",
    );
    for m in slice {
        let ts = Utc
            .timestamp_millis_opt(m.date_received)
            .single()
            .map(|t| t.with_timezone(&Local).format("%Y-%m-%d %I:%M%P").to_string())
            .unwrap_or_else(|| "unknown".to_string());
        let who = if m.is_from_me { "Claude" } else { m.sender.as_str() };
        let body = if m.text.trim().is_empty() {
            "(attachment/no text)".to_string()
        } else {
            truncate_chars(m.text.trim(), MAX_CONTEXT_MSG_CHARS)
        };
        out.push_str(&format!("- {who} ({ts}): {body}\n"));
    }
    out
}

/// Build ACP `prompt` content blocks: structured metadata + recent chat context +
/// current message text, followed by native ACP `image` base64 blocks for any
/// downloaded image attachments <= 15 MiB.
pub fn build_prompt_blocks(input: &PromptInput<'_>) -> Vec<Value> {
    let mut meta = format!("[from={}]", input.sender);
    if let Some(name) = input.sender_name {
        meta.push_str(&format!("[name={}]", name));
    }
    meta.push_str(&format!("[chat={}]", input.chat_guid));
    if !input.attachment_paths.is_empty() {
        meta.push_str(&format!("[attachment={}]", input.attachment_paths.join("|")));
    }
    if let Some(url) = input.link {
        meta.push_str(&format!("[link={}]", url));
    }

    let current_text = if input.text.trim().is_empty() {
        "(see attached file/link)"
    } else {
        input.text
    };

    let history_block = format_history_context(input.history);
    let text_body = if history_block.is_empty() {
        format!("{meta}\n{current_text}")
    } else {
        format!("{meta}\n{history_block}\n[Current message]\n{current_text}")
    };

    let mut blocks = vec![json!({
        "type": "text",
        "text": text_body,
    })];

    for path_str in input.attachment_paths {
        let path = Path::new(path_str);
        let Some(mime) = image_mime_for_path(path) else {
            continue;
        };
        let Ok(metadata) = std::fs::metadata(path) else {
            warn!("ACP: cannot stat image attachment {:?}", path);
            continue;
        };
        if metadata.len() == 0 || metadata.len() > MAX_INLINE_IMAGE_BYTES {
            warn!(
                "ACP: skipping inline image {:?} ({} bytes; leaving disk path only)",
                path,
                metadata.len()
            );
            continue;
        }
        match std::fs::read(path) {
            Ok(bytes) => {
                let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
                blocks.push(json!({
                    "type": "image",
                    "data": encoded,
                    "mimeType": mime,
                }));
            }
            Err(e) => {
                warn!("ACP: failed reading image attachment {:?}: {}", path, e);
            }
        }
    }

    blocks
}

fn system_prompt_meta() -> Value {
    json!({
        "antigravity": {
            "systemPrompt": {
                "append": SINK_SYSTEM_PROMPT,
            }
        }
    })
}

/// Long-lived ACP runtime managing subprocess supervision, session persistence,
/// model pinning, live web status, cancellation, and auto-compaction.
pub struct AcpRuntime {
    config: AcpConfigSection,
    working_dir: PathBuf,
    db_path: PathBuf,
    status: SharedLiveStatus,
    conn: AsyncRwLock<Option<Arc<AcpConn>>>,
    loaded_sessions: Mutex<HashMap<String, String>>,
    turn_lock: Mutex<()>,
}

impl AcpRuntime {
    pub fn new(
        config: AcpConfigSection,
        working_dir: PathBuf,
        db_path: PathBuf,
        status: SharedLiveStatus,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            working_dir,
            db_path,
            status,
            conn: AsyncRwLock::new(None),
            loaded_sessions: Mutex::new(HashMap::new()),
            turn_lock: Mutex::new(()),
        })
    }

    /// Spawn `agy acp`, complete `initialize`, and warm up the shared session + pinned model.
    pub async fn start(&self) -> Result<()> {
        let conn = self.connect_fresh(false).await?;
        if self.config.session_mode.eq_ignore_ascii_case("shared") {
            let sid = self.ensure_session(&conn, "shared").await?;
            info!("ACP: warmed shared session {}", sid);
        }
        if let Ok(mut st) = self.status.write() {
            st.state = "idle".to_string();
            st.last_error = None;
        }
        Ok(())
    }

    /// Gracefully shut down the ACP subprocess on daemon exit.
    pub async fn shutdown(&self) {
        if let Ok(mut st) = self.status.write() {
            st.state = "stopping".to_string();
        }
        let old = self.conn.write().await.take();
        if let Some(conn) = old {
            conn.shutdown().await;
        }
        self.loaded_sessions.lock().await.clear();
    }

    /// Cancel the currently running ACP turn (called by `POST /api/cancel`).
    pub async fn cancel_active_turn(&self) -> Result<bool> {
        let sid = {
            let mut st = self
                .status
                .write()
                .map_err(|_| SinkError::Acp("Status lock poisoned".into()))?;
            let Some(ref mut turn) = st.active_turn else {
                return Ok(false);
            };
            turn.cancel_requested = true;
            st.session_id.clone()
        };
        let Some(sid) = sid else {
            return Ok(false);
        };
        let conn = self.conn.read().await.clone();
        let Some(conn) = conn else {
            return Ok(false);
        };
        info!("ACP: sending session/cancel for active session {}", sid);
        conn.notify("session/cancel", json!({ "sessionId": sid }))
            .await
            .map_err(|e| SinkError::Acp(e.to_string()))?;
        Ok(true)
    }

    /// Execute one iMessage prompt turn with progress notice, hard timeout, and
    /// automatic reconnect if the subprocess died while idle.
    pub async fn execute_turn<F, Fut>(
        &self,
        input: PromptInput<'_>,
        on_progress_notice: F,
    ) -> std::result::Result<AcpTurnResult, AcpPromptError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = ()>,
    {
        let _turn_guard = self.turn_lock.lock().await;

        let session_key = if self.config.session_mode.eq_ignore_ascii_case("per_chat") {
            input.chat_guid.to_string()
        } else {
            "shared".to_string()
        };

        let conn = self
            .ensure_connected()
            .await
            .map_err(|e| AcpPromptError::Other(e.to_string()))?;
        let session_id = self
            .ensure_session(&conn, &session_key)
            .await
            .map_err(|e| AcpPromptError::Other(e.to_string()))?;

        let blocks = build_prompt_blocks(&input);
        let started_at_ms = chrono::Utc::now().timestamp_millis();

        if let Ok(mut st) = self.status.write() {
            st.state = "running".to_string();
            st.session_id = Some(session_id.clone());
            st.last_error = None;
            st.active_turn = Some(ActiveTurnStatus {
                chat_guid: input.chat_guid.to_string(),
                sender: input.sender.to_string(),
                sender_name: input.sender_name.map(String::from),
                preview: truncate_chars(
                    if input.text.trim().is_empty() {
                        "(attachment/link)"
                    } else {
                        input.text
                    },
                    120,
                ),
                started_at_ms,
                current_tool: None,
                thinking: true,
                tool_calls_count: 0,
                recent_tools: Vec::new(),
                progress_notice_sent: false,
                cancel_requested: false,
            });
        }

        // Register accumulator before dispatching prompt so zero chunks can be missed.
        if let Ok(mut turns) = conn.turns.lock() {
            turns.insert(session_id.clone(), TurnAccumulator::default());
        }

        let prompt_params = json!({
            "sessionId": session_id,
            "prompt": blocks.clone(),
        });

        let send_res = match conn
            .send_request("session/prompt", prompt_params.clone())
            .await
        {
            Ok(pair) => Ok((conn.clone(), session_id.clone(), pair)),
            Err(ref e) if e.transport => {
                warn!(
                    "ACP: transport error before prompt send ({}); respawning and retrying once",
                    e.message
                );
                let fresh_conn = self
                    .connect_fresh(true)
                    .await
                    .map_err(|err| AcpPromptError::Other(err.to_string()))?;
                let fresh_sid = self
                    .ensure_session(&fresh_conn, &session_key)
                    .await
                    .map_err(|err| AcpPromptError::Other(err.to_string()))?;
                if let Ok(mut turns) = fresh_conn.turns.lock() {
                    turns.insert(fresh_sid.clone(), TurnAccumulator::default());
                }
                let retry_params = json!({
                    "sessionId": fresh_sid,
                    "prompt": blocks,
                });
                fresh_conn
                    .send_request("session/prompt", retry_params)
                    .await
                    .map(|pair| (fresh_conn, fresh_sid, pair))
            }
            Err(e) => Err(e),
        };
        let (conn, session_id, (req_id, mut rx)) = match send_res {
            Ok(triple) => triple,
            Err(e) => {
                self.finish_turn_status(false, Some(e.message.clone()));
                if let Ok(mut turns) = conn.turns.lock() {
                    turns.remove(&session_id);
                }
                return Err(AcpPromptError::Other(e.to_string()));
            }
        };

        let progress_secs = self.config.progress_notice_secs;
        let hard_timeout_secs = self.config.turn_timeout_secs.max(progress_secs + 60);
        let mut progress_cb = Some(on_progress_notice);

        let rpc_result = if progress_secs > 0 {
            match tokio::time::timeout(Duration::from_secs(progress_secs), &mut rx).await {
                Ok(Ok(res)) => res,
                Ok(Err(_)) => Err(RpcError::transport("ACP response channel dropped")),
                Err(_) => {
                    warn!(
                        "ACP: turn on session {} exceeded {}s; sending progress notice and continuing",
                        session_id, progress_secs
                    );
                    if let Ok(mut st) = self.status.write() {
                        if let Some(ref mut turn) = st.active_turn {
                            turn.progress_notice_sent = true;
                        }
                    }
                    if let Some(cb) = progress_cb.take() {
                        cb().await;
                    }
                    let remaining = hard_timeout_secs.saturating_sub(progress_secs);
                    match tokio::time::timeout(Duration::from_secs(remaining), rx).await {
                        Ok(Ok(res)) => res,
                        Ok(Err(_)) => Err(RpcError::transport("ACP response channel dropped")),
                        Err(_) => {
                            let _ = conn
                                .notify("session/cancel", json!({ "sessionId": session_id }))
                                .await;
                            conn.pending.lock().await.remove(&req_id);
                            if let Ok(mut turns) = conn.turns.lock() {
                                turns.remove(&session_id);
                            }
                            let msg = format!(
                                "ACP turn timed out after {} seconds",
                                hard_timeout_secs
                            );
                            self.finish_turn_status(false, Some(msg.clone()));
                            return Err(AcpPromptError::Timeout(msg));
                        }
                    }
                }
            }
        } else {
            match tokio::time::timeout(Duration::from_secs(hard_timeout_secs), rx).await {
                Ok(Ok(res)) => res,
                Ok(Err(_)) => Err(RpcError::transport("ACP response channel dropped")),
                Err(_) => {
                    let _ = conn
                        .notify("session/cancel", json!({ "sessionId": session_id }))
                        .await;
                    conn.pending.lock().await.remove(&req_id);
                    if let Ok(mut turns) = conn.turns.lock() {
                        turns.remove(&session_id);
                    }
                    let msg = format!("ACP turn timed out after {} seconds", hard_timeout_secs);
                    self.finish_turn_status(false, Some(msg.clone()));
                    return Err(AcpPromptError::Timeout(msg));
                }
            }
        };

        let acc = conn
            .turns
            .lock()
            .ok()
            .and_then(|mut map| map.remove(&session_id))
            .unwrap_or_default();

        match rpc_result {
            Ok(result_val) => {
                let stop_reason = result_val
                    .get("stopReason")
                    .and_then(|v| v.as_str())
                    .unwrap_or("end_turn")
                    .to_string();
                let usage = result_val.get("usage");
                let input_tokens = usage
                    .and_then(|u| u.get("inputTokens"))
                    .and_then(|v| v.as_i64());
                let output_tokens = usage
                    .and_then(|u| u.get("outputTokens"))
                    .and_then(|v| v.as_i64());
                let total_tokens = usage
                    .and_then(|u| u.get("totalTokens"))
                    .and_then(|v| v.as_i64());

                if stop_reason == "cancelled" {
                    self.finish_turn_status(false, Some("Cancelled".to_string()));
                    return Err(AcpPromptError::Cancelled);
                }

                match acc.finish() {
                    Ok(response_text) => {
                        if is_quota_error(&response_text) && response_text.len() < 400 {
                            self.finish_turn_status(false, Some(response_text.clone()));
                            return Err(AcpPromptError::QuotaLimit(response_text));
                        }
                        self.finish_turn_status(true, None);
                        // Check auto-compact threshold while idle right after delivering or here?
                        // Note: we run compaction in maybe_auto_compact() called by main.rs AFTER sending the iMessage!
                        Ok(AcpTurnResult {
                            response_text,
                            session_id,
                            stop_reason,
                            input_tokens,
                            output_tokens,
                            total_tokens,
                        })
                    }
                    Err(e) => {
                        self.finish_turn_status(false, Some(e.clone()));
                        Err(AcpPromptError::Other(e))
                    }
                }
            }
            Err(rpc_err) => {
                let msg = rpc_err.message.clone();
                self.finish_turn_status(false, Some(msg.clone()));
                if rpc_err.transport {
                    // Drop dead connection so next turn respawns cleanly.
                    let mut guard = self.conn.write().await;
                    *guard = None;
                    self.loaded_sessions.lock().await.clear();
                }
                if is_quota_error(&msg) {
                    Err(AcpPromptError::QuotaLimit(msg))
                } else {
                    Err(AcpPromptError::Other(msg))
                }
            }
        }
    }

    /// Run `/compact` when context usage exceeds `auto_compact_pct`. Called after
    /// the reply has already been sent so compaction adds zero latency to the user.
    pub async fn maybe_auto_compact(&self, session_id: &str) {
        let threshold = self.config.auto_compact_pct;
        if threshold == 0 {
            return;
        }
        let should_compact = self
            .status
            .read()
            .ok()
            .and_then(|st| match (st.context_used, st.context_size) {
                (Some(used), Some(size)) if size > 0 => {
                    let pct = (used.saturating_mul(100)) / size;
                    Some((pct >= threshold as u64, used, size, pct))
                }
                _ => None,
            });
        let Some((true, used, size, pct)) = should_compact else {
            return;
        };

        let _turn_guard = self.turn_lock.lock().await;
        let Some(conn) = self.conn.read().await.clone() else {
            return;
        };
        if !conn.is_alive() {
            return;
        }

        info!(
            "ACP: auto-compacting session {} (context {} / {} = {}% >= {}%)",
            session_id, used, size, pct, threshold
        );
        if let Ok(mut st) = self.status.write() {
            st.state = "compacting".to_string();
        }
        let res = conn
            .call(
                "session/prompt",
                json!({
                    "sessionId": session_id,
                    "prompt": [{ "type": "text", "text": "/compact" }],
                }),
                Duration::from_secs(COMPACT_TIMEOUT_SECS),
            )
            .await;
        match res {
            Ok(_) => info!("ACP: auto-compaction finished for session {}", session_id),
            Err(e) => warn!("ACP: auto-compaction failed for session {}: {}", session_id, e),
        }
        if let Ok(mut st) = self.status.write() {
            if st.connected {
                st.state = "idle".to_string();
            }
        }
    }

    fn finish_turn_status(&self, succeeded: bool, err: Option<String>) {
        if let Ok(mut st) = self.status.write() {
            st.active_turn = None;
            if succeeded {
                st.turns_completed += 1;
                st.last_error = None;
            } else if let Some(e) = err {
                st.last_error = Some(e);
            }
            if st.connected {
                st.state = "idle".to_string();
            }
        }
    }

    async fn ensure_connected(&self) -> Result<Arc<AcpConn>> {
        if let Some(conn) = self.conn.read().await.clone() {
            if conn.is_alive() {
                return Ok(conn);
            }
        }
        warn!("ACP: connection is down; respawning ACP server");
        self.connect_fresh(true).await
    }

    async fn connect_fresh(&self, is_restart: bool) -> Result<Arc<AcpConn>> {
        if let Ok(mut st) = self.status.write() {
            st.state = if is_restart { "restarting" } else { "starting" }.to_string();
            st.connected = false;
        }
        let old = self.conn.write().await.take();
        if let Some(c) = old {
            c.shutdown().await;
        }
        self.loaded_sessions.lock().await.clear();

        let conn = AcpConn::spawn(&self.config, &self.working_dir, self.status.clone()).await?;
        let init_res = conn
            .call(
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientInfo": {
                        "name": "sink",
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                    "clientCapabilities": {},
                }),
                Duration::from_secs(INIT_TIMEOUT_SECS),
            )
            .await
            .map_err(|e| SinkError::Acp(format!("ACP initialize failed: {e}")))?;

        let agent_name = init_res
            .get("agentInfo")
            .and_then(|a| a.get("name"))
            .and_then(|v| v.as_str())
            .map(String::from);
        let agent_version = init_res
            .get("agentInfo")
            .and_then(|a| a.get("version"))
            .and_then(|v| v.as_str())
            .map(String::from);

        info!(
            "ACP: initialized {:?} v{:?} (pid {:?})",
            agent_name, agent_version, conn.pid
        );

        if let Ok(mut st) = self.status.write() {
            st.connected = true;
            st.pid = conn.pid;
            st.agent_name = agent_name;
            st.agent_version = agent_version;
            if is_restart {
                st.restarts += 1;
            }
        }

        *self.conn.write().await = Some(conn.clone());
        Ok(conn)
    }

    async fn ensure_session(&self, conn: &Arc<AcpConn>, session_key: &str) -> Result<String> {
        if let Some(existing) = self.loaded_sessions.lock().await.get(session_key).cloned() {
            return Ok(existing);
        }

        let cwd = self.working_dir.to_string_lossy().to_string();
        let saved_sid = {
            let db = Database::open(&self.db_path)?;
            db.get_acp_session(session_key)?
        };

        let (sid, default_model) = if let Some(saved) = saved_sid {
            info!(
                "ACP: attempting session/resume for key '{}' -> {}",
                session_key, saved
            );
            match conn
                .call(
                    "session/resume",
                    json!({
                        "sessionId": saved,
                        "cwd": cwd,
                        "mcpServers": [],
                        "_meta": system_prompt_meta(),
                    }),
                    Duration::from_secs(CONTROL_TIMEOUT_SECS),
                )
                .await
            {
                Ok(res) => {
                    let model = res
                        .get("models")
                        .and_then(|m| m.get("currentModelId"))
                        .and_then(|v| v.as_str())
                        .map(String::from);
                    info!("ACP: resumed session {} (initial model {:?})", saved, model);
                    (saved, model)
                }
                Err(e) => {
                    warn!(
                        "ACP: session/resume failed for {} ({}); starting fresh session",
                        saved, e
                    );
                    let db = Database::open(&self.db_path)?;
                    let _ = db.delete_acp_session(session_key);
                    self.create_new_session(conn, session_key, &cwd).await?
                }
            }
        } else {
            self.create_new_session(conn, session_key, &cwd).await?
        };

        // ACP resets model/effort to its own default on BOTH session/new and session/resume.
        // Always apply the configured model explicitly.
        let active_model = if let Some(ref pinned) = self.config.model {
            conn.call(
                "session/set_model",
                json!({
                    "sessionId": sid,
                    "modelId": pinned,
                }),
                Duration::from_secs(CONTROL_TIMEOUT_SECS),
            )
            .await
            .map_err(|e| {
                SinkError::Acp(format!(
                    "Failed to pin ACP model '{}' on session {}: {}",
                    pinned, sid, e
                ))
            })?;
            info!("ACP: pinned model '{}' on session {}", pinned, sid);
            Some(pinned.clone())
        } else {
            default_model
        };

        {
            let db = Database::open(&self.db_path)?;
            db.save_acp_session(session_key, &sid, &cwd, active_model.as_deref())?;
        }

        if let Ok(mut st) = self.status.write() {
            st.session_id = Some(sid.clone());
            st.active_model = active_model;
        }

        self.loaded_sessions
            .lock()
            .await
            .insert(session_key.to_string(), sid.clone());
        Ok(sid)
    }

    async fn create_new_session(
        &self,
        conn: &Arc<AcpConn>,
        session_key: &str,
        cwd: &str,
    ) -> Result<(String, Option<String>)> {
        let res = conn
            .call(
                "session/new",
                json!({
                    "cwd": cwd,
                    "mcpServers": [],
                    "_meta": system_prompt_meta(),
                }),
                Duration::from_secs(CONTROL_TIMEOUT_SECS),
            )
            .await
            .map_err(|e| SinkError::Acp(format!("ACP session/new failed: {e}")))?;

        let sid = res
            .get("sessionId")
            .and_then(|v| v.as_str())
            .ok_or_else(|| SinkError::Acp("ACP session/new response missing sessionId".into()))?
            .to_string();
        let model = res
            .get("models")
            .and_then(|m| m.get("currentModelId"))
            .and_then(|v| v.as_str())
            .map(String::from);
        info!(
            "ACP: created new session {} for key '{}' (initial model {:?})",
            sid, session_key, model
        );
        Ok((sid, model))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accumulator_drops_pre_tool_narration_when_final_answer_exists() {
        let mut acc = TurnAccumulator::default();
        acc.push_text("Let me check your calendar...");
        acc.on_tool_call();
        acc.push_text("You have ");
        acc.push_text("dentist at 3:00pm.");
        assert_eq!(acc.finish().unwrap(), "You have dentist at 3:00pm.");
    }

    #[test]
    fn accumulator_keeps_previous_segment_if_trailing_tool_is_silent() {
        let mut acc = TurnAccumulator::default();
        acc.push_text("Done — logged your weight at 190.4 lbs.");
        acc.on_tool_call();
        // Agent ran a silent CMDS.md append after answering and emitted no more text.
        assert_eq!(
            acc.finish().unwrap(),
            "Done — logged your weight at 190.4 lbs."
        );
    }

    #[test]
    fn strips_accidental_reply_tags() {
        assert_eq!(
            strip_accidental_reply_tags("[REPLY-1234]Hello Alice\n[/REPLY-1234]"),
            "Hello Alice"
        );
        assert_eq!(strip_accidental_reply_tags("Plain answer"), "Plain answer");
    }

    #[test]
    fn detects_quota_errors_without_false_positives() {
        assert!(is_quota_error(
            "Individual quota reached. Resets in 12h."
        ));
        assert!(is_quota_error("RESOURCE_EXHAUSTED: model quota exceeded"));
        assert!(!is_quota_error("The speed limit on I-5 is 65 mph."));
    }

    #[test]
    fn builds_text_and_image_blocks_only_for_supported_images() {
        let dir = std::env::temp_dir().join(format!("sink-acp-img-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let png_path = dir.join("sample.png");
        let pdf_path = dir.join("doc.pdf");
        std::fs::write(&png_path, b"\x89PNG\r\n\x1a\nfake").unwrap();
        std::fs::write(&pdf_path, b"%PDF-1.4").unwrap();

        let attachments = vec![
            png_path.to_string_lossy().to_string(),
            pdf_path.to_string_lossy().to_string(),
        ];
        let blocks = build_prompt_blocks(&PromptInput {
            chat_guid: "iMessage;-;+15551234567",
            sender: "+15551234567",
            sender_name: Some("Alice"),
            text: "what is this?",
            history: &[],
            attachment_paths: &attachments,
            link: None,
        });

        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0]["type"], "text");
        assert!(blocks[0]["text"]
            .as_str()
            .unwrap()
            .contains("[from=+15551234567][name=Alice][chat=iMessage;-;+15551234567]"));
        assert_eq!(blocks[1]["type"], "image");
        assert_eq!(blocks[1]["mimeType"], "image/png");
        assert_eq!(
            blocks[1]["data"].as_str().unwrap(),
            base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\nfake")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn includes_recent_chat_history_and_out_of_band_cron_reminders() {
        let history = vec![Message {
            id: Some(101),
            guid: "g1".to_string(),
            chat_guid: "iMessage;-;+15551234567".to_string(),
            sender: "+15551234567".to_string(),
            text: "Daily Check-In Reminder\nWhat is one thing you want clarity on today?".to_string(),
            date_received: 1795982407000,
            processed_at: None,
            response_guid: None,
            session_id: None,
            status: "sent".to_string(),
            is_from_me: true,
            gemini_reason: None,
            error_reason: None,
            attachments: vec![],
        }];
        let blocks = build_prompt_blocks(&PromptInput {
            chat_guid: "iMessage;-;+15551234567",
            sender: "+15551234567",
            sender_name: Some("Alice"),
            text: "I want clarity on my schedule this week.",
            history: &history,
            attachment_paths: &[],
            link: None,
        });
        let text = blocks[0]["text"].as_str().unwrap();
        assert!(text.contains("[Recent messages in this chat"));
        assert!(text.contains("Claude ("));
        assert!(text.contains("Daily Check-In Reminder"));
        assert!(text.contains("[Current message]\nI want clarity on my schedule this week."));
    }

    #[tokio::test]
    async fn mock_acp_server_lifecycle_pinning_narration_and_resume() {
        let dir = std::env::temp_dir().join(format!("sink-acp-mock-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let mock_script = dir.join("mock_acp.py");
        let db_path = dir.join("messages.db");
        let state_file = dir.join("state.json");

        std::fs::write(
            &mock_script,
            r#"#!/usr/bin/env python3
import json, sys, pathlib

state_path = pathlib.Path(sys.argv[1])
state = json.loads(state_path.read_text()) if state_path.exists() else {"sessions": {}, "pinned": []}

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params", {})
    if method == "initialize":
        send({"jsonrpc":"2.0","id":mid,"result":{"protocolVersion":1,"agentInfo":{"name":"Mock ACP","version":"0.1"}}})
    elif method == "session/new":
        sid = "sess-1"
        state["sessions"][sid] = {"turns": 0}
        state_path.write_text(json.dumps(state))
        send({"jsonrpc":"2.0","id":mid,"result":{"sessionId":sid,"models":{"currentModelId":"gemini-4-neon-high"}}})
    elif method == "session/resume":
        sid = params["sessionId"]
        if sid in state["sessions"]:
            send({"jsonrpc":"2.0","id":mid,"result":{"sessionId":sid,"models":{"currentModelId":"gemini-4-neon-high"}}})
        else:
            send({"jsonrpc":"2.0","id":mid,"error":{"code":-32002,"message":"not found"}})
    elif method == "session/set_model":
        state["pinned"].append(params["modelId"])
        state_path.write_text(json.dumps(state))
        send({"jsonrpc":"2.0","id":mid,"result":{}})
    elif method == "session/prompt":
        sid = params["sessionId"]
        state["sessions"][sid]["turns"] += 1
        state_path.write_text(json.dumps(state))
        # Emit thought, pre-tool narration, tool call, final text, usage update
        send({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"thinking"}}}})
        send({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Checking..."}}}})
        send({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"tool_call","toolCallId":"t1","name":"run_command","title":"echo hi","status":"in_progress"}}})
        send({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"tool_call_update","toolCallId":"t1","status":"completed"}}})
        send({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":f"Reply #{state['sessions'][sid]['turns']}"}}}})
        send({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"usage_update","used":42000,"size":1048576}}})
        send({"jsonrpc":"2.0","id":mid,"result":{"stopReason":"end_turn","usage":{"inputTokens":100,"outputTokens":10,"totalTokens":110}}})
"#,
        )
        .unwrap();

        let cfg = AcpConfigSection {
            enabled: true,
            binary: "python3".to_string(),
            args: vec![
                mock_script.to_string_lossy().to_string(),
                state_file.to_string_lossy().to_string(),
            ],
            model: Some("gemini-4-neon-medium".to_string()),
            working_dir: Some(dir.clone()),
            session_mode: "shared".to_string(),
            progress_notice_secs: 60,
            turn_timeout_secs: 120,
            auto_compact_pct: 0,
            log_file: None,
            quota_fallback: None,
        };

        let status1 = Arc::new(RwLock::new(LiveStatus::new(
            "acp",
            cfg.model.clone(),
            &cfg.session_mode,
        )));
        let rt1 = AcpRuntime::new(cfg.clone(), dir.clone(), db_path.clone(), status1.clone());
        rt1.start().await.unwrap();

        let res1 = rt1
            .execute_turn(
                PromptInput {
                    chat_guid: "chat-1",
                    sender: "+15550001111",
                    sender_name: Some("Alice"),
                    text: "hello",
                    history: &[],
                    attachment_paths: &[],
                    link: None,
                },
                || async {},
            )
            .await
            .unwrap();
        assert_eq!(res1.response_text, "Reply #1");
        assert_eq!(res1.session_id, "sess-1");
        {
            let st = status1.read().unwrap();
            assert_eq!(st.active_model.as_deref(), Some("gemini-4-neon-medium"));
            assert_eq!(st.context_used, Some(42000));
            assert_eq!(st.turns_completed, 1);
        }
        rt1.shutdown().await;

        // Simulate full daemon restart: fresh runtime must session/resume + re-pin model!
        let status2 = Arc::new(RwLock::new(LiveStatus::new(
            "acp",
            cfg.model.clone(),
            &cfg.session_mode,
        )));
        let rt2 = AcpRuntime::new(cfg, dir.clone(), db_path, status2);
        rt2.start().await.unwrap();
        let res2 = rt2
            .execute_turn(
                PromptInput {
                    chat_guid: "chat-1",
                    sender: "+15550001111",
                    sender_name: Some("Alice"),
                    text: "again",
                    history: &[],
                    attachment_paths: &[],
                    link: None,
                },
                || async {},
            )
            .await
            .unwrap();
        assert_eq!(res2.response_text, "Reply #2");
        assert_eq!(res2.session_id, "sess-1");
        rt2.shutdown().await;

        let state: Value = serde_json::from_str(&std::fs::read_to_string(&state_file).unwrap()).unwrap();
        assert_eq!(
            state["pinned"],
            json!(["gemini-4-neon-medium", "gemini-4-neon-medium"])
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn cancel_active_turn_does_not_deadlock_and_auto_compact_fires() {
        let dir = std::env::temp_dir().join(format!("sink-acp-cancel-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let mock_script = dir.join("mock_cancel.py");
        let db_path = dir.join("messages.db");
        let compact_flag = dir.join("compacted.txt");

        std::fs::write(
            &mock_script,
            r#"#!/usr/bin/env python3
import json, sys, pathlib, threading

compact_flag = pathlib.Path(sys.argv[1])
write_lock = threading.Lock()
in_flight = {}

def send(obj):
    with write_lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

for line in sys.stdin:
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params", {})
    if method == "initialize":
        send({"jsonrpc":"2.0","id":mid,"result":{"protocolVersion":1,"agentInfo":{"name":"Mock ACP","version":"0.1"}}})
    elif method == "session/new":
        send({"jsonrpc":"2.0","id":mid,"result":{"sessionId":"s-cancel","models":{"currentModelId":"gemini-4-neon-medium"}}})
    elif method == "session/set_model":
        send({"jsonrpc":"2.0","id":mid,"result":{}})
    elif method == "session/prompt":
        sid = params["sessionId"]
        txt = params["prompt"][0]["text"]
        if txt == "/compact":
            compact_flag.write_text("yes")
            send({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"usage_update","used":1000,"size":100000}}})
            send({"jsonrpc":"2.0","id":mid,"result":{"stopReason":"end_turn"}})
        elif "WAIT_FOR_CANCEL" in txt:
            in_flight[sid] = mid
            send({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"tool_call","toolCallId":"t1","name":"run_command","title":"sleep 60","status":"in_progress"}}})
        else:
            send({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"usage_update","used":80000,"size":100000}}})
            send({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"OK"}}}})
            send({"jsonrpc":"2.0","id":mid,"result":{"stopReason":"end_turn"}})
    elif method == "session/cancel":
        sid = params["sessionId"]
        pending_id = in_flight.pop(sid, None)
        if pending_id is not None:
            send({"jsonrpc":"2.0","id":pending_id,"result":{"stopReason":"cancelled"}})
"#,
        )
        .unwrap();

        let cfg = AcpConfigSection {
            enabled: true,
            binary: "python3".to_string(),
            args: vec![
                mock_script.to_string_lossy().to_string(),
                compact_flag.to_string_lossy().to_string(),
            ],
            model: Some("gemini-4-neon-medium".to_string()),
            working_dir: Some(dir.clone()),
            session_mode: "shared".to_string(),
            progress_notice_secs: 60,
            turn_timeout_secs: 120,
            auto_compact_pct: 70,
            log_file: None,
            quota_fallback: None,
        };

        let status = Arc::new(RwLock::new(LiveStatus::new(
            "acp",
            cfg.model.clone(),
            &cfg.session_mode,
        )));
        let rt = AcpRuntime::new(cfg, dir.clone(), db_path, status.clone());
        rt.start().await.unwrap();

        // Spawn a turn that blocks until cancelled; cancel it from another task.
        let rt_turn = rt.clone();
        let turn_handle = tokio::spawn(async move {
            rt_turn
                .execute_turn(
                    PromptInput {
                        chat_guid: "chat-1",
                        sender: "+15550001111",
                        sender_name: Some("Alice"),
                        text: "WAIT_FOR_CANCEL",
                        history: &[],
                        attachment_paths: &[],
                        link: None,
                    },
                    || async {},
                )
                .await
        });

        // Wait until live status reports the active tool call.
        for _ in 0..40 {
            if status
                .read()
                .unwrap()
                .active_turn
                .as_ref()
                .and_then(|t| t.current_tool.as_ref())
                .is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(rt.cancel_active_turn().await.unwrap());
        let turn_res = turn_handle.await.unwrap();
        assert!(matches!(turn_res, Err(AcpPromptError::Cancelled)));

        // Next turn pushes usage to 80% -> maybe_auto_compact triggers /compact.
        let ok_res = rt
            .execute_turn(
                PromptInput {
                    chat_guid: "chat-1",
                    sender: "+15550001111",
                    sender_name: Some("Alice"),
                    text: "hi",
                    history: &[],
                    attachment_paths: &[],
                    link: None,
                },
                || async {},
            )
            .await
            .unwrap();
        assert_eq!(ok_res.response_text, "OK");
        rt.maybe_auto_compact(&ok_res.session_id).await;
        assert!(compact_flag.exists());
        assert_eq!(status.read().unwrap().context_used, Some(1000));

        rt.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
