use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{Html, IntoResponse, Json},
    routing::{get, post},
    Router,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tower_http::cors::{Any, CorsLayer};
use tracing::{error, info};

use crate::acp::{
    ActiveExecution, AcpRuntime, LiveStatus, SharedActiveExecution, SharedLiveStatus,
};
use crate::db::Database;
use crate::transcripts::{ExecutionStep, ExecutionSummary, Transcript, TranscriptsDb};

#[derive(Clone)]
pub struct AppState {
    pub db_path: PathBuf,
    pub transcripts_db_path: PathBuf,
    pub live_status: SharedLiveStatus,
    pub active_execution: SharedActiveExecution,
    pub acp: Option<Arc<AcpRuntime>>,
}

pub fn build_router(state: AppState) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    Router::new()
        .route("/", get(index_html))
        .route("/api/messages", get(list_messages))
        .route("/api/messages/:id/execution", get(get_message_execution))
        .route("/api/status", get(get_status))
        .route("/api/active-execution", get(get_active_execution))
        .route("/api/cancel", post(cancel_turn))
        .layer(cors)
        .with_state(Arc::new(state))
}

pub async fn run_server(state: AppState, host: &str, port: u16) {
    let app = build_router(state);

    let addr = format!("{}:{}", host, port);
    info!("Admin panel starting on http://{}", addr);

    let listener = match TcpListener::bind(&addr).await {
        Ok(l) => l,
        Err(e) => {
            error!("Failed to bind web server to {}: {}", addr, e);
            return;
        }
    };

    if let Err(e) = axum::serve(listener, app).await {
        error!("Web server error: {}", e);
    }
}

#[derive(Serialize)]
struct StatusResponse {
    #[serde(flatten)]
    status: LiveStatus,
    server_time_ms: i64,
    can_cancel: bool,
}

async fn get_status(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let status = match state.live_status.read() {
        Ok(guard) => guard.clone(),
        Err(_) => LiveStatus::new("unknown", None, "shared"),
    };
    let can_cancel = state.acp.is_some() && status.active_turn.is_some();
    Json(StatusResponse {
        status,
        server_time_ms: chrono::Utc::now().timestamp_millis(),
        can_cancel,
    })
}

#[derive(Serialize)]
struct ActiveExecutionResponse {
    active: Option<ActiveExecution>,
    server_time_ms: i64,
}

async fn get_active_execution(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let active = state
        .active_execution
        .read()
        .ok()
        .and_then(|guard| guard.clone());
    Json(ActiveExecutionResponse {
        active,
        server_time_ms: chrono::Utc::now().timestamp_millis(),
    })
}

#[derive(Serialize)]
struct CancelResponse {
    cancelled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

async fn cancel_turn(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let Some(ref acp) = state.acp else {
        return (
            StatusCode::BAD_REQUEST,
            Json(CancelResponse {
                cancelled: false,
                error: Some("Cancel is only supported in ACP mode".to_string()),
            }),
        );
    };
    match acp.cancel_active_turn().await {
        Ok(cancelled) => (
            StatusCode::OK,
            Json(CancelResponse {
                cancelled,
                error: None,
            }),
        ),
        Err(e) => {
            error!("Web cancel_turn failed: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(CancelResponse {
                    cancelled: false,
                    error: Some(e.to_string()),
                }),
            )
        }
    }
}

// ============ Messages & Execution API ============

/// One inbound message plus the reply that went back out, if any.
#[derive(Serialize)]
struct Row {
    id: i64,
    guid: String,
    chat_guid: String,
    sender: String,
    text: String,
    date_received: i64,
    processed_at: Option<i64>,
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    /// Text of Claude's reply, resolved through `response_guid`.
    reply: Option<String>,
    /// Why a message failed, or why it was judged not for Claude.
    reason: Option<String>,
    /// Lightweight summary of the persisted execution trace, if recorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    execution: Option<ExecutionSummary>,
    /// True if this row is currently executing in the active live turn.
    is_live: bool,
}

#[derive(Serialize)]
struct MessagesResponse {
    data: Vec<Row>,
    total: i64,
    limit: i64,
    offset: i64,
    /// Per-filter totals for the whole log, independent of the current filter.
    counts: HashMap<String, i64>,
}

#[derive(Deserialize)]
struct ListQuery {
    #[serde(default = "default_limit")]
    limit: i64,
    #[serde(default)]
    offset: i64,
    /// One of: replied, failed, waiting, ignored. Anything else means "all".
    status: Option<String>,
    /// Substring match against the message text.
    q: Option<String>,
}

fn default_limit() -> i64 {
    100
}

/// Map a UI filter onto the raw `status` values stored in the database.
fn statuses_for_filter(filter: &str) -> Option<&'static [&'static str]> {
    match filter {
        "replied" => Some(&["replied"]),
        "failed" => Some(&["failed"]),
        "waiting" => Some(&["pending", "processing", "awaiting_reply"]),
        "ignored" => Some(&["not_for_claude", "skipped"]),
        _ => None,
    }
}

/// Bucket a raw status into the same groups the filter pills use.
fn bucket_for_status(status: &str) -> &'static str {
    match status {
        "replied" => "replied",
        "failed" => "failed",
        "pending" | "processing" | "awaiting_reply" => "waiting",
        _ => "ignored",
    }
}

fn active_guids(active_execution: &SharedActiveExecution) -> Vec<String> {
    let Ok(guard) = active_execution.read() else {
        return Vec::new();
    };
    let Some(ref exec) = *guard else {
        return Vec::new();
    };
    let mut out = exec.batch_guids.clone();
    if !exec.message_guid.is_empty() && !out.contains(&exec.message_guid) {
        out.push(exec.message_guid.clone());
    }
    out
}

async fn list_messages(
    State(state): State<Arc<AppState>>,
    Query(query): Query<ListQuery>,
) -> impl IntoResponse {
    let db_path = state.db_path.clone();
    let transcripts_db_path = state.transcripts_db_path.clone();
    let live_guids = active_guids(&state.active_execution);
    let limit = query.limit.clamp(1, 500);
    let offset = query.offset.max(0);
    let filter = query.status.unwrap_or_default();
    let search = query.q.unwrap_or_default();

    let result = tokio::task::spawn_blocking(move || {
        let db = Database::open(&db_path)?;

        // Only inbound messages. Claude's own outbound rows are reached
        // through response_guid, never listed on their own.
        let mut clauses = vec!["m.is_from_me = 0".to_string()];
        let mut params: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();

        if let Some(statuses) = statuses_for_filter(&filter) {
            let placeholders = vec!["?"; statuses.len()].join(", ");
            clauses.push(format!("m.status IN ({})", placeholders));
            for s in statuses {
                params.push(Box::new(s.to_string()));
            }
        }

        let trimmed = search.trim();
        if !trimmed.is_empty() {
            // ESCAPE so a literal % or _ in the query doesn't act as a wildcard.
            clauses.push("m.text LIKE ? ESCAPE '\\'".to_string());
            let escaped = trimmed
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_");
            params.push(Box::new(format!("%{}%", escaped)));
        }

        let where_clause = format!("WHERE {}", clauses.join(" AND "));

        let count_sql = format!("SELECT COUNT(*) FROM messages m {}", where_clause);
        let param_refs: Vec<&dyn rusqlite::ToSql> = params.iter().map(|p| p.as_ref()).collect();
        let total: i64 = db
            .conn()
            .query_row(&count_sql, param_refs.as_slice(), |row| row.get(0))?;

        let sql = format!(
            r#"SELECT m.id, m.guid, m.chat_guid, m.sender, m.text, m.date_received,
                      m.processed_at, m.status, m.session_id,
                      m.gemini_reason, m.error_reason, r.text
               FROM messages m
               LEFT JOIN messages r ON r.guid = m.response_guid
               {}
               ORDER BY m.date_received DESC
               LIMIT ? OFFSET ?"#,
            where_clause
        );

        let mut all_params: Vec<Box<dyn rusqlite::ToSql>> = params;
        all_params.push(Box::new(limit));
        all_params.push(Box::new(offset));
        let param_refs: Vec<&dyn rusqlite::ToSql> = all_params.iter().map(|p| p.as_ref()).collect();

        let mut stmt = db.conn().prepare(&sql)?;
        let mut rows = stmt
            .query_map(param_refs.as_slice(), |row| {
                let guid: String = row.get(1)?;
                let status: String = row.get(7)?;
                let gemini_reason: Option<String> = row.get(9)?;
                let error_reason: Option<String> = row.get(10)?;

                let reason = match status.as_str() {
                    "failed" => error_reason,
                    "not_for_claude" => gemini_reason,
                    _ => None,
                };

                let is_live = live_guids.iter().any(|g| g == &guid);

                Ok(Row {
                    id: row.get(0)?,
                    guid,
                    chat_guid: row.get(2)?,
                    sender: row.get(3)?,
                    text: row.get(4)?,
                    date_received: row.get(5)?,
                    processed_at: row.get(6)?,
                    status,
                    session_id: row.get(8)?,
                    reply: row.get(11)?,
                    reason,
                    execution: None,
                    is_live,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        // Single indexed batch lookup for execution summaries on this page.
        if !rows.is_empty() && transcripts_db_path.exists() {
            if let Ok(tdb) = TranscriptsDb::open(&transcripts_db_path) {
                let page_guids: Vec<String> = rows.iter().map(|r| r.guid.clone()).collect();
                if let Ok(mut summaries) = tdb.get_summaries_for_guids(&page_guids) {
                    for row in &mut rows {
                        row.execution = summaries.remove(&row.guid);
                    }
                }
            }
        }

        // Whole-log tallies, so the pills keep their numbers while a filter is on.
        let mut counts: HashMap<String, i64> = HashMap::new();
        counts.insert("all".to_string(), 0);
        for key in ["replied", "failed", "waiting", "ignored"] {
            counts.insert(key.to_string(), 0);
        }
        let mut count_stmt = db
            .conn()
            .prepare("SELECT status, COUNT(*) FROM messages WHERE is_from_me = 0 GROUP BY status")?;
        let tallies = count_stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        for tally in tallies {
            let (status, n) = tally?;
            *counts
                .entry(bucket_for_status(&status).to_string())
                .or_insert(0) += n;
            *counts.entry("all".to_string()).or_insert(0) += n;
        }

        Ok::<_, crate::error::SinkError>(MessagesResponse {
            data: rows,
            total,
            limit,
            offset,
            counts,
        })
    })
    .await;

    match result {
        Ok(Ok(resp)) => Json(resp).into_response(),
        Ok(Err(e)) => {
            error!("List messages error: {}", e);
            (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
        }
        Err(e) => {
            error!("List messages task error: {}", e);
            (StatusCode::INTERNAL_SERVER_ERROR, "Internal error").into_response()
        }
    }
}

#[derive(Serialize)]
struct MessageDetail {
    id: i64,
    guid: String,
    chat_guid: String,
    sender: String,
    text: String,
    date_received: i64,
    processed_at: Option<i64>,
    status: String,
    session_id: Option<String>,
    reply: Option<String>,
    reason: Option<String>,
    attachments: Vec<Value>,
}

#[derive(Serialize)]
struct ExecutionRecord {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rev: Option<u64>,
    backend: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    working_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stop_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status_text: Option<String>,
    duration_ms: i64,
    created_at: i64,
    tool_calls_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    input_tokens: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_tokens: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    thought_tokens: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cached_read_tokens: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_tokens: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    context_used: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    context_size: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cost_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    num_turns: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    thinking: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    live_reply: Option<String>,
    steps: Vec<ExecutionStep>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt_sent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    raw_stdout: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    raw_stderr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_text: Option<String>,
}

#[derive(Serialize)]
struct ExecutionDetailResponse {
    found: bool,
    live: bool,
    server_time_ms: i64,
    message: MessageDetail,
    execution: Option<ExecutionRecord>,
}

fn execution_from_active(exec: &ActiveExecution, now_ms: i64) -> ExecutionRecord {
    ExecutionRecord {
        id: None,
        rev: Some(exec.rev),
        backend: exec.backend.clone(),
        model: exec.model.clone(),
        session_id: exec.session_id.clone(),
        working_dir: None,
        stop_reason: Some("in_progress".to_string()),
        status_text: Some(exec.status_text.clone()),
        duration_ms: (now_ms - exec.started_at_ms).max(0),
        created_at: exec.started_at_ms,
        tool_calls_count: exec.tool_calls_count as usize,
        input_tokens: None,
        output_tokens: None,
        thought_tokens: None,
        cached_read_tokens: None,
        total_tokens: None,
        context_used: exec.context_used.map(|v| v as i64),
        context_size: exec.context_size.map(|v| v as i64),
        cost_usd: None,
        num_turns: None,
        thinking: (!exec.thinking.trim().is_empty()).then(|| exec.thinking.clone()),
        live_reply: (!exec.live_reply.is_empty()).then(|| exec.live_reply.clone()),
        steps: exec.steps.clone(),
        prompt_sent: (!exec.prompt_sent.trim().is_empty()).then(|| exec.prompt_sent.clone()),
        raw_stdout: None,
        raw_stderr: None,
        exit_code: None,
        error_text: None,
    }
}

fn execution_from_transcript(t: Transcript) -> ExecutionRecord {
    let steps: Vec<ExecutionStep> = t
        .steps_json
        .as_deref()
        .and_then(|s| serde_json::from_str::<Vec<ExecutionStep>>(s).ok())
        .unwrap_or_default();

    let tool_calls_from_steps = steps
        .iter()
        .filter(|s| matches!(s, ExecutionStep::ToolCall { .. }))
        .count();

    // Enrich historical Claude CLI rows whose raw_stdout is the CLI JSON envelope.
    let mut backend = t.backend.clone();
    let mut model = t.claude_model.clone().filter(|s| !s.is_empty());
    let mut stop_reason = t.stop_reason.clone();
    let mut cost_usd = t.cost_usd;
    let mut cached_read_tokens = t.cached_read_tokens;
    let mut num_turns: Option<i64> = None;

    if backend.is_none() {
        if let Ok(json) = serde_json::from_str::<Value>(&t.raw_stdout) {
            if json.get("type").and_then(Value::as_str) == Some("result") {
                backend = Some("claude".to_string());
                if model.is_none() {
                    model = json
                        .get("modelUsage")
                        .and_then(Value::as_object)
                        .and_then(|m| m.keys().next().cloned());
                }
                if stop_reason.is_none() {
                    stop_reason = json
                        .get("stop_reason")
                        .and_then(Value::as_str)
                        .map(String::from);
                }
                if cost_usd.is_none() {
                    cost_usd = json.get("total_cost_usd").and_then(Value::as_f64);
                }
                if cached_read_tokens.is_none() {
                    cached_read_tokens = json
                        .pointer("/usage/cache_read_input_tokens")
                        .and_then(Value::as_i64);
                }
                num_turns = json.get("num_turns").and_then(Value::as_i64);
            }
        }
    }

    let tool_calls_count = t
        .tool_calls_count
        .map(|n| n.max(0) as usize)
        .unwrap_or(tool_calls_from_steps);

    let show_raw_stdout = match backend.as_deref() {
        Some("acp") => false,
        _ => !t.raw_stdout.trim().is_empty(),
    };

    ExecutionRecord {
        id: t.id,
        rev: None,
        backend: backend.unwrap_or_else(|| "claude".to_string()),
        model,
        session_id: t.session_id,
        working_dir: (!t.working_dir.is_empty()).then_some(t.working_dir),
        stop_reason,
        status_text: None,
        duration_ms: t.duration_ms,
        created_at: t.created_at,
        tool_calls_count,
        input_tokens: t.input_tokens,
        output_tokens: t.output_tokens,
        thought_tokens: t.thought_tokens,
        cached_read_tokens,
        total_tokens: t.total_tokens,
        context_used: t.context_used,
        context_size: t.context_size,
        cost_usd,
        num_turns,
        thinking: t.thinking.filter(|s| !s.trim().is_empty()),
        live_reply: None,
        steps,
        prompt_sent: (!t.prompt_sent.trim().is_empty()).then_some(t.prompt_sent),
        raw_stdout: show_raw_stdout.then_some(t.raw_stdout),
        raw_stderr: t.raw_stderr.filter(|s| !s.trim().is_empty()),
        exit_code: Some(t.exit_code),
        error_text: t.error_text.filter(|s| !s.trim().is_empty()),
    }
}

async fn get_message_execution(
    State(state): State<Arc<AppState>>,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    let db_path = state.db_path.clone();
    let transcripts_db_path = state.transcripts_db_path.clone();
    let active_snapshot = state.active_execution.read().ok().and_then(|g| g.clone());
    let now_ms = chrono::Utc::now().timestamp_millis();

    let result = tokio::task::spawn_blocking(move || {
        let db = Database::open(&db_path)?;
        let msg_opt = db
            .conn()
            .query_row(
                r#"SELECT m.id, m.guid, m.chat_guid, m.sender, m.text, m.date_received,
                          m.processed_at, m.status, m.session_id, m.gemini_reason,
                          m.error_reason, m.attachments_json, r.text
                   FROM messages m
                   LEFT JOIN messages r ON r.guid = m.response_guid
                   WHERE m.id = ?1 AND m.is_from_me = 0"#,
                [id],
                |row| {
                    let status: String = row.get(7)?;
                    let gemini_reason: Option<String> = row.get(9)?;
                    let error_reason: Option<String> = row.get(10)?;
                    let reason = match status.as_str() {
                        "failed" => error_reason,
                        "not_for_claude" => gemini_reason,
                        _ => None,
                    };
                    let attachments: Vec<Value> = row
                        .get::<_, Option<String>>(11)?
                        .and_then(|s| serde_json::from_str(&s).ok())
                        .unwrap_or_default();
                    Ok(MessageDetail {
                        id: row.get(0)?,
                        guid: row.get(1)?,
                        chat_guid: row.get(2)?,
                        sender: row.get(3)?,
                        text: row.get(4)?,
                        date_received: row.get(5)?,
                        processed_at: row.get(6)?,
                        status,
                        session_id: row.get(8)?,
                        reply: row.get(12)?,
                        reason,
                        attachments,
                    })
                },
            )
            .ok();

        let Some(message) = msg_opt else {
            return Ok::<_, crate::error::SinkError>(None);
        };

        if let Some(ref exec) = active_snapshot {
            let matches_live = exec.message_guid == message.guid
                || exec.batch_guids.iter().any(|g| g == &message.guid);
            if matches_live {
                return Ok(Some(ExecutionDetailResponse {
                    found: true,
                    live: true,
                    server_time_ms: now_ms,
                    message,
                    execution: Some(execution_from_active(exec, now_ms)),
                }));
            }
        }

        let transcript = if transcripts_db_path.exists() {
            let tdb = TranscriptsDb::open(&transcripts_db_path)?;
            tdb.get_transcript_by_message_guid(&message.guid)?
        } else {
            None
        };

        let execution = transcript.map(execution_from_transcript);
        Ok(Some(ExecutionDetailResponse {
            found: execution.is_some(),
            live: false,
            server_time_ms: now_ms,
            message,
            execution,
        }))
    })
    .await;

    match result {
        Ok(Ok(Some(resp))) => Json(resp).into_response(),
        Ok(Ok(None)) => (StatusCode::NOT_FOUND, "Message not found").into_response(),
        Ok(Err(e)) => {
            error!("Get message execution error: {}", e);
            (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
        }
        Err(e) => {
            error!("Get message execution task error: {}", e);
            (StatusCode::INTERNAL_SERVER_ERROR, "Internal error").into_response()
        }
    }
}

async fn index_html() -> Html<&'static str> {
    Html(ADMIN_HTML)
}

const ADMIN_HTML: &str = r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>sink</title>
<style>
  :root {
    --paper:    #FCFBF9;
    --card:     #FFFFFF;
    --well:     #F5F3EE;
    --well-top: #EFECE5;
    --ink:      #141821;
    --muted:    #636B78;
    --rule:     #E4E6EB;
    --rule-sub: #ECEAE3;
    --signal:   #0B84FF;
    --ok:       #1E8E5A;
    --alert:    #C0392B;
    --hold:     #B07A12;
    --quiet:    #9AA1AC;

    --sans: ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
    --mono: ui-monospace, "SF Mono", "JetBrains Mono", "Cascadia Code", Menlo, Consolas, monospace;
  }

  @media (prefers-color-scheme: dark) {
    :root {
      --paper:    #0E1116;
      --card:     #151A21;
      --well:     #11151B;
      --well-top: #1B222C;
      --ink:      #E7EAEF;
      --muted:    #98A0AC;
      --rule:     #242B35;
      --rule-sub: #222933;
      --signal:   #3B9DFF;
      --ok:       #34C77B;
      --alert:    #E5705F;
      --hold:     #D9A441;
      --quiet:    #6B7381;
    }
  }

  * { box-sizing: border-box; }

  body {
    margin: 0;
    background: var(--paper);
    color: var(--ink);
    font-family: var(--sans);
    font-size: 15px;
    line-height: 1.5;
    -webkit-font-smoothing: antialiased;
  }

  .shell { max-width: 1080px; margin: 0 auto; padding: 0 20px 96px; }

  /* ---- header ---------------------------------------------------- */

  header {
    display: flex;
    align-items: baseline;
    gap: 14px;
    padding: 30px 0 18px;
    flex-wrap: wrap;
  }

  h1 {
    font-family: var(--mono);
    font-size: 19px;
    font-weight: 600;
    letter-spacing: -0.02em;
    margin: 0;
  }
  .backend-arrow {
    color: var(--quiet);
    font-weight: 400;
  }

  .tally {
    font-family: var(--mono);
    font-size: 12.5px;
    color: var(--muted);
    margin-right: auto;
  }

  button.ghost {
    font-family: var(--mono);
    font-size: 12px;
    color: var(--muted);
    background: none;
    border: 1px solid var(--rule);
    border-radius: 7px;
    padding: 5px 11px;
    cursor: pointer;
  }
  button.ghost:hover { color: var(--ink); border-color: var(--quiet); }

  button.mini {
    font-family: var(--mono);
    font-size: 11px;
    color: var(--muted);
    background: none;
    border: 1px solid var(--rule);
    border-radius: 5px;
    padding: 2px 7px;
    cursor: pointer;
  }
  button.mini:hover { color: var(--ink); border-color: var(--quiet); }

  button.danger {
    font-family: var(--mono);
    font-size: 12px;
    color: var(--alert);
    background: none;
    border: 1px solid color-mix(in srgb, var(--alert) 45%, var(--rule));
    border-radius: 7px;
    padding: 3px 10px;
    cursor: pointer;
    white-space: nowrap;
  }
  button.danger:hover { background: color-mix(in srgb, var(--alert) 10%, transparent); }
  button.danger:disabled { opacity: 0.5; cursor: default; }

  /* ---- live status & execution strip ----------------------------- */

  .live {
    border: 1px solid var(--rule);
    border-radius: 11px;
    background: var(--card);
    padding: 11px 15px;
    margin-bottom: 16px;
    font-family: var(--mono);
    font-size: 12px;
    color: var(--muted);
  }
  .live-top {
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
  }
  .dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: var(--quiet);
    flex: 0 0 auto;
  }
  .live[data-state="idle"] .dot { background: var(--ok); }
  .live[data-state="running"] .dot,
  .live[data-state="compacting"] .dot,
  .live[data-state="starting"] .dot,
  .live[data-state="restarting"] .dot { background: var(--hold); }
  .live[data-state="disconnected"] .dot,
  .live[data-state="error"] .dot { background: var(--alert); }

  @media (prefers-reduced-motion: no-preference) {
    .live[data-state="running"] .dot,
    .live[data-state="compacting"] .dot,
    .tool-glyph.running {
      animation: pulse 1.6s ease-in-out infinite;
    }
    @keyframes pulse {
      0%, 100% { opacity: 1; }
      50% { opacity: 0.35; }
    }
  }

  .live-state { color: var(--ink); font-weight: 600; }
  .live-sep { color: var(--rule); }
  .live-model { color: var(--ink); }
  .live-meta { margin-left: auto; color: var(--quiet); }

  .ctx-bar {
    display: inline-block;
    width: 48px;
    height: 5px;
    border-radius: 99px;
    background: var(--rule);
    overflow: hidden;
    vertical-align: middle;
    margin-left: 4px;
  }
  .ctx-fill {
    display: block;
    height: 100%;
    background: var(--signal);
  }
  .ctx-fill.warn { background: var(--hold); }

  .live-turn {
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
    border-top: 1px solid var(--rule);
    margin-top: 10px;
    padding-top: 10px;
  }
  .live-turn-who { color: var(--ink); font-weight: 600; }
  .live-turn-text {
    font-family: var(--sans);
    font-size: 13.5px;
    color: var(--ink);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    max-width: 460px;
  }
  .live-tool {
    color: var(--hold);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    max-width: 360px;
  }
  .live-turn-right {
    margin-left: auto;
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .live-err {
    border-top: 1px solid var(--rule);
    margin-top: 9px;
    padding-top: 9px;
    color: var(--alert);
    overflow-wrap: anywhere;
  }

  .live-reply {
    margin-top: 10px;
    border-left: 2px solid var(--signal);
    padding: 6px 0 6px 12px;
    font-family: var(--sans);
    font-size: 14px;
    color: var(--ink);
  }
  .live-reply-label {
    display: block;
    font-family: var(--mono);
    font-size: 11px;
    color: var(--signal);
    margin-bottom: 4px;
  }
  .live-reply-body {
    white-space: pre-wrap;
    overflow-wrap: anywhere;
  }

  /* ---- execution details panel (shared by live card & rows) ------ */

  .exec-meta {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px 12px;
    margin-top: 12px;
    padding: 7px 10px;
    background: var(--well);
    border: 1px solid var(--rule-sub);
    border-radius: 7px;
    font-family: var(--mono);
    font-size: 11.5px;
    color: var(--muted);
  }
  .exec-meta strong { color: var(--ink); font-weight: 600; }
  .exec-meta .bad-count { color: var(--alert); font-weight: 600; }
  .exec-meta .sid-btn {
    font-family: var(--mono);
    font-size: 11px;
    color: var(--muted);
    background: none;
    border: 0;
    padding: 0;
    cursor: pointer;
    text-decoration: underline dotted;
  }
  .exec-meta .sid-btn:hover { color: var(--ink); }

  .exec-details {
    margin-top: 10px;
    background: var(--well);
    border: 1px solid var(--rule-sub);
    border-radius: 8px;
    padding: 7px 11px;
    font-family: var(--sans);
  }
  .exec-details > summary {
    list-style: none;
    cursor: pointer;
    font-family: var(--mono);
    font-size: 12px;
    color: var(--muted);
    display: flex;
    align-items: center;
    gap: 6px;
    user-select: none;
    padding: 2px 0;
  }
  .exec-details > summary::-webkit-details-marker { display: none; }
  .exec-details > summary::before {
    content: "▸";
    color: var(--signal);
    font-size: 12px;
  }
  .exec-details[open] > summary::before { content: "▾"; }
  .exec-details > summary:hover { color: var(--ink); }

  .exec-tabs {
    display: flex;
    align-items: center;
    gap: 6px;
    flex-wrap: wrap;
    margin: 9px 0 8px;
    padding-bottom: 8px;
    border-bottom: 1px solid var(--rule);
  }
  .exec-tab {
    font-family: var(--mono);
    font-size: 11.5px;
    color: var(--muted);
    background: none;
    border: 1px solid transparent;
    border-radius: 6px;
    padding: 3px 9px;
    cursor: pointer;
  }
  .exec-tab:hover { color: var(--ink); background: var(--well-top); }
  .exec-tab.active {
    color: var(--ink);
    background: var(--card);
    border-color: var(--rule);
    font-weight: 600;
  }
  .exec-tabs-right {
    margin-left: auto;
    display: flex;
    gap: 6px;
    align-items: center;
  }

  .steps-list {
    display: flex;
    flex-direction: column;
    gap: 7px;
    max-height: 520px;
    overflow-y: auto;
    padding-right: 2px;
  }

  .step-thought {
    padding: 8px 11px;
    background: var(--card);
    border: 1px solid var(--rule);
    border-left: 2px solid var(--quiet);
    border-radius: 6px;
    font-family: var(--mono);
    font-size: 12px;
    line-height: 1.5;
    color: var(--muted);
    white-space: pre-wrap;
    overflow-wrap: anywhere;
  }
  .step-label {
    display: flex;
    justify-content: space-between;
    font-family: var(--mono);
    font-size: 10.5px;
    color: var(--quiet);
    margin-bottom: 4px;
    text-transform: uppercase;
    letter-spacing: 0.04em;
  }

  .step-msg {
    padding: 8px 11px;
    background: var(--card);
    border: 1px solid var(--rule);
    border-left: 2px solid var(--hold);
    border-radius: 6px;
    font-family: var(--sans);
    font-size: 13.5px;
    color: var(--ink);
    white-space: pre-wrap;
    overflow-wrap: anywhere;
  }

  .step-plan {
    padding: 8px 11px;
    background: var(--card);
    border: 1px solid var(--rule);
    border-radius: 6px;
    font-family: var(--mono);
    font-size: 12px;
    color: var(--ink);
  }
  .step-plan ul { margin: 4px 0 0; padding: 0; list-style: none; }
  .step-plan li { padding: 2px 0; display: flex; gap: 8px; }
  .step-plan .p-done { color: var(--ok); }
  .step-plan .p-in_progress { color: var(--hold); }
  .step-plan .p-pending { color: var(--quiet); }

  .step-note {
    text-align: center;
    font-family: var(--mono);
    font-size: 11.5px;
    color: var(--quiet);
    padding: 4px 0;
  }

  .step-tool {
    background: var(--card);
    border: 1px solid var(--rule);
    border-radius: 7px;
    overflow: hidden;
  }
  .step-tool[data-status="failed"] {
    border-color: color-mix(in srgb, var(--alert) 45%, var(--rule));
  }
  .step-tool[data-status="in_progress"] {
    border-color: color-mix(in srgb, var(--hold) 50%, var(--rule));
  }
  .step-tool > summary {
    list-style: none;
    cursor: pointer;
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 6px 10px;
    font-family: var(--mono);
    font-size: 12px;
    color: var(--ink);
  }
  .step-tool > summary::-webkit-details-marker { display: none; }
  .step-tool > summary:hover { background: color-mix(in srgb, var(--signal) 4%, transparent); }

  .tool-glyph { flex: 0 0 auto; font-size: 12px; width: 14px; text-align: center; }
  .tool-glyph.completed { color: var(--ok); }
  .tool-glyph.failed { color: var(--alert); }
  .tool-glyph.cancelled { color: var(--quiet); }
  .tool-glyph.running { color: var(--hold); }

  .tool-name {
    flex: 0 0 auto;
    font-weight: 600;
    color: var(--ink);
    background: var(--well);
    border: 1px solid var(--rule);
    border-radius: 4px;
    padding: 1px 6px;
    font-size: 11px;
  }
  .tool-summary {
    flex: 1 1 auto;
    min-width: 0;
    color: var(--muted);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .step-tool[open] .tool-summary { white-space: normal; overflow-wrap: anywhere; }
  .tool-right {
    flex: 0 0 auto;
    display: flex;
    align-items: center;
    gap: 6px;
    color: var(--quiet);
    font-size: 11px;
    white-space: nowrap;
  }
  .exit-bad {
    color: var(--alert);
    font-weight: 600;
  }
  .tool-io {
    border-top: 1px solid var(--rule);
    padding: 8px 10px 10px;
    background: var(--well);
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .io-section-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-family: var(--mono);
    font-size: 10.5px;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--quiet);
    margin-bottom: 4px;
  }

  .code-block, .trace-log {
    margin: 0;
    padding: 8px 10px;
    background: var(--card);
    border: 1px solid var(--rule);
    border-radius: 6px;
    font-family: var(--mono);
    font-size: 11.5px;
    line-height: 1.48;
    color: var(--ink);
    white-space: pre-wrap;
    overflow-wrap: anywhere;
    max-height: 280px;
    overflow-y: auto;
  }
  .trace-log {
    color: var(--muted);
    max-height: 460px;
    line-height: 1.55;
  }
  .code-block.err {
    border-color: color-mix(in srgb, var(--alert) 45%, var(--rule));
  }

  .exec-empty {
    font-family: var(--mono);
    font-size: 12px;
    color: var(--quiet);
    padding: 8px 2px 2px;
  }

  /* ---- controls -------------------------------------------------- */

  .controls {
    display: flex;
    gap: 10px;
    align-items: center;
    flex-wrap: wrap;
    padding-bottom: 16px;
  }

  #search {
    flex: 1 1 220px;
    min-width: 0;
    font-family: var(--sans);
    font-size: 14px;
    color: var(--ink);
    background: var(--card);
    border: 1px solid var(--rule);
    border-radius: 8px;
    padding: 9px 12px;
  }
  #search::placeholder { color: var(--quiet); }
  #search:focus-visible { outline: 2px solid var(--signal); outline-offset: 1px; border-color: transparent; }

  .pills { display: flex; gap: 6px; flex-wrap: wrap; }

  .pill {
    font-family: var(--mono);
    font-size: 12.5px;
    color: var(--muted);
    background: none;
    border: 1px solid var(--rule);
    border-radius: 999px;
    padding: 6px 13px;
    cursor: pointer;
    white-space: nowrap;
  }
  .pill:hover { color: var(--ink); }
  .pill[aria-pressed="true"] {
    color: var(--paper);
    background: var(--ink);
    border-color: var(--ink);
  }
  .pill .n { opacity: 0.6; margin-left: 5px; }

  /* ---- the list -------------------------------------------------- */

  .log {
    border: 1px solid var(--rule);
    border-radius: 12px;
    background: var(--card);
    overflow: hidden;
  }

  .row + .row { border-top: 1px solid var(--rule); }

  .row-head {
    display: grid;
    grid-template-columns: 3px 112px 152px 1fr auto auto;
    align-items: center;
    gap: 12px;
    width: 100%;
    padding: 0 16px 0 0;
    background: none;
    border: 0;
    font: inherit;
    color: inherit;
    text-align: left;
    cursor: pointer;
  }
  .row-head:hover { background: color-mix(in srgb, var(--signal) 5%, transparent); }
  .row-head:focus-visible { outline: 2px solid var(--signal); outline-offset: -2px; }

  .edge { align-self: stretch; background: var(--quiet); }
  .row[data-tone="replied"] .edge { background: var(--signal); }
  .row[data-tone="failed"]  .edge { background: var(--alert); }
  .row[data-tone="waiting"] .edge { background: var(--hold); }

  .ts, .who {
    font-family: var(--mono);
    font-size: 12px;
    color: var(--muted);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .ts { padding: 14px 0 14px 13px; }

  .what {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    padding: 14px 0;
  }
  .row.open .what { white-space: normal; overflow-wrap: anywhere; }
  .what:empty::before { content: "(no text — attachment or link)"; color: var(--quiet); }

  .exec-badge {
    font-family: var(--mono);
    font-size: 11px;
    color: var(--muted);
    background: var(--well);
    border: 1px solid var(--rule);
    border-radius: 999px;
    padding: 2px 8px;
    white-space: nowrap;
  }
  .exec-badge.live-badge {
    color: var(--hold);
    border-color: color-mix(in srgb, var(--hold) 50%, var(--rule));
  }
  .exec-badge:empty { display: none; }

  .chip {
    font-family: var(--mono);
    font-size: 11px;
    letter-spacing: 0.02em;
    color: var(--quiet);
    white-space: nowrap;
  }
  .row[data-tone="replied"] .chip { color: var(--signal); }
  .row[data-tone="failed"]  .chip { color: var(--alert); }
  .row[data-tone="waiting"] .chip { color: var(--hold); }

  /* ---- expanded body --------------------------------------------- */

  .row-body { padding: 0 16px 18px 28px; }

  .reply {
    border-left: 2px solid var(--signal);
    padding-left: 14px;
  }
  .reply .lat {
    display: block;
    font-family: var(--mono);
    font-size: 11.5px;
    color: var(--muted);
    margin-bottom: 6px;
  }
  .reply p {
    margin: 0;
    white-space: pre-wrap;
    overflow-wrap: anywhere;
  }

  .note {
    border-left: 2px solid var(--rule);
    padding-left: 14px;
    color: var(--muted);
    font-size: 14px;
    white-space: pre-wrap;
    overflow-wrap: anywhere;
  }
  .note.bad { border-left-color: var(--alert); }
  .note .lat {
    display: block;
    font-family: var(--mono);
    font-size: 11.5px;
    color: var(--muted);
    margin-bottom: 6px;
  }
  .note code {
    font-family: var(--mono);
    font-size: 12.5px;
  }

  /* ---- states ---------------------------------------------------- */

  .empty, .status-line {
    text-align: center;
    color: var(--muted);
    font-family: var(--mono);
    font-size: 13px;
    padding: 44px 20px;
  }
  .empty button {
    display: block;
    margin: 12px auto 0;
    font-family: var(--mono);
    font-size: 13px;
    color: var(--signal);
    background: none;
    border: 0;
    cursor: pointer;
    text-decoration: underline;
  }

  .more { text-align: center; padding: 18px 0 0; }

  @media (max-width: 760px) {
    .row-head {
      grid-template-columns: 3px 1fr auto;
      grid-template-areas:
        "edge ts   chip"
        "edge who  badge"
        "edge what what";
      gap: 0 10px;
      padding-bottom: 12px;
    }
    .edge       { grid-area: edge; }
    .ts         { grid-area: ts;    padding: 12px 0 0 13px; }
    .who        { grid-area: who;   padding-left: 13px; }
    .what       { grid-area: what;  padding: 4px 0 0 13px; white-space: normal; }
    .exec-badge { grid-area: badge; }
    .chip       { grid-area: chip;  padding-top: 12px; }
    .row-body   { padding-left: 14px; }
    .live-turn-text { max-width: 100%; white-space: normal; }
    .live-tool { max-width: 100%; }
  }

  @media (prefers-reduced-motion: no-preference) {
    .row-head { transition: background 120ms ease; }
  }
</style>
</head>
<body>
<div class="shell">

  <header>
    <h1>sink <span class="backend-arrow" id="backend-arrow">⟶ agent</span></h1>
    <span class="tally" id="tally">loading…</span>
    <button class="ghost" id="refresh">refresh</button>
  </header>

  <section class="live" id="live" data-state="starting" aria-live="polite">
    <div class="live-top">
      <span class="dot" aria-hidden="true"></span>
      <span class="live-state">checking status…</span>
    </div>
  </section>

  <div class="controls">
    <input id="search" type="search" placeholder="Search message text" autocomplete="off" aria-label="Search message text">
    <div class="pills" id="pills" role="group" aria-label="Filter by outcome"></div>
  </div>

  <div class="log" id="log">
    <div class="status-line">Loading messages…</div>
  </div>

  <div class="more" id="more"></div>

</div>

<script>
const FILTERS = [
  { key: '',        label: 'all' },
  { key: 'replied', label: 'replied' },
  { key: 'failed',  label: 'failed' },
  { key: 'waiting', label: 'waiting' },
  { key: 'ignored', label: 'ignored' },
];

const STATUS = {
  replied:        { label: 'replied', tone: 'replied' },
  sent:           { label: 'sent',    tone: 'replied' },
  failed:         { label: 'failed',  tone: 'failed'  },
  pending:        { label: 'waiting', tone: 'waiting' },
  processing:     { label: 'running', tone: 'waiting' },
  awaiting_reply: { label: 'waiting for reply', tone: 'waiting' },
  skipped:        { label: 'skipped', tone: 'ignored' },
  not_for_claude: { label: 'ignored', tone: 'ignored' },
};

const PAGE = 100;

let filter = '';
let search = '';
let offset = 0;
let total  = 0;
let rows   = [];

// Track expanded message rows & per-panel UI state so live polls / refreshes
// never collapse what the operator is reading or yank scroll positions.
const openRowIds = new Set();
const rowUiState = new Map(); // rowId -> { tab, openTools: Set, expandAll, execOpen }
const rowExecCache = new Map(); // rowId -> ExecutionDetailResponse

const liveUi = {
  turnKey: null,
  lastRev: -1,
  userCollapsed: false,
  tab: 'steps',
  openTools: new Set(),
  expandAll: false,
  data: null,
  serverOffsetMs: 0,
};

const $log    = document.getElementById('log');
const $more   = document.getElementById('more');
const $tally  = document.getElementById('tally');
const $pills  = document.getElementById('pills');
const $search = document.getElementById('search');
const $live   = document.getElementById('live');
const $arrow  = document.getElementById('backend-arrow');

let prevLiveState = null;
let prevTurnsCompleted = null;
let statusTimer = null;
let lastStatus = null;

const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => (
  { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]
));

function fmtTokens(n) {
  if (n == null) return '';
  if (n >= 1000000) return (n / 1000000).toFixed(1).replace(/\.0$/, '') + 'M';
  if (n >= 1000) return (n / 1000).toFixed(1).replace(/\.0$/, '') + 'k';
  return String(n);
}

function when(ms) {
  const d = new Date(ms);
  const now = new Date();
  const time = d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false });
  if (d.toDateString() === now.toDateString()) return time;
  return d.toLocaleDateString([], { month: 'short', day: '2-digit' }) + ' ' + time;
}

function took(ms) {
  if (ms == null || ms < 0) return null;
  if (ms < 1000) return ms + 'ms';
  const sec = Math.round(ms / 1000);
  if (sec < 60) return sec + 's';
  if (sec < 3600) return Math.floor(sec / 60) + 'm ' + (sec % 60) + 's';
  return Math.floor(sec / 3600) + 'h ' + Math.floor((sec % 3600) / 60) + 'm';
}

function relOffset(stepTs, startTs) {
  if (!stepTs || !startTs) return '';
  const d = Math.max(0, stepTs - startTs);
  return '+' + (took(d) || '0s');
}

function isNearBottom(el, slack = 28) {
  if (!el) return false;
  return (el.scrollHeight - el.scrollTop - el.clientHeight) <= slack;
}

function copyText(text, btn) {
  if (!navigator.clipboard) return;
  navigator.clipboard.writeText(text).then(() => {
    if (!btn) return;
    const prev = btn.textContent;
    btn.textContent = 'copied';
    setTimeout(() => { btn.textContent = prev; }, 1200);
  }).catch(() => {});
}

function getRowUi(id, exec) {
  let ui = rowUiState.get(id);
  if (!ui) {
    const defaultTab = exec && exec.steps && exec.steps.length
      ? 'steps'
      : (exec && exec.thinking ? 'trace' : (exec && exec.prompt_sent ? 'prompt' : 'raw'));
    ui = { tab: defaultTab, openTools: new Set(), expandAll: false, execOpen: true };
    rowUiState.set(id, ui);
  }
  return ui;
}

// ============ Shared Execution Details Renderer ============

function prettyIfJson(s) {
  if (!s) return '';
  const t = s.trim();
  if ((t.startsWith('{') && t.endsWith('}')) || (t.startsWith('[') && t.endsWith(']'))) {
    try { return JSON.stringify(JSON.parse(t), null, 2); } catch (_) {}
  }
  return s;
}

function availableTabs(exec) {
  const tabs = [];
  const stepCount = (exec.steps || []).length;
  if (stepCount > 0) tabs.push({ key: 'steps', label: `Steps (${stepCount})` });
  if (exec.thinking) tabs.push({ key: 'trace', label: 'Trace' });
  if (exec.prompt_sent) tabs.push({ key: 'prompt', label: 'Prompt' });
  if (exec.raw_stdout || exec.raw_stderr) tabs.push({ key: 'raw', label: 'Raw' });
  if (!tabs.length) tabs.push({ key: 'steps', label: 'Steps (0)' });
  return tabs;
}

function renderStepHtml(step, idx, startedAt, uiState, nowMs) {
  const offset = relOffset(step.ts_ms || step.started_at_ms, startedAt);

  if (step.kind === 'thought') {
    return `<div class="step-thought">` +
      `<div class="step-label"><span>thought</span><span>${esc(offset)}</span></div>` +
      `${esc(step.text)}</div>`;
  }

  if (step.kind === 'message') {
    const tag = step.intermediate ? 'pre-tool narration (filtered from iMessage)' : 'assistant message';
    return `<div class="step-msg">` +
      `<div class="step-label"><span>${esc(tag)}</span><span>${esc(offset)}</span></div>` +
      `${esc(step.text)}</div>`;
  }

  if (step.kind === 'plan') {
    const items = (step.entries || []).map(e => {
      const g = e.status === 'completed' || e.status === 'done' ? '✓' : (e.status === 'in_progress' ? '●' : '○');
      const cls = e.status === 'completed' || e.status === 'done' ? 'p-done' : (e.status === 'in_progress' ? 'p-in_progress' : 'p-pending');
      return `<li class="${cls}"><span>${g}</span><span>${esc(e.content)}</span></li>`;
    }).join('');
    return `<div class="step-plan">` +
      `<div class="step-label"><span>plan</span><span>${esc(offset)}</span></div>` +
      `<ul>${items}</ul></div>`;
  }

  if (step.kind === 'note') {
    return `<div class="step-note">${esc(step.text)}</div>`;
  }

  if (step.kind === 'tool_call') {
    const toolKey = step.id || ('idx-' + idx);
    const isOpen = uiState.expandAll || uiState.openTools.has(toolKey);
    const status = step.status || 'in_progress';
    const isRunning = status === 'in_progress' || status === 'pending';
    const glyph = status === 'completed' ? '✓'
      : (status === 'failed' ? '✗'
      : (status === 'cancelled' ? '⊘' : '●'));
    const glyphCls = isRunning ? 'running' : status;
    const summaryText = step.summary || step.title || '';
    let durStr = '';
    if (step.duration_ms != null) {
      durStr = took(step.duration_ms) || '0ms';
    } else if (isRunning && step.started_at_ms) {
      durStr = took(Math.max(0, nowMs - step.started_at_ms)) || '0s';
    }
    const exitHtml = (step.exit_code != null && step.exit_code !== 0)
      ? `<span class="exit-bad">exit ${esc(step.exit_code)}</span>` : '';

    const hasIo = !!(step.input || step.output);
    let ioHtml = '';
    if (hasIo) {
      const inputPart = step.input
        ? `<div><div class="io-section-head"><span>Input</span><button type="button" class="mini" data-copy-io="input" data-step-idx="${idx}">copy</button></div><pre class="code-block">${esc(step.input)}</pre></div>`
        : '';
      const outErrCls = (status === 'failed' || (step.exit_code != null && step.exit_code !== 0)) ? ' err' : '';
      const outputPart = step.output
        ? `<div><div class="io-section-head"><span>Output${step.exit_code != null ? ` (exit ${esc(step.exit_code)})` : ''}</span><button type="button" class="mini" data-copy-io="output" data-step-idx="${idx}">copy</button></div><pre class="code-block${outErrCls}">${esc(step.output)}</pre></div>`
        : (isRunning ? `<div class="exec-empty">Running…</div>` : '');
      ioHtml = `<div class="tool-io">${inputPart}${outputPart}</div>`;
    } else {
      ioHtml = `<div class="tool-io"><div class="exec-empty">${isRunning ? 'Running…' : 'No input/output captured.'}</div></div>`;
    }

    return `<details class="step-tool" data-status="${esc(status)}" data-tool-key="${esc(toolKey)}"${isOpen ? ' open' : ''}>` +
      `<summary>` +
        `<span class="tool-glyph ${esc(glyphCls)}" aria-label="${esc(status)}">${glyph}</span>` +
        `<span class="tool-name">${esc(step.name)}</span>` +
        `<span class="tool-summary">${esc(summaryText)}</span>` +
        `<span class="tool-right">${exitHtml}<span>${esc(durStr)}</span><span>${esc(offset)}</span></span>` +
      `</summary>${ioHtml}</details>`;
  }

  return '';
}

function renderExecMetaHtml(exec) {
  const bits = [];
  if (exec.backend || exec.model) {
    bits.push(`<strong>${esc(exec.backend || 'agent')}</strong>` + (exec.model ? ` · ${esc(exec.model)}` : ''));
  }
  if (exec.duration_ms != null) {
    const d = took(exec.duration_ms);
    if (d) bits.push(`exec <strong>${esc(d)}</strong>`);
  }
  const failedTools = (exec.steps || []).filter(s => s.kind === 'tool_call' && s.status === 'failed').length;
  if (exec.tool_calls_count > 0) {
    let t = `<strong>${exec.tool_calls_count}</strong> tool${exec.tool_calls_count === 1 ? '' : 's'}`;
    if (failedTools > 0) t += ` (<span class="bad-count">${failedTools} failed</span>)`;
    bits.push(t);
  }
  const tokBits = [];
  if (exec.input_tokens != null) tokBits.push(`in ${fmtTokens(exec.input_tokens)}`);
  if (exec.cached_read_tokens != null && exec.cached_read_tokens > 0) tokBits.push(`cached ${fmtTokens(exec.cached_read_tokens)}`);
  if (exec.thought_tokens != null && exec.thought_tokens > 0) tokBits.push(`thought ${fmtTokens(exec.thought_tokens)}`);
  if (exec.output_tokens != null) tokBits.push(`out ${fmtTokens(exec.output_tokens)}`);
  if (tokBits.length) bits.push(esc(tokBits.join(' · ')));

  if (exec.context_used != null && exec.context_size > 0) {
    const pct = Math.min(100, Math.round((exec.context_used * 100) / exec.context_size));
    bits.push(`ctx ${esc(fmtTokens(exec.context_used))}/${esc(fmtTokens(exec.context_size))} (${pct}%)`);
  }
  if (exec.cost_usd != null) {
    bits.push(`$${exec.cost_usd.toFixed(4)}`);
  }
  if (exec.num_turns != null) {
    bits.push(`${exec.num_turns} turn${exec.num_turns === 1 ? '' : 's'}`);
  }
  if (exec.stop_reason && exec.stop_reason !== 'in_progress') {
    const badStop = exec.stop_reason !== 'end_turn';
    bits.push(badStop ? `stop: <span class="bad-count">${esc(exec.stop_reason)}</span>` : `stop: ${esc(exec.stop_reason)}`);
  }
  if (exec.session_id) {
    const shortSid = exec.session_id.length > 10 ? exec.session_id.slice(0, 8) + '…' : exec.session_id;
    bits.push(`session <button type="button" class="sid-btn" data-copy-text="${esc(exec.session_id)}" title="Click to copy session ${esc(exec.session_id)}">${esc(shortSid)}</button>`);
  }
  return bits.length ? `<div class="exec-meta">${bits.join('<span class="live-sep">·</span>')}</div>` : '';
}

function renderExecPanelContent(container, exec, uiState, nowMs, { isLive = false, open = true, showInlineReply = false } = {}) {
  const prevScrollEl = container.querySelector('.steps-list, .trace-log');
  const stickBottom = isLive && prevScrollEl && isNearBottom(prevScrollEl);
  const prevScrollTop = prevScrollEl ? prevScrollEl.scrollTop : 0;

  const tabs = availableTabs(exec);
  if (!tabs.some(t => t.key === uiState.tab)) {
    uiState.tab = tabs[0].key;
  }

  const dur = exec.duration_ms != null
    ? took(exec.duration_ms)
    : (exec.started_at_ms ? took(Math.max(0, nowMs - exec.started_at_ms)) : null);
  const summaryBits = ['¶ Execution details'];
  if (exec.tool_calls_count > 0) summaryBits.push(`${exec.tool_calls_count} tool${exec.tool_calls_count === 1 ? '' : 's'}`);
  if (dur) summaryBits.push(dur);

  const tabButtons = tabs.map(t =>
    `<button type="button" class="exec-tab${uiState.tab === t.key ? ' active' : ''}" data-exec-tab="${t.key}">${esc(t.label)}</button>`
  ).join('');

  let rightActions = '';
  if (uiState.tab === 'steps' && (exec.steps || []).some(s => s.kind === 'tool_call')) {
    rightActions = `<button type="button" class="mini" data-exec-action="toggle-all">${uiState.expandAll ? 'collapse tools' : 'expand all tools'}</button>`;
  } else if (uiState.tab === 'trace' && exec.thinking) {
    rightActions = `<button type="button" class="mini" data-exec-action="copy-trace">copy trace</button>`;
  } else if (uiState.tab === 'prompt' && exec.prompt_sent) {
    rightActions = `<button type="button" class="mini" data-exec-action="copy-prompt">copy prompt</button>`;
  }

  let bodyHtml = '';
  if (uiState.tab === 'steps') {
    const steps = exec.steps || [];
    if (!steps.length) {
      bodyHtml = `<div class="exec-empty">${isLive ? 'Waiting for thoughts or tool calls…' : 'No structured execution steps recorded.'}</div>`;
    } else {
      const startTs = exec.created_at || exec.started_at_ms;
      bodyHtml = `<div class="steps-list">${steps.map((s, i) => renderStepHtml(s, i, startTs, uiState, nowMs)).join('')}</div>`;
    }
  } else if (uiState.tab === 'trace') {
    bodyHtml = exec.thinking
      ? `<pre class="trace-log">${esc(exec.thinking)}</pre>`
      : `<div class="exec-empty">No trace recorded.</div>`;
  } else if (uiState.tab === 'prompt') {
    bodyHtml = exec.prompt_sent
      ? `<pre class="code-block" style="max-height:420px">${esc(exec.prompt_sent)}</pre>`
      : `<div class="exec-empty">No prompt recorded.</div>`;
  } else if (uiState.tab === 'raw') {
    const parts = [];
    if (exec.raw_stdout) {
      parts.push(`<div><div class="io-section-head"><span>raw stdout</span><button type="button" class="mini" data-exec-action="copy-raw">copy</button></div><pre class="code-block" style="max-height:360px">${esc(prettyIfJson(exec.raw_stdout))}</pre></div>`);
    }
    if (exec.raw_stderr) {
      parts.push(`<div><div class="io-section-head"><span>raw stderr</span></div><pre class="code-block err" style="max-height:240px">${esc(exec.raw_stderr)}</pre></div>`);
    }
    bodyHtml = parts.length ? `<div style="display:flex;flex-direction:column;gap:8px">${parts.join('')}</div>` : `<div class="exec-empty">No raw output.</div>`;
  }

  const errBanner = exec.error_text
    ? `<div class="live-err" style="margin-top:8px;padding-top:8px">execution error: ${esc(exec.error_text)}</div>`
    : '';
  const liveReplyHtml = (showInlineReply && exec.live_reply)
    ? `<div class="live-reply"><span class="live-reply-label">streaming reply…</span><div class="live-reply-body">${esc(exec.live_reply)}</div></div>`
    : '';

  container.innerHTML =
    liveReplyHtml +
    `<details class="exec-details" data-role="exec-disclosure"${open ? ' open' : ''}>` +
      `<summary data-role="exec-summary">${esc(summaryBits.join(' · '))}</summary>` +
      `<div class="exec-tabs">${tabButtons}<span class="exec-tabs-right">${rightActions}</span></div>` +
      bodyHtml +
      errBanner +
    `</details>`;

  // Wire interactive events cleanly without losing state on live refresh.
  const disc = container.querySelector('[data-role="exec-disclosure"]');
  if (disc) {
    disc.addEventListener('toggle', () => {
      if (isLive) liveUi.userCollapsed = !disc.open;
      else uiState.execOpen = disc.open;
    });
  }
  container.querySelectorAll('[data-exec-tab]').forEach(btn => {
    btn.onclick = () => {
      uiState.tab = btn.dataset.execTab;
      renderExecPanelContent(container, exec, uiState, nowMs, { isLive, open: true, showInlineReply });
    };
  });
  const actBtn = container.querySelector('[data-exec-action]');
  if (actBtn) {
    actBtn.onclick = () => {
      const a = actBtn.dataset.execAction;
      if (a === 'toggle-all') {
        uiState.expandAll = !uiState.expandAll;
        if (!uiState.expandAll) uiState.openTools.clear();
        renderExecPanelContent(container, exec, uiState, nowMs, { isLive, open: true, showInlineReply });
      } else if (a === 'copy-trace') {
        copyText(exec.thinking || '', actBtn);
      } else if (a === 'copy-prompt') {
        copyText(exec.prompt_sent || '', actBtn);
      } else if (a === 'copy-raw') {
        copyText(prettyIfJson(exec.raw_stdout || ''), actBtn);
      }
    };
  }
  container.querySelectorAll('.step-tool').forEach(det => {
    det.addEventListener('toggle', () => {
      const key = det.dataset.toolKey;
      if (!key) return;
      if (det.open) uiState.openTools.add(key);
      else {
        uiState.openTools.delete(key);
        uiState.expandAll = false;
      }
    });
  });
  container.querySelectorAll('[data-copy-io]').forEach(btn => {
    btn.onclick = (e) => {
      e.stopPropagation();
      const idx = Number(btn.dataset.stepIdx);
      const step = (exec.steps || [])[idx];
      if (!step) return;
      const val = btn.dataset.copyIo === 'input' ? step.input : step.output;
      copyText(val || '', btn);
    };
  });

  // Restore scroll position (or auto-scroll bottom if live & user was at bottom).
  const newScrollEl = container.querySelector('.steps-list, .trace-log');
  if (newScrollEl) {
    if (stickBottom) newScrollEl.scrollTop = newScrollEl.scrollHeight;
    else if (prevScrollTop > 0) newScrollEl.scrollTop = prevScrollTop;
  }
}

// ============ Live Status & Active Execution ============

function renderLiveHeader(s) {
  const backendLabel = s.backend === 'acp' ? 'agy acp' : s.backend;
  $arrow.textContent = '⟶ ' + backendLabel;

  const visualState = (!s.connected && s.backend === 'acp') ? 'disconnected' : (s.state || 'idle');
  $live.dataset.state = visualState;

  const nowMs = s.server_time_ms || Date.now();
  const parts = [];
  let stateText = `${s.backend} · ${visualState}`;
  if (s.active_turn && s.active_turn.started_at_ms) {
    const elapsed = took(Math.max(0, nowMs - s.active_turn.started_at_ms));
    if (elapsed) stateText += ` ${elapsed}`;
  }
  parts.push(`<span class="live-state">${esc(stateText)}</span>`);

  const model = s.active_model || s.configured_model;
  if (model) {
    parts.push(`<span class="live-sep">·</span><span class="live-model">${esc(model)}</span>`);
  }

  if (s.context_used != null && s.context_size > 0) {
    const pct = Math.min(100, Math.round((s.context_used * 100) / s.context_size));
    const warn = pct >= 60 ? ' warn' : '';
    parts.push(
      `<span class="live-sep">·</span>` +
      `<span>ctx ${esc(fmtTokens(s.context_used))}/${esc(fmtTokens(s.context_size))} (${pct}%)` +
      `<span class="ctx-bar"><span class="ctx-fill${warn}" style="width:${pct}%"></span></span></span>`
    );
  }

  const metaBits = [];
  if (s.backend === 'acp') {
    metaBits.push(`${s.turns_completed ?? 0} turns`);
    if (s.restarts > 0) metaBits.push(`${s.restarts} restarts`);
  } else if (s.session_mode) {
    metaBits.push(s.session_mode);
  }
  if (s.started_at_ms) {
    const up = took(Math.max(0, nowMs - s.started_at_ms));
    if (up) metaBits.push('up ' + up);
  }
  const sidTitle = s.session_id ? ` title="session ${esc(s.session_id)}"` : '';
  parts.push(`<span class="live-meta"${sidTitle}>${esc(metaBits.join(' · '))}</span>`);

  let topSlot = $live.querySelector('#live-top-slot');
  let bodySlot = $live.querySelector('#live-body-slot');
  if (!topSlot || !bodySlot) {
    $live.innerHTML = `<div id="live-top-slot"></div><div id="live-body-slot"></div>`;
    topSlot = $live.querySelector('#live-top-slot');
    bodySlot = $live.querySelector('#live-body-slot');
  }

  let topHtml = `<div class="live-top"><span class="dot" aria-hidden="true"></span>${parts.join('')}</div>`;

  if (s.active_turn) {
    const t = s.active_turn;
    const who = t.sender_name || t.sender;
    let activity = t.status_text || (t.current_tool ? `tool: ${t.current_tool}` : (t.thinking ? 'Thinking…' : 'Responding…'));
    if (t.cancel_requested) activity = 'Cancelling…';
    const badges = [];
    if (t.tool_calls_count > 0) badges.push(`${t.tool_calls_count} tool${t.tool_calls_count === 1 ? '' : 's'}`);
    if (t.progress_notice_sent) badges.push('notice sent');
    const cancelBtn = s.can_cancel
      ? `<button class="danger" id="cancel-turn"${t.cancel_requested ? ' disabled' : ''}>${t.cancel_requested ? 'cancelling…' : 'cancel'}</button>`
      : '';
    topHtml += `<div class="live-turn">` +
      `<span class="live-turn-who" title="${esc(t.sender)}">${esc(who)}</span>` +
      `<span class="live-turn-text">${esc(t.preview)}</span>` +
      `<span class="live-tool">${esc(activity)}</span>` +
      `<span class="live-turn-right">${badges.length ? `<span>${esc(badges.join(' · '))}</span>` : ''}${cancelBtn}</span>` +
      `</div>`;
  } else if (s.last_error) {
    topHtml += `<div class="live-err">last error: ${esc(s.last_error)}</div>`;
  }

  topSlot.innerHTML = topHtml;

  const $cancel = document.getElementById('cancel-turn');
  if ($cancel) {
    $cancel.onclick = async () => {
      $cancel.disabled = true;
      $cancel.textContent = 'cancelling…';
      try {
        await fetch('/api/cancel', { method: 'POST' });
      } catch (_) {}
      pollStatus();
    };
  }

  if (!s.active_turn) {
    liveUi.turnKey = null;
    liveUi.lastRev = -1;
    liveUi.data = null;
    bodySlot.innerHTML = '';
  }
}

function renderLiveExecutionBody(active, nowMs) {
  const bodySlot = $live.querySelector('#live-body-slot');
  if (!bodySlot || !active) return;

  let replySlot = bodySlot.querySelector('#live-reply-slot');
  let panelSlot = bodySlot.querySelector('#live-exec-slot');
  if (!replySlot || !panelSlot) {
    bodySlot.innerHTML = `<div id="live-reply-slot"></div><div id="live-exec-slot"></div>`;
    replySlot = bodySlot.querySelector('#live-reply-slot');
    panelSlot = bodySlot.querySelector('#live-exec-slot');
  }

  if (active.live_reply) {
    replySlot.innerHTML =
      `<div class="live-reply">` +
        `<span class="live-reply-label">streaming reply…</span>` +
        `<div class="live-reply-body">${esc(active.live_reply)}</div>` +
      `</div>`;
  } else {
    replySlot.innerHTML = '';
  }

  const execView = {
    backend: active.backend,
    model: active.model,
    session_id: active.session_id,
    created_at: active.started_at_ms,
    started_at_ms: active.started_at_ms,
    duration_ms: Math.max(0, nowMs - active.started_at_ms),
    tool_calls_count: active.tool_calls_count,
    thinking: active.thinking,
    live_reply: active.live_reply,
    steps: active.steps || [],
    prompt_sent: active.prompt_sent,
  };
  renderExecPanelContent(panelSlot, execView, liveUi, nowMs, {
    isLive: true,
    open: !liveUi.userCollapsed,
    showInlineReply: false,
  });

  // Also refresh any currently-expanded row that belongs to this live turn!
  for (const rowId of openRowIds) {
    const r = rows.find(x => x.id === rowId);
    if (!r) continue;
    const matches = active.message_guid === r.guid || (active.batch_guids || []).includes(r.guid);
    if (matches) {
      const rowEl = $log.querySelector(`.row[data-id="${rowId}"]`);
      const rowExecEl = rowEl && rowEl.querySelector('[data-role="row-exec"]');
      if (rowExecEl) {
        const ui = getRowUi(rowId, execView);
        renderExecPanelContent(rowExecEl, execView, ui, nowMs, { isLive: true, open: ui.execOpen, showInlineReply: true });
      }
    }
  }
}

async function fetchLiveExecutionIfNeeded(s) {
  if (!s.active_turn) return;
  const key = `${s.active_turn.message_guid || ''}:${s.active_turn.started_at_ms}`;
  if (liveUi.turnKey !== key) {
    liveUi.turnKey = key;
    liveUi.lastRev = -1;
    liveUi.userCollapsed = false;
    liveUi.openTools.clear();
    liveUi.expandAll = false;
    liveUi.tab = 'steps';
  }
  const rev = s.active_turn.detail_rev ?? 0;
  if (rev === liveUi.lastRev && liveUi.data) {
    // Still tick the elapsed summary timer without full re-render.
    const sum = $live.querySelector('[data-role="exec-summary"]');
    if (sum && liveUi.data) {
      const d = took(Math.max(0, (s.server_time_ms || Date.now()) - liveUi.data.started_at_ms));
      const bits = ['¶ Execution details'];
      if (liveUi.data.tool_calls_count > 0) bits.push(`${liveUi.data.tool_calls_count} tool${liveUi.data.tool_calls_count === 1 ? '' : 's'}`);
      if (d) bits.push(d);
      sum.textContent = bits.join(' · ');
    }
    return;
  }
  try {
    const resp = await fetch('/api/active-execution');
    if (!resp.ok) return;
    const payload = await resp.json();
    if (payload.active) {
      liveUi.lastRev = payload.active.rev;
      liveUi.data = payload.active;
      renderLiveExecutionBody(payload.active, payload.server_time_ms || Date.now());
    }
  } catch (_) {}
}

async function pollStatus() {
  clearTimeout(statusTimer);
  let nextMs = 5000;
  try {
    const resp = await fetch('/api/status');
    if (!resp.ok) throw new Error('HTTP ' + resp.status);
    const s = await resp.json();
    lastStatus = s;
    renderLiveHeader(s);
    await fetchLiveExecutionIfNeeded(s);

    const busy = s.state === 'running' || s.state === 'compacting' || s.state === 'starting' || s.state === 'restarting';
    nextMs = busy ? 1200 : 5000;

    const turnJustFinished =
      (prevLiveState === 'running' && s.state !== 'running') ||
      (prevTurnsCompleted != null && s.turns_completed > prevTurnsCompleted);
    const turnJustStarted = prevLiveState !== 'running' && s.state === 'running';
    prevLiveState = s.state;
    prevTurnsCompleted = s.turns_completed;

    if (turnJustFinished) {
      rowExecCache.clear();
      load(true);
    } else if (turnJustStarted && !openRowIds.size) {
      load(true);
    }
  } catch (e) {
    $live.dataset.state = 'disconnected';
    $live.innerHTML = `<div class="live-top"><span class="dot" aria-hidden="true"></span>` +
      `<span class="live-state">daemon unreachable</span><span class="live-meta">${esc(e.message)}</span></div>`;
  }
  statusTimer = setTimeout(pollStatus, nextMs);
}

// ============ Message List & Expanded Row Execution ============

function rowBadge(r) {
  if (r.is_live) {
    const tc = lastStatus && lastStatus.active_turn ? lastStatus.active_turn.tool_calls_count : 0;
    return tc > 0 ? `live · ${tc} tool${tc === 1 ? '' : 's'}` : 'live';
  }
  const ex = r.execution;
  if (!ex) return '';
  const bits = [];
  if (ex.tool_calls_count > 0) bits.push(`${ex.tool_calls_count} tool${ex.tool_calls_count === 1 ? '' : 's'}`);
  const d = ex.duration_ms > 0 ? took(ex.duration_ms) : null;
  if (d) bits.push(d);
  if (!bits.length && (ex.has_thinking || ex.has_steps)) bits.push('trace');
  return bits.join(' · ');
}

function baseBodyHtml(r) {
  const meta = STATUS[r.status] || { label: r.status, tone: 'ignored' };
  const lat = (r.processed_at && r.date_received) ? took(r.processed_at - r.date_received) : null;
  const stamp = lat ? `${meta.label} in ${lat}` : meta.label;

  let main = '';
  if (r.reply) {
    main = `<div class="reply"><span class="lat">${esc(stamp)}</span><p>${esc(r.reply)}</p></div>`;
  } else if (r.reason) {
    const bad = r.status === 'failed' ? ' bad' : '';
    main = `<div class="note${bad}"><span class="lat">${esc(stamp)}</span>${esc(r.reason)}</div>`;
  } else if (r.status === 'failed') {
    main = `<div class="note bad"><span class="lat">${esc(stamp)}</span>No reason recorded — this one failed before error tracking existed. Check <code>journalctl --user -u sink</code>.</div>`;
  } else if (r.status === 'pending' || r.status === 'processing' || r.status === 'awaiting_reply') {
    main = `<div class="note"><span class="lat">${esc(meta.label)}</span>No reply yet.</div>`;
  } else {
    main = `<div class="note"><span class="lat">${esc(meta.label)}</span>No reply was sent.</div>`;
  }

  return `${main}<div data-role="row-meta"></div><div data-role="row-exec"><div class="exec-empty">Loading execution details…</div></div>`;
}

function wireCopyButtons(root) {
  root.querySelectorAll('[data-copy-text]').forEach(btn => {
    btn.onclick = (e) => {
      e.stopPropagation();
      copyText(btn.dataset.copyText || '', btn);
    };
  });
}

async function hydrateRowExecution(el, r) {
  const metaSlot = el.querySelector('[data-role="row-meta"]');
  const execSlot = el.querySelector('[data-role="row-exec"]');
  if (!metaSlot || !execSlot) return;

  let data = !r.is_live ? rowExecCache.get(r.id) : null;
  if (!data) {
    try {
      const resp = await fetch(`/api/messages/${r.id}/execution`);
      if (!resp.ok) throw new Error('HTTP ' + resp.status);
      data = await resp.json();
      if (!data.live) rowExecCache.set(r.id, data);
    } catch (e) {
      execSlot.innerHTML = `<div class="exec-empty">Could not load execution details (${esc(e.message)}).</div>`;
      return;
    }
  }

  if (!el.isConnected || !el.classList.contains('open')) return;

  const exec = data.execution;
  if (!exec) {
    const sidBit = r.session_id
      ? `<div class="exec-meta">session <button type="button" class="sid-btn" data-copy-text="${esc(r.session_id)}" title="${esc(r.session_id)}">${esc(r.session_id.slice(0, 8))}…</button></div>`
      : '';
    metaSlot.innerHTML = sidBit;
    wireCopyButtons(metaSlot);
    const quietMsg = (r.status === 'not_for_claude' || r.status === 'skipped')
      ? ''
      : `<div class="exec-empty">No execution trace recorded for this message (predates execution logging).</div>`;
    execSlot.innerHTML = quietMsg;
    return;
  }

  metaSlot.innerHTML = renderExecMetaHtml(exec);
  wireCopyButtons(metaSlot);

  const ui = getRowUi(r.id, exec);
  renderExecPanelContent(execSlot, exec, ui, data.server_time_ms || Date.now(), {
    isLive: !!data.live,
    open: ui.execOpen,
    showInlineReply: !!data.live,
  });
}

function render() {
  if (!rows.length) {
    $log.innerHTML = `<div class="empty">No messages match this filter.` +
      (filter || search ? `<button id="clear">Show everything</button>` : '') + `</div>`;
    const clear = document.getElementById('clear');
    if (clear) clear.onclick = () => { filter = ''; search = ''; $search.value = ''; paint(); load(true); };
    $more.innerHTML = '';
    return;
  }

  $log.innerHTML = rows.map(r => {
    const meta = STATUS[r.status] || { label: r.status, tone: 'ignored' };
    const isOpen = openRowIds.has(r.id);
    const badge = rowBadge(r);
    return `<article class="row${isOpen ? ' open' : ''}" data-id="${r.id}" data-tone="${meta.tone}">
      <button class="row-head" aria-expanded="${isOpen ? 'true' : 'false'}">
        <span class="edge" aria-hidden="true"></span>
        <time class="ts">${esc(when(r.date_received))}</time>
        <span class="who">${esc(r.sender)}</span>
        <span class="what">${esc(r.text)}</span>
        <span class="exec-badge${r.is_live ? ' live-badge' : ''}">${esc(badge)}</span>
        <span class="chip">${esc(meta.label)}</span>
      </button>
    </article>`;
  }).join('');

  [...$log.querySelectorAll('.row')].forEach((el, i) => {
    const r = rows[i];
    el.querySelector('.row-head').onclick = () => toggle(el, r);
    if (openRowIds.has(r.id)) {
      const div = document.createElement('div');
      div.className = 'row-body';
      div.innerHTML = baseBodyHtml(r);
      el.appendChild(div);
      hydrateRowExecution(el, r);
    }
  });

  $more.innerHTML = rows.length < total
    ? `<button class="ghost" id="load-more">Load ${Math.min(PAGE, total - rows.length)} more · ${rows.length} of ${total}</button>`
    : (total > PAGE ? `<span class="status-line">All ${total} shown.</span>` : '');
  const btn = document.getElementById('load-more');
  if (btn) btn.onclick = () => { offset += PAGE; load(false); };
}

function toggle(el, r) {
  const head = el.querySelector('.row-head');
  const open = el.classList.toggle('open');
  head.setAttribute('aria-expanded', open ? 'true' : 'false');
  if (open) {
    openRowIds.add(r.id);
    const div = document.createElement('div');
    div.className = 'row-body';
    div.innerHTML = baseBodyHtml(r);
    el.appendChild(div);
    hydrateRowExecution(el, r);
  } else {
    openRowIds.delete(r.id);
    const b = el.querySelector('.row-body');
    if (b) b.remove();
  }
}

function paint(counts) {
  if (counts) paint.counts = counts;
  const c = paint.counts || {};
  $pills.innerHTML = FILTERS.map(f => {
    const n = c[f.key || 'all'];
    return `<button class="pill" data-key="${f.key}" aria-pressed="${filter === f.key}">` +
      `${f.label}${n != null ? `<span class="n">${n}</span>` : ''}</button>`;
  }).join('');
  [...$pills.querySelectorAll('.pill')].forEach(p => {
    p.onclick = () => { filter = p.dataset.key; paint(); load(true); };
  });
}

async function load(reset) {
  if (reset) { offset = 0; rows = []; }
  const params = new URLSearchParams({ limit: PAGE, offset });
  if (filter) params.set('status', filter);
  if (search) params.set('q', search);

  try {
    const resp = await fetch('/api/messages?' + params);
    if (!resp.ok) throw new Error('HTTP ' + resp.status);
    const json = await resp.json();
    rows = reset ? json.data : rows.concat(json.data);
    total = json.total;
    paint(json.counts);
    const c = json.counts || {};
    $tally.textContent = `${c.all ?? 0} messages · ${c.replied ?? 0} replied · ${c.failed ?? 0} failed`;
    render();
  } catch (e) {
    $log.innerHTML = `<div class="empty">Could not reach the daemon (${esc(e.message)}).<br>` +
      `Check <span style="font-family:var(--mono)">systemctl --user status sink</span>.</div>`;
    $more.innerHTML = '';
  }
}

let timer;
$search.addEventListener('input', e => {
  clearTimeout(timer);
  timer = setTimeout(() => { search = e.target.value.trim(); load(true); }, 220);
});

document.getElementById('refresh').onclick = () => {
  rowExecCache.clear();
  load(true);
  pollStatus();
};

paint();
load(true);
pollStatus();
</script>
</body>
</html>
"##;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acp::{ActiveExecution, LiveStatus};
    use crate::db::Message;
    use crate::transcripts::{ExecutionStep, Transcript, TranscriptsDb};
    use std::sync::RwLock;

    #[tokio::test]
    async fn status_active_and_message_execution_endpoints_work() {
        let dir = std::env::temp_dir().join(format!("sink-web-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("messages.db");
        let tdb_path = dir.join("transcripts.db");

        let db = Database::open(&db_path).unwrap();
        let msg_id = db
            .insert_message(&Message {
                id: None,
                guid: "msg-done-1".to_string(),
                chat_guid: "chat-1".to_string(),
                sender: "+15551234567".to_string(),
                text: "Check the deploy status".to_string(),
                date_received: 1796240000000,
                processed_at: None,
                response_guid: None,
                session_id: None,
                status: "replied".to_string(),
                is_from_me: false,
                gemini_reason: None,
                error_reason: None,
                attachments: vec![],
            })
            .unwrap();
        db.insert_message(&Message {
            id: None,
            guid: "msg-live-1".to_string(),
            chat_guid: "chat-1".to_string(),
            sender: "+15551234567".to_string(),
            text: "Run diagnostics".to_string(),
            date_received: 1796240100000,
            processed_at: None,
            response_guid: None,
            session_id: None,
            status: "processing".to_string(),
            is_from_me: false,
            gemini_reason: None,
            error_reason: None,
            attachments: vec![],
        })
        .unwrap();
        let live_msg_id: i64 = db
            .conn()
            .query_row("SELECT id FROM messages WHERE guid = 'msg-live-1'", [], |r| {
                r.get(0)
            })
            .unwrap();

        let tdb = TranscriptsDb::open(&tdb_path).unwrap();
        let steps = vec![
            ExecutionStep::Thought {
                text: "Checking service health".into(),
                ts_ms: 1796240001000,
            },
            ExecutionStep::ToolCall {
                id: "call_1".into(),
                name: "run_command".into(),
                tool_kind: Some("execute".into()),
                title: Some("systemctl status".into()),
                summary: Some("Check service status".into()),
                status: "completed".into(),
                started_at_ms: 1796240001500,
                finished_at_ms: Some(1796240002000),
                duration_ms: Some(500),
                input: Some("{\"CommandLine\":\"systemctl status\"}".into()),
                output: Some("active (running)".into()),
                exit_code: Some(0),
            },
        ];
        tdb.upsert_transcript(
            None,
            &Transcript {
                message_guid: "msg-done-1".into(),
                chat_guid: "chat-1".into(),
                session_id: Some("sess-1".into()),
                prompt_sent: "[from=+15551234567]\nCheck the deploy status".into(),
                raw_stdout: "All green.".into(),
                working_dir: "/tmp".into(),
                duration_ms: 4200,
                created_at: 1796240000500,
                backend: Some("acp".into()),
                thinking: Some("Checking service health\n• run_command: Check service status\n".into()),
                steps_json: Some(serde_json::to_string(&steps).unwrap()),
                stop_reason: Some("end_turn".into()),
                claude_model: Some("gemini-4-neon-medium".into()),
                input_tokens: Some(1200),
                output_tokens: Some(45),
                thought_tokens: Some(80),
                tool_calls_count: Some(1),
                ..Default::default()
            },
            &["msg-done-1".to_string()],
        )
        .unwrap();

        let status = Arc::new(RwLock::new(LiveStatus::new(
            "acp",
            Some("gemini-4-neon-medium".to_string()),
            "shared",
        )));
        {
            let mut st = status.write().unwrap();
            st.connected = true;
            st.state = "running".to_string();
            st.active_model = Some("gemini-4-neon-medium".to_string());
            st.context_used = Some(12345);
            st.context_size = Some(1048576);
        }
        let active_exec: SharedActiveExecution = Arc::new(RwLock::new(Some(ActiveExecution {
            rev: 7,
            message_guid: "msg-live-1".into(),
            batch_guids: vec!["msg-live-1".into()],
            chat_guid: "chat-1".into(),
            sender: "+15551234567".into(),
            sender_name: Some("Alice".into()),
            preview: "Run diagnostics".into(),
            backend: "acp".into(),
            model: Some("gemini-4-neon-medium".into()),
            session_id: Some("sess-1".into()),
            started_at_ms: 1796240100500,
            status_text: "Checking logs…".into(),
            thinking: "Inspecting live system\n• run_command: Check logs\n".into(),
            live_reply: "Almost done".into(),
            prompt_sent: "[from=+15551234567]\nRun diagnostics".into(),
            steps: steps.clone(),
            tool_calls_count: 1,
            context_used: Some(12345),
            context_size: Some(1048576),
            progress_notice_sent: false,
            cancel_requested: false,
        })));

        let app = build_router(AppState {
            db_path: db_path.clone(),
            transcripts_db_path: tdb_path.clone(),
            live_status: status,
            active_execution: active_exec,
            acp: None,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = reqwest::Client::new();

        // 1. /api/status
        let resp: Value = client
            .get(format!("http://127.0.0.1:{port}/api/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resp["backend"], "acp");
        assert_eq!(resp["active_model"], "gemini-4-neon-medium");
        assert_eq!(resp["context_used"], 12345);

        // 2. /api/active-execution
        let active_resp: Value = client
            .get(format!("http://127.0.0.1:{port}/api/active-execution"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(active_resp["active"]["rev"], 7);
        assert_eq!(active_resp["active"]["live_reply"], "Almost done");
        assert_eq!(active_resp["active"]["steps"].as_array().unwrap().len(), 2);

        // 3. /api/messages includes execution summary + is_live
        let list_resp: Value = client
            .get(format!("http://127.0.0.1:{port}/api/messages"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let list_rows = list_resp["data"].as_array().unwrap();
        assert_eq!(list_rows.len(), 2);
        assert_eq!(list_rows[0]["guid"], "msg-live-1");
        assert_eq!(list_rows[0]["is_live"], true);
        assert_eq!(list_rows[1]["guid"], "msg-done-1");
        assert_eq!(list_rows[1]["execution"]["tool_calls_count"], 1);
        assert_eq!(list_rows[1]["execution"]["duration_ms"], 4200);

        // 4. /api/messages/:id/execution returns persisted details for done row
        let done_exec: Value = client
            .get(format!("http://127.0.0.1:{port}/api/messages/{msg_id}/execution"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(done_exec["found"], true);
        assert_eq!(done_exec["live"], false);
        assert_eq!(done_exec["execution"]["backend"], "acp");
        assert_eq!(done_exec["execution"]["thought_tokens"], 80);
        assert_eq!(done_exec["execution"]["steps"][1]["output"], "active (running)");

        // 5. /api/messages/:id/execution returns live details for in-flight row
        let live_exec: Value = client
            .get(format!("http://127.0.0.1:{port}/api/messages/{live_msg_id}/execution"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(live_exec["found"], true);
        assert_eq!(live_exec["live"], true);
        assert_eq!(live_exec["execution"]["live_reply"], "Almost done");

        // 6. HTML includes new endpoints
        let html = client
            .get(format!("http://127.0.0.1:{port}/"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(html.contains("/api/status"));
        assert!(html.contains("/api/active-execution"));
        assert!(html.contains("/api/cancel"));
        assert!(html.contains("/execution"));

        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_claude_json_transcript_extracts_model_cost_and_turns() {
        let raw = r#"{"type":"result","subtype":"success","stop_reason":"end_turn","num_turns":2,"total_cost_usd":0.1112,"usage":{"input_tokens":18,"cache_read_input_tokens":119607,"output_tokens":293},"modelUsage":{"claude-haiku-4-5-20251001":{"inputTokens":18,"outputTokens":293}}}"#;
        let rec = execution_from_transcript(Transcript {
            id: Some(729),
            message_guid: "legacy-1".into(),
            chat_guid: "chat-1".into(),
            session_id: Some("e824a0f4".into()),
            prompt_sent: "Check Macs".into(),
            raw_stdout: raw.into(),
            input_tokens: Some(18),
            output_tokens: Some(293),
            duration_ms: 10359,
            created_at: 1774408085581,
            ..Default::default()
        });
        assert_eq!(rec.backend, "claude");
        assert_eq!(rec.model.as_deref(), Some("claude-haiku-4-5-20251001"));
        assert_eq!(rec.stop_reason.as_deref(), Some("end_turn"));
        assert_eq!(rec.cached_read_tokens, Some(119607));
        assert_eq!(rec.num_turns, Some(2));
        assert!((rec.cost_usd.unwrap() - 0.1112).abs() < 1e-6);
        assert!(rec.raw_stdout.is_some());
    }
}
