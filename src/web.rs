use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{Html, IntoResponse, Json},
    routing::{get, post},
    Router,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tower_http::cors::{Any, CorsLayer};
use tracing::{error, info};

use crate::acp::{AcpRuntime, LiveStatus, SharedLiveStatus};
use crate::db::Database;

#[derive(Clone)]
pub struct AppState {
    pub db_path: PathBuf,
    pub live_status: SharedLiveStatus,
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
        .route("/api/status", get(get_status))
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

// ============ API ============

/// One inbound message plus the reply that went back out, if any.
#[derive(Serialize)]
struct Row {
    id: i64,
    sender: String,
    text: String,
    date_received: i64,
    processed_at: Option<i64>,
    status: String,
    /// Text of Claude's reply, resolved through `response_guid`.
    reply: Option<String>,
    /// Why a message failed, or why it was judged not for Claude.
    reason: Option<String>,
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

async fn list_messages(
    State(state): State<Arc<AppState>>,
    Query(query): Query<ListQuery>,
) -> impl IntoResponse {
    let db_path = state.db_path.clone();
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

        // LEFT JOIN pulls the reply text straight from the outbound row that
        // response_guid points at, so the panel never needs the transcripts DB.
        let sql = format!(
            r#"SELECT m.id, m.sender, m.text, m.date_received, m.processed_at, m.status,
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
        let rows = stmt
            .query_map(param_refs.as_slice(), |row| {
                let status: String = row.get(5)?;
                let gemini_reason: Option<String> = row.get(6)?;
                let error_reason: Option<String> = row.get(7)?;

                // A failure explains itself with error_reason; a message Gemini
                // held back explains itself with gemini_reason.
                let reason = match status.as_str() {
                    "failed" => error_reason,
                    "not_for_claude" => gemini_reason,
                    _ => None,
                };

                Ok(Row {
                    id: row.get(0)?,
                    sender: row.get(1)?,
                    text: row.get(2)?,
                    date_received: row.get(3)?,
                    processed_at: row.get(4)?,
                    status,
                    reply: row.get(8)?,
                    reason,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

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
            *counts.entry(bucket_for_status(&status).to_string()).or_insert(0) += n;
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
    --paper:  #FCFBF9;
    --card:   #FFFFFF;
    --ink:    #141821;
    --muted:  #69707D;
    --rule:   #E4E6EB;
    --signal: #0B84FF;
    --ok:     #1E8E5A;
    --alert:  #C0392B;
    --hold:   #B07A12;
    --quiet:  #9AA1AC;

    --sans: ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
    --mono: ui-monospace, "SF Mono", "JetBrains Mono", "Cascadia Code", Menlo, Consolas, monospace;
  }

  @media (prefers-color-scheme: dark) {
    :root {
      --paper:  #0E1116;
      --card:   #151A21;
      --ink:    #E7EAEF;
      --muted:  #98A0AC;
      --rule:   #242B35;
      --signal: #3B9DFF;
      --ok:     #34C77B;
      --alert:  #E5705F;
      --hold:   #D9A441;
      --quiet:  #6B7381;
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

  .shell { max-width: 1000px; margin: 0 auto; padding: 0 20px 96px; }

  /* ---- header ---------------------------------------------------- */

  header {
    display: flex;
    align-items: baseline;
    gap: 14px;
    padding: 34px 0 20px;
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
    font-size: 12.5px;
    color: var(--muted);
    background: none;
    border: 1px solid var(--rule);
    border-radius: 7px;
    padding: 5px 11px;
    cursor: pointer;
  }
  button.ghost:hover { color: var(--ink); border-color: var(--quiet); }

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

  /* ---- live status strip ----------------------------------------- */

  .live {
    border: 1px solid var(--rule);
    border-radius: 10px;
    background: var(--card);
    padding: 10px 14px;
    margin-bottom: 14px;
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
    .live[data-state="compacting"] .dot {
      animation: pulse 1.6s ease-in-out infinite;
    }
    @keyframes pulse {
      0%, 100% { opacity: 1; }
      50% { opacity: 0.35; }
    }
  }

  .live-state { color: var(--ink); font-weight: 500; }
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
    margin-top: 9px;
    padding-top: 9px;
  }
  .live-turn-who { color: var(--ink); font-weight: 500; }
  .live-turn-text {
    font-family: var(--sans);
    font-size: 13px;
    color: var(--ink);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    max-width: 420px;
  }
  .live-tool {
    color: var(--hold);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    max-width: 340px;
  }
  .live-turn-right {
    margin-left: auto;
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .live-err {
    border-top: 1px solid var(--rule);
    margin-top: 8px;
    padding-top: 8px;
    color: var(--alert);
    overflow-wrap: anywhere;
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
    grid-template-columns: 3px 112px 152px 1fr auto;
    align-items: center;
    gap: 14px;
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

  /* The signature: a status edge running the length of the log, so the
     health of every message reads in one vertical scan. */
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

  /* Human words get the prose face; machine metadata stays monospaced. */
  .what {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    padding: 14px 0;
  }
  .row.open .what { white-space: normal; }
  .what:empty::before { content: "(no text — attachment or link)"; color: var(--quiet); }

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

  .row-body { padding: 0 16px 18px 32px; }

  /* The reply hangs off a blue gutter — the same blue it left as. */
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

  @media (max-width: 720px) {
    .row-head {
      grid-template-columns: 3px 1fr auto;
      grid-template-areas:
        "edge ts   chip"
        "edge who  who"
        "edge what what";
      gap: 0 12px;
      padding-bottom: 12px;
    }
    .edge { grid-area: edge; }
    .ts   { grid-area: ts;   padding: 12px 0 0 13px; }
    .who  { grid-area: who;  padding-left: 13px; }
    .what { grid-area: what; padding: 4px 0 0 13px; white-space: normal; }
    .chip { grid-area: chip; padding-top: 12px; }
    .row-body { padding-left: 16px; }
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

// Raw db status -> what the operator calls it, and which edge colour it gets.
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

function fmtTokens(n) {
  if (n == null) return '';
  if (n >= 1000000) return (n / 1000000).toFixed(1).replace(/\.0$/, '') + 'M';
  if (n >= 1000) return (n / 1000).toFixed(1).replace(/\.0$/, '') + 'k';
  return String(n);
}

function renderStatus(s) {
  const backendLabel = s.backend === 'acp' ? 'agy acp' : s.backend;
  $arrow.textContent = '⟶ ' + backendLabel;

  const visualState = (!s.connected && s.backend === 'acp') ? 'disconnected' : (s.state || 'idle');
  $live.dataset.state = visualState;

  const parts = [];
  let stateText = `${s.backend} · ${visualState}`;
  if (s.active_turn && s.active_turn.started_at_ms) {
    const elapsed = took(Math.max(0, (s.server_time_ms || Date.now()) - s.active_turn.started_at_ms));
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
    const up = took(Math.max(0, (s.server_time_ms || Date.now()) - s.started_at_ms));
    if (up) metaBits.push('up ' + up);
  }
  const sidTitle = s.session_id ? ` title="session ${esc(s.session_id)}"` : '';
  parts.push(`<span class="live-meta"${sidTitle}>${esc(metaBits.join(' · '))}</span>`);

  let html = `<div class="live-top"><span class="dot" aria-hidden="true"></span>${parts.join('')}</div>`;

  if (s.active_turn) {
    const t = s.active_turn;
    const who = t.sender_name || t.sender;
    let activity = t.current_tool
      ? `tool: ${t.current_tool}`
      : (t.thinking ? 'thinking…' : 'responding…');
    if (t.cancel_requested) activity = 'cancelling…';
    const badges = [];
    if (t.tool_calls_count > 0) badges.push(`${t.tool_calls_count} tool${t.tool_calls_count === 1 ? '' : 's'}`);
    if (t.progress_notice_sent) badges.push('notice sent');
    const cancelBtn = s.can_cancel
      ? `<button class="danger" id="cancel-turn"${t.cancel_requested ? ' disabled' : ''}>${t.cancel_requested ? 'cancelling…' : 'cancel'}</button>`
      : '';
    html += `<div class="live-turn">` +
      `<span class="live-turn-who">${esc(who)}</span>` +
      `<span class="live-turn-text">${esc(t.preview)}</span>` +
      `<span class="live-tool">${esc(activity)}</span>` +
      `<span class="live-turn-right">${badges.length ? `<span>${esc(badges.join(' · '))}</span>` : ''}${cancelBtn}</span>` +
      `</div>`;
  } else if (s.last_error) {
    html += `<div class="live-err">last error: ${esc(s.last_error)}</div>`;
  }

  $live.innerHTML = html;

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
}

async function pollStatus() {
  clearTimeout(statusTimer);
  let nextMs = 5000;
  try {
    const resp = await fetch('/api/status');
    if (!resp.ok) throw new Error('HTTP ' + resp.status);
    const s = await resp.json();
    renderStatus(s);

    const busy = s.state === 'running' || s.state === 'compacting' || s.state === 'starting' || s.state === 'restarting';
    nextMs = busy ? 2000 : 5000;

    // Auto-refresh message log when a turn finishes (only if no row is expanded).
    const turnJustFinished =
      (prevLiveState === 'running' && s.state !== 'running') ||
      (prevTurnsCompleted != null && s.turns_completed > prevTurnsCompleted);
    prevLiveState = s.state;
    prevTurnsCompleted = s.turns_completed;
    if (turnJustFinished && !$log.querySelector('.row.open')) {
      load(true);
    }
  } catch (e) {
    $live.dataset.state = 'disconnected';
    $live.innerHTML = `<div class="live-top"><span class="dot" aria-hidden="true"></span>` +
      `<span class="live-state">daemon unreachable</span><span class="live-meta">${esc(e.message)}</span></div>`;
  }
  statusTimer = setTimeout(pollStatus, nextMs);
}

const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => (
  { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]
));

// date_received / processed_at are milliseconds since epoch (BlueBubbles convention).
function when(ms) {
  const d = new Date(ms);
  const now = new Date();
  const time = d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false });
  const sameDay = d.toDateString() === now.toDateString();
  if (sameDay) return time;
  return d.toLocaleDateString([], { month: 'short', day: '2-digit' }) + ' ' + time;
}

function took(ms) {
  if (ms < 0) return null;
  if (ms < 1000) return ms + 'ms';
  const sec = Math.round(ms / 1000);
  if (sec < 60) return sec + 's';
  if (sec < 3600) return Math.floor(sec / 60) + 'm ' + (sec % 60) + 's';
  return Math.floor(sec / 3600) + 'h ' + Math.floor((sec % 3600) / 60) + 'm';
}

function body(r) {
  const meta = STATUS[r.status] || { label: r.status, tone: 'ignored' };
  const lat = (r.processed_at && r.date_received) ? took(r.processed_at - r.date_received) : null;
  const stamp = lat ? `${meta.label} in ${lat}` : meta.label;

  // The row header un-truncates on open, so the inbound text is already in
  // full view above — the body carries only what came back.
  if (r.reply) {
    return `<div class="reply"><span class="lat">${esc(stamp)}</span><p>${esc(r.reply)}</p></div>`;
  }
  if (r.reason) {
    const bad = r.status === 'failed' ? ' bad' : '';
    return `<div class="note${bad}"><span class="lat">${esc(stamp)}</span>${esc(r.reason)}</div>`;
  }
  if (r.status === 'failed') {
    return `<div class="note bad"><span class="lat">${esc(stamp)}</span>No reason recorded — this one failed before error tracking existed. Check <code>journalctl --user -u sink</code>.</div>`;
  }
  if (r.status === 'pending' || r.status === 'processing' || r.status === 'awaiting_reply') {
    return `<div class="note"><span class="lat">${esc(meta.label)}</span>No reply yet.</div>`;
  }
  return `<div class="note"><span class="lat">${esc(meta.label)}</span>No reply was sent.</div>`;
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
    return `<article class="row" data-tone="${meta.tone}">
      <button class="row-head" aria-expanded="false">
        <span class="edge" aria-hidden="true"></span>
        <time class="ts">${esc(when(r.date_received))}</time>
        <span class="who">${esc(r.sender)}</span>
        <span class="what">${esc(r.text)}</span>
        <span class="chip">${esc(meta.label)}</span>
      </button>
    </article>`;
  }).join('');

  [...$log.querySelectorAll('.row')].forEach((el, i) => {
    el.querySelector('.row-head').onclick = () => toggle(el, rows[i]);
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
    const div = document.createElement('div');
    div.className = 'row-body';
    div.innerHTML = body(r);
    el.appendChild(div);
  } else {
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

document.getElementById('refresh').onclick = () => { load(true); pollStatus(); };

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
    use crate::acp::LiveStatus;
    use std::sync::RwLock;

    #[tokio::test]
    async fn status_and_cancel_endpoints_work() {
        let db_path = std::env::temp_dir().join(format!("sink-web-{}.db", uuid::Uuid::new_v4()));
        let _ = Database::open(&db_path).unwrap();
        let status = Arc::new(RwLock::new(LiveStatus::new(
            "acp",
            Some("gemini-4-neon-medium".to_string()),
            "shared",
        )));
        {
            let mut st = status.write().unwrap();
            st.connected = true;
            st.state = "idle".to_string();
            st.active_model = Some("gemini-4-neon-medium".to_string());
            st.context_used = Some(12345);
            st.context_size = Some(1048576);
        }
        let app = build_router(AppState {
            db_path: db_path.clone(),
            live_status: status,
            acp: None,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = reqwest::Client::new();
        let resp: serde_json::Value = client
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
        assert_eq!(resp["can_cancel"], false);

        let html = client
            .get(format!("http://127.0.0.1:{port}/"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(html.contains("/api/status"));
        assert!(html.contains("/api/cancel"));

        server.abort();
        let _ = std::fs::remove_file(&db_path);
    }
}
