mod acp;
mod attachments;
mod bluebubbles_host;
mod claude;
mod commands;
mod config;
mod contacts;
mod db;
mod error;
mod followups;
mod gemini;
mod gmail;
mod poller;
mod recovery;
mod scheduler;
mod sender;
mod tmux;
mod transcripts;
mod web;

use crate::attachments::AttachmentDownloader;
use crate::claude::ClaudeInvoker;
use crate::commands::{CommandHandler, CommandParser};
use crate::config::Config;
use crate::contacts::ContactResolver;
use crate::db::{Database, Message};
use crate::error::{Result, SinkError};
use crate::followups::{Followup, FollowupsDb};
use crate::gemini::GeminiExtractor;
use crate::poller::Poller;
use crate::scheduler::NotificationScheduler;
use crate::sender::Sender;
use crate::tmux::TmuxConfig;
use crate::transcripts::{Transcript, TranscriptsDb};
use regex::Regex;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::time::{interval, Duration};
use tracing::{debug, error, info, warn};

/// Extract the first http(s) URL from message text, if any. Used to surface a
/// `link=` field for blank/link-only messages so the session can fetch it.
fn extract_first_url(text: &str) -> Option<String> {
    let re = Regex::new(r"https?://[^\s]+").ok()?;
    re.find(text).map(|m| m.as_str().to_string())
}

/// True if a captured pane line marks the end of an assistant turn / start of
/// TUI chrome — used to bound a reply when the agent dropped the closing tag.
/// `✻ …` is the post-turn summary ("Crunched for 50s"), `❯`/`›` is the input box or
/// an echoed user line, `─` is a separator rule, and `● [REPLY-`/`[CMD-` begin a
/// new turn. "esc to interrupt" only appears while a turn is still streaming.
fn is_tui_boundary(line_trimmed: &str) -> bool {
    line_trimmed.starts_with('✻')
        || line_trimmed.starts_with('❯')
        || line_trimmed.starts_with('›')
        || line_trimmed.starts_with('─')
        || line_trimmed.starts_with("● [REPLY-")
        || line_trimmed.starts_with("[CMD-")
        || line_trimmed.contains("esc to interrupt")
}

/// Extract the [REPLY-id]...[/REPLY-id] content from captured tmux output.
///
/// Claude occasionally emits the `[REPLY-id]` opener but drops the matching
/// `[/REPLY-id]` closer (usually on long answers). Rather than fail — leaving a
/// complete, on-screen answer undelivered — we fall back to taking everything
/// from the opener up to the first TUI boundary line (the `✻ …` turn summary,
/// the input prompt, etc.). `rfind` on the opener also handles the case where an
/// earlier dropped attempt and a resend both left an opener in the buffer.
fn extract_reply(output: &str, id: &str) -> std::result::Result<String, String> {
    let start_tag = format!("[REPLY-{}]", id);
    let end_tag = format!("[/REPLY-{}]", id);

    let start = match output.rfind(&start_tag) {
        Some(s) => s,
        None => return Err(format!("Response missing [REPLY-{}] tags", id)),
    };
    let body_start = start + start_tag.len();

    // Clean path: matching closing tag present after the opener.
    if let Some(end) = output[body_start..].find(&end_tag) {
        return Ok(output[body_start..body_start + end].trim().to_string());
    }

    // Recovery path: closer missing — take the body up to the first TUI boundary.
    let mut body_lines: Vec<&str> = Vec::new();
    for (i, line) in output[body_start..].lines().enumerate() {
        // i == 0 is the remainder of the opener line (response text), never a boundary.
        if i > 0 && is_tui_boundary(line.trim_start()) {
            break;
        }
        body_lines.push(line);
    }
    let body = body_lines.join("\n").trim().to_string();
    if body.is_empty() {
        return Err(format!(
            "Response missing [/REPLY-{}] tag and no recoverable body before TUI boundary",
            id
        ));
    }
    warn!(
        "extract_reply: [/REPLY-{}] tag missing; recovered {} chars up to TUI boundary",
        id,
        body.len()
    );
    Ok(body)
}

/// Extract pre-reply pane trace between `[/CMD-id]` and `[REPLY-id]` for TMUX transcripts.
fn extract_tmux_thinking(output: &str, id: &str) -> Option<String> {
    let cmd_close = format!("[/CMD-{}]", id);
    let reply_open = format!("[REPLY-{}]", id);
    let after_cmd = match output.rfind(&cmd_close) {
        Some(pos) => &output[pos + cmd_close.len()..],
        None => output,
    };
    let before_reply = match after_cmd.rfind(&reply_open) {
        Some(pos) => &after_cmd[..pos],
        None => after_cmd,
    };
    let trimmed = before_reply.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize logging
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("sink=info".parse().unwrap()),
        )
        .init();

    info!("Sink daemon starting");

    // Record startup time - only process messages after this
    let startup_time = chrono::Utc::now().timestamp_millis();
    info!(
        "Startup time: {} (will ignore older messages)",
        startup_time
    );

    // Load config
    let config_path = std::env::var("SINK_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/etc/sink/config.toml"));

    let config = if config_path.exists() {
        info!("Loading config from {:?}", config_path);
        Config::load(&config_path)?
    } else {
        info!(
            "Using default config (no config file found at {:?})",
            config_path
        );
        Config::default()
    };

    // Open main database
    info!("Opening database at {:?}", config.database.path);
    let db = Database::open(&config.database.path)?;

    // Recover any messages stuck in "processing" from a previous crash
    match db.recover_stuck_processing() {
        Ok(count) if count > 0 => {
            warn!("Recovered {} message(s) stuck in 'processing' status", count);
        }
        Ok(_) => {}
        Err(e) => {
            error!("Failed to recover stuck messages: {}", e);
        }
    }

    // Open transcripts database (if configured via databases section)
    let transcripts_db_path = config
        .databases
        .as_ref()
        .map(|d| d.transcripts.clone())
        .unwrap_or_else(|| PathBuf::from("/var/lib/sink/transcripts.db"));
    let transcripts_db = TranscriptsDb::open(&transcripts_db_path)?;
    info!("Transcripts database at {:?}", transcripts_db_path);

    // Open followups database (if configured)
    let followups_db_path = config
        .databases
        .as_ref()
        .map(|d| d.followups.clone())
        .unwrap_or_else(|| PathBuf::from("/var/lib/sink/followups.db"));
    let followups_db = FollowupsDb::open(&followups_db_path)?;
    info!("Followups database at {:?}", followups_db_path);

    // Initialize Gemini extractor (if configured and API key available)
    let gemini = config.gemini.as_ref().and_then(|g| {
        match GeminiExtractor::new(g.clone()) {
            Some(extractor) => {
                info!("Gemini extractor enabled (model: {})", g.model);
                Some(extractor)
            }
            None => {
                warn!("Gemini configured but no API key found (set GEMINI_API_KEY env var or api_key in config)");
                None
            }
        }
    });

    // Determine execution mode (ACP > tmux > Claude).
    // Rolling back from ACP to tmux is a one-line config change: set `[acp] enabled = false`.
    let acp_config = config.acp.as_ref().filter(|a| a.enabled).cloned();
    let use_acp = acp_config.is_some();
    let use_tmux = !use_acp && config.tmux.is_some();
    let tmux_config = if use_tmux {
        config.tmux.as_ref().map(|t| TmuxConfig {
            window: t.window.clone(),
            restart_command: t.restart_command.clone(),
            startup_command: t.startup_command.clone(),
            fallback_command: t.fallback_command.clone(),
            prompt: t.prompt.clone(),
            timeout_secs: t.timeout_secs,
            extended_timeout_secs: t.extended_timeout_secs,
            capture_lines: t.capture_lines,
            capture_interval_ms: t.capture_interval_ms,
            fallback_active: Arc::new(AtomicBool::new(false)),
        })
    } else {
        None
    };

    let live_status: acp::SharedLiveStatus = Arc::new(std::sync::RwLock::new(
        if let Some(ref ac) = acp_config {
            acp::LiveStatus::new("acp", ac.model.clone(), &ac.session_mode)
        } else if let Some(ref tc) = tmux_config {
            let mut st = acp::LiveStatus::new("tmux", tc.restart_command.clone(), &tc.window);
            st.active_model = tc.restart_command.clone();
            st
        } else {
            acp::LiveStatus::new("claude", Some(config.claude.binary.clone()), "per_chat")
        },
    ));

    let active_execution: acp::SharedActiveExecution = Arc::new(std::sync::RwLock::new(None));

    let acp_runtime = if let Some(ref ac) = acp_config {
        let working_dir = ac
            .working_dir
            .clone()
            .unwrap_or_else(|| config.claude.working_dir.clone());
        let runtime = acp::AcpRuntime::new(
            ac.clone(),
            working_dir.clone(),
            config.database.path.clone(),
            transcripts_db_path.clone(),
            live_status.clone(),
            active_execution.clone(),
        );
        info!(
            "ACP mode enabled (binary: {}, model: {:?}, session_mode: {}, cwd: {:?})",
            ac.binary, ac.model, ac.session_mode, working_dir
        );
        runtime.start().await?;
        Some(runtime)
    } else if use_tmux {
        info!("TMUX mode enabled, window: {}",
            tmux_config.as_ref().map(|c| c.window.as_str()).unwrap_or("?")
        );
        if let Some(tc) = tmux_config
            .as_ref()
            .filter(|tc| tc.restart_command.is_some())
        {
            if recovery::has_pending(&db, &tc.window)?
                && crate::tmux::master_window_exists(&tc.window).map_err(SinkError::Config)?
            {
                info!("Preserving tmux agent and scrollback: undelivered replies are still pending");
            } else {
                crate::tmux::restart_agent(tc, &config.claude.working_dir).map_err(|e| {
                    SinkError::Config(format!("Failed to restart tmux agent: {}", e))
                })?;
                crate::tmux::run_startup_command(tc).await.map_err(|e| {
                    SinkError::Config(format!("Failed to initialize tmux agent: {}", e))
                })?;
            }
        }
        None
    } else {
        info!("Claude mode enabled (no active [acp] or [tmux] config section)");
        None
    };

    // Initialize components
    let poller = Poller::new(config.clone());
    let invoker = ClaudeInvoker::new(config.clone());
    let sender = Sender::new(config.clone());
    let attachment_downloader = AttachmentDownloader::new(config.clone());
    let contact_resolver = ContactResolver::new(&config);
    if contact_resolver.enabled() {
        info!("Contact name resolution enabled");
    }

    // Set up signal handling for graceful shutdown (SIGINT + SIGTERM)
    let running = Arc::new(AtomicBool::new(true));
    let r = running.clone();

    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sigterm = signal(SignalKind::terminate()).ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    info!("Received SIGINT shutdown signal");
                }
                _ = async {
                    if let Some(ref mut s) = sigterm {
                        s.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    info!("Received SIGTERM shutdown signal");
                }
            }
        }
        #[cfg(not(unix))]
        {
            tokio::signal::ctrl_c().await.ok();
            info!("Received shutdown signal");
        }
        r.store(false, Ordering::SeqCst);
    });

    let reply_delivery_lock = Arc::new(tokio::sync::Mutex::new(()));
    if use_acp {
        tokio::spawn(recovery::run_outbox(
            config.clone(),
            running.clone(),
            reply_delivery_lock.clone(),
        ));
    } else if let Some(tc) = tmux_config.clone() {
        tokio::spawn(recovery::run(
            config.clone(),
            tc,
            running.clone(),
            reply_delivery_lock.clone(),
        ));
    }

    // Spawn notification scheduler (if notifications enabled)
    if let Some(ref notif_config) = config.notifications {
        if notif_config.enabled {
            let scheduler = NotificationScheduler::new(
                followups_db_path.clone(),
                transcripts_db_path.clone(),
                config.clone(),
                notif_config.clone(),
                running.clone(),
            );
            tokio::spawn(async move {
                scheduler.run().await;
            });
            info!("Notification scheduler spawned");
        }
    } else {
        // Default: enable scheduler if gemini is configured
        if config.gemini.is_some() {
            let default_notif_config = crate::config::NotificationsConfig {
                enabled: true,
                scheduler_interval_secs: 60,
                default_snooze_mins: 60,
                max_retries: 3,
            };
            let scheduler = NotificationScheduler::new(
                followups_db_path.clone(),
                transcripts_db_path.clone(),
                config.clone(),
                default_notif_config,
                running.clone(),
            );
            tokio::spawn(async move {
                scheduler.run().await;
            });
            info!("Notification scheduler spawned (default config)");
        }
    }

    // Spawn web server (if enabled)
    let web_enabled = config.web_server.as_ref().map(|w| w.enabled).unwrap_or(true);
    if web_enabled {
        let web_config = config.web_server.clone().unwrap_or_default();
        let state = web::AppState {
            db_path: config.database.path.clone(),
            transcripts_db_path: transcripts_db_path.clone(),
            live_status: live_status.clone(),
            active_execution: active_execution.clone(),
            acp: acp_runtime.clone(),
        };
        let host = web_config.host.clone();
        let port = web_config.port;
        tokio::spawn(async move {
            web::run_server(state, &host, port).await;
        });
        info!("Admin panel at http://{}:{}", web_config.host, web_config.port);
    }

    info!(
        "Starting poll loop (interval: {}s)",
        config.polling.interval_secs
    );

    let mut poll_interval = interval(Duration::from_secs(config.polling.interval_secs));
    let mut message_count: u64 = 0;
    let mut gmail_auth_pending: Option<gmail::GmailAuthPending> = None;

    // Find the BlueBubbles Mac before the first poll (LAN name → LAN IP → Tailscale).
    bluebubbles_host::resolve(&config).await;
    let reresolver = bluebubbles_host::Reresolver::new();

    while running.load(Ordering::SeqCst) {
        poll_interval.tick().await;

        // Repair a missing agent window even when there are no new messages.
        // A failed repair must not prevent polling; retry on the next cycle.
        if let Some(ref tc) = tmux_config {
            if let Err(e) = crate::tmux::ensure_agent_window(tc, &config.claude.working_dir).await {
                error!("Failed to ensure tmux agent window: {}", e);
            }
        }

        // Poll for new messages
        match poller.poll_and_store(&db, startup_time).await {
            Ok(new_messages) => {
                if !new_messages.is_empty() {
                    info!("Found {} new incoming messages", new_messages.len());
                }
            }
            Err(e) => {
                error!("Polling error: {}", e);
                // The Mac may have moved (new DHCP lease, off-LAN): re-probe candidates.
                reresolver.after_failure(&config).await;
                continue;
            }
        }

        // Process pending messages if not already processing
        let is_processing = match db.is_processing() {
            Ok(v) => v,
            Err(e) => {
                error!("Database error checking processing status: {}", e);
                continue;
            }
        };
        if is_processing {
            continue;
        }

        let pending = match db.get_pending_messages() {
            Ok(v) => v,
            Err(e) => {
                error!("Database error getting pending messages: {}", e);
                continue;
            }
        };
        if pending.is_empty() {
            continue;
        }

        // Check if the batch window has elapsed for this chat
        // (wait until no new messages have arrived for batch_window_secs)
        let oldest_pending = &pending[0];
        let batch_window_ms = (config.polling.batch_window_secs * 1000) as i64;
        let now_ms = chrono::Utc::now().timestamp_millis();

        let newest_ts = match db.newest_pending_timestamp_for_chat(&oldest_pending.chat_guid) {
            Ok(Some(ts)) => ts,
            Ok(None) => continue,
            Err(e) => {
                error!("Database error checking batch window: {}", e);
                continue;
            }
        };

        if now_ms - newest_ts < batch_window_ms {
            debug!(
                "Batch window not elapsed for chat {} ({:.1}s remaining)",
                oldest_pending.chat_guid,
                (batch_window_ms - (now_ms - newest_ts)) as f64 / 1000.0
            );
            continue;
        }

        // Batch all pending messages from this chat
        let batch = match db.get_pending_messages_for_chat(&oldest_pending.chat_guid) {
            Ok(v) => v,
            Err(e) => {
                error!("Database error getting batch: {}", e);
                continue;
            }
        };

        // Build a combined message from the batch
        let msg = if batch.len() == 1 {
            batch[0].clone()
        } else {
            info!("Batching {} messages from chat {}", batch.len(), batch[0].chat_guid);
            let combined_text = batch
                .iter()
                .map(|m| m.text.as_str())
                .collect::<Vec<_>>()
                .join("\n");
            let combined_attachments = batch
                .iter()
                .flat_map(|m| m.attachments.clone())
                .collect::<Vec<_>>();
            Message {
                text: combined_text,
                attachments: combined_attachments,
                // Use the first message's metadata (guid, sender, etc.)
                ..batch[0].clone()
            }
        };
        // Track all guids in the batch for marking status later
        let batch_guids: Vec<String> = batch.iter().map(|m| m.guid.clone()).collect();

        info!(
            "Processing message from {} in {}",
            msg.sender, msg.chat_guid
        );

        // Check if this is a gmail auth callback URL (intercept before anything else)
        if gmail_auth_pending.is_some() && gmail::is_callback_url(&msg.text) {
            info!("Received Gmail auth callback URL, completing authentication");
            if let Some(pending) = gmail_auth_pending.take() {
                let success = pending.complete(msg.text.trim()).await;
                if success {
                    info!("Gmail re-authentication succeeded");
                } else {
                    warn!("Gmail re-authentication failed");
                }
            }
            // Swallow the message silently
            for guid in &batch_guids {
                if let Err(e) = db.mark_processed(guid, None, None) {
                    error!("Failed to mark gmail callback as processed: {}", e);
                }
            }
            continue;
        }

        // Check if this is a control command (before Claude invocation)
        if let Some(command) = CommandParser::parse(&msg.text) {
            info!("Detected control command: {:?}", command);

            let default_snooze = config
                .notifications
                .as_ref()
                .map(|n| n.default_snooze_mins)
                .unwrap_or(60);

            let handler = CommandHandler::new(&followups_db, default_snooze);
            match handler.handle(command, &msg.chat_guid, &msg.sender) {
                Ok(response) => {
                    if let Err(e) = sender.send_with_retry(&msg.chat_guid, &response, 10).await {
                        error!("Failed to send command response: {}", e);
                    }
                    for guid in &batch_guids {
                        if let Err(e) = db.mark_processed(guid, None, None) {
                            error!("Failed to mark command as processed: {}", e);
                        }
                    }
                }
                Err(e) => {
                    error!("Command handler error: {}", e);
                    let reason = format!("Command handler error: {}", e);
                    for guid in &batch_guids {
                        let _ = db.mark_failed(guid, &reason);
                    }
                }
            }
            continue; // Skip Claude invocation for commands
        }

        // For group chats, check if message is addressed to Claude
        if let Some(ref gemini_client) = gemini {
            match poller.get_chat_participant_count(&msg.chat_guid).await {
                Ok(participant_count) => {
                    if participant_count > 2 {
                        debug!(
                            "Group chat detected ({} participants), checking if addressed to Claude",
                            participant_count
                        );

                        // Get conversation history for context
                        let history_for_check = db
                            .get_recent_messages_for_chat(&msg.chat_guid, 10)
                            .unwrap_or_default();

                        // Build conversation string for Gemini
                        let conversation: String = history_for_check
                            .iter()
                            .filter(|m| m.guid != msg.guid)
                            .map(|m| {
                                let sender_name = if m.is_from_me { "Claude" } else { &m.sender };
                                format!("{}: {}", sender_name, m.text)
                            })
                            .collect::<Vec<_>>()
                            .join("\n");

                        match gemini_client
                            .check_if_addressed_to_claude(&conversation, &msg.text, &msg.sender)
                            .await
                        {
                            Ok(check) => {
                                if !check.addressed_to_claude {
                                    info!(
                                        "Message not addressed to Claude: {}",
                                        check.reason
                                    );
                                    for guid in &batch_guids {
                                        if let Err(e) = db.mark_not_for_claude(guid, &check.reason) {
                                            error!("Failed to mark as not_for_claude: {}", e);
                                        }
                                    }
                                    continue; // Skip Claude invocation
                                }
                                debug!("Message IS addressed to Claude: {}", check.reason);
                            }
                            Err(e) => {
                                // On Gemini error, default to responding (fail-open for 1:1-like behavior)
                                warn!("Gemini addressed check failed, defaulting to respond: {}", e);
                            }
                        }
                    }
                }
                Err(e) => {
                    // On error getting participant count, default to responding
                    warn!("Failed to get participant count, defaulting to respond: {}", e);
                }
            }
        }

        for guid in &batch_guids {
            if let Err(e) = db.update_status(guid, "processing") {
                error!("Failed to update status to processing: {}", e);
            }
        }

        // Get conversation history for context
        let history = match db.get_recent_messages_for_chat(
            &msg.chat_guid,
            config.context.message_history_count,
        ) {
            Ok(v) => v,
            Err(e) => {
                error!("Failed to get chat history: {}", e);
                let reason = format!("Failed to get chat history: {}", e);
                for guid in &batch_guids {
                    let _ = db.mark_failed(guid, &reason);
                }
                continue;
            }
        };

        // Filter out the batched messages from history
        let history: Vec<_> = history
            .into_iter()
            .filter(|m| !batch_guids.contains(&m.guid))
            .collect();

        // Download every attachment and hand the paths to Claude — the Read tool
        // (and the model itself) can figure out what each file is. BOTH tmux and
        // Claude modes need these.
        let attachment_paths = if msg.attachments.is_empty() {
            Vec::new()
        } else {
            info!("Downloading {} attachment(s)", msg.attachments.len());
            attachment_downloader
                .download_all(&msg.attachments, &msg.guid)
                .await
        };

        // Surface the first URL in the message text (covers blank/link-only messages).
        let link = extract_first_url(&msg.text);

        // Resolve the sender handle to a contact display name (read-only, via the
        // contacts instance). Cached in-memory across messages.
        let from_name = contact_resolver.resolve(&msg.sender).await;

        let mut queued_reply_id = None;
        let mut acp_completed_session: Option<String> = None;
        let mut cancelled_by_operator = false;
        let mut recorded_transcript_id: Option<i64> = None;

        // Execute command via ACP, tmux, or Claude depending on configuration
        let execution_result = if let Some(ref rt) = acp_runtime {
            let notice_secs = acp_config
                .as_ref()
                .map(|c| c.progress_notice_secs)
                .unwrap_or(300);
            let notice_chat = msg.chat_guid.clone();
            let notice_sender = Sender::new(config.clone());

            info!(
                "ACP: Running turn (from={}, name={:?}, {} attachment(s), link={})",
                msg.sender,
                from_name,
                attachment_paths.len(),
                link.is_some()
            );

            match rt
                .execute_turn(
                    acp::PromptInput {
                        message_guid: &msg.guid,
                        batch_guids: &batch_guids,
                        chat_guid: &msg.chat_guid,
                        sender: &msg.sender,
                        sender_name: from_name.as_deref(),
                        text: &msg.text,
                        history: &history,
                        attachment_paths: &attachment_paths,
                        link: link.as_deref(),
                    },
                    move || async move {
                        let notice = format!(
                            "⏳ Still working on this — no response yet after {} seconds. I'll keep going and send the answer here as soon as it's ready.",
                            notice_secs
                        );
                        if let Err(se) = notice_sender.send_with_retry(&notice_chat, &notice, 2).await {
                            error!("Failed to send ACP progress notice: {}", se);
                        }
                    },
                )
                .await
            {
                Ok(res) => {
                    info!(
                        "ACP: Turn finished ({}, {} chars, {}ms, tokens in={:?} out={:?} thought={:?} total={:?})",
                        res.stop_reason,
                        res.response_text.len(),
                        res.duration_ms,
                        res.input_tokens,
                        res.output_tokens,
                        res.thought_tokens,
                        res.total_tokens
                    );
                    recorded_transcript_id = res.transcript_id;
                    let outbox_id = uuid::Uuid::new_v4().simple().to_string();
                    if let Err(e) = recovery::register(
                        &db,
                        &outbox_id,
                        recovery::ACP_OUTBOX_WINDOW,
                        &msg.chat_guid,
                        &batch_guids,
                    ) {
                        warn!("ACP: Could not register durable outbox entry ({}); sending directly", e);
                    } else {
                        queued_reply_id = Some(outbox_id);
                    }
                    acp_completed_session = Some(res.session_id.clone());
                    Ok((res.response_text, Some(res.session_id)))
                }
                Err(acp::AcpPromptError::QuotaLimit(err_msg))
                    if acp_config
                        .as_ref()
                        .and_then(|c| c.quota_fallback.as_deref())
                        == Some("claude") =>
                {
                    warn!(
                        "ACP quota limit reached ({}); falling back to Claude CLI",
                        err_msg
                    );
                    let session_id = db.get_session_for_chat(&msg.chat_guid).ok().flatten();
                    let prompt = invoker.build_prompt(&msg, &history, &attachment_paths);
                    match invoker.invoke(&prompt, session_id.as_deref()).await {
                        Ok(result) => {
                            let tr = Transcript {
                                message_guid: msg.guid.clone(),
                                chat_guid: msg.chat_guid.clone(),
                                session_id: result.session_id.clone(),
                                prompt_sent: prompt,
                                raw_stdout: result.raw_stdout,
                                raw_stderr: (!result.raw_stderr.is_empty()).then_some(result.raw_stderr),
                                exit_code: result.exit_code,
                                messages_json: result.messages_json,
                                tool_calls_json: result.tool_calls_json,
                                cost_usd: result.cost_usd,
                                input_tokens: result.input_tokens,
                                output_tokens: result.output_tokens,
                                claude_model: result.model,
                                working_dir: config.claude.working_dir.to_string_lossy().to_string(),
                                duration_ms: result.duration_ms,
                                created_at: chrono::Utc::now().timestamp_millis(),
                                backend: Some("claude".to_string()),
                                stop_reason: Some("end_turn".to_string()),
                                ..Default::default()
                            };
                            recorded_transcript_id = transcripts_db
                                .upsert_transcript(None, &tr, &batch_guids)
                                .ok();
                            Ok((result.response_text, result.session_id))
                        }
                        Err(e) => Err(format!("ACP quota hit and Claude fallback failed: {e}")),
                    }
                }
                Err(acp::AcpPromptError::Cancelled) => {
                    warn!("ACP turn cancelled by operator");
                    cancelled_by_operator = true;
                    Err("Cancelled from admin panel".to_string())
                }
                Err(e) => Err(e.to_string()),
            }
        } else if use_tmux {
            // TMUX MODE: Wrap message with unique ID and extract matching [REPLY-ID] from output
            if let Some(ref tc) = tmux_config {
                debug!("Using TMUX mode for message: {}", msg.text);

                // IDs must stay unique across the lifetime of the durable queue.
                let id = uuid::Uuid::new_v4().simple().to_string();

                // Daemon metadata goes as bracketed tokens AFTER the pristine [CMD-id]
                // opening tag (and before the user text), so id extraction — the first ']'
                // following "[CMD-" — is unaffected. from= is always present; attachment=
                // (paths joined by '|') and link= appear only when relevant.
                let mut meta = format!("[from={}]", msg.sender);
                if let Some(ref name) = from_name {
                    meta.push_str(&format!("[name={}]", name));
                }
                if !attachment_paths.is_empty() {
                    meta.push_str(&format!("[attachment={}]", attachment_paths.join("|")));
                }
                if let Some(ref url) = link {
                    meta.push_str(&format!("[link={}]", url));
                }
                let wrapped = format!("[CMD-{}]{}{}[/CMD-{}]", id, meta, msg.text, id);
                if let Err(e) = recovery::register(&db, &id, &tc.window, &msg.chat_guid, &batch_guids) {
                    error!("Cannot persist tmux request; command was not sent: {}", e);
                    for guid in &batch_guids {
                        let _ = db.update_status(guid, "pending");
                    }
                    continue;
                }
                queued_reply_id = Some(id.clone());
                info!("TMUX: Sending wrapped command with ID: {} (from={}, name={:?}, {} attachment(s), link={})",
                    id, msg.sender, from_name, attachment_paths.len(), link.is_some());

                let tmux_started = chrono::Utc::now().timestamp_millis();
                let tmux_raw = match crate::tmux::execute_command(tc, &wrapped).await {
                    Ok(output) => {
                        info!("TMUX: Raw output received, {} chars", output.len());
                        Ok(output)
                    }
                    Err(e) => {
                        // Primary wait (timeout_secs) elapsed without a reply. Notify the
                        // user now, but keep listening for extended_timeout_secs more so a
                        // slow reply can still be delivered as a follow-up.
                        warn!("TMUX primary wait timed out for {}: {}", id, e);
                        let notice = format!(
                            "⏳ Still working on this — no response yet after {} seconds. I'll keep going and send the answer here as soon as it's ready.",
                            tc.timeout_secs
                        );
                        if let Err(se) = sender.send_with_retry(&msg.chat_guid, &notice, 2).await {
                            error!("Failed to send timeout notice: {}", se);
                        }
                        info!(
                            "TMUX: Continuing to listen for [REPLY-{}] for up to {}s more",
                            id, tc.extended_timeout_secs
                        );
                        match crate::tmux::wait_for_reply(
                            tc,
                            &id,
                            &wrapped,
                            tc.extended_timeout_secs,
                        )
                        .await
                        {
                            Ok(output) => {
                                info!("TMUX: Reply for {} arrived during extended wait", id);
                                Ok(output)
                            }
                            Err(e2) => {
                                warn!("TMUX foreground wait ended for {}; background recovery will keep checking: {}", id, e2);
                                Err(format!("Waiting for a late reply; checking every five minutes: {}", e2))
                            }
                        }
                    }
                };
                let tmux_duration = (chrono::Utc::now().timestamp_millis() - tmux_started).max(0);
                match tmux_raw {
                    Ok(output) => {
                        let parsed = extract_reply(&output, &id);
                        let thinking = extract_tmux_thinking(&output, &id);
                        let tr = Transcript {
                            message_guid: msg.guid.clone(),
                            chat_guid: msg.chat_guid.clone(),
                            prompt_sent: wrapped,
                            raw_stdout: output,
                            exit_code: if parsed.is_ok() { 0 } else { 1 },
                            claude_model: tc.restart_command.clone(),
                            working_dir: config.claude.working_dir.to_string_lossy().to_string(),
                            duration_ms: tmux_duration,
                            created_at: tmux_started,
                            backend: Some("tmux".to_string()),
                            thinking,
                            stop_reason: Some(if parsed.is_ok() { "end_turn" } else { "error" }.to_string()),
                            error_text: parsed.as_ref().err().cloned(),
                            ..Default::default()
                        };
                        recorded_transcript_id = transcripts_db
                            .upsert_transcript(None, &tr, &batch_guids)
                            .ok();
                        parsed.map(|c| (c, None::<String>))
                    }
                    Err(err_msg) => {
                        let tr = Transcript {
                            message_guid: msg.guid.clone(),
                            chat_guid: msg.chat_guid.clone(),
                            prompt_sent: wrapped,
                            exit_code: 124,
                            claude_model: tc.restart_command.clone(),
                            working_dir: config.claude.working_dir.to_string_lossy().to_string(),
                            duration_ms: tmux_duration,
                            created_at: tmux_started,
                            backend: Some("tmux".to_string()),
                            stop_reason: Some("timeout".to_string()),
                            error_text: Some(err_msg.clone()),
                            ..Default::default()
                        };
                        let _ = transcripts_db.upsert_transcript(None, &tr, &batch_guids);
                        Err(err_msg)
                    }
                }
            } else {
                Err("TMUX mode enabled but config missing".to_string())
            }
        } else {
            // CLAUDE MODE: Traditional subprocess invocation
            let session_id = match db.get_session_for_chat(&msg.chat_guid) {
                Ok(v) => v,
                Err(e) => {
                    error!("Failed to get session: {}", e);
                    None
                }
            };

            // Build prompt and invoke Claude (attachments already downloaded above).
            let prompt = invoker.build_prompt(&msg, &history, &attachment_paths);
            let started = chrono::Utc::now().timestamp_millis();

            match invoker.invoke(&prompt, session_id.as_deref()).await {
                Ok(result) => {
                    let tr = Transcript {
                        message_guid: msg.guid.clone(),
                        chat_guid: msg.chat_guid.clone(),
                        session_id: result.session_id.clone(),
                        prompt_sent: prompt,
                        raw_stdout: result.raw_stdout,
                        raw_stderr: (!result.raw_stderr.is_empty()).then_some(result.raw_stderr),
                        exit_code: result.exit_code,
                        messages_json: result.messages_json,
                        tool_calls_json: result.tool_calls_json,
                        cost_usd: result.cost_usd,
                        input_tokens: result.input_tokens,
                        output_tokens: result.output_tokens,
                        claude_model: result.model,
                        working_dir: config.claude.working_dir.to_string_lossy().to_string(),
                        duration_ms: result.duration_ms,
                        created_at: started,
                        backend: Some("claude".to_string()),
                        stop_reason: Some("end_turn".to_string()),
                        ..Default::default()
                    };
                    recorded_transcript_id = transcripts_db
                        .upsert_transcript(None, &tr, &batch_guids)
                        .ok();
                    Ok((result.response_text, result.session_id))
                }
                Err(e) => {
                    let err_str = e.to_string();
                    let tr = Transcript {
                        message_guid: msg.guid.clone(),
                        chat_guid: msg.chat_guid.clone(),
                        session_id,
                        prompt_sent: prompt,
                        exit_code: 1,
                        working_dir: config.claude.working_dir.to_string_lossy().to_string(),
                        duration_ms: (chrono::Utc::now().timestamp_millis() - started).max(0),
                        created_at: started,
                        backend: Some("claude".to_string()),
                        stop_reason: Some("error".to_string()),
                        error_text: Some(err_str.clone()),
                        ..Default::default()
                    };
                    let _ = transcripts_db.upsert_transcript(None, &tr, &batch_guids);
                    Err(err_str)
                }
            }
        };

        match execution_result {
            Ok((response_text, session_id_opt)) => {
                info!("Message execution succeeded, response: {} chars", response_text.len());
                let transcript_id = recorded_transcript_id;

                // Send response
                info!("Sending response via iMessage: {} chars", response_text.len());
                let send_result = if let Some(ref id) = queued_reply_id {
                    recovery::deliver(
                        &config.database.path, id, Some(&response_text), &sender, &reply_delivery_lock,
                    ).await
                } else {
                    sender.send_with_retry(&msg.chat_guid, &response_text, 10).await
                };
                match send_result {
                    Ok(response_guid) => {
                        if queued_reply_id.is_none() {
                            for guid in &batch_guids {
                                if let Err(e) = db.mark_processed(
                                    guid,
                                    response_guid.as_deref(),
                                    session_id_opt.as_deref(),
                                ) {
                                    error!("Failed to mark as processed: {}", e);
                                }
                            }
                        } else if let Some(ref sid) = session_id_opt {
                            for guid in &batch_guids {
                                let _ = db.conn().execute(
                                    "UPDATE messages SET session_id = ?1 WHERE guid = ?2",
                                    rusqlite::params![sid, guid],
                                );
                            }
                        }
                        info!("Successfully processed and responded to message");
                        message_count += 1;

                        // Auto-compact ACP session while idle after the reply has already gone out.
                        if let (Some(ref rt), Some(ref sid)) = (&acp_runtime, &acp_completed_session) {
                            rt.maybe_auto_compact(sid).await;
                        }

                        // Every 4th message, check gmail auth (if not already pending)
                        if gmail::should_check(message_count) && gmail_auth_pending.is_none() {
                            if let Some(ref gmail_cfg) = config.gmail {
                                info!("Checking Gmail authentication (message #{})", message_count);
                                if !gmail::check_auth(gmail_cfg).await {
                                    info!("Gmail not authenticated, starting login flow");
                                    if let Some((auth_url, pending)) = gmail::start_login(gmail_cfg).await {
                                        gmail::send_auth_request(&sender, gmail_cfg, &auth_url).await;
                                        gmail_auth_pending = Some(pending);
                                        info!("Gmail auth URL sent, waiting for callback");
                                    }
                                }
                            }
                        }

                        // Extract followups using Gemini (if configured)
                        // DISABLED: Followup extraction is turned off to reduce noise
                        // To re-enable, change `false` to `true` below
                        let _followup_extraction_enabled = false;
                        if _followup_extraction_enabled {
                            if let (Some(ref gemini_client), Some(tid)) = (&gemini, transcript_id) {
                                let conversation = build_conversation_for_extraction(
                                    &history,
                                    &msg,
                                    &response_text,
                                );

                                match gemini_client.extract_followups(&conversation).await {
                                    Ok(extracted) => {
                                        if !extracted.is_empty() {
                                            info!(
                                                "Extracted {} followup(s) from conversation",
                                                extracted.len()
                                            );
                                        }

                                        for ef in extracted {
                                            let notify_at =
                                                gemini_client.parse_relative_time(&ef.notify_at_relative);

                                            let (notify_interval_mins, notify_until) =
                                                if let Some(recurring) = &ef.recurring {
                                                    let until = recurring.until_relative.as_ref().and_then(
                                                        |u| gemini_client.parse_relative_time(u),
                                                    );
                                                    (Some(recurring.interval_mins), until)
                                                } else {
                                                    (None, None)
                                                };

                                            let followup = Followup {
                                                id: None,
                                                transcript_id: tid,
                                                chat_guid: msg.chat_guid.clone(),
                                                sender: msg.sender.clone(),
                                                original_message_guid: msg.guid.clone(),
                                                description: ef.description,
                                                context_summary: Some(ef.context),
                                                trigger_type: ef.followup_type,
                                                notify_at,
                                                notify_interval_mins,
                                                notify_until,
                                                recurrence_count: 0,
                                                status: "pending".to_string(),
                                                created_at: chrono::Utc::now().timestamp_millis(),
                                                sent_at: None,
                                                dismissed_at: None,
                                                notification_guid: None,
                                                user_response: None,
                                            };

                                            if let Err(e) = followups_db.insert_followup(&followup) {
                                                warn!("Failed to insert followup: {}", e);
                                            } else {
                                                info!(
                                                    "Created followup: {} (notify_at: {:?})",
                                                    followup.description, followup.notify_at
                                                );
                                            }
                                        }
                                    }
                                    Err(e) => {
                                        warn!("Gemini extraction failed: {}", e);
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        error!("Failed to send response: {}", e);
                        let reason = format!("Failed to send response: {}", e);
                        if let Some(ref id) = queued_reply_id {
                            if let Err(e) = recovery::defer(&db, id, &reason) {
                                error!("Failed to defer reply delivery: {}", e);
                            }
                        } else {
                            for guid in &batch_guids {
                                let _ = db.mark_failed(guid, &reason);
                            }
                        }
                    }
                }
            }
            Err(e) => {
                error!("Command execution failed: {}", e);

                if let Some(ref id) = queued_reply_id {
                    if let Err(err) = recovery::defer(&db, id, &e) {
                        error!("Failed to record pending late reply: {}", err);
                    }
                } else if cancelled_by_operator {
                    for guid in &batch_guids {
                        let _ = db.mark_failed(guid, &e);
                    }
                } else {
                    // Send error response to user
                    let error_response = format!("⚠️ Error processing command: {}", e);
                    match sender
                        .send_with_retry(&msg.chat_guid, &error_response, 10)
                        .await
                    {
                        Ok(response_guid) => {
                            info!("Sent error response to user");
                            for guid in &batch_guids {
                                if let Err(err) = db.mark_processed(
                                    guid,
                                    response_guid.as_deref(),
                                    None,
                                ) {
                                    error!("Failed to mark as processed: {}", err);
                                }
                            }
                        }
                        Err(send_err) => {
                            error!("Failed to send error response: {}", send_err);
                            let reason = format!(
                                "Agent failed ({}), then sending the error notice also failed: {}",
                                e, send_err
                            );
                            for guid in &batch_guids {
                                let _ = db.mark_failed(guid, &reason);
                            }
                        }
                    }
                }
            }
        }
    }

    if let Some(ref rt) = acp_runtime {
        info!("Shutting down ACP runtime...");
        rt.shutdown().await;
    }

    info!("Sink daemon shutting down");
    Ok(())
}

/// Build a conversation string for Gemini extraction (hard cap: 10 messages)
fn build_conversation_for_extraction(
    history: &[crate::db::Message],
    current_msg: &crate::db::Message,
    claude_response: &str,
) -> String {
    let mut conversation = String::new();

    // Take last 9 messages from history (to leave room for current + response = 10 total)
    let history_slice = if history.len() > 9 {
        &history[history.len() - 9..]
    } else {
        history
    };

    for msg in history_slice {
        let sender = if msg.is_from_me {
            "Claude"
        } else {
            &msg.sender
        };
        conversation.push_str(&format!("{}: {}\n\n", sender, msg.text));
    }

    // Add current message
    conversation.push_str(&format!("{}: {}\n\n", current_msg.sender, current_msg.text));

    // Add Claude's response
    conversation.push_str(&format!("Claude: {}\n", claude_response));

    conversation
}

#[cfg(test)]
mod tests {
    use super::{extract_reply, is_tui_boundary};

    #[test]
    fn clean_path_extracts_between_tags() {
        let out = "noise\n● [REPLY-abcd]hello world\n[/REPLY-abcd]\n✻ Brewed for 5s";
        assert_eq!(extract_reply(out, "abcd").unwrap(), "hello world");
    }

    #[test]
    fn recovers_when_closer_dropped_bounded_by_summary() {
        // Opener present, no [/REPLY-abcd]; body ends at the "✻ …" turn summary.
        let out = "● [REPLY-abcd]line one\n  line two\n\n✻ Crunched for 27s\n\n❯ next prompt";
        assert_eq!(extract_reply(out, "abcd").unwrap(), "line one\n  line two");
    }

    #[test]
    fn recovers_when_closer_dropped_bounded_by_next_cmd() {
        let out = "● [REPLY-abcd]answer body\n[CMD-ef01][from=x]new question[/CMD-ef01]";
        assert_eq!(extract_reply(out, "abcd").unwrap(), "answer body");
    }

    #[test]
    fn rfind_prefers_latest_complete_opener_after_resend() {
        // First attempt dropped the closer; a resend produced a complete pair.
        let out = "● [REPLY-abcd]first try\n✻ Crunched\n❯ resend please\n● [REPLY-abcd]second try\n[/REPLY-abcd]";
        assert_eq!(extract_reply(out, "abcd").unwrap(), "second try");
    }

    #[test]
    fn missing_opener_is_an_error() {
        assert!(extract_reply("just some text", "abcd").is_err());
    }

    #[test]
    fn tui_boundary_detection() {
        assert!(is_tui_boundary("✻ Crunched for 5s"));
        assert!(is_tui_boundary("❯ next"));
        assert!(is_tui_boundary("› next"));
        assert!(is_tui_boundary("[CMD-ab12]hi[/CMD-ab12]"));
        assert!(is_tui_boundary("● [REPLY-ab12]hi"));
        assert!(is_tui_boundary("spinner (esc to interrupt)"));
        assert!(!is_tui_boundary("• a normal bullet list item"));
        assert!(!is_tui_boundary("regular response text"));
    }
}
