use crate::error::{Result, SinkError};
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

#[derive(Debug, Deserialize, Clone)]
pub struct Config {
    pub bluebubbles: BlueBubblesConfig,
    pub claude: ClaudeConfig,
    pub polling: PollingConfig,
    pub database: DatabaseConfig,
    pub context: ContextConfig,
    #[serde(default)]
    pub databases: Option<DatabasesConfig>,
    #[serde(default)]
    pub gemini: Option<GeminiConfig>,
    #[serde(default)]
    pub notifications: Option<NotificationsConfig>,
    #[serde(default)]
    pub web_server: Option<WebServerConfig>,
    #[serde(default)]
    pub tmux: Option<TmuxConfigSection>,
    #[serde(default)]
    pub acp: Option<AcpConfigSection>,
    #[serde(default)]
    pub gmail: Option<GmailConfig>,
    #[serde(default)]
    pub contacts: Option<ContactsConfig>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct BlueBubblesConfig {
    /// First choice: normally the Mac's LAN DNS name (e.g. `reasonable-excuse.local`).
    pub host: String,
    /// Tried in order when `host` doesn't answer — normally the last-known LAN IP, then
    /// the Tailscale DNS name. See `bluebubbles_host::resolve`.
    #[serde(default)]
    pub fallback_hosts: Vec<String>,
    pub port: u16,
    pub password: String,
    /// The candidate that last answered. Shared by every clone of the loaded `Config`,
    /// so re-resolving once re-points the poller, sender, attachments and contacts.
    #[serde(skip)]
    pub active_host: Arc<RwLock<Option<String>>>,
}

impl BlueBubblesConfig {
    /// `host` followed by `fallback_hosts`, de-duplicated, in probe order.
    pub fn candidate_hosts(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for h in std::iter::once(&self.host).chain(self.fallback_hosts.iter()) {
            let h = h.trim();
            if !h.is_empty() && !out.iter().any(|o| o == h) {
                out.push(h.to_string());
            }
        }
        out
    }

    /// The host requests should go to right now.
    pub fn current_host(&self) -> String {
        self.active_host
            .read()
            .ok()
            .and_then(|g| g.clone())
            .unwrap_or_else(|| self.host.clone())
    }

    pub fn set_active_host(&self, host: &str) {
        if let Ok(mut g) = self.active_host.write() {
            *g = Some(host.to_string());
        }
    }
}

/// Read-only BlueBubbles instance used to resolve sender handles to contact names.
/// In this deployment the message account (1235) has no address book, so name
/// resolution points at the personal account (1234). host/password default to the
/// main [bluebubbles] values when omitted.
#[derive(Debug, Deserialize, Clone)]
pub struct ContactsConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub host: Option<String>,
    pub port: u16,
    #[serde(default)]
    pub password: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ClaudeConfig {
    pub working_dir: PathBuf,
    pub binary: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct PollingConfig {
    pub interval_secs: u64,
    #[serde(default = "default_batch_window")]
    pub batch_window_secs: u64,
}

fn default_batch_window() -> u64 {
    30
}

#[derive(Debug, Deserialize, Clone)]
pub struct DatabaseConfig {
    pub path: PathBuf,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ContextConfig {
    pub message_history_count: usize,
}

#[derive(Debug, Deserialize, Clone)]
pub struct DatabasesConfig {
    pub messages: PathBuf,
    pub transcripts: PathBuf,
    pub followups: PathBuf,
}

#[derive(Debug, Deserialize, Clone)]
pub struct GeminiConfig {
    #[serde(default)]
    pub api_key: String,  // Can be overridden by GEMINI_API_KEY env var
    #[serde(default = "default_gemini_model")]
    pub model: String,
    #[serde(default = "default_gemini_timeout")]
    pub timeout_secs: u64,
}

impl GeminiConfig {
    /// Get the API key, preferring environment variable over config file
    pub fn get_api_key(&self) -> Option<String> {
        std::env::var("GEMINI_API_KEY")
            .ok()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                if self.api_key.is_empty() {
                    None
                } else {
                    Some(self.api_key.clone())
                }
            })
    }
}

fn default_gemini_model() -> String {
    "gemini-3-flash-preview".to_string()
}

fn default_gemini_timeout() -> u64 {
    30
}

#[derive(Debug, Deserialize, Clone)]
pub struct NotificationsConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_scheduler_interval")]
    pub scheduler_interval_secs: u64,
    #[serde(default = "default_snooze_mins")]
    pub default_snooze_mins: u64,
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
}

fn default_true() -> bool {
    true
}

fn default_scheduler_interval() -> u64 {
    60
}

fn default_snooze_mins() -> u64 {
    60
}

fn default_max_retries() -> u32 {
    3
}

#[derive(Debug, Deserialize, Clone)]
pub struct WebServerConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_web_port")]
    pub port: u16,
    #[serde(default = "default_web_host")]
    pub host: String,
}

fn default_web_port() -> u16 {
    1111
}

fn default_web_host() -> String {
    "0.0.0.0".to_string()
}

#[derive(Debug, Deserialize, Clone)]
pub struct GmailConfig {
    pub account: String,
    pub owner_chat_guid: String,
    #[serde(default = "default_gmail_cli")]
    pub cli_path: String,
}

fn default_gmail_cli() -> String {
    "/usr/local/bin/gmail-cli".to_string()
}

impl Default for WebServerConfig {
    fn default() -> Self {
        WebServerConfig {
            enabled: true,
            port: 1111,
            host: "0.0.0.0".to_string(),
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct TmuxConfigSection {
    #[serde(default = "default_tmux_window")]
    pub window: String,
    /// When set, sink respawns the target pane with this command at daemon startup.
    /// Each message poll also recreates the window if it is missing.
    /// The command runs in an interactive Bash shell so functions and aliases from
    /// ~/.bash_aliases are available.
    #[serde(default)]
    pub restart_command: Option<String>,
    /// Command typed into the primary agent after it is ready. This is not run
    /// for the fallback agent.
    #[serde(default)]
    pub startup_command: Option<String>,
    /// If the primary agent reports an exhausted usage quota, replace its tmux
    /// window with this command and retry the interrupted message once.
    #[serde(default)]
    pub fallback_command: Option<String>,
    #[serde(default = "default_tmux_prompt")]
    pub prompt: String,
    #[serde(default = "default_tmux_timeout")]
    pub timeout_secs: u64,
    #[serde(default = "default_tmux_extended_timeout")]
    pub extended_timeout_secs: u64,
    #[serde(default = "default_tmux_capture_lines")]
    pub capture_lines: usize,
    #[serde(default = "default_tmux_poll_interval")]
    pub capture_interval_ms: u64,
}

fn default_tmux_window() -> String {
    "sink MASTER".to_string()
}

fn default_tmux_prompt() -> String {
    "❯".to_string()
}

fn default_tmux_timeout() -> u64 {
    90
}

fn default_tmux_extended_timeout() -> u64 {
    600
}

fn default_tmux_capture_lines() -> usize {
    200
}

fn default_tmux_poll_interval() -> u64 {
    200
}

/// Optional: talk directly to `agy acp` (or another ACP stdio agent) over
/// JSON-RPC 2.0 instead of injecting keystrokes into a tmux window.
/// Set `enabled = false` and restart `sink` to roll back immediately to `[tmux]`.
#[derive(Debug, Deserialize, Clone)]
pub struct AcpConfigSection {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_acp_binary")]
    pub binary: String,
    #[serde(default = "default_acp_args")]
    pub args: Vec<String>,
    /// Explicit model slug pinned via `session/set_model` after every `session/new`
    /// and `session/resume` (e.g. `"gemini-4-neon-medium"`).
    #[serde(default)]
    pub model: Option<String>,
    /// Working directory for ACP sessions; defaults to `[claude].working_dir`.
    #[serde(default)]
    pub working_dir: Option<PathBuf>,
    /// `"shared"` (default, 1:1 replacement for `sink MASTER`) or `"per_chat"`.
    #[serde(default = "default_acp_session_mode")]
    pub session_mode: String,
    /// Seconds before sending the "Still working..." iMessage notice (default: 300).
    #[serde(default = "default_acp_progress_notice_secs")]
    pub progress_notice_secs: u64,
    /// Hard per-turn timeout in seconds; sends `session/cancel` if exceeded (default: 3600).
    #[serde(default = "default_acp_turn_timeout_secs")]
    pub turn_timeout_secs: u64,
    /// Auto-run `/compact` while idle once context usage reaches this percent (0 = disabled).
    #[serde(default = "default_acp_auto_compact_pct")]
    pub auto_compact_pct: u8,
    /// Optional `--log-file` path passed to the ACP server.
    #[serde(default)]
    pub log_file: Option<PathBuf>,
    /// Optional quota-limit fallback: `"claude"` invokes the `[claude]` CLI binary.
    #[serde(default)]
    pub quota_fallback: Option<String>,
}

fn default_acp_binary() -> String {
    "agy".to_string()
}

fn default_acp_args() -> Vec<String> {
    vec![
        "acp".to_string(),
        "--dangerously-skip-permissions".to_string(),
    ]
}

fn default_acp_session_mode() -> String {
    "shared".to_string()
}

fn default_acp_progress_notice_secs() -> u64 {
    300
}

fn default_acp_turn_timeout_secs() -> u64 {
    3600
}

fn default_acp_auto_compact_pct() -> u8 {
    70
}

impl Config {
    pub fn load(path: &std::path::Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| SinkError::Config(format!("Failed to read config file: {}", e)))?;

        toml::from_str(&content)
            .map_err(|e| SinkError::Config(format!("Failed to parse config: {}", e)))
    }

    pub fn bluebubbles_url(&self) -> String {
        format!("http://{}:{}", self.bluebubbles.current_host(), self.bluebubbles.port)
    }

    /// Base URL for the read-only contacts instance, if contact resolution is enabled.
    /// Falls back to the main bluebubbles host (as currently resolved) when
    /// [contacts].host is omitted.
    pub fn contacts_url(&self) -> Option<String> {
        self.contacts.as_ref().filter(|c| c.enabled).map(|c| {
            let host = c.host.clone().unwrap_or_else(|| self.bluebubbles.current_host());
            format!("http://{}:{}", host, c.port)
        })
    }

    /// Password for the contacts instance (falls back to the main bluebubbles password).
    pub fn contacts_password(&self) -> String {
        self.contacts
            .as_ref()
            .and_then(|c| c.password.clone())
            .unwrap_or_else(|| self.bluebubbles.password.clone())
    }
}

impl Default for Config {
    fn default() -> Self {
        Config {
            bluebubbles: BlueBubblesConfig {
                host: "localhost".to_string(),
                fallback_hosts: Vec::new(),
                port: 1234,
                password: "changeme".to_string(),
                active_host: Arc::default(),
            },
            claude: ClaudeConfig {
                working_dir: PathBuf::from("."),
                binary: "claude".to_string(),
            },
            polling: PollingConfig {
                interval_secs: 5,
                batch_window_secs: 30,
            },
            database: DatabaseConfig {
                path: PathBuf::from("/var/lib/sink/messages.db"),
            },
            context: ContextConfig {
                message_history_count: 20,
            },
            databases: None,
            gemini: None,
            notifications: None,
            web_server: None,
            tmux: None,
            acp: None,
            gmail: None,
            contacts: None,
        }
    }
}
