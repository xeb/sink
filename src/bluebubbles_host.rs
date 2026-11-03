//! Find the BlueBubbles Mac when its address moves.
//!
//! The Mac (reasonable-excuse) gets a new DHCP lease after a reboot, which used
//! to leave sink polling a dead IP forever. Instead of one fixed `host`, sink
//! probes an ordered list and uses the first that answers `GET /api/v1/server/info`:
//!
//!   1. `host`               — the LAN DNS name (`reasonable-excuse.local`, mDNS)
//!   2. `fallback_hosts[0]`  — the last-known LAN IP
//!   3. `fallback_hosts[1]`  — the Tailscale DNS name (`reasonable-excuse.<tailnet>.ts.net`)
//!
//! It probes at startup and again whenever polling fails (rate-limited), so a
//! move is picked up without restarting the daemon.

use crate::config::Config;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::{info, warn};

const PROBE_TIMEOUT: Duration = Duration::from_secs(4);
/// Don't re-probe more often than this while BlueBubbles is down.
const MIN_REPROBE_INTERVAL: Duration = Duration::from_secs(30);

async fn answers(client: &reqwest::Client, host: &str, config: &Config) -> bool {
    let url = format!(
        "http://{}:{}/api/v1/server/info?password={}",
        host,
        config.bluebubbles.port,
        urlencoding::encode(&config.bluebubbles.password)
    );
    match client.get(&url).timeout(PROBE_TIMEOUT).send().await {
        Ok(resp) if resp.status().is_success() => true,
        Ok(resp) => {
            warn!("BlueBubbles probe: {}:{} answered HTTP {}", host, config.bluebubbles.port, resp.status());
            false
        }
        Err(e) => {
            warn!("BlueBubbles probe: {}:{} unreachable: {}", host, config.bluebubbles.port, e);
            false
        }
    }
}

/// Probe candidates in order and make the first that answers the active host.
/// Returns it, or `None` (leaving the active host unchanged) if none answer.
pub async fn resolve(config: &Config) -> Option<String> {
    let client = reqwest::Client::new();
    let previous = config.bluebubbles.current_host();
    for host in config.bluebubbles.candidate_hosts() {
        if answers(&client, &host, config).await {
            if host != previous {
                info!("BlueBubbles: now using {}:{} (was {})", host, config.bluebubbles.port, previous);
            } else {
                info!("BlueBubbles: using {}:{}", host, config.bluebubbles.port);
            }
            config.bluebubbles.set_active_host(&host);
            return Some(host);
        }
    }
    warn!(
        "BlueBubbles: no candidate answered on port {} ({}); keeping {}",
        config.bluebubbles.port,
        config.bluebubbles.candidate_hosts().join(", "),
        previous
    );
    None
}

/// Rate-limited `resolve` for the polling error path.
pub struct Reresolver {
    last: Mutex<Option<Instant>>,
}

impl Reresolver {
    pub fn new() -> Self {
        Self { last: Mutex::new(None) }
    }

    pub async fn after_failure(&self, config: &Config) {
        let mut last = self.last.lock().await;
        if last.is_some_and(|t| t.elapsed() < MIN_REPROBE_INTERVAL) {
            return;
        }
        *last = Some(Instant::now());
        drop(last);
        resolve(config).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{routing::get, Router};

    async fn server_info_stub() -> u16 {
        let app = Router::new().route("/api/v1/server/info", get(|| async { "{}" }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        port
    }

    #[tokio::test]
    async fn falls_through_dead_candidates_to_the_first_that_answers() {
        let port = server_info_stub().await;
        let mut config = Config::default();
        config.bluebubbles.host = "reasonable-excuse.invalid".into();
        config.bluebubbles.fallback_hosts = vec!["127.0.0.2".into(), "127.0.0.1".into()];
        config.bluebubbles.port = port;
        // The stub binds 127.0.0.1 only, so 127.0.0.2 refuses — a dead LAN IP.
        let shared = config.clone();

        assert_eq!(resolve(&config).await.as_deref(), Some("127.0.0.1"));
        // Every clone sees the switch — that's how poller/sender/contacts follow it.
        assert_eq!(shared.bluebubbles_url(), format!("http://127.0.0.1:{port}"));
    }

    #[tokio::test]
    async fn keeps_the_current_host_when_nothing_answers() {
        let mut config = Config::default();
        config.bluebubbles.host = "reasonable-excuse.invalid".into();
        config.bluebubbles.fallback_hosts = vec!["reasonable-excuse.invalid".into()];
        config.bluebubbles.port = 9; // discard port; nothing listens
        assert_eq!(resolve(&config).await, None);
        assert_eq!(config.bluebubbles.current_host(), "reasonable-excuse.invalid");
        assert_eq!(config.bluebubbles.candidate_hosts().len(), 1, "duplicates dropped");
    }

    #[test]
    fn contacts_url_follows_the_resolved_host_unless_pinned() {
        let mut config = Config::default();
        config.contacts = Some(crate::config::ContactsConfig {
            enabled: true,
            host: None,
            port: 1234,
            password: None,
        });
        config.bluebubbles.set_active_host("192.168.88.97");
        assert_eq!(config.contacts_url().as_deref(), Some("http://192.168.88.97:1234"));
    }
}
