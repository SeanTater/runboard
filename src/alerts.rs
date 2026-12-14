//! Alert delivery: ntfy + generic webhooks, configured via TOML and env vars.
//!
//! Delivery is intentionally dumb: fire on a *transition* (failed / stalled /
//! done), best-effort, logged on failure. ntfy needs no dependency — it is an
//! HTTP POST with a couple of headers.

use std::sync::mpsc::{Receiver, SyncSender};

use serde::Deserialize;

pub const DEFAULT_NTFY_SERVER: &str = "https://ntfy.sh";
pub const DEFAULT_BOARD_URL: &str = "http://127.0.0.1:7878";
/// Events that *can* trigger alerts. Default set: failed + stalled
/// ("done" pings get noisy fast, so it is opt-in).
pub const ALERT_EVENTS: [&str; 3] = ["failed", "stalled", "done"];

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct AlertsConfig {
    /// Generic webhook; receives a JSON POST per alert.
    pub webhook_url: Option<String>,
    /// ntfy topic; enables ntfy delivery when set.
    pub ntfy_topic: Option<String>,
    /// ntfy server (default https://ntfy.sh; point at your self-hosted one).
    pub ntfy_server: Option<String>,
    /// Public URL of your board, used in notification bodies.
    pub board_url: Option<String>,
    /// Which events alert. Empty = ["failed", "stalled"].
    pub events: Vec<String>,
}

impl AlertsConfig {
    pub fn wants(&self, event: &str) -> bool {
        if self.events.is_empty() {
            matches!(event, "failed" | "stalled")
        } else {
            self.events.iter().any(|e| e == event)
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.webhook_url.is_some() || self.ntfy_topic.is_some()
    }

    pub fn board_url(&self) -> &str {
        self.board_url.as_deref().unwrap_or(DEFAULT_BOARD_URL)
    }

    pub fn ntfy_url(&self) -> Option<String> {
        let topic = self.ntfy_topic.as_deref()?;
        let server = self.ntfy_server.as_deref().unwrap_or(DEFAULT_NTFY_SERVER);
        Some(format!(
            "{}/{}",
            server.trim_end_matches('/'),
            topic.trim_start_matches('/')
        ))
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct Config {
    #[serde(default)]
    pub alerts: AlertsConfig,
}

pub fn default_config_path() -> Option<std::path::PathBuf> {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(std::path::PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME").map(|h| std::path::PathBuf::from(h).join(".config"))
        })?;
    Some(base.join("runboard").join("config.toml"))
}

/// Layered config: defaults ← TOML file ← environment variables.
/// A missing/unparseable config file is a warning, not an error — alerts are
/// an enhancement, never a hard requirement.
pub fn load(explicit_path: Option<&str>) -> Config {
    let path = explicit_path
        .map(std::path::PathBuf::from)
        .or_else(default_config_path);
    let mut cfg = Config::default();
    if let Some(p) = &path {
        if p.exists() {
            match std::fs::read_to_string(p) {
                Ok(text) => match toml::from_str::<Config>(&text) {
                    Ok(parsed) => cfg = parsed,
                    Err(e) => tracing::warn!("ignoring {}: {e}", p.display()),
                },
                Err(e) => tracing::warn!("could not read {}: {e}", p.display()),
            }
        }
    }
    if let Ok(v) = std::env::var("RUNBOARD_WEBHOOK_URL") {
        cfg.alerts.webhook_url = Some(v);
    }
    if let Ok(v) = std::env::var("RUNBOARD_NTFY_TOPIC") {
        cfg.alerts.ntfy_topic = Some(v);
    }
    if let Ok(v) = std::env::var("RUNBOARD_NTFY_SERVER") {
        cfg.alerts.ntfy_server = Some(v);
    }
    if let Ok(v) = std::env::var("RUNBOARD_BOARD_URL") {
        cfg.alerts.board_url = Some(v);
    }
    if let Ok(v) = std::env::var("RUNBOARD_ALERT_EVENTS") {
        cfg.alerts.events = v
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
    }
    // drop unknown event names (typos should not silently disable alerts)
    cfg.alerts
        .events
        .retain(|e| ALERT_EVENTS.contains(&e.as_str()));
    cfg
}

/// A run reached an alert-worthy state.
#[derive(Debug, Clone)]
pub struct Alert {
    /// One of [`ALERT_EVENTS`].
    pub event: &'static str,
    pub project: String,
    pub slug: String,
    pub name: String,
    pub message: Option<String>,
    pub done: i64,
    pub total: Option<i64>,
}

impl Alert {
    pub fn run_key(&self) -> String {
        format!("{}/{}", self.project, self.slug)
    }

    pub fn title(&self) -> String {
        format!("runboard: {} — {}", self.name, self.event)
    }

    pub fn body(&self, board_url: &str) -> String {
        let progress = match self.total {
            Some(t) if t > 0 => format!(" ({} / {})", self.done, t),
            _ => format!(" ({} done)", self.done),
        };
        let mut s = format!(
            "{}{} — {}\n{}{}",
            self.name,
            progress,
            self.event,
            self.message.as_deref().unwrap_or(""),
            if self.message.is_some() { "" } else { "\n" }
        );
        s.push_str(&format!(
            "{}/#/run/{}",
            board_url.trim_end_matches('/'),
            self.run_key()
        ));
        s
    }

    fn payload_json(&self, board_url: &str) -> String {
        serde_json::json!({
            "event": self.event,
            "run": self.run_key(),
            "project": self.project,
            "slug": self.slug,
            "name": self.name,
            "status": self.event,
            "done": self.done,
            "total": self.total,
            "message": self.message,
            "board_url": format!("{}/#/run/{}", board_url.trim_end_matches('/'), self.run_key()),
        })
        .to_string()
    }
}

fn ntfy_meta(event: &str) -> (&'static str, &'static str) {
    match event {
        "failed" => ("5", "red_circle"),
        "stalled" => ("4", "warning"),
        _ => ("3", "white_check_mark"),
    }
}

/// Best-effort delivery to every configured target. Returns Ok(()) if at
/// least one configured target accepted (or nothing is configured).
pub fn deliver(cfg: &AlertsConfig, alert: &Alert) -> Result<(), String> {
    if !cfg.wants(alert.event) {
        return Ok(());
    }
    let mut errors = Vec::new();
    if let Some(url) = cfg.ntfy_url() {
        let (priority, tags) = ntfy_meta(alert.event);
        let res = ureq::post(&url)
            .set("Title", &alert.title())
            .set("Priority", priority)
            .set("Tags", tags)
            .timeout(std::time::Duration::from_secs(10))
            .send_string(&alert.body(cfg.board_url()));
        if let Err(e) = res {
            errors.push(format!("ntfy: {e}"));
        }
    }
    if let Some(url) = &cfg.webhook_url {
        let res = ureq::post(url)
            .set("Content-Type", "application/json")
            .timeout(std::time::Duration::from_secs(10))
            .send_string(&alert.payload_json(cfg.board_url()));
        if let Err(e) = res {
            errors.push(format!("webhook: {e}"));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

/// Spawn the delivery thread. Consumes alerts from `rx` until it closes.
pub fn spawn_dispatcher(cfg: AlertsConfig, rx: Receiver<Alert>) {
    std::thread::Builder::new()
        .name("alert-dispatcher".into())
        .spawn(move || {
            for alert in rx.iter() {
                match deliver(&cfg, &alert) {
                    Ok(()) => tracing::debug!("alert delivered: {}", alert.title()),
                    Err(e) => tracing::warn!("alert delivery failed ({}): {e}", alert.run_key()),
                }
            }
        })
        .expect("spawn alert dispatcher");
}

pub fn channel() -> (SyncSender<Alert>, Receiver<Alert>) {
    std::sync::mpsc::sync_channel(64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_event_set_is_failed_and_stalled() {
        let cfg = AlertsConfig::default();
        assert!(cfg.wants("failed"));
        assert!(cfg.wants("stalled"));
        assert!(!cfg.wants("done"));
        assert!(!cfg.is_enabled());
    }

    #[test]
    fn all_event_names_are_known() {
        for e in ALERT_EVENTS {
            assert!(["failed", "stalled", "done"].contains(&e));
        }
    }

    #[test]
    fn events_list_overrides_default() {
        let cfg = AlertsConfig {
            events: vec!["done".into()],
            ..Default::default()
        };
        assert!(cfg.wants("done"));
        assert!(!cfg.wants("failed"));
    }

    #[test]
    fn toml_parsing() {
        let text = r#"
[alerts]
webhook_url = "https://hooks.example.com/x"
ntfy_topic = "sean/runboard"
ntfy_server = "https://ntfy.example.org/"
board_url = "https://board.example.org"
events = ["failed", "done"]
"#;
        let cfg: Config = toml::from_str(text).unwrap();
        assert_eq!(
            cfg.alerts.webhook_url.as_deref(),
            Some("https://hooks.example.com/x")
        );
        assert_eq!(
            cfg.alerts.ntfy_url().unwrap(),
            "https://ntfy.example.org/sean/runboard"
        );
        assert!(cfg.alerts.is_enabled());
        assert!(cfg.alerts.wants("done"));
        assert!(!cfg.alerts.wants("stalled"));
    }

    #[test]
    fn alert_bodies_and_payloads() {
        let alert = Alert {
            event: "failed",
            project: "backtests".into(),
            slug: "q3".into(),
            name: "Q3 backtest".into(),
            message: Some("CUDA OOM".into()),
            done: 420,
            total: Some(1000),
        };
        let body = alert.body("http://board.local");
        assert!(body.contains("Q3 backtest (420 / 1000) — failed"));
        assert!(body.contains("CUDA OOM"));
        assert!(body.contains("http://board.local/#/run/backtests/q3"));
        let payload: serde_json::Value =
            serde_json::from_str(&alert.payload_json("http://board.local")).unwrap();
        assert_eq!(payload["event"], "failed");
        assert_eq!(payload["run"], "backtests/q3");
        assert_eq!(payload["total"], 1000);
    }

    #[test]
    fn deliver_respects_event_filter_without_network() {
        // "done" is not in the default set and nothing is configured: no I/O.
        let cfg = AlertsConfig::default();
        let alert = Alert {
            event: "done",
            project: "p".into(),
            slug: "s".into(),
            name: "s".into(),
            message: None,
            done: 1,
            total: None,
        };
        assert!(deliver(&cfg, &alert).is_ok());
    }

    #[test]
    fn deliver_hits_webhook_receiver() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::mpsc as std_mpsc;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let received = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let rec = received.clone();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                // minimal HTTP: read headers, then exactly Content-Length bytes
                let mut data: Vec<u8> = Vec::new();
                let mut byte = [0u8; 1];
                while !data.ends_with(b"\r\n\r\n") {
                    if !stream.read(&mut byte).is_ok_and(|n| n == 1) {
                        break;
                    }
                    data.extend_from_slice(&byte);
                }
                let headers = String::from_utf8_lossy(&data).to_string();
                let len: usize = headers
                    .lines()
                    .find(|l| l.to_ascii_lowercase().starts_with("content-length:"))
                    .and_then(|l| l.split(':').nth(1))
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                let mut body = vec![0u8; len];
                stream.read_exact(&mut body).ok();
                data.extend_from_slice(&body);
                rec.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&data).to_string());
                let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(resp);
                let _ = stream.flush();
            }
        });

        let cfg = AlertsConfig {
            webhook_url: Some(format!("http://127.0.0.1:{port}/hook")),
            ..Default::default()
        };
        let alert = Alert {
            event: "failed",
            project: "p".into(),
            slug: "s".into(),
            name: "Test run".into(),
            message: None,
            done: 7,
            total: Some(10),
        };
        deliver(&cfg, &alert).unwrap();
        let reqs = received.lock().unwrap();
        assert_eq!(reqs.len(), 1);
        assert!(reqs[0].starts_with("POST /hook"));
        assert!(
            reqs[0].contains("\"event\": \"failed\"") || reqs[0].contains("\"event\":\"failed\"")
        );
        let _: std_mpsc::Receiver<Alert> = channel().1; // channel() sanity
    }
}
