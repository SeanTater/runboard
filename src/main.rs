//! Runboard — a local dashboard for tracking long-running, agent-driven jobs.
//!
//! One binary: JSON API + SSE + web dashboard + sandboxed custom-widget host.
//! Agents report progress with plain HTTP calls (curl is enough); humans watch
//! the board at localhost.

mod alerts;
mod api;
mod db;

use std::path::PathBuf;

use api::DEFAULT_STALL_AFTER_SECS;

struct Args {
    bind: String,
    port: u16,
    db_path: String,
    artifacts_dir: Option<PathBuf>,
    stall_after: i64,
    config: Option<String>,
}

impl Args {
    fn parse() -> Result<Self, String> {
        let mut bind = "127.0.0.1".to_string();
        let mut port: u16 = 7878;
        let mut db_path = default_db_path();
        let mut artifacts_dir = None;
        let mut stall_after = DEFAULT_STALL_AFTER_SECS;
        let mut config = None;

        let mut argv = std::env::args().skip(1);
        while let Some(arg) = argv.next() {
            let mut next = || argv.next().ok_or_else(|| format!("{arg} requires a value"));
            match arg.as_str() {
                "--bind" => bind = next()?,
                "--port" => {
                    port = next().and_then(|p| p.parse().map_err(|_| format!("bad port: {p}")))?
                }
                "--db" => db_path = next()?,
                "--artifacts-dir" => artifacts_dir = Some(PathBuf::from(next()?)),
                "--stall-after" => {
                    stall_after = next()
                        .and_then(|s| s.parse().map_err(|_| format!("bad stall-after: {s}")))?;
                    if stall_after < 0 {
                        return Err("stall-after must be >= 0".into());
                    }
                }
                "--config" => config = Some(next()?),
                "-h" | "--help" => {
                    print_help();
                    std::process::exit(0);
                }
                "-V" | "--version" => {
                    println!("runboard {}", env!("CARGO_PKG_VERSION"));
                    std::process::exit(0);
                }
                other => return Err(format!("unknown argument: {other}")),
            }
        }
        Ok(Self {
            bind,
            port,
            db_path,
            artifacts_dir,
            stall_after,
            config,
        })
    }
}

fn print_help() {
    println!(
        "runboard — local job/agent dashboard\n\n\
         Usage: runboard [options]\n\n\
         Options:\n\
           --bind <addr>            address to bind (default 127.0.0.1 — local only by design)\n\
           --port <port>            port (default 7878)\n\
           --db <path>              SQLite file (default ~/.local/share/runboard/runboard.sqlite)\n\
           --artifacts-dir <path>   serve files under /artifacts/<path> for image panels\n\
           --stall-after <secs>     default stall threshold (default {DEFAULT_STALL_AFTER_SECS})\n\
           --config <path>          alerts config TOML (default ~/.config/runboard/config.toml)\n\n\
         Agents: fetch http://127.0.0.1:7878/skill.md for the full reporting contract."
    );
}

fn default_db_path() -> String {
    let base = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/share")))
        .unwrap_or_else(|| PathBuf::from("."));
    let dir = base.join("runboard");
    let _ = std::fs::create_dir_all(&dir);
    dir.join("runboard.sqlite").to_string_lossy().to_string()
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "runboard=warn,tower_http=warn".into()),
        )
        .init();

    let args = Args::parse().map_err(|e| anyhow::anyhow!("{e}\n\nrun with --help for usage"))?;
    let config = alerts::load(args.config.as_deref());
    let (alert_tx, alert_rx) = alerts::channel();
    if config.alerts.is_enabled() {
        alerts::spawn_dispatcher(config.alerts.clone(), alert_rx);
        tracing::info!("alerts enabled");
    } else {
        // no targets configured: drain the channel so senders never block
        std::thread::Builder::new()
            .name("alert-noop".into())
            .spawn(move || {
                alert_rx
                    .into_iter()
                    .for_each(|a| tracing::debug!("alert (no targets): {}", a.run_key()))
            })
            .expect("spawn alert noop");
    }
    let state = api::AppState::new(
        &args.db_path,
        args.stall_after,
        args.artifacts_dir,
        alert_tx,
    )?;
    let sweeper_state = state.clone();
    tokio::spawn(async move {
        api::stall_sweeper(sweeper_state, std::time::Duration::from_secs(5)).await;
    });

    let app = api::router(state);
    let addr = format!("{}:{}", args.bind, args.port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!("runboard listening on http://{addr}");
    println!("Runboard:  http://{addr}");
    println!("Skill:     http://{addr}/skill.md  (point your agents here)");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
