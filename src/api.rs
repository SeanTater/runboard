//! HTTP layer: JSON API, SSE change stream, widget serving, static dashboard.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use axum::extract::{Path as AxumPath, Query, State};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures::stream::{BoxStream, StreamExt};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;

use crate::alerts::Alert;
use crate::db;

pub const DEFAULT_STALL_AFTER_SECS: i64 = 300;
pub const MAX_EVENTS_PER_BATCH: usize = 500;
pub const MAX_WIDGET_BYTES: usize = 64 * 1024;
pub const MAX_PANEL_DATA_BYTES: usize = 1024 * 1024;

pub struct AppState {
    pub db: Mutex<Connection>,
    pub tx: broadcast::Sender<Value>,
    pub default_stall_after: i64,
    pub artifacts_dir: Option<PathBuf>,
    pub alert_tx: std::sync::mpsc::SyncSender<Alert>,
}

impl AppState {
    pub fn new(
        db_path: &str,
        default_stall_after: i64,
        artifacts_dir: Option<PathBuf>,
        alert_tx: std::sync::mpsc::SyncSender<Alert>,
    ) -> anyhow::Result<Arc<Self>> {
        let conn = db::open(db_path)?;
        db::init(&conn)?;
        let (tx, _) = broadcast::channel(256);
        Ok(Arc::new(Self {
            db: Mutex::new(conn),
            tx,
            default_stall_after,
            artifacts_dir,
            alert_tx,
        }))
    }

    /// Queue an alert if this run opted in. Delivery (and event filtering)
    /// happens on the dispatcher thread; this never blocks the request.
    fn alert_for(&self, run: &db::Run, event: &'static str) {
        if !run.notify {
            return;
        }
        let _ = self.alert_tx.try_send(Alert {
            event,
            project: run.project.clone(),
            slug: run.slug.clone(),
            name: run.name.clone(),
            message: run.message.clone(),
            done: run.done,
            total: run.total,
        });
    }

    fn notify(&self, what: &str, project: &str, slug: &str) {
        let _ = self
            .tx
            .send(json!({"type": "changed", "what": what, "project": project, "slug": slug}));
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.db.lock().expect("db mutex poisoned")
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(dashboard_index))
        .route("/app.js", get(dashboard_app))
        .route("/styles.css", get(dashboard_styles))
        .route("/widget-sdk.js", get(widget_sdk))
        .route("/skill.md", get(skill_md))
        .route("/help", get(help_page))
        .route("/api/runs", get(list_runs).post(create_run))
        .route(
            "/api/runs/{project}/{slug}",
            get(get_run).patch(patch_run).delete(delete_run),
        )
        .route(
            "/api/runs/{project}/{slug}/events",
            axum::routing::post(post_events),
        )
        .route(
            "/api/runs/{project}/{slug}/panels",
            axum::routing::post(upsert_panel),
        )
        .route(
            "/api/runs/{project}/{slug}/panels/{pid}",
            axum::routing::delete(delete_panel),
        )
        .route("/api/stream", get(stream))
        .route("/w/{project}/{slug}/{pid}", get(widget_doc))
        .route("/artifacts/{*path}", get(artifact))
        .with_state(state)
}

/// Background task: flips silent runs to `stalled` and announces changes.
pub async fn stall_sweeper(state: Arc<AppState>, interval: std::time::Duration) {
    let mut ticker = tokio::time::interval(interval);
    loop {
        ticker.tick().await;
        let flipped = {
            let conn = state.lock();
            db::mark_stalled(&conn, state.default_stall_after).unwrap_or_else(|e| {
                tracing::error!("stall sweep failed: {e:#}");
                Vec::new()
            })
        };
        if !flipped.is_empty() {
            tracing::warn!("{} run(s) marked stalled", flipped.len());
            for run in &flipped {
                state.alert_for(run, "stalled");
            }
            let _ = state
                .tx
                .send(json!({"type": "changed", "what": "stall-sweep"}));
        }
    }
}

// ---------- response helpers ----------

fn ok_json(v: Value) -> Response {
    (axum::http::StatusCode::OK, Json(v)).into_response()
}

fn bad_request(msg: impl Into<String>) -> Response {
    (
        axum::http::StatusCode::BAD_REQUEST,
        Json(json!({"error": msg.into()})),
    )
        .into_response()
}

fn not_found(msg: impl Into<String>) -> Response {
    (
        axum::http::StatusCode::NOT_FOUND,
        Json(json!({"error": msg.into()})),
    )
        .into_response()
}

fn internal(err: anyhow::Error) -> Response {
    tracing::error!("{err:#}");
    (
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({"error": "internal error"})),
    )
        .into_response()
}

// ---------- request bodies ----------

#[derive(Deserialize)]
pub struct CreateRun {
    pub project: String,
    pub slug: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub total: Option<i64>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub metadata: Value,
    #[serde(default)]
    pub stall_after: Option<i64>,
    /// Opt this run out of alert delivery.
    #[serde(default)]
    pub notify: Option<bool>,
}

#[derive(Deserialize)]
pub struct PatchRun {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub done: Option<i64>,
    #[serde(default)]
    pub total: Option<i64>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub metadata: Option<Value>,
    #[serde(default)]
    pub stall_after: Option<i64>,
    #[serde(default)]
    pub notify: Option<bool>,
}

#[derive(Deserialize)]
pub struct EventsBody {
    pub events: Vec<EventIn>,
}

#[derive(Deserialize)]
pub struct EventIn {
    pub kind: String,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub value: Option<f64>,
    #[serde(default)]
    pub data: Option<Value>,
}

#[derive(Deserialize)]
pub struct PanelIn {
    pub id: String,
    #[serde(default)]
    pub title: Option<String>,
    pub kind: String,
    #[serde(default)]
    pub widget: Option<String>,
    #[serde(default)]
    pub data: Option<Value>,
}

#[derive(Deserialize)]
pub struct ListQuery {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub q: Option<String>,
}

// ---------- runs ----------

async fn create_run(State(state): State<Arc<AppState>>, Json(body): Json<CreateRun>) -> Response {
    if !db::valid_key(&body.project) || !db::valid_key(&body.slug) {
        return bad_request("project and slug must match [A-Za-z0-9._-]+ (1-128 chars)");
    }
    if let Some(t) = body.total {
        if t < 0 {
            return bad_request("total must be >= 0");
        }
    }
    let conn = state.lock();
    match db::upsert_run(
        &conn,
        &body.project,
        &body.slug,
        body.name.as_deref(),
        body.total,
        body.message.as_deref(),
        &body.tags,
        &body.metadata,
        body.stall_after,
        body.notify,
    ) {
        Ok(run) => {
            drop(conn);
            state.notify("run", &body.project, &body.slug);
            ok_json(json!({"run": run}))
        }
        Err(e) => internal(e),
    }
}

async fn patch_run(
    State(state): State<Arc<AppState>>,
    AxumPath((project, slug)): AxumPath<(String, String)>,
    Json(body): Json<PatchRun>,
) -> Response {
    let conn = state.lock();
    let result = db::patch_run(
        &conn,
        &project,
        &slug,
        body.status.as_deref(),
        body.done,
        body.total,
        body.message.as_deref(),
        body.metadata.as_ref(),
        body.stall_after,
        body.notify,
    );
    match result {
        Ok(Some((prev_status, run))) => {
            drop(conn);
            if prev_status != run.status && matches!(run.status.as_str(), "done" | "failed") {
                state.alert_for(
                    &run,
                    if run.status == "done" {
                        "done"
                    } else {
                        "failed"
                    },
                );
            }
            state.notify("run", &project, &slug);
            ok_json(json!({"run": run}))
        }
        Ok(None) => not_found(format!("no run {project}/{slug}")),
        Err(e) => bad_request(e.to_string()),
    }
}

async fn delete_run(
    State(state): State<Arc<AppState>>,
    AxumPath((project, slug)): AxumPath<(String, String)>,
) -> Response {
    let conn = state.lock();
    match db::delete_run(&conn, &project, &slug) {
        Ok(true) => {
            drop(conn);
            state.notify("run", &project, &slug);
            ok_json(json!({"deleted": true}))
        }
        Ok(false) => not_found(format!("no run {project}/{slug}")),
        Err(e) => internal(e),
    }
}

async fn list_runs(State(state): State<Arc<AppState>>, Query(q): Query<ListQuery>) -> Response {
    if let Some(s) = &q.status {
        if !db::STATUSES.contains(&s.as_str()) {
            return bad_request(format!("status must be one of {:?}", db::STATUSES));
        }
    }
    let conn = state.lock();
    match db::list_runs(
        &conn,
        q.status.as_deref(),
        q.project.as_deref(),
        q.q.as_deref(),
    ) {
        Ok(runs) => ok_json(json!({"runs": runs})),
        Err(e) => internal(e),
    }
}

async fn get_run(
    State(state): State<Arc<AppState>>,
    AxumPath((project, slug)): AxumPath<(String, String)>,
) -> Response {
    let conn = state.lock();
    match db::get_run(&conn, &project, &slug) {
        Ok(None) => not_found(format!("no run {project}/{slug}")),
        Ok(Some(run)) => match db::get_run_id(&conn, &project, &slug) {
            Ok(Some(id)) => match (
                db::list_panels(&conn, id),
                db::get_run_events(&conn, id, 500),
            ) {
                (Ok(panels), Ok(events)) => {
                    ok_json(json!({"run": run, "panels": panels, "events": events}))
                }
                (Ok(_), Err(e)) => internal(e),
                (Err(e), _) => internal(e),
            },
            Ok(None) => not_found("run vanished"),
            Err(e) => internal(e),
        },
        Err(e) => internal(e),
    }
}

// ---------- events ----------

async fn post_events(
    State(state): State<Arc<AppState>>,
    AxumPath((project, slug)): AxumPath<(String, String)>,
    Json(body): Json<EventsBody>,
) -> Response {
    if body.events.is_empty() {
        return bad_request("events must be a non-empty array");
    }
    if body.events.len() > MAX_EVENTS_PER_BATCH {
        return bad_request(format!("at most {MAX_EVENTS_PER_BATCH} events per batch"));
    }
    let mut rows: Vec<(String, Option<String>, Option<f64>, Value)> =
        Vec::with_capacity(body.events.len());
    for e in &body.events {
        if !db::EVENT_KINDS.contains(&e.kind.as_str()) {
            return bad_request(format!(
                "event kind must be one of {:?}, got {:?}",
                db::EVENT_KINDS,
                e.kind
            ));
        }
        rows.push((
            e.kind.clone(),
            e.message.clone(),
            e.value,
            e.data.clone().unwrap_or(Value::Null),
        ));
    }
    let conn = state.lock();
    match db::push_events(&conn, &project, &slug, &rows) {
        Ok(None) => not_found(format!("no run {project}/{slug}")),
        Ok(Some(n)) => {
            drop(conn);
            state.notify("events", &project, &slug);
            ok_json(json!({"accepted": n}))
        }
        Err(e) => internal(e),
    }
}

// ---------- panels ----------

async fn upsert_panel(
    State(state): State<Arc<AppState>>,
    AxumPath((project, slug)): AxumPath<(String, String)>,
    Json(body): Json<PanelIn>,
) -> Response {
    if !db::valid_key(&body.id) {
        return bad_request("panel id must match [A-Za-z0-9._-]+ (1-128 chars)");
    }
    let is_custom = body.kind == "custom";
    if !is_custom && !db::BUILTIN_PANELS.contains(&body.kind.as_str()) {
        return bad_request(format!(
            "panel kind must be \"custom\" or one of {:?}",
            db::BUILTIN_PANELS
        ));
    }
    if is_custom {
        match &body.widget {
            Some(w) if !w.is_empty() => {
                if w.len() > MAX_WIDGET_BYTES {
                    return bad_request(format!("widget exceeds {MAX_WIDGET_BYTES} bytes"));
                }
            }
            _ => {
                // allow data-only updates to existing custom panels
                let conn = state.lock();
                let existing = db::get_run_id(&conn, &project, &slug)
                    .ok()
                    .flatten()
                    .and_then(|id| db::get_panel_widget(&conn, id, &body.id).ok().flatten());
                if existing.is_none() {
                    return bad_request(
                        "custom panels require a non-empty `widget` on first registration",
                    );
                }
            }
        }
    }
    let data = body.data.clone().unwrap_or(json!({}));
    let data_json = serde_json::to_string(&data).unwrap_or_default();
    if data_json.len() > MAX_PANEL_DATA_BYTES {
        return bad_request(format!("panel data exceeds {MAX_PANEL_DATA_BYTES} bytes"));
    }
    let conn = state.lock();
    let run_id = match db::get_run_id(&conn, &project, &slug) {
        Ok(Some(id)) => id,
        Ok(None) => return not_found(format!("no run {project}/{slug}")),
        Err(e) => return internal(e),
    };
    let title = body.title.clone().unwrap_or_else(|| body.id.clone());
    match db::upsert_panel(
        &conn,
        run_id,
        &body.id,
        &title,
        &body.kind,
        body.widget.as_deref(),
        &data,
    ) {
        Ok(panel) => {
            drop(conn);
            state.notify("panel", &project, &slug);
            ok_json(json!({"panel": panel}))
        }
        Err(e) => internal(e),
    }
}

async fn delete_panel(
    State(state): State<Arc<AppState>>,
    AxumPath((project, slug, pid)): AxumPath<(String, String, String)>,
) -> Response {
    let conn = state.lock();
    let run_id = match db::get_run_id(&conn, &project, &slug) {
        Ok(Some(id)) => id,
        Ok(None) => return not_found(format!("no run {project}/{slug}")),
        Err(e) => return internal(e),
    };
    match db::delete_panel(&conn, run_id, &pid) {
        Ok(true) => {
            drop(conn);
            state.notify("panel", &project, &slug);
            ok_json(json!({"deleted": true}))
        }
        Ok(false) => not_found(format!("no panel {pid}")),
        Err(e) => internal(e),
    }
}

// ---------- widget serving ----------

const WIDGET_CSP: &str = "default-src 'none'; script-src 'self' 'unsafe-inline'; \
                          style-src 'unsafe-inline'; img-src data: blob:; \
                          connect-src 'none'; frame-ancestors 'self'";

async fn widget_doc(
    State(state): State<Arc<AppState>>,
    AxumPath((project, slug, pid)): AxumPath<(String, String, String)>,
) -> Response {
    let conn = state.lock();
    let run_id = match db::get_run_id(&conn, &project, &slug) {
        Ok(Some(id)) => id,
        Ok(None) => return not_found(format!("no run {project}/{slug}")),
        Err(e) => return internal(e),
    };
    let (title, widget) = match db::get_panel_widget(&conn, run_id, &pid) {
        Ok(Some(pair)) => pair,
        Ok(None) => return not_found(format!("no custom panel {pid}")),
        Err(e) => return internal(e),
    };
    let html = format!(
        "<!doctype html>\n<html><head><meta charset=\"utf-8\"><title>{}</title>\n\
         <style>body{{margin:8px;font:13px/1.45 system-ui,sans-serif;background:transparent;color:#e6e6e6}}</style>\n\
         <script src=\"/widget-sdk.js\"></script>\n</head><body>\n{}\n</body></html>",
        html_escape(&title),
        widget
    );
    (
        [(axum::http::header::CONTENT_TYPE, "text/html; charset=utf-8")],
        [(axum::http::header::CONTENT_SECURITY_POLICY, WIDGET_CSP)],
        html,
    )
        .into_response()
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

// ---------- SSE stream ----------

async fn stream(
    State(state): State<Arc<AppState>>,
) -> Sse<BoxStream<'static, Result<Event, Infallible>>> {
    let rx = state.tx.subscribe();
    let body = BroadcastStream::new(rx)
        .filter_map(|r| async move {
            match r {
                Ok(v) => Some(Ok(Event::default().data(v.to_string()))),
                Err(_) => None, // lagged or closed: drop, client refetches on next event
            }
        })
        .boxed();
    Sse::new(body) // keep-alive pings are the Sse default
}

// ---------- artifacts ----------

async fn artifact(
    State(state): State<Arc<AppState>>,
    AxumPath(path): AxumPath<String>,
) -> Response {
    let root = match &state.artifacts_dir {
        Some(d) => d,
        None => return not_found("artifact serving is not configured"),
    };
    let root = match root.canonicalize() {
        Ok(r) => r,
        Err(_) => return not_found("artifact directory unavailable"),
    };
    let candidate = root.join(&path);
    let resolved = match candidate.canonicalize() {
        Ok(p) if p.starts_with(&root) => p,
        _ => return not_found("artifact not found"),
    };
    match std::fs::read(&resolved) {
        Ok(bytes) => {
            let mime = mime_guess::from_path(&resolved)
                .first_or_octet_stream()
                .to_string();
            ([(axum::http::header::CONTENT_TYPE, mime)], bytes).into_response()
        }
        Err(e) => internal(anyhow::Error::new(e).context("read artifact")),
    }
}

// ---------- static assets & skill ----------

const INDEX_HTML: &str = include_str!("../web/index.html");
const APP_JS: &str = include_str!("../web/app.js");
const STYLES_CSS: &str = include_str!("../web/styles.css");
const WIDGET_SDK_JS: &str = include_str!("../web/widget-sdk.js");
const SKILL_MD: &str = include_str!("../skill.md");
const HELP_HTML: &str = include_str!("../web/help.html");

async fn dashboard_index() -> Response {
    html_response(INDEX_HTML)
}

async fn dashboard_app() -> Response {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/javascript; charset=utf-8",
        )],
        APP_JS,
    )
        .into_response()
}

async fn dashboard_styles() -> Response {
    (
        [(axum::http::header::CONTENT_TYPE, "text/css; charset=utf-8")],
        STYLES_CSS,
    )
        .into_response()
}

async fn widget_sdk() -> Response {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/javascript; charset=utf-8",
        )],
        WIDGET_SDK_JS,
    )
        .into_response()
}

async fn skill_md() -> Response {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/markdown; charset=utf-8",
        )],
        SKILL_MD,
    )
        .into_response()
}

async fn help_page() -> Response {
    html_response(HELP_HTML)
}

fn html_response(body: &'static str) -> Response {
    (
        [(axum::http::header::CONTENT_TYPE, "text/html; charset=utf-8")],
        body,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn test_app() -> Router {
        let (alert_tx, _rx) = crate::alerts::channel();
        let state = AppState::new(":memory:", 300, None, alert_tx).unwrap();
        router(state)
    }

    async fn body_text(resp: Response) -> String {
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        String::from_utf8_lossy(&bytes).to_string()
    }

    fn post(uri: &str, body: Value) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    fn patch(uri: &str, body: Value) -> Request<Body> {
        Request::builder()
            .method("PATCH")
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    async fn json_of(resp: Response) -> Value {
        serde_json::from_str(&body_text(resp).await).unwrap()
    }

    #[tokio::test]
    async fn run_lifecycle_end_to_end() {
        let app = test_app();
        // register
        let resp = app
            .clone()
            .oneshot(post(
                "/api/runs",
                json!({
                    "project": "backtests", "slug": "q3-momentum",
                    "name": "Q3 momentum backtest", "total": 1000, "tags": ["rl"],
                    "metadata": {"strategy": "mom-v2"}
                }),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let v = json_of(resp).await;
        assert_eq!(v["run"]["status"], "running");
        // idempotent re-register keeps identity
        let resp = app
            .clone()
            .oneshot(post(
                "/api/runs",
                json!({"project": "backtests", "slug": "q3-momentum"}),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        // progress
        let resp = app
            .clone()
            .oneshot(patch(
                "/api/runs/backtests/q3-momentum",
                json!({"done": 42, "message": "epoch 42"}),
            ))
            .await
            .unwrap();
        assert_eq!(json_of(resp).await["run"]["done"], 42);
        // events batch
        let resp = app
            .clone()
            .oneshot(post(
                "/api/runs/backtests/q3-momentum/events",
                json!({
                    "events": [
                        {"kind": "log", "message": "sharpe 1.4"},
                        {"kind": "metric", "value": 0.97},
                        {"kind": "error", "message": "data gap 2019-02"}
                    ]
                }),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        // detail
        let resp = app
            .clone()
            .oneshot(
                Request::get("/api/runs/backtests/q3-momentum")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let v = json_of(resp).await;
        assert_eq!(v["events"].as_array().unwrap().len(), 3);
        // list with filter
        let resp = app
            .clone()
            .oneshot(
                Request::get("/api/runs?status=running")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(json_of(resp).await["runs"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn validation_errors() {
        let app = test_app();
        let resp = app
            .clone()
            .oneshot(post(
                "/api/runs",
                json!({"project": "bad project!", "slug": "x"}),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let resp = app
            .clone()
            .oneshot(post(
                "/api/runs/x/y/events",
                json!({"events": [{"kind": "telepathy"}]}),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST); // kind validated before lookup
                                                            // batch limit
        let app2 = test_app();
        app2.clone()
            .oneshot(post("/api/runs", json!({"project": "p", "slug": "s"})))
            .await
            .unwrap();
        let big: Vec<Value> = (0..501)
            .map(|_| json!({"kind": "log", "message": "x"}))
            .collect();
        let resp = app2
            .clone()
            .oneshot(post("/api/runs/p/s/events", json!({"events": big})))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn unknown_run_is_404() {
        let app = test_app();
        let resp = app
            .oneshot(
                Request::get("/api/runs/p/missing")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn delete_run_removes_it() {
        let app = test_app();
        app.clone()
            .oneshot(post("/api/runs", json!({"project": "p", "slug": "s"})))
            .await
            .unwrap();
        let req = Request::builder()
            .method("DELETE")
            .uri("/api/runs/p/s")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(json_of(resp).await["deleted"], true);
        let resp = app
            .clone()
            .oneshot(Request::get("/api/runs/p/s").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let req = Request::builder()
            .method("DELETE")
            .uri("/api/runs/p/s")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn panel_kinds_and_custom_widget() {
        let app = test_app();
        app.clone()
            .oneshot(post("/api/runs", json!({"project": "p", "slug": "s"})))
            .await
            .unwrap();
        // bad kind
        let resp = app
            .clone()
            .oneshot(post(
                "/api/runs/p/s/panels",
                json!({"id": "x", "kind": "vibes"}),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        // custom without widget
        let resp = app
            .clone()
            .oneshot(post(
                "/api/runs/p/s/panels",
                json!({"id": "x", "kind": "custom"}),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        // custom with widget → served under /w with CSP
        let resp = app
            .clone()
            .oneshot(post("/api/runs/p/s/panels", json!({
                "id": "heat", "kind": "custom", "title": "Heat",
                "widget": "<div id=c></div><script>RunPanel.onUpdate(d => document.getElementById('c').textContent = JSON.stringify(d))</script>",
                "data": {"grid": [[1,2],[3,4]]}
            })))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(json_of(resp).await["panel"]["has_widget"], true);
        let resp = app
            .clone()
            .oneshot(Request::get("/w/p/s/heat").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let csp = resp
            .headers()
            .get("content-security-policy")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert!(csp.contains("default-src 'none'"));
        assert!(csp.contains("connect-src 'none'"));
        let body = body_text(resp).await;
        assert!(body.contains("widget-sdk.js"));
        assert!(body.contains("RunPanel.onUpdate"));
    }

    #[tokio::test]
    async fn failed_run_emits_alert_unless_opted_out() {
        let (alert_tx, alert_rx) = crate::alerts::channel();
        let state = AppState::new(":memory:", 300, None, alert_tx).unwrap();
        let app = router(state);
        // opted-out run: no alert
        app.clone()
            .oneshot(post(
                "/api/runs",
                json!({"project": "p", "slug": "quiet", "notify": false}),
            ))
            .await
            .unwrap();
        app.clone()
            .oneshot(patch("/api/runs/p/quiet", json!({"status": "failed"})))
            .await
            .unwrap();
        // default run: alert on failure
        app.clone()
            .oneshot(post("/api/runs", json!({"project": "p", "slug": "loud"})))
            .await
            .unwrap();
        app.clone()
            .oneshot(patch("/api/runs/p/loud", json!({"status": "failed"})))
            .await
            .unwrap();
        // re-patching the same terminal status must not re-alert (no transition)
        app.clone()
            .oneshot(patch("/api/runs/p/loud", json!({"status": "failed"})))
            .await
            .unwrap();
        let mut alerts = Vec::new();
        while let Ok(a) = alert_rx.try_recv() {
            alerts.push(a);
        }
        assert_eq!(
            alerts.len(),
            1,
            "expected exactly one alert, got {alerts:?}"
        );
        assert_eq!(alerts[0].slug, "loud");
        assert_eq!(alerts[0].event, "failed");
    }

    #[tokio::test]
    async fn skill_md_is_served() {
        let app = test_app();
        let resp = app
            .oneshot(Request::get("/skill.md").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_text(resp).await;
        assert!(body.contains("Runboard"));
        assert!(body.contains("POST /api/runs"));
    }

    #[tokio::test]
    async fn dashboard_is_served() {
        let app = test_app();
        for path in ["/", "/app.js", "/styles.css", "/widget-sdk.js"] {
            let resp = app
                .clone()
                .oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{path}");
        }
    }
}
