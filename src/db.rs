//! SQLite layer: schema, run/event/panel CRUD, stall detection.
//!
//! Everything is keyed by `(project, slug)` so agents can upsert idempotently:
//! a retried or resumed agent never creates duplicate runs.

use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use serde_json::Value;

pub const STATUSES: [&str; 4] = ["running", "done", "failed", "stalled"];
pub const SETTABLE_STATUSES: [&str; 3] = ["running", "done", "failed"];
pub const EVENT_KINDS: [&str; 4] = ["log", "metric", "error", "artifact"];
pub const BUILTIN_PANELS: [&str; 9] = [
    "markdown",
    "table",
    "log",
    "image",
    "sparkline",
    "histogram",
    "violin",
    "kde1d",
    "heatmap",
];
/// Cap on stored events per run; oldest are pruned beyond this.
pub const MAX_EVENTS_PER_RUN: i64 = 20_000;

#[derive(Debug, Clone, Serialize)]
pub struct Run {
    pub id: i64,
    pub project: String,
    pub slug: String,
    pub name: String,
    pub status: String,
    pub done: i64,
    pub total: Option<i64>,
    pub message: Option<String>,
    pub tags: Vec<String>,
    pub metadata: Value,
    pub stall_after: Option<i64>,
    pub started_at: i64,
    pub updated_at: i64,
    pub finished_at: Option<i64>,
    /// Opt this run out of alert delivery (failed/stalled/done pings).
    pub notify: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct Event {
    pub id: i64,
    pub kind: String,
    pub message: Option<String>,
    pub value: Option<f64>,
    pub data: Value,
    pub ts: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Panel {
    pub id: String,
    pub title: String,
    pub kind: String,
    pub data: Value,
    pub has_widget: bool,
    pub updated_at: i64,
}

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub fn valid_key(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

pub fn open(path: &str) -> Result<Connection> {
    let conn = Connection::open(path).with_context(|| format!("open database {path}"))?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA busy_timeout = 5000;
         PRAGMA foreign_keys = ON;",
    )
    .context("configure pragmas")?;
    Ok(conn)
}

pub fn init(conn: &Connection) -> Result<()> {
    conn.execute_batch(SCHEMA).context("create schema")?;
    migrate(conn)?;
    Ok(())
}

/// Lightweight forward migrations for databases created by older versions.
fn migrate(conn: &Connection) -> Result<()> {
    let mut stmt = conn.prepare("PRAGMA table_info(runs)")?;
    let has_notify = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .filter_map(Result::ok)
        .any(|name| name == "notify");
    if !has_notify {
        conn.execute_batch("ALTER TABLE runs ADD COLUMN notify INTEGER NOT NULL DEFAULT 1;")
            .context("add notify column")?;
    }
    Ok(())
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS runs (
    id          INTEGER PRIMARY KEY,
    project     TEXT    NOT NULL,
    slug        TEXT    NOT NULL,
    name        TEXT    NOT NULL,
    status      TEXT    NOT NULL DEFAULT 'running',
    done        INTEGER NOT NULL DEFAULT 0,
    total       INTEGER,
    message     TEXT,
    tags        TEXT    NOT NULL DEFAULT '[]',
    metadata    TEXT    NOT NULL DEFAULT '{}',
    stall_after INTEGER,
    started_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    finished_at INTEGER,
    notify      INTEGER NOT NULL DEFAULT 1,
    UNIQUE (project, slug)
);

CREATE TABLE IF NOT EXISTS events (
    id      INTEGER PRIMARY KEY,
    run_id  INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    kind    TEXT    NOT NULL,
    message TEXT,
    value   REAL,
    data    TEXT    NOT NULL DEFAULT 'null',
    ts      INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_run ON events(run_id, id);

CREATE TABLE IF NOT EXISTS panels (
    id         INTEGER PRIMARY KEY,
    run_id     INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    pid        TEXT    NOT NULL,
    title      TEXT    NOT NULL,
    kind       TEXT    NOT NULL,
    widget     TEXT,
    data       TEXT    NOT NULL DEFAULT '{}',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE (run_id, pid)
);
"#;

const RUN_COLS: &str =
    "id, project, slug, name, status, done, total, message, tags, metadata, stall_after, started_at, updated_at, finished_at, notify";

fn run_from_row(row: &rusqlite::Row) -> rusqlite::Result<Run> {
    let tags_json: String = row.get(8)?;
    let meta_json: String = row.get(9)?;
    Ok(Run {
        id: row.get(0)?,
        project: row.get(1)?,
        slug: row.get(2)?,
        name: row.get(3)?,
        status: row.get(4)?,
        done: row.get(5)?,
        total: row.get(6)?,
        message: row.get(7)?,
        tags: serde_json::from_str(&tags_json).unwrap_or_default(),
        metadata: serde_json::from_str(&meta_json).unwrap_or(Value::Null),
        stall_after: row.get(10)?,
        started_at: row.get(11)?,
        updated_at: row.get(12)?,
        finished_at: row.get(13)?,
        notify: row.get(14)?,
    })
}

/// Idempotent upsert keyed by (project, slug). Re-registering a run that had
/// already finished re-opens it (useful for resumed work); re-registering a
/// running run just refreshes name/total/message/metadata.
#[allow(clippy::too_many_arguments)]
pub fn upsert_run(
    conn: &Connection,
    project: &str,
    slug: &str,
    name: Option<&str>,
    total: Option<i64>,
    message: Option<&str>,
    tags: &[String],
    metadata: &Value,
    stall_after: Option<i64>,
    notify: Option<bool>,
) -> Result<Run> {
    let now = now_ms();
    let tags_json = serde_json::to_string(tags)?;
    let meta_json = serde_json::to_string(metadata)?;
    conn.execute(
        "INSERT INTO runs (project, slug, name, status, done, total, message, tags, metadata, stall_after, started_at, updated_at, notify)
         VALUES (?1, ?2, COALESCE(?3, ?2 || '/' || ?2), 'running', 0, ?4, ?5, ?6, ?7, ?8, ?9, ?9, COALESCE(?10, 1))
         ON CONFLICT(project, slug) DO UPDATE SET
             name        = COALESCE(?3, runs.name),
             total       = COALESCE(?4, runs.total),
             message     = COALESCE(?5, runs.message),
             tags        = CASE WHEN ?6 != '[]' THEN excluded.tags ELSE runs.tags END,
             metadata    = CASE WHEN ?7 != '{}' AND ?7 != 'null' THEN excluded.metadata ELSE runs.metadata END,
             stall_after = COALESCE(?8, runs.stall_after),
             notify      = COALESCE(?10, runs.notify),
             updated_at  = ?9,
             status      = CASE WHEN runs.status IN ('done', 'failed') THEN 'running' ELSE runs.status END,
             finished_at = CASE WHEN runs.status IN ('done', 'failed') THEN NULL ELSE runs.finished_at END",
        params![project, slug, name, total, message, tags_json, meta_json, stall_after, now, notify],
    )?;
    get_run(conn, project, slug)?.ok_or_else(|| anyhow::anyhow!("run vanished after upsert"))
}

/// Partial update. Returns `None` if the run does not exist, otherwise the
/// **previous** status together with the updated run (callers use the
/// transition for alerting). Setting status to done/failed stamps
/// `finished_at`; any update revives a `stalled` run back to `running`.
#[allow(clippy::too_many_arguments)]
pub fn patch_run(
    conn: &Connection,
    project: &str,
    slug: &str,
    status: Option<&str>,
    done: Option<i64>,
    total: Option<i64>,
    message: Option<&str>,
    metadata: Option<&Value>,
    stall_after: Option<i64>,
    notify: Option<bool>,
) -> Result<Option<(String, Run)>> {
    let cur = match get_run(conn, project, slug)? {
        Some(r) => r,
        None => return Ok(None),
    };
    let prev_status = cur.status.clone();
    if let Some(s) = status {
        if !SETTABLE_STATUSES.contains(&s) {
            bail!("status must be one of {SETTABLE_STATUSES:?}, got {s:?}");
        }
    }
    if let Some(d) = done {
        if d < 0 {
            bail!("done must be >= 0");
        }
    }
    let now = now_ms();
    let mut new_status = cur.status.clone();
    let mut finished_at = cur.finished_at;
    if let Some(s) = status {
        if s != cur.status {
            push_event(
                conn,
                cur.id,
                "log",
                Some(&format!("status: {} \u{2192} {s}", cur.status)),
                None,
                &Value::Null,
                now,
            )?;
        }
        new_status = s.to_string();
        finished_at = if new_status == "done" || new_status == "failed" {
            Some(now)
        } else {
            None
        };
    } else if cur.status == "stalled" {
        new_status = "running".to_string();
    }
    let done = done.unwrap_or(cur.done);
    let total = total.or(cur.total);
    let message: Option<String> = message.map(String::from).or_else(|| cur.message.clone());
    let metadata = match metadata {
        Some(v) if !v.is_null() => v.clone(),
        _ => cur.metadata.clone(),
    };
    let meta_json = serde_json::to_string(&metadata)?;
    conn.execute(
        "UPDATE runs SET status = ?3, done = ?4, total = ?5, message = ?6, metadata = ?7,
                stall_after = COALESCE(?8, stall_after), updated_at = ?9, finished_at = ?10,
                notify = COALESCE(?11, notify)
         WHERE id = ?1",
        params![
            cur.id,
            project,
            new_status,
            done,
            total,
            message,
            meta_json,
            stall_after,
            now,
            finished_at,
            notify
        ],
    )?;
    Ok(get_run(conn, project, slug)?.map(|run| (prev_status, run)))
}

pub fn get_run(conn: &Connection, project: &str, slug: &str) -> Result<Option<Run>> {
    let sql = format!("SELECT {RUN_COLS} FROM runs WHERE project = ?1 AND slug = ?2");
    conn.prepare(&sql)?
        .query_row(params![project, slug], run_from_row)
        .optional()
        .context("query run")
}

/// Delete a run; its events and panels cascade (FK ON DELETE CASCADE).
pub fn delete_run(conn: &Connection, project: &str, slug: &str) -> Result<bool> {
    let n = conn.execute(
        "DELETE FROM runs WHERE project = ?1 AND slug = ?2",
        params![project, slug],
    )?;
    Ok(n > 0)
}

pub fn get_run_id(conn: &Connection, project: &str, slug: &str) -> Result<Option<i64>> {
    Ok(conn
        .query_row(
            "SELECT id FROM runs WHERE project = ?1 AND slug = ?2",
            params![project, slug],
            |r| r.get::<_, i64>(0),
        )
        .optional()?)
}

pub fn list_runs(
    conn: &Connection,
    status: Option<&str>,
    project: Option<&str>,
    q: Option<&str>,
) -> Result<Vec<Run>> {
    let mut sql = format!("SELECT {RUN_COLS} FROM runs WHERE 1=1");
    if status.is_some() {
        sql.push_str(" AND status = ?");
    }
    if project.is_some() {
        sql.push_str(" AND project = ?");
    }
    if q.is_some() {
        sql.push_str(" AND (slug LIKE ? OR name LIKE ? OR project LIKE ?)");
    }
    sql.push_str(" ORDER BY updated_at DESC LIMIT 500");
    let mut stmt = conn.prepare(&sql)?;
    let mut p: Vec<rusqlite::types::Value> = Vec::new();
    if let Some(s) = status {
        p.push(s.to_string().into());
    }
    if let Some(pr) = project {
        p.push(pr.to_string().into());
    }
    if let Some(q) = q {
        let like = format!("%{q}%");
        p.push(like.clone().into());
        p.push(like.clone().into());
        p.push(like.into());
    }
    let refs: Vec<&dyn rusqlite::types::ToSql> =
        p.iter().map(|v| v as &dyn rusqlite::types::ToSql).collect();
    let rows = stmt.query_map(refs.as_slice(), run_from_row)?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

fn push_event(
    conn: &Connection,
    run_id: i64,
    kind: &str,
    message: Option<&str>,
    value: Option<f64>,
    data: &Value,
    ts: i64,
) -> Result<()> {
    let data_json = serde_json::to_string(data)?;
    conn.execute(
        "INSERT INTO events (run_id, kind, message, value, data, ts) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![run_id, kind, message, value, data_json, ts],
    )?;
    Ok(())
}

/// Insert a batch of events for a run, bump `updated_at` (reviving stalled
/// runs), and prune the run's event log to `MAX_EVENTS_PER_RUN`.
pub fn push_events(
    conn: &Connection,
    project: &str,
    slug: &str,
    events: &[(String, Option<String>, Option<f64>, Value)],
) -> Result<Option<usize>> {
    let run_id = match get_run_id(conn, project, slug)? {
        Some(id) => id,
        None => return Ok(None),
    };
    let now = now_ms();
    for (kind, message, value, data) in events {
        push_event(conn, run_id, kind, message.as_deref(), *value, data, now)?;
    }
    conn.execute(
        "UPDATE runs SET updated_at = ?2,
                status = CASE WHEN status = 'stalled' THEN 'running' ELSE status END
         WHERE id = ?1",
        params![run_id, now],
    )?;
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM events WHERE run_id = ?1",
        params![run_id],
        |r| r.get::<_, i64>(0),
    )?;
    if count > MAX_EVENTS_PER_RUN {
        conn.execute(
            "DELETE FROM events WHERE run_id = ?1 AND id IN (
                 SELECT id FROM events WHERE run_id = ?1 ORDER BY id DESC LIMIT -1 OFFSET ?2
             )",
            params![run_id, MAX_EVENTS_PER_RUN],
        )?;
    }
    Ok(Some(events.len()))
}

pub fn get_run_events(conn: &Connection, run_id: i64, limit: i64) -> Result<Vec<Event>> {
    let mut stmt = conn.prepare(
        "SELECT id, kind, message, value, data, ts FROM events
         WHERE run_id = ?1 ORDER BY id DESC LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![run_id, limit], |row| {
        let data_json: String = row.get(4)?;
        Ok(Event {
            id: row.get(0)?,
            kind: row.get(1)?,
            message: row.get(2)?,
            value: row.get(3)?,
            data: serde_json::from_str(&data_json).unwrap_or(Value::Null),
            ts: row.get(5)?,
        })
    })?;
    let mut events: Vec<Event> = rows.collect::<Result<Vec<_>, _>>()?;
    events.reverse();
    Ok(events)
}

/// Upsert a panel. `widget` is only used for `kind == "custom"`; on update a
/// NULL widget keeps the existing one (so agents can update panel data without
/// resending the JS).
#[allow(clippy::too_many_arguments)]
pub fn upsert_panel(
    conn: &Connection,
    run_id: i64,
    pid: &str,
    title: &str,
    kind: &str,
    widget: Option<&str>,
    data: &Value,
) -> Result<Panel> {
    let now = now_ms();
    let data_json = serde_json::to_string(data)?;
    conn.execute(
        "INSERT INTO panels (run_id, pid, title, kind, widget, data, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)
         ON CONFLICT(run_id, pid) DO UPDATE SET
             title = excluded.title,
             kind = excluded.kind,
             widget = COALESCE(excluded.widget, panels.widget),
             data = excluded.data,
             updated_at = excluded.updated_at",
        params![run_id, pid, title, kind, widget, data_json, now],
    )?;
    get_panel(conn, run_id, pid).context("panel vanished after upsert")
}

fn get_panel(conn: &Connection, run_id: i64, pid: &str) -> Result<Panel> {
    conn.query_row(
        "SELECT pid, title, kind, widget, data, updated_at FROM panels
         WHERE run_id = ?1 AND pid = ?2",
        params![run_id, pid],
        |row| {
            let data_json: String = row.get(4)?;
            Ok(Panel {
                id: row.get(0)?,
                title: row.get(1)?,
                kind: row.get(2)?,
                data: serde_json::from_str(&data_json).unwrap_or(Value::Null),
                has_widget: row.get::<_, Option<String>>(3)?.is_some(),
                updated_at: row.get(5)?,
            })
        },
    )
    .context("query panel")
}

pub fn list_panels(conn: &Connection, run_id: i64) -> Result<Vec<Panel>> {
    let mut stmt = conn.prepare(
        "SELECT pid, title, kind, widget, data, updated_at FROM panels
         WHERE run_id = ?1 ORDER BY rowid",
    )?;
    let rows = stmt.query_map(params![run_id], |row| {
        let data_json: String = row.get(4)?;
        Ok(Panel {
            id: row.get(0)?,
            title: row.get(1)?,
            kind: row.get(2)?,
            data: serde_json::from_str(&data_json).unwrap_or(Value::Null),
            has_widget: row.get::<_, Option<String>>(3)?.is_some(),
            updated_at: row.get(5)?,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

pub fn get_panel_widget(
    conn: &Connection,
    run_id: i64,
    pid: &str,
) -> Result<Option<(String, String)>> {
    // (title, widget source)
    Ok(conn
        .query_row(
            "SELECT title, widget FROM panels WHERE run_id = ?1 AND pid = ?2 AND widget IS NOT NULL",
            params![run_id, pid],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

pub fn delete_panel(conn: &Connection, run_id: i64, pid: &str) -> Result<bool> {
    let n = conn.execute(
        "DELETE FROM panels WHERE run_id = ?1 AND pid = ?2",
        params![run_id, pid],
    )?;
    Ok(n > 0)
}

/// Flip `running` runs whose last update is older than their (or the default)
/// stall threshold to `stalled`. Returns the runs that flipped (for alerting).
pub fn mark_stalled(conn: &Connection, default_stall_after_secs: i64) -> Result<Vec<Run>> {
    let ids: Vec<i64> = {
        let mut stmt = conn.prepare(
            "SELECT id FROM runs
             WHERE status = 'running'
               AND updated_at < ?1 - COALESCE(stall_after, ?2) * 1000",
        )?;
        let rows = stmt.query_map(params![now_ms(), default_stall_after_secs], |r| {
            r.get::<_, i64>(0)
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };
    for id in &ids {
        conn.execute(
            "UPDATE runs SET status = 'stalled' WHERE id = ?1",
            params![id],
        )?;
    }
    let mut flipped = Vec::with_capacity(ids.len());
    for id in ids {
        if let Some(run) = conn
            .query_row(
                &format!("SELECT {RUN_COLS} FROM runs WHERE id = ?1"),
                params![id],
                run_from_row,
            )
            .optional()?
        {
            flipped.push(run);
        }
    }
    Ok(flipped)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn mem_db() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        init(&conn).unwrap();
        conn
    }

    fn tags(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn upsert_is_idempotent() {
        let conn = mem_db();
        let a = upsert_run(
            &conn,
            "proj",
            "run-1",
            Some("Backtest Q3"),
            Some(100),
            Some("start"),
            &tags(&["ml"]),
            &json!({"model": "x"}),
            None,
            None,
        )
        .unwrap();
        let b = upsert_run(
            &conn,
            "proj",
            "run-1",
            None,
            None,
            None,
            &[],
            &json!({}),
            None,
            None,
        )
        .unwrap();
        assert_eq!(a.project, b.project);
        assert_eq!(a.slug, b.slug);
        assert_eq!(a.name, "Backtest Q3");
        assert_eq!(a.total, Some(100));
        assert_eq!(b.metadata["model"], "x");
        assert_eq!(b.tags, vec!["ml"]);
    }

    #[test]
    fn upsert_reopens_finished_run() {
        let conn = mem_db();
        upsert_run(
            &conn,
            "p",
            "s",
            None,
            None,
            None,
            &[],
            &json!({}),
            None,
            None,
        )
        .unwrap();
        patch_run(
            &conn,
            "p",
            "s",
            Some("done"),
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let (_, r) = patch_run(&conn, "p", "s", None, None, None, None, None, None, None)
            .unwrap()
            .unwrap();
        assert_eq!(r.status, "done");
        upsert_run(
            &conn,
            "p",
            "s",
            None,
            None,
            None,
            &[],
            &json!({}),
            None,
            None,
        )
        .unwrap();
        let r = get_run(&conn, "p", "s").unwrap().unwrap();
        assert_eq!(r.status, "running");
        assert_eq!(r.finished_at, None);
    }

    #[test]
    fn patch_progress_and_status() {
        let conn = mem_db();
        upsert_run(
            &conn,
            "p",
            "s",
            None,
            Some(10),
            None,
            &[],
            &json!({}),
            None,
            None,
        )
        .unwrap();
        patch_run(
            &conn,
            "p",
            "s",
            None,
            Some(5),
            None,
            Some("halfway"),
            None,
            None,
            None,
        )
        .unwrap();
        let r = get_run(&conn, "p", "s").unwrap().unwrap();
        assert_eq!(r.done, 5);
        assert_eq!(r.message.as_deref(), Some("halfway"));
        patch_run(
            &conn,
            "p",
            "s",
            Some("failed"),
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let r = get_run(&conn, "p", "s").unwrap().unwrap();
        assert_eq!(r.status, "failed");
        assert!(r.finished_at.is_some());
        // status transitions are logged as events
        let kinds: Vec<String> = get_run_events(&conn, r_done_id(&conn), 10)
            .unwrap()
            .iter()
            .map(|e| e.kind.clone())
            .collect();
        assert!(kinds.iter().any(|k| k == "log"));
    }

    fn r_done_id(conn: &Connection) -> i64 {
        get_run_id(conn, "p", "s").unwrap().unwrap()
    }

    #[test]
    fn patch_validates_status() {
        let conn = mem_db();
        upsert_run(
            &conn,
            "p",
            "s",
            None,
            None,
            None,
            &[],
            &json!({}),
            None,
            None,
        )
        .unwrap();
        assert!(patch_run(
            &conn,
            "p",
            "s",
            Some("exploded"),
            None,
            None,
            None,
            None,
            None,
            None
        )
        .is_err());
        assert!(patch_run(
            &conn,
            "p",
            "missing",
            Some("done"),
            None,
            None,
            None,
            None,
            None,
            None
        )
        .unwrap()
        .is_none());
    }

    #[test]
    fn events_batch_and_prune() {
        let conn = mem_db();
        upsert_run(
            &conn,
            "p",
            "s",
            None,
            None,
            None,
            &[],
            &json!({}),
            None,
            None,
        )
        .unwrap();
        let id = get_run_id(&conn, "p", "s").unwrap().unwrap();
        let batch: Vec<(String, Option<String>, Option<f64>, Value)> = (0..10)
            .map(|i| {
                (
                    "log".to_string(),
                    Some(format!("line {i}")),
                    Some(i as f64),
                    json!({}),
                )
            })
            .collect();
        let n = push_events(&conn, "p", "s", &batch).unwrap().unwrap();
        assert_eq!(n, 10);
        // prune: stuff way more than the cap
        for chunk in 0..3 {
            let batch: Vec<(String, Option<String>, Option<f64>, Value)> = (0..8_000)
                .map(|i| {
                    (
                        "log".to_string(),
                        Some(format!("{chunk}-{i}")),
                        None,
                        Value::Null,
                    )
                })
                .collect();
            push_events(&conn, "p", "s", &batch).unwrap().unwrap();
        }
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE run_id = ?1",
                params![id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap();
        assert_eq!(count, MAX_EVENTS_PER_RUN);
        assert!(push_events(&conn, "p", "nope", &batch).unwrap().is_none());
    }

    #[test]
    fn events_revive_stalled_run() {
        let conn = mem_db();
        upsert_run(
            &conn,
            "p",
            "s",
            None,
            None,
            None,
            &[],
            &json!({}),
            Some(0),
            None,
        )
        .unwrap();
        conn.execute("UPDATE runs SET updated_at = 0", []).unwrap();
        assert_eq!(mark_stalled(&conn, 300).unwrap().len(), 1);
        assert_eq!(get_run(&conn, "p", "s").unwrap().unwrap().status, "stalled");
        push_events(
            &conn,
            "p",
            "s",
            &[("log".into(), Some("alive".into()), None, Value::Null)],
        )
        .unwrap();
        assert_eq!(get_run(&conn, "p", "s").unwrap().unwrap().status, "running");
    }

    #[test]
    fn stall_uses_per_run_threshold() {
        let conn = mem_db();
        upsert_run(
            &conn,
            "p",
            "quick",
            None,
            None,
            None,
            &[],
            &json!({}),
            Some(0),
            None,
        )
        .unwrap();
        upsert_run(
            &conn,
            "p",
            "slowpoke",
            None,
            None,
            None,
            &[],
            &json!({}),
            None,
            None,
        )
        .unwrap();
        // both last updated 60s ago: "quick" (stall_after=0) stalls, "slowpoke" (default 300s) does not
        conn.execute(
            "UPDATE runs SET updated_at = ?1",
            params![now_ms() - 60_000],
        )
        .unwrap();
        assert_eq!(mark_stalled(&conn, 300).unwrap().len(), 1); // only "quick" (stall_after=0)
        assert_eq!(
            get_run(&conn, "p", "quick").unwrap().unwrap().status,
            "stalled"
        );
        assert_eq!(
            get_run(&conn, "p", "slowpoke").unwrap().unwrap().status,
            "running"
        );
    }

    #[test]
    fn panels_upsert_keeps_widget() {
        let conn = mem_db();
        upsert_run(
            &conn,
            "p",
            "s",
            None,
            None,
            None,
            &[],
            &json!({}),
            None,
            None,
        )
        .unwrap();
        let id = get_run_id(&conn, "p", "s").unwrap().unwrap();
        upsert_panel(
            &conn,
            id,
            "w1",
            "Heatmap",
            "custom",
            Some("<script>hi</script>"),
            &json!({"v": 1}),
        )
        .unwrap();
        let panel =
            upsert_panel(&conn, id, "w1", "Heatmap", "custom", None, &json!({"v": 2})).unwrap();
        assert!(panel.has_widget);
        assert_eq!(panel.data["v"], 2);
        let (title, widget) = get_panel_widget(&conn, id, "w1").unwrap().unwrap();
        assert_eq!(title, "Heatmap");
        assert_eq!(widget, "<script>hi</script>");
        assert_eq!(list_panels(&conn, id).unwrap().len(), 1);
        assert!(delete_panel(&conn, id, "w1").unwrap());
        assert!(!delete_panel(&conn, id, "w1").unwrap());
    }

    #[test]
    fn delete_run_cascades() {
        let conn = mem_db();
        upsert_run(
            &conn,
            "p",
            "s",
            None,
            None,
            None,
            &[],
            &json!({}),
            None,
            None,
        )
        .unwrap();
        let id = get_run_id(&conn, "p", "s").unwrap().unwrap();
        push_events(
            &conn,
            "p",
            "s",
            &[("log".into(), Some("x".into()), None, Value::Null)],
        )
        .unwrap();
        upsert_panel(&conn, id, "p1", "P", "markdown", None, &json!({})).unwrap();
        assert!(delete_run(&conn, "p", "s").unwrap());
        assert!(get_run(&conn, "p", "s").unwrap().is_none());
        let events: i64 = conn
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get::<_, i64>(0))
            .unwrap();
        let panels: i64 = conn
            .query_row("SELECT COUNT(*) FROM panels", [], |r| r.get::<_, i64>(0))
            .unwrap();
        assert_eq!(events, 0);
        assert_eq!(panels, 0);
        assert!(!delete_run(&conn, "p", "s").unwrap());
    }

    #[test]
    fn key_validation() {
        assert!(valid_key("backtest-q3.2_v2"));
        assert!(!valid_key("has space"));
        assert!(!valid_key(""));
        assert!(!valid_key("../escape"));
    }
}
