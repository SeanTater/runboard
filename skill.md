# Runboard — agent reporting contract

Runboard is a **local dashboard for long-running jobs**. You (the agent) report
progress over plain HTTP; a human watches progress bars, logs, charts and alerts
in a browser at `http://127.0.0.1:7878`. There is no SDK, no auth, and no
framework — `curl` is a complete client.

**Rules of engagement**

1. Any step you expect to take **longer than ~2 minutes** should be a *run*.
2. A run is identified by `(project, slug)`. Registration is an **idempotent
   upsert** — re-registering never duplicates, and re-registering a finished run
   re-opens it. If you retry or resume work, just POST the same key again.
3. Update `done`/`message` **every ~30s or every ~1% of progress**, whichever is
   less frequent. Do not report per item — batch. The server computes rates and
   ETAs itself.
4. Post an `error` event when something fails but you recover; use
   `status: "failed"` only when the run is genuinely over.
5. Always finish with `status: "done"` or `status: "failed"`.
6. If you go quiet, Runboard marks the run **stalled** automatically (default
   after 5 minutes; override per-run with `stall_after`). Any update revives it.

Base URL: `http://127.0.0.1:7878` (or whatever `$RUN_URL` is set to).

**Python jobs:** a thin wrapper ([runboard-client](https://github.com/SeanTater/runboard/tree/main/python),
stdlib-only) implements the contract below for you — batching, patch
coalescing, heartbeats, and a `@track` decorator. It is not on PyPI yet;
until it is, install from git (`pip install
git+https://github.com/SeanTater/runboard#subdirectory=python`) only if a
wrapper is warranted, and prefer plain HTTP otherwise. `curl` is always a
complete client.

---

## Quickstart (three curls)

```bash
RUN_URL=http://127.0.0.1:7878

# 1. register (idempotent)
curl -s -X POST $RUN_URL/api/runs -H 'content-type: application/json' -d '{
  "project": "backtests",
  "slug": "q3-momentum-v2",
  "name": "Q3 momentum backtest",
  "total": 5000,
  "tags": ["backtest", "momentum"],
  "metadata": {"strategy": "mom-v2", "universe": "sp500"}
}'

# 2. progress (send often; also revives stalled runs)
curl -s -X PATCH $RUN_URL/api/runs/backtests/q3-momentum-v2 \
  -H 'content-type: application/json' \
  -d '{"done": 2500, "message": "epoch 2500/5000, sharpe 1.42"}'

# 3. finish
curl -s -X PATCH $RUN_URL/api/runs/backtests/q3-momentum-v2 \
  -H 'content-type: application/json' -d '{"status": "done", "done": 5000}'
```

---

## API

All bodies and responses are JSON. Keys `project`, `slug` and panel `id` must
match `[A-Za-z0-9._-]+`.

### Runs

| Method & path | Purpose |
|---|---|
| `POST /api/runs` | Register / re-open a run (upsert by project+slug) |
| `PATCH /api/runs/{project}/{slug}` | Update progress / status / message |
| `GET /api/runs?status=&project=&q=` | List runs (filters optional) |
| `GET /api/runs/{project}/{slug}` | Run + panels + last 500 events |
| `DELETE /api/runs/{project}/{slug}` | Delete a run (events and panels cascade) |

`POST /api/runs` body — everything except `project`/`slug` is optional:

```jsonc
{
  "project": "backtests",          // group runs (pipeline, repo, domain)
  "slug": "q3-momentum-v2",        // stable unique id within the project
  "name": "Q3 momentum backtest",  // display name (defaults to project/slug)
  "total": 5000,                   // enables progress bars + ETA
  "message": "starting scrape",    // one-line status, shown on the card
  "tags": ["backtest"],
  "metadata": {"any": "json"},     // shown in run detail; not interpreted
  "stall_after": 900,              // seconds of silence before "stalled"
  "notify": true                   // opt out of failed/stalled/done alerts
}
```

`PATCH` body — any subset of:

```jsonc
{
  "status": "running | done | failed",  // done/failed stamp finish time
  "done": 2500,                          // absolute count (not a delta)
  "total": 5000,
  "message": "epoch 2500, sharpe 1.42",
  "metadata": {"sharpe": 1.42},          // replaces previous metadata
  "stall_after": 900
}
```

Status transitions are logged automatically. Setting any field (or pushing
events) on a `stalled` run flips it back to `running`.

### Events (batched)

`POST /api/runs/{project}/{slug}/events` — up to 500 per call:

```jsonc
{
  "events": [
    {"kind": "log",    "message": "downloaded 2019-03 tick data"},
    {"kind": "metric", "value": 1.42, "message": "sharpe"},
    {"kind": "metric", "value": 0.97, "data": {"window": "30d"}},
    {"kind": "error",  "message": "gap in data 2019-02, interpolated"},
    {"kind": "artifact", "message": "equity curve", "data": {"path": "reports/q3/equity.png"}}
  ]
}
```

- `log` — free text; `error` — recoverable problems (shown in red);
- `metric` — numeric series (`value`, optional JSON `data`);
- `artifact` — links a file under `--artifacts-dir` (rendered as 📎 in the UI).
- Retention: last 20,000 events per run, oldest pruned.

---

## Panels

Panels are rich outputs attached to a run. Upsert with:

`POST /api/runs/{project}/{slug}/panels`

```jsonc
{
  "id": "equity",              // stable id; re-posting the same id updates in place
  "title": "Equity curve",     // defaults to id
  "kind": "sparkline",         // built-in kind, or "custom"
  "data": { }                  // kind-specific, see below (≤ 1 MB)
}
```

Delete with `DELETE /api/runs/{project}/{slug}/panels/{id}`.

### Built-in kinds (no JavaScript required)

| `kind` | `data` shape | renders |
|---|---|---|
| `markdown` | `{"markdown": "# TLDR\n..."}` | markdown, **including ` ```mermaid ` blocks** |
| `table` | `{"columns": ["date","pnl"], "rows": [["2024-01-01", 12.5]]}` | sortable-ish table (≤500 rows shown) |
| `log` | `{"limit": 200}` | tail of the run's log/error events |
| `image` | `{"path": "reports/plot.png", "caption": "..."}` or `{"url": "https://..."}` | image + caption; `path` resolves under the server's `--artifacts-dir` via `/artifacts/` |
| `sparkline` | `{"values": [1.1, 1.2, ...]}` | line (≤2000 points) |
| `histogram` | `{"values": [...], "bins": 20}` | histogram (`bins` optional, auto) |
| `violin` | `{"values": [...]}` | violin plot (KDE, mirrored) |
| `kde1d` | `{"values": [...]}` | 1-D kernel density estimate |
| `heatmap` | `{"grid": [[1,2],[3,4]], "x_labels": [...], "y_labels": [...]}` | 2-D canvas heatmap |

**TLDR pattern:** post your summary as a `markdown` panel with a `## TLDR`
heading, then supporting charts as separate panels. Mermaid diagrams work
inside markdown fenced blocks — no custom widget needed.

### Custom widgets (the escape hatch)

When built-ins can't express what you need, ship a small HTML/JS widget. Set
`"kind": "custom"` and add `"widget"`: a self-contained HTML fragment
(≤ 64 KB) with inline `<script>`. It runs in a **sandboxed iframe**
(`sandbox="allow-scripts"`, no network, no parent DOM access) with a bridge SDK
already loaded:

```html
<div id="geo"></div>
<script>
  RunPanel.onUpdate(data => {
    // data = the panel's `data` field (initial + every re-post)
    document.getElementById('geo').textContent =
      data.regions.map(r => `${r.name}: ${r.sharpe.toFixed(2)}`).join('\n');
  });
  // audited host calls (promise-based):
  //   RunPanel.host.log("message")            → recorded in the run's event log
  //   RunPanel.host.copyText("text")          → clipboard
  //   RunPanel.host.openUrl("https://...")    → opens in a new tab (http/https only)
</script>
```

Constraints (enforced by the server and the iframe sandbox):

- No network requests from the widget (`connect-src 'none'`) — all data must
  arrive via `data`, i.e. you POST it.
- No access to cookies, storage, or the parent page.
- Re-post the same panel `id` with new `data` to live-update the widget; the
  `widget` field may be omitted on updates (the stored JS is kept).
- Prefer a built-in when one fits; custom widgets are for genuinely novel
  visualizations.

---

## Conventions that make the board useful

- **Progress counting:** set `total` up front when you know it (items, shards,
  epochs). Unknown total? Leave it out — the card shows a count + rate instead.
- **Heartbeats:** a long silent phase (e.g. one 20-minute model fit) should
  still send an occasional `PATCH {"message": "fitting model..."}` or a `log`
  event, or the run will show as stalled.
- **Fan-out:** for thousands of parallel workers, don't have each worker report;
  have one coordinator aggregate and report, optionally with per-worker `metric`
  events.
- **Errors:** post `error` events for recoverable problems as they happen —
  they show in red in the log and trigger nothing else. Failures + stalls +
  completions trigger browser alerts for the human.
- **Artifacts:** write reports/plots to the directory the server was started
  with (`--artifacts-dir`), then reference them via `artifact` events or
  `image` panels so results are one click away.

## Notes

- Runboard binds to `127.0.0.1` only; there is no auth. Do not expose it.
- **Alerts:** the server can push failed/stalled/done transitions to ntfy or
  a webhook (configured by the human operator via
  `~/.config/runboard/config.toml`). Pass `"notify": false` when registering
  throwaway or demo runs so they stay quiet.
- This document is versioned with the binary — `GET /skill.md` always matches
  the server you're talking to.