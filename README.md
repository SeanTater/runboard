# Runboard

[![CI](https://github.com/SeanTater/runboard/actions/workflows/ci.yml/badge.svg)](https://github.com/SeanTater/runboard/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Crates.io](https://img.shields.io/crates/v/runboard.svg)](https://crates.io/crates/runboard)

A **local dashboard for long-running, agent-driven jobs** — statistical backtests,
LLM batch jobs, fine-tuning runs, RL rollouts, OCR pipelines, and anything else
your agents (Claude Code, Codex, OpenCode, plain scripts) chew through over
hours or days.

One Rust binary. SQLite. No accounts, no framework, no SDK: **agents report
progress with plain HTTP calls** (`curl` is a complete client) and you watch
progress bars, logs, charts, and alerts in a browser.

```
agent process ── HTTP status/progress/events ──▶ runboard ──▶ you (localhost)
```

## Features

- **Runs** keyed by `(project, slug)` with idempotent upserts — agent retries
  and resumes never create duplicates.
- **Progress bars with stall detection** — a run that goes quiet flips to
  `stalled` automatically; any update revives it. This is your "is it hung?" answer.
- **Batched event log** — logs, metrics, recoverable errors, artifact links.
- **Panels** — markdown (with mermaid), tables, log tails, captioned images,
  sparklines, histograms, violin plots, 1-D KDE, 2-D heatmaps.
- **Custom widgets** — agents ship their own small JS visualizations; they run
  in a sandboxed iframe (`default-src 'none'`, no network, no DOM access) with
  an audited `postMessage` bridge.
- **Live updates** over SSE; browser notifications for failures, stalls, and completions.
- **Push alerts** to ntfy or any webhook on failed/stalled/done transitions
  (configured via TOML; per-run `notify: false` opt-out).
- **Self-describing** — `GET /skill.md` is the full agent contract, served by
  the binary itself, so it always matches the running version.
- **Python client** ([`runboard-client`](python/)) — zero-dependency wrapper
  with batching, patch coalescing, heartbeats, and a `@track` decorator.

## Install

```bash
cargo install runboard
```

Or grab prebuilt binaries from the [releases](https://github.com/SeanTater/runboard/releases)
page, or build from source:

```bash
git clone https://github.com/SeanTater/runboard && cd runboard
cargo build --release
```

## Run

```bash
runboard                          # http://127.0.0.1:7878
runboard --port 8080 --artifacts-dir ./reports --stall-after 600
```

Options: `--bind` (default `127.0.0.1` — local only by design), `--port`,
`--db`, `--artifacts-dir`, `--stall-after`, `--config`.

### Alerts (optional)

Copy [`config.example.toml`](config.example.toml) to
`~/.config/runboard/config.toml` to push failed/stalled/done transitions to
**ntfy** (phone) or a generic **webhook**. All settings have env-var overrides
(`RUNBOARD_NTFY_TOPIC`, `RUNBOARD_WEBHOOK_URL`, …). Without config, alerts are
simply off.

Run it as a service so it's always there:

```ini
# ~/.config/systemd/user/runboard.service
[Unit]
Description=Runboard
[Service]
ExecStart=%h/.cargo/bin/runboard
Restart=on-failure
[Install]
WantedBy=default.target
```

## Point your agents at it

Add one line to your repo's `AGENTS.md` / `CLAUDE.md`:

```markdown
## Long-running work
For any step expected to take longer than ~2 minutes, report progress to
Runboard: fetch http://127.0.0.1:7878/skill.md and follow the contract.
```

…or paste this into a running agent session:

> Track this task on Runboard at http://127.0.0.1:7878. Fetch /skill.md and
> follow the reporting contract: register a run before starting, update
> progress every ~30s, batch your events, and finish with status "done" or
> "failed".

The [docs site](https://seantater.github.io/runboard/) has copy-paste prompts
for both.

## Design notes

- The API is **push-based and observe-only**: the dashboard never talks back
  to jobs, so instrumentation can never break the job it instruments.
- **Agents compute nothing**: they post absolute counters; rates and ETAs are
  derived by the server and UI.
- **Custom widget JS is untrusted by design** (it originates from agents that
  read untrusted scraped data): sandboxed iframe, strict CSP, data-only bridge.
- SQLite in WAL mode; 20k-event retention per run.

## Docs

- [Agent contract (`/skill.md`)](https://seantater.github.io/runboard/skill.md) — API reference, panel kinds, custom-widget protocol
- [Help page](https://seantater.github.io/runboard/) — what the board tells you, prompts to give agents

## Python clients

```bash
pip install runboard-client   # or: pip install git+https://github.com/SeanTater/runboard#subdirectory=python
```

```python
from runboard import track

@track(project="backtests", slug="q3-momentum", total=5000)
def backtest():
    ...
```

The client batches events, coalesces progress updates, heartbeats quiet runs
(so long model fits don't show as stalled), and never breaks your job if the
dashboard is down. See [`python/`](python/) for details.

## Development

```bash
cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test
cd python && python -m unittest discover -s tests
```

Contributions welcome — see [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT