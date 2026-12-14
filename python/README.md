# runboard-client

Tiny, **zero-dependency** Python client for [Runboard](https://github.com/SeanTater/runboard)
— the local dashboard for long-running jobs.

```bash
pip install runboard-client   # (PyPI publish pending; meanwhile: pip install git+https://github.com/SeanTater/runboard#subdirectory=python)
```

Jobs stay standalone — this is sugar, not a framework. Every call is
fire-and-forget: a dashboard outage never breaks the job it instruments.

## Quick start

```python
from runboard import track

@track(project="backtests", slug="q3-momentum", total=5000)
def backtest():
    for epoch in range(5000):
        ...  # work
```

Or drive it manually (also a context manager — exiting finishes the run,
exceptions mark it `failed` with the traceback as an `error` event):

```python
from runboard import board

with board.run("backtests", "q3", total=5000) as r:
    for i, row in enumerate(dataset):
        ...
        r.update(done=i, message=f"epoch {i}, sharpe {sharpe:.2f}")
        r.metric("sharpe", sharpe)
    r.log("scrape complete")
    r.artifact("equity curve", path="reports/equity.png")
```

## What it handles for you

- **Batching** — events accumulate and flush in ≤500-event chunks.
- **Coalescing** — 50 rapid `update()` calls become one PATCH (latest wins).
- **Heartbeats** — quiet runs get an empty PATCH every 30s (configurable),
  so a 20-minute model fit doesn't show as *stalled*.
- **Fire-and-forget** — all network errors are swallowed (enable
  `RunBoard(debug=True)` to see them on stderr).

Server address: `$RUNBOARD_URL` (default `http://127.0.0.1:7878`).

## tqdm

```python
from tqdm import tqdm
from runboard import board

with board.run("ocr", "batch-7", total=1_000_000) as r:
    for page in tqdm(pages, callback=tqdm_callback(r)):
        ...
```

## Tests

```bash
python -m unittest discover -s tests -v   # from this directory
```

The test suite runs against a fake in-process Runboard — no server needed.