# Contributing

Thanks for your interest! Runboard tries to stay small and dependency-light —
please keep it that way.

## Setup

```bash
git clone https://github.com/SeanTater/runboard && cd runboard
cargo test
```

## Before opening a PR

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

CI runs all three on Linux, macOS, and Windows — platform-specific code needs
to work everywhere (rusqlite is bundled; there are no OS-specific dependencies).

## Ground rules

- **No new heavy dependencies.** The whole point is a single small binary.
- **The API stays agent-friendly.** Everything must remain usable with plain
  `curl` and stay idempotent where retries are plausible. Adding SDKs or
  frameworks is a non-goal.
- **The dashboard never talks back to jobs.** Push-based, observe-only.
- **Custom-widget JS is untrusted.** Don't weaken the iframe sandbox or CSP.
- **`skill.md` is the contract.** Any API or panel change must be reflected
  there — it's what agents read.

## Ideas welcome

Small, sharp features beat big ones: a new built-in panel kind, a better
stall-detection heuristic, a thin `runkit` wrapper for one language. Open an
issue first if the change is more than a few dozen lines.