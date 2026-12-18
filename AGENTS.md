# AGENTS.md

PaperWatch is a single-package, Python 3.10+ (stdlib only) "AgentOS" that collects papers from sources, filters them per subscription, reads abstracts via an LLM, and writes Chinese Markdown briefs. Runs on Linux/macOS. No `requirements.txt`, no third-party deps; do not introduce dependencies.

## Commands

- Run CLI: `python3 paperwatch.py [--state DIR] [--config FILE] [--slots 1|2|3] <cmd>` (defaults: `.paperwatch`, `./subscriptions.json`, slots=1)
  - `serve`, `run NAME [--date YYYY-MM-DD]`, `status [--job N] [--audit]`, `ps`, `retry JOB`, `source add URL --name N [--manifest FILE]`, `source list`, `source show N`, `subscription add NAME --topic ... --source ... [--at] [--timezone] [--days] [--limit]`, `subscription list|show N|set N [fields]|remove N`
- Live source test (no API key): `python3 -m tests.verify_sources`
- Full acceptance (real DeepSeek calls, temp DBs): `python3 -m tests.verify`; add `--recovery` for supervisor-restart and killed-read-agent tests.
- Tests are standalone scripts invoked as modules, not pytest tests, despite `详细设计.md` mentioning pytest. Legacy note: `详细设计.md` and `命令行使用说明.md` are design/user docs (Chinese).
- Docker: `docker build -t paperwatch:local .`; entrypoint is `python3 paperwatch.py`, default CMD `serve`.

## Architecture

Process/supervisor model (see `supervisor.py` for the core):

- `paperwatch.py` — CLI + control server. Manual `run`/`retry` set `jobs.priority=10`; serve enqueues at 0. Holds `supervisor.lock` (flock) for single-instance; when another supervisor runs, non-`serve` commands send JSON commands over `control.sock` (Unix socket, falls back to `/tmp/pw-<uid>-...` with a symlink when the state dir can't host sockets, e.g. Docker Desktop mounts). Non-serve invocations spin a temporary supervisor, run queued jobs, exit 1 if requested jobs aren't `done`. `serve` loops daily and enqueues when local time >= `at`.
- `supervisor.py` — `Supervisor` schedules work `units` from SQLite (priority DESC, `PriorityGate` for permits/models, preempts lower-priority active units for runnable higher-priority work, requeues without failure and audits `preempt`; `model_call` holds the model slot until the worker thread ends if cancelled), spawns `agent.py` child processes (one per unit per attempt), enforces concurrency (`permits`/slots, max 2 concurrent `read` per job, `process_limit=3`, `models` semaphore), 120s attempt timeout, retries transient errors (network/OSError/TimeoutError/HTTP 408,429,5xx) twice with backoff (30s, 120s), otherwise marks `failed`. Serializes arXiv fetches via `source_lock` with 3s spacing. Every tool call is authorized by role and audited in `audit`.
- `agent.py` — child process; talks JSON-lines over a socketpair passed as fd argv, calls `fetch`/`history`/`read_abstract`/`model`/`commit`/`publish`. On Linux calls `prctl(PR_SET_PDEATHSIG, SIGKILL)` and checks parent PID.
- `papers.py` — source drivers (arxiv Atom, crossref, europepmc), rule-based `select()` (kept for tests), `select_by_model()` (history dedup in Python, LLM picks up to limit most relevant papers), `read_card()` (DeepSeek-compatible API via `urllib`), `validate_card()` (quotes must be verbatim substrings of abstract; missing => `摘要未说明` + empty quote), `report()` Markdown rendering.
- `sources.py` — source registry (`sources` table, versioned) and declarative `json-http` manifest driver (`prepare()` validates same-origin, HTTPS, manifest schema; `.well-known/paperwatch.json`). Built-in drivers: `arxiv`, `crossref`, `europepmc`. `NoRedirect` handler forbids redirects.
- `storage.py` — SQLite schema and state machine helpers.

### Job pipeline (units)

`collect` -> `select` (agent calls supervisor `select_model` tool) -> one `read` unit per selected paper -> `write` (added by `checkpoint` once selects/reads finish). Each unit result is a JSON checkpoint in `units.result`; downstream `inputs()` reads it. Job uniqueness is `(subscription, day)`; a job for the same subscription/day does not re-enqueue and reuses committed checkpoints (no repeat model calls). Units have stable `id`; attempts increment on each run. Attempt result commits validate `attempt` still matches `state='running'` (`过期尝试`).

`write` commits the report to `reports/<subscription>-<day>.md` atomically (tmp + fsync + rename), then updates `history`. History only records after successful publish.

## Configuration / env

- Subscription fields (validated in `paperwatch.py:validate_config`): `id` `[A-Za-z0-9_-]{1,48}`, `topic` 1-100 chars, `source` registered name, `at` `HH:MM`, `timezone` (any ZoneInfo), `days` 1..365 (default 7), `limit` 1..5 (default 5). Config file entries and DB `subscriptions` table are merged; same name with different config is an error.
- Sources must be registered via `source add` before use; `serve` validates all subscription sources at start.
- Env: `DEEPSEEK_API_KEY` (default endpoint `https://api.deepseek.com/chat/completions`), optional `PAPERWATCH_MODEL` (default `deepseek-flash`), `PAPERWATCH_MODEL_URL` (alternate endpoint requires `PAPERWATCH_MODEL_KEY` instead of `DEEPSEEK_API_KEY`).

## Gotchas

- All user-visible messages, errors, report headings, and prompts are in Chinese; keep new ones Chinese and match existing style. Minimal comments, no type annotations beyond simple hints (some dataclasses used).
- Model key is only read by the supervisor process, never passed to agents; agents are untrusted and must go through `Supervisor.tool` authorization checks (role + exact args). Any new capability must be added to `tool()` allow-list and audited; `commit` checks result against the issued tool value (`select_model` for select).
- `commit` results are re-derived and compared in the supervisor (`select()` for select, `report(data)` for write) to reject tampered output; `read` requires `read_abstract` before `model`. Missing abstract => no model call.
- Paper identity `key`: `doi:<lowercased doi>` if DOI exists else `<source>:<id>`; DOI URLs stripped of `https://doi.org/`. arXiv strips version suffix `vN`.
- `agent.py` receives fd numbers and identity (`job`, `unit`, `attempt`) in every message; supervisor rejects stale attempts/identities.
- `source show`/`status` use read-only SQLite URI; `--state` directory created mode 0700.
- `.dockerignore` copies only `*.py`, `subscriptions.json`, `Dockerfile` — new runtime files must be added there if container needs them.
- Test/data paths hardcode dates around `2025-11-02..2025-11-08` and `2026-12-17` for deterministic fixtures; live tests hit real external APIs.
