# ADAS — Autonomous Distributed Agentic Scaffolding

## Summary
ADAS is a multi-agent coding pipeline that turns a one-line project description into a working, tested Python project. It runs entirely on the user's own machine, using local LLMs served by [Ollama](https://ollama.com), and has no third-party Python dependencies. Four cooperating processes each own one stage of the work: **Nexus** (user interface), **Architect** (specification), **Forge** (code generation) and **Sentry** (quality assurance). If Sentry rejects a build, its feedback goes back to Forge for another attempt, up to a retry limit.

## Goals
- **Local and private:** no cloud APIs; all inference runs through Ollama on the user's hardware.
- **Zero dependencies:** only the Python standard library (`http.server`, `urllib`, `threading`, `subprocess`, `py_compile`).
- **Separation of roles:** a different model for planning, coding and review, so each is matched to its job.
- **Self-correcting:** deterministic checks (compile and unit tests) plus an LLM review drive an automatic fix loop.
- **Observable:** a web dashboard shows each stage live, with history; each node also prints what it is doing, and failures are reported rather than silent.

## Architecture
Four processes talk over local HTTP (JSON `POST`) on `127.0.0.1`. All logic lives in `adas.py`; `nexus.py`, `architect.py`, `forge.py` and `sentry.py` are thin launchers.

| Node | Port | Role | Default model |
|------|------|------|---------------|
| **Nexus** | 8001 | Web dashboard, task history and queue; the CLI prompt still works | none |
| **Architect** | 8002 | Turns the goal into a short specification: at most `MAX_SPEC_FILES` files, one flat folder, standard library only | `qwen2.5:7b` |
| **Forge** | 8003 | Generates the files as `=== FILE: path ===` blocks and writes them to the workspace | `qwen2.5-coder:14b` |
| **Sentry** | 8004 | Compiles and tests the code, then reviews it against the spec | `deepseek-r1:8b` |

### Pipeline
```
 user ──► Nexus ──► Architect ──► Forge ──► Sentry ──┬─► APPROVED / FAILED ──► Nexus
                                     ▲               │
                                     └── feedback ◄──┘  (REJECTED, up to MAX_RETRIES)
```
1. **Nexus** queues the goal (from the dashboard or the terminal), sends it to Architect and waits for a verdict.
2. **Architect** returns a specification (architecture, file list, interfaces, acceptance criteria and tests).
3. **Forge** gives its model the original request and the specification (Sentry's reviewer sees both too) and asks for `=== FILE: path ===` blocks (raw contents, no JSON escaping), validates them, clears the previous attempt's files and writes the new set to `workspace/<task_id>/`.
4. **Sentry** runs `py_compile` on each Python file and `unittest` on each `test_*.py` (a Python project with no tests fails automatically, as does a test file that runs none), then asks its model for a verdict (`APPROVED` or `REJECTED`, plus a critique).
5. On rejection, Sentry returns the errors and critique to Forge, which replies with only the files it changes (`=== DELETE: path ===` removes one). Forge merges that patch into the previous file set. After `MAX_RETRIES` attempts, the task ends as `FAILED_MAX_RETRIES`.

## Dashboard
Nexus serves a single static page (`ui/index.html`, vanilla JS, no build step or external assets) and a small JSON API on its own port.
- **Events:** each node calls `emit()` at its milestones (spec ready, files written, checks, review). Nexus appends them to the task and the page folds them into the pipeline strip, file viewer, review and activity views. Emitting never raises, so telemetry cannot break a build.
- **Persistence:** `TaskStore` keeps tasks in memory and mirrors each to `workspace/<task_id>.json` on every change (atomic replace). The file sits beside the task directory because Forge clears that directory every attempt. Tasks still running at restart load as `INTERRUPTED`.
- **Polling:** the page polls every 1.5 s and fetches only new events (`?after=N`). Polling was chosen over WebSockets or SSE because builds take minutes.
- **Queue:** one worker thread runs tasks in order, since Ollama keeps one model in memory.
- **Live output:** `query_ollama` streams the reply. About once a second it sends the last 4000 characters to Nexus, which holds them in memory (not in `task.json`) for the page to show.
- **Cancel:** Nexus marks the task `CANCELLED`. Nodes learn of it from Nexus's reply to every `emit()` and every live-output update, so cancellation is checked between steps and during generation. During generation the node drops its connection to Ollama, which stops the model. The same signal stops orphaned nodes after a timeout, a delete or a Nexus restart.
- **Rebuild from spec:** a task created with a reused specification starts at Forge.
- **Origin guard:** every node rejects requests whose `Host` or `Origin` is not localhost, and POSTs that are not `application/json` (which browsers must preflight). Without this, any website you visit could submit a prompt that Sentry would then run as code.
- **API:** `GET /`, `/api/tasks`, `/api/tasks/<id>?after=N`, `/api/health`; `POST` with `action` set to `submit` or `delete`.

## Design decisions
- **Ack-then-work:** every node acknowledges a request immediately and does the slow LLM work in a background thread, so no HTTP call stays open for minutes.
- **One model in memory at a time:** requests use `keep_alive: 0`, because the pipeline is sequential and this keeps VRAM free for the next stage.
- **Model fallback:** if a preferred model is not installed, the node falls back to the first installed one (never a prefix guess) so the system still runs. Events carry the model that really ran, and the dashboard flags a fallback. Resolved names are cached for 30 s.
- **Deterministic checks before the LLM:** syntax and test failures are real signals. If any fail, Sentry skips the review model (it cannot change the outcome, and a reasoning model can spend minutes on it) and sends the errors straight to Forge. Tests run with the test's folder and each parent up to the task folder on `sys.path`, since generated projects nest code and tests.

## Reliability and safety
- **Failure reporting:** a crash in any stage is caught, printed with its traceback and reported to Nexus as `ERROR_<STAGE>`. Nexus also stops waiting after `TASK_TIMEOUT`.
- **Malformed model output:** if Forge's reply has no valid file blocks, Forge re-asks the model with the specific error (up to `MAX_PARSE_RETRIES`) instead of passing junk downstream. The raw replies are kept as `.raw_attempt*.txt` for inspection.
- **Path safety:** every model-supplied path is resolved against the workspace and rejected if it is absolute, empty or escapes via `..`. Task IDs are validated the same way, and Sentry derives the workspace path itself rather than trusting one from the network.
- **Context control:** requests set `num_ctx` and `num_predict` so reasoning models cannot overflow Ollama's default 4096-token window and lose the prompt.
- **Silent Ollama failures:** a prompt that fills `NUM_CTX` (Ollama truncates it) or a reply cut off at `NUM_PREDICT` raises an error naming the setting to raise, instead of continuing on partial input.
- **Test isolation:** tests run with a scrubbed environment (no API keys or `PYTHON*` variables), no stdin and `HOME` inside the workspace. This is not a sandbox: filesystem and network are still open.
- **Reasoning output:** `<think>…</think>` blocks are stripped from replies, and reasoning that newer Ollama versions send in a separate `thinking` field is shown live but never used as the answer. Sentry's verdict parser tolerates markdown around the label (for example `**VERDICT:** APPROVED`); an echoed template or conflicting verdicts count as a rejection.
- **Test output:** undecodable bytes are replaced, and only the last 3000 characters go to Forge and the dashboard, so noisy tests cannot flood the context window.

## Configuration
All settings are environment variables.

| Variable | Default | Purpose |
|----------|---------|---------|
| `NEXUS_PORT`, `ARCHITECT_PORT`, `FORGE_PORT`, `SENTRY_PORT` | 8001–8004 | Node ports |
| `ARCHITECT_MODEL`, `FORGE_MODEL`, `SENTRY_MODEL` | see table above | Model per role |
| `OLLAMA_HOST` | `http://127.0.0.1:11434` | Ollama endpoint |
| `WORKSPACE_DIR` | `./workspace` | Where generated projects are written |
| `MAX_RETRIES` | 3 | Sentry-to-Forge fix attempts |
| `MAX_PARSE_RETRIES` | 3 | Forge re-asks when output is unusable |
| `NUM_CTX` / `NUM_PREDICT` | 12288 / 8192 | Context window and output token cap |
| `TASK_TIMEOUT` | 3600 s | How long Nexus waits for a verdict |

## Usage
```bash
./download_models.sh     # pull the three Ollama models
./start_tmux.sh          # 2x2 tmux dashboard: Nexus, Architect, Forge, Sentry
tmux attach -t adas      # you start in the Nexus pane
```
At the Nexus prompt, describe the project. Prompts that name the language, `unittest` and the file names work best, for example:

> A Python module stack.py with a Stack class (push, pop, peek, is_empty; pop on empty raises IndexError) and unittest tests in test_stack.py

Output lands in `workspace/<task_id>/`, and Nexus prints the final status, attempt count and QA report.

## Project layout
```
adas.py              core engine: HTTP nodes, Ollama client, safety and parsing helpers, the four nodes
nexus.py, architect.py, forge.py, sentry.py   one-line launchers
start_tmux.sh        launches all four nodes in a tmux dashboard
download_models.sh   pulls the default Ollama models
test_adas.py         self-check suite (run: python3 test_adas.py)
ui/index.html        the web dashboard (served by Nexus)
workspace/           generated projects and task history (git-ignored)
```

## Testing
`python3 test_adas.py` needs no Ollama. It also covers the task store, the dashboard API and the origin guard. It covers file-block parsing, think-tag stripping, verdict parsing, the HTTP layer and path safety. It also runs real Architect, Forge and Sentry nodes against a fake LLM for these cases:
- reject, then retry, then approve;
- stale files from an earlier attempt being removed;
- missing tests failing the build, and tests running without the parent environment;
- unparseable output that is retried and never written to disk;
- stage crashes that are reported to Nexus.

## Limitations and possible next steps
- **Same author for code and tests:** Forge writes both, so passing tests are weaker evidence than independent ones.
- **Python only:** Sentry can only compile and run Python tests. Other languages get the LLM review alone.
- **Small-model quality:** local 7B to 14B models do best on small, well-specified projects. Multi-file projects with tight interface agreement may fail after the retry limit.
- **One task at a time:** builds queue behind each other. History persists, but a build interrupted by a restart is not resumed.
- **Patch retries can miss things:** Forge sees the full previous files but only rewrites the ones it names, so a fix that needs a change in a file it forgot to mention is caught only by the next Sentry pass.
- **Local only:** nodes bind to `127.0.0.1`. Running them on separate machines would need configurable hosts and a shared workspace.
- **Possible additions:** resuming a failed build from its last good stage, pluggable test runners for other languages, and a concurrent task queue.
