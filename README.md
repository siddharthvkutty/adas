<h1 align="center">ADAS</h1>

<p align="center">Autonomous Distributed Agentic Scaffolding<br>Describe a Python project in one line. Local models write it, test it and review it.</p>

<p align="center">
  <img src="docs/main.png" alt="The ADAS dashboard showing a finished build: the Architect, Forge and Sentry pipeline with its retry loop, and the generated files" width="860">
</p>

A zero-dependency multi-agent coding pipeline powered by local LLMs via [Ollama](https://ollama.com). Describe a Python project in one line; ADAS specifies, writes, tests and reviews it, and retries until it passes or runs out of attempts. See `SYNOPSIS.md` for design details.

## Architecture

| Node | Port | Role | Default model |
|------|------|------|---------------|
| **Nexus** | 8001 | Web dashboard, task history and queue (the terminal prompt still works) | none |
| **Architect** | 8002 | Turns the goal into a short specification (small, flat, standard library only) | `qwen2.5:7b` |
| **Forge** | 8003 | Generates the files (including tests) and writes them to the workspace | `qwen2.5-coder:14b` |
| **Sentry** | 8004 | Compiles and tests the code, then reviews it against the spec | `deepseek-r1:8b` |

```
Nexus -> Architect -> Forge -> Sentry --> APPROVED / FAILED --> Nexus
                        ^         |
                        +-feedback+  (REJECTED, up to MAX_RETRIES)
```

## Quick Start

1. Pull the models (if one is missing, ADAS falls back to any installed Ollama model):
   ```bash
   ./download_models.sh
   ```
2. Launch the four nodes, either in a 2x2 tmux dashboard:
   ```bash
   ./start_tmux.sh && tmux attach -t adas   # you start in the Nexus pane
   ```
   or in four terminals: `./nexus.py`, `./architect.py`, `./forge.py`, `./sentry.py`.
3. Open **http://127.0.0.1:8001**, describe the project and press Start build. Naming the language, `unittest` and the file names works best:
   ```text
   A Python module stack.py with a Stack class (push, pop, peek, is_empty; pop on empty raises IndexError) and unittest tests in test_stack.py
   ```
   You can also type the description at the Nexus terminal prompt instead.

Output goes to `workspace/<task_id>/`.

## The dashboard

While a stage runs, a panel streams what the model is writing. Here Sentry's reasoning model is checking a build:

<p align="center">
  <img src="docs/live.png" alt="The dashboard mid-build, streaming Sentry's reasoning live above the activity log" width="860">
</p>

- **History:** every build is listed in the sidebar, grouped by day, and survives restarts. Each is saved as `workspace/<task_id>.json`. Removing a build deletes that record only; the generated files stay on disk.
- **Pipeline strip:** shows which of Architect, Forge and Sentry is working, and the retry loop with the current attempt.
- **Tabs:** Files (per attempt, with copy), Review (checks and Sentry's critique for every attempt), Specification, and Activity (timestamped log). Tabs are linkable, for example `#/task_<id>/review`.
- **Live output:** while a stage runs, a panel streams what the model is writing, including a reasoning model's thinking, with a token count.
- **Cancel:** stops a queued or running build. The model's reply is dropped mid-generation (Ollama stops generating) and no further stage starts.
- **Rebuild from spec:** starts a new build from an earlier build's specification, skipping the Architect.
- **Model names:** each stage shows the model that really ran. If a configured model isn't installed, a fallback is used and the name is shown in amber.
- **Queue:** one build runs at a time; others wait in the queue.
- **Status:** the sidebar footer shows whether Ollama and the three nodes are reachable.

The dashboard and nodes only accept requests from `127.0.0.1`/`localhost` pages, so other websites can't trigger builds through your browser.

## How a build is judged

The Review tab shows every attempt: each check, the test output, and Sentry's verdict. In this build the first attempt failed a test, Forge fixed the one file, and the second attempt was approved.

<p align="center">
  <img src="docs/review.png" alt="The Review tab: attempt 2 approved, attempt 1 rejected with the failing test output" width="860">
</p>

Sentry approves a build only if all of these hold:
- every Python file compiles;
- the project has at least one `test_*.py`, and every test file runs at least one test and passes under `unittest` (15 s limit each);
- the review model, shown your original request and the spec, answers `VERDICT: APPROVED`. An unclear or contradictory verdict counts as a rejection.

Tests can sit anywhere in the project: imports resolve from the test's folder and each parent up to the task folder (so `from src.x import y` works for `app/src/test_x.py`). If any automated check fails, the review model is skipped and Forge gets the check errors directly, which saves minutes per attempt.

Otherwise the errors and critique go back to Forge, which rewrites only the files it names (a `=== DELETE: path ===` block removes one); the dashboard marks the changed files. After `MAX_RETRIES` attempts the task ends as `FAILED_MAX_RETRIES`, and the report shows why.

Tests run with a scrubbed environment (no API keys), no stdin and `HOME` inside the workspace. This is **not a sandbox**: model-written code still has filesystem and network access, so run ADAS on prompts you trust.

## Configuration

All settings are environment variables.

| Variable | Default | Purpose |
|----------|---------|---------|
| `NEXUS_PORT`, `ARCHITECT_PORT`, `FORGE_PORT`, `SENTRY_PORT` | 8001-8004 | Node ports |
| `ARCHITECT_MODEL`, `FORGE_MODEL`, `SENTRY_MODEL` | see above | Model per role |
| `OLLAMA_HOST` | `http://127.0.0.1:11434` | Ollama endpoint |
| `WORKSPACE_DIR` | `./workspace` | Where generated projects are written |
| `MAX_RETRIES` | 3 | Sentry-to-Forge fix attempts |
| `MAX_SPEC_FILES` | 5 | File budget the Architect is told to stay within |
| `MAX_PARSE_RETRIES` | 3 | Forge re-asks when its output has no valid file blocks |
| `NUM_CTX` / `NUM_PREDICT` | 12288 / 8192 | Context window and output token cap |
| `TASK_TIMEOUT` | 3600 | Seconds Nexus waits for a verdict |

If a prompt fills `NUM_CTX` or a reply hits `NUM_PREDICT`, the node stops with an error naming the setting to raise.

## Troubleshooting

- **`<Stage> failed` status:** that node crashed; its pane has the traceback, and the dashboard shows the message.
- **Dashboard shows a service in red:** that node (or Ollama) isn't reachable; start it with `./start_tmux.sh`.
- **Forge fails with "never produced a valid file map":** the raw replies are in `workspace/<task_id>/.raw_attempt*.txt`.
- **Model returns no answer or a "token" error:** raise `NUM_PREDICT` or `NUM_CTX`. Reasoning models such as `deepseek-r1` count their thinking toward `NUM_PREDICT`, so Sentry's review may need more than the default.

## Tests

```bash
python3 test_adas.py   # no Ollama needed; uses a fake LLM
```

## Limits

Python projects only (other languages get the LLM review alone), one build at a time (others queue), nodes bound to `127.0.0.1`. Forge writes both the code and its tests, so passing tests are weaker evidence than independent ones.
