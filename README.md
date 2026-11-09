# Autonomous Distributed Agentic Scaffolding (ADAS)

A zero-dependency multi-agent coding pipeline powered by local LLMs via [Ollama](https://ollama.com). Describe a Python project in one line; ADAS specifies, writes, tests and reviews it, and retries until it passes or runs out of attempts. See `SYNOPSIS.md` for design details.

## Architecture

| Node | Port | Role | Default model |
|------|------|------|---------------|
| **Nexus** | 8001 | CLI; dispatches tasks and prints the final report | none |
| **Architect** | 8002 | Expands the goal into a technical specification | `qwen2.5:7b` |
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
3. At the Nexus prompt, describe the project. Naming the language, `unittest` and the file names works best:
   ```text
   [Nexus] Enter project specification or goal: A Python module stack.py with a Stack class (push, pop, peek, is_empty; pop on empty raises IndexError) and unittest tests in test_stack.py
   ```

Output goes to `workspace/<task_id>/`. Nexus prints the final status, attempt count and QA report.

## How a build is judged

Sentry approves a build only if all of these hold:
- every Python file compiles;
- the project has at least one `test_*.py`, and every test file passes under `unittest` (15 s limit each);
- the review model answers `VERDICT: APPROVED`.

Otherwise the errors and critique go back to Forge, which regenerates the full file set (earlier attempts' files are cleared first). After `MAX_RETRIES` attempts the task ends as `FAILED_MAX_RETRIES`, and the report shows why.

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
| `MAX_PARSE_RETRIES` | 3 | Forge re-asks when its output has no valid file blocks |
| `NUM_CTX` / `NUM_PREDICT` | 12288 / 8192 | Context window and output token cap |
| `TASK_TIMEOUT` | 3600 | Seconds Nexus waits for a verdict |

If a prompt fills `NUM_CTX` or a reply hits `NUM_PREDICT`, the node stops with an error naming the setting to raise.

## Troubleshooting

- **`ERROR_<STAGE>` status:** that node crashed; its pane has the traceback.
- **Forge fails with "never produced a valid file map":** the raw replies are in `workspace/<task_id>/.raw_attempt*.txt`.
- **Model returns no answer or a "token" error:** raise `NUM_PREDICT` or `NUM_CTX`.

## Tests

```bash
python3 test_adas.py   # no Ollama needed; uses a fake LLM
```

## Limits

Python projects only (other languages get the LLM review alone), one task at a time, nodes bound to `127.0.0.1`. Forge writes both the code and its tests, so passing tests are weaker evidence than independent ones.
