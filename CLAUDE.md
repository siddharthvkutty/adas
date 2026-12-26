# ADAS

Local multi-agent pipeline that builds small Python projects with Ollama models. See `README.md` (usage) and `SYNOPSIS.md` (design).

## Layout
- `adas.py`: all logic. `nexus.py`, `architect.py`, `forge.py` and `sentry.py` only launch a node.
- `ui/index.html`: the whole dashboard (vanilla JS, no build step).
- `workspace/`: generated projects and build history (git-ignored). Don't delete or edit it.

## Rules
- Standard library only, no third-party dependencies.
- Run `python3 test_adas.py` after changing `adas.py`. It uses a fake LLM; to avoid contacting Ollama at all, set `OLLAMA_HOST=http://127.0.0.1:9`.
- New tests must also be called from `main()` in `test_adas.py`. Tests use fixed ports, so don't run two copies of the suite at once.
- When behaviour or settings change, update both `README.md` and `SYNOPSIS.md`.
- Sentry runs model-written code without a sandbox. Keep the origin guard, path checks and scrubbed test environment intact.
- No attribution in commit messages.
