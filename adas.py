#!/usr/bin/env python3
"""Autonomous Distributed Agentic Scaffolding (ADAS) - Core Engine.

A 4-node distributed agentic coding pipeline:
  1. Nexus     (Port 8001) - User interface & pipeline orchestrator
  2. Architect (Port 8002) - Decomposes user request into technical specification
  3. Forge     (Port 8003) - Synthesizes code files & applies Sentry revisions
  4. Sentry    (Port 8004) - Syntax checks, test execution & AI QA review loop
"""

import http.server
import json
import os
import py_compile
import queue
import re
import shutil
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

# Configuration & Defaults
PORTS = {
    "nexus": int(os.getenv("NEXUS_PORT", 8001)),
    "architect": int(os.getenv("ARCHITECT_PORT", 8002)),
    "forge": int(os.getenv("FORGE_PORT", 8003)),
    "sentry": int(os.getenv("SENTRY_PORT", 8004)),
}

MODELS = {
    "architect": os.getenv("ARCHITECT_MODEL", "qwen2.5:7b"),
    "forge": os.getenv("FORGE_MODEL", "qwen2.5-coder:14b"),
    "sentry": os.getenv("SENTRY_MODEL", "deepseek-r1:8b"),
}

OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://127.0.0.1:11434")
WORKSPACE_BASE = Path(os.getenv("WORKSPACE_DIR", "./workspace")).resolve()
MAX_RETRIES = int(os.getenv("MAX_RETRIES", 3))
MAX_PARSE_RETRIES = int(os.getenv("MAX_PARSE_RETRIES", 3))  # Forge re-asks the model when its output is unusable
# Ollama defaults to a 4096-token window; reasoning models overflow it, Ollama then discards the prompt and the call rambles
NUM_CTX = int(os.getenv("NUM_CTX", 12288))
NUM_PREDICT = int(os.getenv("NUM_PREDICT", 8192))  # hard cap on generated tokens so a runaway reply ends
TASK_TIMEOUT = int(os.getenv("TASK_TIMEOUT", 3600))  # seconds Nexus waits for a verdict before giving up


# --- Stdlib HTTP & Networking ---
# ponytail: stdlib http.server and urllib instead of fastapi/flask/requests dependencies
class NodeServer(http.server.ThreadingHTTPServer):
    # threaded so a node is never deaf to new requests while it is busy
    daemon_threads = True

    def __init__(self, port, handler_fn, get_fn=None):
        self.handler_fn = handler_fn
        self.get_fn = get_fn  # optional path -> (status, content_type, bytes); only Nexus serves GETs (the dashboard)
        super().__init__(("127.0.0.1", port), _RequestHandler)


class _RequestHandler(http.server.BaseHTTPRequestHandler):
    def _same_origin(self):
        # Stops other websites from driving the nodes through your browser: a wrong Host is DNS rebinding,
        # a foreign Origin is a cross-site request. Either could otherwise make Forge/Sentry run attacker prompts.
        allowed = {f"127.0.0.1:{self.server.server_address[1]}", f"localhost:{self.server.server_address[1]}"}
        origin = self.headers.get("Origin")
        return self.headers.get("Host") in allowed and (origin is None or origin.removeprefix("http://") in allowed)

    def _reply(self, code, body, ctype="application/json"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        if ctype.startswith("text/html"):
            self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if not self._same_origin():
            return self._reply(403, b'{"error": "forbidden"}')
        if not self.server.get_fn:
            return self.send_error(501)
        try:
            code, ctype, body = self.server.get_fn(self.path)
        except Exception as e:
            traceback.print_exc()
            code, ctype, body = 500, "application/json", json.dumps({"error": f"{type(e).__name__}: {e}"}).encode()
        self._reply(code, body, ctype)

    def do_POST(self):
        # requiring application/json forces browsers to send a CORS preflight, which we never grant
        if not self._same_origin() or self.headers.get_content_type() != "application/json":
            return self._reply(403, b'{"error": "forbidden"}')
        try:
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
            resp, code = self.server.handler_fn(body) or {"status": "ok"}, 200
        except ValueError as e:  # bad JSON or a rejected value: the caller's fault, no traceback
            resp, code = {"status": "error", "error": str(e)}, 400
        except Exception as e:
            traceback.print_exc()
            resp, code = {"status": "error", "error": f"{type(e).__name__}: {e}"}, 500
        self._reply(code, json.dumps(resp).encode("utf-8"))

    def log_message(self, format, *args):
        pass  # suppress raw HTTP request logs to keep terminal focused


def post_json(port, data, timeout=900):
    # ponytail: direct HTTP POST, upgrade to persistent queue if network is lossy
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}",
        data=json.dumps(data).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


# --- Failure reporting ---
# Every node acks a request immediately and does its work in a background thread, so a crash there has
# no HTTP caller to see it. run_stage() catches it, prints it and tells Nexus so the pipeline never hangs silently.
def report_failure(task_id, stage, err, attempt=0, workspace_dir=""):
    print(f"[{stage.upper()}] FAILED task {task_id}: {type(err).__name__}: {err}")
    try:
        post_json(
            PORTS["nexus"],
            {
                "action": "complete",
                "task_id": task_id,
                "status": f"ERROR_{stage.upper()}",
                "workspace_dir": str(workspace_dir),
                "attempt": attempt,
                "report": f"{stage} crashed: {type(err).__name__}: {err}",
            },
            timeout=10,
        )
    except Exception as e:
        print(f"[{stage.upper()}] Could not notify Nexus: {e}")


def run_stage(task_id, stage, fn, attempt=0, workspace_dir=""):
    def worker():
        try:
            fn()
        except Exception as e:
            traceback.print_exc()
            report_failure(task_id, stage, e, attempt, workspace_dir)

    threading.Thread(target=worker, daemon=True).start()


def forward(task_id, stage, port, data):
    """Hand work to the next node in the background; if it can't be delivered, Nexus is told."""
    run_stage(
        task_id, stage, lambda: post_json(port, data, timeout=30),
        data.get("attempt", 0), data.get("workspace_dir", ""),
    )


def emit(task_id, stage, kind, **data):
    """Tell Nexus what a node is doing so the dashboard can show it. Never raises: telemetry must not break a build."""
    try:
        post_json(PORTS["nexus"], {"action": "event", "task_id": task_id, "stage": stage, "kind": kind, "data": data}, timeout=5)
    except Exception:
        pass


# --- Path safety ---
def safe_join(base, rel):
    """Resolve rel under base, rejecting absolute paths, '..' escapes and empty/odd names."""
    base = Path(base).resolve()
    if not isinstance(rel, str) or not rel.strip() or "\0" in rel:
        raise ValueError(f"invalid file path: {rel!r}")
    target = (base / rel).resolve()
    if target == base or not target.is_relative_to(base):
        raise ValueError(f"unsafe file path outside workspace: {rel!r}")
    return target


def workspace_for(task_id):
    return safe_join(WORKSPACE_BASE, str(task_id))


def sanitize_files(files, workspace_dir):
    """Validate a model-produced file map: {relative path: text}. Returns it with normalised paths."""
    if not isinstance(files, dict) or not files:
        raise ValueError("expected a non-empty mapping of file paths to file contents")
    clean = {}
    for rel, content in files.items():
        target = safe_join(workspace_dir, rel)
        if not isinstance(content, str):
            raise ValueError(f"contents of {rel!r} must be a string, got {type(content).__name__}")
        clean[target.relative_to(Path(workspace_dir).resolve()).as_posix()] = content
    return clean


# --- Ollama Client & Model Resolver ---
def get_installed_models():
    try:
        req = urllib.request.Request(f"{OLLAMA_HOST}/api/tags")
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read().decode())
            return [m["name"] for m in data.get("models", [])]
    except Exception:
        return []


def resolve_model(preferred):
    available = get_installed_models()
    if not available:
        return preferred
    # exact or prefix match
    for m in available:
        if m == preferred or m.startswith(preferred + ":") or preferred.startswith(m.split(":")[0]):
            return m
    # ponytail: fallback to first installed model so nodes run even before all models are pulled
    return available[0]


def strip_think(text):
    # reasoning models (deepseek-r1) prefix replies with <think>...</think>; an unclosed block means the reply was cut off
    return re.sub(r"<think>.*?(?:</think>|\Z)", "", text, flags=re.DOTALL).strip()


def parse_verdict(review):
    # tolerate markdown the model adds around the label, e.g. "**VERDICT:** APPROVED"
    m = re.search(r"VERDICT\W*(APPROVED|REJECTED)", review, re.IGNORECASE)
    return bool(m) and m.group(1).upper() == "APPROVED"


def check_response(res):
    """Ollama fails silently when the prompt overflows num_ctx (it truncates) or the reply hits num_predict; make both loud."""
    used = res.get("prompt_eval_count", 0)
    # ponytail: 64-token slack is a guess at Ollama's truncation margin; tune if it false-alarms
    if used >= NUM_CTX - 64:
        raise RuntimeError(f"prompt used {used} of the {NUM_CTX}-token context, so Ollama likely truncated it. Raise NUM_CTX.")
    if res.get("done_reason") == "length":
        raise RuntimeError(f"reply was cut off at the {NUM_PREDICT}-token cap. Raise NUM_PREDICT.")


def query_ollama(model, system_prompt, user_prompt):
    active_model = resolve_model(model)
    payload = {
        "model": active_model,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
        "stream": False,
        # ponytail: evict model immediately after use; pipeline is sequential so only one model needs RAM at a time
        "keep_alive": 0,
        "options": {"num_ctx": NUM_CTX, "num_predict": NUM_PREDICT},
    }
    req = urllib.request.Request(
        f"{OLLAMA_HOST}/api/chat",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=600) as resp:
        res = json.loads(resp.read().decode("utf-8"))
        check_response(res)
        answer = strip_think(res["message"]["content"])
        if not answer:
            raise RuntimeError(
                f"{active_model} returned no answer (used its {NUM_PREDICT}-token budget while reasoning?). "
                "Raise NUM_PREDICT or NUM_CTX."
            )
        return answer


# --- Helpers ---
FILE_MARKER = re.compile(r"^=== FILE: (.+?) ===[ \t]*$", re.MULTILINE)


def parse_files(raw_text):
    """Parse '=== FILE: path ===' blocks into {path: contents}. Raw code needs no JSON escaping, which small models get wrong."""
    lines = raw_text.strip().splitlines()
    if lines and lines[0].startswith("```") and lines[-1].strip() == "```":  # whole reply wrapped in one fence
        lines = lines[1:-1]
    parts = FILE_MARKER.split("\n".join(lines))  # [preamble, path, body, path, body, ...]
    files = {}
    for path, body in zip(parts[1::2], parts[2::2]):
        body = body.strip("\n").splitlines()
        if len(body) >= 2 and body[0].startswith("```") and body[-1].strip() == "```":  # fence around one file
            body = body[1:-1]
        files[path.strip()] = "\n".join(body) + "\n"
    if not files:
        raise ValueError(f"no '=== FILE: <path> ===' blocks found in model output:\n{raw_text[:300]}...")
    return files


def render_files(files):
    return "\n".join(f"=== FILE: {p} ===\n{c.rstrip(chr(10))}" for p, c in files.items())


# --- Node Implementations ---

ACTIVE = ("QUEUED", "RUNNING")
UI_FILE = Path(__file__).with_name("ui") / "index.html"
MAX_PROMPT = 4000


class TaskStore:
    """Task history behind the dashboard: held in memory, mirrored to WORKSPACE_BASE/<task_id>.json on every change.
    The file sits beside the task directory, not inside it, because Forge wipes that directory on each attempt."""

    def __init__(self):
        self.lock = threading.RLock()
        self.tasks = {}
        for f in sorted(WORKSPACE_BASE.glob("task_*.json")):
            try:
                t = json.loads(f.read_text(encoding="utf-8"))
                if t["status"] in ACTIVE:  # Nexus died while this was running or queued
                    t["status"] = "INTERRUPTED"
                    self._save(t)
                self.tasks[t["id"]] = t
            except (OSError, ValueError, KeyError, TypeError):
                print(f"[NEXUS] Skipping unreadable history file {f.name}")

    def _save(self, t):
        WORKSPACE_BASE.mkdir(parents=True, exist_ok=True)
        path = WORKSPACE_BASE / f"{t['id']}.json"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(t), encoding="utf-8")
        tmp.replace(path)  # atomic, so a crash never leaves a half-written history file

    def create(self, prompt):
        with self.lock:
            tid = f"task_{int(time.time() * 1000)}"
            while tid in self.tasks:
                time.sleep(0.001)
                tid = f"task_{int(time.time() * 1000)}"
            t = {
                "id": tid, "prompt": prompt, "created": time.time(), "status": "QUEUED", "stage": "", "attempt": 0,
                "max_attempts": MAX_RETRIES, "workspace_dir": "", "report": "", "events": [],
            }
            self.tasks[tid] = t
            self._save(t)
            return dict(t)

    def start(self, tid):
        with self.lock:
            t = self.tasks.get(tid)
            if t and t["status"] == "QUEUED":
                t.update(status="RUNNING", started=time.time())
                self._save(t)

    def event(self, tid, stage, kind, data):
        with self.lock:
            t = self.tasks.get(tid)
            if not t:
                return  # unknown or deleted task
            t["events"].append({"t": time.time(), **data, "stage": stage, "kind": kind})
            t["stage"] = stage
            if isinstance(data.get("attempt"), int):
                t["attempt"] = data["attempt"]
            if data.get("workspace_dir"):
                t["workspace_dir"] = data["workspace_dir"]
            self._save(t)

    def finish(self, tid, status, report="", attempt=None, workspace_dir=""):
        with self.lock:
            t = self.tasks.get(tid)
            if not t or t["status"] not in ACTIVE:
                return  # unknown, or already ended (for example a late verdict after a timeout)
            t.update(status=status, report=report, ended=time.time())
            if attempt:
                t["attempt"] = attempt
            if workspace_dir:
                t["workspace_dir"] = workspace_dir
            t["events"].append({"t": time.time(), "stage": "nexus", "kind": "complete", "status": status})
            self._save(t)

    def delete(self, tid):
        """Forget a task. The generated files stay on disk. A running task cannot be deleted."""
        with self.lock:
            t = self.tasks.get(tid)
            if not t or t["status"] == "RUNNING":
                return False
            del self.tasks[tid]
            (WORKSPACE_BASE / f"{tid}.json").unlink(missing_ok=True)
            return True

    def summaries(self):
        with self.lock:
            keys = ("id", "prompt", "created", "status", "stage", "attempt")
            return [{k: t[k] for k in keys} for t in sorted(self.tasks.values(), key=lambda t: -t["created"])]

    def get(self, tid, after=0):
        """A task with only the events from index `after`, so the dashboard polls incrementally."""
        with self.lock:
            t = self.tasks.get(tid)
            return t and {**t, "events": t["events"][after:], "total": len(t["events"])}

    def wait(self, tid, timeout=None):
        """Block until the task ends (or is deleted). False if the timeout hit first."""
        end = time.time() + timeout if timeout else None
        while True:
            t = self.get(tid, after=10**9)
            if not t or t["status"] not in ACTIVE:
                return True
            if end and time.time() > end:
                return False
            time.sleep(0.5)


def port_alive(port):
    try:
        urllib.request.urlopen(f"http://127.0.0.1:{port}", timeout=0.5).close()
    except urllib.error.HTTPError:
        pass  # any HTTP reply (a node answers GET with 501) means something is listening
    except Exception:
        return False
    return True


def make_nexus_handlers(store, submit):
    """The POST handler (node events, dashboard actions) and GET handler (dashboard page and JSON) for Nexus."""

    def post(data):
        action = data.get("action")
        if action == "event":
            store.event(data["task_id"], data["stage"], data["kind"], data.get("data") or {})
        elif action == "complete":
            store.finish(data["task_id"], data["status"], data.get("report", ""), data.get("attempt"), data.get("workspace_dir", ""))
        elif action == "submit":
            prompt = str(data.get("prompt", "")).strip()
            if not 0 < len(prompt) <= MAX_PROMPT:
                raise ValueError(f"describe the project in 1 to {MAX_PROMPT} characters")
            return {"task_id": submit(prompt)}
        elif action == "delete":
            return {"deleted": store.delete(str(data.get("task_id")))}
        else:
            return {"status": "unknown_action"}
        return {"status": "received"}

    def get(path):
        url = urllib.parse.urlsplit(path)
        out = lambda obj, code=200: (code, "application/json", json.dumps(obj).encode("utf-8"))
        if url.path == "/":
            try:
                return 200, "text/html; charset=utf-8", UI_FILE.read_bytes()
            except OSError:
                return 404, "text/plain", f"Dashboard file missing: {UI_FILE}".encode()
        if url.path == "/api/tasks":
            return out(store.summaries())
        if url.path == "/api/health":
            return out({**{n: port_alive(PORTS[n]) for n in ("architect", "forge", "sentry")}, "ollama": bool(get_installed_models())})
        m = re.fullmatch(r"/api/tasks/(task_\d+)", url.path)
        if m:
            try:
                after = max(0, int(urllib.parse.parse_qs(url.query).get("after", ["0"])[0]))
            except ValueError:
                after = 0
            t = store.get(m.group(1), after)
            return out(t) if t else out({"error": "no such task"}, 404)
        return out({"error": "not found"}, 404)

    return post, get


def run_nexus():
    """Terminal 1: Nexus Node. Serves the web dashboard, keeps task history and runs queued tasks one at a time."""
    store = TaskStore()
    jobs = queue.Queue()

    def submit(prompt):
        tid = store.create(prompt)["id"]
        jobs.put(tid)
        return tid

    def run_job(tid):
        t = store.get(tid, after=10**9)
        if not t or t["status"] != "QUEUED":
            return  # deleted while waiting
        store.start(tid)
        print(f"[NEXUS] Dispatched {tid} to Architect (port {PORTS['architect']})...")
        try:
            # Architect acks immediately and keeps working in the background
            post_json(PORTS["architect"], {"task_id": tid, "prompt": t["prompt"]}, timeout=30)
        except Exception as e:
            store.finish(tid, "ERROR_ARCHITECT", f"Could not reach Architect: {e}")
        else:
            print("[NEXUS] Pipeline running across nodes. Waiting for Sentry completion...")
            if not store.wait(tid, TASK_TIMEOUT):
                store.finish(tid, "TIMEOUT", f"No verdict from the pipeline after {TASK_TIMEOUT}s. Check the node terminals.")
        res = store.get(tid, after=10**9) or {}
        print("\n" + "=" * 60)
        print(f"  [NEXUS] Task {tid} Final Status: {res.get('status')}")
        print(f"  [NEXUS] Attempts: {res.get('attempt') or 1}")
        print(f"  [NEXUS] Location: {res.get('workspace_dir') or 'N/A'}")
        print(f"  [NEXUS] QA Report:\n{res.get('report', '')}")
        print("=" * 60)

    def worker():
        while True:
            try:
                run_job(jobs.get())
            except Exception:
                traceback.print_exc()

    post, get = make_nexus_handlers(store, submit)
    server = NodeServer(PORTS["nexus"], post, get)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    threading.Thread(target=worker, daemon=True).start()

    print("=" * 60)
    print(f"  [ADAS NEXUS] Dashboard: http://127.0.0.1:{PORTS['nexus']}")
    print("=" * 60)

    for name in ("architect", "forge", "sentry"):
        if not port_alive(PORTS[name]):
            print(f"  [Notice] {name.capitalize()} node not detected on port {PORTS[name]}. Start it in its terminal.")

    while True:
        try:
            prompt = input("\n[Nexus] Enter project specification or goal (or 'quit'): ").strip()
        except EOFError:  # no terminal (service, or tmux pane closed): keep serving the dashboard
            threading.Event().wait()
        except KeyboardInterrupt:
            break
        if prompt.lower() in ("quit", "exit"):
            break
        if not prompt:
            continue
        try:
            store.wait(submit(prompt[:MAX_PROMPT]))
        except KeyboardInterrupt:
            break


def run_architect():
    """Terminal 2: Architect Node."""
    model = MODELS["architect"]
    print("=" * 60)
    print(f"  [ADAS ARCHITECT] Active on port {PORTS['architect']} (Model: {model})")
    print("=" * 60)

    def design(task_id, user_prompt):
        print(f"\n[ARCHITECT] Processing task {task_id}...")
        print(f"[ARCHITECT] Input: {user_prompt}")
        emit(task_id, "architect", "start", model=model)

        system_prompt = (
            "You are the Architect node in the Autonomous Distributed Agentic Scaffolding (ADAS) system. "
            "Your job is to transform high-level user project goals into an exhaustive, unambiguous technical blueprint. "
            "Specify:\n"
            "1. Architecture overview\n"
            "2. Required files with exact relative paths\n"
            "3. Detailed component responsibilities and interfaces\n"
            "4. Explicit acceptance criteria and unit tests needed for QA."
        )
        spec = query_ollama(model, system_prompt, f"User Request: {user_prompt}")
        print(f"[ARCHITECT] Specification complete ({len(spec.split())} words). Forwarding to Forge...")

        emit(task_id, "architect", "spec", spec=spec)
        forward(task_id, "architect", PORTS["forge"], {"task_id": task_id, "prompt": user_prompt, "spec": spec, "attempt": 1})

    def handle_task(data):
        task_id, user_prompt = data["task_id"], data["prompt"]
        run_stage(task_id, "architect", lambda: design(task_id, user_prompt))
        return {"status": "accepted"}

    server = NodeServer(PORTS["architect"], handle_task)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


def run_forge():
    """Terminal 3: Forge Node."""
    model = MODELS["forge"]
    print("=" * 60)
    print(f"  [ADAS FORGE] Active on port {PORTS['forge']} (Model: {model})")
    print("=" * 60)

    system_prompt = (
        "You are the Forge node in ADAS. Generate the complete source code for the project, including unittest tests "
        "in files named test_*.py. Output ONLY file blocks. Each block is a line '=== FILE: relative/path ===' "
        "followed by that file's full raw contents: no JSON, no escaping, no markdown fences, no commentary.\n"
        "Example:\n"
        "=== FILE: main.py ===\n"
        "print('hello')\n"
        "=== FILE: README.md ===\n"
        "# Project Title"
    )

    def generate_files(task_id, user_msg, workspace_dir, attempt):
        """Ask the model for a file map; if the output is unusable, re-ask with the parse error instead of
        shipping garbage downstream. Raises ValueError once MAX_PARSE_RETRIES is exhausted."""
        msg = user_msg
        for n in range(1, MAX_PARSE_RETRIES + 1):
            raw_output = query_ollama(model, system_prompt, msg)
            try:
                return sanitize_files(parse_files(raw_output), workspace_dir)
            except ValueError as e:
                raw_path = workspace_dir / f".raw_attempt{attempt}_{n}.txt"
                raw_path.write_text(raw_output, encoding="utf-8")
                print(f"[FORGE] Unusable model output ({n}/{MAX_PARSE_RETRIES}): {e}. Raw saved to {raw_path.name}")
                emit(task_id, "forge", "parse_retry", attempt=attempt, n=n, of=MAX_PARSE_RETRIES, error=str(e).splitlines()[0])
                msg = (
                    f"{user_msg}\n\nYour previous reply was rejected: {e}\n"
                    "Reply again with ONLY '=== FILE: <path> ===' blocks (relative paths, no '..', no leading '/') "
                    "each followed by the file's full raw contents."
                )
        raise ValueError(f"model never produced a valid file map after {MAX_PARSE_RETRIES} tries; see .raw_attempt*.txt")

    def build(data):
        task_id = data["task_id"]
        prompt = data["prompt"]
        spec = data["spec"]
        attempt = data.get("attempt", 1)
        feedback = data.get("feedback", "")
        prev_files = data.get("previous_files", {})

        workspace_dir = workspace_for(task_id)
        workspace_dir.mkdir(parents=True, exist_ok=True)

        print(f"\n[FORGE] Build order for {task_id} (Attempt {attempt})...")
        emit(task_id, "forge", "start", attempt=attempt, model=model)

        if attempt == 1:
            user_msg = f"Specification:\n{spec}\n\nGenerate all project files."
        else:
            print(f"[FORGE] Applying Sentry feedback (Attempt {attempt}):\n{feedback}")
            user_msg = (
                f"Specification:\n{spec}\n\n"
                f"Previous Files:\n{render_files(prev_files)}\n\n"
                f"Sentry QA Failure Feedback & Errors:\n{feedback}\n\n"
                "Fix all issues and provide the updated complete file set in the same === FILE: path === format."
            )

        files = generate_files(task_id, user_msg, workspace_dir, attempt)

        # each attempt is a full file set: drop leftovers (stale tests, __pycache__) so Sentry only judges this attempt
        for old in workspace_dir.iterdir():
            if not old.name.startswith(".raw_attempt"):
                shutil.rmtree(old) if old.is_dir() else old.unlink()

        for rel_path, content in files.items():
            target_path = safe_join(workspace_dir, rel_path)
            target_path.parent.mkdir(parents=True, exist_ok=True)
            target_path.write_text(content, encoding="utf-8")
            print(f"  [FORGE] Wrote {rel_path} ({len(content)} bytes)")

        emit(task_id, "forge", "files", attempt=attempt, files=files, workspace_dir=str(workspace_dir))
        print(f"[FORGE] Forwarding build to Sentry (port {PORTS['sentry']})...")
        forward(
            task_id, "forge", PORTS["sentry"],
            {
                "task_id": task_id,
                "prompt": prompt,
                "spec": spec,
                "attempt": attempt,
                "workspace_dir": str(workspace_dir),
                "files": files,
            },
        )

    def handle_build(data):
        task_id = data["task_id"]
        workspace_for(task_id)  # reject a malicious task_id synchronously, with a 500 to the caller
        run_stage(task_id, "forge", lambda: build(data), data.get("attempt", 1))
        return {"status": "accepted"}

    server = NodeServer(PORTS["forge"], handle_build)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


def run_sentry():
    """Terminal 4: Sentry Node."""
    model = MODELS["sentry"]
    print("=" * 60)
    print(f"  [ADAS SENTRY] Active on port {PORTS['sentry']} (Model: {model})")
    print("=" * 60)

    def inspect(data):
        task_id = data["task_id"]
        prompt = data["prompt"]
        spec = data["spec"]
        attempt = data.get("attempt", 1)
        workspace_dir = workspace_for(task_id)  # derived locally; never trust a path sent over the wire
        files = data.get("files", {})

        print(f"\n[SENTRY] Inspecting build {task_id} (Attempt {attempt})...")
        emit(task_id, "sentry", "start", attempt=attempt, model=model)
        checks = []  # [{name, ok, detail}] shown in the dashboard

        # Phase 1: Deterministic Syntax & Test checks
        # ponytail: direct py_compile and unittest run, no heavy test harness needed
        deterministic_errors = []
        for rel_path in files.keys():
            full_path = safe_join(workspace_dir, rel_path)
            if full_path.suffix == ".py" and full_path.exists():
                try:
                    py_compile.compile(str(full_path), doraise=True)
                    checks.append({"name": f"Compile {rel_path}", "ok": True, "detail": ""})
                    print(f"  [SENTRY] Syntax check {rel_path}: PASS")
                except py_compile.PyCompileError as pe:
                    err = f"Syntax error in {rel_path}: {pe.msg}"
                    deterministic_errors.append(err)
                    checks.append({"name": f"Compile {rel_path}", "ok": False, "detail": pe.msg})
                    print(f"  [SENTRY] Syntax check {rel_path}: FAIL ({pe.msg})")

        # Tests are mandatory for Python projects: Forge's own tests are the only runnable evidence the code works
        test_files = sorted(workspace_dir.glob("**/test_*.py"))
        if not test_files and any(p.endswith(".py") for p in files):
            deterministic_errors.append("No tests found: add unittest files named test_*.py that exercise the code.")
            checks.append({"name": "Tests present", "ok": False, "detail": "No test_*.py files were written."})
            print("  [SENTRY] No test_*.py found: FAIL")

        for test_file in test_files:
            print(f"  [SENTRY] Running test suite {test_file.name}...")
            name = f"Run {test_file.relative_to(workspace_dir).as_posix()}"
            try:
                # ponytail: scrubbed env (no API keys / PYTHON* vars), no stdin, HOME inside the workspace. NOT a sandbox:
                # filesystem and network are still open. Wrap in bubblewrap/docker if prompts are untrusted.
                res = subprocess.run(
                    [sys.executable, "-E", "-s", "-m", "unittest", test_file.name],
                    cwd=test_file.parent,
                    env={"PATH": os.environ.get("PATH", ""), "HOME": str(test_file.parent), "LANG": "C.UTF-8"},
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
            except subprocess.TimeoutExpired:
                deterministic_errors.append(f"Test timeout in {test_file.name}: exceeded 15s (infinite loop?)")
                checks.append({"name": name, "ok": False, "detail": "Timed out after 15s."})
                print(f"  [SENTRY] Test {test_file.name}: TIMEOUT")
                continue
            if res.returncode != 0:
                err = f"Test failure in {test_file.name}:\n{res.stderr or res.stdout}"
                deterministic_errors.append(err)
                checks.append({"name": name, "ok": False, "detail": (res.stderr or res.stdout)[-3000:]})
                print(f"  [SENTRY] Test {test_file.name}: FAIL")
            else:
                checks.append({"name": name, "ok": True, "detail": (res.stderr or res.stdout)[-3000:]})
                print(f"  [SENTRY] Test {test_file.name}: PASS")

        # Phase 2: LLM QA Review against Architect Spec
        system_prompt = (
            "You are the Sentry node in ADAS. You evaluate whether the generated code fulfills "
            "the Architect's specification and is free from defects or omissions.\n"
            "Output your decision in the following exact format:\n"
            "VERDICT: APPROVED or REJECTED\n"
            "SCORE: 1-10\n"
            "CRITIQUE: <Summary of evaluation>\n"
            "CORRECTIONS: <Bullet points of required fixes if rejected>"
        )
        user_msg = (
            f"Architect Specification:\n{spec}\n\n"
            f"Generated Files:\n{render_files(files)}\n\n"
            f"Automated Check Errors:\n{chr(10).join(deterministic_errors) if deterministic_errors else 'None'}"
        )

        emit(task_id, "sentry", "checks", attempt=attempt, checks=checks)
        qa_review = query_ollama(model, system_prompt, user_msg)
        is_model_approved = parse_verdict(qa_review)
        passed = (len(deterministic_errors) == 0) and is_model_approved
        emit(task_id, "sentry", "review", attempt=attempt, text=qa_review, approved=is_model_approved, passed=passed)

        # one report for both Forge's next attempt and Nexus, so a FAILED status always shows why
        details = ""
        if deterministic_errors:
            details += "Automated Verification Errors:\n" + "\n".join(deterministic_errors) + "\n\n"
        details += f"QA Review Feedback:\n{qa_review}"

        if not passed and attempt < MAX_RETRIES:
            print(f"[SENTRY] Verdict: REJECTED (Attempt {attempt}/{MAX_RETRIES}). Routing back to Forge...")
            forward(
                task_id, "sentry", PORTS["forge"],
                {
                    "task_id": task_id,
                    "prompt": prompt,
                    "spec": spec,
                    "attempt": attempt + 1,
                    "feedback": details,
                    "previous_files": files,
                },
            )
        else:
            final_status = "APPROVED" if passed else "FAILED_MAX_RETRIES"
            print(f"[SENTRY] Final Verdict: {final_status}! Notifying Nexus...")
            forward(
                task_id, "sentry", PORTS["nexus"],
                {
                    "action": "complete",
                    "task_id": task_id,
                    "status": final_status,
                    "workspace_dir": str(workspace_dir),
                    "attempt": attempt,
                    "report": details,
                },
            )

    def handle_inspection(data):
        task_id = data["task_id"]
        workspace_for(task_id)
        run_stage(task_id, "sentry", lambda: inspect(data), data.get("attempt", 1))
        return {"status": "accepted"}

    server = NodeServer(PORTS["sentry"], handle_inspection)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


def main():
    roles = {
        "nexus": run_nexus,
        "architect": run_architect,
        "forge": run_forge,
        "sentry": run_sentry,
    }
    target = sys.argv[1].lower() if len(sys.argv) > 1 else ""
    if target not in roles:
        print(f"Usage: {sys.argv[0]} [nexus|architect|forge|sentry]")
        sys.exit(1)
    roles[target]()


if __name__ == "__main__":
    main()
