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
MAX_SPEC_FILES = int(os.getenv("MAX_SPEC_FILES", 5))  # file budget the Architect is told to stay within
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


class Cancelled(Exception):
    """The task was cancelled (or deleted, or timed out) in Nexus; the stage stops quietly."""


def run_stage(task_id, stage, fn, attempt=0, workspace_dir=""):
    def worker():
        try:
            fn()
        except Cancelled:
            print(f"[{stage.upper()}] Task {task_id} was cancelled; stopping.")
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


def _tell_nexus(data):
    """POST a status message to Nexus; True if Nexus says the task is no longer active. Failures to reach Nexus
    are ignored (telemetry must not break a build), so an unreachable Nexus never cancels anything."""
    try:
        return bool(post_json(PORTS["nexus"], data, timeout=5).get("cancelled"))
    except Exception:
        return False


def emit(task_id, stage, kind, **data):
    """Tell Nexus what a node is doing, for the dashboard. Also the cancel checkpoint: raises Cancelled if the user
    cancelled the task, so every emit() between steps stops a cancelled build before its next expensive step."""
    if _tell_nexus({"action": "event", "task_id": task_id, "stage": stage, "kind": kind, "data": data}):
        raise Cancelled()


def progress(task_id, stage, tail, tokens):
    """Stream the model's partial output to the dashboard. True if the task was cancelled."""
    return _tell_nexus({"action": "progress", "task_id": task_id, "stage": stage, "tail": tail, "tokens": tokens})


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
    """Validate a model-produced file map: {relative path: text, or None for a deletion}. Returns it with normalised paths."""
    if not isinstance(files, dict) or not files:
        raise ValueError("expected a non-empty mapping of file paths to file contents")
    clean = {}
    for rel, content in files.items():
        target = safe_join(workspace_dir, rel)
        if content is not None and not isinstance(content, str):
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


_resolved = {}  # preferred name -> (time, installed name); avoids asking Ollama for its model list on every query


def resolve_model(preferred):
    """The installed model to use for `preferred`: exact name, `name:latest` for an untagged name, else the first
    installed model so nodes still run before every model is pulled. Returns `preferred` itself if Ollama is unreachable."""
    hit = _resolved.get(preferred)
    if hit and time.time() - hit[0] < 30:
        return hit[1]
    available = get_installed_models()
    if not available:
        return preferred  # not cached: Ollama may just be starting
    chosen = next((m for m in available if m == preferred), None)
    if not chosen and ":" not in preferred:
        chosen = next((m for m in available if m == preferred + ":latest" or m.startswith(preferred + ":")), None)
    if not chosen:
        chosen = available[0]
        print(f"[ADAS] Model '{preferred}' is not installed; using '{chosen}' instead.")
    _resolved[preferred] = (time.time(), chosen)
    return chosen


def model_info(preferred):
    """For events: the model that will really run, plus the configured one when it is a fallback."""
    used = resolve_model(preferred)
    return {"model": used, **({"wanted": preferred} if used != preferred else {})}


def strip_think(text):
    # reasoning models (deepseek-r1) prefix replies with <think>...</think>; an unclosed block means the reply was cut off
    return re.sub(r"<think>.*?(?:</think>|\Z)", "", text, flags=re.DOTALL).strip()


def parse_verdict(review):
    # tolerate markdown the model adds around the label, e.g. "**VERDICT:** APPROVED". An echoed template
    # ("APPROVED or REJECTED") is not a verdict, and conflicting verdicts are a rejection.
    found = re.findall(r"VERDICT\W*(APPROVED|REJECTED)\b(?!\W*(?:or\b)?\W*REJECTED)", review, re.IGNORECASE)
    return bool(found) and all(v.upper() == "APPROVED" for v in found)


def check_response(res):
    """Ollama fails silently when the prompt overflows num_ctx (it truncates) or the reply hits num_predict; make both loud."""
    used = res.get("prompt_eval_count", 0)
    # ponytail: 64-token slack is a guess at Ollama's truncation margin; tune if it false-alarms
    if used >= NUM_CTX - 64:
        raise RuntimeError(f"prompt used {used} of the {NUM_CTX}-token context, so Ollama likely truncated it. Raise NUM_CTX.")
    if res.get("done_reason") == "length":
        raise RuntimeError(f"reply was cut off at the {NUM_PREDICT}-token cap. Raise NUM_PREDICT.")


PROGRESS_EVERY = 1.0  # seconds between live-output updates to the dashboard


def live_tail(thinking, text):
    """The end of the partial reply for the live panel. Older Ollama versions put reasoning in the text inside <think>
    tags, newer ones send it separately; show both the same way, keeping the open tag that tells the page it is thinking."""
    shown = (f"<think>\n{thinking}" + (f"\n</think>\n{text}" if text else "")) if thinking else text
    tail = shown[-3900:]
    if shown.rfind("<think>") > shown.rfind("</think>") and "<think>" not in tail:
        tail = "<think>\n" + tail
    return tail


def query_ollama(model, system_prompt, user_prompt, task_id=None, stage=None):
    """Ask the model and return its answer. With a task_id, the reply is streamed so the dashboard can show it live,
    and the stream is dropped (which makes Ollama stop generating) if the task gets cancelled."""
    active_model = resolve_model(model)
    payload = {
        "model": active_model,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
        "stream": True,
        # ponytail: evict model immediately after use; pipeline is sequential so only one model needs RAM at a time
        "keep_alive": 0,
        "options": {"num_ctx": NUM_CTX, "num_predict": NUM_PREDICT},
    }
    req = urllib.request.Request(
        f"{OLLAMA_HOST}/api/chat",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    parts, thoughts, final, tokens, last = [], [], {}, 0, 0.0
    with urllib.request.urlopen(req, timeout=600) as resp:  # timeout is per read, so a long generation is fine
        for line in resp:
            chunk = json.loads(line)
            if "error" in chunk:
                raise RuntimeError(f"Ollama: {chunk['error']}")
            msg = chunk.get("message", {})
            parts.append(msg.get("content") or "")
            thoughts.append(msg.get("thinking") or "")  # shown live, never part of the answer
            tokens += 1  # Ollama streams roughly one token per chunk
            if chunk.get("done"):
                final = chunk
            if task_id and time.time() - last >= PROGRESS_EVERY:
                last = time.time()
                if progress(task_id, stage, live_tail("".join(thoughts), "".join(parts)), tokens):
                    raise Cancelled()  # leaving the with-block closes the connection, so Ollama stops
    text = "".join(parts)
    check_response(final)
    answer = strip_think(text)
    if not answer:
        raise RuntimeError(
            f"{active_model} returned no answer (used its {NUM_PREDICT}-token budget while reasoning?). "
            "Raise NUM_PREDICT or NUM_CTX."
        )
    return answer


# --- Helpers ---
FILE_MARKER = re.compile(r"^=== (FILE|DELETE): (.+?) ===[ \t]*$", re.MULTILINE)


def parse_files(raw_text):
    """Parse '=== FILE: path ===' blocks into {path: contents}; '=== DELETE: path ===' maps the path to None.
    Raw code needs no JSON escaping, which small models get wrong."""
    lines = raw_text.strip().splitlines()
    if lines and lines[0].startswith("```") and lines[-1].strip() == "```":  # whole reply wrapped in one fence
        lines = lines[1:-1]
    parts = FILE_MARKER.split("\n".join(lines))  # [preamble, kind, path, body, kind, path, body, ...]
    files = {}
    for kind, path, body in zip(parts[1::3], parts[2::3], parts[3::3]):
        body = body.strip("\n").splitlines()
        if len(body) >= 2 and body[0].startswith("```") and body[-1].strip() == "```":  # fence around one file
            body = body[1:-1]
        files[path.strip()] = "\n".join(body) + "\n" if kind == "FILE" else None
    if not files:
        raise ValueError(f"no '=== FILE: <path> ===' blocks found in model output:\n{raw_text[:300]}...")
    return files


def render_files(files):
    return "\n".join(f"=== FILE: {p} ===\n{c.rstrip(chr(10))}" for p, c in files.items())


# --- Node Implementations ---

# Runs one test module with the given import roots first on sys.path (argv: module, root, root, ...)
TEST_RUNNER = "import sys, unittest; sys.path[:0] = sys.argv[2:]; unittest.main(module=sys.argv[1], argv=['unittest'])"


def import_roots(test_file, workspace_dir):
    """The test's folder and every parent up to the task folder. Generated projects nest code and tests
    (app/src/test_x.py doing `from src.x import y` or `from app.src.x import y`), so any of these can be the import root."""
    roots, d = [], test_file.parent
    while True:
        roots.append(str(d))
        if d == workspace_dir or d == d.parent:
            return roots
        d = d.parent


ACTIVE = ("QUEUED", "RUNNING")
UI_FILE = Path(__file__).with_name("ui") / "index.html"
MAX_PROMPT = 4000


class TaskStore:
    """Task history behind the dashboard: held in memory, mirrored to WORKSPACE_BASE/<task_id>.json on every change.
    The file sits beside the task directory, not inside it, because Forge wipes that directory on each attempt."""

    def __init__(self):
        self.lock = threading.RLock()
        self.tasks = {}
        self.live = {}  # task_id -> the model's latest partial output; memory only, it is meaningless after a restart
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

    def create(self, prompt, spec=""):
        with self.lock:
            tid = f"task_{int(time.time() * 1000)}"
            while tid in self.tasks:
                time.sleep(0.001)
                tid = f"task_{int(time.time() * 1000)}"
            t = {
                "id": tid, "prompt": prompt, "created": time.time(), "status": "QUEUED", "stage": "", "attempt": 0,
                "max_attempts": MAX_RETRIES, "workspace_dir": "", "report": "", "events": [], "spec": spec,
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
        """Record a node's milestone. Returns True when the sender should stop: the task is unknown, deleted,
        cancelled or otherwise finished (a finished task is frozen, so late events from orphaned nodes are dropped)."""
        with self.lock:
            t = self.tasks.get(tid)
            if not t or t["status"] not in ACTIVE:
                return True
            self.live.pop(tid, None)
            t["events"].append({"t": time.time(), **data, "stage": stage, "kind": kind})
            t["stage"] = stage
            if isinstance(data.get("attempt"), int):
                t["attempt"] = data["attempt"]
            if data.get("workspace_dir"):
                t["workspace_dir"] = data["workspace_dir"]
            self._save(t)
            return False

    def progress(self, tid, stage, tail, tokens):
        """Latest partial model output for the live panel. Returns True when the sender should stop."""
        with self.lock:
            t = self.tasks.get(tid)
            if not t or t["status"] not in ACTIVE:
                return True
            self.live[tid] = {"stage": stage, "tail": str(tail)[-4000:], "tokens": tokens, "t": time.time()}
            return False

    def spec_of(self, tid):
        with self.lock:
            t = self.tasks.get(tid)
            return next((e["spec"] for e in (t["events"] if t else []) if e["stage"] == "architect" and e["kind"] == "spec"), "")

    def finish(self, tid, status, report="", attempt=None, workspace_dir=""):
        with self.lock:
            t = self.tasks.get(tid)
            if not t or t["status"] not in ACTIVE:
                return False  # unknown, or already ended (for example a late verdict after a timeout)
            self.live.pop(tid, None)
            t.update(status=status, report=report, ended=time.time())
            if attempt:
                t["attempt"] = attempt
            if workspace_dir:
                t["workspace_dir"] = workspace_dir
            t["events"].append({"t": time.time(), "stage": "nexus", "kind": "complete", "status": status})
            self._save(t)
            return True

    def delete(self, tid):
        """Forget a task. The generated files stay on disk. A running task cannot be deleted."""
        with self.lock:
            t = self.tasks.get(tid)
            if not t or t["status"] == "RUNNING":
                return False
            del self.tasks[tid]
            self.live.pop(tid, None)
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
            return t and {**t, "events": t["events"][after:], "total": len(t["events"]), "live": self.live.get(tid)}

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
            return {"status": "received", "cancelled": store.event(data["task_id"], data["stage"], data["kind"], data.get("data") or {})}
        elif action == "progress":
            return {"cancelled": store.progress(data["task_id"], data["stage"], data.get("tail", ""), data.get("tokens", 0))}
        elif action == "cancel":
            return {"cancelled": store.finish(str(data.get("task_id")), "CANCELLED", "Cancelled from the dashboard.")}
        elif action == "complete":
            store.finish(data["task_id"], data["status"], data.get("report", ""), data.get("attempt"), data.get("workspace_dir", ""))
        elif action == "submit":
            prompt = str(data.get("prompt", "")).strip()
            if not 0 < len(prompt) <= MAX_PROMPT:
                raise ValueError(f"describe the project in 1 to {MAX_PROMPT} characters")
            spec = ""
            if data.get("from_task"):  # rebuild from an earlier build's specification, skipping the Architect
                spec = store.spec_of(str(data["from_task"]))
                if not spec:
                    raise ValueError("that build has no specification to reuse")
            return {"task_id": submit(prompt, spec)}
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


def start_nexus(store):
    """Start the Nexus server and the worker that runs queued tasks one at a time. Returns (server, submit)."""
    jobs = queue.Queue()

    def submit(prompt, spec=""):
        tid = store.create(prompt, spec)["id"]
        jobs.put(tid)
        return tid

    def run_job(tid):
        t = store.get(tid, after=10**9)
        if not t or t["status"] != "QUEUED":
            return  # cancelled or deleted while waiting
        store.start(tid)
        if t.get("spec"):  # rebuilt from an earlier specification: go straight to Forge
            store.event(tid, "architect", "spec", {"spec": t["spec"], "reused": True})
            stage, payload = "forge", {"task_id": tid, "prompt": t["prompt"], "spec": t["spec"], "attempt": 1}
        else:
            stage, payload = "architect", {"task_id": tid, "prompt": t["prompt"]}
        print(f"[NEXUS] Dispatched {tid} to {stage.capitalize()} (port {PORTS[stage]})...")
        try:
            # the node acks immediately and keeps working in the background
            post_json(PORTS[stage], payload, timeout=30)
        except Exception as e:
            store.finish(tid, f"ERROR_{stage.upper()}", f"Could not reach {stage.capitalize()}: {e}")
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
    return server, submit


def run_nexus():
    """Terminal 1: Nexus Node. Serves the web dashboard, keeps task history and runs queued tasks one at a time."""
    store = TaskStore()
    server, submit = start_nexus(store)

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
        emit(task_id, "architect", "start", **model_info(model))

        system_prompt = (
            "You are the Architect node in the Autonomous Distributed Agentic Scaffolding (ADAS) system. "
            "Your job is to turn a project goal into a short, unambiguous blueprint for a small local coding model.\n"
            "Design the SMALLEST solution that satisfies the request:\n"
            f"- At most {MAX_SPEC_FILES} files in total, all in ONE flat folder: no packages, no src/ directories. "
            "Tests go in test_*.py files beside the code and import modules by plain name, for example `from calculator import add`.\n"
            "- Python standard library only, and nothing the request does not ask for (no logging, config files, "
            "CLI frameworks or extra layers).\n"
            "- Keep the whole blueprint under 300 words.\n"
            "Specify:\n"
            "1. The files, with exact names\n"
            "2. Each file's responsibility and its public functions or classes\n"
            "3. The acceptance criteria, and the unittest cases that check them."
        )
        spec = query_ollama(model, system_prompt, f"User Request: {user_prompt}", task_id, "architect")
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
        "You are the Forge node in ADAS. Implement the specification exactly, and meet anything in the original request "
        "that it misses: the files it lists, in a flat layout, "
        "using only the Python standard library, plus unittest tests in files named test_*.py. Output ONLY file blocks. Each block is a line '=== FILE: relative/path ===' "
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
            raw_output = query_ollama(model, system_prompt, msg, task_id, "forge")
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
        emit(task_id, "forge", "start", attempt=attempt, **model_info(model))

        if attempt == 1:
            user_msg = f"Original request:\n{prompt}\n\nSpecification:\n{spec}\n\nGenerate all project files."
            prev_files = {}
        else:
            prev_files = sanitize_files(prev_files, workspace_dir) if prev_files else {}
            print(f"[FORGE] Applying Sentry feedback (Attempt {attempt}):\n{feedback}")
            user_msg = (
                f"Original request:\n{prompt}\n\n"
                f"Specification:\n{spec}\n\n"
                f"Previous Files:\n{render_files(prev_files)}\n\n"
                f"Sentry QA Failure Feedback & Errors:\n{feedback}\n\n"
                "Fix the issues. Reply with ONLY the files you change, each as a full === FILE: path === block. "
                "Files you do not mention are kept exactly as they are. To delete a file, write a line "
                "'=== DELETE: path ===' with nothing after it."
            )

        patch = generate_files(task_id, user_msg, workspace_dir, attempt)
        files = {p: c for p, c in {**prev_files, **patch}.items() if c is not None}  # a None in the patch deletes the file
        if not files:
            raise ValueError("the reply left the project with no files")
        changed = [p for p in files if prev_files.get(p) != files[p]] if prev_files else []

        # each attempt is a full file set: drop leftovers (stale tests, __pycache__) so Sentry only judges this attempt
        for old in workspace_dir.iterdir():
            if not old.name.startswith(".raw_attempt"):
                shutil.rmtree(old) if old.is_dir() else old.unlink()

        for rel_path, content in files.items():
            target_path = safe_join(workspace_dir, rel_path)
            target_path.parent.mkdir(parents=True, exist_ok=True)
            target_path.write_text(content, encoding="utf-8")
            print(f"  [FORGE] Wrote {rel_path} ({len(content)} bytes)")

        emit(task_id, "forge", "files", attempt=attempt, files=files, changed=changed, workspace_dir=str(workspace_dir))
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
        emit(task_id, "sentry", "start", attempt=attempt, **model_info(model))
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
                    [sys.executable, "-E", "-s", "-c", TEST_RUNNER, test_file.stem, *import_roots(test_file, workspace_dir)],
                    cwd=test_file.parent,
                    env={"PATH": os.environ.get("PATH", ""), "HOME": str(test_file.parent), "LANG": "C.UTF-8"},
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    encoding="utf-8",
                    errors="replace",  # tests may print any bytes; that must not crash Sentry
                    timeout=15,
                )
            except subprocess.TimeoutExpired:
                deterministic_errors.append(f"Test timeout in {test_file.name}: exceeded 15s (infinite loop?)")
                checks.append({"name": name, "ok": False, "detail": "Timed out after 15s."})
                print(f"  [SENTRY] Test {test_file.name}: TIMEOUT")
                continue
            output = (res.stderr or res.stdout)[-3000:]  # the end holds the traceback; more would flood Forge's context
            passed_tests = res.returncode == 0
            if passed_tests and not re.search(r"^Ran [1-9]\d* tests? in ", res.stderr, re.MULTILINE):
                # exit code 0 alone proves nothing: the file may have exited on import, and Python < 3.12 returns 0 for no tests
                passed_tests = False
                output = f"No tests ran: the file has no unittest cases or exited early.\n{output}"
            if not passed_tests:
                deterministic_errors.append(f"Test failure in {test_file.name}:\n{output}")
                checks.append({"name": name, "ok": False, "detail": output})
                print(f"  [SENTRY] Test {test_file.name}: FAIL")
            else:
                checks.append({"name": name, "ok": True, "detail": output})
                print(f"  [SENTRY] Test {test_file.name}: PASS")

        # Phase 2: LLM QA Review against Architect Spec
        system_prompt = (
            "You are the Sentry node in ADAS. You evaluate whether the generated code fulfills "
            "the user's original request and the Architect's specification, and is free from defects or omissions.\n"
            "Output your decision in the following exact format:\n"
            "VERDICT: APPROVED or REJECTED\n"
            "SCORE: 1-10\n"
            "CRITIQUE: <Summary of evaluation>\n"
            "CORRECTIONS: <Bullet points of required fixes if rejected>"
        )
        user_msg = (
            f"Original request:\n{prompt}\n\n"
            f"Architect Specification:\n{spec}\n\n"
            f"Generated Files:\n{render_files(files)}\n\n"
            "Automated checks: all compiled and all tests passed."
        )

        emit(task_id, "sentry", "checks", attempt=attempt, checks=checks)
        if deterministic_errors:
            # the build is rejected whatever the model says, and a reasoning model can burn minutes (or crash on its
            # token cap) producing a verdict nobody needs. Forge gets the real errors instead.
            qa_review = "Review skipped: the automated checks failed, so the build is rejected without asking the review model."
        else:
            qa_review = query_ollama(model, system_prompt, user_msg, task_id, "sentry")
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
