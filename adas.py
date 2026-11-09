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
import re
import shutil
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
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

    def __init__(self, port, handler_fn):
        self.handler_fn = handler_fn
        super().__init__(("127.0.0.1", port), _RequestHandler)


class _RequestHandler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
            resp, code = self.server.handler_fn(body) or {"status": "ok"}, 200
        except Exception as e:
            traceback.print_exc()
            resp, code = {"status": "error", "error": f"{type(e).__name__}: {e}"}, 500
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(resp).encode("utf-8"))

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

def run_nexus():
    """Terminal 1: Nexus Node."""
    completed_events = {}
    results = {}

    def handle_nexus(data):
        action = data.get("action")
        task_id = data.get("task_id")
        if action == "complete":
            results[task_id] = data
            if task_id in completed_events:
                completed_events[task_id].set()
            return {"status": "received"}
        return {"status": "unknown_action"}

    server = NodeServer(PORTS["nexus"], handle_nexus)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    print("=" * 60)
    print(f"  [ADAS NEXUS] Active on http://127.0.0.1:{PORTS['nexus']}")
    print("=" * 60)

    # Health check downstream nodes
    for name, port in [("Architect", PORTS["architect"]), ("Forge", PORTS["forge"]), ("Sentry", PORTS["sentry"])]:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}", timeout=0.5):
                pass
        except urllib.error.HTTPError:
            pass  # 200/501 means port is alive
        except Exception:
            print(f"  [Notice] {name} node not detected on port {port}. Start it in its terminal.")

    while True:
        try:
            prompt = input("\n[Nexus] Enter project specification or goal (or 'quit'): ").strip()
            if not prompt or prompt.lower() in ("quit", "exit"):
                break

            task_id = f"task_{int(time.time())}"
            completed_events[task_id] = threading.Event()

            print(f"[NEXUS] Dispatched {task_id} to Architect (port {PORTS['architect']})...")
            try:
                # Architect acks immediately and keeps working in the background
                post_json(PORTS["architect"], {"task_id": task_id, "prompt": prompt}, timeout=30)
            except Exception as e:
                print(f"[NEXUS] Error connecting to Architect: {e}")
                continue

            print("[NEXUS] Pipeline running across nodes. Waiting for Sentry completion...")
            if not completed_events[task_id].wait(timeout=TASK_TIMEOUT):
                results[task_id] = {
                    "status": "TIMEOUT",
                    "report": f"No verdict from the pipeline after {TASK_TIMEOUT}s. Check the node terminals.",
                }

            res = results.get(task_id, {})
            status = res.get("status", "UNKNOWN")
            out_dir = res.get("workspace_dir", "N/A")
            attempts = res.get("attempt", 1)
            report = res.get("report", "")

            print("\n" + "=" * 60)
            print(f"  [NEXUS] Task {task_id} Final Status: {status}")
            print(f"  [NEXUS] Attempts: {attempts}")
            print(f"  [NEXUS] Location: {out_dir}")
            print(f"  [NEXUS] QA Report:\n{report}")
            print("=" * 60)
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

    def generate_files(user_msg, workspace_dir, attempt):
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

        files = generate_files(user_msg, workspace_dir, attempt)

        # each attempt is a full file set: drop leftovers (stale tests, __pycache__) so Sentry only judges this attempt
        for old in workspace_dir.iterdir():
            if not old.name.startswith(".raw_attempt"):
                shutil.rmtree(old) if old.is_dir() else old.unlink()

        for rel_path, content in files.items():
            target_path = safe_join(workspace_dir, rel_path)
            target_path.parent.mkdir(parents=True, exist_ok=True)
            target_path.write_text(content, encoding="utf-8")
            print(f"  [FORGE] Wrote {rel_path} ({len(content)} bytes)")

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

        # Phase 1: Deterministic Syntax & Test checks
        # ponytail: direct py_compile and unittest run, no heavy test harness needed
        deterministic_errors = []
        for rel_path in files.keys():
            full_path = safe_join(workspace_dir, rel_path)
            if full_path.suffix == ".py" and full_path.exists():
                try:
                    py_compile.compile(str(full_path), doraise=True)
                    print(f"  [SENTRY] Syntax check {rel_path}: PASS")
                except py_compile.PyCompileError as pe:
                    err = f"Syntax error in {rel_path}: {pe.msg}"
                    deterministic_errors.append(err)
                    print(f"  [SENTRY] Syntax check {rel_path}: FAIL ({pe.msg})")

        # Tests are mandatory for Python projects: Forge's own tests are the only runnable evidence the code works
        test_files = sorted(workspace_dir.glob("**/test_*.py"))
        if not test_files and any(p.endswith(".py") for p in files):
            deterministic_errors.append("No tests found: add unittest files named test_*.py that exercise the code.")
            print("  [SENTRY] No test_*.py found: FAIL")

        for test_file in test_files:
            print(f"  [SENTRY] Running test suite {test_file.name}...")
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
                print(f"  [SENTRY] Test {test_file.name}: TIMEOUT")
                continue
            if res.returncode != 0:
                err = f"Test failure in {test_file.name}:\n{res.stderr or res.stdout}"
                deterministic_errors.append(err)
                print(f"  [SENTRY] Test {test_file.name}: FAIL")
            else:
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

        qa_review = query_ollama(model, system_prompt, user_msg)
        is_model_approved = parse_verdict(qa_review)
        passed = (len(deterministic_errors) == 0) and is_model_approved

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
