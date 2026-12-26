#!/usr/bin/env python3
"""Run self-check validation of ADAS core utilities and IPC pipeline."""

import contextlib
import json
import os
import shutil
import tempfile
import threading
import time
from pathlib import Path

import adas


def test_parse_files():
    raw = "Sure!\n=== FILE: a.py ===\nx = {'k': \"v\\n\"}\nprint(x)\n=== FILE: sub/b.md ===\n```md\n# T\n```\n"
    got = adas.parse_files(raw)
    assert got == {"a.py": "x = {'k': \"v\\n\"}\nprint(x)\n", "sub/b.md": "# T\n"}, got
    assert adas.parse_files("```\n=== FILE: a.py ===\nx = 1\n```") == {"a.py": "x = 1\n"}
    assert adas.parse_files(adas.render_files(got)) == got
    assert adas.parse_files("=== FILE: a.py ===\nx = 1\n=== DELETE: old.py ===\n") == {"a.py": "x = 1\n", "old.py": None}
    for bad in ["", "just prose", '{"a.py": "x"}']:
        try:
            adas.parse_files(bad)
        except ValueError:
            continue
        raise AssertionError(f"{bad!r} should have been rejected")
    print("[PASS] test_parse_files")


def test_strip_think():
    assert adas.strip_think("<think>hmm\nVERDICT: APPROVED</think>\nVERDICT: REJECTED") == "VERDICT: REJECTED"
    assert adas.strip_think("plain answer") == "plain answer"
    assert adas.strip_think("<think>cut off mid-thought VERDICT: APPROVED") == ""
    print("[PASS] test_strip_think")


def test_parse_verdict():
    for ok in ["VERDICT: APPROVED\nSCORE: 9", "**VERDICT:** APPROVED", "verdict - approved", "## Verdict: **Approved**",
               "VERDICT: APPROVED or REJECTED\nVERDICT: APPROVED"]:
        assert adas.parse_verdict(ok), ok
    for bad in ["VERDICT: REJECTED", "**VERDICT:** REJECTED\nCORRECTIONS: not approved", "no verdict here", "",
                "VERDICT: APPROVED or REJECTED\nSCORE: 1-10", "VERDICT: APPROVED/REJECTED", "Verdict: approved in part.\nVERDICT: REJECTED"]:
        assert not adas.parse_verdict(bad), bad
    print("[PASS] test_parse_verdict")


def test_resolve_model():
    # Fallback to whatever is installed or preferred
    res = adas.resolve_model("nonexistent_future_model:99b")
    assert isinstance(res, str) and len(res) > 0
    print(f"[PASS] test_resolve_model (Resolved to '{res}')")


def test_http_node_ipc():
    test_port = 8899
    received = []

    def mock_handler(data):
        received.append(data)
        return {"result": "ok", "ack": data.get("msg")}

    server = adas.NodeServer(test_port, mock_handler)
    th = threading.Thread(target=server.serve_forever, daemon=True)
    th.start()

    resp = adas.post_json(test_port, {"msg": "hello adas"})
    assert resp["result"] == "ok"
    assert resp["ack"] == "hello adas"
    assert len(received) == 1
    server.shutdown()
    print("[PASS] test_http_node_ipc")


def test_sentry_syntax_verification():
    temp_dir = Path(tempfile.mkdtemp())
    try:
        good_file = temp_dir / "good.py"
        good_file.write_text("def hello(): return 'world'\n", encoding="utf-8")

        bad_file = temp_dir / "bad.py"
        bad_file.write_text("def bad_syntax(: return 0\n", encoding="utf-8")

        # good file compile
        import py_compile

        py_compile.compile(str(good_file), doraise=True)

        # bad file compile must raise
        failed = False
        try:
            py_compile.compile(str(bad_file), doraise=True)
        except py_compile.PyCompileError:
            failed = True
        assert failed, "bad.py should have failed syntax compilation"
        print("[PASS] test_sentry_syntax_verification")
    finally:
        shutil.rmtree(temp_dir)


def test_path_safety():
    base = Path(tempfile.mkdtemp())
    try:
        assert adas.safe_join(base, "src/a.py") == (base / "src/a.py").resolve()
        for bad in ["../evil.py", "/etc/passwd", "a/../../evil", "", ".", 5, None]:
            try:
                adas.safe_join(base, bad)
            except ValueError:
                continue
            raise AssertionError(f"{bad!r} should have been rejected")
        assert adas.sanitize_files({"./x/../y.py": "1"}, base) == {"y.py": "1"}
        for bad in [{"../e.py": "x"}, {"a.py": {"nested": 1}}, ["a.py"], {}]:
            try:
                adas.sanitize_files(bad, base)
            except ValueError:
                continue
            raise AssertionError(f"{bad!r} should have been rejected")
        print("[PASS] test_path_safety")
    finally:
        shutil.rmtree(base)


def blocks(files):
    return adas.render_files(files)


def good_tests(mod="main", fn="f"):
    return f"import unittest\nfrom {mod} import {fn}\n\nclass T(unittest.TestCase):\n    def test_it(self):\n        self.assertEqual({fn}(), 1)\n"


@contextlib.contextmanager
def _nodes(llm_script):
    """Real architect/forge/sentry nodes on test ports with the LLM replaced by llm_script(model, user).
    Yields (base, servers): the workspace and a list the caller appends its own Nexus server to for shutdown."""
    base = Path(tempfile.mkdtemp())
    saved = (dict(adas.PORTS), adas.WORKSPACE_BASE, adas.query_ollama, adas.MAX_RETRIES)
    adas.PORTS.update(nexus=8911, architect=8912, forge=8913, sentry=8914)
    adas.WORKSPACE_BASE = base
    adas.query_ollama = lambda model, system, user, *a, **kw: llm_script(model, user)
    adas.MAX_RETRIES = 3
    servers = []
    for fn in (adas.run_architect, adas.run_forge, adas.run_sentry):
        # run_<node>() blocks on serve_forever; capture its server so the test can shut it down
        orig, made = adas.NodeServer, []
        adas.NodeServer = lambda port, h, made=made, orig=orig: made.append(orig(port, h)) or made[-1]
        threading.Thread(target=fn, daemon=True).start()
        while not made:
            time.sleep(0.01)
        adas.NodeServer = orig
        servers.append(made[0])
    try:
        yield base, servers
    finally:
        for s_ in servers:
            s_.shutdown()
        adas.PORTS.update(saved[0])
        adas.WORKSPACE_BASE, adas.query_ollama, adas.MAX_RETRIES = saved[1:]
        shutil.rmtree(base, ignore_errors=True)


def _run_pipeline(llm_script, label):
    """Run one task through the nodes with a stub Nexus that records events. Returns (result, workspace);
    the workspace is kept for the caller to inspect and delete."""
    done, finished, events = {}, threading.Event(), []

    def nexus(data):
        if data.get("action") == "event":
            events.append((data["stage"], data["kind"], data["data"]))
        elif data.get("action") == "complete":
            done.update(data)
            finished.set()

    with _nodes(llm_script) as (base, servers):
        keep = Path(tempfile.mkdtemp())  # survives _nodes cleanup so callers can look at the files
        adas.WORKSPACE_BASE = keep
        stub = adas.NodeServer(adas.PORTS["nexus"], nexus)
        servers.append(stub)
        threading.Thread(target=stub.serve_forever, daemon=True).start()
        adas.post_json(adas.PORTS["architect"], {"task_id": "t1", "prompt": "do it"}, timeout=10)
        assert finished.wait(30), f"{label}: pipeline hung and Nexus was never notified"
        return {**done, "events": list(events)}, keep


def test_pipeline_reject_then_retry_then_approve():
    calls = {"forge": 0, "sentry": 0}

    def llm(model, user):
        if model == adas.MODELS["architect"]:
            return "spec"
        if model == adas.MODELS["forge"]:
            calls["forge"] += 1
            code = "def f(:\n" if calls["forge"] == 1 else "def f(): return 1\n"
            return blocks({"main.py": code, "test_main.py": good_tests()})
        calls["sentry"] += 1
        return "VERDICT: APPROVED\nSCORE: 9"

    res, base = _run_pipeline(llm, "retry")
    try:
        assert res["status"] == "APPROVED" and res["attempt"] == 2, res
        assert calls == {"forge": 2, "sentry": 1}, calls  # attempt 1 failed its checks, so the review model was not asked
        kinds = [(st, k) for st, k, _ in res["events"]]
        assert kinds[:2] == [("architect", "start"), ("architect", "spec")], kinds
        assert kinds.count(("forge", "files")) == 2 and kinds.count(("sentry", "review")) == 2, kinds
        reviews = [d for st, k, d in res["events"] if k == "review"]
        assert [r["passed"] for r in reviews] == [False, True]
        first_checks = [d for st, k, d in res["events"] if k == "checks"][0]["checks"]
        assert any(not c["ok"] for c in first_checks)
        print("[PASS] test_pipeline_reject_then_retry_then_approve")
    finally:
        shutil.rmtree(base)


def test_pipeline_unparseable_output_is_retried_not_written_raw():
    forge_calls = []

    def llm(model, user):
        if model == adas.MODELS["architect"]:
            return "spec"
        if model == adas.MODELS["forge"]:
            forge_calls.append(user)
            if len(forge_calls) == 1:
                return "sorry, here is some prose with no files"
            if len(forge_calls) == 2:
                return blocks({"../escape.py": "boom"})
            return blocks({"ok.py": "def f(): return 1\n", "test_ok.py": good_tests("ok")})
        return "VERDICT: APPROVED"

    res, base = _run_pipeline(llm, "parse")
    try:
        assert res["status"] == "APPROVED", res
        assert len(forge_calls) == 3 and "rejected" in forge_calls[2]
        ws = base / "t1"
        assert not (ws / "output.txt").exists() and not (base / "escape.py").exists()
        assert (ws / "ok.py").exists()
        print("[PASS] test_pipeline_unparseable_output_is_retried_not_written_raw")
    finally:
        shutil.rmtree(base)


def test_pipeline_gives_up_cleanly_and_reports_crashes():
    def always_prose(model, user):
        return "spec" if model == adas.MODELS["architect"] else "no json here"

    res, base = _run_pipeline(always_prose, "giveup")
    try:
        assert res["status"] == "ERROR_FORGE" and "valid file map" in res["report"], res
        assert not (base / "t1" / "output.txt").exists()
    finally:
        shutil.rmtree(base)

    def sentry_crashes(model, user):
        if model == adas.MODELS["architect"]:
            return "spec"
        if model == adas.MODELS["forge"]:
            return blocks({"a.py": "def f(): return 1\n", "test_a.py": good_tests("a")})
        raise TimeoutError("ollama timed out")

    res, base = _run_pipeline(sentry_crashes, "crash")
    try:
        assert res["status"] == "ERROR_SENTRY" and "timed out" in res["report"], res
        print("[PASS] test_pipeline_gives_up_cleanly_and_reports_crashes")
    finally:
        shutil.rmtree(base)


def test_pipeline_stale_files_from_old_attempt_are_removed():
    forge_calls = []

    def llm(model, user):
        if model == adas.MODELS["architect"]:
            return "spec"
        if model == adas.MODELS["forge"]:
            forge_calls.append(1)
            files = {"main.py": "def f(): return 1\n", "test_main.py": good_tests()}
            if len(forge_calls) == 1:
                files["test_old.py"] = "import unittest\nclass T(unittest.TestCase):\n    def test_x(self):\n        self.fail('stale')\n"
                return blocks(files)
            return "=== DELETE: test_old.py ===\n"  # the retry is a patch: it only has to say what goes
        return "VERDICT: APPROVED"

    res, base = _run_pipeline(llm, "stale")
    try:
        assert res["status"] == "APPROVED" and res["attempt"] == 2, res
        assert not (base / "t1" / "test_old.py").exists()
        print("[PASS] test_pipeline_stale_files_from_old_attempt_are_removed")
    finally:
        shutil.rmtree(base)


def test_pipeline_requires_tests_and_isolates_env():
    def no_tests(model, user):
        if model == adas.MODELS["architect"]:
            return "spec"
        return blocks({"main.py": "def f(): return 1\n"}) if model == adas.MODELS["forge"] else "VERDICT: APPROVED"

    res, base = _run_pipeline(no_tests, "notests")
    try:
        assert res["status"] == "FAILED_MAX_RETRIES" and "No tests found" in res["report"], res
    finally:
        shutil.rmtree(base)

    os.environ["ADAS_SECRET"] = "hunter2"

    def env_check(model, user):
        if model == adas.MODELS["architect"]:
            return "spec"
        test = "import os, unittest\nclass T(unittest.TestCase):\n    def test_env(self):\n        self.assertNotIn('ADAS_SECRET', os.environ)\n"
        return blocks({"main.py": "x = 1\n", "test_env.py": test}) if model == adas.MODELS["forge"] else "VERDICT: APPROVED"

    res, base = _run_pipeline(env_check, "env")
    try:
        assert res["status"] == "APPROVED", res
        print("[PASS] test_pipeline_requires_tests_and_isolates_env")
    finally:
        os.environ.pop("ADAS_SECRET")
        shutil.rmtree(base)


def test_pipeline_runs_tests_of_nested_projects():
    # layout seen from a real run: project folder > src, tests importing `src.x` or `proj.src.x`
    files = {
        "proj/src/core.py": "def f(): return 1\n",
        "proj/src/test_core.py": good_tests("src.core"),
        "proj/src/test_core_abs.py": good_tests("proj.src.core"),
        "proj/main.py": "from src.core import f\n",
    }

    def llm(model, user):
        if model == adas.MODELS["architect"]:
            return "spec"
        return blocks(files) if model == adas.MODELS["forge"] else "VERDICT: APPROVED"

    res, base = _run_pipeline(llm, "nested")
    try:
        assert res["status"] == "APPROVED" and res["attempt"] == 1, res
        print("[PASS] test_pipeline_runs_tests_of_nested_projects")
    finally:
        shutil.rmtree(base)


def test_pipeline_test_output_and_original_request():
    head = "import os, sys, unittest\n"
    case = "class T(unittest.TestCase):\n    def test_a(self):\n        "
    bad_tests = {
        "exits early": (head + "os._exit(0)\n", "No tests ran"),
        "noisy binary output": (head + case + "sys.stderr.buffer.write(b'\\xff' * 200000); self.fail('boom')\n", "boom"),
    }
    for label, (test, expected) in bad_tests.items():
        prompts = []

        def llm(model, user):
            if model == adas.MODELS["architect"]:
                return "spec"
            prompts.append((model, user))
            if model != adas.MODELS["forge"]:
                return "VERDICT: APPROVED"
            return blocks({"main.py": "def f(): return 1\n", "test_main.py": test if len(prompts) == 1 else good_tests()})

        res, base = _run_pipeline(llm, label)
        try:
            assert res["status"] == "APPROVED" and res["attempt"] == 2, (label, res)
            assert expected in prompts[1][1] and len(prompts[1][1]) < 6000, (label, len(prompts[1][1]))
            assert [m for m, _ in prompts] == [adas.MODELS["forge"]] * 2 + [adas.MODELS["sentry"]]
            assert all("Original request:\ndo it" in u for _, u in prompts), "Forge and Sentry must see the user's own words"
        finally:
            shutil.rmtree(base)
    print("[PASS] test_pipeline_test_output_and_original_request")


def test_check_response():
    adas.check_response({"prompt_eval_count": 500, "done_reason": "stop"})
    adas.check_response({})  # fields absent: no opinion
    for bad, word in [({"prompt_eval_count": adas.NUM_CTX}, "NUM_CTX"), ({"done_reason": "length"}, "NUM_PREDICT")]:
        try:
            adas.check_response(bad)
        except RuntimeError as e:
            assert word in str(e)
            continue
        raise AssertionError(f"{bad} should have raised")
    print("[PASS] test_check_response")


def test_task_store_persists_and_reloads():
    base = Path(tempfile.mkdtemp())
    saved = adas.WORKSPACE_BASE
    adas.WORKSPACE_BASE = base
    try:
        st = adas.TaskStore()
        a, b = st.create("first")["id"], st.create("second")["id"]
        assert a != b
        st.start(a)
        st.event(a, "forge", "files", {"attempt": 2, "files": {"x.py": "1"}, "workspace_dir": "/w"})
        t = st.get(a, after=0)
        assert t["status"] == "RUNNING" and t["attempt"] == 2 and t["workspace_dir"] == "/w" and t["total"] == 1
        assert st.get(a, after=1)["events"] == []
        st.event("task_nope", "forge", "x", {})  # unknown task: ignored
        assert not st.delete(a), "a running task must not be deletable"
        st.finish(a, "APPROVED", "ok")
        st.finish(a, "TIMEOUT", "late")  # a late verdict must not overwrite the result
        assert st.get(a)["status"] == "APPROVED"
        assert [x["id"] for x in st.summaries()] == [b, a] and "events" not in st.summaries()[0]

        (base / "task_999.json").write_text("{not json")
        st2 = adas.TaskStore()  # restart: b was still queued
        assert st2.get(b)["status"] == "INTERRUPTED" and st2.get(a)["status"] == "APPROVED"
        assert st2.delete(b) and not (base / f"{b}.json").exists() and st2.get(b) is None
        print("[PASS] test_task_store_persists_and_reloads")
    finally:
        adas.WORKSPACE_BASE = saved
        shutil.rmtree(base)


def test_dashboard_api_and_origin_guard():
    import http.client

    base = Path(tempfile.mkdtemp())
    saved = adas.WORKSPACE_BASE
    adas.WORKSPACE_BASE = base
    store = adas.TaskStore()
    submitted, specs = [], []
    post, get = adas.make_nexus_handlers(store, lambda p, spec="": submitted.append(p) or specs.append(spec) or store.create(p, spec)["id"])
    server = adas.NodeServer(8921, post, get)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def call(method, path, body=None, headers=None):
        c = http.client.HTTPConnection("127.0.0.1", 8921, timeout=5)
        h = {"Content-Type": "application/json", **(headers or {})}
        c.request(method, path, json.dumps(body) if body is not None else None, h)
        r = c.getresponse()
        return r.status, r.read()

    try:
        code, page = call("GET", "/")
        assert code == 200 and b"<html" in page.lower(), code
        code, out = call("POST", "/", {"action": "submit", "prompt": "make a stack"})
        tid = json.loads(out)["task_id"]
        assert code == 200 and submitted == ["make a stack"]
        assert call("POST", "/", {"action": "submit", "prompt": "  "})[0] == 400
        assert [t["id"] for t in json.loads(call("GET", "/api/tasks")[1])] == [tid]
        assert json.loads(call("GET", f"/api/tasks/{tid}?after=0")[1])["prompt"] == "make a stack"
        assert call("GET", "/api/tasks/task_1")[0] == 404 and call("GET", "/api/tasks/../etc")[0] == 404

        # other websites must not be able to drive the nodes through the browser
        assert call("POST", "/", {"action": "submit", "prompt": "x"}, {"Content-Type": "text/plain"})[0] == 403
        assert call("POST", "/", {"action": "submit", "prompt": "x"}, {"Origin": "http://evil.example"})[0] == 403
        assert call("POST", "/", {"action": "submit", "prompt": "x"}, {"Host": "evil.example:8921"})[0] == 403
        assert call("GET", "/api/tasks", headers={"Host": "evil.example"})[0] == 403
        assert call("POST", "/", {"action": "submit", "prompt": "ok"}, {"Origin": "http://127.0.0.1:8921"})[0] == 200
        assert submitted == ["make a stack", "ok"], submitted

        # rebuild from an earlier specification, and cancel
        store.event(tid, "architect", "spec", {"spec": "THE SPEC"})
        assert call("POST", "/", {"action": "submit", "prompt": "again", "from_task": tid})[0] == 200 and specs[-1] == "THE SPEC"
        assert call("POST", "/", {"action": "submit", "prompt": "again", "from_task": "task_1"})[0] == 400
        assert json.loads(call("POST", "/", {"action": "cancel", "task_id": tid})[1]) == {"cancelled": True}
        assert store.get(tid)["status"] == "CANCELLED"
        assert json.loads(call("POST", "/", {"action": "progress", "task_id": tid, "stage": "forge"})[1]) == {"cancelled": True}
        print("[PASS] test_dashboard_api_and_origin_guard")
    finally:
        server.shutdown()
        adas.WORKSPACE_BASE = saved
        shutil.rmtree(base)


def test_resolve_model_matching_and_cache():
    installed, calls = ["llama3:8b", "qwen2.5:0.5b", "mistral:latest"], []
    saved = adas.get_installed_models
    adas.get_installed_models = lambda: calls.append(1) or list(installed)
    adas._resolved.clear()
    try:
        assert adas.resolve_model("qwen2.5:7b") == "llama3:8b"  # falls back to the first model, never guesses by prefix
        assert adas.resolve_model("mistral") == "mistral:latest"
        assert adas.resolve_model("llama3:8b") == "llama3:8b"
        n = len(calls)
        adas.resolve_model("mistral")
        assert len(calls) == n, "resolved names should be cached"
        assert adas.model_info("llama3:8b") == {"model": "llama3:8b"}
        assert adas.model_info("qwen2.5:7b") == {"model": "llama3:8b", "wanted": "qwen2.5:7b"}
        installed.clear()
        adas._resolved.clear()
        assert adas.resolve_model("x:1") == "x:1"  # Ollama unreachable: use the name as given
        installed.append("x:1")
        assert adas.resolve_model("x:1") == "x:1" and len(calls) > n, "an unreachable Ollama must not be cached"
        print("[PASS] test_resolve_model_matching_and_cache")
    finally:
        adas.get_installed_models = saved
        adas._resolved.clear()


def test_query_ollama_streams_progress_and_cancels():
    import http.server

    disconnected = threading.Event()
    chunks = ["<think>hmm</think>", "VERDICT: ", "APPROVED"]

    class FakeOllama(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # /api/tags
            body = json.dumps({"models": [{"name": "fake:1b"}]}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):  # /api/chat, streamed as one JSON object per line
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(200)
            self.end_headers()
            try:
                for c in chunks:
                    msg = {"content": "", c[0]: c[1]} if isinstance(c, tuple) else {"content": c}
                    self.wfile.write(json.dumps({"message": msg, "done": False}).encode() + b"\n")
                    self.wfile.flush()
                    time.sleep(0.05)
                self.wfile.write(json.dumps({"message": {"content": ""}, "done": True, "done_reason": "stop", "prompt_eval_count": 10}).encode() + b"\n")
            except (BrokenPipeError, ConnectionResetError):
                disconnected.set()

        def log_message(self, *a):
            pass

    posts, cancel = [], [False]

    def nexus(data):
        posts.append(data)
        return {"cancelled": cancel[0]}

    ollama = http.server.ThreadingHTTPServer(("127.0.0.1", 8951), FakeOllama)
    stub = adas.NodeServer(8952, nexus)
    for srv in (ollama, stub):
        threading.Thread(target=srv.serve_forever, daemon=True).start()
    saved = (adas.OLLAMA_HOST, adas.PROGRESS_EVERY, adas.PORTS["nexus"])
    adas.OLLAMA_HOST, adas.PROGRESS_EVERY, adas.PORTS["nexus"] = "http://127.0.0.1:8951", 0, 8952
    adas._resolved.clear()
    try:
        assert adas.query_ollama("fake:1b", "sys", "user", "t1", "sentry") == "VERDICT: APPROVED"
        assert len(posts) >= 3 and posts[-1]["tail"].endswith("APPROVED") and posts[-1]["action"] == "progress", posts

        assert adas.live_tail("", "code") == "code"
        assert adas.live_tail("idea", "") == "<think>\nidea"
        assert adas.live_tail("idea", "answer") == "<think>\nidea\n</think>\nanswer"
        for long in (adas.live_tail("x" * 9000, ""), adas.live_tail("", "<think>" + "x" * 9000)):
            assert long.startswith("<think>") and len(long) <= 4000

        posts.clear()
        chunks[:] = [("thinking", "pondering"), "VERDICT: APPROVED"]  # newer Ollama: reasoning in its own field
        assert adas.query_ollama("fake:1b", "sys", "user", "t1", "sentry") == "VERDICT: APPROVED"
        assert any(p["tail"] == "<think>\npondering" for p in posts), posts

        chunks[:] = ["x"] * 200  # a long reply that the user cancels after the first progress update
        cancel[0] = True
        try:
            adas.query_ollama("fake:1b", "sys", "user", "t1", "forge")
        except adas.Cancelled:
            pass
        else:
            raise AssertionError("a cancelled task must stop the stream")
        assert disconnected.wait(5), "the connection to Ollama should be dropped so generation stops"
        print("[PASS] test_query_ollama_streams_progress_and_cancels")
    finally:
        adas.OLLAMA_HOST, adas.PROGRESS_EVERY, adas.PORTS["nexus"] = saved
        adas._resolved.clear()
        ollama.shutdown()
        stub.shutdown()


def test_store_live_output_cancel_and_spec_reuse():
    base = Path(tempfile.mkdtemp())
    saved = adas.WORKSPACE_BASE
    adas.WORKSPACE_BASE = base
    try:
        st = adas.TaskStore()
        tid = st.create("p", spec="S")["id"]
        assert st.get(tid)["spec"] == "S"
        st.start(tid)
        assert st.progress(tid, "forge", "abc", 3) is False
        assert st.get(tid)["live"] == {**st.live[tid]} and st.get(tid)["live"]["tail"] == "abc"
        assert st.event(tid, "architect", "spec", {"spec": "THE SPEC"}) is False and st.get(tid)["live"] is None  # next milestone clears it
        assert st.spec_of(tid) == "THE SPEC" and st.spec_of("task_nope") == ""

        st.progress(tid, "forge", "more", 4)
        assert st.finish(tid, "CANCELLED", "Cancelled from the dashboard.") is True
        n = len(st.get(tid)["events"])
        assert st.event(tid, "forge", "files", {}) is True and st.progress(tid, "forge", "x", 1) is True  # orphaned nodes are told to stop
        assert st.finish(tid, "APPROVED") is False and len(st.get(tid)["events"]) == n and st.get(tid)["status"] == "CANCELLED"
        assert st.get(tid)["live"] is None
        assert st.event("task_nope", "forge", "x", {}) is True
        print("[PASS] test_store_live_output_cancel_and_spec_reuse")
    finally:
        adas.WORKSPACE_BASE = saved
        shutil.rmtree(base)


def test_cancel_stops_a_running_build():
    gate, seen = threading.Event(), []

    def llm(model, user):
        if model == adas.MODELS["architect"]:
            return "spec"
        if model == adas.MODELS["forge"]:
            seen.append("forge")
            gate.wait(10)  # the user cancels while Forge is "generating"
            return blocks({"main.py": "def f(): return 1\n", "test_main.py": good_tests()})
        seen.append("sentry")
        return "VERDICT: APPROVED"

    with _nodes(llm) as (base, servers):
        store = adas.TaskStore()
        server, submit = adas.start_nexus(store)
        servers.append(server)
        tid = submit("make f")
        for _ in range(100):
            if "forge" in seen:
                break
            time.sleep(0.1)
        assert "forge" in seen
        assert adas.post_json(adas.PORTS["nexus"], {"action": "cancel", "task_id": tid}) == {"cancelled": True}
        assert store.get(tid)["status"] == "CANCELLED"
        gate.set()
        time.sleep(1.0)  # give Forge the chance to carry on wrongly
        t = store.get(tid)
        assert t["status"] == "CANCELLED" and "sentry" not in seen, (t["status"], seen)
        assert not any(e["stage"] == "sentry" for e in t["events"])
        print("[PASS] test_cancel_stops_a_running_build")


def test_rebuild_from_spec_skips_architect():
    seen = []

    def llm(model, user):
        seen.append((model, user))
        if model == adas.MODELS["architect"]:
            raise AssertionError("the Architect must not run when a specification is reused")
        if model == adas.MODELS["forge"]:
            return blocks({"main.py": "def f(): return 1\n", "test_main.py": good_tests()})
        return "VERDICT: APPROVED"

    with _nodes(llm) as (base, servers):
        store = adas.TaskStore()
        server, submit = adas.start_nexus(store)
        servers.append(server)
        tid = submit("make f", "REUSED SPEC")
        assert store.wait(tid, 30)
        t = store.get(tid)
        assert t["status"] == "APPROVED", t
        assert not any(m == adas.MODELS["architect"] for m, _ in seen)
        assert "REUSED SPEC" in next(u for m, u in seen if m == adas.MODELS["forge"])
        assert t["events"][0]["stage"] == "architect" and t["events"][0]["reused"] is True
        print("[PASS] test_rebuild_from_spec_skips_architect")


def test_retry_only_rewrites_files_the_model_names():
    calls = []

    def llm(model, user):
        if model == adas.MODELS["architect"]:
            return "spec"
        if model == adas.MODELS["forge"]:
            calls.append(user)
            if len(calls) == 1:
                return blocks({"main.py": "def f(:\n", "test_main.py": good_tests()})
            return blocks({"main.py": "def f(): return 1\n"})  # a patch: test_main.py is not mentioned
        return "VERDICT: APPROVED"

    res, base = _run_pipeline(llm, "patch")
    try:
        assert res["status"] == "APPROVED" and res["attempt"] == 2, res
        assert "ONLY the files you change" in calls[1]
        second = [d for st, k, d in res["events"] if k == "files"][1]
        assert sorted(second["files"]) == ["main.py", "test_main.py"] and second["changed"] == ["main.py"], second
        assert (base / "t1" / "test_main.py").exists()
        print("[PASS] test_retry_only_rewrites_files_the_model_names")
    finally:
        shutil.rmtree(base)


def main():
    print("Running ADAS self-check suite...")
    test_parse_files()
    test_strip_think()
    test_parse_verdict()
    test_resolve_model()
    test_http_node_ipc()
    test_sentry_syntax_verification()
    test_path_safety()
    test_pipeline_reject_then_retry_then_approve()
    test_pipeline_unparseable_output_is_retried_not_written_raw()
    test_pipeline_gives_up_cleanly_and_reports_crashes()
    test_pipeline_stale_files_from_old_attempt_are_removed()
    test_pipeline_requires_tests_and_isolates_env()
    test_pipeline_runs_tests_of_nested_projects()
    test_pipeline_test_output_and_original_request()
    test_check_response()
    test_resolve_model_matching_and_cache()
    test_query_ollama_streams_progress_and_cancels()
    test_store_live_output_cancel_and_spec_reuse()
    test_cancel_stops_a_running_build()
    test_rebuild_from_spec_skips_architect()
    test_retry_only_rewrites_files_the_model_names()
    test_task_store_persists_and_reloads()
    test_dashboard_api_and_origin_guard()
    print("All ADAS checks passed!")


if __name__ == "__main__":
    main()
