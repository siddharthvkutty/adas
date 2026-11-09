#!/usr/bin/env python3
"""Run self-check validation of ADAS core utilities and IPC pipeline."""

import json
import os
import shutil
import tempfile
import threading
from pathlib import Path

import adas


def test_parse_files():
    raw = "Sure!\n=== FILE: a.py ===\nx = {'k': \"v\\n\"}\nprint(x)\n=== FILE: sub/b.md ===\n```md\n# T\n```\n"
    got = adas.parse_files(raw)
    assert got == {"a.py": "x = {'k': \"v\\n\"}\nprint(x)\n", "sub/b.md": "# T\n"}, got
    assert adas.parse_files("```\n=== FILE: a.py ===\nx = 1\n```") == {"a.py": "x = 1\n"}
    assert adas.parse_files(adas.render_files(got)) == got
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
    for ok in ["VERDICT: APPROVED\nSCORE: 9", "**VERDICT:** APPROVED", "verdict - approved", "## Verdict: **Approved**"]:
        assert adas.parse_verdict(ok), ok
    for bad in ["VERDICT: REJECTED", "**VERDICT:** REJECTED\nCORRECTIONS: not approved", "no verdict here", ""]:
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


def _run_pipeline(llm_script, label):
    """Start real architect/forge/sentry nodes plus a stub Nexus; the LLM is replaced by llm_script(model, user)."""
    import time

    base = Path(tempfile.mkdtemp())
    saved = (dict(adas.PORTS), adas.WORKSPACE_BASE, adas.query_ollama, adas.MAX_RETRIES)
    adas.PORTS.update(nexus=8911, architect=8912, forge=8913, sentry=8914)
    adas.WORKSPACE_BASE = base
    adas.query_ollama = lambda model, system, user: llm_script(model, user)
    adas.MAX_RETRIES = 3
    done, finished, events = {}, threading.Event(), []

    def nexus(data):
        if data.get("action") == "event":
            events.append((data["stage"], data["kind"], data["data"]))
        else:
            done.update(data)
            finished.set()

    servers = [adas.NodeServer(adas.PORTS["nexus"], nexus)]

    def start(fn, name):
        # run_<node>() blocks on serve_forever; capture its server so the test can shut it down
        orig = adas.NodeServer
        made = []
        adas.NodeServer = lambda port, h: made.append(orig(port, h)) or made[-1]
        threading.Thread(target=fn, daemon=True).start()
        while not made:
            time.sleep(0.01)
        adas.NodeServer = orig
        servers.append(made[0])

    for s_ in servers:
        threading.Thread(target=s_.serve_forever, daemon=True).start()
    start(adas.run_architect, "architect")
    start(adas.run_forge, "forge")
    start(adas.run_sentry, "sentry")
    try:
        adas.post_json(adas.PORTS["architect"], {"task_id": "t1", "prompt": "do it"}, timeout=10)
        assert finished.wait(30), f"{label}: pipeline hung and Nexus was never notified"
        return {**done, "events": list(events)}, base
    finally:
        for s_ in servers:
            s_.shutdown()
        adas.PORTS.update(saved[0])
        adas.WORKSPACE_BASE, adas.query_ollama, adas.MAX_RETRIES = saved[1:]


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
        return "VERDICT: REJECTED" if calls["sentry"] == 1 else "VERDICT: APPROVED\nSCORE: 9"

    res, base = _run_pipeline(llm, "retry")
    try:
        assert res["status"] == "APPROVED" and res["attempt"] == 2, res
        assert calls == {"forge": 2, "sentry": 2}, calls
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
            return blocks({"a.py": "x = 1\n"})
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
    submitted = []
    post, get = adas.make_nexus_handlers(store, lambda p: submitted.append(p) or store.create(p)["id"])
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
        print("[PASS] test_dashboard_api_and_origin_guard")
    finally:
        server.shutdown()
        adas.WORKSPACE_BASE = saved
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
    test_check_response()
    test_task_store_persists_and_reloads()
    test_dashboard_api_and_origin_guard()
    print("All ADAS checks passed!")


if __name__ == "__main__":
    main()
