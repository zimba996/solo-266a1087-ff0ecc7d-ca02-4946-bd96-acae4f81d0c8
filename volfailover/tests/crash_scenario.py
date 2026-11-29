"""双块更新的进程级演练：真实服务被强杀后重启，整组要么全有要么全无。

仅用标准库；需要 Flask（通过 FLASK_DEPS 或已安装）。启动一个真实的
gunicorn/flask 子进程，写入一个受控的“中断现场”（意图日志已落盘、
只应用了第一块），然后 SIGKILL 服务进程并重新启动，验证：

* 重启后两个块都读取到新版（整组重做）；
* 已确认的新版重启后仍可读；
* 正常的双块更新与单块冲突驳回在真实 HTTP 下也成立。

用法：
    FLASK_DEPS=/tmp/flaskdeps python3 -I tests/crash_scenario.py
"""

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

_here = os.path.dirname(os.path.abspath(__file__))
_root = os.path.dirname(_here)
for p in (os.environ.get("FLASK_DEPS"), _root):
    if p and p not in sys.path:
        sys.path.insert(0, p)

BLOCK_A = "vol1.dir"
BLOCK_B = "vol1.bitmap"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def call(base, method, path, body=None, query=None):
    url = base + path
    if query:
        url += "?" + "&".join(f"{k}={urllib.parse.quote(v)}" for k, v in query.items())
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode())


def start_server(data_dir: str, port: int, ttl: float = 60) -> subprocess.Popen:
    env = dict(os.environ)
    env.update({
        "VOL_DATA_DIR": data_dir,
        "LEASE_TTL_SECONDS": str(ttl),
        "PYTHONPATH": os.pathsep.join(
            p for p in (env.get("PYTHONPATH"), _root,
                        os.environ.get("FLASK_DEPS")) if p
        ),
    })
    proc = subprocess.Popen(
        [sys.executable, "-c",
         "from wsgi import app; app.run(host='127.0.0.1', port=%d, threaded=True)"
         % port],
        cwd=_root, env=env,
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )
    base = f"http://127.0.0.1:{port}"
    deadline = time.time() + 20
    while time.time() < deadline:
        try:
            code, _ = call(base, "GET", "/healthz")
            if code == 200:
                return proc
        except Exception:  # noqa: BLE001
            time.sleep(0.15)
    proc.kill()
    raise RuntimeError("服务未能在时限内启动：" + proc.stderr.read().decode())


def stop_server(proc: subprocess.Popen, hard: bool = False) -> None:
    if proc.poll() is not None:
        return
    proc.send_signal(signal.SIGKILL if hard else signal.SIGTERM)
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def main():
    data_dir = tempfile.mkdtemp(prefix="vol-crash-")
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    proc = None
    try:
        proc = start_server(data_dir, port)
        print("1) 服务启动，申请租约并写入两个已有块的 v1")
        code, r = call(base, "POST", "/api/lease/acquire", {"host_id": "host-a"})
        assert code == 201, (code, r)
        token = r["lease"]["token"]
        for block, content in ((BLOCK_A, "dir-v1"), (BLOCK_B, "bitmap-v1")):
            code, r = call(base, "POST", "/api/writes/prepare",
                           {"host_id": "host-a", "lease_token": token,
                            "block_id": block, "data": content})
            assert code == 201, (code, r)
            code, r = call(
                base, "POST",
                f"/api/writes/{r['transaction']['transaction_id']}/commit",
                {"host_id": "host-a"})
            assert code == 201, (code, r)

        code, snap = call(base, "GET", "/api/blocks/read-snapshot",
                          query={"block_ids": f"{BLOCK_A},{BLOCK_B}"})
        assert code == 200, (code, snap)
        assert [b["data"] for b in snap["blocks"]] == ["dir-v1", "bitmap-v1"]

        print("2) 正常双块更新：两块同时生效")
        blocks = [
            {"block_id": BLOCK_A, "expected_version": 1, "data": "dir-v2"},
            {"block_id": BLOCK_B, "expected_version": 1, "data": "bitmap-v2"},
        ]
        code, r = call(base, "POST", "/api/writes/prepare-group",
                       {"host_id": "host-a", "lease_token": token,
                        "blocks": blocks, "snapshot_id": snap["snapshot_id"]})
        assert code == 201, (code, r)
        code, r = call(
            base, "POST",
            f"/api/writes/{r['transaction']['transaction_id']}/commit",
            {"host_id": "host-a"})
        assert code == 201, (code, r)
        code, snap = call(base, "GET", "/api/blocks/read-snapshot",
                          query={"block_ids": f"{BLOCK_A},{BLOCK_B}"})
        assert [b["data"] for b in snap["blocks"]] == ["dir-v2", "bitmap-v2"]

        print("3) 单块提交改写其中一块后，双块提交被整组驳回")
        code, r = call(base, "POST", "/api/writes/prepare",
                       {"host_id": "host-a", "lease_token": token,
                        "block_id": BLOCK_B, "data": "bitmap-single"})
        code, _ = call(base, "POST",
                       f"/api/writes/{r['transaction']['transaction_id']}/commit",
                       {"host_id": "host-a"})
        assert code == 201
        blocks = [
            {"block_id": BLOCK_A, "expected_version": 2, "data": "dir-v3"},
            {"block_id": BLOCK_B, "expected_version": 2, "data": "bitmap-v3"},
        ]
        code, r = call(base, "POST", "/api/writes/prepare-group",
                       {"host_id": "host-a", "lease_token": token,
                        "blocks": blocks})
        assert code == 201, (code, r)
        code, r = call(
            base, "POST",
            f"/api/writes/{r['transaction']['transaction_id']}/commit",
            {"host_id": "host-a"})
        assert code == 409, (code, r)
        assert [c["block_id"] for c in r["details"]["conflict_blocks"]] == [BLOCK_B]
        code, snap = call(base, "GET", "/api/blocks/read-snapshot",
                          query={"block_ids": f"{BLOCK_A},{BLOCK_B}"})
        assert [b["data"] for b in snap["blocks"]] == ["dir-v2", "bitmap-single"]

        print("4) SIGKILL 服务进程（模拟写入途中服务退出）")
        stop_server(proc, hard=True)
        proc = None

        print("5) 服务停止时注入中断现场：意图日志已落盘，只应用了第一块")
        sys.path.insert(0, _root)
        from app.storage import BlockStore
        store = BlockStore(data_dir)
        group_id = "grp-crash-e2e"
        writes = [(BLOCK_A, 3, b"dir-v3"), (BLOCK_B, 3, b"bitmap-v3")]
        ops = []
        for index, (block_id, version, data) in enumerate(writes):
            stage = f"{group_id}-{index}.bin"
            store._write_bytes_sync(os.path.join(store.staging_dir, stage), data)
            ops.append({
                "index": index, "block_id": block_id, "version": version,
                "size": len(data), "stage": stage,
                "final": f"v{version:06d}",
                "meta": {"block_id": block_id, "version": version,
                         "size": len(data), "lease_token": token,
                         "host_id": "host-a", "transaction_id": "txg-crash-e2e",
                         "committed_at": time.time(), "group_id": group_id,
                         "group_size": 2},
            })
        store._write_json_atomic(
            os.path.join(store.journal_dir, f"{group_id}.json"),
            {"group_id": group_id, "transaction_id": "txg-crash-e2e",
             "host_id": "host-a", "lease_token": token,
             "created_at": time.time(), "group_size": 2, "ops": ops})
        store._apply_op_locked(ops[0], {"group_id": group_id, "ops": ops})
        del store

        print("6) 重新启动服务：重启恢复补齐整组，两块都读到新版")
        proc = start_server(data_dir, port)
        code, snap = call(base, "GET", "/api/blocks/read-snapshot",
                          query={"block_ids": f"{BLOCK_A},{BLOCK_B}"})
        assert code == 200, (code, snap)
        assert [b["data"] for b in snap["blocks"]] == ["dir-v3", "bitmap-v3"], snap
        assert [b["version"]["version"] for b in snap["blocks"]] == [3, 3]
        code, state = call(base, "GET", "/api/state")
        assert state["pending_group_intents"] == 0
        assert any(e["kind"] == "group-recovered" for e in state["events"])

        print("7) 重启后两块新版仍可读，且旧卷可继续读写")
        code, r = call(base, "POST", "/api/lease/acquire", {"host_id": "host-b"})
        assert code == 201, (code, r)
        new_token = r["lease"]["token"]
        code, r = call(base, "POST", "/api/writes/prepare",
                       {"host_id": "host-b", "lease_token": new_token,
                        "block_id": BLOCK_A, "data": "after-restart"})
        assert code == 201, (code, r)
        code, r = call(
            base, "POST",
            f"/api/writes/{r['transaction']['transaction_id']}/commit",
            {"host_id": "host-b"})
        assert code == 201, (code, r)
        code, snap = call(base, "GET", "/api/blocks/read-snapshot",
                          query={"block_ids": f"{BLOCK_A},{BLOCK_B}"})
        assert snap["blocks"][0]["data"] == "after-restart"
        assert snap["blocks"][1]["data"] == "bitmap-v3"

        print("\n进程级双块演练全部断言通过 ✅")
    finally:
        if proc is not None:
            stop_server(proc, hard=True)
        shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
