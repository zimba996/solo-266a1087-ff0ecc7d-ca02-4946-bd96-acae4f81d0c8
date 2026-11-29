"""HTTP API 端到端测试（需要 Flask；用 Flask test client，无需监听端口）。

运行方式（Flask 装在独立目录时）：

    FLASK_DEPS=/tmp/flaskdeps python3 -I tests/test_http_api.py

普通环境直接：

    python -m unittest tests.test_http_api -v
"""

import os
import sys
import tempfile
import unittest

_here = os.path.dirname(os.path.abspath(__file__))
_root = os.path.dirname(_here)
for p in (os.environ.get("FLASK_DEPS"), _root):
    if p and p not in sys.path:
        sys.path.insert(0, p)

from app import ApiError, create_app  # noqa: E402


class FakeClock:
    def __init__(self):
        self.now = 1_000_000.0

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class HttpApiTestBase(unittest.TestCase):
    ttl = 20.0

    def setUp(self):
        self.clock = FakeClock()
        self.tmp = tempfile.mkdtemp(prefix="vol-http-")
        self.app = create_app(
            data_dir=self.tmp, ttl_seconds=self.ttl, clock=self.clock
        )
        self.client = self.app.test_client()

    # -- 小工具 ------------------------------------------------------- #
    def acquire(self, host):
        rv = self.client.post("/api/lease/acquire", json={"host_id": host})
        self.assertEqual(rv.status_code, 201, rv.data)
        return rv.get_json()["lease"]

    def prepare(self, host, token, block="blk1", data="payload"):
        rv = self.client.post(
            "/api/writes/prepare",
            json={"host_id": host, "lease_token": token,
                  "block_id": block, "data": data},
        )
        return rv

    def read(self, block="blk1"):
        return self.client.get(f"/api/blocks/{block}/read")


class LeaseApiTests(HttpApiTestBase):
    def test_acquire_conflict_and_renew(self):
        a = self.acquire("host-a")
        rv = self.client.post("/api/lease/acquire", json={"host_id": "host-b"})
        self.assertEqual(rv.status_code, 409)

        rv = self.client.post(
            "/api/lease/renew",
            json={"host_id": "host-a", "lease_token": a["token"]},
        )
        self.assertEqual(rv.status_code, 200)
        self.assertEqual(rv.get_json()["lease"]["token"], a["token"])

        # 伪造/过期来源的 token 被拒
        rv = self.client.post(
            "/api/lease/renew",
            json={"host_id": "host-b", "lease_token": a["token"]},
        )
        self.assertEqual(rv.status_code, 409)

    def test_takeover_after_expiry_issues_new_epoch(self):
        a = self.acquire("host-a")
        self.clock.advance(self.ttl + 0.5)
        b = self.acquire("host-b")
        self.assertEqual(b["epoch"], a["epoch"] + 1)
        self.assertNotEqual(b["token"], a["token"])
        # 旧 token 立即失效
        rv = self.client.post(
            "/api/lease/renew",
            json={"host_id": "host-a", "lease_token": a["token"]},
        )
        self.assertEqual(rv.status_code, 409)


class TwoPhaseWriteApiTests(HttpApiTestBase):
    def test_full_happy_path_and_real_file_content(self):
        lease = self.acquire("host-a")
        rv = self.prepare("host-a", lease["token"], data="hello-volume")
        self.assertEqual(rv.status_code, 201, rv.data)
        tx = rv.get_json()["transaction"]
        self.assertEqual(tx["state"], "accepted")

        # 未提交时读不到
        self.assertEqual(self.read().status_code, 404)

        # 暂停 -> 提交被拒
        rv = self.client.post(
            f"/api/writes/{tx['transaction_id']}/pause",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 200)
        rv = self.client.post(
            f"/api/writes/{tx['transaction_id']}/commit",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 409)

        # 继续 -> 提交成功
        rv = self.client.post(
            f"/api/writes/{tx['transaction_id']}/resume",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 200)
        rv = self.client.post(
            f"/api/writes/{tx['transaction_id']}/commit",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 201, rv.data)
        self.assertEqual(rv.get_json()["version"]["version"], 1)

        # 实际落盘内容正确
        rv = self.read()
        self.assertEqual(rv.status_code, 200)
        body = rv.get_json()
        self.assertEqual(body["data"], "hello-volume")
        self.assertEqual(body["version"]["host_id"], "host-a")
        on_disk = os.path.join(self.tmp, "blocks", "blk1", "v000001")
        self.assertTrue(os.path.isfile(on_disk))
        with open(on_disk, "rb") as fh:
            self.assertEqual(fh.read(), b"hello-volume")

    def test_prepare_requires_valid_lease(self):
        self.acquire("host-a")
        rv = self.prepare("host-b", "lease-e000001-bogus")
        self.assertEqual(rv.status_code, 409)
        rv = self.client.post(
            "/api/writes/prepare",
            json={"host_id": "host-a", "block_id": "b", "data": "x"},
        )
        self.assertEqual(rv.status_code, 400)  # 缺 token

    def test_block_id_validation(self):
        lease = self.acquire("host-a")
        rv = self.prepare("host-a", lease["token"], block="../etc/passwd")
        self.assertEqual(rv.status_code, 400)


class FailoverFencingApiTests(HttpApiTestBase):
    """核心演练：故障迁移 + 暂停写 + 栅栏。"""

    def test_paused_write_fenced_after_failover(self):
        # 1) 原主机领租、受理写入、提交前暂停
        lease_a = self.acquire("host-a")
        rv = self.prepare("host-a", lease_a["token"], data="stale-content")
        self.assertEqual(rv.status_code, 201)
        tx = rv.get_json()["transaction"]
        rv = self.client.post(
            f"/api/writes/{tx['transaction_id']}/pause",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 200)

        # 2) 租约到期，接班主机立刻能领租（即便旧写入还暂停着）
        self.clock.advance(self.ttl + 0.5)
        lease_b = self.acquire("host-b")
        self.assertEqual(lease_b["host_id"], "host-b")

        # 3) 接班主机对同一个卷实际写入并提交
        rv = self.prepare("host-b", lease_b["token"], data="takeover-content")
        self.assertEqual(rv.status_code, 201)
        tx_b = rv.get_json()["transaction"]
        rv = self.client.post(
            f"/api/writes/{tx_b['transaction_id']}/commit",
            json={"host_id": "host-b"},
        )
        self.assertEqual(rv.status_code, 201)

        # 4) 旧主机恢复暂停写入并尝试提交 —— 必须被拒且提示租约失效
        rv = self.client.post(
            f"/api/writes/{tx['transaction_id']}/resume",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 200)
        rv = self.client.post(
            f"/api/writes/{tx['transaction_id']}/commit",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 409)
        self.assertIn("租约失效", rv.get_json()["error"])
        self.assertEqual(
            rv.get_json()["details"]["bound_epoch"], lease_a["epoch"]
        )

        # 5) 数据卷未被旧写入污染
        body = self.read().get_json()
        self.assertEqual(body["data"], "takeover-content")
        # 被栅栏的事务已终结
        state = self.client.get("/api/state").get_json()
        self.assertNotIn(
            tx["transaction_id"],
            [w["transaction_id"] for w in state["pending_writes"]],
        )

    def test_same_host_new_lease_still_fences_old_paused_write(self):
        lease_a1 = self.acquire("host-a")
        rv = self.prepare("host-a", lease_a1["token"], data="old-tx")
        tx = rv.get_json()["transaction"]
        self.client.post(
            f"/api/writes/{tx['transaction_id']}/pause",
            json={"host_id": "host-a"},
        )

        self.clock.advance(self.ttl + 0.5)
        lease_a2 = self.acquire("host-a")  # 原主机自己领到新租约
        self.assertNotEqual(lease_a1["token"], lease_a2["token"])

        self.client.post(
            f"/api/writes/{tx['transaction_id']}/resume",
            json={"host_id": "host-a"},
        )
        rv = self.client.post(
            f"/api/writes/{tx['transaction_id']}/commit",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 409)
        self.assertIn("租约失效", rv.get_json()["error"])

        # 新租约上的新事务一切正常
        rv = self.prepare("host-a", lease_a2["token"], data="new-tx")
        tx2 = rv.get_json()["transaction"]
        rv = self.client.post(
            f"/api/writes/{tx2['transaction_id']}/commit",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 201)

    def test_renewal_keeps_prepared_tx_committable(self):
        # 续租不换 token：受理后续租，暂停再恢复，仍可提交
        lease = self.acquire("host-a")
        tx = self.prepare("host-a", lease["token"], data="renew-ok").get_json()[
            "transaction"
        ]
        self.client.post(
            f"/api/writes/{tx['transaction_id']}/pause",
            json={"host_id": "host-a"},
        )
        self.clock.advance(self.ttl - 1)
        rv = self.client.post(
            "/api/lease/renew",
            json={"host_id": "host-a", "lease_token": lease["token"]},
        )
        self.assertEqual(rv.status_code, 200)
        self.client.post(
            f"/api/writes/{tx['transaction_id']}/resume",
            json={"host_id": "host-a"},
        )
        rv = self.client.post(
            f"/api/writes/{tx['transaction_id']}/commit",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 201, rv.data)


class SnapshotReadApiTests(HttpApiTestBase):
    def test_read_returns_last_committed_full_content_and_versions(self):
        lease = self.acquire("host-a")
        for i, content in enumerate(["v-one", "v-two", "v-three"], start=1):
            tx = self.prepare("host-a", lease["token"], data=content).get_json()[
                "transaction"
            ]
            rv = self.client.post(
                f"/api/writes/{tx['transaction_id']}/commit",
                json={"host_id": "host-a"},
            )
            self.assertEqual(rv.status_code, 201)
        body = self.read().get_json()
        self.assertEqual(body["version"]["version"], 3)
        self.assertEqual(body["data"], "v-three")
        # 历史版本文件完整保留在卷上
        d = os.path.join(self.tmp, "blocks", "blk1")
        self.assertEqual(sorted(os.listdir(d)).count("meta.json"), 1)
        versions = [n for n in os.listdir(d) if n.startswith("v")]
        self.assertEqual(sorted(versions), ["v000001", "v000002", "v000003"])


class GroupWriteApiTests(HttpApiTestBase):
    """双块更新：同一时点读 -> 用有效租约提交，任一块冲突整组驳回。"""

    def seed(self, lease_token, block, content):
        rv = self.prepare("host-a", lease_token, block=block, data=content)
        self.assertEqual(rv.status_code, 201, rv.data)
        tx = rv.get_json()["transaction"]
        rv = self.client.post(
            f"/api/writes/{tx['transaction_id']}/commit",
            json={"host_id": "host-a"},
        )
        self.assertEqual(rv.status_code, 201, rv.data)
        return rv.get_json()["version"]

    def snapshot(self, block_a="vol1.dir", block_b="vol1.bitmap"):
        return self.client.get(
            "/api/blocks/read-snapshot",
            query_string={"block_ids": f"{block_a},{block_b}"},
        )

    def prepare_group(self, host, token, blocks, snapshot_id=None):
        body = {"host_id": host, "lease_token": token, "blocks": blocks}
        if snapshot_id:
            body["snapshot_id"] = snapshot_id
        return self.client.post("/api/writes/prepare-group", json=body)

    def commit(self, host, tx_id):
        return self.client.post(
            f"/api/writes/{tx_id}/commit", json={"host_id": host}
        )

    def test_snapshot_read_returns_both_blocks_same_point(self):
        lease = self.acquire("host-a")
        self.seed(lease["token"], "vol1.dir", "dir-v1")
        self.seed(lease["token"], "vol1.bitmap", "bitmap-v1")
        rv = self.snapshot()
        self.assertEqual(rv.status_code, 200, rv.data)
        body = rv.get_json()
        self.assertTrue(body["snapshot_id"])
        self.assertEqual([b["block_id"] for b in body["blocks"]],
                         ["vol1.dir", "vol1.bitmap"])
        self.assertEqual([b["version"]["version"] for b in body["blocks"]],
                         [1, 1])
        self.assertEqual([b["data"] for b in body["blocks"]],
                         ["dir-v1", "bitmap-v1"])

    def test_snapshot_read_rejects_missing_block_and_same_block(self):
        lease = self.acquire("host-a")
        self.seed(lease["token"], "vol1.dir", "dir-v1")
        rv = self.snapshot(block_b="vol1.nope")
        self.assertEqual(rv.status_code, 404)
        self.assertEqual(rv.get_json()["details"]["missing_blocks"],
                         ["vol1.nope"])
        rv = self.snapshot(block_b="vol1.dir")
        self.assertEqual(rv.status_code, 400)

    def test_group_commit_writes_both_blocks_together(self):
        lease = self.acquire("host-a")
        self.seed(lease["token"], "vol1.dir", "dir-v1")
        self.seed(lease["token"], "vol1.bitmap", "bitmap-v1")

        snap = self.snapshot().get_json()
        blocks = [
            {"block_id": "vol1.dir", "expected_version": 1, "data": "dir-v2"},
            {"block_id": "vol1.bitmap", "expected_version": 1,
             "data": "bitmap-v2"},
        ]
        rv = self.prepare_group("host-a", lease["token"], blocks,
                                snap["snapshot_id"])
        self.assertEqual(rv.status_code, 201, rv.data)
        tx = rv.get_json()["transaction"]
        self.assertEqual(tx["kind"], "group")
        self.assertEqual(tx["snapshot_id"], snap["snapshot_id"])

        # 未提交前两块都还是旧版
        before = self.snapshot().get_json()
        self.assertEqual([b["data"] for b in before["blocks"]],
                         ["dir-v1", "bitmap-v1"])

        rv = self.commit("host-a", tx["transaction_id"])
        self.assertEqual(rv.status_code, 201, rv.data)
        body = rv.get_json()
        self.assertEqual(body["group_id"], body["versions"][0]["group_id"])
        self.assertEqual({v["version"] for v in body["versions"]}, {2})

        after = self.snapshot().get_json()
        self.assertEqual([b["data"] for b in after["blocks"]],
                         ["dir-v2", "bitmap-v2"])
        self.assertEqual({b["version"]["version"] for b in after["blocks"]},
                         {2})
        # 同一组：group_id 相同
        self.assertEqual(
            {b["version"]["group_id"] for b in after["blocks"]},
            {body["group_id"]},
        )

    def test_single_block_change_after_read_rejects_whole_group(self):
        lease = self.acquire("host-a")
        self.seed(lease["token"], "vol1.dir", "dir-v1")
        self.seed(lease["token"], "vol1.bitmap", "bitmap-v1")

        # 读快照后，别人用单块提交改写了 bitmap（哪怕只是单块提交）
        snap = self.snapshot().get_json()
        self.seed(lease["token"], "vol1.bitmap", "bitmap-other")

        blocks = [
            {"block_id": "vol1.dir", "expected_version": 1, "data": "dir-v2"},
            {"block_id": "vol1.bitmap", "expected_version": 1,
             "data": "bitmap-v2"},
        ]
        rv = self.prepare_group("host-a", lease["token"], blocks,
                                snap["snapshot_id"])
        self.assertEqual(rv.status_code, 201)
        tx = rv.get_json()["transaction"]
        rv = self.commit("host-a", tx["transaction_id"])
        self.assertEqual(rv.status_code, 409, rv.data)
        details = rv.get_json()["details"]
        self.assertEqual(
            [c["block_id"] for c in details["conflict_blocks"]],
            ["vol1.bitmap"],
        )
        self.assertEqual(
            details["conflict_blocks"][0]["expected_version"], 1)
        self.assertEqual(details["conflict_blocks"][0]["current_version"], 2)

        # 整组驳回：dir 仍是 v1 的旧内容，本次修改均不生效
        after = self.snapshot().get_json()
        self.assertEqual([b["version"]["version"] for b in after["blocks"]],
                         [1, 2])
        self.assertEqual([b["data"] for b in after["blocks"]],
                         ["dir-v1", "bitmap-other"])
        # 被驳回的事务已终结
        state = self.client.get("/api/state").get_json()
        self.assertNotIn(tx["transaction_id"],
                         [w["transaction_id"] for w in state["pending_writes"]])

    def test_group_commit_requires_valid_lease(self):
        lease = self.acquire("host-a")
        self.seed(lease["token"], "vol1.dir", "dir-v1")
        self.seed(lease["token"], "vol1.bitmap", "bitmap-v1")
        blocks = [
            {"block_id": "vol1.dir", "expected_version": 1, "data": "x"},
            {"block_id": "vol1.bitmap", "expected_version": 1, "data": "y"},
        ]
        self.clock.advance(self.ttl + 0.5)
        rv = self.prepare_group("host-a", lease["token"], blocks)
        self.assertEqual(rv.status_code, 409)
        self.assertIn("租约失效", rv.get_json()["error"])
        after = self.snapshot().get_json()
        self.assertEqual([b["data"] for b in after["blocks"]],
                         ["dir-v1", "bitmap-v1"])

    def test_group_commit_fenced_after_takeover(self):
        lease_a = self.acquire("host-a")
        self.seed(lease_a["token"], "vol1.dir", "dir-v1")
        self.seed(lease_a["token"], "vol1.bitmap", "bitmap-v1")
        blocks = [
            {"block_id": "vol1.dir", "expected_version": 1, "data": "a-dir"},
            {"block_id": "vol1.bitmap", "expected_version": 1, "data": "a-bm"},
        ]
        rv = self.prepare_group("host-a", lease_a["token"], blocks)
        tx = rv.get_json()["transaction"]

        self.clock.advance(self.ttl + 0.5)
        lease_b = self.acquire("host-b")
        # 接班主机提交它自己的双块组，成功
        blocks_b = [
            {"block_id": "vol1.dir", "expected_version": 1, "data": "b-dir"},
            {"block_id": "vol1.bitmap", "expected_version": 1, "data": "b-bm"},
        ]
        rv = self.prepare_group("host-b", lease_b["token"], blocks_b)
        self.assertEqual(rv.status_code, 201, rv.data)
        tx_b = rv.get_json()["transaction"]
        self.assertEqual(self.commit("host-b", tx_b["transaction_id"]).status_code, 201)

        # 旧租约的组事务提交被栅栏拒绝
        rv = self.commit("host-a", tx["transaction_id"])
        self.assertEqual(rv.status_code, 409)
        self.assertIn("租约失效", rv.get_json()["error"])
        after = self.snapshot().get_json()
        self.assertEqual([b["data"] for b in after["blocks"]],
                         ["b-dir", "b-bm"])

    def test_group_requires_two_blocks_and_positive_expected_version(self):
        lease = self.acquire("host-a")
        self.seed(lease["token"], "vol1.dir", "dir-v1")
        self.seed(lease["token"], "vol1.bitmap", "bitmap-v1")
        rv = self.prepare_group("host-a", lease["token"], [
            {"block_id": "vol1.dir", "expected_version": 1, "data": "x"},
        ])
        self.assertEqual(rv.status_code, 400)
        rv = self.prepare_group("host-a", lease["token"], [
            {"block_id": "vol1.dir", "expected_version": 0, "data": "x"},
            {"block_id": "vol1.bitmap", "expected_version": 1, "data": "y"},
        ])
        self.assertEqual(rv.status_code, 400)
        rv = self.prepare_group("host-a", lease["token"], [
            {"block_id": "vol1.dir", "expected_version": 1, "data": "x"},
            {"block_id": "vol1.dir", "expected_version": 1, "data": "y"},
        ])
        self.assertEqual(rv.status_code, 400)

    def test_group_rejects_blocks_that_do_not_exist(self):
        lease = self.acquire("host-a")
        self.seed(lease["token"], "vol1.dir", "dir-v1")
        rv = self.prepare_group("host-a", lease["token"], [
            {"block_id": "vol1.dir", "expected_version": 1, "data": "x"},
            {"block_id": "vol1.bitmap", "expected_version": 1, "data": "y"},
        ])
        self.assertEqual(rv.status_code, 404, rv.data)
        self.assertEqual(rv.get_json()["details"]["missing_blocks"],
                         ["vol1.bitmap"])

    def test_restart_after_committed_group_keeps_both_readable(self):
        lease = self.acquire("host-a")
        self.seed(lease["token"], "vol1.dir", "dir-v1")
        self.seed(lease["token"], "vol1.bitmap", "bitmap-v1")
        blocks = [
            {"block_id": "vol1.dir", "expected_version": 1, "data": "dir-v2"},
            {"block_id": "vol1.bitmap", "expected_version": 1,
             "data": "bitmap-v2"},
        ]
        tx = self.prepare_group("host-a", lease["token"], blocks).get_json()[
            "transaction"]
        self.assertEqual(self.commit("host-a", tx["transaction_id"]).status_code, 201)

        # 用同一数据目录新建应用实例（模拟服务重启），两块都能读出新版
        app2 = create_app(data_dir=self.tmp, ttl_seconds=self.ttl,
                          clock=self.clock)
        client2 = app2.test_client()
        rv = client2.get(
            "/api/blocks/read-snapshot",
            query_string={"block_ids": "vol1.dir,vol1.bitmap"},
        )
        self.assertEqual(rv.status_code, 200, rv.data)
        body = rv.get_json()
        self.assertEqual([b["data"] for b in body["blocks"]],
                         ["dir-v2", "bitmap-v2"])
        self.assertEqual([b["version"]["version"] for b in body["blocks"]],
                         [2, 2])

    def test_interrupted_group_rolled_forward_on_restart(self):
        """模拟写入途中进程退出：意图日志已落盘且只应用了第一块。"""
        lease = self.acquire("host-a")
        self.seed(lease["token"], "vol1.dir", "dir-v1")
        self.seed(lease["token"], "vol1.bitmap", "bitmap-v1")

        store = self.app.extensions.get("volfailover_store")
        self.assertIsNotNone(store, "应用应暴露存储层以便故障注入")
        # 构造一个“已写意图、只应用了第一块”的中断现场
        group_id = "grp-http-crash"
        writes = [
            ("vol1.dir", 2, b"dir-v2"),
            ("vol1.bitmap", 2, b"bitmap-v2"),
        ]
        ops = []
        for index, (block_id, version, data) in enumerate(writes):
            stage = f"{group_id}-{index}.bin"
            store._write_bytes_sync(
                os.path.join(store.staging_dir, stage), data)
            ops.append({
                "index": index, "block_id": block_id, "version": version,
                "size": len(data), "stage": stage,
                "final": f"v{version:06d}",
                "meta": {
                    "block_id": block_id, "version": version,
                    "size": len(data), "lease_token": lease["token"],
                    "host_id": "host-a", "transaction_id": "txg-crash",
                    "committed_at": 3.0, "group_id": group_id,
                    "group_size": 2,
                },
            })
        intent = {"group_id": group_id, "transaction_id": "txg-crash",
                  "host_id": "host-a", "lease_token": lease["token"],
                  "created_at": 3.0, "group_size": 2, "ops": ops}
        store._write_json_atomic(
            os.path.join(store.journal_dir, f"{group_id}.json"), intent)
        store._apply_op_locked(ops[0], intent)
        # 中断点：dir 已到 v2，bitmap 仍 v1
        mid = self.snapshot().get_json()
        self.assertEqual([b["version"]["version"] for b in mid["blocks"]],
                         [2, 1])

        # 重启：新实例在创建时完成整组恢复
        app2 = create_app(data_dir=self.tmp, ttl_seconds=self.ttl,
                          clock=self.clock)
        client2 = app2.test_client()
        rv = client2.get(
            "/api/blocks/read-snapshot",
            query_string={"block_ids": "vol1.dir,vol1.bitmap"},
        )
        body = rv.get_json()
        self.assertEqual([b["data"] for b in body["blocks"]],
                         ["dir-v2", "bitmap-v2"])
        self.assertEqual([b["version"]["version"] for b in body["blocks"]],
                         [2, 2])
        state = client2.get("/api/state").get_json()
        self.assertEqual(state["pending_group_intents"], 0)
        self.assertTrue(any(e["kind"] == "group-recovered"
                            for e in state["events"]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
