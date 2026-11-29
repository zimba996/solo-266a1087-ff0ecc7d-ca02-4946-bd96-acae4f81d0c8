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


if __name__ == "__main__":
    unittest.main(verbosity=2)
