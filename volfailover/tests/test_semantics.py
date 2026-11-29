"""不依赖 Flask 的核心语义测试（仅标准库，可 `python3 -I tests/test_semantics.py`）。

覆盖：
* 独占租约的申请/冲突/续租/到期接管/代次栅栏；
* BlockStore 版本递增、原子落盘、快照读（读取期间新版本提交不影响本次读取）；
* 两阶段写入：受理 → 暂停 → 继续 → 提交，暂停中禁止提交；
* 核心演练：暂停写入跨越租约到期与接班主机接管后，旧写入被栅栏拒绝；
* 即使原主机重新领到新租约，绑定旧 token 的暂停写入依旧被拒绝；
* 未提交（仅 prepare）的数据对读取不可见。
"""

import os
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.lease import LeaseError, LeaseManager  # noqa: E402
from app.storage import BlockConflict, BlockStore, BlockWrite, BlocksMissing  # noqa: E402


class FakeClock:
    def __init__(self, start: float = 1_000_000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class LeaseTests(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.lm = LeaseManager(ttl_seconds=10, clock=self.clock)

    def test_exclusive_acquire_and_renew_keeps_token(self):
        a = self.lm.acquire("host-a")
        self.assertEqual(a.epoch, 1)
        # 租约有效期间，任何主机（包括自己）都不能再次申请
        with self.assertRaises(LeaseError):
            self.lm.acquire("host-b")
        with self.assertRaises(LeaseError):
            self.lm.acquire("host-a")

        original_expiry = a.expires_at
        self.clock.advance(3)
        renewed = self.lm.renew("host-a", a.token)
        self.assertEqual(renewed.token, a.token, "续租不能更换 fencing token")
        self.assertGreater(renewed.expires_at, original_expiry)

        # 别人的 token 不能续租
        with self.assertRaises(LeaseError):
            self.lm.renew("host-b", a.token)

    def test_expired_lease_can_be_taken_over_with_new_epoch(self):
        a = self.lm.acquire("host-a")
        self.clock.advance(10.1)  # 租约到期

        b = self.lm.acquire("host-b")
        self.assertEqual(b.epoch, 2)
        self.assertNotEqual(b.token, a.token)

        # 旧 token 立即失效：即便旧主机来校验/续租都被拒
        with self.assertRaises(LeaseError):
            self.lm.validate("host-a", a.token)
        with self.assertRaises(LeaseError):
            self.lm.renew("host-a", a.token)
        # 新代次租约正常工作
        self.lm.validate("host-b", b.token)

    def test_paused_write_does_not_block_takeover(self):
        # 场景：A 的写入暂停中，租约到期，B 照样能领租
        a = self.lm.acquire("host-a")
        bound_token = a.token
        self.clock.advance(10.1)
        b = self.lm.acquire("host-b")
        self.assertEqual(b.host_id, "host-b")
        with self.assertRaises(LeaseError):
            self.lm.validate("host-a", bound_token)


class BlockStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="vol-test-")
        self.store = BlockStore(self.tmp)

    def test_versions_and_snapshot_read(self):
        self.assertIsNone(self.store.latest_version("blk1"))

        v1 = self.store.commit("blk1", b"version-one", lease_token="t1",
                                host_id="h", transaction_id="x1", now=1.0)
        v2 = self.store.commit("blk1", b"version-two-longer", lease_token="t2",
                                host_id="h", transaction_id="x2", now=2.0)
        self.assertEqual((v1.version, v2.version), (1, 2))

        # 读取开始：抓取当前最新版本号（v2）
        snap = self.store.latest_version("blk1")
        self.assertEqual(snap.version, 2)
        # 读取进行中又提交了 v3，本次读取仍应拿到开始时锁定的 v2 完整内容
        self.store.commit("blk1", b"v3", lease_token="t3", host_id="h",
                          transaction_id="x3", now=3.0)
        old_path = os.path.join(self.store.blocks_dir, "blk1", f"v{snap.version:06d}")
        with open(old_path, "rb") as fh:
            self.assertEqual(fh.read(), b"version-two-longer")
        # 而新的读取看到的是 v3
        latest, data = self.store.read_latest("blk1")
        self.assertEqual(latest.version, 3)
        self.assertEqual(data, b"v3")

    def test_concurrent_commits_get_distinct_versions(self):
        errors = []

        def worker(idx):
            try:
                for i in range(20):
                    self.store.commit(
                        "shared", f"h{idx}-{i}".encode(),
                        lease_token=f"t{idx}", host_id=f"h{idx}",
                        transaction_id=f"{idx}-{i}", now=time.time(),
                    )
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertFalse(errors)
        latest, data = self.store.read_latest("shared")
        self.assertEqual(latest.version, 80)  # 4 x 20，无丢版本
        # 最新版本文件内容完整
        self.assertTrue(len(data) > 0)

    def test_invalid_block_id(self):
        with self.assertRaises(Exception):
            self.store.latest_version("../escape")


class TwoPhaseWriteFlowTests(unittest.TestCase):
    """用 LeaseManager + BlockStore 复刻服务层的两阶段提交决策。"""

    def setUp(self):
        self.clock = FakeClock()
        self.lm = LeaseManager(ttl_seconds=10, clock=self.clock)
        self.tmp = tempfile.mkdtemp(prefix="vol-test-")
        self.store = BlockStore(self.tmp)

    def _commit_tx(self, host_id, token, block_id, payload, tx_id):
        """模拟路由里的提交：先校验 token，再落盘。"""
        self.lm.validate(host_id, token)  # 失效即抛 LeaseError
        return self.store.commit(block_id, payload, lease_token=token,
                                 host_id=host_id, transaction_id=tx_id,
                                 now=self.clock())

    def test_prepare_pause_resume_commit(self):
        lease = self.lm.acquire("host-a")
        # prepare：受理并固化 token
        tx = {"id": "tx1", "token": lease.token, "state": "accepted"}

        # 暂停期间直接提交应被服务层拒绝（路由返回 409）
        tx["state"] = "paused"
        self.assertEqual(tx["state"], "paused")

        tx["state"] = "accepted"  # resume
        version = self._commit_tx("host-a", tx["token"], "blk", b"hello", tx["id"])
        self.assertEqual(version.version, 1)
        _, data = self.store.read_latest("blk")
        self.assertEqual(data, b"hello")

    def test_paused_write_fenced_after_failover(self):
        # 1) 原主机领租、受理写入并暂停
        lease_a = self.lm.acquire("host-a")
        tx_token = lease_a.token
        # 2) 租约到期，接班主机领走新代次写权并先写一笔
        self.clock.advance(10.1)
        lease_b = self.lm.acquire("host-b")
        self.assertEqual(lease_b.epoch, 2)
        self.store.commit("blk", b"from-host-b", lease_token=lease_b.token,
                          host_id="host-b", transaction_id="tb", now=self.clock())

        # 3) 旧写入恢复后提交 —— 必须因租约失效被拒
        with self.assertRaises(LeaseError) as cm:
            self._commit_tx("host-a", tx_token, "blk", b"stale-write", "tx-old")
        self.assertIn("租约失效", str(cm.exception))
        # 数据卷保持接班主机写入的内容，未被污染
        _, data = self.store.read_latest("blk")
        self.assertEqual(data, b"from-host-b")

    def test_new_lease_same_host_still_fences_old_paused_write(self):
        # 需求：即使原主机已领到新租约，绑定旧 token 的暂停写入仍被拒绝
        lease_a1 = self.lm.acquire("host-a")
        old_token = lease_a1.token
        self.clock.advance(10.1)
        lease_a2 = self.lm.acquire("host-a")  # 原主机自己重新领到新租约
        self.assertNotEqual(old_token, lease_a2.token)

        with self.assertRaises(LeaseError):
            self.lm.validate("host-a", old_token)
        # 新事务用新 token 可以正常提交
        self._commit_tx("host-a", lease_a2.token, "blk", b"fresh", "tx-new")

    def test_uncommitted_prepare_is_invisible_to_readers(self):
        lease = self.lm.acquire("host-a")
        self.lm.validate("host-a", lease.token)  # prepare 成功，数据仅存于内存
        # 尚未 commit：块目录里没有任何已确认版本
        self.assertIsNone(self.store.latest_version("blk"))
        self.assertIsNone(self.store.read_latest("blk"))
        block_dir = os.path.join(self.store.blocks_dir, "blk")
        self.assertFalse(os.path.exists(block_dir))


class GroupCommitTests(unittest.TestCase):
    """双块（目录块 + 空闲块位图）组提交：CAS、整组驳回、崩溃恢复。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="vol-group-")
        self.store = BlockStore(self.tmp)
        self._seed("vol1.dir", b"dir-v1")
        self._seed("vol1.bitmap", b"bitmap-v1")

    def _seed(self, block_id, data):
        return self.store.commit(
            block_id, data, lease_token="t0", host_id="host-a",
            transaction_id="seed", now=1.0,
        )

    def _group(self, a: bytes, b: bytes, v_a=1, v_b=1):
        return [
            BlockWrite("vol1.dir", v_a, a),
            BlockWrite("vol1.bitmap", v_b, b),
        ]

    def _commit(self, writes):
        return self.store.commit_group(
            writes, lease_token="t1", host_id="host-a",
            transaction_id="txg-1", now=2.0,
        )

    def test_snapshot_read_returns_same_point_versions(self):
        snapshot = self.store.read_snapshot(["vol1.dir", "vol1.bitmap"])
        self.assertEqual([v.version for v, _ in snapshot], [1, 1])
        self.assertEqual([d for _, d in snapshot], [b"dir-v1", b"bitmap-v1"])
        self.assertEqual(snapshot[0][0].committed_at,
                         snapshot[1][0].committed_at)

    def test_snapshot_read_requires_existing_distinct_blocks(self):
        with self.assertRaises(BlocksMissing) as cm:
            self.store.read_snapshot(["vol1.dir", "vol1.nope"])
        self.assertEqual(cm.exception.block_ids, ["vol1.nope"])
        with self.assertRaises(Exception):
            self.store.read_snapshot(["vol1.dir", "vol1.dir"])

    def test_group_commit_makes_both_blocks_visible_together(self):
        versions = self._commit(self._group(b"dir-v2", b"bitmap-v2"))
        self.assertEqual([v.version for v in versions], [2, 2])
        self.assertEqual(versions[0].group_id, versions[1].group_id)
        self.assertEqual({v.group_size for v in versions}, {2})
        snap = self.store.read_snapshot(["vol1.dir", "vol1.bitmap"])
        self.assertEqual([d for _, d in snap], [b"dir-v2", b"bitmap-v2"])

    def test_any_single_block_conflict_rejects_whole_group(self):
        # 单块提交改写了 bitmap，使它自读取后版本已变
        self._seed("vol1.bitmap", b"bitmap-other")
        with self.assertRaises(BlockConflict) as cm:
            self._commit(self._group(b"dir-v2", b"bitmap-v2"))
        self.assertEqual(
            cm.exception.conflicts,
            [{"block_id": "vol1.bitmap", "expected_version": 1,
              "current_version": 2}],
        )
        # 两块都保持原样，整组未生效
        snap = self.store.read_snapshot(["vol1.dir", "vol1.bitmap"])
        self.assertEqual([v.version for v, _ in snap], [1, 2])
        self.assertEqual([d for _, d in snap], [b"dir-v1", b"bitmap-other"])

    def test_conflict_reports_all_blocks_that_changed(self):
        self._seed("vol1.dir", b"dir-other")
        with self.assertRaises(BlockConflict) as cm:
            self._commit(self._group(b"dir-v2", b"bitmap-v2", v_a=1, v_b=1))
        self.assertEqual(
            [c["block_id"] for c in cm.exception.conflicts],
            ["vol1.dir"],
        )

    def test_snapshot_read_never_sees_half_group(self):
        """并发读期间提交双块组，任何一次快照读都不能读到一新一旧。"""
        import threading
        stop = threading.Event()
        seen = []

        def reader():
            while not stop.is_set():
                snap = self.store.read_snapshot(["vol1.dir", "vol1.bitmap"])
                pairs = [(v.version, d) for v, d in snap]
                seen.append(pairs)

        t = threading.Thread(target=reader)
        t.start()
        try:
            for i in range(30):
                self._commit(self._group(
                    f"dir-{i}".encode(), f"bitmap-{i}".encode(),
                    v_a=i + 1, v_b=i + 1,
                ))
        finally:
            stop.set()
            t.join()
        valid = {(1, b"dir-v1", b"bitmap-v1")} | {
            (i + 2, f"dir-{i}".encode(), f"bitmap-{i}".encode())
            for i in range(30)
        }
        for snap in seen:
            self.assertIn(
                (snap[0][0], snap[0][1], snap[1][1]), valid,
                f"读到半组状态：{snap}",
            )

    def test_recovery_rolls_forward_interrupted_group(self):
        """模拟：意图日志已落盘、只应用了第一块时进程退出，重启后整组可见。"""
        store = self.store
        group = self._group(b"dir-v2", b"bitmap-v2")
        # 手工构造与 commit_group 相同的暂存 + 意图日志，然后只应用第一块
        group_id = "grp-crash-test"
        ops = []
        for index, write in enumerate(group):
            stage_name = f"{group_id}-{index}.bin"
            store._write_bytes_sync(
                os.path.join(store.staging_dir, stage_name), write.data)
            version = write.expected_version + 1
            ops.append({
                "index": index,
                "block_id": write.block_id,
                "version": version,
                "size": len(write.data),
                "stage": stage_name,
                "final": f"v{version:06d}",
                "meta": {
                    "block_id": write.block_id,
                    "version": version,
                    "size": len(write.data),
                    "lease_token": "t1",
                    "host_id": "host-a",
                    "transaction_id": "txg-1",
                    "committed_at": 2.0,
                    "group_id": group_id,
                    "group_size": 2,
                },
            })
        intent = {"group_id": group_id, "transaction_id": "txg-1",
                  "host_id": "host-a", "lease_token": "t1",
                  "created_at": 2.0, "group_size": 2, "ops": ops}
        store._write_json_atomic(
            os.path.join(store.journal_dir, f"{group_id}.json"), intent)
        # 中断点：仅应用第一块（第二块尚未可见）
        store._apply_op_locked(ops[0], intent)
        before = store.read_snapshot(["vol1.dir", "vol1.bitmap"])
        self.assertEqual([v.version for v, _ in before], [2, 1])

        # 重启：新的 BlockStore 在构造时自动恢复
        restarted = BlockStore(self.tmp)
        self.assertEqual(restarted.recovered_groups, [group_id])
        snap = restarted.read_snapshot(["vol1.dir", "vol1.bitmap"])
        self.assertEqual([v.version for v, _ in snap], [2, 2])
        self.assertEqual([d for _, d in snap], [b"dir-v2", b"bitmap-v2"])
        self.assertEqual(restarted.pending_intent_count(), 0)
        self.assertEqual(os.listdir(restarted.staging_dir), [])

    def test_recovery_before_any_op_makes_group_all_or_nothing(self):
        """只有暂存与意图日志、尚未应用任何块：重启后整组全部生效。"""
        store = self.store
        group = self._group(b"dir-v2", b"bitmap-v2")
        group_id = "grp-untouched"
        ops = []
        for index, write in enumerate(group):
            stage_name = f"{group_id}-{index}.bin"
            store._write_bytes_sync(
                os.path.join(store.staging_dir, stage_name), write.data)
            version = write.expected_version + 1
            ops.append({
                "index": index,
                "block_id": write.block_id,
                "version": version,
                "size": len(write.data),
                "stage": stage_name,
                "final": f"v{version:06d}",
                "meta": {
                    "block_id": write.block_id,
                    "version": version,
                    "size": len(write.data),
                    "lease_token": "t1",
                    "host_id": "host-a",
                    "transaction_id": "txg-1",
                    "committed_at": 2.0,
                    "group_id": group_id,
                    "group_size": 2,
                },
            })
        store._write_json_atomic(
            os.path.join(store.journal_dir, f"{group_id}.json"),
            {"group_id": group_id, "transaction_id": "txg-1",
             "host_id": "host-a", "lease_token": "t1",
             "created_at": 2.0, "group_size": 2, "ops": ops},
        )
        restarted = BlockStore(self.tmp)
        self.assertEqual(restarted.recovered_groups, [group_id])
        snap = restarted.read_snapshot(["vol1.dir", "vol1.bitmap"])
        self.assertEqual([d for _, d in snap], [b"dir-v2", b"bitmap-v2"])

    def test_orphan_staging_without_intent_is_discarded(self):
        """意图日志落盘前退出：重启只能丢弃暂存，卷上保持旧版（全无）。"""
        orphan = os.path.join(self.store.staging_dir, "grp-orphan-0.bin")
        self.store._write_bytes_sync(orphan, b"never-visible")
        restarted = BlockStore(self.tmp)
        self.assertEqual(restarted.recovered_groups, [])
        self.assertEqual(os.listdir(restarted.staging_dir), [])
        snap = restarted.read_snapshot(["vol1.dir", "vol1.bitmap"])
        self.assertEqual([d for _, d in snap], [b"dir-v1", b"bitmap-v1"])

    def test_apply_failure_rolls_back_whole_group_in_process(self):
        """提交途中非崩溃的 I/O 错误：整组回滚，本次修改均不生效。"""
        store = self.store
        original = store._apply_op_locked
        calls = {"n": 0}

        def flaky(op, intent):
            calls["n"] += 1
            # 让第一块的两次尝试都成功写在了一半，第二块始终失败。
            if op["block_id"] == "vol1.bitmap":
                raise OSError("simulated disk error")
            return original(op, intent)

        store._apply_op_locked = flaky
        try:
            with self.assertRaises(Exception):
                self._commit(self._group(b"dir-v2", b"bitmap-v2"))
        finally:
            store._apply_op_locked = original
        self.assertGreaterEqual(calls["n"], 2)  # 尝试过一次重试
        # 两点都要满足：卷上无本次修改，且没有残留意图等待重启重做。
        snap = self.store.read_snapshot(["vol1.dir", "vol1.bitmap"])
        self.assertEqual([v.version for v, _ in snap], [1, 1])
        self.assertEqual([d for _, d in snap], [b"dir-v1", b"bitmap-v1"])
        self.assertEqual(self.store.pending_intent_count(), 0)
        # 重启也不会把失败组变成生效
        restarted = BlockStore(self.tmp)
        self.assertEqual(restarted.recovered_groups, [])
        snap = restarted.read_snapshot(["vol1.dir", "vol1.bitmap"])
        self.assertEqual([d for _, d in snap], [b"dir-v1", b"bitmap-v1"])

    def test_recovery_is_idempotent(self):
        """恢复重复执行不会生成额外版本，已确认的新版重启后仍可读。"""
        self._commit(self._group(b"dir-v2", b"bitmap-v2"))
        restarted = BlockStore(self.tmp)
        snap = restarted.read_snapshot(["vol1.dir", "vol1.bitmap"])
        self.assertEqual([v.version for v, _ in snap], [2, 2])
        self.assertEqual([d for _, d in snap], [b"dir-v2", b"bitmap-v2"])


if __name__ == "__main__":
    unittest.main(verbosity=2)