"""基于本地文件系统的数据块存储。

每个数据块对应 ``data/blocks/<block_id>/`` 目录：

* ``v000001``、``v000002`` ... 为每次确认（commit）后不可变的完整内容文件；
* ``meta.json`` 记录最新版本号及写入来源（租约代次、主机、事务号、更新组）。

单块写入与组（双块）写入
------------------------
单块写入采用"临时文件 + fsync + 原子 rename"，读取方要么看到上一版完整
内容，要么看到新版完整内容，永远不会读到半个数据块。

双块/多块写入（``commit_group``）要求所有块在读取时的版本号都没变，否则
整组拒绝并列出冲突块；版本校验与落盘在同一把锁内完成，因此不会与单块
提交交错。落盘前先把所有新内容写入 ``data/journal/staging/`` 并 fsync，
再把一份描述本次组的意图日志原子写入 ``data/journal/<group>.json``；意图
日志持久化之后才开始把内容文件 rename 到各块目录并更新 ``meta.json``。
进程在任意时刻退出，重启时 ``recover`` 都会根据意图日志重做（redo），
因此这组修改要么全部可见，要么全部不可见。意图日志删除之前，组内任何
块都不会对外呈现新版元数据。
"""

from __future__ import annotations

import json
import os
import re
import tempfile
import threading
import uuid
from dataclasses import dataclass
from typing import Optional

_BLOCK_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$")
_VERSION_RE = re.compile(r"^v(\d+)$")


class StorageError(Exception):
    """存储层错误（块名非法、组提交参数非法等）。"""


class BlockConflict(StorageError):
    """组内块自读取后已被改写（包括被单块提交改写）。"""

    def __init__(self, conflicts: list[dict]):
        self.conflicts = conflicts
        ids = ", ".join(c["block_id"] for c in conflicts)
        super().__init__(f"块自读取后已被改写，冲突块：{ids}")


class BlocksMissing(StorageError):
    """请求读取/更新的块在卷上不存在。"""

    def __init__(self, block_ids: list[str]):
        self.block_ids = block_ids
        super().__init__(f"块不存在：{', '.join(block_ids)}")


@dataclass(frozen=True)
class BlockVersion:
    block_id: str
    version: int
    size: int
    lease_token: Optional[str]
    host_id: Optional[str]
    transaction_id: Optional[str]
    committed_at: float
    # 组提交时同组所有块共享同一个 group_id；单块写入为 None。
    group_id: Optional[str] = None
    group_size: int = 1


@dataclass(frozen=True)
class BlockWrite:
    """组提交中的一块新内容及其读取时看到的版本号。"""

    block_id: str
    expected_version: int
    data: bytes


class BlockStore:
    def __init__(self, data_dir: str):
        self.data_dir = os.path.abspath(data_dir)
        self.blocks_dir = os.path.join(self.data_dir, "blocks")
        self.journal_dir = os.path.join(self.data_dir, "journal")
        self.staging_dir = os.path.join(self.journal_dir, "staging")
        os.makedirs(self.blocks_dir, exist_ok=True)
        os.makedirs(self.staging_dir, exist_ok=True)
        # 同一进程内用一把锁串行化 commit / 组提交 / 目录扫描 / 多块快照读，
        # 保证版本号严格递增，且组内元数据不会以“半组”状态被读到。
        self._lock = threading.RLock()
        # 启动时先完成上一次进程可能中断的组提交（redo），再对外服务。
        self.recovered_groups: list[str] = self.recover()

    # ------------------------------------------------------------------ #
    # 通用工具
    # ------------------------------------------------------------------ #
    @staticmethod
    def validate_block_id(block_id: str) -> None:
        if not isinstance(block_id, str) or not _BLOCK_ID_RE.match(block_id):
            raise StorageError(
                "block_id 非法：仅允许字母、数字、点、下划线、连字符，长度 1-63"
            )

    def _block_dir(self, block_id: str) -> str:
        return os.path.join(self.blocks_dir, block_id)

    def _meta_path(self, block_id: str) -> str:
        return os.path.join(self._block_dir(block_id), "meta.json")

    def _read_meta(self, block_id: str) -> Optional[dict]:
        path = self._meta_path(block_id)
        if not os.path.exists(path):
            return None
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    @staticmethod
    def _fsync_dir(path: str) -> None:
        """把目录项变更（rename/新建/删除）同步到磁盘。"""
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError:  # pragma: no cover - 少数平台不支持对目录 fsync
            return
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _write_bytes_sync(self, path: str, data: bytes) -> None:
        directory = os.path.dirname(path)
        fd, tmp_path = tempfile.mkstemp(prefix=".tmp-", dir=directory)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, path)
            self._fsync_dir(directory)
        except BaseException:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise

    def _write_json_atomic(self, path: str, obj: dict) -> None:
        directory = os.path.dirname(path)
        fd, tmp_path = tempfile.mkstemp(prefix=".tmp-", dir=directory)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(obj, fh, ensure_ascii=False)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, path)
            self._fsync_dir(directory)
        except BaseException:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise

    # ------------------------------------------------------------------ #
    # 读取
    # ------------------------------------------------------------------ #
    def latest_version(self, block_id: str) -> Optional[BlockVersion]:
        """返回块当前已确认的最新版本元数据；块从未写入时返回 None。"""
        self.validate_block_id(block_id)
        with self._lock:
            meta = self._read_meta(block_id)
            if not meta:
                return None
            return BlockVersion(**meta)

    def read_latest(self, block_id: str) -> Optional[tuple[BlockVersion, bytes]]:
        """读取最新已确认版本的完整内容。

        调用方在读取开始时先通过本方法拿到版本号；即便读取期间有新的
        commit 发生，本次读取仍返回该版本文件的完整字节（版本文件不可变）。
        """
        self.validate_block_id(block_id)
        with self._lock:
            meta = self._read_meta(block_id)
            if not meta:
                return None
            version = meta["version"]
        # 版本文件一旦生成即不可变，锁外读取同样安全。
        path = os.path.join(self._block_dir(block_id), f"v{version:06d}")
        with open(path, "rb") as fh:
            data = fh.read()
        return BlockVersion(**meta), data

    def read_snapshot(
        self, block_ids: list[str]
    ) -> list[tuple[BlockVersion, bytes]]:
        """在同一个时点读取多个块的最新版本元数据与完整内容。

        所有块的 ``meta.json`` 在同一把锁内一次性取快照，因此若恰有一组
        双块提交正在生效，读到的要么全是组提交前的版本，要么全是组提交
        后的版本，不会出现一新一旧。版本文件不可变，随后锁外读取内容安全。
        """
        if len(block_ids) < 2:
            raise StorageError("同一时点快照读至少需要 2 个块")
        seen: set[str] = set()
        for block_id in block_ids:
            self.validate_block_id(block_id)
            if block_id in seen:
                raise StorageError(f"块 {block_id} 在快照请求中重复")
            seen.add(block_id)

        with self._lock:
            missing: list[str] = []
            metas: list[tuple[str, dict]] = []
            for block_id in block_ids:
                meta = self._read_meta(block_id)
                if meta is None:
                    missing.append(block_id)
                else:
                    metas.append((block_id, meta))
        if missing:
            raise BlocksMissing(missing)

        result: list[tuple[BlockVersion, bytes]] = []
        for block_id, meta in metas:
            path = os.path.join(
                self._block_dir(block_id), f"v{meta['version']:06d}"
            )
            with open(path, "rb") as fh:
                data = fh.read()
            result.append((BlockVersion(**meta), data))
        return result

    def list_blocks(self) -> list[BlockVersion]:
        result: list[BlockVersion] = []
        with self._lock:
            if not os.path.isdir(self.blocks_dir):
                return result
            for name in sorted(os.listdir(self.blocks_dir)):
                meta_path = os.path.join(self.blocks_dir, name, "meta.json")
                if os.path.isfile(meta_path):
                    with open(meta_path, "r", encoding="utf-8") as fh:
                        result.append(BlockVersion(**json.load(fh)))
        return result

    # ------------------------------------------------------------------ #
    # 单块写入
    # ------------------------------------------------------------------ #
    def commit(
        self,
        block_id: str,
        data: bytes,
        *,
        lease_token: str,
        host_id: str,
        transaction_id: str,
        now: float,
    ) -> BlockVersion:
        """把一份完整数据块原子地落盘为新版本。"""
        self.validate_block_id(block_id)
        block_dir = self._block_dir(block_id)
        with self._lock:
            os.makedirs(block_dir, exist_ok=True)
            meta = self._read_meta(block_id)
            next_version = 1 if meta is None else meta["version"] + 1

            # 先写临时文件并 fsync，再原子 rename，读侧绝不会看到半块数据。
            fd, tmp_path = tempfile.mkstemp(
                prefix=f".tmp-v{next_version}-", dir=block_dir
            )
            try:
                with os.fdopen(fd, "wb") as fh:
                    fh.write(data)
                    fh.flush()
                    os.fsync(fh.fileno())
                final_path = os.path.join(block_dir, f"v{next_version:06d}")
                os.replace(tmp_path, final_path)
                self._fsync_dir(block_dir)
            except BaseException:
                if os.path.exists(tmp_path):
                    os.unlink(tmp_path)
                raise

            new_meta = BlockVersion(
                block_id=block_id,
                version=next_version,
                size=len(data),
                lease_token=lease_token,
                host_id=host_id,
                transaction_id=transaction_id,
                committed_at=now,
            )
            self._write_json_atomic(self._meta_path(block_id), vars(new_meta))
            return new_meta

    # ------------------------------------------------------------------ #
    # 双块 / 多块组写入（CAS + 意图日志 + redo）
    # ------------------------------------------------------------------ #
    def commit_group(
        self,
        writes: list[BlockWrite],
        *,
        lease_token: str,
        host_id: str,
        transaction_id: str,
        now: float,
    ) -> list[BlockVersion]:
        """原子地提交一组块的新版本。

        提交前逐块比较当前版本与读取时版本；任一不一致（包括被单块提交
        改写）就抛出 :class:`BlockConflict`，此时卷上不会有任何改动。
        校验通过后先把新内容与意图日志 fsync 到磁盘，再应用到各块；若进程
        中途退出，下次启动的 :meth:`recover` 会补齐整组。
        """
        if len(writes) < 2:
            raise StorageError("组提交至少需要 2 个块")
        seen: set[str] = set()
        for write in writes:
            self.validate_block_id(write.block_id)
            if write.block_id in seen:
                raise StorageError(f"块 {write.block_id} 在同一组中重复")
            seen.add(write.block_id)
            if (
                not isinstance(write.expected_version, int)
                or isinstance(write.expected_version, bool)
                or write.expected_version < 1
            ):
                raise StorageError(
                    f"块 {write.block_id} 的 expected_version 非法"
                )

        with self._lock:
            # 1) 先确认组内每个块都存在且版本没变；整组一起判断。
            missing = [
                write.block_id
                for write in writes
                if not os.path.exists(self._meta_path(write.block_id))
            ]
            if missing:
                raise BlocksMissing(missing)
            conflicts: list[dict] = []
            prev_metas: dict[str, Optional[dict]] = {}
            for write in writes:
                meta = self._read_meta(write.block_id)
                prev_metas[write.block_id] = meta
                current_version = 0 if meta is None else meta["version"]
                if current_version != write.expected_version:
                    conflicts.append(
                        {
                            "block_id": write.block_id,
                            "expected_version": write.expected_version,
                            "current_version": current_version,
                        }
                    )
            if conflicts:
                raise BlockConflict(conflicts)

            # 2) 暂存所有新内容（尚未可见），并组装意图日志。
            group_id = f"grp-{uuid.uuid4().hex[:12]}"
            group_size = len(writes)
            ops: list[dict] = []
            stage_names: list[str] = []
            intent_path = os.path.join(self.journal_dir, f"{group_id}.json")
            try:
                for index, write in enumerate(writes):
                    stage_name = f"{group_id}-{index}.bin"
                    stage_path = os.path.join(self.staging_dir, stage_name)
                    self._write_bytes_sync(stage_path, write.data)
                    stage_names.append(stage_name)
                    version = write.expected_version + 1
                    meta = BlockVersion(
                        block_id=write.block_id,
                        version=version,
                        size=len(write.data),
                        lease_token=lease_token,
                        host_id=host_id,
                        transaction_id=transaction_id,
                        committed_at=now,
                        group_id=group_id,
                        group_size=group_size,
                    )
                    ops.append(
                        {
                            "index": index,
                            "block_id": write.block_id,
                            "version": version,
                            "size": len(write.data),
                            "stage": stage_name,
                            "final": f"v{version:06d}",
                            "meta": vars(meta),
                        }
                    )
                intent = {
                    "group_id": group_id,
                    "transaction_id": transaction_id,
                    "host_id": host_id,
                    "lease_token": lease_token,
                    "created_at": now,
                    "group_size": group_size,
                    "ops": ops,
                }
                # 意图日志持久化之前，绝不能开始 rename 任何可见内容文件。
                self._write_json_atomic(intent_path, intent)
            except BaseException:
                # 只要意图日志还没出现，就丢弃暂存文件，卷上无任何改动。
                if not os.path.exists(intent_path):
                    self._discard_staging(stage_names)
                raise

            # 3) 应用意图。若出现意外 I/O 错误，先立即重试一次；仍失败则在
            #    本进程内回滚已应用的部分并删除意图日志，保证调用方看到提交
            #    失败时卷上完全没有本次修改（进程崩溃则由 recover 重做整组）。
            try:
                self._apply_intent_locked(intent)
            except Exception:  # noqa: BLE001
                try:
                    self._apply_intent_locked(intent)
                except Exception as second_error:  # noqa: BLE001
                    try:
                        self._rollback_intent_locked(intent, prev_metas)
                    except Exception:  # noqa: BLE001
                        # 回滚也失败：保留意图日志，重启后整组生效（全有）。
                        raise StorageError(
                            f"组提交中断，恢复日志已保留（{group_id}），"
                            f"重启后将自动补齐整组：{second_error}"
                        ) from second_error
                    raise StorageError(
                        f"组提交失败，已回滚整组（{group_id}）：{second_error}"
                    ) from second_error
            self._finish_intent_locked(intent)
            return [BlockVersion(**op["meta"]) for op in ops]

    def _discard_staging(self, stage_names: list[str]) -> None:
        removed = False
        for name in stage_names:
            path = os.path.join(self.staging_dir, name)
            if os.path.exists(path):
                try:
                    os.unlink(path)
                except OSError:  # pragma: no cover
                    continue
                removed = True
        if removed:
            self._fsync_dir(self.staging_dir)

    def _apply_op_locked(self, op: dict, intent: dict) -> None:
        """把一个块的新版本应用到卷上（幂等，可在恢复时重复执行）。"""
        block_id = op["block_id"]
        self.validate_block_id(block_id)
        block_dir = self._block_dir(block_id)
        os.makedirs(block_dir, exist_ok=True)
        stage_path = os.path.join(self.staging_dir, op["stage"])
        final_path = os.path.join(block_dir, op["final"])
        if os.path.exists(stage_path):
            os.replace(stage_path, final_path)
            self._fsync_dir(block_dir)
        elif not os.path.exists(final_path):
            raise StorageError(
                f"恢复组 {intent['group_id']} 失败：块 {block_id} 的暂存内容与"
                f"新版文件都不存在"
            )
        # 元数据最后更新；即使此前已写过，重写相同内容也是幂等的。
        self._write_json_atomic(self._meta_path(block_id), op["meta"])

    def _apply_intent_locked(self, intent: dict) -> None:
        for op in intent.get("ops", []):
            self._apply_op_locked(op, intent)

    def _rollback_intent_locked(
        self, intent: dict, prev_metas: dict[str, Optional[dict]]
    ) -> None:
        """在本进程内撤销一个应用失败的组（恢复旧元数据、删除新版文件）。

        只能用于“本进程刚刚尝试应用、且期间没有其他提交”的场景：存储锁
        保证期间没有别的提交，因此把 meta 写回旧值并删除本次新版文件即可
        回到提交前状态。回滚完成后删除意图日志，避免重启时又把它重做。
        """
        for op in intent.get("ops", []):
            block_id = op["block_id"]
            prev = prev_metas.get(block_id)
            final_path = os.path.join(self._block_dir(block_id), op["final"])
            if prev is None:
                # 原本没有这个块：删掉本次新建的版本文件与元数据。
                if os.path.exists(final_path):
                    os.unlink(final_path)
                if os.path.exists(self._meta_path(block_id)):
                    os.unlink(self._meta_path(block_id))
                self._fsync_dir(self._block_dir(block_id))
            else:
                # 恢复旧元数据，再删除本次新版文件（顺序保证不会指向缺失文件）。
                self._write_json_atomic(self._meta_path(block_id), prev)
                if os.path.exists(final_path):
                    os.unlink(final_path)
                    self._fsync_dir(self._block_dir(block_id))
        self._finish_intent_locked(intent)

    def _finish_intent_locked(self, intent: dict) -> None:
        intent_path = os.path.join(
            self.journal_dir, f"{intent['group_id']}.json"
        )
        if os.path.exists(intent_path):
            os.unlink(intent_path)
            self._fsync_dir(self.journal_dir)
        self._discard_staging([op["stage"] for op in intent.get("ops", [])])

    def recover(self) -> list[str]:
        """启动时重做所有未完成的组提交，并清掉无主暂存文件。

        返回本次实际补齐的 group_id 列表。恢复在对外服务之前完成，因此
        重启后不会暴露“半组”状态。
        """
        applied: list[str] = []
        with self._lock:
            for name in sorted(os.listdir(self.journal_dir)):
                path = os.path.join(self.journal_dir, name)
                if name.startswith(".tmp-"):
                    try:
                        os.unlink(path)
                    except OSError:  # pragma: no cover
                        pass
                    continue
                if not name.endswith(".json"):
                    continue
                with open(path, "r", encoding="utf-8") as fh:
                    intent = json.load(fh)
                self._apply_intent_locked(intent)
                self._finish_intent_locked(intent)
                applied.append(intent["group_id"])
            # 没有意图日志引用的暂存文件（例如意图落盘前进程就退出）直接丢弃。
            for name in os.listdir(self.staging_dir):
                stage_path = os.path.join(self.staging_dir, name)
                if os.path.isfile(stage_path):
                    try:
                        os.unlink(stage_path)
                    except OSError:  # pragma: no cover
                        pass
            self._fsync_dir(self.staging_dir)
        return applied

    def pending_intent_count(self) -> int:
        """当前尚未完成的组提交意图数量（正常情况下为 0）。"""
        with self._lock:
            return sum(
                1
                for name in os.listdir(self.journal_dir)
                if name.endswith(".json")
            )
