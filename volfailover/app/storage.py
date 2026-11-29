"""基于本地文件系统的数据块存储。

每个数据块对应 ``data/blocks/<block_id>/`` 目录：

* ``v000001``、``v000002`` ... 为每次确认（commit）后不可变的完整内容文件；
* ``meta.json`` 记录最新版本号及写入来源（租约代次、主机、事务号）。

写入采用"临时文件 + fsync + 原子 rename"方式，因此读取方要么看到上一版
完整内容，要么看到新版完整内容，永远不会读到半个数据块。
"""

from __future__ import annotations

import json
import os
import re
import tempfile
import threading
from dataclasses import dataclass
from typing import Optional

_BLOCK_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$")
_VERSION_RE = re.compile(r"^v(\d+)$")


class StorageError(Exception):
    """存储层错误（块名非法等）。"""


@dataclass(frozen=True)
class BlockVersion:
    block_id: str
    version: int
    size: int
    lease_token: Optional[str]
    host_id: Optional[str]
    transaction_id: Optional[str]
    committed_at: float


class BlockStore:
    def __init__(self, data_dir: str):
        self.data_dir = os.path.abspath(data_dir)
        self.blocks_dir = os.path.join(self.data_dir, "blocks")
        os.makedirs(self.blocks_dir, exist_ok=True)
        # 同一进程内用一把锁串行化 commit 与目录扫描，保证版本号严格递增。
        self._lock = threading.RLock()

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
            meta_dict = vars(new_meta)
            fd2, tmp_meta = tempfile.mkstemp(prefix=".tmp-meta-", dir=block_dir)
            try:
                with os.fdopen(fd2, "w", encoding="utf-8") as fh:
                    json.dump(meta_dict, fh, ensure_ascii=False)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp_meta, self._meta_path(block_id))
            except BaseException:
                if os.path.exists(tmp_meta):
                    os.unlink(tmp_meta)
                raise
            return new_meta
