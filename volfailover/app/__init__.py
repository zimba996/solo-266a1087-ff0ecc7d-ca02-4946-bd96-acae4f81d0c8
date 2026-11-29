"""共享卷接管服务（Flask 应用工厂 + HTTP 路由）。

写入两阶段模型
--------------
1. ``POST /api/writes/prepare``  —— 受理写入：校验租约有效，登记一笔
   pending 事务，把受理时的租约 token 固化到事务上（状态 accepted/paused）；
2. ``POST /api/writes/<tx>/pause``、``/resume`` —— 提交前暂停 / 继续；
3. ``POST /api/writes/<tx>/commit`` —— 提交前再次校验同一把 token：
   有效才落盘新版本，返回 409「租约失效」否则；
4. ``POST /api/writes/<tx>/abort`` —— 放弃该写入。

读取模型
--------
``GET /api/blocks/<id>/read`` 在读取开始时抓取当时最新已确认版本号，
随后只读取该不可变版本文件，因此返回的一定是读取开始瞬间最近一次
确认的完整内容；未确认（prepare 未 commit）的数据任何时候都不可见。

``GET /api/blocks/read-snapshot?block_ids=a,b`` 在同一把锁内同时取多个
块的最新已确认版本号，再读取各自不可变版本文件，因此同一次响应里的两块
内容必然属于同一时点。

双块（更新组）模型
------------------
模拟虚机创建文件时同时改写「目录块」与「空闲块位图」。运维先一次读出
两个**已有块**的同一时点内容与版本，再把两块的新内容连同各自读取到的
版本号交给 prepare-group，用有效租约提交。提交时若任一块版本已变
（哪怕只是被别的单块提交改过一次），整组驳回并在响应中列出冲突块，
卷上不会有任何一块被改动。组提交的落盘由存储层的意图日志保证：服务
在写入途中退出，重启后整组要么全部可见、要么全部不可见。
"""

from __future__ import annotations

import base64
import json
import os
import time
import uuid
from collections import deque
from dataclasses import dataclass
from threading import RLock
from typing import Callable, Optional

from .lease import LeaseError, LeaseManager
from .storage import (
    BlockConflict,
    BlockStore,
    BlockWrite,
    BlocksMissing,
    StorageError,
)

try:  # 允许在未安装 Flask 的环境中仅使用 lease/storage 子模块跑语义测试
    from flask import Flask, Response, jsonify, render_template, request
except ModuleNotFoundError:  # pragma: no cover - 仅测试环境命中
    Flask = None  # type: ignore[assignment]

MAX_DATA_BYTES = 1 * 1024 * 1024  # 模拟数据块上限 1 MiB
EVENT_LOG_SIZE = 200
GROUP_SIZE = 2  # 双块更新：目录块 + 空闲块位图


class ApiError(Exception):
    def __init__(self, status_code: int, message: str, details: Optional[dict] = None):
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.details = details or {}


@dataclass
class PendingWrite:
    transaction_id: str
    block_id: str
    data_b64: str  # 原始字节以 base64 保存在内存，暂停期间不落盘
    host_id: str
    lease_token: str
    lease_epoch: int
    state: str  # accepted | paused
    prepared_at: float
    updated_at: float

    def to_dict(self) -> dict:
        return {
            "transaction_id": self.transaction_id,
            "kind": "single",
            "block_id": self.block_id,
            "size": len(base64.b64decode(self.data_b64)),
            "host_id": self.host_id,
            "lease_token": self.lease_token,
            "lease_epoch": self.lease_epoch,
            "state": self.state,
            "prepared_at": self.prepared_at,
            "updated_at": self.updated_at,
        }


@dataclass
class GroupWrite:
    """双块写入事务：每块都固化读取时看到的版本号，提交时据此做 CAS。"""

    transaction_id: str
    blocks_b64: list[tuple[str, int, str]]  # (block_id, expected_version, data)
    host_id: str
    lease_token: str
    lease_epoch: int
    state: str  # accepted | paused
    prepared_at: float
    updated_at: float
    snapshot_id: Optional[str] = None

    @property
    def block_ids(self) -> list[str]:
        return [block_id for block_id, _, _ in self.blocks_b64]

    def to_dict(self) -> dict:
        return {
            "transaction_id": self.transaction_id,
            "kind": "group",
            "blocks": [
                {
                    "block_id": block_id,
                    "expected_version": expected_version,
                    "size": len(base64.b64decode(data_b64)),
                }
                for block_id, expected_version, data_b64 in self.blocks_b64
            ],
            "block_id": self.block_ids[0] if len(self.block_ids) == 1 else None,
            "size": sum(
                len(base64.b64decode(data_b64))
                for _, _, data_b64 in self.blocks_b64
            ),
            "snapshot_id": self.snapshot_id,
            "host_id": self.host_id,
            "lease_token": self.lease_token,
            "lease_epoch": self.lease_epoch,
            "state": self.state,
            "prepared_at": self.prepared_at,
            "updated_at": self.updated_at,
        }


def create_app(
    data_dir: Optional[str] = None,
    ttl_seconds: Optional[float] = None,
    clock: Optional[Callable[[], float]] = None,
) -> "Flask":
    if Flask is None:  # pragma: no cover - 仅测试环境命中
        raise ModuleNotFoundError(
            "Flask 未安装；HTTP 服务需要先 pip install -r requirements.txt"
        )
    app = Flask(__name__)

    clock = clock or time.time
    data_dir = data_dir or os.environ.get("VOL_DATA_DIR", "/data")
    ttl_seconds = ttl_seconds if ttl_seconds is not None else float(
        os.environ.get("LEASE_TTL_SECONDS", "20")
    )

    store = BlockStore(data_dir)
    # 暴露给测试与运维诊断（例如注入中断现场验证重启恢复）使用。
    app.extensions["volfailover_store"] = store
    leases = LeaseManager(ttl_seconds, clock)
    state_lock = RLock()
    pending: dict[str, PendingWrite | GroupWrite] = {}
    event_log: deque[dict] = deque(maxlen=EVENT_LOG_SIZE)
    tx_counter = 0
    snapshot_counter = 0

    # ------------------------------------------------------------------ #
    def log_event(kind: str, message: str, **extra) -> None:
        event_log.appendleft(
            {"time": clock(), "kind": kind, "message": message, **extra}
        )

    for group_id in store.recovered_groups:
        log_event(
            "group-recovered",
            f"重启恢复：已补齐中断的双块更新组 {group_id}（整组生效）",
            group_id=group_id,
        )

    def json_body() -> dict:
        if not request.is_json:
            raise ApiError(400, "请求体必须是 application/json")
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            raise ApiError(400, "JSON 请求体必须是对象")
        return body

    def require_host(body: Optional[dict] = None) -> str:
        body = body if body is not None else json_body()
        host_id = str(body.get("host_id", "")).strip()
        if not host_id or len(host_id) > 64:
            raise ApiError(400, "缺少 host_id 或长度非法（1-64）")
        return host_id

    def _decode_body_data(body: dict) -> bytes:
        """从请求体的 data（文本）或 data_b64（base64）取出块内容。"""
        if "data_b64" in body:
            try:
                raw = base64.b64decode(body["data_b64"], validate=True)
            except Exception as exc:  # noqa: BLE001
                raise ApiError(400, f"data_b64 不是合法 base64：{exc}") from exc
        elif "data" in body:
            if not isinstance(body["data"], str):
                raise ApiError(400, "data 必须是字符串")
            raw = body["data"].encode("utf-8")
        else:
            raise ApiError(400, "缺少 data（文本）或 data_b64（base64）字段")
        if len(raw) == 0:
            raise ApiError(400, "数据块内容不能为空")
        if len(raw) > MAX_DATA_BYTES:
            raise ApiError(400, f"数据块超过 {MAX_DATA_BYTES} 字节上限")
        return raw

    def decode_block_data(body: dict) -> tuple[str, bytes]:
        block_id = str(body.get("block_id", "")).strip()
        BlockStore.validate_block_id(block_id)
        return block_id, _decode_body_data(body)

    # ------------------------------------------------------------------ #
    # 错误处理
    # ------------------------------------------------------------------ #
    @app.errorhandler(ApiError)
    def handle_api_error(err: ApiError):
        return jsonify({"error": err.message, "details": err.details}), err.status_code

    @app.errorhandler(LeaseError)
    def handle_lease_error(err: LeaseError):
        return jsonify({"error": str(err)}), 409

    @app.errorhandler(StorageError)
    def handle_storage_error(err: StorageError):
        return jsonify({"error": str(err)}), 400

    @app.errorhandler(BlocksMissing)
    def handle_blocks_missing(err: BlocksMissing):
        return jsonify(
            {"error": str(err), "details": {"missing_blocks": err.block_ids}}
        ), 404

    @app.errorhandler(BlockConflict)
    def handle_block_conflict(err: BlockConflict):
        return jsonify(
            {
                "error": str(err),
                "details": {"conflict_blocks": err.conflicts},
            }
        ), 409

    # ------------------------------------------------------------------ #
    # 页面
    # ------------------------------------------------------------------ #
    @app.get("/")
    def index():
        return render_template("index.html", ttl_seconds=ttl_seconds)

    @app.get("/healthz")
    def healthz():
        return jsonify({"ok": True, "time": clock()})

    # ------------------------------------------------------------------ #
    # 租约
    # ------------------------------------------------------------------ #
    @app.post("/api/lease/acquire")
    def lease_acquire():
        body = json_body()
        host_id = require_host(body)
        try:
            lease = leases.acquire(host_id)
        except LeaseError as err:
            log_event("lease-denied", str(err), host_id=host_id)
            raise
        log_event(
            "lease-acquired",
            f"主机 {host_id} 领到第 {lease.epoch} 代写权",
            host_id=host_id,
            epoch=lease.epoch,
            token=lease.token,
        )
        return jsonify({"lease": lease.to_dict(clock())}), 201

    @app.post("/api/lease/renew")
    def lease_renew():
        body = json_body()
        host_id = require_host(body)
        token = str(body.get("lease_token", "")).strip()
        if not token:
            raise ApiError(400, "缺少 lease_token")
        try:
            lease = leases.renew(host_id, token)
        except LeaseError as err:
            log_event("lease-denied", str(err), host_id=host_id)
            raise
        log_event(
            "lease-renewed",
            f"主机 {host_id} 续租成功（第 {lease.epoch} 代，token 不变）",
            host_id=host_id,
            epoch=lease.epoch,
            token=lease.token,
        )
        return jsonify({"lease": lease.to_dict(clock())})

    @app.get("/api/state")
    def get_state():
        with state_lock:
            return jsonify(
                {
                    "server_time": clock(),
                    "lease": leases.status(),
                    "pending_writes": [w.to_dict() for w in pending.values()],
                    "blocks": [vars(v) for v in store.list_blocks()],
                    # 正常为 0；非 0 表示有组提交意图等待重启恢复补齐。
                    "pending_group_intents": store.pending_intent_count(),
                    "events": list(event_log),
                }
            )

    # ------------------------------------------------------------------ #
    # 两阶段写入
    # ------------------------------------------------------------------ #
    @app.post("/api/writes/prepare")
    def prepare_write():
        nonlocal tx_counter
        body = json_body()
        host_id = require_host(body)
        token = str(body.get("lease_token", "")).strip()
        if not token:
            raise ApiError(400, "缺少 lease_token")
        block_id, raw = decode_block_data(body)

        # 受理时必须持有有效租约，并把 token 固化到事务上。
        try:
            lease = leases.validate(host_id, token)
        except LeaseError as err:
            log_event("write-denied", f"受理被拒：{err}", host_id=host_id)
            raise

        with state_lock:
            tx_counter += 1
            tx_id = f"tx-{clock():.0f}-{tx_counter}-{uuid.uuid4().hex[:6]}"
            now = clock()
            tx = PendingWrite(
                transaction_id=tx_id,
                block_id=block_id,
                data_b64=base64.b64encode(raw).decode("ascii"),
                host_id=host_id,
                lease_token=lease.token,
                lease_epoch=lease.epoch,
                state="accepted",
                prepared_at=now,
                updated_at=now,
            )
            pending[tx_id] = tx
        log_event(
            "write-prepared",
            f"主机 {host_id} 对块 {block_id} 的写入已受理（{len(raw)} 字节），"
            f"绑定第 {lease.epoch} 代租约",
            host_id=host_id,
            transaction_id=tx_id,
            block_id=block_id,
            epoch=lease.epoch,
        )
        return jsonify({"transaction": tx.to_dict()}), 201

    def _decode_body_data(body: dict) -> bytes:
        """从请求体的 data（文本）或 data_b64（base64）取出块内容。"""
        if "data_b64" in body:
            try:
                raw = base64.b64decode(body["data_b64"], validate=True)
            except Exception as exc:  # noqa: BLE001
                raise ApiError(400, f"data_b64 不是合法 base64：{exc}") from exc
        elif "data" in body:
            if not isinstance(body["data"], str):
                raise ApiError(400, "data 必须是字符串")
            raw = body["data"].encode("utf-8")
        else:
            raise ApiError(400, "缺少 data（文本）或 data_b64（base64）字段")
        if len(raw) == 0:
            raise ApiError(400, "数据块内容不能为空")
        if len(raw) > MAX_DATA_BYTES:
            raise ApiError(400, f"数据块超过 {MAX_DATA_BYTES} 字节上限")
        return raw

    def _get_tx(tx_id: str) -> PendingWrite | GroupWrite:
        tx = pending.get(tx_id)
        if tx is None:
            raise ApiError(404, f"事务 {tx_id} 不存在或已结束")
        return tx

    def _check_tx_owner(tx: PendingWrite | GroupWrite, body: dict) -> None:
        host_id = require_host(body)
        if tx.host_id != host_id:
            raise ApiError(
                403, f"事务 {tx.transaction_id} 属于主机 {tx.host_id}"
            )

    def _tx_label(tx: PendingWrite | GroupWrite) -> str:
        if isinstance(tx, GroupWrite):
            return "双块组 [" + ", ".join(tx.block_ids) + "]"
        return f"块 {tx.block_id}"

    @app.post("/api/writes/<tx_id>/pause")
    def pause_write(tx_id: str):
        body = json_body()
        with state_lock:
            tx = _get_tx(tx_id)
            _check_tx_owner(tx, body)
            if tx.state == "paused":
                raise ApiError(409, "该写入已经处于暂停状态")
            tx.state = "paused"
            tx.updated_at = clock()
        log_event(
            "write-paused",
            f"主机 {tx.host_id} 在提交前暂停了对{_tx_label(tx)}的写入",
            host_id=tx.host_id,
            transaction_id=tx_id,
            block_id=tx.block_id if isinstance(tx, PendingWrite) else None,
            block_ids=getattr(tx, "block_ids", None),
        )
        return jsonify({"transaction": tx.to_dict()})

    @app.post("/api/writes/<tx_id>/resume")
    def resume_write(tx_id: str):
        body = json_body()
        with state_lock:
            tx = _get_tx(tx_id)
            _check_tx_owner(tx, body)
            if tx.state != "paused":
                raise ApiError(409, "该写入未处于暂停状态，无需继续")
            tx.state = "accepted"
            tx.updated_at = clock()
        log_event(
            "write-resumed",
            f"主机 {tx.host_id} 继续了对{_tx_label(tx)}的暂停写入（尚未提交）",
            host_id=tx.host_id,
            transaction_id=tx_id,
            block_id=tx.block_id if isinstance(tx, PendingWrite) else None,
            block_ids=getattr(tx, "block_ids", None),
        )
        return jsonify({"transaction": tx.to_dict()})

    @app.post("/api/writes/<tx_id>/abort")
    def abort_write(tx_id: str):
        body = json_body()
        with state_lock:
            tx = _get_tx(tx_id)
            _check_tx_owner(tx, body)
            pending.pop(tx_id, None)
        log_event(
            "write-aborted",
            f"主机 {tx.host_id} 放弃了对{_tx_label(tx)}的写入",
            host_id=tx.host_id,
            transaction_id=tx_id,
            block_id=tx.block_id if isinstance(tx, PendingWrite) else None,
            block_ids=getattr(tx, "block_ids", None),
        )
        return jsonify({"aborted": tx_id})

    # ------------------------------------------------------------------ #
    # 双块（更新组）写入
    # ------------------------------------------------------------------ #
    @app.get("/api/blocks/read-snapshot")
    def read_snapshot():
        raw_ids = request.args.get("block_ids", "")
        block_ids = [part.strip() for part in raw_ids.split(",") if part.strip()]
        if not block_ids:
            raise ApiError(400, "缺少 block_ids，例如 ?block_ids=vol1.dir,vol1.bitmap")
        if len(block_ids) < GROUP_SIZE:
            raise ApiError(400, f"同一时点快照读至少需要 {GROUP_SIZE} 个块")
        nonlocal snapshot_counter  # noqa: F824 - 读取并递增快照号
        # 同一次调用只取一个快照号，两块内容与版本天然属于同一时点。
        results = store.read_snapshot(block_ids)
        with state_lock:
            snapshot_counter += 1
            snapshot_id = f"snap-{snapshot_counter}-{uuid.uuid4().hex[:6]}"
        blocks = []
        for version, raw in results:
            try:
                text = raw.decode("utf-8")
                text_ok = True
            except UnicodeDecodeError:
                text, text_ok = None, False
            blocks.append(
                {
                    "block_id": version.block_id,
                    "version": vars(version),
                    "size": len(raw),
                    "data": text if text_ok else None,
                    "data_b64": base64.b64encode(raw).decode("ascii"),
                }
            )
        log_event(
            "snapshot-read",
            f"同一时点读取 {len(blocks)} 个块："
            + "，".join(
                f"{b['block_id']} v{b['version']['version']}" for b in blocks
            ),
            snapshot_id=snapshot_id,
            block_ids=block_ids,
        )
        return jsonify(
            {
                "snapshot_id": snapshot_id,
                "server_time": clock(),
                "blocks": blocks,
            }
        )

    @app.post("/api/writes/prepare-group")
    def prepare_group_write():
        nonlocal tx_counter
        body = json_body()
        host_id = require_host(body)
        token = str(body.get("lease_token", "")).strip()
        if not token:
            raise ApiError(400, "缺少 lease_token")
        raw_blocks = body.get("blocks")
        if not isinstance(raw_blocks, list) or len(raw_blocks) < GROUP_SIZE:
            raise ApiError(
                400, f"blocks 必须是至少 {GROUP_SIZE} 项的数组"
            )
        parsed: list[tuple[str, int, bytes]] = []
        seen: set[str] = set()
        for item in raw_blocks:
            if not isinstance(item, dict):
                raise ApiError(400, "blocks 的每一项必须是对象")
            block_id = str(item.get("block_id", "")).strip()
            BlockStore.validate_block_id(block_id)
            if block_id in seen:
                raise ApiError(400, f"块 {block_id} 在组内重复")
            seen.add(block_id)
            expected = item.get("expected_version")
            if (
                not isinstance(expected, int)
                or isinstance(expected, bool)
                or expected < 1
            ):
                raise ApiError(
                    400,
                    f"块 {block_id} 缺少合法的 expected_version"
                    "（应为读取时拿到的正整数版本号）",
                )
            parsed.append((block_id, expected, _decode_body_data(item)))

        try:
            lease = leases.validate(host_id, token)
        except LeaseError as err:
            log_event("write-denied", f"组受理被拒：{err}", host_id=host_id)
            raise

        # 只允许更新已有的块：模拟虚机改写的是卷上现有的目录块与位图。
        missing = [
            block_id
            for block_id, _, _ in parsed
            if store.latest_version(block_id) is None
        ]
        if missing:
            raise BlocksMissing(missing)

        with state_lock:
            tx_counter += 1
            tx_id = f"txg-{clock():.0f}-{tx_counter}-{uuid.uuid4().hex[:6]}"
            now = clock()
            tx = GroupWrite(
                transaction_id=tx_id,
                blocks_b64=[
                    (block_id, expected, base64.b64encode(raw).decode("ascii"))
                    for block_id, expected, raw in parsed
                ],
                host_id=host_id,
                lease_token=lease.token,
                lease_epoch=lease.epoch,
                state="accepted",
                prepared_at=now,
                updated_at=now,
                snapshot_id=str(body.get("snapshot_id") or "") or None,
            )
            pending[tx_id] = tx
        log_event(
            "write-prepared",
            f"主机 {host_id} 的双块更新已受理："
            + "，".join(
                f"{block_id}（基于 v{expected}）" for block_id, expected, _ in parsed
            )
            + f"，绑定第 {lease.epoch} 代租约",
            host_id=host_id,
            transaction_id=tx_id,
            block_ids=[block_id for block_id, _, _ in parsed],
            epoch=lease.epoch,
        )
        return jsonify({"transaction": tx.to_dict()}), 201

    def _commit_group(tx_id: str, tx: GroupWrite) -> list:
        try:
            versions = store.commit_group(
                [
                    BlockWrite(
                        block_id=block_id,
                        expected_version=expected,
                        data=base64.b64decode(data_b64),
                    )
                    for block_id, expected, data_b64 in tx.blocks_b64
                ],
                lease_token=tx.lease_token,
                host_id=tx.host_id,
                transaction_id=tx_id,
                now=clock(),
            )
        except BlockConflict as err:
            # 整组驳回：卷上没有任何一块被改动；事务终结，需重新读取后重试。
            pending.pop(tx_id, None)
            log_event(
                "write-conflict",
                f"事务 {tx_id} 双块更新被驳回：{err}"
                + "（本次修改均未生效）",
                host_id=tx.host_id,
                transaction_id=tx_id,
                block_ids=tx.block_ids,
                conflict_blocks=err.conflicts,
                epoch=tx.lease_epoch,
            )
            raise ApiError(
                409,
                f"双块更新被整组驳回：{err}；本次修改均未生效",
                {
                    "transaction_id": tx_id,
                    "conflict_blocks": err.conflicts,
                    "block_ids": tx.block_ids,
                },
            ) from err
        pending.pop(tx_id, None)
        log_event(
            "write-committed",
            f"主机 {tx.host_id} 双块更新提交成功："
            + "，".join(
                f"{v.block_id} → v{v.version}" for v in versions
            )
            + f"（同一组 {versions[0].group_id}，第 {tx.lease_epoch} 代租约）",
            host_id=tx.host_id,
            transaction_id=tx_id,
            block_ids=[v.block_id for v in versions],
            group_id=versions[0].group_id,
            versions={v.block_id: v.version for v in versions},
        )
        return versions

    @app.post("/api/writes/<tx_id>/commit")
    def commit_write(tx_id: str):
        with state_lock:
            tx = _get_tx(tx_id)
            body = json_body()
            _check_tx_owner(tx, body)
            if tx.state == "paused":
                raise ApiError(409, "写入仍处于暂停状态，请先 resume 再提交")

            # 提交瞬间重新校验受理时固化的 token —— 核心栅栏逻辑。
            try:
                leases.validate(tx.host_id, tx.lease_token)
            except LeaseError as err:
                pending.pop(tx_id, None)
                log_event(
                    "write-fenced",
                    f"事务 {tx_id} 提交被拒：{err}（{_tx_label(tx)} 未改动）",
                    host_id=tx.host_id,
                    transaction_id=tx_id,
                    block_id=tx.block_id if isinstance(tx, PendingWrite) else None,
                    block_ids=getattr(tx, "block_ids", None),
                    epoch=tx.lease_epoch,
                )
                details = {
                    "transaction_id": tx_id,
                    "bound_lease_token": tx.lease_token,
                    "bound_epoch": tx.lease_epoch,
                }
                if isinstance(tx, PendingWrite):
                    details["block_id"] = tx.block_id
                else:
                    details["block_ids"] = tx.block_ids
                raise ApiError(
                    409,
                    f"租约失效，写入被拒绝：{err}",
                    details,
                ) from err

            if isinstance(tx, GroupWrite):
                versions = _commit_group(tx_id, tx)
                version_dicts = [vars(v) for v in versions]
            else:
                raw = base64.b64decode(tx.data_b64)
                version = store.commit(
                    tx.block_id,
                    raw,
                    lease_token=tx.lease_token,
                    host_id=tx.host_id,
                    transaction_id=tx_id,
                    now=clock(),
                )
                pending.pop(tx_id, None)
                version_dicts = [vars(version)]

        if isinstance(tx, GroupWrite):
            return jsonify(
                {
                    "committed": True,
                    "transaction_id": tx_id,
                    "group_id": versions[0].group_id,
                    "versions": version_dicts,
                }
            ), 201

        version = version_dicts[0]
        log_event(
            "write-committed",
            f"主机 {tx.host_id} 提交成功：块 {tx.block_id} 生成 v{version['version']}"
            f"（{version['size']} 字节，第 {tx.lease_epoch} 代租约）",
            host_id=tx.host_id,
            transaction_id=tx_id,
            block_id=tx.block_id,
            version=version["version"],
        )
        return jsonify(
            {
                "committed": True,
                "transaction_id": tx_id,
                "version": version,
            }
        ), 201

    # ------------------------------------------------------------------ #
    # 读取：只返回读取开始时最近一次确认的完整内容
    # ------------------------------------------------------------------ #
    @app.get("/api/blocks/<block_id>/read")
    def read_block(block_id: str):
        # 读取开始即固定版本：read_latest 内部先取 meta 中的版本号，
        # 再读对应的不可变版本文件。
        result = store.read_latest(block_id)
        if result is None:
            raise ApiError(404, f"块 {block_id} 还没有任何已确认内容")
        version, raw = result
        # 尝试按 utf-8 文本展示，失败则只回 base64。
        try:
            text = raw.decode("utf-8")
            text_ok = True
        except UnicodeDecodeError:
            text, text_ok = None, False
        log_event(
            "block-read",
            f"读取块 {block_id}：返回读取开始时的最新确认版 v{version.version}",
            block_id=block_id,
            version=version.version,
        )
        return Response(
            json.dumps(
                {
                    "version": vars(version),
                    "size": len(raw),
                    "data": text if text_ok else None,
                    "data_b64": base64.b64encode(raw).decode("ascii"),
                },
                ensure_ascii=False,
            ),
            status=200,
            mimetype="application/json",
        )

    return app
