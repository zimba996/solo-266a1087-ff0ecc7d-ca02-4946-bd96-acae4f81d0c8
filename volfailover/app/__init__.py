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
from .storage import BlockStore, StorageError

try:  # 允许在未安装 Flask 的环境中仅使用 lease/storage 子模块跑语义测试
    from flask import Flask, Response, jsonify, render_template, request
except ModuleNotFoundError:  # pragma: no cover - 仅测试环境命中
    Flask = None  # type: ignore[assignment]

MAX_DATA_BYTES = 1 * 1024 * 1024  # 模拟数据块上限 1 MiB
EVENT_LOG_SIZE = 200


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
            "block_id": self.block_id,
            "size": len(base64.b64decode(self.data_b64)),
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
    leases = LeaseManager(ttl_seconds, clock)
    state_lock = RLock()
    pending: dict[str, PendingWrite] = {}
    event_log: deque[dict] = deque(maxlen=EVENT_LOG_SIZE)
    tx_counter = 0

    # ------------------------------------------------------------------ #
    def log_event(kind: str, message: str, **extra) -> None:
        event_log.appendleft(
            {"time": clock(), "kind": kind, "message": message, **extra}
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

    def decode_block_data(body: dict) -> tuple[str, bytes]:
        block_id = str(body.get("block_id", "")).strip()
        BlockStore.validate_block_id(block_id)
        # 同时支持 base64（data_b64，可写二进制）与文本（data，演示方便）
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
        return block_id, raw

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

    def _get_tx(tx_id: str) -> PendingWrite:
        tx = pending.get(tx_id)
        if tx is None:
            raise ApiError(404, f"事务 {tx_id} 不存在或已结束")
        return tx

    def _check_tx_owner(tx: PendingWrite, body: dict) -> None:
        host_id = require_host(body)
        if tx.host_id != host_id:
            raise ApiError(
                403, f"事务 {tx.transaction_id} 属于主机 {tx.host_id}"
            )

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
            f"主机 {tx.host_id} 在提交前暂停了对块 {tx.block_id} 的写入",
            host_id=tx.host_id,
            transaction_id=tx_id,
            block_id=tx.block_id,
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
            f"主机 {tx.host_id} 继续了对块 {tx.block_id} 的暂停写入（尚未提交）",
            host_id=tx.host_id,
            transaction_id=tx_id,
            block_id=tx.block_id,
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
            f"主机 {tx.host_id} 放弃了对块 {tx.block_id} 的写入",
            host_id=tx.host_id,
            transaction_id=tx_id,
            block_id=tx.block_id,
        )
        return jsonify({"aborted": tx_id})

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
                    f"事务 {tx_id} 提交被拒：{err}（块 {tx.block_id} 未改动）",
                    host_id=tx.host_id,
                    transaction_id=tx_id,
                    block_id=tx.block_id,
                    epoch=tx.lease_epoch,
                )
                raise ApiError(
                    409,
                    f"租约失效，写入被拒绝：{err}",
                    {
                        "transaction_id": tx_id,
                        "block_id": tx.block_id,
                        "bound_lease_token": tx.lease_token,
                        "bound_epoch": tx.lease_epoch,
                    },
                )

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

        log_event(
            "write-committed",
            f"主机 {tx.host_id} 提交成功：块 {tx.block_id} 生成 v{version.version}"
            f"（{version.size} 字节，第 {tx.lease_epoch} 代租约）",
            host_id=tx.host_id,
            transaction_id=tx_id,
            block_id=tx.block_id,
            version=version.version,
        )
        return jsonify(
            {
                "committed": True,
                "transaction_id": tx_id,
                "version": vars(version),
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
