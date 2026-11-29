"""独占写租约（fencing token）管理。

关键规则：

* 同一时刻最多存在一把有效租约；
* 每次有主机「申请」到租约，``epoch`` 递增并生成新的 ``token``，
  token 即栅栏令牌（fencing token），旧 token 永远不可能再次生效；
* 「续租」不更换 token，只延长到期时间，因此同一笔已受理的写入
  在续租后仍可正常提交；
* 租约到期后不做任何后台清理，任何主机都可以直接申请获得新代次租约，
  即便旧主机还挂着暂停的写入；
* 已被新代次取代的旧 token 一律视为失效，即使时间上旧租约尚未到期。
"""

from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass
from typing import Callable, Optional


class LeaseError(Exception):
    """租约操作被拒绝（冲突、过期、token 无效等）。"""


@dataclass
class Lease:
    token: str
    epoch: int
    host_id: str
    acquired_at: float
    expires_at: float

    def is_active(self, now: float) -> bool:
        return now < self.expires_at

    def to_dict(self, now: float) -> dict:
        return {
            "token": self.token,
            "epoch": self.epoch,
            "host_id": self.host_id,
            "acquired_at": self.acquired_at,
            "expires_at": self.expires_at,
            "ttl_remaining": max(0.0, self.expires_at - now),
            "active": self.is_active(now),
        }


class LeaseManager:
    def __init__(self, ttl_seconds: float, clock: Callable[[], float]):
        self.ttl_seconds = float(ttl_seconds)
        self._clock = clock
        self._lock = threading.RLock()
        self._epoch = 0
        self._current: Optional[Lease] = None

    # ------------------------------------------------------------------ #
    # 内部判断
    # ------------------------------------------------------------------ #
    def _current_view(self, now: float) -> Optional[Lease]:
        """返回当前租约；若已到期则视为没有有效租约（但 token 仍保留可判失效）。"""
        if self._current is None:
            return None
        if self._current.is_active(now):
            return self._current
        return None

    # ------------------------------------------------------------------ #
    # 对外操作
    # ------------------------------------------------------------------ #
    def acquire(self, host_id: str) -> Lease:
        """申请独占写权。

        仅当没有任何有效租约（从未发放或已到期）时允许。发放即产生新代次，
        旧 token 立即失效。
        """
        now = self._clock()
        with self._lock:
            active = self._current_view(now)
            if active is not None:
                raise LeaseError(
                    f"写权当前由主机 {active.host_id} 独占"
                    f"（剩余 {active.expires_at - now:.1f}s），请等待租约到期"
                )
            self._epoch += 1
            lease = Lease(
                token=f"lease-e{self._epoch:06d}-{uuid.uuid4().hex[:10]}",
                epoch=self._epoch,
                host_id=host_id,
                acquired_at=now,
                expires_at=now + self.ttl_seconds,
            )
            self._current = lease
            return lease

    def renew(self, host_id: str, token: str) -> Lease:
        """续租：token 不变，只延长到期时间。"""
        now = self._clock()
        with self._lock:
            lease = self._require_lease(host_id, token, now)
            lease.expires_at = now + self.ttl_seconds
            return lease

    def validate(self, host_id: str, token: str) -> Lease:
        """校验某笔写入受理时拿到的 token 现在是否仍可用于提交。"""
        now = self._clock()
        with self._lock:
            return self._require_lease(host_id, token, now)

    def _require_lease(self, host_id: str, token: str, now: float) -> Lease:
        if self._current is None:
            raise LeaseError("租约失效：写权从未发放或已被回收")
        if self._current.token != token:
            # 旧代次租约：要么已到期被新主机领走，要么 token 对不上。
            if self._current.epoch >= self._extract_epoch(token):
                raise LeaseError(
                    "租约失效：写权已被新代次租约接管，旧写入被栅栏拒绝"
                )
            raise LeaseError("租约失效：令牌与当前写权不匹配")
        if self._current.host_id != host_id:
            raise LeaseError("租约失效：令牌不属于该主机")
        if not self._current.is_active(now):
            raise LeaseError("租约失效：租约已到期，请重新申请写权")
        return self._current

    @staticmethod
    def _extract_epoch(token: str) -> int:
        try:
            # token 形如 lease-e000003-ab12...
            return int(token.split("-")[1].lstrip("e") or "0")
        except (IndexError, ValueError):
            return 0

    def status(self) -> dict:
        now = self._clock()
        with self._lock:
            active = self._current_view(now)
            return {
                "ttl_seconds": self.ttl_seconds,
                "epoch": self._epoch,
                "current": active.to_dict(now) if active else None,
                "last_lease": self._current.to_dict(now) if self._current else None,
            }
