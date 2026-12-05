"""到新网关的 h2 连接池：连续批次沿同一条 HTTP/2 连接复用。

复用前置条件（题面）：这条连接上存在**匹配且仍在有效期内**的 PING ACK。
- ACK 仍有效（now - last_ping_ack_at <= ping_ack_ttl_seconds）：直接复用，
  不再等待探活；
- 否则在发送前发 PING 并在 ``probe_timeout_seconds`` 内等待匹配 ACK；
- 探活失败（超时 / EOF / RST / GOAWAY / 协议错误）：摘除旧连接并新建一条，
  新连接同样要先通过 PING 探活；仍失败则本批评为未发送（not_sent）。

池按目标 URL 各维护至多一条连接（本联调环境只有一个新网关）。
连接编号（connection_no）在池内单调递增，随响应返回给 CI，便于核对复用情况。
"""

from __future__ import annotations

import itertools
import logging
import threading
import time
from dataclasses import dataclass
from typing import Optional

from .h2_session import H2ClientSession, PingResult

log = logging.getLogger("relay.pool")


@dataclass
class PooledConnection:
    connection_no: int
    target: str
    session: H2ClientSession
    created_at_monotonic: float
    # 本连接上已完成的批次数（用于核对复用）。
    batches_completed: int = 0


@dataclass
class AcquireResult:
    """一次获取可用连接的结果。"""

    pooled: Optional[PooledConnection]
    reused: bool
    waited_for_probe: bool
    probe: PingResult | None
    attempts: list[dict]
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.pooled is not None


class H2ConnectionPool:
    def __init__(self, *, connect_timeout: float = 5.0) -> None:
        self._lock = threading.RLock()
        # 每个目标 URL 至多一条活跃连接；连接本身的发送由调用方串行化。
        self._conns: dict[str, PooledConnection] = {}
        self._counter = itertools.count(1)
        self._connect_timeout = connect_timeout

    # ------------------------------------------------------------------ #
    def acquire(
        self,
        target: str,
        *,
        probe_timeout_seconds: float,
        ping_ack_ttl_seconds: float,
    ) -> AcquireResult:
        """返回一条通过 PING 探活、可立即发送的连接；失败时 error 给出原因。"""
        attempts: list[dict] = []

        with self._lock:
            pooled = self._conns.get(target)
            if pooled is not None and pooled.session.is_open():
                # 复用前确认存在匹配且仍有效的 PING ACK。
                if pooled.session.has_fresh_ping_ack(ping_ack_ttl_seconds):
                    log.info(
                        "reuse conn #%s to %s (fresh PING ACK, ttl=%ss, rtt=%ss)",
                        pooled.connection_no, target, ping_ack_ttl_seconds,
                        pooled.session.last_ping_rtt_seconds,
                    )
                    return AcquireResult(
                        pooled=pooled, reused=True, waited_for_probe=False,
                        probe=None, attempts=attempts,
                    )
                # ACK 缺失/过期：在旧连接上探活；失败再换连接。
                probe = pooled.session.ping_and_wait(probe_timeout_seconds)
                attempts.append({
                    "connection_no": pooled.connection_no,
                    "phase": "probe_existing",
                    "ok": probe.ok,
                    "failure_reason": probe.failure_reason,
                    "elapsed_seconds": probe.elapsed_seconds,
                })
                if probe.ok:
                    log.info(
                        "reuse conn #%s after fresh PING probe (rtt=%ss)",
                        pooled.connection_no, probe.elapsed_seconds,
                    )
                    return AcquireResult(
                        pooled=pooled, reused=True, waited_for_probe=True,
                        probe=probe, attempts=attempts,
                    )
                log.warning(
                    "probe failed on pooled conn #%s (%s); replacing connection",
                    pooled.connection_no, probe.failure_reason,
                )
                self._evict_locked(target)
            elif pooled is not None:
                attempts.append({
                    "connection_no": pooled.connection_no,
                    "phase": "probe_existing",
                    "ok": False,
                    "failure_reason": pooled.session.dead_reason or "connection_closed",
                    "elapsed_seconds": None,
                })
                self._evict_locked(target)

            # 新建连接并探活（最多一条新连接；连不上则本批未发送）。
            connection_no = next(self._counter)
            session = H2ClientSession(target, connect_timeout=self._connect_timeout)
            try:
                session.connect()
            except OSError as exc:
                attempts.append({
                    "connection_no": connection_no,
                    "phase": "connect_new",
                    "ok": False,
                    "failure_reason": "connect_failed",
                    "detail": repr(exc),
                    "elapsed_seconds": None,
                })
                return AcquireResult(
                    pooled=None, reused=False, waited_for_probe=False,
                    probe=None, attempts=attempts,
                    error=f"connect failed: {exc!r}",
                )
            attempts.append({
                "connection_no": connection_no,
                "phase": "connect_new",
                "ok": True,
                "failure_reason": None,
                "elapsed_seconds": None,
            })

            probe = session.ping_and_wait(probe_timeout_seconds)
            attempts.append({
                "connection_no": connection_no,
                "phase": "probe_new",
                "ok": probe.ok,
                "failure_reason": probe.failure_reason,
                "elapsed_seconds": probe.elapsed_seconds,
            })
            if not probe.ok:
                session.close()
                return AcquireResult(
                    pooled=None, reused=False, waited_for_probe=True,
                    probe=probe, attempts=attempts,
                    error=f"probe failed on new connection: {probe.failure_reason}",
                )

            pooled = PooledConnection(
                connection_no=connection_no,
                target=target,
                session=session,
                created_at_monotonic=time.monotonic(),
            )
            self._conns[target] = pooled
            log.info("opened new pooled conn #%s to %s", connection_no, target)
            return AcquireResult(
                pooled=pooled, reused=False, waited_for_probe=True,
                probe=probe, attempts=attempts,
            )

    # ------------------------------------------------------------------ #
    def report_batch_finished(self, target: str, connection_no: int) -> None:
        with self._lock:
            pooled = self._conns.get(target)
            if pooled is not None and pooled.connection_no == connection_no:
                pooled.batches_completed += 1

    def evict(self, target: str, connection_no: int, reason: str) -> None:
        """发送过程中断线后摘除连接（本批不再重发）。"""
        with self._lock:
            pooled = self._conns.get(target)
            if pooled is not None and pooled.connection_no == connection_no:
                log.warning(
                    "evicting conn #%s to %s: %s", connection_no, target, reason
                )
                pooled.session.mark_unhealthy(reason)
                self._evict_locked(target)

    def _evict_locked(self, target: str) -> None:
        pooled = self._conns.pop(target, None)
        if pooled is not None:
            pooled.session.close()

    def snapshot(self) -> list[dict]:
        """供健康/调试接口查看池状态。"""
        with self._lock:
            out = []
            for target, pooled in self._conns.items():
                s = pooled.session
                out.append({
                    "target": target,
                    "connection_no": pooled.connection_no,
                    "healthy": s.is_open(),
                    "dead_reason": s.dead_reason,
                    "last_ping_ack_at": s.last_ping_ack_at,
                    "last_ping_rtt_seconds": s.last_ping_rtt_seconds,
                    "next_stream_id": s._next_stream_id,
                    "batches_completed": pooled.batches_completed,
                })
            return out

    def close_all(self) -> None:
        with self._lock:
            for target in list(self._conns):
                self._evict_locked(target)


# 进程级单例：CI 连续批次在同一个 FastAPI 进程内复用连接。
_pool_singleton: H2ConnectionPool | None = None
_pool_lock = threading.Lock()


def get_pool() -> H2ConnectionPool:
    global _pool_singleton
    if _pool_singleton is None:
        with _pool_lock:
            if _pool_singleton is None:
                _pool_singleton = H2ConnectionPool()
    return _pool_singleton


def reset_pool() -> H2ConnectionPool:
    """测试专用：丢弃单例并关闭其中全部连接。"""
    global _pool_singleton
    with _pool_lock:
        if _pool_singleton is not None:
            _pool_singleton.close_all()
        _pool_singleton = H2ConnectionPool()
        return _pool_singleton
