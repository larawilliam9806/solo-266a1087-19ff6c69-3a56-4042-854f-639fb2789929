"""HTTP/2 h2c 客户端会话（基于 h2，手动驱动帧）。

刻意不使用 httpx/hyper：补送判定依赖每条流的原始流号、服务端 GOAWAY 的
last_stream_id 以及“无 GOAWAY 直接断开”的区分，这些信息在高级客户端里
不可得。
"""

from __future__ import annotations

import logging
import socket
import time
from dataclasses import dataclass, field
from typing import Any, Iterable
from urllib.parse import urlparse

from h2 import events as h2_events
from h2.config import H2Configuration
from h2.connection import H2Connection

log = logging.getLogger("relay.h2")

REPORT_PATH = "/v1/build-reports"


@dataclass
class StreamReceipt:
    stream_id: int
    status: int | None = None
    headers: dict[str, str] = field(default_factory=dict)
    data: bytearray = field(default_factory=bytearray)
    ended: bool = False
    reset_error_code: int | None = None
    error: str | None = None


@dataclass
class ConnectionOutcome:
    target: str
    receipts: dict[int, StreamReceipt] = field(default_factory=dict)
    goaway_received: bool = False
    goaway_last_stream_id: int | None = None
    goaway_error_code: int | None = None
    goaway_additional_data: str | None = None
    disconnect_reason: str | None = None  # eof | reset | timeout | oserror | protocol
    disconnect_detail: str | None = None

    def receipted_stream_ids(self) -> list[int]:
        return sorted(
            sid
            for sid, r in self.receipts.items()
            if r.status is not None and 200 <= r.status < 300 and r.ended
        )


class H2ClientSession:
    """一条到网关的 h2c prior-knowledge 连接。"""

    def __init__(
        self,
        url: str,
        *,
        connect_timeout: float = 5.0,
        read_timeout: float = 15.0,
    ) -> None:
        parsed = urlparse(url)
        if parsed.scheme != "http":
            raise ValueError(
                f"本联调环境使用 h2c 明文 HTTP/2，请使用 http://host:port 形式，收到 {url!r}"
            )
        if not parsed.hostname:
            raise ValueError(f"无法解析 URL 主机: {url!r}")
        self.url = url.rstrip("/")
        self.host = parsed.hostname
        self.port = parsed.port or 80
        self.authority = parsed.netloc or f"{self.host}:{self.port}"
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self._sock: socket.socket | None = None
        self._conn: H2Connection | None = None

    # ------------------------------------------------------------------ #
    def connect(self) -> "H2ClientSession":
        self._sock = socket.create_connection(
            (self.host, self.port), timeout=self.connect_timeout
        )
        self._sock.settimeout(self.read_timeout)
        config = H2Configuration(client_side=True, header_encoding="utf-8")
        self._conn = H2Connection(config=config)
        # 客户端前置串 + SETTINGS 由 h2 排入 data_to_send。
        self._conn.initiate_connection()
        self._flush()
        log.info("h2c connected to %s (%s:%s)", self.url, self.host, self.port)
        return self

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        self._sock = None
        self._conn = None

    def __enter__(self) -> "H2ClientSession":
        return self.connect()

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def _flush(self) -> None:
        assert self._conn is not None and self._sock is not None
        data = self._conn.data_to_send()
        if data:
            self._sock.sendall(data)

    def send_report(
        self,
        stream_id: int,
        body: bytes,
        *,
        item_id: str,
        batch_id: str,
        content_type: str = "application/json",
        extra_headers: Iterable[tuple[str, str]] = (),
        path: str = REPORT_PATH,
    ) -> None:
        assert self._conn is not None
        headers: list[tuple[str, str]] = [
            (":method", "POST"),
            (":path", path),
            (":scheme", "http"),
            (":authority", self.authority),
            ("content-type", content_type),
            ("content-length", str(len(body))),
            ("x-batch-id", batch_id),
            ("x-item-id", item_id),
        ]
        headers.extend(extra_headers)
        # 有正文时 HEADERS 不结束流，由最后一个 DATA 帧带 END_STREAM。
        self._conn.send_headers(stream_id, headers, end_stream=(len(body) == 0))
        if body:
            # h2 不自动分片：单 DATA 帧不能超过对端 SETTINGS_MAX_FRAME_SIZE
            # （默认 16384），且受流/连接流控窗口约束。本任务批次合计 <=32KiB，
            # 默认窗口 65535 足够，这里按最大帧长切片并逐片 flush。
            max_frame = self._conn.max_outbound_frame_size
            offset = 0
            while offset < len(body):
                chunk = body[offset : offset + max_frame]
                is_last = offset + len(chunk) >= len(body)
                self._conn.send_data(stream_id, chunk, end_stream=is_last)
                self._flush()
                offset += len(chunk)

    # ------------------------------------------------------------------ #
    def read_batch(
        self,
        expected_stream_ids: list[int],
        *,
        max_seconds: float = 20.0,
    ) -> ConnectionOutcome:
        """读取整批响应，直到：全部期望流正常结束 / 收到 GOAWAY / 连接断开 / 超时。"""
        assert self._sock is not None and self._conn is not None
        outcome = ConnectionOutcome(target=self.url)
        for sid in expected_stream_ids:
            outcome.receipts[sid] = StreamReceipt(stream_id=sid)

        deadline = time.monotonic() + max_seconds
        while time.monotonic() < deadline:
            try:
                data = self._sock.recv(65535)
            except socket.timeout:
                outcome.disconnect_reason = "timeout"
                outcome.disconnect_detail = (
                    f"no frame within {self.read_timeout}s (overall {max_seconds}s)"
                )
                break
            except ConnectionResetError as exc:
                outcome.disconnect_reason = "reset"
                outcome.disconnect_detail = repr(exc)
                break
            except OSError as exc:
                outcome.disconnect_reason = "oserror"
                outcome.disconnect_detail = repr(exc)
                break

            if not data:
                outcome.disconnect_reason = "eof"
                break

            try:
                events = self._conn.receive_data(data)
            except Exception as exc:  # h2 帧/状态错误
                outcome.disconnect_reason = "protocol"
                outcome.disconnect_detail = repr(exc)
                break

            stop_after_batch = False
            for event in events:
                if isinstance(event, h2_events.ResponseReceived):
                    receipt = outcome.receipts.setdefault(
                        event.stream_id, StreamReceipt(event.stream_id)
                    )
                    hdrs = {k.lower(): v for k, v in event.headers}
                    receipt.headers = hdrs
                    status = hdrs.get(":status")
                    receipt.status = int(status) if status is not None else None
                elif isinstance(event, h2_events.DataReceived):
                    receipt = outcome.receipts.setdefault(
                        event.stream_id, StreamReceipt(event.stream_id)
                    )
                    receipt.data.extend(event.data)
                    try:
                        self._conn.acknowledge_received_data(
                            len(event.data), event.stream_id
                        )
                    except Exception:
                        pass
                elif isinstance(event, h2_events.StreamEnded):
                    receipt = outcome.receipts.setdefault(
                        event.stream_id, StreamReceipt(event.stream_id)
                    )
                    receipt.ended = True
                elif isinstance(event, h2_events.StreamReset):
                    receipt = outcome.receipts.setdefault(
                        event.stream_id, StreamReceipt(event.stream_id)
                    )
                    receipt.reset_error_code = event.error_code
                    receipt.error = f"STREAM_RESET error_code={event.error_code}"
                elif isinstance(event, h2_events.ConnectionTerminated):
                    # h2 4.x：对端 GOAWAY 以 ConnectionTerminated 事件送达，
                    # 携带 last_stream_id / error_code / additional_data。
                    outcome.goaway_received = True
                    outcome.goaway_last_stream_id = event.last_stream_id
                    ec = event.error_code
                    outcome.goaway_error_code = int(ec) if ec is not None else None
                    if event.additional_data:
                        outcome.goaway_additional_data = (
                            event.additional_data.decode("utf-8", errors="replace")
                        )
                    # GOAWAY 之后不会再有该连接上的新响应；本批事件已处理完。
                    stop_after_batch = True

            self._flush()

            if stop_after_batch:
                # 再尝试非阻塞地确认对端关闭？不必：判定所需信息已齐全。
                if outcome.disconnect_reason is None:
                    outcome.disconnect_reason = "goaway"
                break

            if all(
                r.ended and r.status is not None
                for r in outcome.receipts.values()
                if r.stream_id in expected_stream_ids
            ):
                break

        return outcome
