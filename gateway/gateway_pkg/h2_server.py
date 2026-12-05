"""基于 h2 的 HTTP/2 (h2c prior-knowledge) 上报网关。

为什么不用 uvicorn/ASGI：本次联调需要在协议帧层面精确复现
“扣住回执 -> 发 GOAWAY(last_stream_id) -> 断开”和“直接断开（无 GOAWAY）”，
标准 ASGI 服务器无法暴露/控制这些帧。

每个 TCP 连接一个线程，连接内用 ``h2.connection.H2Connection`` 手动驱动。
每完整收到一条流（END_STREAM）就向账本写入一笔；故障模式决定是否回回执、
何时发 GOAWAY / 硬断开。
"""

from __future__ import annotations

import json
import logging
import socket
import struct
import threading
from typing import Any

from h2 import events as h2_events
from h2.config import H2Configuration
from h2.connection import H2Connection

from .fault import FaultState
from .ledger import Ledger

log = logging.getLogger("gateway.h2")

REPORT_PATH = "/v1/build-reports"
# 本地联调响应都很小；读取空闲超时仅用于兜底，正常流程客户端会主动关闭。
READ_TIMEOUT_SECONDS = 30.0


class H2IngestServer:
    def __init__(
        self,
        host: str,
        port: int,
        ledger: Ledger,
        fault: FaultState,
        *,
        name: str = "h2-ingest",
    ) -> None:
        self.host = host
        self.port = port
        self.ledger = ledger
        self.fault = fault
        self.name = name
        self._sock: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._client_threads: set[threading.Thread] = set()
        self._threads_lock = threading.Lock()

    @property
    def actual_port(self) -> int:
        if self._sock is None:
            return self.port
        return self._sock.getsockname()[1]

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.listen(64)
        self._sock = sock
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._accept_loop, name=f"{self.name}-accept", daemon=True
        )
        self._thread.start()
        log.info("%s listening on %s:%s (h2c)", self.name, self.host, self.actual_port)

    def stop(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass

    def _accept_loop(self) -> None:
        assert self._sock is not None
        while not self._stop.is_set():
            try:
                client, addr = self._sock.accept()
            except OSError:
                return
            t = threading.Thread(
                target=self._handle_connection,
                args=(client, addr),
                name=f"{self.name}-conn-{addr[1]}",
                daemon=True,
            )
            with self._threads_lock:
                self._client_threads.add(t)
            t.start()

    # ------------------------------------------------------------------ #
    # 连接处理
    # ------------------------------------------------------------------ #
    def _handle_connection(self, sock: socket.socket, addr: tuple[str, int]) -> None:
        config = H2Configuration(client_side=False, header_encoding="utf-8")
        conn = H2Connection(config=config)
        conn.initiate_connection()  # 服务端 SETTINGS
        try:
            sock.sendall(conn.data_to_send())
        except OSError:
            sock.close()
            return

        sock.settimeout(READ_TIMEOUT_SECONDS)
        stream_states: dict[int, dict[str, Any]] = {}
        try:
            while not self._stop.is_set():
                try:
                    data = sock.recv(65535)
                except socket.timeout:
                    # 空闲兜底：继续等（对端可能只是慢），由进程退出/对端关闭收尾。
                    continue
                except OSError as exc:
                    log.info("conn %s recv error: %r", addr, exc)
                    break
                if not data:
                    break

                try:
                    events = conn.receive_data(data)
                except Exception as exc:  # h2 协议错误
                    log.warning("conn %s h2 receive failed: %r", addr, exc)
                    break

                action: str | None = None
                for event in events:
                    action = self._handle_event(event, conn, stream_states, sock)
                    if action is not None:
                        break

                if action == "close-hard":
                    # 立即断连，不再刷任何帧（模拟网关直接断开）。
                    break
                self._flush(conn, sock)
                if action == "close-goaway":
                    break
        finally:
            try:
                sock.close()
            except OSError:
                pass
            with self._threads_lock:
                pass  # 线程自行结束；集合清理在下方回调不必要，daemon 即可

    def _handle_event(
        self,
        event: Any,
        conn: H2Connection,
        stream_states: dict[int, dict[str, Any]],
        sock: socket.socket,
    ) -> str | None:
        if isinstance(event, h2_events.RequestReceived):
            headers = {k.lower(): v for k, v in event.headers}
            stream_states[event.stream_id] = {"headers": headers, "body": bytearray()}
            return None

        if isinstance(event, h2_events.DataReceived):
            state = stream_states.get(event.stream_id)
            if state is not None:
                state["body"].extend(event.data)
            try:
                conn.acknowledge_received_data(len(event.data), event.stream_id)
            except Exception:
                pass
            return None

        if isinstance(event, h2_events.StreamReset):
            stream_states.pop(event.stream_id, None)
            return None

        if isinstance(event, h2_events.StreamEnded):
            state = stream_states.pop(event.stream_id, None)
            if state is None:
                return None
            return self._complete_stream(event.stream_id, state, conn, sock)

        # SettingsAck / RemoteSettingsChanged / WindowUpdated / GoAwayReceived 等忽略。
        return None

    # ------------------------------------------------------------------ #
    # 一条上报完整到达：入账 + 按故障模式响应
    # ------------------------------------------------------------------ #
    def _complete_stream(
        self,
        stream_id: int,
        state: dict[str, Any],
        conn: H2Connection,
        sock: socket.socket,
    ) -> str | None:
        headers: dict[str, str] = state["headers"]
        body = bytes(state["body"])
        path = headers.get(":path", "").split("?", 1)[0]

        if path != REPORT_PATH:
            self._send_json(
                conn,
                sock,
                stream_id,
                404,
                {"ok": False, "error": f"unknown path: {path}"},
            )
            return None

        batch_id = headers.get("x-batch-id") or f"batch-{self.ledger.generation}"
        item_id = headers.get("x-item-id") or f"item-stream-{stream_id}"
        fault = self.fault.get()
        mode = fault["mode"]

        # 关键：网关每受理一项就入账一笔。回执是否发出不影响入账。
        entry = self.ledger.record(
            batch_id=batch_id,
            item_id=item_id,
            stream_id=stream_id,
            body=body,
            mode=mode,
            detail={
                "path": path,
                "content_type": headers.get("content-type"),
                "x_resend_of_stream": headers.get("x-resend-of-stream"),
            },
        )
        log.info(
            "ledger entry id=%s gen=%s batch=%s item=%s stream=%s bytes=%s mode=%s",
            entry["id"],
            self.ledger.generation,
            batch_id,
            item_id,
            stream_id,
            entry["body_bytes"],
            mode,
        )

        if mode == "normal" or mode == "disconnect_after_receipts":
            receipt = {
                "ok": True,
                "accepted": True,
                "ledger_id": entry["id"],
                "generation": self.ledger.generation,
                "batch_id": batch_id,
                "item_id": item_id,
                "stream_id": stream_id,
                "body_bytes": entry["body_bytes"],
            }
            self._send_json(conn, sock, stream_id, 200, receipt)
            self.ledger.mark_receipt_sent(entry["id"])
            if mode == "disconnect_after_receipts":
                drop_after = fault.get("drop_after_stream_id")
                if drop_after is not None and stream_id >= int(drop_after):
                    # 回执已发出后硬断开（无 GOAWAY）：客户端应保留到手回执，
                    # 其余流标记待核对且本批不重发。
                    try:
                        sock.setsockopt(
                            socket.SOL_SOCKET,
                            socket.SO_LINGER,
                            struct.pack("ii", 1, 0),
                        )
                    except OSError:
                        pass
                    log.info(
                        "hard disconnect after receipt on stream %s (no GOAWAY)",
                        stream_id,
                    )
                    return "close-hard"
            return None

        if mode == "hold_goaway":
            last = fault.get("goaway_last_stream_id")
            # 精确命中配置的最后流号：此前处理的流（含本流）回执全部扣住。
            if last is not None and stream_id == int(last):
                return self._send_goaway_and_close(conn, sock, int(last))
            # 未到触发流号：继续扣住回执，不响应。
            return None

        if mode == "disconnect":
            drop_after = fault.get("drop_after_stream_id")
            if drop_after is not None and stream_id >= int(drop_after):
                # 直接断开：设置 SO_LINGER=0 后 close，通常发出 RST，
                # 客户端只会看到 EOF/reset，收不到 GOAWAY。
                try:
                    sock.setsockopt(
                        socket.SOL_SOCKET,
                        socket.SO_LINGER,
                        struct.pack("ii", 1, 0),
                    )
                except OSError:
                    pass
                log.info("hard disconnect after stream %s (no GOAWAY)", stream_id)
                return "close-hard"

        return None

    def _send_goaway_and_close(
        self,
        conn: H2Connection,
        sock: socket.socket,
        last_stream_id: int,
    ) -> str:
        try:
            # h2 4.x：发送 GOAWAY 的高层 API 是 close_connection(...)。
            conn.close_connection(
                error_code=0,  # NO_ERROR：换版计划内断连
                additional_data=b"gateway-cutover: receipts-held",
                last_stream_id=last_stream_id,
            )
            self._flush(conn, sock)
            try:
                sock.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            log.info(
                "GOAWAY sent last_stream_id=%s after withholding receipts",
                last_stream_id,
            )
        except Exception as exc:  # pragma: no cover - 防御
            log.warning("send GOAWAY failed: %r", exc)
        return "close-goaway"

    # ------------------------------------------------------------------ #
    # 帧发送辅助
    # ------------------------------------------------------------------ #
    @staticmethod
    def _flush(conn: H2Connection, sock: socket.socket) -> None:
        data = conn.data_to_send()
        if data:
            sock.sendall(data)

    def _send_json(
        self,
        conn: H2Connection,
        sock: socket.socket,
        stream_id: int,
        status: int,
        obj: dict[str, Any],
    ) -> None:
        payload = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
        headers: list[tuple[str, str]] = [
            (":status", str(status)),
            ("content-type", "application/json; charset=utf-8"),
            ("content-length", str(len(payload))),
            ("x-ledger-id", str(obj.get("ledger_id", ""))),
        ]
        conn.send_headers(stream_id, headers, end_stream=False)
        conn.send_data(stream_id, payload, end_stream=True)
        self._flush(conn, sock)
