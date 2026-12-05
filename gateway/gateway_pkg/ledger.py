"""SQLite 入账账本。

网关每完整受理一条上报流（一个 item）就写入一笔账，与是否向客户端
返回回执无关——旧网关扣住回执时，账仍然在，可供事后核对。
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS ledger_entries (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    recorded_at     TEXT    NOT NULL,
    generation      TEXT    NOT NULL,
    batch_id        TEXT,
    item_id         TEXT,
    stream_id       INTEGER,
    body_bytes      INTEGER NOT NULL,
    body_sha256     TEXT    NOT NULL,
    body_text       TEXT,
    scenario_mode   TEXT,
    receipt_sent    INTEGER NOT NULL DEFAULT 0,
    detail          TEXT
);
CREATE INDEX IF NOT EXISTS idx_ledger_batch ON ledger_entries(batch_id);
CREATE INDEX IF NOT EXISTS idx_ledger_item  ON ledger_entries(item_id);
CREATE INDEX IF NOT EXISTS idx_ledger_gen   ON ledger_entries(generation);
"""


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + (
        f".{int(time.time() * 1000) % 1000:03d}Z"
    )


class Ledger:
    """线程安全的 SQLite 账本（h2 连接线程 + FastAPI 管理线程共用）。"""

    def __init__(self, db_path: str, generation: str):
        self.generation = generation
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    def record(
        self,
        *,
        batch_id: str | None,
        item_id: str | None,
        stream_id: int,
        body: bytes,
        mode: str,
        detail: dict[str, Any] | None = None,
        receipt_sent: bool = False,
    ) -> dict[str, Any]:
        body_text = body.decode("utf-8", errors="replace")
        sha = hashlib.sha256(body).hexdigest()
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO ledger_entries
                    (recorded_at, generation, batch_id, item_id, stream_id,
                     body_bytes, body_sha256, body_text, scenario_mode,
                     receipt_sent, detail)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    _now_iso(),
                    self.generation,
                    batch_id,
                    item_id,
                    stream_id,
                    len(body),
                    sha,
                    body_text,
                    mode,
                    1 if receipt_sent else 0,
                    json.dumps(detail, ensure_ascii=False) if detail is not None else None,
                ),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM ledger_entries WHERE id = ?", (cur.lastrowid,)
            ).fetchone()
        return dict(row)

    def mark_receipt_sent(self, ledger_id: int) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE ledger_entries SET receipt_sent = 1 WHERE id = ?",
                (ledger_id,),
            )
            self._conn.commit()

    def query(
        self,
        *,
        batch_id: str | None = None,
        item_id: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM ledger_entries WHERE 1=1"
        params: list[Any] = []
        if batch_id:
            sql += " AND batch_id = ?"
            params.append(batch_id)
        if item_id:
            sql += " AND item_id = ?"
            params.append(item_id)
        sql += " ORDER BY id ASC LIMIT ?"
        params.append(max(1, min(int(limit), 2000)))
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    def stats(self) -> dict[str, Any]:
        with self._lock:
            total = self._conn.execute(
                "SELECT COUNT(*) AS c FROM ledger_entries"
            ).fetchone()["c"]
            by_mode = {
                r["scenario_mode"] or "unknown": r["c"]
                for r in self._conn.execute(
                    "SELECT scenario_mode, COUNT(*) AS c "
                    "FROM ledger_entries GROUP BY scenario_mode"
                ).fetchall()
            }
            receipts = self._conn.execute(
                "SELECT COUNT(*) AS c FROM ledger_entries WHERE receipt_sent = 1"
            ).fetchone()["c"]
            batches = [
                r["batch_id"]
                for r in self._conn.execute(
                    "SELECT DISTINCT batch_id FROM ledger_entries "
                    "WHERE batch_id IS NOT NULL ORDER BY batch_id"
                ).fetchall()
            ]
        return {
            "generation": self.generation,
            "total_entries": total,
            "receipts_sent": receipts,
            "receipts_withheld": total - receipts,
            "by_scenario_mode": by_mode,
            "batches": batches,
        }

    def close(self) -> None:
        with self._lock:
            self._conn.close()
