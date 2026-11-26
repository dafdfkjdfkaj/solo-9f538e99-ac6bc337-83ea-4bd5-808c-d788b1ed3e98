"""Receiver-side storage for the simulated NIC peer.

This module is deliberately separate from :mod:`sim_core`: in the deployed
topology it runs in its own process/container with its own SQLite file on an
independent volume.  Pages are durably recorded once per
``(order_uid, seq)``; duplicate posts only increment a counter so "received
once" is directly inspectable.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from typing import Any


class ReceiverError(Exception):
    status_code = 400


class Conflict(ReceiverError):
    status_code = 409


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=15)
    conn.row_factory = sqlite3.Row
    conn.isolation_level = None
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.DatabaseError:
        pass
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS received_pages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            arrival_no INTEGER NOT NULL,
            order_uid TEXT NOT NULL,
            seq INTEGER NOT NULL,
            page_id INTEGER NOT NULL,
            content TEXT NOT NULL,
            duplicate_posts INTEGER NOT NULL DEFAULT 0,
            first_received_at TEXT NOT NULL,
            last_post_at TEXT NOT NULL,
            UNIQUE(order_uid, seq)
        );

        CREATE TABLE IF NOT EXISTS receiver_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT NOT NULL,
            kind TEXT NOT NULL,
            message TEXT NOT NULL,
            detail_json TEXT
        );

        CREATE TABLE IF NOT EXISTS kv (
            key TEXT PRIMARY KEY,
            value TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_received_order
            ON received_pages(order_uid, seq);
        """
    )


def reset(conn: sqlite3.Connection) -> None:
    conn.executescript(
        "DROP TABLE IF EXISTS received_pages;"
        "DROP TABLE IF EXISTS receiver_events;"
        "DROP TABLE IF EXISTS kv;"
    )
    init_db(conn)


def add_event(conn: sqlite3.Connection, kind: str, message: str,
              detail: dict[str, Any] | None = None) -> None:
    conn.execute(
        "INSERT INTO receiver_events(ts, kind, message, detail_json) VALUES (?,?,?,?)",
        (now_iso(), kind, message, json.dumps(detail or {}, ensure_ascii=False)),
    )


def is_paused(conn: sqlite3.Connection) -> bool:
    row = conn.execute("SELECT value FROM kv WHERE key='pause_acks'").fetchone()
    return bool(row and row["value"] == "1")


def set_pause(conn: sqlite3.Connection, paused: Any) -> dict[str, Any]:
    if isinstance(paused, str):
        flag = paused.lower() in ("1", "true", "on", "yes")
    else:
        flag = bool(paused)
    conn.execute(
        """
        INSERT INTO kv(key,value) VALUES('pause_acks', ?)
        ON CONFLICT(key) DO UPDATE SET value=excluded.value
        """,
        ("1" if flag else "0"),
    )
    add_event(
        conn, "ack_pause",
        "回执已暂停：接收端仍会落盘，但暂不返回回执。" if flag
        else "回执已恢复：后续响应带回执，发送端也可对账补记。",
        {"pause_acks": flag},
    )
    conn.commit()
    return {"pause_acks": flag}


def persist_page(
    conn: sqlite3.Connection,
    order_uid: Any,
    seq: Any,
    page_id: Any,
    content: Any,
) -> dict[str, Any]:
    if not isinstance(order_uid, str) or not order_uid:
        raise ReceiverError("order_uid 必须是非空字符串")
    try:
        seq_i = int(seq)
        page_i = int(page_id)
    except (TypeError, ValueError) as exc:
        raise ReceiverError("seq/page_id 必须是整数") from exc
    if not 0 <= seq_i <= 3 or not 0 <= page_i <= 65535:
        raise ReceiverError("seq 必须在 0..3，page_id 必须合法")
    if not isinstance(content, str):
        raise ReceiverError("content 必须是文本")

    ts = now_iso()
    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT * FROM received_pages WHERE order_uid=? AND seq=?",
            (order_uid, seq_i),
        ).fetchone()

        if existing is not None:
            if existing["content"] != content:
                raise Conflict(
                    f"{order_uid}#{seq_i} 已落盘但重发正文不一致，拒绝覆盖"
                )
            conn.execute(
                "UPDATE received_pages SET duplicate_posts=duplicate_posts+1, "
                "last_post_at=? WHERE id=?",
                (ts, existing["id"]),
            )
            add_event(
                conn, "duplicate_ignored",
                f"{order_uid} 第 {seq_i + 1} 页 P{page_i:02d} 重复送达，只累加计数，不重复交付。",
                {"order_uid": order_uid, "seq": seq_i},
            )
            duplicate = True
            received_at = existing["first_received_at"]
            arrival_no = existing["arrival_no"]
        else:
            arrival_row = conn.execute(
                "SELECT COALESCE(MAX(arrival_no), 0) + 1 AS next_no FROM received_pages"
            ).fetchone()
            arrival_no = int(arrival_row["next_no"])
            cur = conn.execute(
                """
                INSERT INTO received_pages(
                    arrival_no, order_uid, seq, page_id, content,
                    duplicate_posts, first_received_at, last_post_at
                ) VALUES (?,?,?,?,?,0,?,?)
                """,
                (arrival_no, order_uid, seq_i, page_i, content, ts, ts),
            )
            add_event(
                conn, "page_received",
                f"实收顺序 #{arrival_no}：{order_uid} 第 {seq_i + 1} 页 P{page_i:02d} 已落盘。",
                {"arrival_no": arrival_no, "seq": seq_i, "page_id": page_i},
            )
            duplicate = False
            received_at = ts

        paused = is_paused(conn)
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    receipt = None
    if not paused:
        receipt = {
            "order_uid": order_uid,
            "seq": seq_i,
            "page_id": page_i,
            "received_at": received_at,
            "arrival_no": arrival_no,
        }
    return {
        "persisted": True,
        "duplicate": duplicate,
        "ack_held": paused,
        "receipt": receipt,
    }


def order_status(conn: sqlite3.Connection, order_uid: str) -> dict[str, Any]:
    """Durable reconciliation view: always lists persisted seqs.

    Restart recovery uses this to determine what the receiver safely has,
    independent of the operator's "pause receipts" switch.
    """
    rows = conn.execute(
        "SELECT arrival_no, seq, page_id, content, duplicate_posts, "
        "first_received_at, last_post_at "
        "FROM received_pages WHERE order_uid=? ORDER BY seq",
        (order_uid,),
    ).fetchall()
    return {
        "order_uid": order_uid,
        "pause_acks": is_paused(conn),
        "received": [dict(row) for row in rows],
        "received_seqs": [int(r["seq"]) for r in rows],
    }


def receipt_feed(conn: sqlite3.Connection, order_uid: str) -> dict[str, Any]:
    """Ordinary receipt channel: withheld entirely while acks are paused."""
    paused = is_paused(conn)
    if paused:
        return {"order_uid": order_uid, "pause_acks": True, "receipts": []}
    rows = conn.execute(
        "SELECT arrival_no, seq, page_id, first_received_at "
        "FROM received_pages WHERE order_uid=? ORDER BY seq",
        (order_uid,),
    ).fetchall()
    return {
        "order_uid": order_uid,
        "pause_acks": False,
        "receipts": [
            {
                "order_uid": order_uid,
                "seq": int(r["seq"]),
                "page_id": int(r["page_id"]),
                "arrival_no": int(r["arrival_no"]),
                "received_at": r["first_received_at"],
            }
            for r in rows
        ],
    }


def get_state(conn: sqlite3.Connection) -> dict[str, Any]:
    pages = [
        dict(row)
        for row in conn.execute(
            "SELECT * FROM received_pages ORDER BY arrival_no"
        ).fetchall()
    ]
    events = [
        dict(row)
        for row in conn.execute(
            "SELECT * FROM receiver_events ORDER BY id DESC LIMIT 30"
        ).fetchall()
    ]
    for event in events:
        raw = event.pop("detail_json", None)
        try:
            event["detail"] = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            event["detail"] = {}

    orders: dict[str, dict[str, Any]] = {}
    for p in pages:
        od = orders.setdefault(
            p["order_uid"],
            {"order_uid": p["order_uid"], "count": 0, "pages": []},
        )
        od["count"] += 1
        od["pages"].append(
            {"seq": p["seq"], "page_id": p["page_id"], "arrival_no": p["arrival_no"]}
        )

    return {
        "role": "receiver",
        "pause_acks": is_paused(conn),
        "pages": pages,
        "orders": list(orders.values()),
        "events": events,
        "stats": {
            "delivered_pages": len(pages),
            "duplicate_posts": sum(int(p["duplicate_posts"]) for p in pages),
            "orders": len(orders),
        },
    }
