"""Sender-side simulation core: pinned slots, off-slot staging, reliable send.

The module is intentionally independent of Flask and of the HTTP transport so
all important state transitions can be tested with the standard library.

Domain summary (see README.md for the full walk-through):

* 16 memory slots cache guest pages; a selected send order contains 1..4
  distinct page ids in send order and at most one order is outstanding.
* Pages resident at submit time may pin their slot (fixed slots); every other
  pending body is retained in off-slot staging.  Both quotas are checked
  before anything is written.
* Send items keep the submit-time guest-visible body.  The simulated NIC
  reads through the current source: a still-pinned slot or a staging row.
* Guest writes to a pinned slot copy the old body into staging (copy on
  write); when staging is full the fixed slot is frozen for the NIC and the
  guest's new version is remapped elsewhere / written to backing disk.
* Compaction may first move pending bodies into remaining staging, then
  release clean / move dirty / write back dirty slots within move/writeback
  quotas.  A simulated writeback failure rolls the whole SQLite transaction
  back, including staging transfers and send-source repoints.
* Delivery goes through a transport (in-process fake or HTTP to the separate
  receiver service).  Recovery reconciles receipts and re-sends missing
  items in original order.  Only after every item is acked are pins released
  and staging cleared.
"""

from __future__ import annotations

import json
import re
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Callable

SLOT_COUNT = 16
PAGE_SIZE = 4096
TARGET_SIZE = 4
DISK_PAGE_COUNT = 32
OLD_VM = "old-vm"
NEW_VM = "new-vm"
FIXED_OWNER = "nic-fixed"

ORDER_ACTIVE = "active"
ORDER_COMPLETE = "complete"
ORDER_CANCELLED = "cancelled"


class SimError(Exception):
    """Base class for expected simulation/request errors."""

    status_code = 400


class ValidationError(SimError):
    status_code = 400


class NotFoundError(SimError):
    status_code = 404


class ConflictError(SimError):
    status_code = 409


class ReceiverUnavailable(SimError):
    status_code = 502


class BatchRolledBack(ConflictError):
    """Raised after a simulated writeback failure and SQLite rollback."""

    status_code = 409

    def __init__(self, message: str, batch: dict[str, Any]):
        super().__init__(message)
        self.batch = batch


class WritebackSimulated(Exception):
    def __init__(self, ordinal: int, page_id: int, slot_no: int):
        self.ordinal = ordinal
        self.page_id = page_id
        self.slot_no = slot_no
        super().__init__(
            f"simulated writeback failure: ordinal={ordinal}, "
            f"page={page_id}, slot={slot_no}"
        )


class SenderCrashSimulated(SimError):
    """Raised in tests instead of calling os._exit()."""

    status_code = 500

    def __init__(self, info: dict[str, Any] | None = None):
        self.info = info or {}
        super().__init__(
            "模拟发送端在“接收端已落盘、回执未记账”窗口退出（测试进程不真正退出；"
            "容器/脚本中设置 ENABLE_HARD_CRASH=1 时会 os._exit(86)）。"
        )


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=15)
    conn.row_factory = sqlite3.Row
    conn.isolation_level = None  # explicit BEGIN/COMMIT/ROLLBACK
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.DatabaseError:
        # Some in-memory or unusual filesystems do not support WAL.
        pass
    return conn


@contextmanager
def immediate_transaction(conn: sqlite3.Connection):
    """Serialize state-changing operations."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS slots (
            slot_no INTEGER PRIMARY KEY CHECK (slot_no BETWEEN 0 AND 15),
            owner TEXT,
            role TEXT,
            page_id INTEGER,
            dirty INTEGER NOT NULL DEFAULT 0 CHECK (dirty IN (0, 1)),
            content TEXT,
            pinned INTEGER NOT NULL DEFAULT 0 CHECK (pinned IN (0, 1)),
            updated_at TEXT
        );

        CREATE TABLE IF NOT EXISTS disk_pages (
            page_id INTEGER PRIMARY KEY CHECK (page_id BETWEEN 0 AND 65535),
            content TEXT NOT NULL,
            write_count INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT
        );

        CREATE TABLE IF NOT EXISTS send_orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_uid TEXT UNIQUE NOT NULL,
            page_ids_json TEXT NOT NULL,
            pin_cap INTEGER NOT NULL,
            staging_cap INTEGER NOT NULL,
            status TEXT NOT NULL,
            result_json TEXT,
            error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            completed_at TEXT
        );

        CREATE TABLE IF NOT EXISTS send_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_id INTEGER NOT NULL REFERENCES send_orders(id),
            seq INTEGER NOT NULL,
            page_id INTEGER NOT NULL,
            snapshot_content TEXT NOT NULL,
            source_type TEXT NOT NULL CHECK (source_type IN ('slot', 'staging')),
            source_slot_no INTEGER,
            staging_id INTEGER,
            remote_persisted INTEGER NOT NULL DEFAULT 0 CHECK (remote_persisted IN (0, 1)),
            acked INTEGER NOT NULL DEFAULT 0 CHECK (acked IN (0, 1)),
            duplicate_count INTEGER NOT NULL DEFAULT 0,
            sent_count INTEGER NOT NULL DEFAULT 0,
            last_sent_at TEXT,
            acked_at TEXT,
            receipt_json TEXT,
            UNIQUE(order_id, seq)
        );

        CREATE TABLE IF NOT EXISTS staging_pages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_id INTEGER NOT NULL REFERENCES send_orders(id),
            item_id INTEGER NOT NULL,
            seq INTEGER NOT NULL,
            page_id INTEGER NOT NULL,
            content TEXT NOT NULL,
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS compaction_batches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            target_start INTEGER NOT NULL,
            target_slots TEXT NOT NULL,
            stage_quota INTEGER NOT NULL DEFAULT 4,
            move_quota INTEGER NOT NULL,
            writeback_quota INTEGER NOT NULL,
            fail_on_writeback_index INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL,
            preliminary_plan_json TEXT,
            plan_json TEXT,
            result_json TEXT,
            error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS events (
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

        CREATE UNIQUE INDEX IF NOT EXISTS idx_one_old_slot_per_page
            ON slots(page_id)
            WHERE owner = 'old-vm' AND page_id IS NOT NULL;

        CREATE INDEX IF NOT EXISTS idx_staging_order ON staging_pages(order_id);
        CREATE INDEX IF NOT EXISTS idx_items_order ON send_items(order_id, seq);
        """
    )
    count = conn.execute("SELECT COUNT(*) AS c FROM slots").fetchone()["c"]
    if count == 0:
        seed_sample(conn)


def reset_sample(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        DROP TABLE IF EXISTS slots;
        DROP TABLE IF EXISTS disk_pages;
        DROP TABLE IF EXISTS send_items;
        DROP TABLE IF EXISTS staging_pages;
        DROP TABLE IF EXISTS send_orders;
        DROP TABLE IF EXISTS compaction_batches;
        DROP TABLE IF EXISTS events;
        DROP TABLE IF EXISTS kv;
        """
    )
    init_db(conn)


def add_event(
    conn: sqlite3.Connection,
    kind: str,
    message: str,
    detail: dict[str, Any] | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO events(ts, kind, message, detail_json)
        VALUES (?, ?, ?, ?)
        """,
        (now_iso(), kind, message, json.dumps(detail or {}, ensure_ascii=False)),
    )


def get_kv(conn: sqlite3.Connection, key: str, default: str | None = None) -> str | None:
    row = conn.execute("SELECT value FROM kv WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else default


def set_kv(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        """
        INSERT INTO kv(key, value) VALUES (?, ?)
        ON CONFLICT(key) DO UPDATE SET value = excluded.value
        """,
        (key, value),
    )


def delete_kv(conn: sqlite3.Connection, key: str) -> None:
    conn.execute("DELETE FROM kv WHERE key = ?", (key,))


def seed_sample(conn: sqlite3.Connection) -> None:
    ts = now_iso()

    for slot_no in range(SLOT_COUNT):
        conn.execute(
            """
            INSERT INTO slots(slot_no, owner, role, page_id, dirty, content, pinned, updated_at)
            VALUES (?, NULL, 'free', NULL, 0, NULL, 0, ?)
            """,
            (slot_no, ts),
        )

    for page_id in range(DISK_PAGE_COUNT):
        conn.execute(
            """
            INSERT INTO disk_pages(page_id, content, write_count, updated_at)
            VALUES (?, ?, 0, ?)
            """,
            (
                page_id,
                f"DISK-P{page_id:02d}: stable backing-page content; uncached pages can be faulted.",
                ts,
            ),
        )

    dirty0 = "LIVE-P00: dirty write in slot 0, not yet on backing disk."
    dirty2 = "LIVE-P02: dirty write in slot 2, not yet on backing disk."
    clean1 = conn.execute(
        "SELECT content FROM disk_pages WHERE page_id = 1"
    ).fetchone()["content"]

    mappings: list[tuple[int, int, int, str]] = [
        (0, 0, 1, dirty0),
        (1, 1, 0, clean1),
        (2, 2, 1, dirty2),
    ]

    # Slots 4..14 cache clean disk pages 3..13, leaving slot 15 as the only
    # free slot outside the default target area 0..3.
    for slot_no in range(4, 15):
        page_id = slot_no - 1
        content = conn.execute(
            "SELECT content FROM disk_pages WHERE page_id = ?", (page_id,)
        ).fetchone()["content"]
        mappings.append((slot_no, page_id, 0, content))

    for slot_no, page_id, dirty, content in mappings:
        conn.execute(
            """
            UPDATE slots
               SET owner = ?, role = 'cache', page_id = ?, dirty = ?,
                   content = ?, pinned = 0, updated_at = ?
             WHERE slot_no = ?
            """,
            (OLD_VM, page_id, dirty, content, ts, slot_no),
        )

    set_kv(conn, "sample", "default-16-slot-layout")
    set_kv(conn, "pin_cap_default", "4")
    set_kv(conn, "staging_cap_default", "4")
    add_event(
        conn,
        "reset",
        "已载入样例：0/2 槽为脏页，1 槽为干净页，3 槽空；区外仅 15 槽空；盘上有未缓存页。",
        {
            "target0": [
                "slot0 dirty P0",
                "slot1 clean P1",
                "slot2 dirty P2",
                "slot3 free",
            ],
            "outside_free_slots": [15],
            "uncached_disk_pages": [14, 15, 16, 17],
        },
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Validation / small helpers
# ---------------------------------------------------------------------------


def as_int(value: Any, name: str, minimum: int = 0, maximum: int = 65535) -> int:
    if isinstance(value, bool):
        raise ValidationError(f"{name} 必须是整数")
    try:
        ivalue = int(value)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{name} 必须是整数") from exc
    if ivalue < minimum or ivalue > maximum:
        raise ValidationError(f"{name} 必须在 {minimum}..{maximum} 之间")
    return ivalue


def parse_page_ids(value: Any) -> list[int]:
    if isinstance(value, str):
        raw_parts = re.split(r"[,\s，、;；]+", value.strip())
        parts: list[Any] = [part for part in raw_parts if part != ""]
    elif isinstance(value, (list, tuple)):
        parts = list(value)
    elif isinstance(value, int) and not isinstance(value, bool):
        parts = [value]
    elif value is None:
        parts = []
    else:
        raise ValidationError("来宾页列表必须是 1～4 个页号")

    ids = [as_int(part, "来宾页号", 0, DISK_PAGE_COUNT - 1) for part in parts]
    if not 1 <= len(ids) <= 4:
        raise ValidationError("必须按发送顺序选择 1～4 个不同的来宾页")
    if len(set(ids)) != len(ids):
        raise ValidationError("同一条发送中不能重复选择同一个来宾页")
    return ids


def validate_target_start(target_start: Any) -> int:
    start = as_int(target_start, "首槽编号", minimum=0, maximum=SLOT_COUNT - TARGET_SIZE)
    if start % TARGET_SIZE != 0:
        raise ValidationError(
            f"首槽编号必须是 {TARGET_SIZE} 的倍数（可选 0、4、8、12）"
        )
    return start


def target_slot_numbers(target_start: int) -> list[int]:
    return list(range(target_start, target_start + TARGET_SIZE))


def resident_slot_for_page(conn: sqlite3.Connection, page_id: int) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM slots WHERE owner = ? AND page_id = ?", (OLD_VM, page_id)
    ).fetchone()


def external_free_slots(
    conn: sqlite3.Connection, target_start: int | None
) -> list[sqlite3.Row]:
    if target_start is None:
        rows = conn.execute(
            """
            SELECT * FROM slots
             WHERE owner IS NULL AND page_id IS NULL AND pinned = 0
             ORDER BY slot_no
            """
        ).fetchall()
        return list(rows)

    targets = target_slot_numbers(target_start)
    placeholders = ",".join("?" for _ in targets)
    rows = conn.execute(
        f"""
        SELECT * FROM slots
         WHERE owner IS NULL AND page_id IS NULL AND pinned = 0
           AND slot_no NOT IN ({placeholders})
         ORDER BY slot_no
        """,
        targets,
    ).fetchall()
    return list(rows)


def staging_used(conn: sqlite3.Connection, order_id: int | None = None) -> int:
    if order_id is None:
        row = conn.execute("SELECT COUNT(*) AS c FROM staging_pages").fetchone()
    else:
        row = conn.execute(
            "SELECT COUNT(*) AS c FROM staging_pages WHERE order_id = ?", (order_id,)
        ).fetchone()
    return int(row["c"])


# ---------------------------------------------------------------------------
# Send orders
# ---------------------------------------------------------------------------


def _item_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["acked"] = bool(data.get("acked"))
    data["remote_persisted"] = bool(data.get("remote_persisted"))
    if data.get("receipt_json"):
        try:
            data["receipt"] = json.loads(data["receipt_json"])
        except json.JSONDecodeError:
            data["receipt"] = None
    else:
        data["receipt"] = None
    return data


def get_order(conn: sqlite3.Connection, order_id: int) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM send_orders WHERE id = ?", (order_id,)).fetchone()
    if row is None:
        return None
    order = dict(row)
    order["page_ids"] = json.loads(order.pop("page_ids_json"))
    if order.get("result_json"):
        order["result"] = json.loads(order["result_json"])
    items = conn.execute(
        "SELECT * FROM send_items WHERE order_id = ? ORDER BY seq", (order_id,)
    ).fetchall()
    order["items"] = [_item_to_dict(row) for row in items]
    staging = conn.execute(
        "SELECT * FROM staging_pages WHERE order_id = ? ORDER BY id", (order_id,)
    ).fetchall()
    order["staging_entries"] = [dict(row) for row in staging]
    order["acked_count"] = sum(1 for item in order["items"] if item["acked"])
    order["total_count"] = len(order["items"])
    order["all_acked"] = order["acked_count"] == order["total_count"]
    return order


def get_active_order_id(conn: sqlite3.Connection) -> int | None:
    raw = get_kv(conn, "current_order_id")
    if raw:
        try:
            oid = int(raw)
            row = conn.execute(
                "SELECT id, status FROM send_orders WHERE id = ?", (oid,)
            ).fetchone()
            if row is not None and row["status"] == ORDER_ACTIVE:
                return oid
        except ValueError:
            pass
    row = conn.execute(
        "SELECT id FROM send_orders WHERE status = ? ORDER BY id DESC LIMIT 1",
        (ORDER_ACTIVE,),
    ).fetchone()
    return int(row["id"]) if row else None


def get_active_order(conn: sqlite3.Connection) -> dict[str, Any] | None:
    oid = get_active_order_id(conn)
    return get_order(conn, oid) if oid is not None else None


def get_latest_order(conn: sqlite3.Connection) -> dict[str, Any] | None:
    oid = get_active_order_id(conn)
    if oid is not None:
        return get_order(conn, oid)
    row = conn.execute("SELECT MAX(id) AS m FROM send_orders").fetchone()
    if row is None or row["m"] is None:
        return None
    return get_order(conn, int(row["m"]))


def create_order(
    conn: sqlite3.Connection,
    page_ids: Any,
    pin_cap: Any = 4,
    staging_cap: Any = 4,
    overflow_to_staging: bool = True,
) -> dict[str, Any]:
    ids = parse_page_ids(page_ids)
    pin_cap_i = as_int(pin_cap, "固定槽数上限", 0, SLOT_COUNT)
    staging_cap_i = as_int(staging_cap, "槽外暂存页数上限", 0, 64)
    if isinstance(overflow_to_staging, str):
        overflow_to_staging = overflow_to_staging.strip().lower() in (
            "1", "true", "on", "yes", "y", "overflow", "auto",
        )
    else:
        overflow_to_staging = bool(overflow_to_staging)

    if get_active_order_id(conn) is not None:
        raise ConflictError("已有一条挂起的发送；确认全部收齐（或取消）后才能新建。")

    ts = now_iso()
    conn.execute("BEGIN IMMEDIATE")
    try:
        # Re-check inside the write transaction so concurrent submissions or
        # guest faults cannot invalidate placement.
        if get_active_order_id(conn) is not None:
            raise ConflictError("已有一条挂起的发送；确认全部收齐后才能新建。")

        placements: list[dict[str, Any]] = []
        resident_slots: list[int] = []
        for seq, pid in enumerate(ids):
            slot = resident_slot_for_page(conn, pid)
            if slot is not None:
                resident_slots.append(slot["slot_no"])
                body = slot["content"]
                placements.append(
                    {
                        "seq": seq,
                        "page_id": pid,
                        "resident": True,
                        "slot_no": slot["slot_no"],
                        "dirty": bool(slot["dirty"]),
                        "body": body,
                    }
                )
            else:
                disk = conn.execute(
                    "SELECT content FROM disk_pages WHERE page_id = ?", (pid,)
                ).fetchone()
                body = (
                    disk["content"]
                    if disk is not None
                    else f"DISK-P{pid:02d}: zero page."
                )
                placements.append(
                    {
                        "seq": seq,
                        "page_id": pid,
                        "resident": False,
                        "slot_no": None,
                        "dirty": False,
                        "body": body,
                    }
                )

        resident_count = len(resident_slots)
        nonresident_count = len(ids) - resident_count
        current_staging = staging_used(conn)
        current_pins = int(
            conn.execute("SELECT COUNT(*) AS c FROM slots WHERE pinned = 1").fetchone()["c"]
        )

        available_pins = max(0, pin_cap_i - current_pins)
        if overflow_to_staging:
            # Pin as many resident pages as the quota allows (send order wins
            # ties); every other pending body is extra retention in staging.
            pin_budget = min(resident_count, available_pins)
            pinned_resident = 0
            for p in placements:
                if p["resident"] and pinned_resident < pin_budget:
                    p["pin_this"] = True
                    p["stage_reason"] = None
                    pinned_resident += 1
                else:
                    p["pin_this"] = False
                    p["stage_reason"] = (
                        "nonresident_submit"
                        if not p["resident"]
                        else "resident_overflow_submit"
                    )
            required_staging = len(ids) - pin_budget
            pin_ok = current_pins + pin_budget <= pin_cap_i
            stage_ok = current_staging + required_staging <= staging_cap_i
            if not pin_ok or not stage_ok:
                reasons = []
                if not pin_ok:
                    reasons.append(f"固定槽额度 {pin_cap_i} 无法容纳本次固定")
                if not stage_ok:
                    reasons.append(
                        f"暂存额度不够：固定 {pin_budget} 页后，其余 {required_staging} 页"
                        f"需槽外暂存（已用 {current_staging}），上限 {staging_cap_i}"
                    )
                raise ValidationError("；".join(reasons) + "。接单被拒绝，槽位与用量照旧。")
        else:
            # Strict reading: every selected resident page must be pinnable.
            pin_ok = current_pins + resident_count <= pin_cap_i
            stage_ok = current_staging + nonresident_count <= staging_cap_i
            if not pin_ok or not stage_ok:
                reasons = []
                if not pin_ok:
                    reasons.append(
                        f"固定槽额度不够：本次有 {resident_count} 个提交时驻留页要求固定"
                        f"（已有固定 {current_pins}），上限 {pin_cap_i}；"
                        "可勾选‘驻留超额转暂存’或提高上限"
                    )
                if not stage_ok:
                    reasons.append(
                        f"暂存额度不够：本次需暂存 {nonresident_count} 个非驻留页"
                        f"（已用 {current_staging}），上限 {staging_cap_i}"
                    )
                raise ValidationError("；".join(reasons) + "。接单被拒绝，槽位与用量照旧。")
            for p in placements:
                p["pin_this"] = bool(p["resident"])
                p["stage_reason"] = None if p["resident"] else "nonresident_submit"
            required_staging = nonresident_count
            pin_budget = resident_count

        cur = conn.execute(
            """
            INSERT INTO send_orders(
                order_uid, page_ids_json, pin_cap, staging_cap, status,
                created_at, updated_at
            ) VALUES ('pending-uid', ?, ?, ?, ?, ?, ?)
            """,
            (json.dumps(ids), pin_cap_i, staging_cap_i, ORDER_ACTIVE, ts, ts),
        )
        order_id = int(cur.lastrowid)
        order_uid = f"O{order_id:04d}-{uuid.uuid4().hex[:8]}"
        conn.execute(
            "UPDATE send_orders SET order_uid = ? WHERE id = ?",
            (order_uid, order_id),
        )

        for p in placements:
            icur = conn.execute(
                """
                INSERT INTO send_items(
                    order_id, seq, page_id, snapshot_content,
                    source_type, source_slot_no
                ) VALUES (?, ?, ?, ?, 'slot', ?)
                """,
                (
                    order_id,
                    p["seq"],
                    p["page_id"],
                    p["body"],
                    p["slot_no"] if p["resident"] else None,
                ),
            )
            item_id = int(icur.lastrowid)
            if p["pin_this"]:
                conn.execute(
                    "UPDATE slots SET pinned = 1, updated_at = ? WHERE slot_no = ?",
                    (ts, p["slot_no"]),
                )
            else:
                scur = conn.execute(
                    """
                    INSERT INTO staging_pages(
                        order_id, item_id, seq, page_id, content, reason, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (order_id, item_id, p["seq"], p["page_id"], p["body"],
                     p["stage_reason"], ts),
                )
                conn.execute(
                    """
                    UPDATE send_items
                       SET source_type = 'staging', staging_id = ?
                     WHERE id = ?
                    """,
                    (int(scur.lastrowid), item_id),
                )

        set_kv(conn, "current_order_id", str(order_id))
        set_kv(conn, "pin_cap_default", str(pin_cap_i))
        set_kv(conn, "staging_cap_default", str(staging_cap_i))
        pinned_slot_numbers = [p["slot_no"] for p in placements if p["pin_this"]]
        overflow_count = sum(
            1 for p in placements if p["stage_reason"] == "resident_overflow_submit"
        )
        add_event(
            conn,
            "order_created",
            (
                f"已接单 {order_uid}：按序发送 {ids}；固定 {len(pinned_slot_numbers)} 个驻留槽 "
                f"{pinned_slot_numbers}，暂存 {required_staging} 个正文"
                f"（非驻留 {nonresident_count}、驻留超额 {overflow_count}）；"
                f"额度 固定槽≤{pin_cap_i}、暂存≤{staging_cap_i}"
                + ("，超额驻留页已转暂存。" if overflow_to_staging else "，严格模式。")
                + "一次只挂起这一条发送。"
            ),
            {
                "order_id": order_id,
                "order_uid": order_uid,
                "page_ids": ids,
                "pinned_slots": pinned_slot_numbers,
                "resident_slots": resident_slots,
                "staging_new": required_staging,
                "resident_overflow": overflow_count,
                "pin_cap": pin_cap_i,
                "staging_cap": staging_cap_i,
                "overflow_to_staging": overflow_to_staging,
            },
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return get_order(conn, order_id)  # type: ignore[return-value]


def arm_crash(conn: sqlite3.Connection, seq: Any = None) -> dict[str, Any]:
    if seq not in (None, "", "next"):
        seq = as_int(seq, "崩溃序号", 0, 3)
    else:
        seq = None
    arm = {
        "where": "after_persist_before_ack",
        "seq": seq,
        "armed_at": now_iso(),
    }
    set_kv(conn, "crash_arm", json.dumps(arm, ensure_ascii=False))
    add_event(
        conn,
        "crash_arm",
        (
            "已武装故障：接收端落盘后、发送端记回执前令发送端退出（下一条发送触发）。"
            if seq is None
            else f"已武装故障：第 {seq} 条在接收端落盘后、记回执前令发送端退出。"
        ),
        arm,
    )
    conn.commit()
    return arm


def disarm_crash(conn: sqlite3.Connection) -> None:
    # isolation_level=None -> this DELETE autocommits immediately, so the
    # one-shot arm survives the hard process exit and prevents a crash loop.
    delete_kv(conn, "crash_arm")


def get_crash_arm(conn: sqlite3.Connection) -> dict[str, Any] | None:
    raw = get_kv(conn, "crash_arm")
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return None


def _arm_matches(arm: dict[str, Any] | None, seq: int) -> bool:
    if not arm:
        return False
    wanted = arm.get("seq")
    return wanted is None or wanted == seq


def resolve_item_body(
    conn: sqlite3.Connection, item: dict[str, Any]
) -> tuple[str, str, dict[str, Any]]:
    """Return (body, source_label, source_detail) for the simulated NIC read."""
    detail: dict[str, Any] = {"source_type": item["source_type"]}
    if item["source_type"] == "slot":
        no = item["source_slot_no"]
        row = conn.execute("SELECT * FROM slots WHERE slot_no = ?", (no,)).fetchone()
        if row is None or not row["pinned"]:
            raise ConflictError(f"待发 P{item['page_id']:02d} 的固定槽 {no} 已不在固定状态")
        body = row["content"]
        detail["slot_no"] = no
        detail["pinned"] = True
        label = f"固定槽 #{no}"
    else:
        sid = item["staging_id"]
        row = conn.execute(
            "SELECT * FROM staging_pages WHERE id = ?", (sid,)
        ).fetchone()
        if row is None:
            raise ConflictError(f"待发 P{item['page_id']:02d} 的暂存页 #{sid} 不存在")
        body = row["content"]
        detail["staging_id"] = sid
        detail["reason"] = row["reason"]
        label = f"槽外暂存 #{sid}（{row['reason']}）"

    if body != item["snapshot_content"]:
        # Defensive invariant guard.  By construction every write / compaction
        # path repoints the source before changing the original body, so this
        # should never trigger; if it does, the durable submit snapshot keeps
        # exactly-once content correctness.
        add_event(
            conn,
            "source_snapshot_mismatch",
            f"P{item['page_id']:02d} 源正文与提交快照不一致，已用持久快照发送。",
            {"seq": item["seq"]},
        )
        detail["fallback_snapshot"] = True
        return item["snapshot_content"], label + "→快照兜底", detail
    return body, label, detail


def _finalize_locked(
    conn: sqlite3.Connection, order_id: int
) -> dict[str, Any] | None:
    """Release pins and clear staging if every item is acked. Tx already open."""
    unacked = int(
        conn.execute(
            "SELECT COUNT(*) AS c FROM send_items WHERE order_id = ? AND acked = 0",
            (order_id,),
        ).fetchone()["c"]
    )
    if unacked != 0:
        return None

    order = conn.execute("SELECT * FROM send_orders WHERE id = ?", (order_id,)).fetchone()
    items = conn.execute(
        "SELECT * FROM send_items WHERE order_id = ? ORDER BY seq", (order_id,)
    ).fetchall()
    ts = now_iso()

    released_slots: list[int] = []
    freed_fixed_slots: list[int] = []
    for item in items:
        if item["source_type"] != "slot" or item["source_slot_no"] is None:
            continue
        no = item["source_slot_no"]
        slot = conn.execute("SELECT * FROM slots WHERE slot_no = ?", (no,)).fetchone()
        if slot is None or not slot["pinned"]:
            continue
        if slot["owner"] == FIXED_OWNER:
            # Guest's new version was remapped / written to disk; the frozen
            # NIC-only slot can now become a plain free slot.
            conn.execute(
                """
                UPDATE slots
                   SET owner = NULL, role = 'free', page_id = NULL,
                       dirty = 0, content = NULL, pinned = 0, updated_at = ?
                 WHERE slot_no = ?
                """,
                (ts, no),
            )
            freed_fixed_slots.append(no)
        else:
            conn.execute(
                "UPDATE slots SET pinned = 0, updated_at = ? WHERE slot_no = ?",
                (ts, no),
            )
            released_slots.append(no)

    staging_rows = conn.execute(
        "SELECT id FROM staging_pages WHERE order_id = ?", (order_id,)
    ).fetchall()
    staging_cleared = len(staging_rows)
    conn.execute("DELETE FROM staging_pages WHERE order_id = ?", (order_id,))

    page_ids = json.loads(order["page_ids_json"])
    result = {
        "completed_at": ts,
        "acked_pages": page_ids,
        "released_pinned_slots": released_slots,
        "freed_fixed_slots": freed_fixed_slots,
        "staging_cleared": staging_cleared,
    }
    conn.execute(
        """
        UPDATE send_orders
           SET status = ?, result_json = ?, completed_at = ?, updated_at = ?
         WHERE id = ?
        """,
        (
            ORDER_COMPLETE,
            json.dumps(result, ensure_ascii=False),
            ts,
            ts,
            order_id,
        ),
    )
    if get_kv(conn, "current_order_id") == str(order_id):
        delete_kv(conn, "current_order_id")
    add_event(
        conn,
        "order_complete",
        (
            f"发送单 {order['order_uid']} 的 {len(items)} 页回执齐全且只交付一次："
            f"解除固定槽 {released_slots + freed_fixed_slots}，"
            f"清空暂存 {staging_cleared} 页；来宾数据照常可读。"
        ),
        result,
    )
    return result


def _crash_point(
    conn: sqlite3.Connection,
    seq: int,
    crash_callback: Callable[[dict[str, Any]], None] | None,
) -> None:
    arm = get_crash_arm(conn)
    if not _arm_matches(arm, seq):
        return
    # Durably disarm first: a real process restart must not crash-loop.
    disarm_crash(conn)
    info = {"where": arm.get("where"), "seq": seq, "at": now_iso()}
    add_event(
        conn,
        "sender_crash",
        f"故障注入触发：接收端已落盘第 {seq} 页，发送端尚未记录回执，此刻退出。",
        info,
    )
    conn.commit()
    if crash_callback is not None:
        crash_callback(info)
    raise SenderCrashSimulated(info)


def deliver_pending(
    conn: sqlite3.Connection,
    transport: Any,
    order_id: int | None = None,
    *,
    only_one: bool = False,
    crash_callback: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    order = get_active_order(conn) if order_id is None else get_order(conn, order_id)
    if order is None:
        raise NotFoundError("当前没有可发送的活动发送单")
    if order["status"] != ORDER_ACTIVE:
        raise ConflictError(f"发送单状态为 {order['status']}，不能继续发送")

    delivered: list[dict[str, Any]] = []
    for item in order["items"]:
        if item["acked"]:
            continue

        body, source_label, source_detail = resolve_item_body(conn, item)
        response = transport.deliver(
            order_uid=order["order_uid"],
            seq=item["seq"],
            page_id=item["page_id"],
            content=body,
        )
        if not isinstance(response, dict) or not response.get("persisted"):
            raise ReceiverUnavailable("接收端未确认落盘，本页发送失败，可稍后按原顺序续发")

        # *** Crash window: receiver committed its volume, sender has not yet
        # written any receipt / send bookkeeping for this item. ***
        _crash_point(conn, item["seq"], crash_callback)

        receipt = response.get("receipt")
        ts = now_iso()
        with immediate_transaction(conn):
            conn.execute(
                """
                UPDATE send_items
                   SET sent_count = sent_count + 1,
                       last_sent_at = ?,
                       remote_persisted = 1,
                       duplicate_count = duplicate_count + ?,
                       acked = CASE WHEN ? IS NOT NULL THEN 1 ELSE acked END,
                       acked_at = CASE WHEN ? IS NOT NULL THEN ? ELSE acked_at END,
                       receipt_json = CASE WHEN ? IS NOT NULL THEN ? ELSE receipt_json END
                 WHERE id = ?
                """,
                (
                    ts,
                    1 if response.get("duplicate") else 0,
                    json.dumps(receipt) if receipt else None,
                    json.dumps(receipt) if receipt else None,
                    ts,
                    json.dumps(receipt) if receipt else None,
                    json.dumps(receipt, ensure_ascii=False) if receipt else None,
                    item["id"],
                ),
            )
            finalized = None
            if receipt is not None:
                finalized = _finalize_locked(conn, order["id"])
            add_event(
                conn,
                "item_sent",
                (
                    f"第 {item['seq'] + 1} 页 P{item['page_id']:02d} 已从{source_label}发送："
                    + (
                        "收到回执。"
                        if receipt
                        else "接收端已落盘但回执被暂停，待对账。"
                    )
                ),
                {
                    "seq": item["seq"],
                    "page_id": item["page_id"],
                    "source": source_detail,
                    "duplicate": bool(response.get("duplicate")),
                    "acked": receipt is not None,
                    "finalized": bool(finalized),
                },
            )

        delivered.append(
            {
                "seq": item["seq"],
                "page_id": item["page_id"],
                "source_label": source_label,
                "duplicate": bool(response.get("duplicate")),
                "acked": receipt is not None,
                "ack_held": not bool(receipt),
            }
        )
        if only_one:
            break

    latest = get_order(conn, order["id"])
    return {"delivered": delivered, "order": latest}


def _apply_remote_rows(
    conn: sqlite3.Connection, order: dict[str, Any], rows: list[dict[str, Any]]
) -> dict[str, Any]:
    by_seq = {int(row["seq"]): row for row in rows if "seq" in row}
    newly_acked: list[int] = []
    finalized = None
    with immediate_transaction(conn):
        for item in order["items"]:
            if item["acked"]:
                continue
            row = by_seq.get(item["seq"])
            if row is None:
                continue
            conn.execute(
                """
                UPDATE send_items
                   SET acked = 1, remote_persisted = 1, acked_at = ?,
                       receipt_json = ?
                 WHERE id = ?
                """,
                (
                    now_iso(),
                    json.dumps(row, ensure_ascii=False, default=str),
                    item["id"],
                ),
            )
            newly_acked.append(item["seq"])
            add_event(
                conn,
                "receipt_recorded",
                f"登记回执：第 {item['seq'] + 1} 页 P{item['page_id']:02d}。",
                {"seq": item["seq"], "page_id": item["page_id"]},
            )
        finalized = _finalize_locked(conn, order["id"])
    return {
        "newly_acked": newly_acked,
        "finalized": finalized,
        "order": get_order(conn, order["id"]),
        "active": True,
    }


def poll_receipts(
    conn: sqlite3.Connection, transport: Any, order_id: int | None = None
) -> dict[str, Any]:
    """Ordinary receipt poll: respects the receiver's pause-receipt switch."""
    order = get_active_order(conn) if order_id is None else get_order(conn, order_id)
    if order is None:
        return {"newly_acked": [], "order": None, "active": False}
    if order["status"] != ORDER_ACTIVE:
        return {"newly_acked": [], "order": order, "active": False}

    feed = transport.fetch_receipts(order["order_uid"])
    if feed.get("pause_acks"):
        return {
            "newly_acked": [], "order": order, "active": True,
            "pause_acks": True,
        }
    return _apply_remote_rows(conn, order, feed.get("receipts", []))


def reconcile_receipts(
    conn: sqlite3.Connection, transport: Any, order_id: int | None = None
) -> dict[str, Any]:
    """Restart reconciliation against durable receiver state (ignores pause)."""
    order = get_active_order(conn) if order_id is None else get_order(conn, order_id)
    if order is None:
        return {"newly_acked": [], "order": None, "active": False}
    if order["status"] != ORDER_ACTIVE:
        return {"newly_acked": [], "order": order, "active": False}
    status = transport.fetch_order(order["order_uid"])
    return _apply_remote_rows(conn, order, status.get("received", []))


def recover_active_order(
    conn: sqlite3.Connection, transport: Any
) -> dict[str, Any]:
    """Restart recovery: reconcile receiver state, then send missing in order."""
    order = get_active_order(conn)
    report: dict[str, Any] = {
        "active": order is not None,
        "reconciled": [],
        "delivered": [],
        "finalized": None,
    }
    if order is None:
        return report

    # 1) Durable reconciliation: anything the receiver already persisted is
    #    acknowledged locally even if the receipt response was lost / process
    #    died before bookkeeping.
    recon = reconcile_receipts(conn, transport, order["id"])
    report["reconciled"] = recon["newly_acked"]
    report["finalized"] = recon.get("finalized")

    order = get_order(conn, order["id"])
    if order and order["status"] == ORDER_ACTIVE and not order["all_acked"]:
        # 2) Send only the still-missing items, in original seq order.
        send_result = deliver_pending(conn, transport, order["id"])
        report["delivered"] = send_result["delivered"]
        order = send_result["order"]
        # 3) Pause-aware poll is a no-op while receipts are held; with
        #    receipts flowing, inline receipts already finalized the order.
        poll = poll_receipts(conn, transport, order["id"])
        report["finalized"] = poll.get("finalized") or report["finalized"]
        order = poll["order"]

    if order is not None:
        report["status"] = order["status"]
        report["acked_count"] = order["acked_count"]
        report["total_count"] = order["total_count"]
        if order["status"] == ORDER_COMPLETE:
            report["finalized"] = order.get("result")
    add_event(
        conn,
        "recover",
        (
            f"重启恢复：补记回执 {report['reconciled'] or '无'}，"
            f"按原顺序续发 {len(report['delivered'])} 页；"
            f"状态 {report.get('status')}。"
        ),
        {k: v for k, v in report.items() if k != "order"},
    )
    return report


def cancel_order(conn: sqlite3.Connection, order_id: int | None = None) -> dict[str, Any]:
    order = get_active_order(conn) if order_id is None else get_order(conn, order_id)
    if order is None:
        raise NotFoundError("没有活动发送单可取消")
    with immediate_transaction(conn):
        for item in order["items"]:
            if item["source_type"] == "slot" and item["source_slot_no"] is not None:
                no = item["source_slot_no"]
                slot = conn.execute("SELECT owner FROM slots WHERE slot_no=?", (no,)).fetchone()
                if slot and slot["owner"] == FIXED_OWNER:
                    conn.execute(
                        """UPDATE slots SET owner=NULL, role='free', page_id=NULL,
                               dirty=0, content=NULL, pinned=0 WHERE slot_no=?""",
                        (no,),
                    )
                else:
                    conn.execute("UPDATE slots SET pinned=0 WHERE slot_no=?", (no,))
        conn.execute("DELETE FROM staging_pages WHERE order_id=?", (order["id"],))
        conn.execute(
            "UPDATE send_orders SET status=?, updated_at=? WHERE id=?",
            (ORDER_CANCELLED, now_iso(), order["id"]),
        )
        if get_kv(conn, "current_order_id") == str(order["id"]):
            delete_kv(conn, "current_order_id")
        add_event(conn, "order_cancelled", f"发送单 {order['order_uid']} 已取消并释放固定/暂存。")
    return get_order(conn, order["id"])  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# Compaction planning / execution
# ---------------------------------------------------------------------------


def _plan_option(
    slot_no: int,
    page_id: int | None,
    pinned: bool,
    owner: str | None,
    dirty: bool,
    item: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Return possible single-slot option skeletons (dest chosen by DFS)."""
    if owner is None and page_id is None:
        return [{"freed": 1, "stage": 0, "move": 0, "wb": 0, "kind": "already_free"}]

    if owner == NEW_VM:
        raise ConflictError(f"目标槽 {slot_no} 已分配给新虚拟机大页，不能再次整理")

    if owner == FIXED_OWNER:
        # NIC-only frozen slot: guest's newest version lives elsewhere, so
        # once the snapshot is in staging the slot can be released directly.
        leave = {"freed": 0, "stage": 0, "move": 0, "wb": 0, "kind": "leave_fixed"}
        if item is None:
            return [leave]
        transfer = {
            "freed": 1,
            "stage": 1,
            "move": 0,
            "wb": 0,
            "kind": "stage_release_fixed",
        }
        return [leave, transfer]

    if owner != OLD_VM or page_id is None:
        raise ConflictError(f"槽 {slot_no} 状态不受支持：owner={owner!r}")

    if pinned:
        leave = {"freed": 0, "stage": 0, "move": 0, "wb": 0, "kind": "leave_pinned"}
        if item is None:
            return [leave]
        if dirty:
            return [
                leave,
                {"freed": 1, "stage": 1, "move": 1, "wb": 0, "kind": "stage_move_dirty"},
                {"freed": 1, "stage": 1, "move": 0, "wb": 1, "kind": "stage_wb_dirty"},
            ]
        return [
            leave,
            {"freed": 1, "stage": 1, "move": 0, "wb": 0, "kind": "stage_release_clean"},
        ]

    if dirty:
        return [
            {"freed": 0, "stage": 0, "move": 0, "wb": 0, "kind": "leave_dirty"},
            {"freed": 1, "stage": 0, "move": 1, "wb": 0, "kind": "move_dirty"},
            {"freed": 1, "stage": 0, "move": 0, "wb": 1, "kind": "wb_dirty"},
        ]
    return [{"freed": 1, "stage": 0, "move": 0, "wb": 0, "kind": "release_clean"}]


def compute_plan(
    conn: sqlite3.Connection,
    target_start: Any,
    stage_quota: Any = TARGET_SIZE,
    move_quota: Any = 1,
    writeback_quota: Any = 1,
) -> dict[str, Any]:
    start = validate_target_start(target_start)
    stage_quota_i = as_int(stage_quota, "转入暂存限额", 0, TARGET_SIZE)
    move_quota_i = as_int(move_quota, "搬页限额", 0, TARGET_SIZE)
    wb_quota_i = as_int(writeback_quota, "写回限额", 0, TARGET_SIZE)
    targets = target_slot_numbers(start)

    order = get_active_order(conn)
    item_by_slot: dict[int, dict[str, Any]] = {}
    if order is not None:
        for item in order["items"]:
            if item["source_type"] == "slot" and item["source_slot_no"] is not None:
                item_by_slot[int(item["source_slot_no"])] = item

    target_rows = conn.execute(
        f"SELECT * FROM slots WHERE slot_no IN ({','.join('?' for _ in targets)}) "
        "ORDER BY slot_no",
        targets,
    ).fetchall()

    outside = external_free_slots(conn, start)
    dest_numbers = [row["slot_no"] for row in outside]

    active_order = get_active_order(conn)
    order_id = active_order["id"] if active_order else None
    staging_cap = active_order["staging_cap"] if active_order else int(
        get_kv(conn, "staging_cap_default", "4")
    )
    staging_now = staging_used(conn, order_id) if order_id is not None else staging_used(conn)
    stage_budget = max(0, min(stage_quota_i, staging_cap - staging_now))

    descriptors = []
    for row in target_rows:
        no = row["slot_no"]
        descriptors.append(
            {
                "slot_no": no,
                "row": row,
                "options": _plan_option(
                    no,
                    row["page_id"],
                    bool(row["pinned"]),
                    row["owner"],
                    bool(row["dirty"]),
                    item_by_slot.get(no),
                ),
            }
        )

    best: dict[str, Any] | None = None

    def better(cand: dict[str, Any], inc: dict[str, Any] | None) -> bool:
        if inc is None:
            return True
        # Maximize freed slots, then moves (move-first tie break from the
        # original drill), then fewer writebacks, then fewer staging copies.
        cand_key = (
            cand["freed"],
            cand["moves"],
            -cand["wbs"],
            -cand["stages"],
        )
        inc_key = (inc["freed"], inc["moves"], -inc["wbs"], -inc["stages"])
        return cand_key > inc_key

    def dfs(
        idx: int,
        used_stage: int,
        used_move: int,
        used_wb: int,
        used_dests: tuple[int, ...],
        chosen: list[dict[str, Any]],
    ) -> None:
        nonlocal best
        if idx == len(descriptors):
            cand = {
                "freed": sum(c["freed"] for c in chosen),
                "stages": used_stage,
                "moves": used_move,
                "wbs": used_wb,
                "used_dests": used_dests,
                "choices": list(chosen),
            }
            if better(cand, best):
                best = cand
            return

        desc = descriptors[idx]
        for opt in desc["options"]:
            ns = used_stage + opt["stage"]
            nm = used_move + opt["move"]
            nw = used_wb + opt["wb"]
            if ns > stage_budget or nm > move_quota_i or nw > wb_quota_i:
                continue
            if opt["kind"] in ("move_dirty", "stage_move_dirty"):
                for dest in dest_numbers:
                    if dest in used_dests:
                        continue
                    choice = {**opt, "slot_no": desc["slot_no"], "to_slot": dest}
                    dfs(
                        idx + 1, ns, nm, nw, used_dests + (dest,), chosen + [choice]
                    )
            else:
                choice = {**opt, "slot_no": desc["slot_no"]}
                dfs(idx + 1, ns, nm, nw, used_dests, chosen + [choice])

    dfs(0, 0, 0, 0, (), [])
    assert best is not None

    actions: list[dict[str, Any]] = []
    already_free = clean_releases = fixed_releases = 0
    stage_transfers = moves = writebacks = deferred = 0
    deferred_pinned = deferred_dirty = 0
    wb_ordinal = 0
    for choice in sorted(best["choices"], key=lambda c: c["slot_no"]):
        no = choice["slot_no"]
        row = next(r for r in target_rows if r["slot_no"] == no)
        pid = row["page_id"]
        kind = choice["kind"]
        item = item_by_slot.get(no)

        if kind == "already_free":
            already_free += 1
            actions.append({"type": "already_free", "slot_no": no,
                            "label": f"槽 {no} 已空"})
        elif kind in ("leave_pinned", "leave_fixed"):
            deferred += 1
            deferred_pinned += 1
            reason = "暂存/限额不足，仍固定，不能释放、搬移或分配"
            actions.append({"type": "deferred_pinned", "slot_no": no, "page_id": pid,
                            "label": f"槽 {no} 的固定页 P{pid:02d} 保持固定（{reason}）"})
        elif kind == "leave_dirty":
            deferred += 1
            deferred_dirty += 1
            actions.append({"type": "deferred_dirty", "slot_no": no, "page_id": pid,
                            "label": f"限额/区外空槽不足，槽 {no} 的脏页 P{pid:02d} 暂缓"})
        elif kind == "release_clean":
            clean_releases += 1
            actions.append({"type": "release_clean", "slot_no": no, "page_id": pid,
                            "label": f"直接释放槽 {no} 的干净页 P{pid:02d}"})
        elif kind == "stage_release_clean":
            stage_transfers += 1
            actions.append(_stage_action(no, pid, item))
            clean_releases += 1
            actions.append({"type": "release_clean", "slot_no": no, "page_id": pid,
                            "label": f"正文转暂存后，释放槽 {no} 的干净页 P{pid:02d}"})
        elif kind == "stage_release_fixed":
            stage_transfers += 1
            actions.append(_stage_action(no, pid, item))
            fixed_releases += 1
            actions.append({"type": "release_fixed", "slot_no": no, "page_id": pid,
                            "label": f"快照转暂存后，回收 NIC 冻结槽 {no}"})
        elif kind == "move_dirty":
            moves += 1
            dest = choice["to_slot"]
            actions.append({"type": "move_dirty", "from_slot": no, "to_slot": dest,
                            "slot_no": no, "page_id": pid,
                            "label": f"搬移脏页 P{pid:02d}：槽 {no} → 区外空槽 {dest}"})
        elif kind == "stage_move_dirty":
            stage_transfers += 1
            actions.append(_stage_action(no, pid, item))
            moves += 1
            dest = choice["to_slot"]
            actions.append({"type": "move_dirty", "from_slot": no, "to_slot": dest,
                            "slot_no": no, "page_id": pid,
                            "label": f"正文转暂存；搬移脏页 P{pid:02d}：槽 {no} → {dest}"})
        elif kind == "wb_dirty":
            writebacks += 1
            wb_ordinal += 1
            actions.append({"type": "writeback_dirty", "slot_no": no, "page_id": pid,
                            "writeback_ordinal": wb_ordinal,
                            "label": f"第 {wb_ordinal} 次写回：槽 {no} 的 P{pid:02d} → 后备盘并释放"})
        elif kind == "stage_wb_dirty":
            stage_transfers += 1
            actions.append(_stage_action(no, pid, item))
            writebacks += 1
            wb_ordinal += 1
            actions.append({"type": "writeback_dirty", "slot_no": no, "page_id": pid,
                            "writeback_ordinal": wb_ordinal,
                            "label": f"正文转暂存；第 {wb_ordinal} 次写回 P{pid:02d}（槽 {no}）并释放"})

    free_after = already_free + clean_releases + fixed_releases + moves + writebacks
    return {
        "target_start": start,
        "target_slots": targets,
        "stage_quota": stage_quota_i,
        "move_quota": move_quota_i,
        "writeback_quota": wb_quota_i,
        "staging_cap": staging_cap,
        "staging_used_before": staging_now,
        "stage_budget": stage_budget,
        "outside_free_slots": dest_numbers,
        "already_free": already_free,
        "clean_releases": clean_releases,
        "fixed_releases": fixed_releases,
        "stage_transfers": stage_transfers,
        "moves": moves,
        "writebacks": writebacks,
        "deferred": deferred,
        "deferred_pinned": deferred_pinned,
        "deferred_dirty": deferred_dirty,
        "free_after_batch": free_after,
        "target_will_be_full": free_after == TARGET_SIZE,
        "actions": actions,
        "computed_at": now_iso(),
    }


def _stage_action(slot_no: int, page_id: int | None, item: dict[str, Any] | None) -> dict[str, Any]:
    if item is None:
        raise ConflictError(f"槽 {slot_no} 缺少对应的待发项，无法转入暂存")
    return {
        "type": "stage_transfer",
        "slot_no": slot_no,
        "page_id": page_id,
        "item_id": item["id"],
        "order_id": item["order_id"],
        "seq": item["seq"],
        "label": (
            f"把第 {item['seq'] + 1} 页 P{page_id:02d} 的待发正文从固定槽 {slot_no} "
            "转入剩余槽外暂存"
        ),
    }


def batch_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    data = dict(row)
    raw_targets = data.get("target_slots")
    data["target_slots"] = json.loads(raw_targets) if raw_targets else []
    for key in ("preliminary_plan_json", "plan_json", "result_json"):
        raw = data.get(key)
        short = key.removesuffix("_json")
        if raw:
            data[short] = json.loads(raw)
        else:
            data[short] = None
    data.pop("preliminary_plan_json", None)
    data.pop("plan_json", None)
    data.pop("result_json", None)
    return data


def get_batch(conn: sqlite3.Connection, batch_id: int) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT * FROM compaction_batches WHERE id = ?", (batch_id,)
    ).fetchone()
    return batch_to_dict(row)


def get_current_batch_id(conn: sqlite3.Connection) -> int | None:
    raw = get_kv(conn, "current_batch_id")
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def get_current_batch(conn: sqlite3.Connection) -> dict[str, Any] | None:
    batch_id = get_current_batch_id(conn)
    if batch_id is not None:
        batch = get_batch(conn, batch_id)
        if batch is not None:
            return batch
    row = conn.execute(
        "SELECT * FROM compaction_batches ORDER BY id DESC LIMIT 1"
    ).fetchone()
    return batch_to_dict(row)


def create_batch(
    conn: sqlite3.Connection,
    target_start: Any,
    move_quota: Any = 1,
    writeback_quota: Any = 1,
    fail_on_writeback_index: Any = 0,
    run_now: bool = False,
    stage_quota: Any = TARGET_SIZE,
) -> dict[str, Any]:
    start = validate_target_start(target_start)
    move_q = as_int(move_quota, "搬页限额", 0, TARGET_SIZE)
    wb_q = as_int(writeback_quota, "写回限额", 0, TARGET_SIZE)
    stage_q = as_int(stage_quota, "转入暂存限额", 0, TARGET_SIZE)
    fail_index = as_int(fail_on_writeback_index, "写回故障序号", 0, 99)

    plan = compute_plan(conn, start, stage_q, move_q, wb_q)
    ts = now_iso()

    current_id = get_current_batch_id(conn)
    if current_id is not None:
        conn.execute(
            """
            UPDATE compaction_batches SET status = 'cancelled', updated_at = ?
             WHERE id = ? AND status IN ('paused', 'rolled_back')
            """,
            (ts, current_id),
        )

    cur = conn.execute(
        """
        INSERT INTO compaction_batches(
            target_start, target_slots, stage_quota, move_quota, writeback_quota,
            fail_on_writeback_index, status, preliminary_plan_json,
            plan_json, result_json, error, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, 'paused', ?, NULL, NULL, NULL, ?, ?)
        """,
        (
            start,
            json.dumps(target_slot_numbers(start)),
            stage_q,
            move_q,
            wb_q,
            fail_index,
            json.dumps(plan, ensure_ascii=False),
            ts,
            ts,
        ),
    )
    batch_id = int(cur.lastrowid)
    set_kv(conn, "current_batch_id", str(batch_id))
    set_kv(conn, "active_target_start", str(start))
    add_event(
        conn,
        "batch_created",
        (
            f"已选定整理目标槽 {start}..{start + 3}：暂存限额 {stage_q}、"
            f"搬页 {move_q}、写回 {wb_q}；整理暂停，来宾可继续读写，发送回执等待也不受影响。"
        ),
        {"batch_id": batch_id, "plan": plan},
    )
    conn.commit()

    if run_now or plan["already_free"] == TARGET_SIZE:
        return execute_batch(conn, batch_id)
    return get_batch(conn, batch_id)  # type: ignore[return-value]


def update_fault(
    conn: sqlite3.Connection, batch_id: int, fail_on_writeback_index: Any
) -> dict[str, Any]:
    fail_index = as_int(fail_on_writeback_index, "写回故障序号", 0, 99)
    batch = get_batch(conn, batch_id)
    if batch is None:
        raise NotFoundError(f"找不到整理批次 {batch_id}")
    if batch["status"] not in ("paused", "rolled_back"):
        raise ConflictError("只有暂停或已回滚、待继续的批次可以修改故障注入")
    conn.execute(
        "UPDATE compaction_batches SET fail_on_writeback_index=?, updated_at=? WHERE id=?",
        (fail_index, now_iso(), batch_id),
    )
    add_event(conn, "fault_config", f"批次 {batch_id} 故障序号更新为 {fail_index}",
             {"fail_on_writeback_index": fail_index})
    conn.commit()
    return get_batch(conn, batch_id)  # type: ignore[return-value]


def execute_batch(
    conn: sqlite3.Connection, batch_id: int, clear_fault: bool = False
) -> dict[str, Any]:
    batch = get_batch(conn, batch_id)
    if batch is None:
        raise NotFoundError(f"找不到整理批次 {batch_id}")
    if batch["status"] not in ("paused", "rolled_back"):
        raise ConflictError(f"批次 {batch_id} 状态为 {batch['status']}，不能继续执行")

    if clear_fault:
        batch["fail_on_writeback_index"] = 0
        conn.execute(
            "UPDATE compaction_batches SET fail_on_writeback_index=0, updated_at=? WHERE id=?",
            (now_iso(), batch_id),
        )
        conn.commit()

    start = batch["target_start"]
    move_q = batch["move_quota"]
    wb_q = batch["writeback_quota"]
    stage_q = batch.get("stage_quota", TARGET_SIZE)
    fail_index = int(batch.get("fail_on_writeback_index") or 0)
    targets = batch["target_slots"]

    conn.execute("BEGIN IMMEDIATE")
    executed: list[dict[str, Any]] = []
    actual = {"stage_transfers": 0, "clean": 0, "fixed": 0, "moves": 0, "wbs": 0}
    wb_seen = 0

    try:
        plan = compute_plan(conn, start, stage_q, move_q, wb_q)

        # Phase 1: move pending send bodies from pinned slots into staging and
        # repoint send items.  Same transaction as everything else, so a later
        # writeback failure restores pins and removes these staging rows.
        for action in plan["actions"]:
            if action["type"] != "stage_transfer":
                continue
            item = conn.execute(
                "SELECT * FROM send_items WHERE id=?", (action["item_id"],)
            ).fetchone()
            slot = conn.execute(
                "SELECT * FROM slots WHERE slot_no=?", (action["slot_no"],)
            ).fetchone()
            if item is None or slot is None or not slot["pinned"]:
                raise ConflictError("待转暂存的固定槽/待发项状态已变化，整批回滚")
            ts = now_iso()
            scur = conn.execute(
                """
                INSERT INTO staging_pages(
                    order_id, item_id, seq, page_id, content, reason, created_at
                ) VALUES (?, ?, ?, ?, ?, 'compaction_transfer', ?)
                """,
                (
                    item["order_id"],
                    item["id"],
                    item["seq"],
                    item["page_id"],
                    slot["content"],
                    ts,
                ),
            )
            conn.execute(
                "UPDATE send_items SET source_type='staging', staging_id=? WHERE id=?",
                (int(scur.lastrowid), item["id"]),
            )
            conn.execute(
                "UPDATE slots SET pinned=0, updated_at=? WHERE slot_no=? AND pinned=1",
                (ts, action["slot_no"]),
            )
            actual["stage_transfers"] += 1
            executed.append({**action, "staging_id": int(scur.lastrowid)})

        # Phase 2a: release clean old-VM pages.
        for action in plan["actions"]:
            if action["type"] != "release_clean":
                continue
            no, pid = action["slot_no"], action["page_id"]
            cur = conn.execute(
                """
                UPDATE slots
                   SET owner=NULL, role='free', page_id=NULL, dirty=0,
                       content=NULL, pinned=0, updated_at=?
                 WHERE slot_no=? AND owner=? AND page_id=? AND dirty=0 AND pinned=0
                """,
                (now_iso(), no, OLD_VM, pid),
            )
            if cur.rowcount != 1:
                raise ConflictError(f"干净页 P{pid:02d} 在执行前发生变化，整批回滚")
            actual["clean"] += 1
            executed.append(action)

        # Phase 2b: release NIC-frozen slots after their snapshot went staging.
        for action in plan["actions"]:
            if action["type"] != "release_fixed":
                continue
            no = action["slot_no"]
            cur = conn.execute(
                """
                UPDATE slots
                   SET owner=NULL, role='free', page_id=NULL, dirty=0,
                       content=NULL, pinned=0, updated_at=?
                 WHERE slot_no=? AND owner=?
                """,
                (now_iso(), no, FIXED_OWNER),
            )
            if cur.rowcount != 1:
                raise ConflictError(f"NIC 冻结槽 {no} 状态已变化，整批回滚")
            actual["fixed"] += 1
            executed.append(action)

        # Phase 3: move dirty pages to outside free slots.
        for action in plan["actions"]:
            if action["type"] != "move_dirty":
                continue
            src_no, dest_no, pid = action["from_slot"], action["to_slot"], action["page_id"]
            src = conn.execute("SELECT * FROM slots WHERE slot_no=?", (src_no,)).fetchone()
            dest = conn.execute("SELECT * FROM slots WHERE slot_no=?", (dest_no,)).fetchone()
            if src is None or src["owner"] != OLD_VM or src["page_id"] != pid or not src["dirty"] or src["pinned"]:
                raise ConflictError(f"源槽 {src_no} 的脏页状态已变化或仍被固定，整批回滚")
            if dest is None or dest["owner"] is not None or dest["page_id"] is not None:
                raise ConflictError(f"区外目标空槽 {dest_no} 已被占用，整批回滚")
            ts = now_iso()
            content = src["content"]
            conn.execute(
                """
                UPDATE slots SET owner=NULL, role='free', page_id=NULL, dirty=0,
                       content=NULL, pinned=0, updated_at=? WHERE slot_no=?
                """,
                (ts, src_no),
            )
            conn.execute(
                """
                UPDATE slots
                   SET owner=?, role='cache', page_id=?, dirty=1, content=?,
                       pinned=0, updated_at=?
                 WHERE slot_no=? AND owner IS NULL AND page_id IS NULL
                """,
                (OLD_VM, pid, content, ts, dest_no),
            )
            actual["moves"] += 1
            executed.append({**action, "content_excerpt": (content or "")[:80]})

        # Phase 4: write back dirty pages (with simulated failure injection).
        for action in plan["actions"]:
            if action["type"] != "writeback_dirty":
                continue
            wb_seen += 1
            if fail_index and wb_seen == fail_index:
                raise WritebackSimulated(wb_seen, action["page_id"], action["slot_no"])
            no, pid = action["slot_no"], action["page_id"]
            src = conn.execute("SELECT * FROM slots WHERE slot_no=?", (no,)).fetchone()
            if src is None or src["owner"] != OLD_VM or src["page_id"] != pid or not src["dirty"] or src["pinned"]:
                raise ConflictError(f"待写回槽 {no} 的脏页状态已变化或仍被固定，整批回滚")
            ts = now_iso()
            conn.execute(
                """
                INSERT INTO disk_pages(page_id, content, write_count, updated_at)
                VALUES (?, ?, 1, ?)
                ON CONFLICT(page_id) DO UPDATE SET
                    content=excluded.content,
                    write_count=disk_pages.write_count + 1,
                    updated_at=excluded.updated_at
                """,
                (pid, src["content"], ts),
            )
            conn.execute(
                """
                UPDATE slots SET owner=NULL, role='free', page_id=NULL, dirty=0,
                       content=NULL, pinned=0, updated_at=? WHERE slot_no=?
                """,
                (ts, no),
            )
            actual["wbs"] += 1
            executed.append(action)

        target_rows = conn.execute(
            f"SELECT * FROM slots WHERE slot_no IN ({','.join('?' for _ in targets)})",
            targets,
        ).fetchall()
        all_free = all(
            row["owner"] is None and row["page_id"] is None and not row["pinned"]
            for row in target_rows
        )

        allocated = False
        allocation: dict[str, Any] | None = None
        if all_free:
            ts = now_iso()
            cur = conn.execute(
                f"""
                UPDATE slots
                   SET owner=?, role='hugepage', page_id=NULL, dirty=0,
                       content=NULL, pinned=0, updated_at=?
                 WHERE slot_no IN ({','.join('?' for _ in targets)})
                   AND owner IS NULL AND page_id IS NULL AND pinned=0
                """,
                (NEW_VM, ts, *targets),
            )
            if cur.rowcount != TARGET_SIZE:
                raise ConflictError("目标槽并非全部空闲，停止分配新虚拟机大页")
            allocated = True
            allocation = {
                "target_start": start,
                "target_slots": targets,
                "allocated_at": ts,
                "batch_id": batch_id,
                "owner": NEW_VM,
            }
            set_kv(conn, "last_allocation", json.dumps(allocation, ensure_ascii=False))
            delete_kv(conn, "active_target_start")

        result = {
            "executed_at": now_iso(),
            "actual_stage_transfers": actual["stage_transfers"],
            "actual_clean_releases": actual["clean"],
            "actual_fixed_releases": actual["fixed"],
            "actual_moves": actual["moves"],
            "actual_writebacks": actual["wbs"],
            "target_slots": targets,
            "target_all_free_before_allocation": all_free,
            "allocated_to_new_vm": allocated,
            "allocation": allocation,
            "executed_actions": executed,
        }
        status = "allocated" if allocated else "applied"
        conn.execute(
            """
            UPDATE compaction_batches
               SET status=?, plan_json=?, result_json=?, error=NULL, updated_at=?
             WHERE id=?
            """,
            (status, json.dumps(plan, ensure_ascii=False),
             json.dumps(result, ensure_ascii=False), now_iso(), batch_id),
        )
        if allocated:
            delete_kv(conn, "current_batch_id")
        add_event(
            conn,
            "batch_applied",
            (
                f"整理批次 {batch_id} 完成：转暂存 {actual['stage_transfers']}，"
                f"搬页 {actual['moves']}，写回 {actual['wbs']}，"
                f"干净释放 {actual['clean']}，冻结槽回收 {actual['fixed']}。"
                + ("四槽已齐，立即分配给新虚拟机。" if allocated else "目标尚未全部腾出。")
            ),
            result,
        )
        conn.commit()
        return get_batch(conn, batch_id)  # type: ignore[return-value]

    except WritebackSimulated as exc:
        conn.rollback()
        message = (
            f"第 {exc.ordinal} 次写回（P{exc.page_id:02d}，槽 {exc.slot_no}）模拟失败；"
            "本批整理以及其中“待发正文转暂存/固定解除”等发送占用改动已随同一事务"
            "全部撤销、回到批前。暂停期间已独立提交的来宾改写保留。"
        )
        rollback_result = {
            "rolled_back": True,
            "allocated_to_new_vm": False,
            # Zeroed top-level counts keep the pre-existing API shape; the
            # durable_* names make the post-ROLLBACK semantics explicit.
            "actual_stage_transfers": 0,
            "actual_moves": 0,
            "actual_writebacks": 0,
            "actual_clean_releases": 0,
            "durable_actual_stage_transfers": 0,
            "durable_actual_moves": 0,
            "durable_actual_writebacks": 0,
            "durable_actual_clean_releases": 0,
            "attempted_before_failure": {
                **actual,
                "clean_releases": actual["clean"],
                "writebacks_before_failed_ordinal": actual["wbs"],
                "actions": executed,
            },
            "failed_writeback": {
                "ordinal": exc.ordinal, "page_id": exc.page_id, "slot_no": exc.slot_no
            },
            "message": message,
        }
        ts = now_iso()
        conn.execute(
            """
            UPDATE compaction_batches
               SET status='rolled_back', error=?, result_json=?, updated_at=?
             WHERE id=?
            """,
            (message, json.dumps(rollback_result, ensure_ascii=False), ts, batch_id),
        )
        add_event(conn, "batch_rollback", message,
                  {"batch_id": batch_id, **rollback_result["failed_writeback"]})
        latest = get_batch(conn, batch_id)
        raise BatchRolledBack(message, latest) from exc
    except Exception:
        conn.rollback()
        raise


def cancel_target(conn: sqlite3.Connection) -> None:
    batch = get_current_batch(conn)
    if batch and batch["status"] in ("paused", "rolled_back"):
        conn.execute(
            "UPDATE compaction_batches SET status='cancelled', updated_at=? WHERE id=?",
            (now_iso(), batch["id"]),
        )
        conn.commit()
    delete_kv(conn, "active_target_start")
    delete_kv(conn, "current_batch_id")
    add_event(conn, "target_cancelled", "已取消当前整理目标。")
    conn.commit()


def get_active_target(conn: sqlite3.Connection) -> int | None:
    raw = get_kv(conn, "active_target_start")
    if raw in (None, ""):
        return None
    try:
        return validate_target_start(int(raw))
    except (TypeError, ValueError, ValidationError):
        return None


# ---------------------------------------------------------------------------
# Guest read/write with copy-on-write for pinned send slots
# ---------------------------------------------------------------------------


def get_disk_page(conn: sqlite3.Connection, page_id: int) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM disk_pages WHERE page_id=?", (page_id,)).fetchone()


def _write_disk(conn: sqlite3.Connection, pid: int, content: str, ts: str) -> None:
    conn.execute(
        """
        INSERT INTO disk_pages(page_id, content, write_count, updated_at)
        VALUES (?, ?, 1, ?)
        ON CONFLICT(page_id) DO UPDATE SET
            content=excluded.content,
            write_count=disk_pages.write_count + 1,
            updated_at=excluded.updated_at
        """,
        (pid, content, ts),
    )


def guest_read(conn: sqlite3.Connection, page_id: Any) -> dict[str, Any]:
    pid = as_int(page_id, "磁盘页号", 0, DISK_PAGE_COUNT - 1)
    with immediate_transaction(conn):
        cached = resident_slot_for_page(conn, pid)
        if cached is not None:
            result = {
                "mode": "hit",
                "page_id": pid,
                "slot_no": cached["slot_no"],
                "dirty": bool(cached["dirty"]),
                "pinned": bool(cached["pinned"]),
                "content": cached["content"],
                "message": f"命中当前缓存：槽 {cached['slot_no']}，读取最新值。",
            }
            add_event(conn, "guest_read_hit", result["message"],
                      {"page_id": pid, "slot_no": cached["slot_no"]})
            return result

        target = get_active_target(conn)
        outside = external_free_slots(conn, target)
        disk = get_disk_page(conn, pid)
        disk_content = disk["content"] if disk is not None else f"DISK-P{pid:02d}: zero page."
        if outside:
            slot = outside[0]
            conn.execute(
                """
                UPDATE slots SET owner=?, role='cache', page_id=?, dirty=0,
                       content=?, pinned=0, updated_at=?
                 WHERE slot_no=? AND owner IS NULL AND page_id IS NULL
                """,
                (OLD_VM, pid, disk_content, now_iso(), slot["slot_no"]),
            )
            result = {
                "mode": "miss_recached", "page_id": pid, "slot_no": slot["slot_no"],
                "protected_target_start": target, "content": disk_content,
                "message": f"缺页：使用区外空槽 {slot['slot_no']} 重新缓存 P{pid:02d}。",
            }
            add_event(conn, "guest_read_miss", result["message"], result)
            return result

        result = {
            "mode": "direct_disk", "page_id": pid, "slot_no": None,
            "content": disk_content,
            "message": "缺页且区外无空槽：直读后备盘，不建立缓存。",
        }
        add_event(conn, "guest_read_direct", result["message"], {"page_id": pid})
        return result


def guest_write(
    conn: sqlite3.Connection, page_id: Any, content: Any, marker: bool = False
) -> dict[str, Any]:
    pid = as_int(page_id, "磁盘页号", 0, DISK_PAGE_COUNT - 1)
    if marker:
        content = f"GUEST-REWRITE P{pid:02d} @ {now_iso()} #{datetime.now().microsecond}"
    if not isinstance(content, str):
        raise ValidationError("写入内容必须是文本")
    if marker:
        content = content.strip()
    if not content:
        raise ValidationError("写入内容不能为空")
    if len(content.encode("utf-8")) > PAGE_SIZE:
        raise ValidationError(f"页内容不能超过 {PAGE_SIZE} 字节")

    with immediate_transaction(conn):
        cached = resident_slot_for_page(conn, pid)
        ts = now_iso()

        if cached is not None:
            no = cached["slot_no"]
            if not cached["pinned"]:
                conn.execute(
                    "UPDATE slots SET dirty=1, content=?, updated_at=? WHERE slot_no=?",
                    (content, ts, no),
                )
                result = {
                    "mode": "hit_dirty", "page_id": pid, "slot_no": no,
                    "dirty": True, "content": content,
                    "message": f"命中缓存槽 {no}：已改写并置脏，来宾随后读到新值。",
                }
                add_event(conn, "guest_write_hit", result["message"],
                          {"page_id": pid, "slot_no": no})
                return result

            # --- Write to a pinned send slot: preserve submit snapshot. ---
            order = get_active_order(conn)
            item = None
            if order is not None:
                for it in order["items"]:
                    if it["source_type"] == "slot" and it["source_slot_no"] == no:
                        item = it
                        break
            if item is None:
                # Should be impossible (pinned implies an active send item),
                # but never block a guest write: unpin and update normally.
                conn.execute("UPDATE slots SET pinned=0, dirty=1, content=? WHERE slot_no=?",
                             (content, ts, no))
                result = {"mode": "hit_dirty", "page_id": pid, "slot_no": no,
                          "content": content,
                          "message": "固定状态缺少待发项，已解除固定并写入新值。"}
                return result

            cap = order["staging_cap"]
            used = staging_used(conn, order["id"])
            if used < cap:
                # Copy-on-write spill: old body -> staging, item repoints,
                # then the same slot receives the guest's new version.
                scur = conn.execute(
                    """
                    INSERT INTO staging_pages(
                        order_id, item_id, seq, page_id, content, reason, created_at
                    ) VALUES (?, ?, ?, ?, ?, 'cow_rewrite', ?)
                    """,
                    (order["id"], item["id"], item["seq"], pid, cached["content"], ts),
                )
                sid = int(scur.lastrowid)
                conn.execute(
                    "UPDATE send_items SET source_type='staging', staging_id=? WHERE id=?",
                    (sid, item["id"]),
                )
                conn.execute(
                    "UPDATE slots SET pinned=0, dirty=1, content=?, updated_at=? WHERE slot_no=?",
                    (content, ts, no),
                )
                result = {
                    "mode": "hit_dirty_cow_staging", "page_id": pid, "slot_no": no,
                    "staging_id": sid, "dirty": True, "content": content,
                    "message": (
                        f"改写固定槽 {no}：提交时正文已复制到暂存 #{sid} 供网卡发送，"
                        "槽内已是新值，来宾读到新写入。"
                    ),
                }
                add_event(conn, "guest_write_cow", result["message"],
                           {"page_id": pid, "slot_no": no, "staging_id": sid})
                return result

            # Staging full: freeze this slot as a NIC-only snapshot and remap
            # the guest's new version through the ordinary miss-write path.
            conn.execute(
                """
                UPDATE slots SET owner=?, role='fixed', pinned=1, updated_at=?
                 WHERE slot_no=?
                """,
                (FIXED_OWNER, ts, no),
            )
            target = get_active_target(conn)
            outside = external_free_slots(conn, target)
            if outside:
                dest = outside[0]["slot_no"]
                conn.execute(
                    """
                    UPDATE slots SET owner=?, role='cache', page_id=?, dirty=1,
                           content=?, pinned=0, updated_at=?
                     WHERE slot_no=? AND owner IS NULL AND page_id IS NULL
                    """,
                    (OLD_VM, pid, content, ts, dest),
                )
                result = {
                    "mode": "cow_frozen_remap", "page_id": pid, "slot_no": dest,
                    "frozen_slot": no, "dirty": True, "content": content,
                    "message": (
                        f"暂存已满：旧槽 {no} 冻结为网卡快照槽，来宾新值已重映射到 "
                        f"槽 {dest} 并置脏；两边互不影响。"
                    ),
                }
            else:
                _write_disk(conn, pid, content, ts)
                result = {
                    "mode": "cow_frozen_direct", "page_id": pid, "slot_no": None,
                    "frozen_slot": no, "dirty": False, "content": content,
                    "message": (
                        f"暂存已满且无区外空槽：旧槽 {no} 冻结为网卡快照槽，"
                        "来宾新值已直写后备盘，读取将得到新值。"
                    ),
                }
            add_event(conn, "guest_write_freeze", result["message"],
                      {"page_id": pid, "frozen_slot": no})
            return result

        # Miss path.
        target = get_active_target(conn)
        outside = external_free_slots(conn, target)
        if outside:
            no = outside[0]["slot_no"]
            conn.execute(
                """
                UPDATE slots SET owner=?, role='cache', page_id=?, dirty=1,
                       content=?, pinned=0, updated_at=?
                 WHERE slot_no=? AND owner IS NULL AND page_id IS NULL
                """,
                (OLD_VM, pid, content, ts, no),
            )
            result = {
                "mode": "miss_recached_dirty", "page_id": pid, "slot_no": no,
                "dirty": True, "content": content,
                "message": f"写缺页：已在区外空槽 {no} 建脏缓存。",
            }
            add_event(conn, "guest_write_miss", result["message"],
                      {"page_id": pid, "slot_no": no})
            return result

        _write_disk(conn, pid, content, ts)
        result = {
            "mode": "direct_disk_write", "page_id": pid, "slot_no": None,
            "dirty": False, "content": content,
            "message": "缺页且区外无空槽：已直写后备盘。",
        }
        add_event(conn, "guest_write_direct", result["message"], {"page_id": pid})
        return result


# ---------------------------------------------------------------------------
# Aggregated state for the web UI / API
# ---------------------------------------------------------------------------


def get_state(conn: sqlite3.Connection) -> dict[str, Any]:
    slots = [dict(row) for row in conn.execute("SELECT * FROM slots ORDER BY slot_no")]
    for s in slots:
        s["pinned"] = bool(s["pinned"])
        s["dirty"] = bool(s["dirty"])

    disk = [dict(row) for row in conn.execute("SELECT * FROM disk_pages ORDER BY page_id")]
    cached_by_page = {
        row["page_id"]: row["slot_no"]
        for row in conn.execute(
            "SELECT page_id, slot_no FROM slots WHERE owner=? AND page_id IS NOT NULL",
            (OLD_VM,),
        )
    }
    for page in disk:
        page["cached_slot"] = cached_by_page.get(page["page_id"])

    events = [
        dict(row)
        for row in conn.execute("SELECT * FROM events ORDER BY id DESC LIMIT 40")
    ]
    for event in events:
        raw = event.pop("detail_json", None)
        try:
            event["detail"] = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            event["detail"] = {}

    order = get_latest_order(conn)
    active_order = get_active_order(conn)

    staging_entries = [
        dict(row)
        for row in conn.execute("SELECT * FROM staging_pages ORDER BY id")
    ]
    staging_cap = (
        active_order["staging_cap"]
        if active_order
        else int(get_kv(conn, "staging_cap_default", "4"))
    )
    pin_cap = (
        active_order["pin_cap"]
        if active_order
        else int(get_kv(conn, "pin_cap_default", "4"))
    )

    item_by_slot: dict[int, dict[str, Any]] = {}
    if active_order:
        for item in active_order["items"]:
            if item["source_slot_no"] is not None:
                item_by_slot[item["source_slot_no"]] = item
    pins = []
    for s in slots:
        if s["pinned"]:
            it = item_by_slot.get(s["slot_no"])
            pins.append(
                {
                    "slot_no": s["slot_no"],
                    "page_id": s["page_id"],
                    "owner": s["owner"],
                    "role": s["role"],
                    "source_type": it["source_type"] if it else "slot",
                    "seq": it["seq"] if it else None,
                    "acked": it["acked"] if it else False,
                }
            )

    batch = get_current_batch(conn)
    live_plan = None
    if batch and batch["status"] in ("paused", "rolled_back"):
        try:
            live_plan = compute_plan(
                conn,
                batch["target_start"],
                batch.get("stage_quota", TARGET_SIZE),
                batch["move_quota"],
                batch["writeback_quota"],
            )
        except SimError as exc:
            live_plan = {"error": str(exc)}

    allocation_raw = get_kv(conn, "last_allocation")
    allocation = json.loads(allocation_raw) if allocation_raw else None
    target = get_active_target(conn)

    free_count = sum(1 for s in slots if s["owner"] is None and s["page_id"] is None)
    stats = {
        "free_slots": free_count,
        "old_vm_slots": sum(1 for s in slots if s["owner"] == OLD_VM),
        "new_vm_slots": sum(1 for s in slots if s["owner"] == NEW_VM),
        "fixed_slots": sum(1 for s in slots if s["owner"] == FIXED_OWNER),
        "dirty_slots": sum(1 for s in slots if s["owner"] == OLD_VM and s["dirty"]),
        "pinned_slots": sum(1 for s in slots if s["pinned"]),
        "pin_cap": pin_cap,
        "staging_used": len(staging_entries),
        "staging_cap": staging_cap,
        "outside_free_slots": len(external_free_slots(conn, target)),
        "order_active": active_order is not None,
        "order_acked": active_order["acked_count"] if active_order else 0,
        "order_total": active_order["total_count"] if active_order else 0,
    }

    return {
        "slots": slots,
        "disk_pages": disk,
        "events": events,
        "order": order,
        "active_order": active_order,
        "crash_arm": get_crash_arm(conn),
        "staging": {"used": len(staging_entries), "cap": staging_cap,
                    "entries": staging_entries},
        "staging_pages": staging_entries,
        "pins": pins,
        "pinned": pins,
        "current_batch": batch,
        "live_plan": live_plan,
        "active_target_start": target,
        "allocation": allocation,
        "choices": {
            "target_starts": [0, 4, 8, 12],
            "disk_pages": list(range(DISK_PAGE_COUNT)),
            "send_pages": list(range(DISK_PAGE_COUNT)),
        },
        "stats": stats,
    }
