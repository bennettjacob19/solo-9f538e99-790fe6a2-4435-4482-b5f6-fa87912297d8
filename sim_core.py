"""SQLite-backed simulation core for contiguous memory reclamation.

This module is intentionally independent of Flask so the important state
transition and rollback rules can be tested with the standard library.
"""

from __future__ import annotations

import base64
import json
import sqlite3
import zlib
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any

SLOT_COUNT = 16
PAGE_SIZE = 4096
TARGET_SIZE = 4
DISK_PAGE_COUNT = 32
OLD_VM = "old-vm"
NEW_VM = "new-vm"

# Compression pool configuration. Pool occupancy is measured in *compressed*
# bytes; the default cap is deliberately small so swap-out / shrink / overflow
# scenarios are easy to reproduce on the 16-slot sample.
DEFAULT_POOL_CAP = 4096
POOL_ROLE = "zpool"
COMPRESSION = "zlib"

# Tracks databases already initialized within this process. Restart recovery
# (voiding uncommitted pool shrinks) must run only on the first initialization
# of a database in a process, not on every new connection to the same DB.
_INITIALIZED_DBS: set[str] = set()
# Maps a live connection object id to its database path.
_CONN_PATHS: dict[int, str] = {}


class SimError(Exception):
    """Base class for expected simulation/request errors."""

    status_code = 400


class ValidationError(SimError):
    status_code = 400


class NotFoundError(SimError):
    status_code = 404


class ConflictError(SimError):
    status_code = 409


class PoolOverflow(ConflictError):
    """Raised when a pool write/swap-out cannot fit under the current cap."""

    status_code = 409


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


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def compress_body(content: str) -> tuple[bytes, int]:
    """Lossless zlib compression. Returns (blob, compressed byte length)."""
    blob = zlib.compress(content.encode("utf-8"), level=9)
    return blob, len(blob)


def decompress_body(blob: bytes) -> str:
    """Inverse of compress_body; verifies lossless round-trip."""
    return zlib.decompress(blob).decode("utf-8")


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
    _CONN_PATHS[id(conn)] = db_path
    return conn


@contextmanager
def immediate_transaction(conn: sqlite3.Connection):
    """Serialize state-changing guest operations with batch execution."""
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
            updated_at TEXT
        );

        CREATE TABLE IF NOT EXISTS disk_pages (
            page_id INTEGER PRIMARY KEY CHECK (page_id BETWEEN 0 AND 65535),
            content TEXT NOT NULL,
            write_count INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT
        );

        CREATE TABLE IF NOT EXISTS batches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            target_start INTEGER NOT NULL,
            target_slots TEXT NOT NULL,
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

        -- Compression pool: swapped-out old-VM resident pages live here as
        -- lossless zlib blobs. Pool pages never touch the backing disk.
        CREATE TABLE IF NOT EXISTS pool_pages (
            page_id INTEGER PRIMARY KEY CHECK (page_id BETWEEN 0 AND 65535),
            compressed BLOB NOT NULL,
            compressed_len INTEGER NOT NULL,
            raw_len INTEGER NOT NULL,
            dirty INTEGER NOT NULL DEFAULT 0 CHECK (dirty IN (0, 1)),
            origin_slot INTEGER,
            updated_at TEXT NOT NULL
        );

        -- Pool-shrink batches (operator lowers the compressed-byte cap).
        CREATE TABLE IF NOT EXISTS pool_shrinks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            old_cap INTEGER NOT NULL,
            new_cap INTEGER NOT NULL,
            status TEXT NOT NULL,
            prepared_plan_json TEXT,
            result_json TEXT,
            error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        -- Staging area for a paused shrink: decompressed bodies prepared in
        -- short transactions so guest reads/writes are never blocked.
        CREATE TABLE IF NOT EXISTS pool_shrink_items (
            shrink_id INTEGER NOT NULL,
            page_id INTEGER NOT NULL,
            target_slot INTEGER NOT NULL,
            decompressed TEXT,
            compressed_len INTEGER NOT NULL,
            dirty INTEGER NOT NULL DEFAULT 0,
            prepared_at TEXT,
            PRIMARY KEY (shrink_id, page_id)
        );
        """
    )
    count = conn.execute("SELECT COUNT(*) AS c FROM slots").fetchone()["c"]
    if count == 0:
        seed_sample(conn)

    db_path = _CONN_PATHS.get(id(conn), f"anon-{id(conn)}")
    is_fresh_process_init = db_path not in _INITIALIZED_DBS
    if is_fresh_process_init:
        # Restart recovery: a shrink whose commit did not finish is void. The
        # old cap stays in force, no partial migration is left behind, and
        # guest writes already committed in their own transactions remain.
        pending = conn.execute(
            """
            SELECT id FROM pool_shrinks
             WHERE status IN ('paused', 'preparing', 'rejected')
            """
        ).fetchall()
        if pending:
            ts = now_iso()
            conn.executemany(
                "UPDATE pool_shrinks SET status = 'void_restart', updated_at = ? WHERE id = ?",
                [(ts, row["id"]) for row in pending],
            )
            conn.execute("DELETE FROM pool_shrink_items")
            for row in pending:
                add_event(
                    conn,
                    "pool_shrink_restart_void",
                    f"重启恢复：缩池批次 {row['id']} 提交前重启，本次缩池作废，沿用旧上限。",
                    {"shrink_id": row["id"]},
                )
            conn.commit()
        _INITIALIZED_DBS.add(db_path)

    if get_kv(conn, "pool_cap") is None:
        set_kv(conn, "pool_cap", str(DEFAULT_POOL_CAP))
        conn.commit()


def reset_sample(conn: sqlite3.Connection) -> None:
    db_path = _CONN_PATHS.get(id(conn))
    conn.executescript(
        """
        DROP TABLE IF EXISTS slots;
        DROP TABLE IF EXISTS disk_pages;
        DROP TABLE IF EXISTS batches;
        DROP TABLE IF EXISTS events;
        DROP TABLE IF EXISTS kv;
        DROP TABLE IF EXISTS pool_pages;
        DROP TABLE IF EXISTS pool_shrinks;
        DROP TABLE IF EXISTS pool_shrink_items;
        """
    )
    if db_path is not None:
        _INITIALIZED_DBS.discard(db_path)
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
            INSERT INTO slots(slot_no, owner, role, page_id, dirty, content, updated_at)
            VALUES (?, NULL, 'free', NULL, 0, NULL, ?)
            """,
            (slot_no, ts),
        )

    for page_id in range(DISK_PAGE_COUNT):
        # Repetitive padding keeps each page distinctive while giving zlib
        # plenty of redundancy, so compressed bytes are visibly smaller.
        padding = (f" PATTERN-P{page_id:02d}-REPEAT" * 24)
        conn.execute(
            """
            INSERT INTO disk_pages(page_id, content, write_count, updated_at)
            VALUES (?, ?, 0, ?)
            """,
            (
                page_id,
                f"DISK-P{page_id:02d}: stable backing-page content; uncached pages can be faulted."
                + padding,
                ts,
            ),
        )

    # Required sample for target slots 0..3:
    # slot 0: dirty page 0
    # slot 1: clean page 1
    # slot 2: dirty page 2
    # slot 3: free
    dirty0 = (
        "LIVE-P00: dirty write in slot 0, not yet on backing disk."
        + " LIVE-P00-PATTERN" * 24
    )
    dirty2 = (
        "LIVE-P02: dirty write in slot 2, not yet on backing disk."
        + " LIVE-P02-PATTERN" * 24
    )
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
                   content = ?, updated_at = ?
             WHERE slot_no = ?
            """,
            (OLD_VM, page_id, dirty, content, ts, slot_no),
        )

    set_kv(conn, "sample", "default-16-slot-layout")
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


def as_int(value: Any, name: str, minimum: int = 0, maximum: int = 65535) -> int:
    if isinstance(value, bool):
        # JSON true is not a valid numeric quota/page number here.
        raise ValidationError(f"{name} 必须是整数")
    try:
        ivalue = int(value)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{name} 必须是整数") from exc
    if ivalue < minimum or ivalue > maximum:
        raise ValidationError(f"{name} 必须在 {minimum}..{maximum} 之间")
    return ivalue


def validate_target_start(target_start: Any) -> int:
    start = as_int(target_start, "首槽编号", minimum=0, maximum=SLOT_COUNT - TARGET_SIZE)
    if start % TARGET_SIZE != 0:
        raise ValidationError(
            f"首槽编号必须是 {TARGET_SIZE} 的倍数（可选 0、4、8、12）"
        )
    return start


def target_slot_numbers(target_start: int) -> list[int]:
    return list(range(target_start, target_start + TARGET_SIZE))


def external_free_slots(
    conn: sqlite3.Connection, target_start: int | None
) -> list[sqlite3.Row]:
    if target_start is None:
        rows = conn.execute(
            """
            SELECT * FROM slots
             WHERE owner IS NULL AND page_id IS NULL
             ORDER BY slot_no
            """
        ).fetchall()
        return list(rows)

    targets = target_slot_numbers(target_start)
    placeholders = ",".join("?" for _ in targets)
    rows = conn.execute(
        f"""
        SELECT * FROM slots
         WHERE owner IS NULL AND page_id IS NULL
           AND slot_no NOT IN ({placeholders})
         ORDER BY slot_no
        """,
        targets,
    ).fetchall()
    return list(rows)


def compute_plan(
    conn: sqlite3.Connection,
    target_start: Any,
    move_quota: Any,
    writeback_quota: Any,
) -> dict[str, Any]:
    start = validate_target_start(target_start)
    move_quota = as_int(move_quota, "搬页限额", 0, SLOT_COUNT)
    writeback_quota = as_int(writeback_quota, "写回限额", 0, SLOT_COUNT)
    targets = target_slot_numbers(start)

    placeholders = ",".join("?" for _ in targets)
    target_rows = conn.execute(
        f"SELECT * FROM slots WHERE slot_no IN ({placeholders}) ORDER BY slot_no",
        targets,
    ).fetchall()

    if any(row["owner"] == NEW_VM for row in target_rows):
        raise ConflictError("目标槽中已有分配给新虚拟机的大页，不能再次整理")

    actions: list[dict[str, Any]] = []
    dirty_rows: list[sqlite3.Row] = []
    already_free = 0
    clean_count = 0

    for row in target_rows:
        if row["owner"] is None and row["page_id"] is None:
            already_free += 1
            actions.append(
                {
                    "type": "already_free",
                    "slot_no": row["slot_no"],
                    "label": f"槽 {row['slot_no']} 已空",
                }
            )
        elif row["owner"] == OLD_VM and row["page_id"] is not None:
            page_id = row["page_id"]
            if row["dirty"]:
                dirty_rows.append(row)
                actions.append(
                    {
                        "type": "pending_dirty",
                        "slot_no": row["slot_no"],
                        "page_id": page_id,
                        "dirty": True,
                        "label": f"槽 {row['slot_no']} 的脏页 P{page_id:02d} 待决定",
                    }
                )
            else:
                clean_count += 1
                actions.append(
                    {
                        "type": "release_clean",
                        "slot_no": row["slot_no"],
                        "page_id": page_id,
                        "label": f"直接释放槽 {row['slot_no']} 的干净页 P{page_id:02d}",
                    }
                )
        else:
            raise ConflictError(
                f"槽 {row['slot_no']} 状态不受支持：owner={row['owner']!r}"
            )

    outside = external_free_slots(conn, start)
    outside_numbers = [row["slot_no"] for row in outside]

    move_count = min(move_quota, len(outside_numbers), len(dirty_rows))
    writeback_count = min(
        writeback_quota, max(0, len(dirty_rows) - move_count)
    )

    final_actions: list[dict[str, Any]] = []
    # Preserve non-dirty/free entries first for a readable plan.
    for action in actions:
        if action["type"] != "pending_dirty":
            final_actions.append(action)

    for index, row in enumerate(dirty_rows):
        page_id = row["page_id"]
        slot_no = row["slot_no"]
        if index < move_count:
            to_slot = outside_numbers[index]
            final_actions.append(
                {
                    "type": "move_dirty",
                    "slot_no": slot_no,
                    "from_slot": slot_no,
                    "to_slot": to_slot,
                    "page_id": page_id,
                    "label": (
                        f"搬移脏页 P{page_id:02d}：槽 {slot_no} → 区外空槽 {to_slot}"
                    ),
                }
            )
        elif index < move_count + writeback_count:
            wb_ordinal = index - move_count + 1
            final_actions.append(
                {
                    "type": "writeback_dirty",
                    "slot_no": slot_no,
                    "page_id": page_id,
                    "writeback_ordinal": wb_ordinal,
                    "label": (
                        f"第 {wb_ordinal} 次写回：槽 {slot_no} 的 P{page_id:02d}"
                        " → 后备盘，然后释放"
                    ),
                }
            )
        else:
            final_actions.append(
                {
                    "type": "deferred_dirty",
                    "slot_no": slot_no,
                    "page_id": page_id,
                    "label": f"限额不足，槽 {slot_no} 的脏页 P{page_id:02d} 暂留",
                }
            )

    final_actions.sort(key=lambda item: item["slot_no"])
    free_after = already_free + clean_count + move_count + writeback_count
    return {
        "target_start": start,
        "target_slots": targets,
        "move_quota": move_quota,
        "writeback_quota": writeback_quota,
        "outside_free_slots": outside_numbers,
        "already_free": already_free,
        "clean_releases": clean_count,
        "moves": move_count,
        "writebacks": writeback_count,
        "deferred": len(dirty_rows) - move_count - writeback_count,
        "free_after_batch": free_after,
        "target_will_be_full": free_after == TARGET_SIZE,
        "actions": final_actions,
        "computed_at": now_iso(),
    }


def batch_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    data = dict(row)
    for key in ("target_slots", "preliminary_plan_json", "plan_json", "result_json"):
        raw = data.get(key)
        if key == "target_slots":
            data[key] = json.loads(raw) if raw else []
        elif raw:
            short_key = key.removesuffix("_json")
            data[short_key] = json.loads(raw)
    return data


def get_batch(conn: sqlite3.Connection, batch_id: int) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM batches WHERE id = ?", (batch_id,)).fetchone()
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
    if batch_id is None:
        row = conn.execute("SELECT * FROM batches ORDER BY id DESC LIMIT 1").fetchone()
        return batch_to_dict(row)
    batch = get_batch(conn, batch_id)
    if batch is None:
        row = conn.execute("SELECT * FROM batches ORDER BY id DESC LIMIT 1").fetchone()
        return batch_to_dict(row)
    return batch


def create_batch(
    conn: sqlite3.Connection,
    target_start: Any,
    move_quota: Any,
    writeback_quota: Any,
    fail_on_writeback_index: Any = 0,
    run_now: bool = False,
) -> dict[str, Any]:
    start = validate_target_start(target_start)
    move_quota = as_int(move_quota, "搬页限额", 0, SLOT_COUNT)
    writeback_quota = as_int(writeback_quota, "写回限额", 0, SLOT_COUNT)
    fail_index = as_int(fail_on_writeback_index, "写回故障序号", 0, 99)

    # Validate target state before inserting anything.
    plan = compute_plan(conn, start, move_quota, writeback_quota)
    ts = now_iso()

    current_id = get_current_batch_id(conn)
    if current_id is not None:
        conn.execute(
            """
            UPDATE batches SET status = 'cancelled', updated_at = ?
             WHERE id = ? AND status IN ('paused', 'rolled_back')
            """,
            (ts, current_id),
        )

    cur = conn.execute(
        """
        INSERT INTO batches(
            target_start, target_slots, move_quota, writeback_quota,
            fail_on_writeback_index, status, preliminary_plan_json,
            plan_json, result_json, error, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, 'paused', ?, NULL, NULL, NULL, ?, ?)
        """,
        (
            start,
            json.dumps(target_slot_numbers(start)),
            move_quota,
            writeback_quota,
            fail_index,
            json.dumps(plan, ensure_ascii=False),
            ts,
            ts,
        ),
    )
    batch_id = cur.lastrowid
    set_kv(conn, "current_batch_id", str(batch_id))
    set_kv(conn, "active_target_start", str(start))
    add_event(
        conn,
        "batch_created",
        f"已选定目标槽 {start}..{start + 3}，搬页限额 {move_quota}，"
        f"写回限额 {writeback_quota}；整理暂停，原虚拟机可继续读写。",
        {"batch_id": batch_id, "plan": plan},
    )

    if run_now or plan["already_free"] == TARGET_SIZE:
        return execute_batch(conn, batch_id)
    return get_batch(conn, batch_id)  # type: ignore[return-value]


def update_fault(
    conn: sqlite3.Connection, batch_id: int, fail_on_writeback_index: Any
) -> dict[str, Any]:
    fail_index = as_int(fail_on_writeback_index, "写回故障序号", 0, 99)
    batch = get_batch(conn, batch_id)
    if batch is None:
        raise NotFoundError(f"找不到批次 {batch_id}")
    if batch["status"] not in ("paused", "rolled_back"):
        raise ConflictError("只有暂停或已回滚、待继续的批次可以修改故障注入")
    conn.execute(
        "UPDATE batches SET fail_on_writeback_index = ?, updated_at = ? WHERE id = ?",
        (fail_index, now_iso(), batch_id),
    )
    add_event(
        conn,
        "fault_config",
        (
            f"批次 {batch_id} 设置第 {fail_index} 次写回模拟失败"
            if fail_index
            else f"批次 {batch_id} 已取消写回故障"
        ),
        {"batch_id": batch_id, "fail_on_writeback_index": fail_index},
    )
    return get_batch(conn, batch_id)  # type: ignore[return-value]


def execute_batch(
    conn: sqlite3.Connection,
    batch_id: int,
    clear_fault: bool = False,
) -> dict[str, Any]:
    batch = get_batch(conn, batch_id)
    if batch is None:
        raise NotFoundError(f"找不到批次 {batch_id}")
    if batch["status"] not in ("paused", "rolled_back"):
        raise ConflictError(f"批次 {batch_id} 当前状态为 {batch['status']}，不能继续执行")

    if clear_fault:
        batch["fail_on_writeback_index"] = 0
        conn.execute(
            "UPDATE batches SET fail_on_writeback_index = 0, updated_at = ? WHERE id = ?",
            (now_iso(), batch_id),
        )

    start = batch["target_start"]
    move_quota = batch["move_quota"]
    writeback_quota = batch["writeback_quota"]
    fail_index = int(batch.get("fail_on_writeback_index") or 0)
    targets = batch["target_slots"]

    conn.execute("BEGIN IMMEDIATE")
    executed: list[dict[str, Any]] = []
    actual_moves = 0
    actual_writebacks = 0
    actual_clean = 0
    wb_ordinal = 0

    try:
        # Re-plan at resume time. Guest writes/faults during the pause are
        # already committed and therefore included here.
        plan = compute_plan(conn, start, move_quota, writeback_quota)

        # 1. Clean pages can be reclaimed directly.
        for action in plan["actions"]:
            if action["type"] != "release_clean":
                continue
            slot_no = action["slot_no"]
            page_id = action["page_id"]
            ts = now_iso()
            cur = conn.execute(
                """
                UPDATE slots
                   SET owner = NULL, role = 'free', page_id = NULL,
                       dirty = 0, content = NULL, updated_at = ?
                 WHERE slot_no = ? AND owner = ? AND page_id = ? AND dirty = 0
                """,
                (ts, slot_no, OLD_VM, page_id),
            )
            if cur.rowcount != 1:
                raise ConflictError(f"干净页 P{page_id:02d} 在执行前发生变化")
            actual_clean += 1
            executed.append({**action, "executed_at": ts})

        # 2. Move dirty pages to currently free slots outside the target.
        for action in plan["actions"]:
            if action["type"] != "move_dirty":
                continue
            src_no = action["from_slot"]
            dest_no = action["to_slot"]
            page_id = action["page_id"]
            src = conn.execute("SELECT * FROM slots WHERE slot_no = ?", (src_no,)).fetchone()
            dest = conn.execute("SELECT * FROM slots WHERE slot_no = ?", (dest_no,)).fetchone()
            if src is None or src["owner"] != OLD_VM or src["page_id"] != page_id or not src["dirty"]:
                raise ConflictError(f"源槽 {src_no} 的脏页状态已变化")
            if dest is None or dest["owner"] is not None or dest["page_id"] is not None:
                raise ConflictError(f"区外目标空槽 {dest_no} 已被占用，已按事务回滚")

            ts = now_iso()
            content = src["content"]
            # Clear the source first; the partial unique index permits only
            # one old-VM slot per disk page. The transaction still restores
            # both slots if a later writeback fails.
            conn.execute(
                """
                UPDATE slots
                   SET owner = NULL, role = 'free', page_id = NULL,
                       dirty = 0, content = NULL, updated_at = ?
                 WHERE slot_no = ?
                """,
                (ts, src_no),
            )
            conn.execute(
                """
                UPDATE slots
                   SET owner = ?, role = 'cache', page_id = ?, dirty = 1,
                       content = ?, updated_at = ?
                 WHERE slot_no = ? AND owner IS NULL AND page_id IS NULL
                """,
                (OLD_VM, page_id, content, ts, dest_no),
            )
            actual_moves += 1
            executed.append({**action, "content_digest": (src["content"] or "")[:80]})

        # 3. Write back remaining dirty pages using their latest content.
        for action in plan["actions"]:
            if action["type"] != "writeback_dirty":
                continue
            slot_no = action["slot_no"]
            page_id = action["page_id"]
            wb_ordinal += 1
            if fail_index and wb_ordinal == fail_index:
                raise WritebackSimulated(wb_ordinal, page_id, slot_no)

            src = conn.execute("SELECT * FROM slots WHERE slot_no = ?", (slot_no,)).fetchone()
            if src is None or src["owner"] != OLD_VM or src["page_id"] != page_id or not src["dirty"]:
                raise ConflictError(f"待写回槽 {slot_no} 的脏页状态已变化")

            ts = now_iso()
            conn.execute(
                """
                INSERT INTO disk_pages(page_id, content, write_count, updated_at)
                VALUES (?, ?, 1, ?)
                ON CONFLICT(page_id) DO UPDATE SET
                    content = excluded.content,
                    write_count = disk_pages.write_count + 1,
                    updated_at = excluded.updated_at
                """,
                (page_id, src["content"], ts),
            )
            conn.execute(
                """
                UPDATE slots
                   SET owner = NULL, role = 'free', page_id = NULL,
                       dirty = 0, content = NULL, updated_at = ?
                 WHERE slot_no = ?
                """,
                (ts, slot_no),
            )
            actual_writebacks += 1
            executed.append({**action, "writeback_ordinal_actual": wb_ordinal})

        target_rows = conn.execute(
            f"SELECT * FROM slots WHERE slot_no IN ({','.join('?' for _ in targets)})",
            targets,
        ).fetchall()
        all_free = all(row["owner"] is None and row["page_id"] is None for row in target_rows)

        allocated = False
        allocation: dict[str, Any] | None = None
        if all_free:
            ts = now_iso()
            cur = conn.execute(
                f"""
                UPDATE slots
                   SET owner = ?, role = 'hugepage', page_id = NULL,
                       dirty = 0, content = NULL, updated_at = ?
                 WHERE slot_no IN ({','.join('?' for _ in targets)})
                   AND owner IS NULL AND page_id IS NULL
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
            "actual_clean_releases": actual_clean,
            "actual_moves": actual_moves,
            "actual_writebacks": actual_writebacks,
            "target_slots": targets,
            "target_all_free_before_allocation": all_free,
            "allocated_to_new_vm": allocated,
            "allocation": allocation,
            "executed_actions": executed,
        }
        status = "allocated" if allocated else "applied"
        conn.execute(
            """
            UPDATE batches
               SET status = ?, plan_json = ?, result_json = ?,
                   error = NULL, updated_at = ?
             WHERE id = ?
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
                f"批次 {batch_id} 完成：搬页 {actual_moves}，写回 {actual_writebacks}，"
                f"干净释放 {actual_clean}。"
                + ("四槽已齐，立即分配给新虚拟机。" if allocated else "目标尚未全部腾出。")
            ),
            result,
        )
        if allocated and allocation:
            add_event(
                conn,
                "new_vm_allocated",
                f"新虚拟机获得连续四槽 {start}..{start + 3}；原VM缓存映射已清除。",
                allocation,
            )

        conn.commit()
        return get_batch(conn, batch_id)  # type: ignore[return-value]

    except WritebackSimulated as exc:
        conn.rollback()
        message = (
            f"第 {exc.ordinal} 次写回（P{exc.page_id:02d}，槽 {exc.slot_no}）"
            "模拟失败；本批整理已全部撤销。暂停期间已提交的虚拟机改写保留。"
        )
        ts = now_iso()
        rollback_result = {
            "rolled_back": True,
            "allocated_to_new_vm": False,
            # After ROLLBACK these are the durable counts shown to the operator.
            "actual_moves": 0,
            "actual_writebacks": 0,
            "actual_clean_releases": 0,
            "durable_actual_moves": 0,
            "durable_actual_writebacks": 0,
            "durable_actual_clean_releases": 0,
            "attempted_before_failure": {
                "moves": actual_moves,
                "writebacks_before_failed_ordinal": actual_writebacks,
                "clean_releases": actual_clean,
                "actions": executed,
            },
            "failed_writeback": {
                "ordinal": exc.ordinal,
                "page_id": exc.page_id,
                "slot_no": exc.slot_no,
            },
            "message": message,
        }
        conn.execute(
            """
            UPDATE batches
               SET status = 'rolled_back', error = ?, result_json = ?, updated_at = ?
             WHERE id = ?
            """,
            (message, json.dumps(rollback_result, ensure_ascii=False), ts, batch_id),
        )
        add_event(
            conn,
            "batch_rollback",
            message,
            {
                "batch_id": batch_id,
                "ordinal": exc.ordinal,
                "page_id": exc.page_id,
                "slot_no": exc.slot_no,
                "durable_counts": {
                    "moves": 0,
                    "writebacks": 0,
                    "clean_releases": 0,
                },
                "attempted_before_failure": rollback_result["attempted_before_failure"],
            },
        )
        latest = get_batch(conn, batch_id)
        raise BatchRolledBack(message, latest) from exc
    except Exception:
        conn.rollback()
        raise


def cancel_target(conn: sqlite3.Connection) -> None:
    batch = get_current_batch(conn)
    ts = now_iso()
    if batch and batch["status"] in ("paused", "rolled_back"):
        conn.execute(
            "UPDATE batches SET status='cancelled', updated_at=? WHERE id=?",
            (ts, batch["id"]),
        )
    delete_kv(conn, "active_target_start")
    delete_kv(conn, "current_batch_id")
    add_event(conn, "target_cancelled", "已取消当前整理目标；空闲槽可重新用于缺页缓存。")


def get_active_target(conn: sqlite3.Connection) -> int | None:
    raw = get_kv(conn, "active_target_start")
    if raw in (None, ""):
        return None
    try:
        start = int(raw)
        return validate_target_start(start)
    except (TypeError, ValueError, ValidationError):
        return None


def get_disk_page(conn: sqlite3.Connection, page_id: int) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM disk_pages WHERE page_id = ?", (page_id,)).fetchone()


# ---------------------------------------------------------------------------
# Compression pool
# ---------------------------------------------------------------------------


def get_pool_cap(conn: sqlite3.Connection) -> int:
    raw = get_kv(conn, "pool_cap")
    return int(raw) if raw is not None else DEFAULT_POOL_CAP


def get_pool_used(conn: sqlite3.Connection) -> int:
    row = conn.execute(
        "SELECT COALESCE(SUM(compressed_len), 0) AS used FROM pool_pages"
    ).fetchone()
    return int(row["used"])


def get_pool_pages(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM pool_pages ORDER BY page_id"
    ).fetchall()
    return [dict(row) for row in rows]


def get_pool_page(conn: sqlite3.Connection, page_id: int) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM pool_pages WHERE page_id = ?", (page_id,)
    ).fetchone()


def validate_pool_cap(value: Any) -> int:
    return as_int(value, "压缩池字节上限", 0, SLOT_COUNT * PAGE_SIZE)


def _set_pool_cap(conn: sqlite3.Connection, cap: int) -> None:
    set_kv(conn, "pool_cap", str(cap))


def set_pool_cap(conn: sqlite3.Connection, cap: Any) -> dict[str, Any]:
    """Raise/keep the cap immediately. Lowering it starts a paused shrink."""
    new_cap = validate_pool_cap(cap)
    old_cap = get_pool_cap(conn)
    used = get_pool_used(conn)

    if new_cap >= old_cap:
        _set_pool_cap(conn, new_cap)
        add_event(
            conn,
            "pool_cap_set",
            f"压缩池字节上限 {old_cap} → {new_cap}；当前占用 {used} 字节，立即生效，无需迁移。",
            {"old_cap": old_cap, "new_cap": new_cap, "used": used},
        )
        return {
            "applied": True,
            "old_cap": old_cap,
            "new_cap": new_cap,
            "used": used,
            "shrink": None,
            "message": "新上限不低于旧上限，已立即生效。",
        }

    # Lowering the cap: a shrink batch must migrate pool pages into free slots
    # outside the compaction area before the new cap can take effect.
    return create_pool_shrink(conn, new_cap)


def swap_out_pages(
    conn: sqlite3.Connection, page_ids: Any, *, _allow_overflow: bool = False
) -> dict[str, Any]:
    """Swap old-VM resident pages out into the compression pool.

    All-or-nothing: every requested page must compress and fit before any
    resident slot is freed. On failure the bodies and occupancy stay as they
    were (the surrounding transaction rolls back).
    """
    if isinstance(page_ids, (str, bytes)) or not hasattr(page_ids, "__iter__"):
        page_ids = [page_ids]
    pids: list[int] = []
    for raw in page_ids:
        pid = as_int(raw, "换出页号", 0, DISK_PAGE_COUNT - 1)
        if pid not in pids:
            pids.append(pid)
    if not pids:
        raise ValidationError("至少指定一个要换出的页号")

    with immediate_transaction(conn):
        cap = get_pool_cap(conn)
        used = get_pool_used(conn)
        prepared: list[dict[str, Any]] = []
        projected = used

        for pid in pids:
            if get_pool_page(conn, pid) is not None:
                raise ValidationError(f"P{pid:02d} 已在压缩池中，不能重复换入")
            slot = conn.execute(
                "SELECT * FROM slots WHERE owner = ? AND page_id = ?",
                (OLD_VM, pid),
            ).fetchone()
            if slot is None:
                raise ConflictError(
                    f"P{pid:02d} 没有原虚拟机驻留槽（未缓存或在池中），无法换出"
                )
            content = slot["content"] or ""
            blob, clen = compress_body(content)
            # Lossless round-trip verified before the resident slot is freed.
            if decompress_body(blob) != content:
                raise ConflictError(f"P{pid:02d} 压缩往返校验失败，拒绝换出")
            projected += clen
            prepared.append(
                {
                    "page_id": pid,
                    "slot_no": slot["slot_no"],
                    "blob": blob,
                    "compressed_len": clen,
                    "raw_len": len(content.encode("utf-8")),
                    "dirty": int(slot["dirty"]),
                }
            )

        if not _allow_overflow and projected > cap:
            raise PoolOverflow(
                f"压缩池放不下：换入后需 {projected} 字节，超过上限 {cap}"
                f"（当前已用 {used}）；本次换出失败，正文和占用照旧。"
            )

        ts = now_iso()
        for item in prepared:
            conn.execute(
                """
                INSERT INTO pool_pages(
                    page_id, compressed, compressed_len, raw_len,
                    dirty, origin_slot, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    item["page_id"],
                    item["blob"],
                    item["compressed_len"],
                    item["raw_len"],
                    item["dirty"],
                    item["slot_no"],
                    ts,
                ),
            )
            # Only now that the compressed copy is durably stored do we free
            # the original resident slot.
            conn.execute(
                """
                UPDATE slots
                   SET owner = NULL, role = 'free', page_id = NULL,
                       dirty = 0, content = NULL, updated_at = ?
                 WHERE slot_no = ? AND owner = ? AND page_id = ?
                """,
                (ts, item["slot_no"], OLD_VM, item["page_id"]),
            )

        result = {
            "mode": "swapped_out",
            "page_ids": pids,
            "swapped": [
                {
                    "page_id": item["page_id"],
                    "origin_slot": item["slot_no"],
                    "compressed_len": item["compressed_len"],
                    "raw_len": item["raw_len"],
                    "dirty": bool(item["dirty"]),
                }
                for item in prepared
            ],
            "pool_cap": cap,
            "pool_used_before": used,
            "pool_used_after": projected,
            "message": (
                f"已按页号换出 {len(prepared)} 页：正文无损压缩并存妥后才腾出原槽；"
                f"池占用 {used} → {projected} 字节（上限 {cap}）。"
            ),
        }
        add_event(conn, "pool_swap_out", result["message"], {
            "page_ids": pids,
            "used_before": used,
            "used_after": projected,
            "cap": cap,
        })
        return result


def _write_pool_page(
    conn: sqlite3.Connection, pid: int, content: str
) -> dict[str, Any]:
    """Rewrite a page that currently lives in the pool.

    Three placements are allowed; the first feasible one wins:
      1. keep the new body in the pool if it fits;
      2. migrate it into a free slot outside the compaction area;
      3. swap it with an old-VM resident page outside the area (the displaced
         page moves into the pool, which must still fit).
    """
    pool = get_pool_page(conn, pid)
    if pool is None:
        raise ConflictError(f"P{pid:02d} 不在压缩池中")

    cap = get_pool_cap(conn)
    used_before = get_pool_used(conn)
    ts = now_iso()
    blob, clen = compress_body(content)
    if decompress_body(blob) != content:
        raise ConflictError(f"P{pid:02d} 压缩往返校验失败，拒绝改写")

    target = get_active_target(conn)
    free_slots = [row["slot_no"] for row in external_free_slots(conn, target)]
    resident_outside = [
        row
        for row in conn.execute(
            "SELECT * FROM slots WHERE owner = ? AND page_id IS NOT NULL ORDER BY slot_no",
            (OLD_VM,),
        ).fetchall()
        if target is None or row["slot_no"] not in target_slot_numbers(target)
    ]

    # Strategy 1: new compressed body stays in the pool.
    if used_before - int(pool["compressed_len"]) + clen <= cap:
        conn.execute(
            """
            UPDATE pool_pages
               SET compressed = ?, compressed_len = ?, raw_len = ?,
                   dirty = 1, updated_at = ?
             WHERE page_id = ?
            """,
            (blob, clen, len(content.encode("utf-8")), ts, pid),
        )
        used_after = used_before - int(pool["compressed_len"]) + clen
        result = {
            "mode": "pool_rewrite_in_pool",
            "page_id": pid,
            "slot_no": None,
            "dirty": True,
            "content": content,
            "pool_cap": cap,
            "pool_used_before": used_before,
            "pool_used_after": used_after,
            "message": (
                f"改写池页 P{pid:02d}：新正文仍留池中（{clen} 压缩字节），"
                f"池占用 {used_before} → {used_after}。"
            ),
        }
        add_event(conn, "pool_rewrite", result["message"], {
            "page_id": pid,
            "strategy": "stay",
            "used_after": used_after,
        })
        return result

    # Strategy 2: move the page into a free slot outside the compaction area.
    if free_slots:
        dest = free_slots[0]
        conn.execute("DELETE FROM pool_pages WHERE page_id = ?", (pid,))
        conn.execute(
            """
            UPDATE slots
               SET owner = ?, role = 'cache', page_id = ?, dirty = 1,
                   content = ?, updated_at = ?
             WHERE slot_no = ? AND owner IS NULL AND page_id IS NULL
            """,
            (OLD_VM, pid, content, ts, dest),
        )
        used_after = used_before - int(pool["compressed_len"])
        result = {
            "mode": "pool_rewrite_to_free_slot",
            "page_id": pid,
            "slot_no": dest,
            "dirty": True,
            "content": content,
            "pool_cap": cap,
            "pool_used_before": used_before,
            "pool_used_after": used_after,
            "message": (
                f"改写池页 P{pid:02d}：池中放不下，新正文已迁入整理区外空槽 {dest}；"
                f"池占用 {used_before} → {used_after}。"
            ),
        }
        add_event(conn, "pool_rewrite", result["message"], {
            "page_id": pid,
            "strategy": "migrate_free",
            "slot_no": dest,
            "used_after": used_after,
        })
        return result

    # Strategy 3: exchange with a resident old-VM page outside the area.
    for victim in resident_outside:
        victim_pid = victim["page_id"]
        if victim_pid == pid:
            continue
        v_blob, v_clen = compress_body(victim["content"] or "")
        # Pool loses pid's old bytes, gains the victim's compressed bytes.
        if used_before - int(pool["compressed_len"]) + v_clen <= cap:
            if decompress_body(v_blob) != (victim["content"] or ""):
                continue
            victim_slot = victim["slot_no"]
            # Remove pid from pool, then write its new body into the victim slot.
            conn.execute("DELETE FROM pool_pages WHERE page_id = ?", (pid,))
            conn.execute(
                """
                UPDATE slots
                   SET page_id = ?, dirty = 1, content = ?, updated_at = ?
                 WHERE slot_no = ? AND owner = ?
                """,
                (pid, content, ts, victim_slot, OLD_VM),
            )
            # The displaced victim is compressed into the pool.
            conn.execute(
                """
                INSERT INTO pool_pages(
                    page_id, compressed, compressed_len, raw_len,
                    dirty, origin_slot, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    victim_pid,
                    v_blob,
                    v_clen,
                    len((victim["content"] or "").encode("utf-8")),
                    int(victim["dirty"]),
                    victim_slot,
                    ts,
                ),
            )
            used_after = used_before - int(pool["compressed_len"]) + v_clen
            result = {
                "mode": "pool_rewrite_swap",
                "page_id": pid,
                "slot_no": victim_slot,
                "swapped_page_id": victim_pid,
                "dirty": True,
                "content": content,
                "pool_cap": cap,
                "pool_used_before": used_before,
                "pool_used_after": used_after,
                "message": (
                    f"改写池页 P{pid:02d}：与区外驻留页 P{victim_pid:02d}（槽 {victim_slot}）"
                    f"交换，新正文写入槽 {victim_slot}，P{victim_pid:02d} 压缩入池（{v_clen} 字节）；"
                    f"池占用 {used_before} → {used_after}。"
                ),
            }
            add_event(conn, "pool_rewrite", result["message"], {
                "page_id": pid,
                "strategy": "swap",
                "victim_page_id": victim_pid,
                "victim_slot": victim_slot,
                "used_after": used_after,
            })
            return result

    raise PoolOverflow(
        f"P{pid:02d} 改写失败：新正文留池超限，区外既无空槽也无可交换的驻留页；"
        "正文和池占用照旧。"
    )


# ---------------------------------------------------------------------------
# Pool shrinking (lowering the compressed-byte cap)
# ---------------------------------------------------------------------------


def _plan_shrink(
    conn: sqlite3.Connection, new_cap: int
) -> tuple[list[dict[str, Any]], list[int], int, int]:
    """Pick pool pages to evict so pool usage fits ``new_cap``.

    Greedy largest-first against the currently free slots outside the active
    compaction area. Returns (items, free_slot_numbers, used, cap).
    """
    cap = get_pool_cap(conn)
    used = get_pool_used(conn)
    target = get_active_target(conn)
    free_slots = [row["slot_no"] for row in external_free_slots(conn, target)]
    pool = get_pool_pages(conn)

    if new_cap >= cap:
        raise ValidationError("只有下调上限才需要缩池")
    if used <= new_cap:
        return [], free_slots, used, cap

    need = used - new_cap
    # Evict the biggest compressed pages first: fewest moves, most relief.
    candidates = sorted(pool, key=lambda row: -int(row["compressed_len"]))
    items: list[dict[str, Any]] = []
    freed = 0
    for row in candidates:
        if freed >= need:
            break
        if len(items) >= len(free_slots):
            break
        items.append(
            {
                "page_id": row["page_id"],
                "target_slot": free_slots[len(items)],
                "decompressed": decompress_body(row["compressed"]),
                "compressed_len": int(row["compressed_len"]),
                "dirty": int(row["dirty"]),
            }
        )
        freed += int(row["compressed_len"])

    if freed < need:
        raise ConflictError(
            f"无处安置：要达标需迁出至少 {need} 压缩字节，区外仅 {len(free_slots)} 个空槽、"
            f"可迁出 {freed} 字节；本次缩池作废，沿用旧上限 {cap}。"
        )
    return items, free_slots, used, cap


def get_current_shrink_id(conn: sqlite3.Connection) -> int | None:
    raw = get_kv(conn, "current_shrink_id")
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def get_current_shrink(conn: sqlite3.Connection) -> dict[str, Any] | None:
    shrink_id = get_current_shrink_id(conn)
    if shrink_id is None:
        row = conn.execute(
            "SELECT * FROM pool_shrinks ORDER BY id DESC LIMIT 1"
        ).fetchone()
    else:
        row = conn.execute(
            "SELECT * FROM pool_shrinks WHERE id = ?", (shrink_id,)
        ).fetchone()
    if row is None:
        return None
    data = dict(row)
    data["prepared_plan"] = (
        json.loads(data.pop("prepared_plan_json")) if data.get("prepared_plan_json") else None
    )
    data["result"] = (
        json.loads(data.pop("result_json")) if data.get("result_json") else None
    )
    items = conn.execute(
        "SELECT * FROM pool_shrink_items WHERE shrink_id = ? ORDER BY page_id",
        (data["id"],),
    ).fetchall()
    data["staged_items"] = [dict(item) for item in items]
    return data


def _cancel_stale_shrinks(conn: sqlite3.Connection, ts: str) -> None:
    current = get_current_shrink_id(conn)
    if current is not None:
        conn.execute(
            """
            UPDATE pool_shrinks SET status = 'cancelled', updated_at = ?
             WHERE id = ? AND status IN ('paused', 'preparing', 'rejected')
            """,
            (ts, current),
        )
        conn.execute("DELETE FROM pool_shrink_items WHERE shrink_id = ?", (current,))


def create_pool_shrink(conn: sqlite3.Connection, new_cap: Any) -> dict[str, Any]:
    new_cap = validate_pool_cap(new_cap)
    old_cap = get_pool_cap(conn)
    used = get_pool_used(conn)

    if new_cap >= old_cap:
        return set_pool_cap(conn, new_cap)
    if used <= new_cap:
        # Nothing to move: the lower cap is already satisfied.
        _set_pool_cap(conn, new_cap)
        add_event(
            conn,
            "pool_cap_set",
            f"压缩池上限 {old_cap} → {new_cap}；当前占用 {used} 已达标，立即生效。",
            {"old_cap": old_cap, "new_cap": new_cap, "used": used},
        )
        return {
            "applied": True,
            "old_cap": old_cap,
            "new_cap": new_cap,
            "used": used,
            "shrink": None,
            "message": "当前占用已不高于新上限，已立即生效。",
        }

    ts = now_iso()
    with immediate_transaction(conn):
        # Planning reads the latest slots/pool; decompression happens here in a
        # short transaction, so guest reads and writes are not blocked.
        items, free_slots, used_now, cap_now = _plan_shrink(conn, new_cap)
        _cancel_stale_shrinks(conn, ts)
        cur = conn.execute(
            """
            INSERT INTO pool_shrinks(
                old_cap, new_cap, status, prepared_plan_json,
                result_json, error, created_at, updated_at
            ) VALUES (?, ?, 'paused', ?, NULL, NULL, ?, ?)
            """,
            (
                old_cap,
                new_cap,
                json.dumps(
                    {
                        "planned_items": [
                            {k: v for k, v in item.items() if k != "decompressed"}
                            for item in items
                        ],
                        "outside_free_slots": free_slots,
                        "used": used_now,
                        "cap": cap_now,
                        "prepared_at": ts,
                    },
                    ensure_ascii=False,
                ),
                ts,
                ts,
            ),
        )
        shrink_id = cur.lastrowid
        conn.executemany(
            """
            INSERT INTO pool_shrink_items(
                shrink_id, page_id, target_slot, decompressed,
                compressed_len, dirty, prepared_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    shrink_id,
                    item["page_id"],
                    item["target_slot"],
                    item["decompressed"],
                    item["compressed_len"],
                    item["dirty"],
                    ts,
                )
                for item in items
            ],
        )
        set_kv(conn, "current_shrink_id", str(shrink_id))

    add_event(
        conn,
        "pool_shrink_prepared",
        (
            f"缩池批次 {shrink_id} 已解压准备 {len(items)} 个池页，暂停提交；"
            f"目标上限 {new_cap} 字节（旧上限 {old_cap}，当前占用 {used}）。"
            "来宾读写照常，继续时按最新正文、槽位和整理区重选。"
        ),
        {
            "shrink_id": shrink_id,
            "new_cap": new_cap,
            "pages": [item["page_id"] for item in items],
        },
    )
    shrink = get_current_shrink(conn)
    return {
        "applied": False,
        "old_cap": old_cap,
        "new_cap": new_cap,
        "used": used,
        "shrink": shrink,
        "message": "已准备缩池并暂停提交；来宾可继续读写，确认后提交。",
    }


def resume_pool_shrink(conn: sqlite3.Connection, shrink_id: Any) -> dict[str, Any]:
    sid = as_int(shrink_id, "缩池批次号", 1, 2_000_000_000)
    shrink = conn.execute(
        "SELECT * FROM pool_shrinks WHERE id = ?", (sid,)
    ).fetchone()
    if shrink is None:
        raise NotFoundError(f"找不到缩池批次 {sid}")
    if dict(shrink)["status"] not in ("paused", "rejected"):
        raise ConflictError(
            f"缩池批次 {sid} 状态为 {dict(shrink)['status']}，不能继续提交"
        )

    new_cap = int(shrink["new_cap"])
    with immediate_transaction(conn):
        # Re-plan from scratch against the *latest* pool, slots and compaction
        # area. Guest edits and faults during the pause are already committed.
        items, free_slots, used, cap = _plan_shrink(conn, new_cap)
        ts = now_iso()

        # Re-prepare bodies that changed since staging. This stays inside one
        # short transaction; long guest I/O never waits on decompression.
        conn.execute("DELETE FROM pool_shrink_items WHERE shrink_id = ?", (sid,))
        conn.executemany(
            """
            INSERT INTO pool_shrink_items(
                shrink_id, page_id, target_slot, decompressed,
                compressed_len, dirty, prepared_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    sid,
                    item["page_id"],
                    item["target_slot"],
                    item["decompressed"],
                    item["compressed_len"],
                    item["dirty"],
                    ts,
                )
                for item in items
            ],
        )

        # Atomic commit: migrate every selected pool page, then lower the cap.
        migrated: list[dict[str, Any]] = []
        for item in items:
            pid = item["page_id"]
            dest = item["target_slot"]
            pool = get_pool_page(conn, pid)
            dest_row = conn.execute(
                "SELECT * FROM slots WHERE slot_no = ?", (dest,)
            ).fetchone()
            if pool is None:
                raise ConflictError(f"待迁池页 P{pid:02d} 已不在池中，需重选")
            if dest_row is None or dest_row["owner"] is not None or dest_row["page_id"] is not None:
                raise ConflictError(f"目标空槽 {dest} 已被占用，需重选")
            body = decompress_body(pool["compressed"])
            conn.execute("DELETE FROM pool_pages WHERE page_id = ?", (pid,))
            cur = conn.execute(
                """
                UPDATE slots
                   SET owner = ?, role = 'cache', page_id = ?, dirty = ?,
                       content = ?, updated_at = ?
                 WHERE slot_no = ? AND owner IS NULL AND page_id IS NULL
                """,
                (OLD_VM, pid, int(pool["dirty"]), body, ts, dest),
            )
            if cur.rowcount != 1:
                raise ConflictError(f"区外空槽 {dest} 在提交时已被占用，整批撤销")
            migrated.append(
                {
                    "page_id": pid,
                    "target_slot": dest,
                    "compressed_len": int(pool["compressed_len"]),
                    "dirty": bool(pool["dirty"]),
                }
            )

        used_after = get_pool_used(conn)
        if used_after > new_cap:
            # Defensive: planning guarantees this cannot happen.
            raise ConflictError("缩池后仍超上限，整批撤销")
        _set_pool_cap(conn, new_cap)
        result = {
            "applied": True,
            "old_cap": cap,
            "new_cap": new_cap,
            "used_before": used,
            "used_after": used_after,
            "migrated": migrated,
            "committed_at": ts,
        }
        conn.execute(
            """
            UPDATE pool_shrinks
               SET status = 'applied', prepared_plan_json = ?,
                   result_json = ?, error = NULL, updated_at = ?
             WHERE id = ?
            """,
            (
                json.dumps(
                    {
                        "planned_items": [
                            {k: v for k, v in item.items() if k != "decompressed"}
                            for item in items
                        ],
                        "outside_free_slots": free_slots,
                        "used": used,
                        "cap": cap,
                        "replanned_at": ts,
                    },
                    ensure_ascii=False,
                ),
                json.dumps(result, ensure_ascii=False),
                ts,
                sid,
            ),
        )
        delete_kv(conn, "current_shrink_id")
        add_event(
            conn,
            "pool_shrink_applied",
            (
                f"缩池批次 {sid} 提交：整批迁出 {len(migrated)} 个池页到区外空槽，"
                f"新上限 {new_cap} 与整批页位一起生效；池占用 {used} → {used_after}。"
            ),
            result,
        )
        return {"result": result, "shrink": get_current_shrink(conn)}

    # Errors propagate; the immediate_transaction context rolls everything back.


def reject_pool_shrink(conn: sqlite3.Connection, shrink_id: Any) -> None:
    sid = as_int(shrink_id, "缩池批次号", 1, 2_000_000_000)
    with immediate_transaction(conn):
        shrink = conn.execute(
            "SELECT * FROM pool_shrinks WHERE id = ?", (sid,)
        ).fetchone()
        if shrink is None:
            raise NotFoundError(f"找不到缩池批次 {sid}")
        if dict(shrink)["status"] not in ("paused", "rejected"):
            raise ConflictError(f"缩池批次 {sid} 当前状态不可作废")
        ts = now_iso()
        conn.execute(
            "UPDATE pool_shrinks SET status = 'rejected', updated_at = ? WHERE id = ?",
            (ts, sid),
        )
        conn.execute("DELETE FROM pool_shrink_items WHERE shrink_id = ?", (sid,))
        if get_current_shrink_id(conn) == sid:
            delete_kv(conn, "current_shrink_id")
        add_event(
            conn,
            "pool_shrink_rejected",
            f"缩池批次 {sid} 已作废：沿用旧上限 {shrink['old_cap']}，未留下部分迁移。",
            {"shrink_id": sid, "old_cap": shrink["old_cap"]},
        )


def guest_read(conn: sqlite3.Connection, page_id: Any) -> dict[str, Any]:
    pid = as_int(page_id, "磁盘页号", 0, DISK_PAGE_COUNT - 1)

    with immediate_transaction(conn):
        # Pool pages are served from compressed storage and never reach disk.
        pooled = get_pool_page(conn, pid)
        if pooled is not None:
            content = decompress_body(pooled["compressed"])
            result = {
                "mode": "pool_hit",
                "page_id": pid,
                "slot_no": None,
                "pool_origin_slot": pooled["origin_slot"],
                "dirty": bool(pooled["dirty"]),
                "content": content,
                "compressed_len": pooled["compressed_len"],
                "message": (
                    f"命中压缩池中的 P{pid:02d}：现场解压返回，不访问后备盘"
                    f"（占用 {pooled['compressed_len']} 压缩字节）。"
                ),
            }
            add_event(conn, "guest_read_pool_hit", result["message"], {
                "page_id": pid,
                "compressed_len": pooled["compressed_len"],
            })
            return result

        cached = conn.execute(
            "SELECT * FROM slots WHERE owner = ? AND page_id = ?", (OLD_VM, pid)
        ).fetchone()

        if cached is not None:
            result = {
                "mode": "hit",
                "page_id": pid,
                "slot_no": cached["slot_no"],
                "dirty": bool(cached["dirty"]),
                "content": cached["content"],
                "message": f"命中当前缓存：槽 {cached['slot_no']}，读取最新内容。",
            }
            add_event(conn, "guest_read_hit", result["message"], result)
            return result

        target = get_active_target(conn)
        outside = external_free_slots(conn, target)
        disk = get_disk_page(conn, pid)
        disk_content = disk["content"] if disk is not None else f"DISK-P{pid:02d}: zero page."

        if outside:
            slot = outside[0]
            ts = now_iso()
            cur = conn.execute(
                """
                UPDATE slots
                   SET owner = ?, role = 'cache', page_id = ?, dirty = 0,
                       content = ?, updated_at = ?
                 WHERE slot_no = ? AND owner IS NULL AND page_id IS NULL
                """,
                (OLD_VM, pid, disk_content, ts, slot["slot_no"]),
            )
            if cur.rowcount != 1:
                raise ConflictError("选中的区外空槽状态已变化，请重试读取")
            result = {
                "mode": "miss_recached",
                "page_id": pid,
                "slot_no": slot["slot_no"],
                "protected_target_start": target,
                "content": disk_content,
                "message": (
                    f"缺页：使用区外空槽 {slot['slot_no']} 重新缓存 P{pid:02d}"
                    + (f"（目标区 {target}..{target + 3} 不可占用）。" if target is not None else "。")
                ),
            }
            add_event(conn, "guest_read_miss", result["message"], result)
            return result

        result = {
            "mode": "direct_disk",
            "page_id": pid,
            "slot_no": None,
            "content": disk_content,
            "message": "缺页且区外无空槽：直读后备盘，不建立缓存。",
        }
        add_event(conn, "guest_read_direct", result["message"], result)
        return result


def guest_write(
    conn: sqlite3.Connection, page_id: Any, content: Any, marker: bool = False
) -> dict[str, Any]:
    pid = as_int(page_id, "磁盘页号", 0, DISK_PAGE_COUNT - 1)
    if marker:
        content = f"PAUSE/UPDATE P{pid:02d} @ {now_iso()} #{datetime.now().microsecond}"
    if not isinstance(content, str):
        raise ValidationError("写入内容必须是文本")
    content = content.strip() if marker else content
    if not content:
        raise ValidationError("写入内容不能为空")
    if len(content.encode("utf-8")) > PAGE_SIZE:
        raise ValidationError(f"页内容不能超过 {PAGE_SIZE} 字节")

    with immediate_transaction(conn):
        # A page in the pool follows the three pool-rewrite placement rules.
        if get_pool_page(conn, pid) is not None:
            return _write_pool_page(conn, pid, content)

        cached = conn.execute(
            "SELECT * FROM slots WHERE owner = ? AND page_id = ?", (OLD_VM, pid)
        ).fetchone()
        ts = now_iso()

        if cached is not None:
            cur = conn.execute(
                """
                UPDATE slots
                   SET dirty = 1, content = ?, updated_at = ?
                 WHERE slot_no = ? AND owner = ? AND page_id = ?
                """,
                (content, ts, cached["slot_no"], OLD_VM, pid),
            )
            if cur.rowcount != 1:
                raise ConflictError("缓存槽归属在写入前发生变化，请重试")
            result = {
                "mode": "hit_dirty",
                "page_id": pid,
                "slot_no": cached["slot_no"],
                "dirty": True,
                "content": content,
                "message": f"命中缓存槽 {cached['slot_no']}：已改写并标记为脏，整理继续时使用此最新内容。",
            }
            add_event(conn, "guest_write_hit", result["message"], {"page_id": pid, "slot_no": cached["slot_no"]})
            return result

        target = get_active_target(conn)
        outside = external_free_slots(conn, target)
        if outside:
            slot = outside[0]
            cur = conn.execute(
                """
                UPDATE slots
                   SET owner = ?, role = 'cache', page_id = ?, dirty = 1,
                       content = ?, updated_at = ?
                 WHERE slot_no = ? AND owner IS NULL AND page_id IS NULL
                """,
                (OLD_VM, pid, content, ts, slot["slot_no"]),
            )
            if cur.rowcount != 1:
                raise ConflictError("选中的区外空槽状态已变化，请重试写入")
            result = {
                "mode": "miss_recached_dirty",
                "page_id": pid,
                "slot_no": slot["slot_no"],
                "dirty": True,
                "content": content,
                "message": f"写缺页：已在区外空槽 {slot['slot_no']} 建脏缓存。",
            }
            add_event(conn, "guest_write_miss", result["message"], {"page_id": pid, "slot_no": slot["slot_no"]})
            return result

        conn.execute(
            """
            INSERT INTO disk_pages(page_id, content, write_count, updated_at)
            VALUES (?, ?, 1, ?)
            ON CONFLICT(page_id) DO UPDATE SET
                content = excluded.content,
                write_count = disk_pages.write_count + 1,
                updated_at = excluded.updated_at
            """,
            (pid, content, ts),
        )
        result = {
            "mode": "direct_disk_write",
            "page_id": pid,
            "slot_no": None,
            "dirty": False,
            "content": content,
            "message": "缺页且区外无空槽：已直写后备盘。",
        }
        add_event(conn, "guest_write_direct", result["message"], {"page_id": pid})
        return result


def get_state(conn: sqlite3.Connection) -> dict[str, Any]:
    slots = [dict(row) for row in conn.execute("SELECT * FROM slots ORDER BY slot_no")]
    disk = [dict(row) for row in conn.execute("SELECT * FROM disk_pages ORDER BY page_id")]
    cached_slot_by_page = {
        row["page_id"]: row["slot_no"]
        for row in conn.execute(
            "SELECT page_id, slot_no FROM slots WHERE owner = ? AND page_id IS NOT NULL",
            (OLD_VM,),
        )
    }
    pooled_pages = get_pool_pages(conn)
    pooled_ids = {page["page_id"] for page in pooled_pages}
    # BLOBs are not JSON serializable; expose base64 for API/UI consumers.
    for page in pooled_pages:
        page["compressed_b64"] = base64.b64encode(page.pop("compressed")).decode("ascii")
    for page in disk:
        page["cached_slot"] = cached_slot_by_page.get(page["page_id"])
        page["in_pool"] = page["page_id"] in pooled_ids

    events = [
        dict(row)
        for row in conn.execute("SELECT * FROM events ORDER BY id DESC LIMIT 30")
    ]
    for event in events:
        raw = event.pop("detail_json", None)
        try:
            event["detail"] = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            event["detail"] = {}

    batch = get_current_batch(conn)
    live_plan = None
    if batch and batch["status"] in ("paused", "rolled_back"):
        try:
            live_plan = compute_plan(
                conn,
                batch["target_start"],
                batch["move_quota"],
                batch["writeback_quota"],
            )
        except SimError as exc:
            live_plan = {"error": str(exc)}

    allocation_raw = get_kv(conn, "last_allocation")
    allocation = json.loads(allocation_raw) if allocation_raw else None
    target = get_active_target(conn)

    free_count = sum(1 for slot in slots if slot["owner"] is None and slot["page_id"] is None)
    old_count = sum(1 for slot in slots if slot["owner"] == OLD_VM)
    new_count = sum(1 for slot in slots if slot["owner"] == NEW_VM)
    dirty_count = sum(1 for slot in slots if slot["owner"] == OLD_VM and slot["dirty"])

    pool_cap = get_pool_cap(conn)
    pool_used = get_pool_used(conn)
    shrink = get_current_shrink(conn)

    return {
        "slots": slots,
        "disk_pages": disk,
        "events": events,
        "current_batch": batch,
        "live_plan": live_plan,
        "active_target_start": target,
        "allocation": allocation,
        "pool": {
            "cap": pool_cap,
            "used": pool_used,
            "available": max(0, pool_cap - pool_used),
            "page_count": len(pooled_pages),
            "pages": pooled_pages,
            "page_ids": sorted(pooled_ids),
            "default_cap": DEFAULT_POOL_CAP,
            "compression": COMPRESSION,
        },
        "current_shrink": shrink,
        "choices": {
            "target_starts": [0, 4, 8, 12],
            "disk_pages": list(range(DISK_PAGE_COUNT)),
            "pool_caps": [0, 256, 512, 1024, 2048, 4096, 8192],
        },
        "stats": {
            "free_slots": free_count,
            "old_vm_slots": old_count,
            "new_vm_slots": new_count,
            "dirty_slots": dirty_count,
            "outside_free_slots": len(external_free_slots(conn, target)),
            "pool_pages": len(pooled_pages),
            "pool_used": pool_used,
        },
    }
