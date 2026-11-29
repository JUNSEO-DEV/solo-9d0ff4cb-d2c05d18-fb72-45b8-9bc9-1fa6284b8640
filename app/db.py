"""SQLite 访问层。

进程内只保留一个连接，用一把锁串行化写操作；开启 WAL，使后台回填
线程写库时，实时接口的查询仍可正常进行。

带批次的计数分两张表存放：

* ``minute_summary.batch_id``：实时总数（全量，含压测流量）所带的采样批次；
* ``loadtest_summary``：按批次上报的压测请求数 / 5xx 数。

两张表各自独立写入，因此总数与压测计数谁先到都能按
``(minute, gateway, batch_id)`` 配对。某分钟某网关一旦换到新批次，
旧批次号记入 ``superseded_total_batch``，旧总数再重送只回执、不落库。
"""
from __future__ import annotations

import json
import sqlite3
import threading
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any, TypeVar

from .config import settings

# 所有写操作串行化；WAL 下读不阻塞写、写不阻塞读
_write_lock = threading.RLock()
_conn: sqlite3.Connection | None = None

T = TypeVar("T")


class BatchConflict(Exception):
    """同批次已存在不同计数：更正必须换批次号。"""

SCHEMA = """
CREATE TABLE IF NOT EXISTS minute_summary (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    minute          TEXT NOT NULL,          -- ISO yyyy-mm-ddTHH:MM (UTC)
    gateway         TEXT NOT NULL,
    request_count   INTEGER NOT NULL,
    status_5xx      INTEGER NOT NULL,
    source          TEXT NOT NULL,          -- realtime | backfill
    batch_id        TEXT,                   -- 采样批次号；回填值为 NULL
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    UNIQUE(minute, gateway)
);

CREATE TABLE IF NOT EXISTS gap_event (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    minute          TEXT NOT NULL,
    gateway         TEXT NOT NULL,          -- 缺失的网关
    reason          TEXT NOT NULL,
    job_id          INTEGER,
    created_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS backfill_job (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    start_minute    TEXT NOT NULL,
    end_minute      TEXT NOT NULL,
    status          TEXT NOT NULL,          -- running | done | failed
    filled_minutes  INTEGER NOT NULL DEFAULT 0,
    skipped_minutes INTEGER NOT NULL DEFAULT 0,  -- 已有实时/回填值
    gap_minutes     INTEGER NOT NULL DEFAULT 0,  -- 缺归档被留白的分钟
    missing_detail  TEXT NOT NULL DEFAULT '[]',
    error           TEXT,
    created_at      TEXT NOT NULL,
    finished_at     TEXT
);

CREATE INDEX IF NOT EXISTS idx_summary_minute ON minute_summary(minute);
CREATE INDEX IF NOT EXISTS idx_gap_minute ON gap_event(minute);

-- 压测（load test）按批次上报的计数：请求数 / 5xx 数
CREATE TABLE IF NOT EXISTS loadtest_summary (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    minute          TEXT NOT NULL,          -- ISO yyyy-mm-ddTHH:MM (UTC)
    gateway         TEXT NOT NULL,
    batch_id        TEXT NOT NULL,          -- 压测批次号
    request_count   INTEGER NOT NULL,
    status_5xx      INTEGER NOT NULL,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    UNIQUE(minute, gateway, batch_id)
);

-- 已作废的实时总数批次：换批后旧批次的总数重送不得覆盖当前值
CREATE TABLE IF NOT EXISTS superseded_total_batch (
    minute          TEXT NOT NULL,
    gateway         TEXT NOT NULL,
    batch_id        TEXT NOT NULL,          -- 旧（已作废）批次号
    superseded_by   TEXT,                   -- 接替它的新批次号；无批次总数时为 NULL
    created_at      TEXT NOT NULL,
    PRIMARY KEY (minute, gateway, batch_id)
);

CREATE INDEX IF NOT EXISTS idx_loadtest_minute ON loadtest_summary(minute);
"""


def _now() -> str:
    return datetime.now().isoformat(timespec="seconds")


def get_conn() -> sqlite3.Connection:
    global _conn
    if _conn is None:
        Path(settings.db_path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            settings.db_path, check_same_thread=False, isolation_level=None
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.executescript(SCHEMA)
        _migrate(conn)
        _conn = conn
    return _conn


def _migrate(conn: sqlite3.Connection) -> None:
    """旧库补列：早期 minute_summary 没有 batch_id。"""
    cols = {
        r["name"]
        for r in conn.execute("PRAGMA table_info(minute_summary)").fetchall()
    }
    if "batch_id" not in cols:
        conn.execute("ALTER TABLE minute_summary ADD COLUMN batch_id TEXT")


# ---------- 实时写入 ----------

def upsert_realtime(
    minute: str,
    gateway: str,
    request_count: int,
    status_5xx: int,
    batch_id: str | None = None,
) -> str:
    """实时分钟汇总写入（全量计数，可带采样批次号）。

    同一 (minute, gateway) 已存在（无论是实时还是回填写入）时，实时值
    一律覆盖，并把 source 标记为 realtime —— 即“同一分钟以实时值为准，
    即使实时值在回填后才写入”。

    批次号规则：

    * 未带批次（batch_id=None）的总数总是覆盖当前值，并作废此前批次；
    * 带的批次与当前批次相同：同批重送，值相同时按最新值覆盖（幂等）；
      值不同则抛 BatchConflict —— 更正须换批次号；
    * 带的批次与当前批次不同：视为更正，换批写入，旧批次记入
      ``superseded_total_batch``；
    * 带的批次已被作废（旧批重送）：回执 action=stale，不落库、不覆盖。

    返回写入动作：inserted / overwritten / stale。
    """
    conn = get_conn()
    now = _now()
    with _write_lock:
        row = conn.execute(
            "SELECT source, batch_id, request_count, status_5xx"
            " FROM minute_summary WHERE minute=? AND gateway=?",
            (minute, gateway),
        ).fetchone()

        if batch_id is not None:
            superseded = conn.execute(
                "SELECT 1 FROM superseded_total_batch"
                " WHERE minute=? AND gateway=? AND batch_id=?",
                (minute, gateway, batch_id),
            ).fetchone()
            if superseded is not None:
                return "stale"

        if row is None:
            conn.execute(
                "INSERT INTO minute_summary(minute, gateway, request_count,"
                " status_5xx, source, batch_id, created_at, updated_at)"
                " VALUES (?,?,?,?, 'realtime', ?, ?, ?)",
                (minute, gateway, request_count, status_5xx, batch_id,
                 now, now),
            )
            return "inserted"

        current_batch = row["batch_id"]
        same_batch = (
            batch_id is not None
            and current_batch is not None
            and batch_id == current_batch
        )
        if same_batch and (
            row["request_count"], row["status_5xx"]
        ) != (request_count, status_5xx):
            raise BatchConflict(
                "同一批次已上报不同总数，更正请换新的 batch_id"
            )
        if (
            batch_id is not None
            and current_batch is not None
            and batch_id != current_batch
        ):
            # 更正：换到新批次，旧批次自此作废
            conn.execute(
                "INSERT OR IGNORE INTO superseded_total_batch"
                "(minute, gateway, batch_id, superseded_by, created_at)"
                " VALUES (?,?,?,?,?)",
                (minute, gateway, current_batch, batch_id, now),
            )
        elif batch_id is None and current_batch is not None:
            # 无批次总数覆盖了带批次的值：旧批次同样作废
            conn.execute(
                "INSERT OR IGNORE INTO superseded_total_batch"
                "(minute, gateway, batch_id, superseded_by, created_at)"
                " VALUES (?,?,?,?,?)",
                (minute, gateway, current_batch, None, now),
            )
        conn.execute(
            "UPDATE minute_summary SET request_count=?, status_5xx=?,"
            " source='realtime', batch_id=?, updated_at=?"
            " WHERE minute=? AND gateway=?",
            (request_count, status_5xx, batch_id, now, minute, gateway),
        )
        return "overwritten"


# ---------- 回填写入 ----------

def insert_backfill_if_absent(
    minute: str, gateway: str, request_count: int, status_5xx: int
) -> bool:
    """仅在该 (minute, gateway) 尚无记录时插入回填值。

    用 INSERT OR IGNORE 保证与实时写入并发时也不会覆盖实时值。
    返回 True 表示本次确实插入。
    """
    conn = get_conn()
    now = _now()
    with _write_lock:
        cur = conn.execute(
            "INSERT OR IGNORE INTO minute_summary(minute, gateway,"
            " request_count, status_5xx, source, batch_id, created_at,"
            " updated_at)"
            " VALUES (?,?,?,?, 'backfill', NULL, ?, ?)",
            (minute, gateway, request_count, status_5xx, now, now),
        )
        return cur.rowcount == 1


# ---------- 压测计数写入 ----------

def upsert_loadtest(
    minute: str, gateway: str, batch_id: str,
    request_count: int, status_5xx: int,
) -> str:
    """按批次写入某网关某分钟的压测请求数与 5xx 数。

    ``(minute, gateway, batch_id)`` 唯一。同一批同一分钟可原样重送
    （值相同即幂等）；若同批送来不同计数，抛 BatchConflict —— 更正须换
    批次号。旧批次记录保留，查询时只取当前总数所用的批次。
    返回 inserted / unchanged。
    """
    conn = get_conn()
    now = _now()
    with _write_lock:
        row = conn.execute(
            "SELECT request_count, status_5xx FROM loadtest_summary"
            " WHERE minute=? AND gateway=? AND batch_id=?",
            (minute, gateway, batch_id),
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO loadtest_summary(minute, gateway, batch_id,"
                " request_count, status_5xx, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?,?)",
                (minute, gateway, batch_id, request_count, status_5xx,
                 now, now),
            )
            return "inserted"
        if (row["request_count"], row["status_5xx"]) != (
            request_count, status_5xx
        ):
            raise BatchConflict(
                "同一批次已上报不同压测计数，更正请换新的 batch_id"
            )
        return "unchanged"


def record_gap(minute: str, gateway: str, reason: str, job_id: int | None) -> bool:
    """登记一次缺档；同一 (minute, gateway) 已登记过则跳过（重跑去重）。

    返回 True 表示本次新登记。
    """
    conn = get_conn()
    with _write_lock:
        cur = conn.execute(
            "INSERT INTO gap_event(minute, gateway, reason, job_id, created_at)"
            " SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS ("
            " SELECT 1 FROM gap_event WHERE minute=? AND gateway=?)",
            (minute, gateway, reason, job_id, _now(), minute, gateway),
        )
        return cur.rowcount == 1


# ---------- 作业表 ----------

def create_job(start_minute: str, end_minute: str) -> int:
    conn = get_conn()
    with _write_lock:
        cur = conn.execute(
            "INSERT INTO backfill_job(start_minute, end_minute, status,"
            " created_at) VALUES (?,?, 'running', ?)",
            (start_minute, end_minute, _now()),
        )
        return int(cur.lastrowid)


def finish_job(job_id: int, result: dict[str, Any]) -> None:
    conn = get_conn()
    with _write_lock:
        conn.execute(
            "UPDATE backfill_job SET status=?, filled_minutes=?,"
            " skipped_minutes=?, gap_minutes=?, missing_detail=?,"
            " error=?, finished_at=? WHERE id=?",
            (
                result["status"],
                result["filled_minutes"],
                result["skipped_minutes"],
                result["gap_minutes"],
                json.dumps(result["missing_detail"], ensure_ascii=False),
                result.get("error"),
                _now(),
                job_id,
            ),
        )


def get_job(job_id: int) -> dict[str, Any] | None:
    conn = get_conn()
    row = conn.execute(
        "SELECT * FROM backfill_job WHERE id=?", (job_id,)
    ).fetchone()
    if row is None:
        return None
    data = dict(row)
    data["missing_detail"] = json.loads(data["missing_detail"])
    return data


def has_running_job() -> bool:
    conn = get_conn()
    row = conn.execute(
        "SELECT 1 FROM backfill_job WHERE status='running' LIMIT 1"
    ).fetchone()
    return row is not None


# ---------- 查询 ----------

def _open_read_conn() -> sqlite3.Connection:
    """为一次拆分查询开独立只读连接（WAL 下读不阻塞写）。"""
    conn = sqlite3.connect(
        settings.db_path, timeout=5.0, isolation_level=None
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON;")
    return conn


def _read_snapshot(fn: Callable[[sqlite3.Connection], T]) -> T:
    """在同一份已提交数据上完成整次只读查询。

    独立连接显式开 deferred 事务；SQLite 在第一次读时取得一致快照，
    后续读取（总数、压测计数、缺档）都基于同一份已提交数据，不会读到
    两次读之间由其他连接提交的新数据，也不会阻塞实时写入。
    """
    conn = _open_read_conn()
    try:
        conn.execute("BEGIN")
        try:
            return fn(conn)
        finally:
            conn.execute("COMMIT")
    finally:
        conn.close()


def query_summary(start_minute: str, end_minute: str) -> list[dict[str, Any]]:
    """按分钟返回每网关明细和两台合计；缺数据的分钟也保留空白行。

    完整度口径：
    * 有数据行的分钟：配置中的网关任一缺值即不完整，合计置空；
    * 纯缺档留白分钟（回填发现归档缺失、整分钟未写入）：只列出
      gap_event 登记的缺档网关，并保留缺档原因。
    """
    conn = get_conn()
    rows = conn.execute(
        "SELECT minute, gateway, request_count, status_5xx, source"
        " FROM minute_summary WHERE minute>=? AND minute<=?"
        " ORDER BY minute, gateway",
        (start_minute, end_minute),
    ).fetchall()
    gaps = conn.execute(
        "SELECT minute, gateway, reason FROM gap_event"
        " WHERE minute>=? AND minute<=? ORDER BY minute, gateway",
        (start_minute, end_minute),
    ).fetchall()

    by_minute: dict[str, dict[str, Any]] = {}
    for r in rows:
        bucket = by_minute.setdefault(
            r["minute"],
            {
                "minute": r["minute"],
                "gateways": {},
                "gaps": [],
                "has_data": False,
            },
        )
        bucket["gateways"][r["gateway"]] = {
            "request_count": r["request_count"],
            "status_5xx": r["status_5xx"],
            "source": r["source"],
        }
        bucket["has_data"] = True

    for g in gaps:
        bucket = by_minute.setdefault(
            g["minute"],
            {"minute": g["minute"], "gateways": {}, "gaps": [],
             "has_data": False},
        )
        bucket["gaps"].append(
            {"gateway": g["gateway"], "reason": g["reason"]}
        )

    points: list[dict[str, Any]] = []
    for minute in sorted(by_minute):
        bucket = by_minute[minute]
        gap_gateways = sorted({g["gateway"] for g in bucket["gaps"]})
        if bucket["has_data"]:
            # 数据分钟：配置网关里没有值的即视为缺失
            missing = sorted(
                gw for gw in settings.gateways if gw not in bucket["gateways"]
            )
        else:
            # 纯留白分钟：只指出登记过缺档的网关
            missing = gap_gateways
        complete = not missing
        if complete:
            total_requests = sum(
                v["request_count"] for v in bucket["gateways"].values()
            )
            total_5xx = sum(
                v["status_5xx"] for v in bucket["gateways"].values()
            )
        else:
            total_requests = None
            total_5xx = None
        points.append({
            "minute": minute,
            "gateways": bucket["gateways"],
            "gaps": bucket["gaps"],
            "total_requests": total_requests,
            "total_5xx": total_5xx,
            "complete": complete,
            "missing_gateways": missing,
        })

    return points


def query_excluding_loadtest(
    start_minute: str, end_minute: str
) -> list[dict[str, Any]]:
    """按分钟给出“线上（非压测）计数” = 实时总数 − 同网关同分钟同批次压测计数。

    拆分口径（逐网关判定，``splittable``）：

    * 总数是回填值（source=backfill / 无批次）→ 无法拆分；
    * 同批次没有配套压测计数 → 无法拆分；
    * 扣减后不满足 0 ≤ 5xx ≤ 请求数 → 无法拆分。

    一次查询按同一份已提交快照取数；只有两台网关都拆分成功，
    ``total_requests`` / ``total_5xx`` 才给出合计，否则为 null。
    """
    def read(conn: sqlite3.Connection) -> list[dict[str, Any]]:
        rows = conn.execute(
            "SELECT minute, gateway, request_count, status_5xx, source,"
            " batch_id FROM minute_summary"
            " WHERE minute>=? AND minute<=? ORDER BY minute, gateway",
            (start_minute, end_minute),
        ).fetchall()
        load_rows = conn.execute(
            "SELECT minute, gateway, batch_id, request_count, status_5xx"
            " FROM loadtest_summary WHERE minute>=? AND minute<=?"
            " ORDER BY minute, gateway, batch_id",
            (start_minute, end_minute),
        ).fetchall()
        gap_rows = conn.execute(
            "SELECT minute, gateway, reason FROM gap_event"
            " WHERE minute>=? AND minute<=? ORDER BY minute, gateway",
            (start_minute, end_minute),
        ).fetchall()

        load_map = {
            (r["minute"], r["gateway"], r["batch_id"]): (
                r["request_count"], r["status_5xx"]
            )
            for r in load_rows
        }

        by_minute: dict[str, dict[str, Any]] = {}
        for r in rows:
            bucket = by_minute.setdefault(
                r["minute"], {"gateways": {}, "gaps": []}
            )
            gw = r["gateway"]
            total_req = r["request_count"]
            total_5xx = r["status_5xx"]
            batch_id = r["batch_id"]
            if r["source"] == "backfill":
                reason = "backfill"
            elif batch_id is None:
                reason = "no_batch"
            elif (r["minute"], gw, batch_id) not in load_map:
                reason = "no_matching_loadtest"
            else:
                reason = None

            gw_point: dict[str, Any] = {
                "total_requests": total_req,
                "total_5xx": total_5xx,
                "source": r["source"],
                "batch_id": batch_id,
                "loadtest_requests": None,
                "loadtest_5xx": None,
                "online_requests": None,
                "online_5xx": None,
                "splittable": False,
                "reason": reason,
            }
            if reason is None:
                lt_req, lt_5xx = load_map[(r["minute"], gw, batch_id)]
                online_req = total_req - lt_req
                online_5xx = total_5xx - lt_5xx
                if (
                    online_req < 0
                    or online_5xx < 0
                    or online_5xx > online_req
                ):
                    gw_point["reason"] = "inconsistent_after_subtraction"
                    gw_point["loadtest_requests"] = lt_req
                    gw_point["loadtest_5xx"] = lt_5xx
                else:
                    gw_point.update({
                        "loadtest_requests": lt_req,
                        "loadtest_5xx": lt_5xx,
                        "online_requests": online_req,
                        "online_5xx": online_5xx,
                        "splittable": True,
                    })
            bucket["gateways"][gw] = gw_point

        for g in gap_rows:
            bucket = by_minute.setdefault(
                g["minute"], {"gateways": {}, "gaps": []}
            )
            bucket["gaps"].append(
                {"gateway": g["gateway"], "reason": g["reason"]}
            )

        points: list[dict[str, Any]] = []
        for minute in sorted(by_minute):
            bucket = by_minute[minute]
            gateways = bucket["gateways"]
            missing = sorted(
                gw for gw in settings.gateways if gw not in gateways
            )
            all_splittable = (
                not missing
                and all(v["splittable"] for v in gateways.values())
            )
            if all_splittable:
                total_requests = sum(
                    v["online_requests"] for v in gateways.values()
                )
                total_5xx = sum(
                    v["online_5xx"] for v in gateways.values()
                )
            else:
                total_requests = None
                total_5xx = None
            points.append({
                "minute": minute,
                "gateways": gateways,
                "gaps": bucket["gaps"],
                "total_requests": total_requests,
                "total_5xx": total_5xx,
                "complete": all_splittable,
                "missing_gateways": missing,
            })
        return points

    return _read_snapshot(read)


def get_existing_minutes(start_minute: str, end_minute: str) -> set[str]:
    conn = get_conn()
    rows = conn.execute(
        "SELECT DISTINCT minute FROM minute_summary WHERE minute>=? AND minute<=?",
        (start_minute, end_minute),
    ).fetchall()
    return {r["minute"] for r in rows}
