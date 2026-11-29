"""网关分钟监控汇总服务。

* POST /api/v1/realtime       接收实时分钟汇总（全量计数，可带采样批次号）
* POST /api/v1/loadtest       按批次上报压测请求数 / 5xx 数
* GET  /api/v1/summary        按时段查询原曲线（全量计数，含压测）
* GET  /api/v1/summary/excluding-loadtest
                              按时段查询线上计数 = 全量 − 同批次压测
* POST /api/v1/backfill       发起指定时段回填（后台线程）
* GET  /api/v1/backfill/{id}  查询回填作业状态
* GET  /healthz               健康检查

交互文档：/docs（Swagger UI）
"""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query

from . import db
from .backfill import start_backfill
from .db import BatchConflict
from .schemas import (
    BackfillIn,
    ExcludingQueryOut,
    JobOut,
    LoadtestIn,
    LoadtestOut,
    QueryOut,
    RealtimeIn,
    RealtimeOut,
)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    # 提前建库建表、开启 WAL
    db.get_conn()
    yield


app = FastAPI(
    title="网关监控分钟汇总与归档回填",
    version="1.1.0",
    description=(
        "实时分钟汇总入库 + 归档日志回填缺失分钟，实时值优先。"
        "压测期间另行按批次上报压测请求数 / 5xx 数，可在不改变原曲线的前提下"
        "查询扣减压测流量后的线上计数。"
    ),
    lifespan=lifespan,
)


@app.get("/healthz", tags=["meta"])
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/api/v1/realtime", response_model=RealtimeOut, tags=["realtime"])
def write_realtime(payload: RealtimeIn) -> RealtimeOut:
    """接收一台网关一分钟的实时汇总（全量计数，可带采样批次号）。

    同一分钟重复写入（包括该分钟已被回填补齐）时，实时值一律覆盖，
    source 标记为 realtime。批次规则：

    * 同批次且值相同：可原样重送，按最新值覆盖；
    * 同批次但值不同：返回 409，更正须换批次号；
    * 换批次：视为更正，新值生效，旧批次作废；
    * 旧批次重送：返回 action=stale，不覆盖当前值。
    """
    try:
        action = db.upsert_realtime(
            payload.minute,
            payload.gateway,
            payload.request_count,
            payload.status_5xx,
            payload.batch_id,
        )
    except BatchConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    return RealtimeOut(
        minute=payload.minute,
        gateway=payload.gateway,
        request_count=payload.request_count,
        status_5xx=payload.status_5xx,
        source="realtime",
        batch_id=payload.batch_id,
        action=action,
    )


@app.post("/api/v1/loadtest", response_model=LoadtestOut, tags=["loadtest"])
def write_loadtest(payload: LoadtestIn) -> LoadtestOut:
    """按批次上报一台网关一分钟的压测请求数与 5xx 数。

    与实时总数分别入库，哪份先到都能按 (minute, gateway, batch_id)
    配对。同批同类可原样重送（值相同即幂等）；同批送来不同计数时返回
    409，更正须换批次号。
    """
    try:
        action = db.upsert_loadtest(
            payload.minute,
            payload.gateway,
            payload.batch_id,
            payload.request_count,
            payload.status_5xx,
        )
    except BatchConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    return LoadtestOut(
        minute=payload.minute,
        gateway=payload.gateway,
        batch_id=payload.batch_id,
        request_count=payload.request_count,
        status_5xx=payload.status_5xx,
        action=action,
    )


@app.post("/api/v1/backfill", response_model=JobOut, status_code=202,
          tags=["backfill"])
def create_backfill(payload: BackfillIn) -> JobOut:
    """按闭区间 [start_minute, end_minute] 回填缺失分钟。

    回填在后台线程扫描归档，期间实时写入与查询不受影响；
    同一时刻只允许一个回填作业。
    """
    if payload.end_minute < payload.start_minute:
        raise HTTPException(400, "end_minute 不能早于 start_minute")
    if db.has_running_job():
        raise HTTPException(409, "已有回填作业在运行，请等待其结束")
    job_id = start_backfill(payload.start_minute, payload.end_minute)
    job = db.get_job(job_id)
    assert job is not None
    return JobOut(**job)


@app.get("/api/v1/backfill/{job_id}", response_model=JobOut,
         tags=["backfill"])
def get_backfill(job_id: int) -> JobOut:
    job = db.get_job(job_id)
    if job is None:
        raise HTTPException(404, "回填作业不存在")
    return JobOut(**job)


@app.get("/api/v1/summary", response_model=QueryOut, tags=["query"])
def get_summary(
    start_minute: str = Query(..., description="起始分钟 yyyy-mm-ddTHH:MM"),
    end_minute: str = Query(..., description="结束分钟（含）"),
) -> QueryOut:
    if end_minute < start_minute:
        raise HTTPException(400, "end_minute 不能早于 start_minute")
    points = db.query_summary(start_minute, end_minute)
    return QueryOut(
        start_minute=start_minute, end_minute=end_minute, points=points
    )


@app.get("/api/v1/summary/excluding-loadtest", response_model=ExcludingQueryOut,
         tags=["query"])
def get_summary_excluding_loadtest(
    start_minute: str = Query(
        ...,
        pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$",
        description="起始 UTC 分钟 yyyy-mm-ddTHH:MM",
    ),
    end_minute: str = Query(
        ...,
        pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$",
        description="结束 UTC 分钟（含）",
    ),
) -> ExcludingQueryOut:
    """按 UTC 分钟区间查询两台网关扣除压测流量后的线上计数。

    逐网关用“实时总数 − 同网关、同分钟、同批次的压测计数”计算。
    以下情况该网关标记为无法拆分（splittable=false 并给出 reason）：
    总数是回填值、总数无批次、同批次无压测计数、扣减后不满足
    0 ≤ 5xx ≤ 请求数。两台网关均可拆分时该分钟才给出合计。

    整次查询在同一份已提交数据快照上取数。原曲线仍由 /api/v1/summary
    返回全量计数。
    """
    if end_minute < start_minute:
        raise HTTPException(400, "end_minute 不能早于 start_minute")
    points = db.query_excluding_loadtest(start_minute, end_minute)
    return ExcludingQueryOut(
        start_minute=start_minute, end_minute=end_minute, points=points
    )
