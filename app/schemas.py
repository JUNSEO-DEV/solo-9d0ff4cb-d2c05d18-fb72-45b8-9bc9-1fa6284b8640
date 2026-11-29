"""Pydantic 请求/响应模型。"""
from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, Field, field_validator, model_validator

# 分钟粒度时间戳：yyyy-mm-ddTHH:MM（UTC）
MINUTE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$")

Source = Literal["realtime", "backfill"]
RealtimeAction = Literal["inserted", "overwritten", "stale"]
LoadtestAction = Literal["inserted", "unchanged"]

# 无法拆分的原因
UnsplittableReason = Literal[
    "backfill",                    # 总数是回填值
    "no_batch",                    # 总数未带采样批次
    "no_matching_loadtest",        # 同批次没有配套的压测计数
    "inconsistent_after_subtraction",  # 扣减后不满足 0 ≤ 5xx ≤ 请求数
]

# UTC 分钟，例如 2026-11-29T10:03
_UTC_MINUTE_HELP = "UTC 分钟 yyyy-mm-ddTHH:MM，例如 2026-11-29T10:03"


def _check_minute(value: str) -> str:
    if not MINUTE_RE.match(value):
        raise ValueError("分钟时间戳格式必须为 yyyy-mm-ddTHH:MM，例如 2026-11-29T10:03")
    return value


def _check_batch(value: str) -> str:
    if not value or not value.strip():
        raise ValueError("batch_id 不能为空")
    return value


class RealtimeIn(BaseModel):
    minute: str = Field(..., description=_UTC_MINUTE_HELP)
    gateway: str = Field(..., description="网关名称，如 gateway-a")
    request_count: int = Field(..., ge=0, description="该分钟请求总数（全量，含压测）")
    status_5xx: int = Field(..., ge=0, description="该分钟 5xx 数（全量，含压测）")
    batch_id: str | None = Field(
        None,
        description="采样批次号（可选）。带批次可被压测计数拆分；"
        "同批重送按最新值覆盖，更正须换新批次，旧批次重送不覆盖当前值。",
    )

    @field_validator("minute")
    @classmethod
    def _v_minute(cls, v: str) -> str:
        return _check_minute(v)

    @field_validator("batch_id")
    @classmethod
    def _v_batch(cls, v: str | None) -> str | None:
        return None if v is None else _check_batch(v)

    @model_validator(mode="after")
    def _v_counts(self) -> RealtimeIn:
        if self.status_5xx > self.request_count:
            raise ValueError("status_5xx 不能大于 request_count")
        return self


class LoadtestIn(BaseModel):
    minute: str = Field(..., description=_UTC_MINUTE_HELP)
    gateway: str = Field(..., description="网关名称，如 gateway-a")
    batch_id: str = Field(..., description="压测批次号；须与实时总数的采样批次一致才能配对")
    request_count: int = Field(..., ge=0, description="该批该分钟的压测请求数")
    status_5xx: int = Field(..., ge=0, description="该批该分钟的压测 5xx 数")

    @field_validator("minute")
    @classmethod
    def _v_minute(cls, v: str) -> str:
        return _check_minute(v)

    @field_validator("batch_id")
    @classmethod
    def _v_batch(cls, v: str) -> str:
        return _check_batch(v)

    @model_validator(mode="after")
    def _v_counts(self) -> LoadtestIn:
        if self.status_5xx > self.request_count:
            raise ValueError("status_5xx 不能大于 request_count")
        return self


class BackfillIn(BaseModel):
    start_minute: str
    end_minute: str = Field(..., description="结束分钟，含该分钟（闭区间）")

    @field_validator("start_minute", "end_minute")
    @classmethod
    def _v_minute(cls, v: str) -> str:
        return _check_minute(v)


class GatewayPoint(BaseModel):
    request_count: int
    status_5xx: int
    source: Source


class GapDetail(BaseModel):
    gateway: str
    reason: str


class MinutePoint(BaseModel):
    minute: str
    gateways: dict[str, GatewayPoint]
    gaps: list[GapDetail] = Field(
        default_factory=list, description="归档缺档明细（缺哪台、原因）"
    )
    total_requests: int | None = Field(
        None, description="两台合计；缺任一台归档留白时为 null"
    )
    total_5xx: int | None
    complete: bool = Field(..., description="两台网关数据是否齐全")
    missing_gateways: list[str] = Field(default_factory=list)


class QueryOut(BaseModel):
    start_minute: str
    end_minute: str
    points: list[MinutePoint]


class RealtimeOut(BaseModel):
    minute: str
    gateway: str
    request_count: int
    status_5xx: int
    source: Source
    batch_id: str | None
    action: RealtimeAction = Field(
        ...,
        description="inserted / overwritten；stale 表示该批次已被更新批次取代，"
        "本次未覆盖当前值",
    )


class LoadtestOut(BaseModel):
    minute: str
    gateway: str
    batch_id: str
    request_count: int
    status_5xx: int
    action: LoadtestAction


# ---------- 拆分查询 ----------

class ExcludingGatewayPoint(BaseModel):
    """单网关的线上 / 压测计数拆分结果。"""

    total_requests: int = Field(..., description="实时总数（全量，含压测）")
    total_5xx: int
    source: Source
    batch_id: str | None = Field(None, description="总数所用采样批次")
    loadtest_requests: int | None = Field(
        None, description="同批次压测请求数；配对失败时为 null"
    )
    loadtest_5xx: int | None
    online_requests: int | None = Field(
        None, description="线上请求数 = 总数 − 压测；无法拆分时为 null"
    )
    online_5xx: int | None
    splittable: bool
    reason: UnsplittableReason | None = Field(
        None, description="无法拆分的原因；可拆分时为 null"
    )


class ExcludingMinutePoint(BaseModel):
    minute: str
    gateways: dict[str, ExcludingGatewayPoint] = Field(
        default_factory=dict,
        description="逐网关拆分结果；缺失的网关见 missing_gateways",
    )
    gaps: list[GapDetail] = Field(default_factory=list)
    total_requests: int | None = Field(
        None, description="两台线上请求合计；两台均可拆分时才给出，否则 null"
    )
    total_5xx: int | None
    complete: bool = Field(..., description="两台网关均可拆分")
    missing_gateways: list[str] = Field(default_factory=list)


class ExcludingQueryOut(BaseModel):
    start_minute: str
    end_minute: str
    points: list[ExcludingMinutePoint]


class JobOut(BaseModel):
    id: int
    start_minute: str
    end_minute: str
    status: Literal["running", "done", "failed"]
    filled_minutes: int
    skipped_minutes: int
    gap_minutes: int
    missing_detail: list[dict]
    error: str | None
    created_at: str
    finished_at: str | None
