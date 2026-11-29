"""压测批次计数与线上拆分自测。

覆盖：两类计数交错上报（总数先到 / 压测先到）、同批重送幂等、
换批更正、旧总批次重送不覆盖、无法拆分的各类原因、两台均成功才合计、
原曲线仍为全量、以及一次查询读取同一份已提交数据。
"""
from __future__ import annotations

import sqlite3
import time

EXCLUDING = "/api/v1/summary/excluding-loadtest"


def _post_total(client, minute, gateway, req, five, batch=None):
    body = {"minute": minute, "gateway": gateway,
            "request_count": req, "status_5xx": five}
    if batch is not None:
        body["batch_id"] = batch
    r = client.post("/api/v1/realtime", json=body)
    assert r.status_code == 200, r.text
    return r.json()


def _post_load(client, minute, gateway, batch, req, five):
    r = client.post("/api/v1/loadtest", json={
        "minute": minute, "gateway": gateway, "batch_id": batch,
        "request_count": req, "status_5xx": five})
    assert r.status_code == 200, r.text
    return r.json()


def _excluding(client, start="2026-11-29T10:00", end="2026-11-29T10:09"):
    r = client.get(EXCLUDING, params={
        "start_minute": start, "end_minute": end})
    assert r.status_code == 200, r.text
    return {p["minute"]: p for p in r.json()["points"]}


def _summary(client, start="2026-11-29T10:00", end="2026-11-29T10:09"):
    r = client.get("/api/v1/summary", params={
        "start_minute": start, "end_minute": end})
    assert r.status_code == 200
    return {p["minute"]: p for p in r.json()["points"]}


# ---------- 交错上报：哪份先到都能配对 ----------

def test_total_first_then_loadtest(env_app):
    client = env_app["client"]
    out = _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 5, "b1")
    assert out["batch_id"] == "b1" and out["action"] == "inserted"

    p = _excluding(client)["2026-11-29T10:00"]
    gw = p["gateways"]["gateway-a"]
    assert gw["splittable"] is False
    assert gw["reason"] == "no_matching_loadtest"
    assert p["total_requests"] is None

    _post_load(client, "2026-11-29T10:00", "gateway-a", "b1", 30, 2)
    p = _excluding(client)["2026-11-29T10:00"]
    gw = p["gateways"]["gateway-a"]
    assert gw["splittable"] is True and gw["reason"] is None
    assert (gw["loadtest_requests"], gw["loadtest_5xx"]) == (30, 2)
    assert (gw["online_requests"], gw["online_5xx"]) == (70, 3)


def test_loadtest_first_then_total(env_app):
    client = env_app["client"]
    out = _post_load(client, "2026-11-29T10:00", "gateway-b", "b1", 40, 4)
    assert out["action"] == "inserted"
    # 压测先到、总数未到时该分钟还没有总数行
    assert "2026-11-29T10:00" not in _excluding(client)

    _post_total(client, "2026-11-29T10:00", "gateway-b", 120, 6, "b1")
    gw = _excluding(client)["2026-11-29T10:00"]["gateways"]["gateway-b"]
    assert gw["splittable"] is True
    assert (gw["online_requests"], gw["online_5xx"]) == (80, 2)


def test_both_gateways_splittable_gives_total(env_app):
    client = env_app["client"]
    for gw in ("gateway-a", "gateway-b"):
        _post_total(client, "2026-11-29T10:00", gw, 100, 5, "b1")
        _post_load(client, "2026-11-29T10:00", gw, "b1", 20, 1)
    p = _excluding(client)["2026-11-29T10:00"]
    assert p["complete"] is True
    assert (p["total_requests"], p["total_5xx"]) == (160, 8)

    # 原曲线照常显示全量
    full = _summary(client)["2026-11-29T10:00"]
    assert (full["total_requests"], full["total_5xx"]) == (200, 10)


# ---------- 重送与换批 ----------

def test_same_batch_resend_idempotent(env_app):
    client = env_app["client"]
    _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 5, "b1")
    first = _post_load(client, "2026-11-29T10:00", "gateway-a", "b1", 30, 2)
    again = _post_load(client, "2026-11-29T10:00", "gateway-a", "b1", 30, 2)
    assert first["action"] == "inserted"
    assert again["action"] == "unchanged"

    # 同批总数原样重送：仍是当前批次，值不变
    out = _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 5, "b1")
    assert out["action"] == "overwritten"

    gw = _excluding(client)["2026-11-29T10:00"]["gateways"]["gateway-a"]
    assert (gw["online_requests"], gw["online_5xx"]) == (70, 3)


def test_same_batch_different_loadtest_requires_new_batch(env_app):
    """同批压测改了值：拒绝并要求换批，库中旧值保持不变。"""
    client = env_app["client"]
    _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 5, "b1")
    _post_load(client, "2026-11-29T10:00", "gateway-a", "b1", 30, 2)
    r = client.post("/api/v1/loadtest", json={
        "minute": "2026-11-29T10:00", "gateway": "gateway-a",
        "batch_id": "b1", "request_count": 31, "status_5xx": 2})
    assert r.status_code == 409
    gw = _excluding(client)["2026-11-29T10:00"]["gateways"]["gateway-a"]
    assert (gw["loadtest_requests"], gw["loadtest_5xx"]) == (30, 2)


def test_same_batch_total_change_requires_new_batch(env_app):
    """同批总数改了值：拒绝并要求换批，库中旧值保持不变。"""
    client = env_app["client"]
    _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 5, "b1")
    r = client.post("/api/v1/realtime", json={
        "minute": "2026-11-29T10:00", "gateway": "gateway-a",
        "request_count": 101, "status_5xx": 5, "batch_id": "b1"})
    assert r.status_code == 409
    gw = _excluding(client)["2026-11-29T10:00"]["gateways"]["gateway-a"]
    assert (gw["total_requests"], gw["total_5xx"]) == (100, 5)


def test_correction_new_batch_and_old_total_is_stale(env_app):
    client = env_app["client"]
    _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 5, "b1")
    _post_load(client, "2026-11-29T10:00", "gateway-a", "b1", 30, 2)

    # 更正：总数换新批次 b2，压测也换 b2
    out = _post_total(client, "2026-11-29T10:00", "gateway-a", 110, 6, "b2")
    assert out["action"] == "overwritten"
    _post_load(client, "2026-11-29T10:00", "gateway-a", "b2", 50, 3)

    gw = _excluding(client)["2026-11-29T10:00"]["gateways"]["gateway-a"]
    assert gw["batch_id"] == "b2"
    assert (gw["online_requests"], gw["online_5xx"]) == (60, 3)

    # 旧批次 b1 的总数重送：回执 stale，不覆盖当前值
    stale = _post_total(client, "2026-11-29T10:00", "gateway-a", 999, 99, "b1")
    assert stale["action"] == "stale"
    assert stale["request_count"] == 999  # 仅回执；库中仍是 b2 的值
    gw = _excluding(client)["2026-11-29T10:00"]["gateways"]["gateway-a"]
    assert gw["batch_id"] == "b2"
    assert (gw["total_requests"], gw["total_5xx"]) == (110, 6)
    full = _summary(client)["2026-11-29T10:00"]["gateways"]["gateway-a"]
    assert (full["request_count"], full["status_5xx"]) == (110, 6)


def test_old_batch_loadtest_does_not_pair_with_new_batch(env_app):
    client = env_app["client"]
    _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 5, "b1")
    _post_load(client, "2026-11-29T10:00", "gateway-a", "b1", 30, 2)
    _post_total(client, "2026-11-29T10:00", "gateway-a", 120, 6, "b2")

    # b1 的压测还在，但只能按当前批次 b2 配对
    gw = _excluding(client)["2026-11-29T10:00"]["gateways"]["gateway-a"]
    assert gw["reason"] == "no_matching_loadtest"
    assert gw["splittable"] is False


def test_unbatched_total_after_batched_is_no_batch(env_app):
    client = env_app["client"]
    _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 5, "b1")
    _post_load(client, "2026-11-29T10:00", "gateway-a", "b1", 30, 2)
    out = _post_total(client, "2026-11-29T10:00", "gateway-a", 90, 4)
    assert out["action"] == "overwritten"

    gw = _excluding(client)["2026-11-29T10:00"]["gateways"]["gateway-a"]
    assert gw["reason"] == "no_batch" and gw["splittable"] is False

    # 旧批次 b1 已被无批次总数取代，重送仍 stale
    stale = _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 5, "b1")
    assert stale["action"] == "stale"


# ---------- 无法拆分的其余情形 ----------

def test_backfill_value_is_unsplittable(env_app):
    client = env_app["client"]
    archive = env_app["archive"]
    from conftest import write_archive
    write_archive(archive, "gateway-a", "2026-11-29T10:00", [200, 500])
    write_archive(archive, "gateway-b", "2026-11-29T10:00", [200])
    job = client.post("/api/v1/backfill", json={
        "start_minute": "2026-11-29T10:00",
        "end_minute": "2026-11-29T10:00"}).json()
    deadline = time.time() + 10
    while time.time() < deadline:
        st = client.get(f"/api/v1/backfill/{job['id']}").json()
        if st["status"] != "running":
            break
        time.sleep(0.02)

    p = _excluding(client)["2026-11-29T10:00"]
    for gw in ("gateway-a", "gateway-b"):
        assert p["gateways"][gw]["reason"] == "backfill"
        assert p["gateways"][gw]["splittable"] is False
    assert p["total_requests"] is None and p["complete"] is False


def test_subtraction_inconsistent_is_unsplittable(env_app):
    client = env_app["client"]
    # 压测 5xx 比总数 5xx 还多 → 扣减后为负
    _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 1, "b1")
    _post_load(client, "2026-11-29T10:00", "gateway-a", "b1", 50, 3)
    gw = _excluding(client)["2026-11-29T10:00"]["gateways"]["gateway-a"]
    assert gw["reason"] == "inconsistent_after_subtraction"
    assert gw["splittable"] is False
    assert gw["online_requests"] is None
    # 配对的压测值仍回显，便于排查
    assert (gw["loadtest_requests"], gw["loadtest_5xx"]) == (50, 3)

    # 压测请求数超过总数 → 负请求数
    _post_total(client, "2026-11-29T10:01", "gateway-a", 10, 0, "b1")
    _post_load(client, "2026-11-29T10:01", "gateway-a", "b1", 11, 0)
    gw = _excluding(client)["2026-11-29T10:01"]["gateways"]["gateway-a"]
    assert gw["reason"] == "inconsistent_after_subtraction"


def test_one_gateway_unsplittable_no_total(env_app):
    client = env_app["client"]
    _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 5, "b1")
    _post_load(client, "2026-11-29T10:00", "gateway-a", "b1", 30, 2)
    # gateway-b 没有总数
    p = _excluding(client)["2026-11-29T10:00"]
    assert p["gateways"]["gateway-a"]["splittable"] is True
    assert p["missing_gateways"] == ["gateway-b"]
    assert p["complete"] is False
    assert p["total_requests"] is None and p["total_5xx"] is None


# ---------- 参数校验 ----------

def test_loadtest_validation(env_app):
    client = env_app["client"]
    base = {"minute": "2026-11-29T10:00", "gateway": "gateway-a",
            "batch_id": "b1", "request_count": 10, "status_5xx": 1}
    assert client.post("/api/v1/loadtest", json={**base, "batch_id": ""}
                       ).status_code == 422
    assert client.post("/api/v1/loadtest", json={**base, "minute": "2026-11-29 10:00"}
                       ).status_code == 422
    assert client.post("/api/v1/loadtest", json={**base, "status_5xx": 11}
                       ).status_code == 422
    assert client.post("/api/v1/loadtest", json={**base, "request_count": -1}
                       ).status_code == 422
    # 总数接口同样校验 5xx ≤ 请求数
    assert client.post("/api/v1/realtime", json={
        "minute": "2026-11-29T10:00", "gateway": "gateway-a",
        "request_count": 1, "status_5xx": 2}).status_code == 422


def test_excluding_query_validation_and_openapi(env_app):
    client = env_app["client"]
    r = client.get(EXCLUDING, params={
        "start_minute": "2026-11-29T10:05",
        "end_minute": "2026-11-29T10:00"})
    assert r.status_code == 400
    # 时间格式错误 → 422
    r = client.get(EXCLUDING, params={
        "start_minute": "2026-11-29 10:00",
        "end_minute": "2026-11-29T10:00"})
    assert r.status_code == 422
    paths = client.get("/openapi.json").json()["paths"]
    assert "/api/v1/loadtest" in paths
    assert EXCLUDING in paths
    assert client.get("/docs").status_code == 200


# ---------- 一次查询读取同一份已提交数据 ----------

def test_query_reads_one_committed_snapshot(env_app):
    """在查询读到压测表之前用另一连接提交修改，本次结果仍是旧快照。"""
    client = env_app["client"]
    db_module = env_app["db"]
    db_path = db_module.settings.db_path
    _post_total(client, "2026-11-29T10:00", "gateway-a", 100, 5, "b1")
    _post_load(client, "2026-11-29T10:00", "gateway-a", "b1", 30, 2)

    done = {"v": False}
    orig_open = db_module._open_read_conn

    def traced_open():
        conn = orig_open()

        def trace(sql):
            if done["v"] or "loadtest_summary" not in sql:
                return
            done["v"] = True
            # 在拆分查询读到压测表之后、结束之前提交一次修改
            other = sqlite3.connect(db_path, timeout=5)
            try:
                other.execute(
                    "UPDATE loadtest_summary SET request_count=90,"
                    " status_5xx=4 WHERE minute=? AND gateway=?"
                    " AND batch_id=?",
                    ("2026-11-29T10:00", "gateway-a", "b1"),
                )
                other.commit()
            finally:
                other.close()

        conn.set_trace_callback(trace)
        return conn

    db_module._open_read_conn = traced_open
    try:
        gw = _excluding(client)["2026-11-29T10:00"]["gateways"]["gateway-a"]
    finally:
        db_module._open_read_conn = orig_open

    assert done["v"] is True
    # 同一快照：本次仍按 30/2 扣减，而不是中途提交的 90/4
    assert (gw["loadtest_requests"], gw["loadtest_5xx"]) == (30, 2)
    assert (gw["online_requests"], gw["online_5xx"]) == (70, 3)

    # 新的查询能看到已提交的新值
    gw = _excluding(client)["2026-11-29T10:00"]["gateways"]["gateway-a"]
    assert (gw["loadtest_requests"], gw["loadtest_5xx"]) == (90, 4)
    assert (gw["online_requests"], gw["online_5xx"]) == (10, 1)
