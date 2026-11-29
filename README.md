# 网关监控分钟汇总与归档回填

监控汇总停跑后，值班员可用两台网关各自封存的访问日志，按分钟补齐监控曲线。
服务基于 **FastAPI + SQLite**，既接收实时分钟汇总，也支持按指定时段回填
缺失分钟的请求总数与 5xx 数。

压测期间，值班员还可以单独查看“线上（非压测）请求数 / 5xx 数”：实时总数
照常走原接口（可带采样批次号），另加接口按批次上报压测计数；两类计数分别
入库，查询时按同网关、同分钟、同批次扣减。原曲线仍显示全量计数。

## 目录结构

```
.
├── app/
│   ├── config.py        # 环境变量配置（DB 路径、归档根目录、网关名）
│   ├── db.py            # SQLite 访问层（WAL、实时/压测 upsert、回填、查询）
│   ├── log_parser.py    # 每分钟归档日志解析（空文件算零、支持 .gz）
│   ├── backfill.py      # 后台回填线程
│   ├── schemas.py       # Pydantic 请求/响应模型
│   └── main.py          # FastAPI 路由，交互文档 /docs
├── scripts/
│   └── gen_sample_logs.py  # 生成本地样例归档（含空文件、缺档场景）
├── tests/               # pytest 自测（29 项）
├── data/
│   ├── archive/         # 归档根目录：网关/日期/access-<分钟>.log
│   └── db/              # SQLite 持久化目录
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## 归档约定

* 每台网关一个子目录（默认 `gateway-a`、`gateway-b`，由 `GATEWAY_NAMES` 配置）。
* 每分钟一个封存文件：
  `data/archive/<网关>/<yyyy-mm-dd>/access-<yyyy-mm-dd>T<HH-MM>.log`
  （同名 `.log.gz` 也可识别）。
* 日志为 nginx combined 风格，每个非空行算 1 个请求；行内含 500–599
  状态码即计入 5xx。**空文件按 0 请求、0 个 5xx 处理。**
* **缺任一台网关的该分钟归档，整分钟留白**，不写入任何汇总，只在
  `gap_event` / 接口响应的 `gaps`、`missing_gateways` 中指出缺哪台及原因。

## 快速开始（Docker Compose）

```bash
# 1. 生成样例归档（可选）
python3 scripts/gen_sample_logs.py

# 2. 启动
docker compose up -d --build

# 3. 打开交互文档
#    http://localhost:8000/docs
```

compose 把 `./data/archive` 只读挂到容器 `/data/archive`，
`./data/db` 挂为可写以持久化 SQLite。

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/realtime` | 写入一台网关一分钟的实时总数（可带 `batch_id`） |
| POST | `/api/v1/loadtest` | 按批次上报压测请求数 / 5xx 数 |
| POST | `/api/v1/backfill` | 发起闭区间回填（后台线程，202 + 作业 id） |
| GET  | `/api/v1/backfill/{id}` | 查询回填作业状态与缺档明细 |
| GET  | `/api/v1/summary` | 按分钟查询原曲线（全量计数，含压测） |
| GET  | `/api/v1/summary/excluding-loadtest` | 按分钟查询线上计数（扣减同批次压测） |
| GET  | `/healthz` | 健康检查 |

分钟时间戳统一为 UTC `yyyy-mm-ddTHH:MM`。

### 压测拆分接口

**上报实时总数**（原接口，`batch_id` 可选）：

```json
POST /api/v1/realtime
{"minute":"2026-11-29T10:00","gateway":"gateway-a",
 "request_count":100,"status_5xx":5,"batch_id":"batch-1"}
```

响应多一个 `action`：`inserted` / `overwritten` / `stale`。

**上报压测计数**（新接口）：

```json
POST /api/v1/loadtest
{"minute":"2026-11-29T10:00","gateway":"gateway-a",
 "batch_id":"batch-1","request_count":30,"status_5xx":2}
```

**查询线上计数**：

```
GET /api/v1/summary/excluding-loadtest
    ?start_minute=2026-11-29T10:00&end_minute=2026-11-29T10:09
```

每个网关点给出 `total_*`（全量）、`loadtest_*`（同批次压测）、
`online_*`（全量 − 压测，无法拆分时为 `null`）、`splittable` 与
`reason`；分钟级 `total_*` 仅在两台都拆分成功时给出。

### 批次语义

1. **两类计数分别入库**：实时总数落在 `minute_summary`（新增 `batch_id`
   列），压测计数落在 `loadtest_summary`，唯一键都是
   `(minute, gateway, batch_id)` 维度。**哪份先到都能配对**，查询时按
   当前总数所用批次去取压测行。
2. **同批同类可原样重送**：同 `(minute, gateway, batch_id)` 重复上报且值
   相同 → 幂等，压测计数回 `action=unchanged`；总数回 `action=overwritten`
   （值不变）。**同一批若送来不同计数（总数或压测），返回 409**，
   提示更正须换批次。
3. **更正须换批次**：总数换新 `batch_id` 后新值生效，旧批次记入
   `superseded_total_batch`。**旧批次总数再重送只回执 `stale`，不落库、
   不覆盖当前值**。压测计数同样按批次存留，旧批次不会配到新批次上。
4. **无批次总数**照常覆盖当前值（并把此前的批次记为作废）；这类总数
   无法拆分。
5. **拆分规则**：逐网关计算 `线上 = 实时总数 − 同网关、同分钟、同批次压测`。
   下列情况该网关标记 `splittable=false` 并给出 `reason`：
   * `backfill`：总数是回填值；
   * `no_batch`：总数没有采样批次；
   * `no_matching_loadtest`：同批次没有压测计数；
   * `inconsistent_after_subtraction`：扣减后不满足 `0 ≤ 5xx ≤ 请求数`。
6. **一次查询同一份已提交数据**：拆分查询用独立只读连接开一个事务，
   总数、压测计数、缺档都读到同一快照；中途提交的新数据不会混入本次
   结果（下一次查询可见）。
7. **只有两台都可拆分才给合计**；任一台无法拆分（或该分钟只有一台有
   总数）时分钟级合计为 `null`、`complete=false`。
8. **原曲线不受影响**：`/api/v1/summary` 仍返回全量计数。

### 在 /docs 的典型操作顺序

1. `POST /api/v1/backfill`，body：
   `{"start_minute":"2026-11-29T10:00","end_minute":"2026-11-29T10:04"}`
2. `GET /api/v1/backfill/{id}` 看 `filled_minutes / gap_minutes / missing_detail`
3. `GET /api/v1/summary?start_minute=...&end_minute=...` 看曲线
4. `POST /api/v1/realtime` 写一条实时值，再查 summary 确认实时值覆盖回填值
5. 压测期间：`POST /api/v1/realtime`（带 `batch_id`）+ `POST /api/v1/loadtest`
   （同 `batch_id`，先后顺序不限）→
   `GET /api/v1/summary/excluding-loadtest` 看线上计数

## 关键语义（与需求逐条对应）

1. **实时与回填并存**：回填在后台线程扫描归档，SQLite 开启 WAL，
   扫描期间实时接口照常写入、查询不被阻塞。
2. **实时值优先**：`(minute, gateway)` 唯一约束。实时写入用 upsert，
   即使该分钟已被回填补齐，后到的实时值也会覆盖并把 `source` 置为
   `realtime`；回填写入用 `INSERT OR IGNORE`，永不覆盖已有值（含实时值）。
3. **重跑只补空缺**：回填逐分钟先查是否已有任一网关数据，有则整体跳过，
   作业计数体现在 `skipped_minutes`。
4. **空日志算零**：解析器对空文件返回 `(0, 0)`。
5. **缺档留白并指出缺哪台**：任一网关归档缺失则整分钟不写汇总，
   登记 `gap_event`，查询响应中 `complete=false`、`missing_gateways`
   列出缺档网关、合计字段为 `null`。
6. **同一时刻只允许一个回填作业**：已有 running 作业时返回 409。

## 本地开发（无 Docker 时）

```bash
python3 -m venv --without-pip .venv        # 若 ensurepip 不可用
# 按环境引导 pip 后：
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python scripts/gen_sample_logs.py
GATEWAY_DB_PATH=$PWD/data/db/gateway.db \
GATEWAY_ARCHIVE_ROOT=$PWD/data/archive \
GATEWAY_NAMES=gateway-a,gateway-b \
.venv/bin/python -m uvicorn app.main:app --reload --port 8000
```

## 自测

```bash
.venv/bin/python -m pytest tests/ -v
```

覆盖：解析器（空文件/5xx/gz/缺档）、实时插入与覆盖、参数校验、
回填补齐、缺档留白、重跑跳过、实时先到/后到两种优先级、
回填进行中的交错实时写入、并发作业 409、作业 404 等。
压测拆分另有一组用例：两类计数交错上报（总数先到 / 压测先到）、
同批重送幂等、换批更正、旧批总数重送 `stale`、旧批压测不配新批、
无批次/回填值/无法配对/扣减后不合法四类不可拆分、两台均成功才合计、
一次查询同一快照等。

## 实测结果（本环境，2026-11-29）

> 本沙箱无 Docker 守护进程，`docker compose` 仅做了 YAML/字段校验，
> 实际运行用与容器完全相同的环境变量在本地 uvicorn 验证。

### 自动化：29 项 pytest 全部通过，ruff 无告警

```
29 passed in 2.99s
All checks passed!
```

### HTTP 端到端（样例归档 10:00–10:04，10:01 gateway-a 空文件，10:03 gateway-b 缺档）

1. 回填 10:00–10:04 → `filled_minutes=4, gap_minutes=1`，
   `missing_detail=[{10:03, gateway-b, archive log missing}]`。
2. summary 核对：
   * 10:00 两台合计 `requests=7, 5xx=1`；
   * 10:01 空文件网关为 `(0,0)`，合计 `2 / 1`；
   * 10:03 整分钟留白：`complete=false`、`missing_gateways=["gateway-b"]`、
     两个合计字段为 `null`、`gaps` 带原因。
3. 回填后写入 10:00 gateway-a 实时值 `(99,7)` → `action=overwritten`，
   再查合计变为 `requests=102, 5xx=7`，该网关 `source=realtime`，
   证明后到实时值优先。
4. 重跑同一时段 → `filled=0, skipped=4, gap=1`；`gap_event` 表仍只有
   1 行（缺档登记按 minute+gateway 去重，未翻倍）。
5. 交错写入：回填进行中持续 POST realtime + GET summary，全程无报错、
   不阻塞；已被实时占用的分钟回填不反盖。
6. 边界：错误时间格式/负数 → 422；区间倒挂 → 400；并发回填 → 409；
   未知作业 → 404；`/docs`、`/openapi.json`、`/healthz` 均 200。
7. SQLite 实测 `journal_mode=wal`，数据目录出现 `-wal/-shm` 文件，
   读写并发符合设计。

### 压测拆分实测（uvicorn 独立进程，HTTP 调用）

1. **交错上报**：10:00 先 `POST /loadtest` 报 a/b 压测 `30/2`、`40/3`，
   再 `POST /realtime` 报总数 `100/5`、`120/6`（批次 `batch-1`）。
   拆分查询得 a `70/3`、b `80/3`，分钟合计 `150/6`、`complete=true`；
   原曲线仍为 `220/11`。另一轮先总数后压测，结果相同，验证两者
   任意先后都能配对。
2. **同批原样重送**：总数与压测分别重送同一 `batch-1` → 总数
   `action=overwritten`（值不变）、压测 `action=unchanged`，拆分结果不变；
   同批改值（总数或压测）→ `409`，库中仍是旧值。
3. **换批更正 + 旧批重送**：a 的压测换 `batch-2` 报 `50/3`，总数换
   `batch-2` 报 `110/6` → `action=overwritten`；随后旧批 `batch-1` 的总数
   `999/99` 重送 → **`action=stale`，仅回执**。查询 a 仍为
   `total=110/6, loadtest=50/3, online=60/3`，当前值未被旧批覆盖。
4. **不可拆分原因**逐项命中：10:01 无批次总数 → `no_batch`；10:02 压测
   5xx 大于总数 5xx → `inconsistent_after_subtraction`；10:04 回填值 →
   `backfill`；10:05 b 有总数但无压测 → `no_matching_loadtest`。这些分钟
   分钟级合计均为 `null`。
5. **只有一台可拆分**：10:03 只有 b 有总数 → a `missing_gateways` 中，
   分钟合计为 `null`、`complete=false`。
6. `/docs`、`/openapi.json` 含新接口；旧库（无 `batch_id` 列）启动自动
   `ALTER TABLE` 补列并建新表，历史行按 `no_batch` 处理。

## 未完成事项 / 已知限制

* 本环境无 Docker，未实际执行 `docker compose up`；Dockerfile/compose
  已通过配置静态校验，逻辑与本地运行路径一致，需在有 Docker 的环境复验。
* 回填在单进程后台线程内执行、SQLite 单文件；多实例水平部署时
  “同一时刻一个作业”的 409 约束只在单进程内生效，跨进程需改用
  数据库行锁/作业租约。
* 日志解析按 nginx combined 风格、以“非空行=1 请求”为口径；若生产
  日志格式不同，需要在 `app/log_parser.py` 增补对应解析器。
* 归档路径规则固定为 `<网关>/<日期>/access-<日期>T<时分>.log`；
  其他封存命名需要调整 `archive_path()`。
* 批次“作废”只是把旧批次号记入 `superseded_total_batch`，保证旧总数重送
  不覆盖、旧压测不配新批；作废行与历史压测行不会自动清理，需按留存
  策略另行归档（当前数据量下无影响）。
* 拆分查询以“批次号字符串相等”配对；上报方须保证同一批压测与总数使用
  完全相同的 `batch_id`（大小写、空白均按原样比较）。
* 旧批次压测计数在换批后仍留在库中，但不再参与查询；如需审计可自行
  按 `(minute, gateway)` 列出 `loadtest_summary` 全部批次。

