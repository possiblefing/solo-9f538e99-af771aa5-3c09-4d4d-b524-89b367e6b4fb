# 日志归档值班台（Flask + 双归档进程 + Docker Compose）

值班员需要知道：有几份日志成品已可下载（累计归档数）、几份还在压缩（在途数）。
本项目用 Flask 提供网页与 API，两个相互独立的归档进程把样例轮转日志压成 gzip，
进程可分别强停（`kill`）或重启，页面可下载成品并查看 Prometheus 指标。

## 架构

```
浏览器/值班员 ──HTTP──▶ web (Flask, :8000)
                         │  SQLite（/data/state/archiver.db，WAL）
                         │  成品 /data/artifacts，半成品 /data/tmp，样例 /data/samples
            ▲            ▲
            │ HTTP 心跳/领任务/上报
   archiver-1        archiver-2      （两个独立容器，可分别 kill/start）
```

- 状态全部集中在 web 的 SQLite 中，worker **无状态**，只通过 HTTP 交互；
  因此对 worker 发 SIGKILL（等价 `docker compose kill`）不会留下锁或脏内存状态。
- worker 每 2s 发一次心跳；web 在**任何抓取**（页面/API/metrics/下发任务/领单）前
  先执行僵尸回收：心跳超过 `HEARTBEAT_TIMEOUT`（默认 10s）的 worker，其
  `COMPRESSING` 任务转为 `INTERRUPTED` 并立即从在途数剔除，半成品 `.tmp`
  被清理；另一个 worker 的任务不受影响。
- 成品先写 `tmp/<id>.gz.tmp`，gzip 完成后 `os.replace` 原子改名到
  `artifacts/`，再上报发布；下载端只会看到完整 gzip。
- **领单幂等**：worker 每次领取生成一个 `claim_id`（只在进程内存中），
  web 把“claim_id → 已派任务”落入 `claims` 表（仅真正派到单才记录）。
  领单回包丢失时 worker 不退出，用同一 `claim_id` 重试即可取回原单继续压缩；
  `claims` 表在 SQLite 中，web 重启也不丢。

## 关键语义与实现位置

| 需求 | 实现 |
| --- | --- |
| 累计数与在途数取自同一时点 | `app/db.py::snapshot()` 持锁后先回收、再在同一事务语义下读取 `counters.archived_total` 与在途计数；页面与 `/metrics` 共用该函数，metrics 另输出 `archiver_snapshot_timestamp_seconds` 标明快照时间 |
| 开放下载时才计入累计，且每任务只计一次 | `app/db.py::publish_task()` 用条件 `UPDATE ... WHERE status='COMPRESSING'` 发布，仅首次发布对计数器 +1；重复 finish 幂等返回 200 且不重复计数（实测第 3 组） |
| 领单回包丢失不退出、恢复后取回原单 | worker 每次领取携带 `claim_id`，回包丢失/连接失败时用**同一** `claim_id` 重试（`app/worker.py::_claim_one()`）；web 落 `claims` 表（`app/db.py::claim_task()`），同号重试且原单仍在途 → 返回原单（`resumed`）。实测第 10 组；断线期间 web 重启也不丢（第 11 组） |
| 断线时未派单，恢复后按原顺序领单 | 未派到单的领取不落 `claims` 记录，重试等同新领取，仍按 `created_at` 最老 PENDING 优先（实测第 15 组） |
| 原单完成/被回收后，迟到重试不复工、不领走下一单 | `claims` 记录命中但原单已 `DONE`/`INTERRUPTED` → 返回 409 作废，不为该 `claim_id` 派任何新单；worker 收到 409 后换新 `claim_id` 重新轮询（实测第 12、13、14 组） |
| 重启后保留累计数 | 计数与任务均落 SQLite，容器共享命名卷 `archiver-data`；worker/web 重启均不丢（实测第 6、7、11 组） |
| 强停未发布任务标为中断，下次抓取即在途剔除 | `app/db.py::_reap_dead_workers()` + `app/web.py::_reap_before_read`（实测第 4、14 组） |
| 另一进程照常压缩 | worker 只认领 `worker_id IS NULL OR = 自己` 的 PENDING 任务，部分唯一索引保证每 worker 至多一个在途任务；实测强停/断线 archiver-1 后 archiver-2 正常发布（第 5、14 组） |
| 成品下载 | `GET /download/<task_id>`，仅 DONE 任务可下载，文件名 `<源日志>.gz` |
| Prometheus | `GET /metrics`：`archiver_archived_total`(counter)、`archiver_inflight_tasks`/`pending`/`interrupted`/`done`(gauge)、`archiver_worker_up{worker_id}`、快照时间戳 |

## 运行方式（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

页面上选择样例轮转日志与目标进程（或“任意空闲进程”）下发压缩任务。
两个归档进程独立控制：

```bash
docker compose kill archiver-1      # 强停（SIGKILL），其在途任务在下次抓取时标 INTERRUPTED
docker compose start archiver-1     # 重启，累计数保留，可继续领新任务
docker compose logs -f archiver-2
```

> worker 显式配置 `restart: "no"`：强停后保持停止，由值班员显式启动，
> 才能真实演示“强停/重启”语义。

样例日志在 web 首次启动时幂等生成于 `/data/samples`：
`app.log.1`（小，秒成）、`app.log.2`（中）、`app.log.3`（大，压缩持续数秒，
便于在压缩中途强停复现中断）。

## 本机验证（无 Docker 环境的替代方案）

本仓库交付目标是 Docker Compose + 真 Flask（`requirements.txt`）。
若当前机器没有 Docker/pip（如开发沙箱），可借助 `tests/shim/flask.py`
——一个仅用标准库实现的 Flask 兼容垫片（不打入镜像，见 `.dockerignore`），
应用代码仍保持 `from flask import ...` 的真实写法不变：

```bash
python3 tests/run_e2e.py
```

该脚本启动真实的 `app.web`、两个 `app.worker` 子进程与
`tests/drop_proxy.py` 故障注入代理（worker 流量全部经过代理，默认透明），
覆盖 15 组场景共 77 项断言：正常压缩与下载、重复发布幂等、压缩中
SIGKILL→中断→在途剔除、另一进程不受影响、worker/web 重启保留计数、
metrics 同源、值班页面渲染，以及本次修复的六组领单断线场景（第 10–15 组）。

## 本地复现“领单回包丢失”

`tests/drop_proxy.py` 是位于 worker 与 web 之间的 TCP 代理，用标准库实现，
可精确复现两类故障（e2e 第 10–15 组即基于它）：

- `drop_response`：请求照常发给 web（**web 已把任务记为 COMPRESSING**），
  随后断开与 worker 的连接、不回响应 —— 即“领单回包丢失”；
- `blackhole`：请求根本不发往 web，直接断开 —— 即“断线”（web 未派单/
  收不到心跳）。

手动复现步骤（本机、无 Docker）：

```bash
# 终端 1：web（垫片 Flask）
PYTHONPATH=tests/shim:. ARCHIVER_DATA=/tmp/arch PORT=8011 python3 -m app.web
# 终端 2：故障注入代理
PROXY_LISTEN=127.0.0.1:8021 PROXY_UPSTREAM=127.0.0.1:8011 \
  PROXY_CONTROL=127.0.0.1:8022 python3 tests/drop_proxy.py
# 终端 3：worker 指向代理
PYTHONPATH=tests/shim:. ARCHIVER_DATA=/tmp/arch WEB_URL=http://127.0.0.1:8021 \
  WORKER_ID=archiver-1 python3 -m app.worker

# 终端 4：丢一次“领单成功”的回包，然后派单
curl -X POST 127.0.0.1:8022/rules -d '{"method":"POST","path":"/api/tasks/claim",
  "body_contains":"archiver-1","status":200,"action":"drop_response","count":1}'
curl -X POST 127.0.0.1:8011/api/tasks -d '{"source_file":"app.log.2","worker_id":"archiver-1"}'
```

修复前可观察到：worker 进程因 `RemoteDisconnected` 未捕获而退出（退出码 1），
任务停在 COMPRESSING，心跳超时后被判 INTERRUPTED；修复后：worker 用同一
`claim_id` 重试，日志出现“断线恢复，取回原单 … 继续压缩”，任务正常 DONE。
`GET 127.0.0.1:8022/stats` 可查看丢包计数，`POST /clear` 清空规则。

## 目录

```
app/
  config.py     环境变量配置与状态枚举
  db.py         SQLite 持久层、领单幂等（claims 表）、僵尸回收、同一时点快照
  samples.py    样例轮转日志幂等生成与路径白名单
  worker.py     无状态归档进程（心跳/幂等领单/分块 gzip/原子发布/断线重试）
  web.py        Flask 路由：页面、JSON API、下载、/metrics、/health
  templates/index.html
tests/
  shim/flask.py 本机无 Flask 时的兼容垫片（不进镜像）
  drop_proxy.py 故障注入代理：复现领单回包丢失/断线（不进镜像）
  run_e2e.py    端到端实测脚本
Dockerfile  docker-compose.yml  requirements.txt
```

## 已知边界 / 未完成项

- 本机沙箱未安装 Docker，**未在真实 Docker 引擎内执行 `docker compose up`**；
  交付的 Compose/Dockerfile 已按标准语法编写，端到端行为通过等价的本地
  子进程 + Flask 垫片 + 故障注入代理实测覆盖。首次在有 Docker 的环境运行时
  建议先 `docker compose config` 校验编排。
- `claims` 表只记录“派到单”的领取（每单一行，随任务量增长），未派单的
  领取不落表；表当前不清理，长期运行如需可再加按时间清理的任务
  （清理不早于对应任务终态即可保持幂等语义）。
- worker 的 `claim_id` 只在进程内存中：进程重启后旧在途单仍按原有
  心跳超时语义判 INTERRUPTED（这是既有设计，本次未改变）。
- 压缩阶段自身抛错（非断线，如磁盘满）被放弃的在途单，在 worker 存活时
  不会被回收，保持修复前行为；需要时可对同一样例重新下发任务。
- 中断任务（INTERRUPTED）按需求只做标记，不自动重跑；需要时可对同一
  样例日志重新下发任务（会生成新任务并正常计数）。
- 垫片 `tests/shim/flask.py` 仅实现本项目用到的 Flask/Jinja 子集，
  不是通用替代品；生产路径使用 `requirements.txt` 中的 Flask 3.x。
- 内置开发服务器（Flask `app.run` / wsgiref）适合演示与值班内网场景；
  高并发生产部署应换 gunicorn/uwsgi（镜像可直接改 command）。web 为
  单进程：领单串行化依赖进程内锁 + 部分唯一索引，多副本部署需把锁与
  队列外移（如 PostgreSQL/Redis）。
```
