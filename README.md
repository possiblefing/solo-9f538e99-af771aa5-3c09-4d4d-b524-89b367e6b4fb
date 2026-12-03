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
- worker 每 2s 发一次心跳；web 在**任何抓取**（页面/API/metrics/下发任务）前
  先执行僵尸回收：心跳超过 `HEARTBEAT_TIMEOUT`（默认 10s）的 worker，其
  `COMPRESSING` 任务转为 `INTERRUPTED` 并立即从在途数剔除，半成品 `.tmp`
  被清理；另一个 worker 的任务不受影响。
- 成品先写 `tmp/<id>.gz.tmp`，gzip 完成后 `os.replace` 原子改名到
  `artifacts/`，再上报发布；下载端只会看到完整 gzip。

## 关键语义与实现位置

| 需求 | 实现 |
| --- | --- |
| 累计数与在途数取自同一时点 | `app/db.py::snapshot()` 持锁后先回收、再在同一事务语义下读取 `counters.archived_total` 与在途计数；页面与 `/metrics` 共用该函数，metrics 另输出 `archiver_snapshot_timestamp_seconds` 标明快照时间 |
| 开放下载时才计入累计，且每任务只计一次 | `app/db.py::publish_task()` 用条件 `UPDATE ... WHERE status='COMPRESSING'` 发布，仅首次发布对计数器 +1；重复 finish 幂等返回 200 且不重复计数（实测第 3 组） |
| 重启后保留累计数 | 计数与任务均落 SQLite，容器共享命名卷 `archiver-data`；worker/web 重启均不丢（实测第 6、7 组） |
| 强停未发布任务标为中断，下次抓取即在途剔除 | `app/db.py::_reap_dead_workers()` + `app/web.py::_reap_before_read`（实测第 4 组） |
| 另一进程照常压缩 | worker 只认领 `worker_id IS NULL OR = 自己` 的 PENDING 任务，部分唯一索引保证每 worker 至多一个在途任务；实测强停 archiver-1 后 archiver-2 正常发布 |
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

该脚本会启动真实的 `app.web` 与两个 `app.worker` 子进程，覆盖 9 组场景
共 37 项断言：正常压缩与下载、重复发布幂等、压缩中 SIGKILL→中断→在途剔除、
另一进程不受影响、worker 重启保留计数、web 重启 SQLite 持久化、metrics
同源、值班页面渲染。

## 目录

```
app/
  config.py     环境变量配置与状态枚举
  db.py         SQLite 持久层、僵尸回收、同一时点快照
  samples.py    样例轮转日志幂等生成与路径白名单
  worker.py     无状态归档进程（心跳/认领/分块 gzip/原子发布）
  web.py        Flask 路由：页面、JSON API、下载、/metrics、/health
  templates/index.html
tests/
  shim/flask.py 本机无 Flask 时的兼容垫片（不进镜像）
  run_e2e.py    端到端实测脚本
Dockerfile  docker-compose.yml  requirements.txt
```

## 已知边界 / 未完成项

- 本机沙箱未安装 Docker，**未在真实 Docker 引擎内执行 `docker compose up`**；
  交付的 Compose/Dockerfile 已按标准语法编写，端到端行为通过等价的本地
  子进程 + Flask 垫片实测覆盖。首次在有 Docker 的环境运行时建议先
  `docker compose config` 校验编排。
- 中断任务（INTERRUPTED）按需求只做标记，不自动重跑；需要时可对同一
  样例日志重新下发任务（会生成新任务并正常计数）。
- 垫片 `tests/shim/flask.py` 仅实现本项目用到的 Flask/Jinja 子集，
  不是通用替代品；生产路径使用 `requirements.txt` 中的 Flask 3.x。
- 内置开发服务器（Flask `app.run` / wsgiref）适合演示与值班内网场景；
  高并发生产部署应换 gunicorn/uwsgi（镜像可直接改 command）。
```
