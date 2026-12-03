#!/usr/bin/env python3
"""端到端实测：在本机无 Docker 环境下，借助 tests/shim 垫片运行
真实的 app.web / app.worker 代码，验证强停、中断、重启等语义。

用法：
    python3 tests/run_e2e.py

说明：tests/localdata 中全部文件由本脚本/应用自身生成，非外部下载数据。
容器环境下换成真 Flask（requirements.txt），垫片不打入镜像。
"""
from __future__ import annotations

import gzip
import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tests", "shim"))  # 优先命中 shimflask
sys.path.insert(0, ROOT)

DATA = os.path.join(ROOT, "tests", "localdata")
PORT = 8011
BASE = f"http://127.0.0.1:{PORT}"
ENV = dict(os.environ)
ENV.update(
    PYTHONPATH=os.path.join(ROOT, "tests", "shim") + os.pathsep + ROOT,
    ARCHIVER_DATA=DATA,
    WEB_URL=BASE,
    PORT=str(PORT),
    HEARTBEAT_TIMEOUT="4",
    HEARTBEAT_INTERVAL="1",
    POLL_INTERVAL="0.5",
    CHUNK_PAUSE="0.02",
)

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def http(method: str, path: str, payload=None, raw=False, timeout=10):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            if raw:
                return resp.status, body, dict(resp.headers)
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        body = e.read()
        if raw:
            return e.code, body, dict(e.headers)
        try:
            return e.code, json.loads(body)
        except json.JSONDecodeError:
            return e.code, {"error": body.decode()}


def wait_until(desc, predicate, timeout=30):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = predicate()
            if last:
                return True
        except Exception as exc:
            last = exc
        time.sleep(0.5)
    raise AssertionError(f"超时未满足：{desc}（最后状态={last}）")


def start_web():
    return subprocess.Popen(
        [sys.executable, "-m", "app.web"],
        cwd=ROOT, env=ENV,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )


def start_worker(wid):
    env = dict(ENV, WORKER_ID=wid)
    return subprocess.Popen(
        [sys.executable, "-m", "app.worker"],
        cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )


def snapshot():
    return http("GET", "/api/snapshot")[1]


def main():
    # 干净数据目录，保证可重复运行
    if os.path.exists(DATA):
        for dirpath, names, files in os.walk(DATA, topdown=False):
            for f in files:
                os.remove(os.path.join(dirpath, f))
            for d in names:
                os.rmdir(os.path.join(dirpath, d))
    os.makedirs(DATA, exist_ok=True)

    print("== 1. 启动 web + 两个独立归档进程 ==")
    web = start_web()
    try:
        wait_until("web 就绪", lambda: http("GET", "/api/snapshot")[0] == 200)
        w1 = start_worker("archiver-1")
        w2 = start_worker("archiver-2")
        try:
            wait_until("两 worker 上线",
                       lambda: {w["worker_id"] for w in snapshot()["workers"]
                                if w["alive"]} == {"archiver-1", "archiver-2"})
            check("样例日志已生成",
                  sorted(os.listdir(os.path.join(DATA, "samples"))) ==
                  ["app.log.1", "app.log.2", "app.log.3"])

            print("== 2. 正常压缩：小日志快速发布，验证累计计数与下载 ==")
            code, t1 = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "archiver-1"})
            check("创建任务返回 200", code == 200)
            tid1 = t1["id"]
            wait_until("任务1 DONE",
                       lambda: http("GET", "/api/tasks")[1][0]["status"] == "DONE",
                       timeout=30)
            snap = snapshot()
            check("累计归档数=1", snap["archived_total"] == 1, str(snap))
            check("DONE 数=1", snap["done"] == 1)
            check("在途数=0", snap["inflight"] == 0)

            status, body, headers = http("GET", f"/download/{tid1}", raw=True)
            check("下载返回 gzip", status == 200 and
                  headers.get("Content-Type") == "application/gzip",
                  f"status={status} headers={headers}")
            check("下载文件名带 .gz",
                  'filename="app.log.1.gz"' in headers.get("Content-Disposition", ""))
            decompressed = gzip.decompress(body)
            src = open(os.path.join(DATA, "samples", "app.log.1"), "rb").read()
            check("gzip 内容与源日志一致", decompressed == src)

            print("== 3. 同一任务重复 finish 不得重复计数（幂等） ==")
            task = next(t for t in http("GET", "/api/tasks")[1] if t["id"] == tid1)
            code, _ = http("POST", f"/api/tasks/{tid1}/finish",
                           {"worker_id": "archiver-1", "artifact": task["artifact"]})
            check("重复发布被幂等接受", code == 200)
            check("累计归档数仍为 1", snapshot()["archived_total"] == 1)

            print("== 4. 强停 archiver-1 的在途任务：大日志压缩中 SIGKILL ==")
            code, t2 = http("POST", "/api/tasks",
                            {"source_file": "app.log.3", "worker_id": "archiver-1"})
            tid2 = t2["id"]
            wait_until("任务2 进入 COMPRESSING",
                       lambda: any(t["id"] == tid2 and t["status"] == "COMPRESSING"
                                   for t in http("GET", "/api/tasks")[1]))
            snap = snapshot()
            check("在途数=1（压缩中）", snap["inflight"] == 1, str(snap))
            check("累计归档数保持 1", snap["archived_total"] == 1)
            tmp = os.path.join(DATA, "tmp", f"{tid2}.gz.tmp")
            wait_until("tmp 半成品已出现", lambda: os.path.exists(tmp))

            w1.send_signal(signal.SIGKILL)  # 模拟 docker compose kill
            w1.wait()
            print("    archiver-1 已 SIGKILL")

            # 下次抓取触发回收（心跳超时 4s）
            wait_until("任务2 标记 INTERRUPTED",
                       lambda: next(t for t in http("GET", "/api/tasks")[1]
                                    if t["id"] == tid2)["status"] == "INTERRUPTED",
                       timeout=20)
            snap = snapshot()
            check("中断任务从在途数剔除（inflight=0）", snap["inflight"] == 0, str(snap))
            check("中断计数=1", snap["interrupted"] == 1)
            check("archiver-1 心跳判定停止",
                  not next(w for w in snap["workers"]
                           if w["worker_id"] == "archiver-1")["alive"])
            check("半成品 tmp 已被清理", not os.path.exists(tmp))
            check("中断任务不可下载",
                  http("GET", f"/download/{tid2}")[0] == 404)

            print("== 5. 另一进程照常压缩，互不影响 ==")
            code, t3 = http("POST", "/api/tasks",
                            {"source_file": "app.log.2", "worker_id": "archiver-2"})
            tid3 = t3["id"]
            wait_until("任务3 DONE",
                       lambda: next(t for t in http("GET", "/api/tasks")[1]
                                    if t["id"] == tid3)["status"] == "DONE",
                       timeout=40)
            snap = snapshot()
            check("archiver-2 仍存活",
                  next(w for w in snap["workers"]
                       if w["worker_id"] == "archiver-2")["alive"])
            check("累计归档数=2", snap["archived_total"] == 2, str(snap))
            check("在途数=0", snap["inflight"] == 0)
            status, body, _ = http("GET", f"/download/{tid3}", raw=True)
            check("任务3 成品可下载且 gzip 合法",
                  status == 200 and gzip.decompress(body) ==
                  open(os.path.join(DATA, "samples", "app.log.2"), "rb").read())

            print("== 6. 重启 archiver-1：累计数保留，可继续领新任务 ==")
            w1 = start_worker("archiver-1")
            wait_until("archiver-1 重新上线",
                       lambda: next(w for w in snapshot()["workers"]
                                    if w["worker_id"] == "archiver-1")["alive"])
            check("重启后累计归档数仍=2", snapshot()["archived_total"] == 2)
            code, t4 = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "archiver-1"})
            tid4 = t4["id"]
            wait_until("任务4 DONE",
                       lambda: next(t for t in http("GET", "/api/tasks")[1]
                                    if t["id"] == tid4)["status"] == "DONE",
                       timeout=30)
            check("重启后新任务累计=3", snapshot()["archived_total"] == 3)

            print("== 7. 重启 web 进程：SQLite 持久化，计数与任务全保留 ==")
            web.terminate()
            web.wait()
            web = start_web()
            wait_until("web 恢复", lambda: http("GET", "/api/snapshot")[0] == 200)
            snap = snapshot()
            check("web 重启后累计归档数仍=3", snap["archived_total"] == 3, str(snap))
            check("web 重启后 DONE=3 / 中断=1",
                  snap["done"] == 3 and snap["interrupted"] == 1)
            check("历史成品仍可下载",
                  http("GET", f"/download/{tid1}", raw=True)[0] == 200)

            print("== 8. /metrics：Prometheus 文本与快照同源 ==")
            status, body, _ = http("GET", "/metrics", raw=True)
            text = body.decode()
            check("metrics 返回 200 且含计数器",
                  status == 200 and "archiver_archived_total 3" in text, text[:200])
            check("metrics 含在途仪表", "archiver_inflight_tasks 0" in text)
            check("metrics 含中断仪表", "archiver_interrupted_tasks 1" in text)
            check("metrics 含 worker 存活位",
                  'archiver_worker_up{worker_id="archiver-1"} 1' in text and
                  'archiver_worker_up{worker_id="archiver-2"} 1' in text)
            check("metrics 含快照时间戳",
                  "archiver_snapshot_timestamp_seconds" in text)
            # 同源性：连续两次快照调用的 timestamp 字段存在且 metrics 用同一函数
            s1 = snapshot()
            s2 = snapshot()
            check("快照字段齐全且自洽",
                  s1["archived_total"] == s2["archived_total"] == 3 and
                  s1["inflight"] == s2["inflight"] == 0)

            print("== 9. 值班页面可渲染（含状态/下载链接/操作命令） ==")
            status, body, _ = http("GET", "/", raw=True)
            page = body.decode()
            check("页面 200", status == 200)
            check("页面显示累计归档数", "累计归档数" in page and ">3<" in page)
            check("页面标注中断任务", "INTERRUPTED" in page and "强停时未发布" in page)
            check("页面含下载链接", f"/download/{tid1}" in page)
            check("页面含强停/重启命令", "docker compose kill archiver-1" in page)

        finally:
            for p in (w1, w2):
                if p.poll() is None:
                    p.send_signal(signal.SIGTERM)
            for p in (w1, w2):
                try:
                    p.wait(timeout=10)
                except Exception:
                    p.kill()
    finally:
        if web.poll() is None:
            web.terminate()
        try:
            web.wait(timeout=10)
        except Exception:
            web.kill()

    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
