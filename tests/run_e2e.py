#!/usr/bin/env python3
"""端到端实测：在本机无 Docker 环境下，借助 tests/shim 垫片运行
真实的 app.web / app.worker 代码，验证强停、中断、重启、领单断线恢复等语义。

用法：
    python3 tests/run_e2e.py

说明：tests/localdata 中全部文件由本脚本/应用自身生成，非外部下载数据。
容器环境下换成真 Flask（requirements.txt），垫片不打入镜像。

拓扑：worker 的全部 HTTP 流量经过 tests/drop_proxy.py 故障注入代理
（默认透明转发），第 10 组起用代理复现“领单回包丢失 / 断线”。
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
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tests", "shim"))  # 优先命中 shimflask
sys.path.insert(0, ROOT)

DATA = os.path.join(ROOT, "tests", "localdata")
PORT = 8011
PROXY_PORT = 8021
CONTROL_PORT = 8022
BASE = f"http://127.0.0.1:{PORT}"
PROXY_BASE = f"http://127.0.0.1:{PROXY_PORT}"
CONTROL_BASE = f"http://127.0.0.1:{CONTROL_PORT}"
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
    # 追加一个无真实进程的 worker id，供 API 级领单幂等断言使用
    WORKER_IDS="archiver-1,archiver-2,test-worker",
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


def http(method: str, path: str, payload=None, raw=False, timeout=10,
         base: str = BASE):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, method=method, headers=headers)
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


def proxy_rule(**rule) -> None:
    code, body = http("POST", "/rules", rule, base=CONTROL_BASE)
    assert code == 200, f"proxy rule rejected: {code} {body}"


def proxy_clear() -> None:
    code, _ = http("POST", "/clear", {}, base=CONTROL_BASE)
    assert code == 200


def proxy_stats() -> dict:
    return http("GET", "/stats", base=CONTROL_BASE)[1]


def task_status(tid: str) -> str:
    return next(t for t in http("GET", "/api/tasks")[1] if t["id"] == tid)["status"]


def write_artifact(tid: str, source: str) -> str:
    """模拟 worker 落盘成品：把源日志 gzip 到 artifacts/ 约定命名文件。"""
    name = f"{tid}_{source}.gz"
    src = open(os.path.join(DATA, "samples", source), "rb").read()
    with open(os.path.join(DATA, "artifacts", name), "wb") as f:
        f.write(gzip.compress(src))
    return name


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


def start_proxy():
    env = dict(
        ENV,
        PROXY_LISTEN=f"127.0.0.1:{PROXY_PORT}",
        PROXY_UPSTREAM=f"127.0.0.1:{PORT}",
        PROXY_CONTROL=f"127.0.0.1:{CONTROL_PORT}",
    )
    return subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "tests", "drop_proxy.py")],
        cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )


def start_worker(wid):
    # worker 的全部流量经过故障注入代理（默认透明）
    env = dict(ENV, WORKER_ID=wid, WEB_URL=PROXY_BASE)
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

    print("== 1. 启动 web + 故障注入代理 + 两个独立归档进程 ==")
    web = start_web()
    proxy = start_proxy()
    try:
        wait_until("web 就绪", lambda: http("GET", "/api/snapshot")[0] == 200)
        wait_until("代理控制口就绪",
                   lambda: http("GET", "/stats", base=CONTROL_BASE)[0] == 200)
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

            # ------------------------------------------ 领单断线恢复（本次修复）

            print("== 10. 领单回包丢失：进程不退出，同号重试取回原单继续压缩 ==")
            base_counts = snapshot()
            # 只丢 archiver-1 领单成功（200）的那一次回包：web 已记 COMPRESSING
            proxy_rule(method="POST", path="/api/tasks/claim",
                       body_contains="archiver-1", status=200,
                       action="drop_response", count=1)
            code, tA = http("POST", "/api/tasks",
                            {"source_file": "app.log.2", "worker_id": "archiver-1"})
            tidA = tA["id"]
            wait_until("任务A 完成（断线恢复后继续压缩）",
                       lambda: task_status(tidA) == "DONE", timeout=40)
            stats = proxy_stats()
            check("领单回包确实被丢过一次", stats["dropped"] == 1, str(stats))
            snap = snapshot()
            check("archiver-1 进程未退出", w1.poll() is None)
            check("累计归档数 +1", snap["archived_total"] ==
                  base_counts["archived_total"] + 1, str(snap))
            check("无新增中断", snap["interrupted"] == base_counts["interrupted"])
            check("在途数=0", snap["inflight"] == 0)
            status, body, _ = http("GET", f"/download/{tidA}", raw=True)
            check("任务A 成品可下载且 gzip 合法",
                  status == 200 and gzip.decompress(body) ==
                  open(os.path.join(DATA, "samples", "app.log.2"), "rb").read())

            print("== 11. 断线期间 web 重启：恢复后仍取回原单（claims 落 SQLite） ==")
            base_counts = snapshot()
            base_dropped = proxy_stats()["dropped"]
            # 持续丢弃 archiver-1 的领单成功回包，模拟一直连不上
            proxy_rule(method="POST", path="/api/tasks/claim",
                       body_contains="archiver-1", status=200,
                       action="drop_response", count=-1)
            code, tB = http("POST", "/api/tasks",
                            {"source_file": "app.log.2", "worker_id": "archiver-1"})
            tidB = tB["id"]
            wait_until("任务B 已记为 COMPRESSING（回包持续丢失）",
                       lambda: task_status(tidB) == "COMPRESSING")
            web.terminate()
            web.wait()
            web = start_web()
            wait_until("web 重启恢复", lambda: http("GET", "/api/snapshot")[0] == 200)
            check("web 重启后任务B 仍是 COMPRESSING", task_status(tidB) == "COMPRESSING")
            proxy_clear()  # 连接恢复
            wait_until("任务B 完成", lambda: task_status(tidB) == "DONE", timeout=40)
            stats = proxy_stats()
            check("断线期间回包被丢过多次（首次+重试）",
                  stats["dropped"] - base_dropped >= 2, str(stats))
            snap = snapshot()
            check("累计归档数 +1", snap["archived_total"] ==
                  base_counts["archived_total"] + 1, str(snap))
            check("无新增中断", snap["interrupted"] == base_counts["interrupted"])
            check("archiver-1 进程仍未退出", w1.poll() is None)

            print("== 12. 原单已完成：迟到的领单重试不得复工、不得领走下一单 ==")
            # API 级：用无进程的 test-worker 精确构造“迟到重试”
            k1 = "e2e-claim-" + uuid.uuid4().hex
            code, tC = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "test-worker"})
            tidC = tC["id"]
            code, body = http("POST", "/api/tasks/claim",
                              {"worker_id": "test-worker", "claim_id": k1})
            check("首次领取派到原单", code == 200 and body["id"] == tidC
                  and not body.get("resumed"), f"{code} {body}")
            code, body = http("POST", "/api/tasks/claim",
                              {"worker_id": "test-worker", "claim_id": k1})
            check("断线重试取回原单（resumed）", code == 200 and body["id"] == tidC
                  and body.get("resumed") is True, f"{code} {body}")
            art = write_artifact(tidC, "app.log.1")
            code, _ = http("POST", f"/api/tasks/{tidC}/finish",
                           {"worker_id": "test-worker", "artifact": art})
            check("原单发布成功", code == 200)
            archived_before = snapshot()["archived_total"]
            code, tD = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "test-worker"})
            tidD = tD["id"]
            code, body = http("POST", "/api/tasks/claim",
                              {"worker_id": "test-worker", "claim_id": k1})
            check("原单 DONE 后迟到重试被判作废（409）", code == 409, f"{code} {body}")
            check("原单保持 DONE 未复工", task_status(tidC) == "DONE")
            check("下一单未被迟到重试领走", task_status(tidD) == "PENDING")
            check("累计归档数未变", snapshot()["archived_total"] == archived_before)
            code, body = http("POST", "/api/tasks/claim",
                              {"worker_id": "test-worker",
                               "claim_id": "e2e-claim-" + uuid.uuid4().hex})
            check("新领取号可正常领走下一单", code == 200 and body["id"] == tidD,
                  f"{code} {body}")
            art = write_artifact(tidD, "app.log.1")
            code, _ = http("POST", f"/api/tasks/{tidD}/finish",
                           {"worker_id": "test-worker", "artifact": art})
            check("下一单发布成功", code == 200)

            print("== 13. 原单已被回收：迟到的领单重试同样作废 ==")
            k3 = "e2e-claim-" + uuid.uuid4().hex
            code, tE = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "test-worker"})
            tidE = tE["id"]
            code, body = http("POST", "/api/tasks/claim",
                              {"worker_id": "test-worker", "claim_id": k3})
            check("首次领取派到原单", code == 200 and body["id"] == tidE,
                  f"{code} {body}")
            # test-worker 没有真实心跳循环，等心跳超时后由抓取触发回收
            wait_until("原单被回收为 INTERRUPTED",
                       lambda: task_status(tidE) == "INTERRUPTED", timeout=20)
            archived_before = snapshot()["archived_total"]
            code, tF = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "test-worker"})
            tidF = tF["id"]
            code, body = http("POST", "/api/tasks/claim",
                              {"worker_id": "test-worker", "claim_id": k3})
            check("原单被回收后迟到重试被判作废（409）", code == 409, f"{code} {body}")
            check("原单保持 INTERRUPTED 未复工", task_status(tidE) == "INTERRUPTED")
            check("下一单未被迟到重试领走", task_status(tidF) == "PENDING")
            check("累计归档数未变", snapshot()["archived_total"] == archived_before)
            code, body = http("POST", "/api/tasks/claim",
                              {"worker_id": "test-worker",
                               "claim_id": "e2e-claim-" + uuid.uuid4().hex})
            check("新领取号可正常领走下一单", code == 200 and body["id"] == tidF,
                  f"{code} {body}")
            art = write_artifact(tidF, "app.log.1")
            code, _ = http("POST", f"/api/tasks/{tidF}/finish",
                           {"worker_id": "test-worker", "artifact": art})
            check("下一单发布成功", code == 200)

            print("== 14. 断线超过心跳超时：原单被回收，迟到重试作废；"
                  "另一进程照常归档 ==")
            base_counts = snapshot()
            # 先丢一次领单成功回包（web 已派单），再整体黑洞 archiver-1 模拟断线
            proxy_rule(method="POST", path="/api/tasks/claim",
                       body_contains="archiver-1", status=200,
                       action="drop_response", count=1)
            code, tG = http("POST", "/api/tasks",
                            {"source_file": "app.log.3", "worker_id": "archiver-1"})
            tidG = tG["id"]
            wait_until("任务G 已记为 COMPRESSING",
                       lambda: task_status(tidG) == "COMPRESSING")
            wait_until("领单回包已丢", lambda: proxy_stats()["dropped"] >= 1)
            proxy_clear()
            proxy_rule(method="POST", path="/api/tasks/claim",
                       body_contains="archiver-1", action="blackhole", count=-1)
            proxy_rule(method="POST", path="/api/workers/archiver-1/heartbeat",
                       action="blackhole", count=-1)
            # 断线期间另一进程照常归档，成品可下载才计入累计
            code, tI = http("POST", "/api/tasks",
                            {"source_file": "app.log.2", "worker_id": "archiver-2"})
            tidI = tI["id"]
            wait_until("archiver-2 在断线期间照常完成任务I",
                       lambda: task_status(tidI) == "DONE", timeout=40)
            snap = snapshot()
            check("累计归档数只 +1（任务I）", snap["archived_total"] ==
                  base_counts["archived_total"] + 1, str(snap))
            status, body, _ = http("GET", f"/download/{tidI}", raw=True)
            check("任务I 成品可下载且 gzip 合法",
                  status == 200 and gzip.decompress(body) ==
                  open(os.path.join(DATA, "samples", "app.log.2"), "rb").read())
            # 心跳超时后原单被回收
            wait_until("任务G 被回收为 INTERRUPTED",
                       lambda: task_status(tidG) == "INTERRUPTED", timeout=20)
            snap = snapshot()
            check("中断数 +1", snap["interrupted"] ==
                  base_counts["interrupted"] + 1, str(snap))
            check("被回收任务不计入累计", snap["archived_total"] ==
                  base_counts["archived_total"] + 1, str(snap))
            check("archiver-1 心跳判定停止",
                  not next(w for w in snap["workers"]
                           if w["worker_id"] == "archiver-1")["alive"])
            proxy_clear()  # 连接恢复：迟到重试应作废，进程不退出
            code, tH = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "archiver-1"})
            tidH = tH["id"]
            wait_until("archiver-1 恢复后用新领取号完成任务H",
                       lambda: task_status(tidH) == "DONE", timeout=40)
            snap = snapshot()
            check("archiver-1 进程全程未退出", w1.poll() is None)
            check("archiver-1 恢复上线",
                  next(w for w in snap["workers"]
                       if w["worker_id"] == "archiver-1")["alive"])
            check("原单G 保持 INTERRUPTED 未复工", task_status(tidG) == "INTERRUPTED")
            check("累计归档数再 +1（任务H，每单只计一次）",
                  snap["archived_total"] == base_counts["archived_total"] + 2,
                  str(snap))

            print("== 15. 断线时未派单：恢复后按原顺序领单 ==")
            base_counts = snapshot()
            # 黑洞 archiver-1 的领单请求：web 根本收不到，自然未派单
            proxy_rule(method="POST", path="/api/tasks/claim",
                       body_contains="archiver-1", action="blackhole", count=-1)
            code, tJ1 = http("POST", "/api/tasks",
                             {"source_file": "app.log.3", "worker_id": "archiver-1"})
            tidJ1 = tJ1["id"]
            time.sleep(2)  # 领取请求持续被黑洞，web 未派单
            code, tJ2 = http("POST", "/api/tasks",
                             {"source_file": "app.log.1", "worker_id": "archiver-1"})
            tidJ2 = tJ2["id"]
            check("断线期间两单都保持 PENDING（未派单）",
                  task_status(tidJ1) == "PENDING" and task_status(tidJ2) == "PENDING")
            wait_until("领取请求确实被黑洞",
                       lambda: proxy_stats()["blackholed"] >= 1)
            proxy_clear()  # 连接恢复
            wait_until("先创建的单先被领走",
                       lambda: task_status(tidJ1) in ("COMPRESSING", "DONE"),
                       timeout=20)
            check("后创建的单仍在排队（按原顺序领单）",
                  task_status(tidJ2) == "PENDING")
            wait_until("两单先后完成",
                       lambda: task_status(tidJ1) == "DONE" and
                       task_status(tidJ2) == "DONE", timeout=60)
            snap = snapshot()
            check("两单各计一次（累计 +2）", snap["archived_total"] ==
                  base_counts["archived_total"] + 2, str(snap))
            check("全程无新增中断", snap["interrupted"] ==
                  base_counts["interrupted"], str(snap))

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
        if proxy.poll() is None:
            proxy.terminate()
        for p in (web, proxy):
            try:
                p.wait(timeout=10)
            except Exception:
                p.kill()

    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
