"""归档 worker：无状态压缩进程，可被独立强停（SIGKILL）或重启。

- 启动时向 web 注册并周期性发心跳；web 依据心跳超时判定死亡。
- 轮询拉取任务，分块 gzip 到 tmp/，原子 rename 到 artifacts/ 后上报发布。
- 领单幂等：每次领取生成一个 claim_id（仅存活于本进程内存）。领单回包
  丢失或连接失败时**不退出**，用同一 claim_id 重试——web 端据此返回
  已派给本进程的原单继续压缩；若原单已完成/被回收，web 返回作废，
  本进程换新的 claim_id 重新轮询。进程重启后 claim_id 重新生成，
  旧在途单按原有心跳超时语义被回收。
- 发布上报同样重试：web 端发布幂等（每单只计一次），回包丢失重发即可。
- 被 SIGKILL 时 tmp 残留由 web 端在下次抓取回收时清理；在途任务由 web
  标记为 INTERRUPTED 并从在途数剔除，另一 worker 不受影响。
"""
from __future__ import annotations

import gzip
import json
import os
import signal
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

from . import config

WEB_URL = os.environ.get("WEB_URL", "http://web:8000").rstrip("/")
WORKER_ID = os.environ.get("WORKER_ID", "archiver-1")
HEARTBEAT_INTERVAL = float(os.environ.get("HEARTBEAT_INTERVAL", "2"))
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "1"))
CHUNK_BYTES = 64 * 1024
# 每块之间微睡，让大文件压缩持续数秒，便于演示“压缩中强停”
CHUNK_PAUSE = float(os.environ.get("CHUNK_PAUSE", "0.05"))

_shutdown = threading.Event()


def _request(method: str, path: str, payload: dict | None = None,
             timeout: float = 10) -> tuple[int, dict]:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        WEB_URL + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode()
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        try:
            return e.code, json.loads(body)
        except json.JSONDecodeError:
            return e.code, {"error": body}


def _heartbeat_loop() -> None:
    while not _shutdown.wait(HEARTBEAT_INTERVAL):
        try:
            _request("POST", f"/api/workers/{WORKER_ID}/heartbeat")
        except Exception as exc:  # web 短暂不可用不应杀死 worker
            print(f"[{WORKER_ID}] heartbeat failed: {exc}", flush=True)


def _artifact_name(task: dict) -> str:
    base = os.path.basename(task["source_file"])
    return f"{task['id']}_{base}.gz"


def compress(task: dict) -> str:
    """分块压缩；返回成品在 artifacts 目录中的文件名。"""
    src = os.path.join(config.SAMPLE_DIR, os.path.basename(task["source_file"]))
    artifact = _artifact_name(task)
    tmp_path = os.path.join(config.TMP_DIR, f"{task['id']}.gz.tmp")
    final_path = os.path.join(config.ARTIFACT_DIR, artifact)
    os.makedirs(config.TMP_DIR, exist_ok=True)
    os.makedirs(config.ARTIFACT_DIR, exist_ok=True)

    with open(src, "rb") as fin, gzip.open(tmp_path, "wb", compresslevel=6) as fout:
        while True:
            if _shutdown.is_set():
                raise RuntimeError("shutdown before completion")
            buf = fin.read(CHUNK_BYTES)
            if not buf:
                break
            fout.write(buf)
            time.sleep(CHUNK_PAUSE)
    # 原子发布：rename 后下载端只会看到完整 gzip
    os.replace(tmp_path, final_path)
    return artifact


def _claim_one() -> dict | None:
    """一次领取尝试：同一 claim_id 重试直到拿到确定答复。

    - 回包丢失/连接失败：不退出，用同一 claim_id 重试；web 端若已派单，
      重试会取回原单（resumed）继续压缩；
    - 200：领到任务（含取回原单）；404：本次领取没有派到单；
    - 409：该 claim_id 的原单已完成或被回收，本次领取作废。
    返回任务 dict 或 None（未领到/作废，调用方换新 claim_id 再试）。
    """
    claim_id = uuid.uuid4().hex
    while not _shutdown.is_set():
        try:
            code, body = _request(
                "POST", "/api/tasks/claim",
                {"worker_id": WORKER_ID, "claim_id": claim_id},
            )
        except Exception as exc:  # 回包丢失不应杀死 worker
            print(f"[{WORKER_ID}] claim {claim_id} 回包丢失/连接失败: {exc}; "
                  f"用同一领取号重试", flush=True)
            _shutdown.wait(POLL_INTERVAL)
            continue
        if code == 200:
            if body.get("resumed"):
                print(f"[{WORKER_ID}] claim {claim_id} 断线恢复，"
                      f"取回原单 {body['id']} 继续压缩", flush=True)
            return body
        if code == 404:
            return None
        if code == 409:
            print(f"[{WORKER_ID}] claim {claim_id} 作废"
                  f"（原单已完成或已被回收）: {body}", flush=True)
            return None
        print(f"[{WORKER_ID}] claim error {code}: {body}", flush=True)
        _shutdown.wait(POLL_INTERVAL)
    return None


def _publish(task_id: str, artifact: str) -> None:
    """上报发布；回包丢失时重试（web 端发布幂等，每单只计一次）。"""
    while not _shutdown.is_set():
        try:
            code, body = _request(
                "POST",
                f"/api/tasks/{task_id}/finish",
                {"worker_id": WORKER_ID, "artifact": artifact},
            )
        except Exception as exc:
            print(f"[{WORKER_ID}] finish {task_id} 回包丢失: {exc}; 重试",
                  flush=True)
            _shutdown.wait(POLL_INTERVAL)
            continue
        if code == 200:
            print(f"[{WORKER_ID}] published {artifact}", flush=True)
            return
        if code == 409:
            # 任务已被回收/状态不符：成品不再被需要，清理孤儿文件
            print(f"[{WORKER_ID}] task {task_id} 不可发布（{body}），"
                  f"清理未发布的成品 {artifact}", flush=True)
            try:
                os.remove(os.path.join(config.ARTIFACT_DIR, artifact))
            except OSError:
                pass
            return
        if 400 <= code < 500:
            # 自身构造错误（如成品名不符），重试无意义
            print(f"[{WORKER_ID}] publish failed {code}: {body}", flush=True)
            return
        print(f"[{WORKER_ID}] publish failed {code}: {body}; 重试", flush=True)
        _shutdown.wait(POLL_INTERVAL)


def run() -> int:
    signal.signal(signal.SIGTERM, lambda *_: _shutdown.set())
    signal.signal(signal.SIGINT, lambda *_: _shutdown.set())

    # 等待 web 就绪并注册
    while not _shutdown.is_set():
        try:
            code, _ = _request("POST", f"/api/workers/{WORKER_ID}/register")
            if code == 200:
                break
        except Exception as exc:
            print(f"[{WORKER_ID}] waiting for web: {exc}", flush=True)
        _shutdown.wait(POLL_INTERVAL)
    if _shutdown.is_set():
        return 0
    print(f"[{WORKER_ID}] registered with {WEB_URL}", flush=True)

    threading.Thread(target=_heartbeat_loop, daemon=True).start()

    while not _shutdown.is_set():
        task = _claim_one()
        if task is None:
            _shutdown.wait(POLL_INTERVAL)
            continue

        print(f"[{WORKER_ID}] start task {task['id']} <- {task['source_file']}",
              flush=True)
        try:
            artifact = compress(task)
        except Exception as exc:
            print(f"[{WORKER_ID}] task {task['id']} aborted: {exc}", flush=True)
            if _shutdown.is_set():
                break
            continue

        _publish(task["id"], artifact)

    print(f"[{WORKER_ID}] stopped", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(run())
