"""Flask web 服务：任务调度、成品下载、Prometheus 指标与值班页面。"""
from __future__ import annotations

import os
import time

from flask import Flask, Response, abort, jsonify, redirect, render_template, request, url_for

from . import config, db
from .samples import ensure_sample_logs, sample_path

app = Flask(__name__)
app.jinja_env.globals["time_str"] = lambda ts: time.strftime(
    "%Y-%m-%d %H:%M:%S", time.localtime(ts)
)


@app.before_request
def _reap_before_read() -> None:
    """任何抓取先回收僵尸任务：强停后下一次抓取即在途数即剔除。

    领单（api_claim）同样先回收：断线超过心跳超时的 worker 在恢复领单时，
    其旧在途单已在进入领取逻辑前被判 INTERRUPTED，迟到重试因此确定性地
    收到“作废”而不是把旧单捡回来。
    """
    if request.method == "GET" or request.endpoint in (
        "create_task_view", "api_create_task", "api_claim",
    ):
        reaped = db.reaped_task_paths()
        if reaped:
            for tid in reaped:
                tmp = os.path.join(config.TMP_DIR, f"{tid}.gz.tmp")
                try:
                    os.remove(tmp)
                except FileNotFoundError:
                    pass


# ---------------------------------------------------------------- 页面

@app.route("/")
def index():
    snap = db.snapshot()
    tasks = db.list_tasks()
    return render_template(
        "index.html",
        snap=snap,
        tasks=tasks,
        samples=list(config.SAMPLE_LOGS),
        workers=config.WORKER_IDS,
    )


@app.route("/tasks", methods=["POST"])
def create_task_view():
    source = request.form.get("source_file", "")
    worker = request.form.get("worker_id") or None
    if sample_path(source) is None:
        abort(400, "unknown sample log")
    if worker is not None and worker not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.create_task(source, worker)
    return redirect(url_for("index"))


@app.route("/download/<task_id>")
def download(task_id: str):
    task = db.get_task(task_id)
    if task is None or task["status"] != config.DONE or not task["artifact"]:
        abort(404, "artifact not published")
    path = os.path.join(config.ARTIFACT_DIR, os.path.basename(task["artifact"]))
    if not os.path.isfile(path):
        abort(404, "artifact missing on disk")
    with open(path, "rb") as f:
        data = f.read()
    dl_name = os.path.basename(task["source_file"]) + ".gz"
    return Response(
        data,
        mimetype="application/gzip",
        headers={"Content-Disposition": f'attachment; filename="{dl_name}"'},
    )


# ---------------------------------------------------------------- JSON API（worker 与脚本使用）

@app.post("/api/workers/<worker_id>/register")
def api_register(worker_id: str):
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.register_worker(worker_id)
    return jsonify({"ok": True})


@app.post("/api/workers/<worker_id>/heartbeat")
def api_heartbeat(worker_id: str):
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.heartbeat(worker_id)
    return jsonify({"ok": True})


@app.post("/api/tasks")
def api_create_task():
    payload = request.get_json(force=True)
    source = payload.get("source_file", "")
    worker = payload.get("worker_id")
    if sample_path(source) is None:
        abort(400, "unknown sample log")
    if worker is not None and worker not in config.WORKER_IDS:
        abort(400, "unknown worker")
    return jsonify(db.create_task(source, worker))


@app.post("/api/tasks/claim")
def api_claim():
    payload = request.get_json(force=True)
    worker_id = payload.get("worker_id", "")
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    # claim_id 是本次领取的幂等号：回包丢失后 worker 用同一号码重试，
    # web 据此返回原派单结果，而不是重新派单
    claim_id = payload.get("claim_id") or None
    kind, result = db.claim_task(worker_id, claim_id)
    if kind in ("assigned", "resumed"):
        task = dict(result)
        task["resumed"] = kind == "resumed"
        return jsonify(task)
    if kind == "void":
        # 原单已完成或已被回收：本次领取作废，不复工也不领走下一单
        return jsonify({"error": "claim void", **result}), 409
    return jsonify({"error": "no task"}), 404


@app.post("/api/tasks/<task_id>/finish")
def api_finish(task_id: str):
    payload = request.get_json(force=True)
    worker_id = payload.get("worker_id", "")
    artifact = payload.get("artifact", "")
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    # 只接受约定命名且确实存在的成品，防止伪造路径
    expected = f"{task_id}_"
    if not os.path.basename(artifact).startswith(expected):
        abort(400, "bad artifact name")
    path = os.path.join(config.ARTIFACT_DIR, os.path.basename(artifact))
    if not os.path.isfile(path):
        abort(400, "artifact missing on disk")
    ok = db.publish_task(task_id, worker_id, os.path.basename(artifact))
    if not ok:
        abort(409, "task not in compressible state")
    return jsonify({"ok": True})


@app.get("/api/tasks")
def list_tasks():
    return jsonify(db.list_tasks())


@app.get("/api/snapshot")
def snapshot():
    return jsonify(db.snapshot())


@app.get("/health")
def health():
    return jsonify({"ok": True})


# ---------------------------------------------------------------- Prometheus

@app.get("/metrics")
def metrics():
    snap = db.snapshot()  # 与页面同一函数、同一时点语义
    lines = [
        "# HELP archiver_archived_total Total tasks published for download (persisted).",
        "# TYPE archiver_archived_total counter",
        f"archiver_archived_total {snap['archived_total']}",
        "# HELP archiver_inflight_tasks Tasks currently being compressed.",
        "# TYPE archiver_inflight_tasks gauge",
        f"archiver_inflight_tasks {snap['inflight']}",
        "# HELP archiver_pending_tasks Tasks waiting to be claimed.",
        "# TYPE archiver_pending_tasks gauge",
        f"archiver_pending_tasks {snap['pending']}",
        "# HELP archiver_interrupted_tasks Tasks interrupted by a killed worker.",
        "# TYPE archiver_interrupted_tasks gauge",
        f"archiver_interrupted_tasks {snap['interrupted']}",
        "# HELP archiver_done_tasks Tasks in DONE state.",
        "# TYPE archiver_done_tasks gauge",
        f"archiver_done_tasks {snap['done']}",
        "# HELP archiver_worker_up 1 if worker heartbeat is fresh, 0 if killed/stale.",
        "# TYPE archiver_worker_up gauge",
    ]
    for w in snap["workers"]:
        lines.append(
            f'archiver_worker_up{{worker_id="{w["worker_id"]}"}} '
            f"{1 if w['alive'] else 0}"
        )
    lines.append(
        "# HELP archiver_snapshot_timestamp_seconds Unix timestamp of this snapshot."
    )
    lines.append("# TYPE archiver_snapshot_timestamp_seconds gauge")
    lines.append(f"archiver_snapshot_timestamp_seconds {snap['timestamp']:.3f}")
    return Response("\n".join(lines) + "\n", mimetype="text/plain; version=0.0.4")


def create_app() -> Flask:
    ensure_sample_logs()
    db.get_conn()
    return app


if __name__ == "__main__":
    create_app().run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
