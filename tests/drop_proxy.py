#!/usr/bin/env python3
"""故障注入代理：在本机复现“领单回包丢失 / 断线”。

位于 worker 与 web 之间（worker 的 WEB_URL 指向本代理）：

- 默认透明转发：每个请求新开一条上游连接，web 重启后自动恢复转发；
- 控制口可下发两类规则（匹配：HTTP 方法 + 路径前缀 + 可选请求体子串 +
  可选响应状态码）：

  * ``drop_response``：请求照常发给 web（web 已落库，例如任务已被记为
    COMPRESSING），随后**把回包丢弃**——直接断开与 worker 的 TCP 连接。
    这就是“Web 已记为压缩中，但领单回包丢失”。
  * ``blackhole``：请求根本不发往 web，直接断开连接。模拟整个连接断线
    （web 从未看到这次请求，自然不会派单/不会收到心跳）。

环境变量：
    PROXY_LISTEN    数据面监听地址（默认 127.0.0.1:8021）
    PROXY_UPSTREAM  上游 web 地址（默认 127.0.0.1:8011）
    PROXY_CONTROL   控制面监听地址（默认 127.0.0.1:8022）

控制口 API：
    POST /rules   JSON：{"method":"POST","path":"/api/tasks/claim",
                         "body_contains":"archiver-1","status":200,
                         "action":"drop_response","count":1}
                  count 为剩余触发次数，-1 表示不限；status 仅 drop_response 可配
    POST /clear   清空全部规则
    GET  /stats   {"dropped":N,"blackholed":M,"rules":[...]}

仅用标准库，测试专用，不打入镜像（见 .dockerignore）。
"""
from __future__ import annotations

import http.client
import json
import os
import socketserver
import threading

LISTEN = os.environ.get("PROXY_LISTEN", "127.0.0.1:8021")
UPSTREAM = os.environ.get("PROXY_UPSTREAM", "127.0.0.1:8011")
CONTROL = os.environ.get("PROXY_CONTROL", "127.0.0.1:8022")

_rules: list[dict] = []
_lock = threading.Lock()
_stats = {"dropped": 0, "blackholed": 0}


def _split(addr: str) -> tuple[str, int]:
    host, _, port = addr.rpartition(":")
    return host, int(port)


def _match_fire(method: str, path: str, body: bytes, status: int | None,
                action: str) -> dict | None:
    """找到第一条匹配且未耗尽的规则并扣减次数，返回该规则。"""
    with _lock:
        for rule in _rules:
            if rule["action"] != action or rule["count"] == 0:
                continue
            if rule.get("method") and rule["method"] != method:
                continue
            if not path.startswith(rule["path"]):
                continue
            needle = rule.get("body_contains")
            if needle and needle.encode() not in body:
                continue
            if action == "drop_response" and rule.get("status") is not None \
                    and rule["status"] != status:
                continue
            if rule["count"] > 0:
                rule["count"] -= 1
            return dict(rule)
    return None


def _read_request(sock) -> tuple[str, str, dict, bytes] | None:
    """从连接读一个 HTTP 请求（urllib 每请求一条连接，无需处理流水线）。"""
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = sock.recv(65536)
        if not chunk:
            return None
        data += chunk
        if len(data) > 1 << 20:
            return None
    head, _, rest = data.partition(b"\r\n\r\n")
    lines = head.decode("iso-8859-1").split("\r\n")
    try:
        method, path, _ver = lines[0].split(" ", 2)
    except ValueError:
        return None
    headers = {}
    for line in lines[1:]:
        key, _, value = line.partition(":")
        headers[key.strip().lower()] = value.strip()
    length = int(headers.get("content-length") or 0)
    body = rest
    while len(body) < length:
        chunk = sock.recv(65536)
        if not chunk:
            break
        body += chunk
    return method, path, headers, body[:length]


def _send_response(sock, status: int, body: bytes,
                   content_type: str = "application/json") -> None:
    reason = {200: "OK", 400: "Bad Request", 404: "Not Found"}.get(status, "OK")
    sock.sendall(
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: {content_type}\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n".encode() + body
    )


class _DataHandler(socketserver.BaseRequestHandler):
    """数据面：转发或按规则丢包。"""

    def handle(self) -> None:
        parsed = _read_request(self.request)
        if parsed is None:
            return
        method, path, headers, body = parsed

        if _match_fire(method, path, body, None, "blackhole") is not None:
            with _lock:
                _stats["blackholed"] += 1
            print(f"[proxy] blackhole {method} {path}（请求未发往 web）",
                  flush=True)
            return  # 直接断开：web 从未看到该请求

        host, port = _split(UPSTREAM)
        fwd = {k: v for k, v in headers.items()
               if k not in ("host", "content-length", "connection")}
        try:
            conn = http.client.HTTPConnection(host, port, timeout=10)
            conn.request(method, path, body=body or None, headers=fwd)
            resp = conn.getresponse()
            status, reason = resp.status, resp.reason
            resp_headers = resp.getheaders()
            resp_body = resp.read()
            conn.close()
        except Exception as exc:
            # 上游不可达（如 web 重启中）：断开让客户端重试
            print(f"[proxy] upstream unreachable: {exc}", flush=True)
            return

        if _match_fire(method, path, body, status, "drop_response") is not None:
            with _lock:
                _stats["dropped"] += 1
            print(f"[proxy] drop_response {method} {path} -> {status} "
                  f"（web 已处理，回包被丢弃）", flush=True)
            return  # web 已落库，但回包不发给 worker

        out = [f"HTTP/1.1 {status} {reason}\r\n"]
        for key, value in resp_headers:
            if key.lower() in ("transfer-encoding", "connection",
                               "content-length"):
                continue
            out.append(f"{key}: {value}\r\n")
        out.append(f"Content-Length: {len(resp_body)}\r\n")
        out.append("Connection: close\r\n\r\n")
        try:
            self.request.sendall("".join(out).encode() + resp_body)
        except OSError:
            pass


class _ControlHandler(socketserver.BaseRequestHandler):
    """控制面：增删规则、查询统计。"""

    def handle(self) -> None:
        parsed = _read_request(self.request)
        if parsed is None:
            return
        method, path, _headers, body = parsed
        if method == "POST" and path == "/rules":
            rule = json.loads(body.decode() or "{}")
            if rule.get("action") not in ("drop_response", "blackhole") \
                    or not rule.get("path"):
                _send_response(self.request, 400, b'{"error":"bad rule"}')
                return
            rule.setdefault("method", "POST")
            rule.setdefault("count", -1)
            with _lock:
                _rules.append(rule)
                n = len(_rules)
            print(f"[proxy] rule added: {rule}", flush=True)
            _send_response(self.request, 200,
                           json.dumps({"ok": True, "rules": n}).encode())
        elif method == "POST" and path == "/clear":
            with _lock:
                _rules.clear()
            print("[proxy] rules cleared", flush=True)
            _send_response(self.request, 200, b'{"ok":true}')
        elif method == "GET" and path == "/stats":
            with _lock:
                payload = {**_stats, "rules": list(_rules)}
            _send_response(self.request, 200, json.dumps(payload).encode())
        else:
            _send_response(self.request, 404, b'{"error":"not found"}')


class _Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True


def main() -> None:
    data_srv = _Server(_split(LISTEN), _DataHandler)
    ctrl_srv = _Server(_split(CONTROL), _ControlHandler)
    threading.Thread(target=ctrl_srv.serve_forever, daemon=True).start()
    print(f"[proxy] data={LISTEN} upstream={UPSTREAM} control={CONTROL}",
          flush=True)
    data_srv.serve_forever()


if __name__ == "__main__":
    main()
