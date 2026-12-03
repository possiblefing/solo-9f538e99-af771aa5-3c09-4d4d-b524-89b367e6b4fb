"""迷你 Flask/Jinja 子集实现，仅覆盖本项目用到的 API。

本机没有 pip/docker 可用，无法安装真 Flask。该垫片用标准库 wsgiref 提供
被测代码实际使用到的 Flask 子集（路由、请求对象、jsonify、模板渲染、
redirect/abort、before_request），让 app.web / app.worker 可以在本机
端到端跑通。容器内使用 requirements.txt 中的真 Flask，本目录通过
.dockerignore 排除，不参与生产运行。
"""
from __future__ import annotations

import json as _json
import os
import re
import sys
import threading
import urllib.parse
import wsgiref.simple_server

_TOKEN_RE = re.compile(r"(\{\{.*?\}\}|\{%.*?%\})", re.S)
_BUILTINS = __builtins__ if isinstance(__builtins__, dict) else __builtins__.__dict__
_ALLOWED_BUILTINS = {
    name: _BUILTINS[name]
    for name in ("len", "str", "format", "range", "enumerate", "dict",
                 "list", "sorted", "int", "float", "bool", "round", "min", "max")
}
_EVAL_SAFE = {"__builtins__": _ALLOWED_BUILTINS}
_local = threading.local()
_current_app = None


class _JinjaWrapper:
    """模拟 Jinja 的属性/下标回退：foo.bar 先找属性，再找键，再当空串。"""

    def __init__(self, value):
        object.__setattr__(self, "_v", value)

    def __getattr__(self, name):
        value = object.__getattribute__(self, "_v")
        if hasattr(value, name):
            return _wrap(getattr(value, name))
        try:
            if name in value:
                return _wrap(value[name])
        except TypeError:
            pass
        raise AttributeError(name)

    def __getitem__(self, key):
        value = object.__getattribute__(self, "_v")
        try:
            return _wrap(value[key])
        except (KeyError, IndexError, TypeError):
            return _wrap("")

    def __str__(self):
        return str(object.__getattribute__(self, "_v"))

    def __bool__(self):
        return bool(object.__getattribute__(self, "_v"))

    def __iter__(self):
        return (_wrap(i) for i in object.__getattribute__(self, "_v"))

    def __eq__(self, other):
        other_v = object.__getattribute__(other, "_v") \
            if isinstance(other, _JinjaWrapper) else other
        return object.__getattribute__(self, "_v") == other_v

    def __ne__(self, other):
        return not self.__eq__(other)

    def __hash__(self):
        return hash(str(object.__getattribute__(self, "_v")))


def _wrap(value):
    if isinstance(value, _JinjaWrapper):
        return value
    if isinstance(value, (dict, list, tuple)):
        return _JinjaWrapper(value)
    return value


# ------------------------------------------------------------ 迷你 Jinja

class _Template:
    def __init__(self, source: str, globals_: dict):
        self.globals = globals_
        tokens = [t for t in _TOKEN_RE.split(source)]
        nodes, _ = self._parse(tokens, 0, stop=None)
        self.code = compile(
            "def _render():\n"
            "    out=[]\n" + self._emit(nodes, 1) + "    return ''.join(out)\n",
            "<shim-template>",
            "exec",
        )

    def _parse(self, parts, i, stop):
        """递归解析到 stop 词（if/for）或结尾。"""
        nodes = []
        while i < len(parts):
            part = parts[i]
            if part.startswith("{{"):
                nodes.append(("var", part[2:-2].strip()))
                i += 1
            elif part.startswith("{%"):
                stmt = part[2:-2].strip()
                head = stmt.split()[0] if stmt else ""
                if head in ("if", "for"):
                    block, else_block, i = self._parse_block(parts, i + 1, head)
                    nodes.append((head, stmt, block, else_block))
                elif head in ("endif", "endfor"):
                    if stop not in ("if", "for"):
                        raise SyntaxError(f"unexpected {head}")
                    return nodes, i + 1
                elif head in ("else", "elif"):
                    if stop is None:
                        raise SyntaxError(f"unexpected {head}")
                    return nodes, i  # 交回上层 block 解析器
                else:
                    nodes.append(("stmt", stmt))
                    i += 1
            else:
                nodes.append(("text", part))
                i += 1
        if stop is not None:
            raise SyntaxError(f"unclosed {stop}")
        return nodes, i

    def _parse_block(self, parts, i, kind):
        body, j = self._parse(parts, i, stop=kind)
        else_block = None
        # 现在 parts[j] 是 else/elif 或 endxxx
        if parts[j].strip().startswith("{%"):
            head = parts[j][2:-2].strip().split()[0]
        else:
            head = ""
        if head in ("else", "elif"):
            # 本项目模板未使用 elif；else 后直接是 body 直到 end
            after, k = self._parse(parts, j + 1, stop=kind)
            else_block = after
            j = k
        else:  # endif/endfor
            j += 1
        return body, else_block, j

    def _emit(self, nodes, indent):
        pad = "    " * indent
        out = []
        for node in nodes:
            kind = node[0]
            if kind == "text":
                out.append(f"{pad}out.append({node[1]!r})\n")
            elif kind == "var":
                out.append(f"{pad}out.append(str({self._expr(node[1])}))\n")
            elif kind == "stmt":
                out.append(f"{pad}{node[1]}\n")
            elif kind == "if":
                cond = node[1][3:].strip()
                out.append(f"{pad}if {self._expr(cond)}:\n")
                body = self._emit(node[2], indent + 1)
                out.append(body or f"{'    ' * (indent + 1)}pass\n")
                if node[3] is not None:
                    out.append(f"{pad}else:\n")
                    eb = self._emit(node[3], indent + 1)
                    out.append(eb or f"{'    ' * (indent + 1)}pass\n")
            elif kind == "for":
                m = re.match(r"for\s+(.+?)\s+in\s+(.+)", node[1])
                targets, iterable = m.group(1).strip(), m.group(2).strip()
                out.append(f"{pad}for {targets} in {self._expr(iterable)}:\n")
                body = self._emit(node[2], indent + 1)
                out.append(body or f"{'    ' * (indent + 1)}pass\n")
                if node[3] is not None:
                    # Jinja for-else：迭代为空时执行 else 块
                    out.append(f"{pad}else:\n")
                    eb = self._emit(node[3], indent + 1)
                    out.append(eb or f"{'    ' * (indent + 1)}pass\n")
        return "".join(out)

    @staticmethod
    def _expr(expr: str) -> str:
        # 过滤器 a|b 或 a|b(arg) 转函数调用（从右向左折叠）
        while "|" in expr:
            left, _, filt = expr.rpartition("|")
            filt = filt.strip()
            if "(" in filt:
                name, args = filt.split("(", 1)
                name = name.strip()
                args = args.rstrip(")")
                if name == "format":
                    # Jinja format 过滤器等价于 printf 风格的 % 运算
                    expr = f"(({left.strip()}) % ({args}))"
                else:
                    expr = f"{name}({left.strip()}, {args})"
            else:
                name = filt
                if name == "format":
                    expr = f"({left.strip()} % ())"
                else:
                    expr = f"{name}({left.strip()})"
        return expr

    def render(self, **ctx):
        merged = dict(_EVAL_SAFE)
        # Jinja 风格包装：dict/list 支持属性回退
        for k, v in self.globals.items():
            merged[k] = _wrap(v)
        for k, v in ctx.items():
            merged[k] = _wrap(v)
        exec(self.code, merged)
        return merged["_render"]()


class _Environment:
    def __init__(self):
        self.globals: dict = {}


# ------------------------------------------------------------ 请求/响应

class _Request:
    def __init__(self, environ):
        self.environ = environ
        self.method = environ["REQUEST_METHOD"]
        self.path = environ["PATH_INFO"]
        self.endpoint = None
        length = int(environ.get("CONTENT_LENGTH") or 0)
        self._raw = environ["wsgi.input"].read(length) if length else b""
        parsed = urllib.parse.parse_qs(self._raw.decode())
        self.form = {k: v[0] for k, v in parsed.items()}

    def get_json(self, force=False):
        return _json.loads(self._raw.decode())


class _RequestProxy:
    def __getattr__(self, name):
        return getattr(_local.request, name)


request = _RequestProxy()


class _Response(Exception):
    def __init__(self, body=b"", status=200, headers=None, mimetype="text/html"):
        super().__init__(status)
        if isinstance(body, str):
            body = body.encode()
        self.body = body
        self.status = status
        self.headers = {"Content-Type": mimetype}
        if headers:
            self.headers.update(headers)


def _abort(code, description=""):
    raise _Response((description or str(code)).encode(), code)


# 与真 Flask 同名导出
Response = _Response


# ------------------------------------------------------------ Flask 应用

class Flask:
    def __init__(self, name):
        self.name = name
        self.jinja_env = _Environment()
        self._routes = []
        self._before = []
        self._template_dir = None
        global _current_app
        _current_app = self

    def _find_template_dir(self):
        if self._template_dir:
            return self._template_dir
        # Flask 约定：使用本 app 的模块（import 名为 web 所在包）同级 templates
        import sys as _sys
        module = _sys.modules.get("app.web") or _sys.modules.get("__main__")
        base = os.path.dirname(os.path.abspath(module.__file__))
        self._template_dir = os.path.join(base, "templates")
        return self._template_dir

    def route(self, rule, methods=("GET",)):
        def deco(fn):
            pattern, names = self._compile_rule(rule)
            # 同一路径可能注册多个方法（Flask 允许分开用 @get/@post），合并处理
            for entry in self._routes:
                if entry[0] == rule:
                    entry[2].update({m: fn for m in methods})
                    return fn
            self._routes.append(
                (rule, pattern, {m: fn for m in methods}, names)
            )
            return fn
        return deco

    def get(self, rule):
        return self.route(rule, ("GET",))

    def post(self, rule):
        return self.route(rule, ("POST",))

    @staticmethod
    def _compile_rule(rule):
        names = re.findall(r"<(\w+)>", rule)
        pattern = "^" + re.sub(r"<\w+>", r"([^/]+)", rule) + "$"
        return re.compile(pattern), names

    def before_request(self, fn):
        self._before.append(fn)
        return fn

    def render_template(self, name, **ctx):
        with open(os.path.join(self._find_template_dir(), name), encoding="utf-8") as f:
            return _Template(f.read(), self.jinja_env.globals).render(**ctx)

    def run(self, host="127.0.0.1", port=5000):
        import socketserver

        class ThreadingWSGIServer(socketserver.ThreadingMixIn,
                                 wsgiref.simple_server.WSGIServer):
            daemon_threads = True

        # make_server 负责完整初始化（含 self.application），再换多线程类
        server = wsgiref.simple_server.make_server(
            host, port, self.wsgi_app,
            server_class=ThreadingWSGIServer,
        )
        print(f" * shimflask serving on http://{host}:{port}", flush=True)
        server.serve_forever()

    def wsgi_app(self, environ, start_response):
        req = _Request(environ)
        _local.request = req
        try:
            handler, kwargs = self._match(req)
            req.endpoint = getattr(handler, "__name__", None)
            for fn in self._before:
                fn()
            result = handler(**kwargs)
            if isinstance(result, tuple):
                # Flask 习惯用法：return jsonify(...), 404
                body, status = result[0], result[1]
                resp = body if isinstance(body, _Response) else _Response(body)
                resp.status = status
            else:
                resp = result if isinstance(result, _Response) else _Response(result)
        except _Response as r:
            resp = r
        except Exception as exc:
            import traceback
            traceback.print_exc()
            resp = _Response(f"500 {type(exc).__name__}: {exc}", 500)
        reason = wsgiref.simple_server.BaseHTTPRequestHandler.responses.get(
            resp.status, ("OK", ""))[0]
        start_response(
            f"{resp.status} {reason}",
            list(resp.headers.items()) + [("Content-Length", str(len(resp.body)))],
        )
        return [resp.body]

    def _match(self, req):
        for _rule, pattern, handlers, names in self._routes:
            m = pattern.match(req.path)
            if not m:
                continue
            handler = handlers.get(req.method)
            if handler is None:
                _abort(405)
            return handler, dict(zip(names, m.groups()))
        _abort(404)


def jsonify(obj):
    return _Response(_json.dumps(obj, ensure_ascii=False).encode(),
                     mimetype="application/json")


def redirect(location, code=302):
    return _Response(b"", code, {"Location": location})


def abort(code, description=""):
    _abort(code, description)


def url_for(endpoint, **kwargs):
    # 本项目仅 url_for("index")
    return "/" if endpoint == "index" else "/" + endpoint


def render_template(name, **ctx):
    if _current_app is None:
        raise RuntimeError("no Flask app")
    return _current_app.render_template(name, **ctx)
