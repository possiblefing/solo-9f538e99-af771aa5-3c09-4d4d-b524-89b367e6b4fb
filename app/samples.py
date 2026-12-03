"""样例轮转日志与目录初始化。"""
from __future__ import annotations

import os

from . import config


def ensure_dirs() -> None:
    for d in (
        os.path.dirname(config.DB_PATH),
        config.ARTIFACT_DIR,
        config.SAMPLE_DIR,
        config.TMP_DIR,
    ):
        os.makedirs(d, exist_ok=True)


def ensure_sample_logs() -> list[str]:
    """幂等生成样例轮转日志（已存在则保留），返回文件名列表。"""
    ensure_dirs()
    created = []
    for name, lines in config.SAMPLE_LOGS.items():
        path = os.path.join(config.SAMPLE_DIR, name)
        if os.path.exists(path):
            created.append(name)
            continue
        tmp = path + ".seed"
        with open(tmp, "w", encoding="utf-8") as f:
            for i in range(lines):
                # 类 nginx 访问日志，单行约 120 字节
                f.write(
                    f'2026-12-02T10:{i % 60:02d}:{(i * 7) % 60:02d}Z '
                    f'10.0.0.{i % 250} GET /api/v1/resource/{i} '
                    f'status=200 rt={10 + (i % 90)}ms '
                    f'req-id=abcd-{i:08d} rotated-seed-line\n'
                )
        os.replace(tmp, path)
        created.append(name)
    return created


def sample_path(name: str) -> str | None:
    """白名单校验：只允许压缩预置样例日志，拒绝任何路径穿越。"""
    if name not in config.SAMPLE_LOGS:
        return None
    path = os.path.join(config.SAMPLE_DIR, name)
    if os.path.commonpath((os.path.abspath(path), os.path.abspath(config.SAMPLE_DIR))) != \
            os.path.abspath(config.SAMPLE_DIR):
        return None
    return path if os.path.exists(path) else None
