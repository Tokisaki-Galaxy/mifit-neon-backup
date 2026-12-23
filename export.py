#!/usr/bin/env python3
"""从小米运动健康云端拉取单个任务的数据并写入一个暂存 JSON 文件。

任务格式：
  domain:<域>                 结构化域
  raw:<key>                   原始健康 key
  daily:<key>:<tag>           每日汇总
  profile                     用户档案

一次只做一件事，失败即非零退出；由 sync.mjs 负责超时隔离、归档和事务写入。
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from pathlib import Path

from mifit import MiFit
from mifit.jsonsafe import json_ready

NORMALIZED_DOMAINS = {
    "activity_daily",
    "consumption",
    "heart_rate",
    "heart_rate_daily",
    "sleep",
    "spo2",
    "spo2_daily",
    "steps",
    "stress_daily",
    "weight",
    "workouts",
    "workout_detail",
}

_QUERY_RE = re.compile(r"([?&](?:data|rc4_hash__|signature|_nonce|next_key)=)[^\s)'\"]+")


def sanitize_error(exc: BaseException) -> str:
    text = str(exc)
    text = _QUERY_RE.sub(r"\1[redacted]", text)
    text = re.sub(r"\s+", " ", text).strip()
    return f"{type(exc).__name__}: {text[:500]}"


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", file=sys.stderr, flush=True)


def write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(
        json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":")),
        encoding="utf-8",
    )
    os.replace(tmp, path)


# 原始数据中所有非时间字段都为 0 的行视为占位数据，不归档也不入库；
# 结构化日汇总表不应用这个规则，因为步数为 0、深睡为 0 这类值有实际含义。
def is_all_zero_row(row) -> bool:
    value = row.get("value") if isinstance(row, dict) else None
    if not isinstance(value, dict):
        return False
    nums = [
        v
        for k, v in value.items()
        if not ("time" in k.lower() or k.lower().endswith("timestamp"))
        and isinstance(v, (int, float))
        and not isinstance(v, bool)
    ]
    return bool(nums) and all(v == 0 for v in nums)


def payload(result) -> dict:
    ready = json_ready(result)
    return {"records": ready.records, "raw": ready.raw, "notes": ready.notes}


def with_retry(label: str, fn, attempts: int):
    last = None
    for i in range(max(1, attempts)):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            last = exc
            if i == attempts - 1:
                break
            wait = 1.5 * 2**i
            log(f"{label} 失败，{wait:.1f}s 后重试: {sanitize_error(exc)}")
            time.sleep(wait)
    raise last


def fetch_task(client: MiFit, task: str, start: str, end: str, attempts: int) -> dict:
    parts = task.split(":")
    kind = parts[0]
    if kind == "domain":
        if len(parts) != 2 or parts[1] not in NORMALIZED_DOMAINS:
            raise ValueError(f"未知 domain 任务: {task}")
        domain = parts[1]
        res = with_retry(task, lambda: getattr(client, domain)(start, end), attempts)
        return payload(res)
    if kind == "raw":
        if len(parts) != 2 or not parts[1]:
            raise ValueError(f"未知 raw 任务: {task}")
        key = parts[1]
        res = with_retry(task, lambda: client.raw_window(key, start, end), attempts)
        data = payload(res)
        data["raw"] = [r for r in data["raw"] if not is_all_zero_row(r)]
        return data
    if kind == "daily":
        if len(parts) != 3 or not parts[1] or not parts[2]:
            raise ValueError(f"未知 daily 任务: {task}")
        key, tag = parts[1], parts[2]
        res = with_retry(
            task,
            lambda: client.daily_report(key, start, end, tag=tag),
            attempts,
        )
        return payload(res)
    if kind == "profile":
        res = with_retry(task, client.profile, attempts)
        return payload(res)
    raise ValueError(f"未知任务类型: {task}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--task", required=True)
    parser.add_argument("--from", dest="start", required=True)
    parser.add_argument("--to", dest="end", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument(
        "--delay",
        type=float,
        default=float(os.environ.get("MIFIT_DELAY", "0.2")),
    )
    parser.add_argument(
        "--request-timeout",
        type=float,
        default=float(os.environ.get("MIFIT_REQUEST_TIMEOUT", "15")),
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=int(os.environ.get("MIFIT_RETRIES", "2")),
    )
    args = parser.parse_args()

    client = MiFit()
    transport = client._transport
    if hasattr(transport, "_delay_s"):
        transport._delay_s = max(0.0, args.delay)
    if hasattr(transport, "_timeout_s"):
        transport._timeout_s = max(1.0, args.request_timeout)

    try:
        data = fetch_task(client, args.task, args.start, args.end, args.retries)
        write_json(Path(args.out), data)
        rows = len(data.get("raw") or []) or len(data.get("records") or [])
        log(f"{args.task} 完成: {rows} 行")
        return 0
    except Exception as exc:  # noqa: BLE001
        log(f"{args.task} 失败: {sanitize_error(exc)}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
