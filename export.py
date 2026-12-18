#!/usr/bin/env python3
"""从小米运动健康云端一次性导出所有可用数据到本地 JSON 目录。"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

from mifit import MiFit
from mifit.jsonsafe import json_ready

NORMALIZED_DOMAINS = [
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
]

# 数据域目录中的全部原始健康 key，没有数据的 key 会返回空列表。
RAW_KEYS = [
    "heart_rate",
    "spo2",
    "sleep",
    "weight",
    "steps",
    "resting_heart_rate",
    "single_heart_rate",
    "single_spo2",
    "stress",
    "single_stress",
    "calories",
    "valid_stand",
    "intensity",
    "headset",
    "light_sensitivity_value",
    "body_momentum",
    "vitality",
    "training_load",
    "vo2_max",
    "dynamic",
    "high_heart_rate",
    "grade_prediction",
    "running_ability_index",
    "energy",
    "high_stress",
    "pai",
    "abnormal_heart_beat",
    "abnormal_heart_rate",
    "low_heart_rate",
    "single_temperature",
    "temperature_characteristic",
    "temperature_trend",
    "physical_fitness_status",
    "lactate_threshold",
    "noise",
    "goal",
    "blood_pressure",
    "blood_sugar",
    "single_blood_sugar",
    "mc_blood_pressure",
    "mc_ecg",
    "menstruation",
    "menstrual_symptoms",
    "max_heart_rate",
    "min_heart_rate",
    "max_spo2",
    "min_spo2",
    "low_spo2",
    "watch_daytime_sleep",
    "watch_night_sleep",
    "unknown",
    "data_collector",
    "passion_cheer",
]

DAILY_REPORT_KEYS = [
    "steps",
    "calories",
    "sleep",
    "heart_rate",
    "stress",
    "spo2",
    "intensity",
    "valid_stand",
    "vo2_max",
    "blood_pressure",
    "energy",
    "pai",
    "blood_sugar",
    "headset",
    "weight",
    "menstruation",
]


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


def with_retry(label: str, fn, attempts: int = 4):
    last = None
    for i in range(attempts):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001 - 单域失败不影响其他域
            last = exc
            if i == attempts - 1:
                break
            wait = 1.5 * 2**i
            log(f"{label} 失败，{wait:.1f}s 后重试: {type(exc).__name__}: {exc}")
            time.sleep(wait)
    raise last


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--from", dest="start", required=True)
    parser.add_argument("--to", dest="end", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument(
        "--delay",
        type=float,
        default=float(os.environ.get("MIFIT_DELAY", "0.2")),
    )
    args = parser.parse_args()

    out = Path(args.out)
    manifest = {
        "from": args.start,
        "to": args.end,
        "domains": {},
        "raw": {},
        "daily": {},
        "profile": None,
        "errors": [],
    }
    client = MiFit()
    client._transport._delay_s = max(0.0, args.delay)

    def fail(label: str, exc: Exception) -> None:
        msg = f"{label}: {type(exc).__name__}: {exc}"
        manifest["errors"].append(msg)
        log(msg)

    try:
        for domain in NORMALIZED_DOMAINS:
            try:
                res = with_retry(domain, lambda d=domain: getattr(client, d)(args.start, args.end))
                data = payload(res)
                rel = f"domains/{domain}.json"
                write_json(out / rel, data)
                manifest["domains"][domain] = {
                    "file": rel,
                    "records": len(data["records"]),
                    "raw": len(data["raw"]),
                }
                log(f"{domain}: {len(data['records'])} 条")
            except Exception as exc:  # noqa: BLE001
                fail(domain, exc)
    except Exception as exc:  # noqa: BLE001
        fail("domains", exc)

    for key in RAW_KEYS:
        try:
            res = with_retry(
                f"raw:{key}",
                lambda k=key: client.raw_window(k, args.start, args.end),
            )
            data = payload(res)
            data["raw"] = [r for r in data["raw"] if not is_all_zero_row(r)]
            rel = f"raw/{key}.json"
            write_json(out / rel, data)
            manifest["raw"][key] = {"file": rel, "rows": len(data["raw"])}
            if data["raw"]:
                log(f"raw {key}: {len(data['raw'])} 行")
        except Exception as exc:  # noqa: BLE001
            fail(f"raw:{key}", exc)

    daily_items = [(k, "daily_report") for k in DAILY_REPORT_KEYS] + [
        ("goal", "daily_fitness")
    ]
    for key, tag in daily_items:
        try:
            res = with_retry(
                f"daily:{key}:{tag}",
                lambda k=key, t=tag: client.daily_report(k, args.start, args.end, tag=t),
            )
            data = payload(res)
            rel = f"daily/{key}__{tag}.json"
            write_json(out / rel, data)
            manifest["daily"][f"{key}__{tag}"] = {
                "file": rel,
                "key": key,
                "tag": tag,
                "rows": len(data["raw"]),
            }
            if data["raw"]:
                log(f"daily {key}/{tag}: {len(data['raw'])} 行")
        except Exception as exc:  # noqa: BLE001
            fail(f"daily:{key}:{tag}", exc)

    try:
        res = with_retry("profile", client.profile)
        data = payload(res)
        rel = "profile.json"
        write_json(out / rel, data)
        manifest["profile"] = {
            "file": rel,
            "records": len(data["records"]),
            "raw": len(data["raw"]),
        }
        log(f"profile: {len(data['records'])} 条")
    except Exception as exc:  # noqa: BLE001
        fail("profile", exc)

    write_json(out / "manifest.json", manifest)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
