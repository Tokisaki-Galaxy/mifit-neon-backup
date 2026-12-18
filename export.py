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


# 两个高频内部指标平时全为 0，保留拉取能力但跳过 0 值行，出现非 0 时仍会归档和入库。
ZERO_SKIP_KEYS = {"light_sensitivity_value", "body_momentum"}


def is_zero_metric(row, key: str) -> bool:
    value = row.get("value") if isinstance(row, dict) else None
    return isinstance(value, dict) and value.get(key) == 0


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
            if key in ZERO_SKIP_KEYS:
                data["raw"] = [r for r in data["raw"] if not is_zero_metric(r, key)]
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
