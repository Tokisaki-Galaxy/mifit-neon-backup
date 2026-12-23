#!/usr/bin/env node
/**
 * 小米运动健康云端数据 -> 不可变运行归档 + Neon Postgres
 *
 * 每个 key、每个日期窗口都是独立任务：单独超时、单独拉取到暂存文件、
 * 校验后在一个数据库语句里完成数据 upsert、覆盖账本、运行日志和 key 状态更新。
 *
 * 用法:
 *   node sync.mjs                         增量同步：尾部窗口 + 覆盖缺口
 *   node sync.mjs --audit                 强制重拉最近 35 天做深度审计
 *   node sync.mjs --from 2026-12-15 --to 2026-12-18   显式范围回填
 *   node sync.mjs --verify                查看表行数、覆盖缺口和最近失败
 *   node sync.mjs --plan                  只输出计划任务，不拉取
 *   node sync.mjs --days 10               尾部回看天数
 *   node sync.mjs --only raw:sleep,domain:sleep  只跑指定 key 或前缀
 */

import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { createClient } from "./lib/neon-http.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const LOG_DIR = path.join(__dirname, "logs");
const LOG_FILE = path.join(LOG_DIR, "sync.log");
const ARCHIVE_DIR = path.join(__dirname, "archive");
const RUNS_DIR = path.join(ARCHIVE_DIR, "runs");
const LOCK_FILE = path.join(__dirname, "sync.lock");
const LOCK_STALE_MS = 2 * 60 * 60 * 1000;
const DEFAULT_EPOCH = "2026-12-15";

const args = process.argv.slice(2);
const VERIFY = args.includes("--verify");
const QUIET = args.includes("--quiet");
const PLAN = args.includes("--plan");
const AUDIT = args.includes("--audit");
const HELP = args.includes("--help") || args.includes("-h");
const argValue = (name) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
};

fs.mkdirSync(LOG_DIR, { recursive: true });
fs.mkdirSync(ARCHIVE_DIR, { recursive: true });
fs.mkdirSync(RUNS_DIR, { recursive: true });

const QUERY_RE = /([?&](?:data|rc4_hash__|signature|_nonce|next_key)=)[^\s)'"]+/g;

function redactError(err) {
  const text = String(err?.message ?? err ?? "");
  return text.replace(QUERY_RE, "$1[redacted]").replace(/\s+/g, " ").trim().slice(0, 1000);
}

function rotateLog() {
  try {
    const st = fs.statSync(LOG_FILE);
    if (st.size > 5 * 1024 * 1024) {
      fs.renameSync(LOG_FILE, path.join(LOG_DIR, `sync-${Date.now()}.log`));
    }
  } catch {
    /* 日志文件不存在 */
  }
}

function log(msg, force = false) {
  const line = `[${new Date().toISOString()}] ${msg}`;
  if (!QUIET || force) console.log(line);
  try {
    fs.appendFileSync(LOG_FILE, line + "\n", "utf8");
  } catch {
    /* 日志写不进去不影响主流程 */
  }
}

function loadEnv() {
  const envPath = path.join(__dirname, ".env");
  const out = {};
  if (!fs.existsSync(envPath)) return out;
  const text = fs.readFileSync(envPath, "utf8");
  for (const line of text.split(/\r?\n/)) {
    const m = line.match(/^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)\s*$/);
    if (!m) continue;
    let v = m[2];
    if ((v.startsWith('"') && v.endsWith('"')) || (v.startsWith("'") && v.endsWith("'"))) {
      v = v.slice(1, -1);
    }
    out[m[1]] = v;
  }
  return out;
}

function shanghaiDate(daysAgo = 0) {
  const ms = Date.now() + 8 * 3600 * 1000 - daysAgo * 86400 * 1000;
  return new Date(ms).toISOString().slice(0, 10);
}

function addDays(dateStr, n) {
  const d = new Date(`${dateStr}T00:00:00Z`);
  d.setUTCDate(d.getUTCDate() + n);
  return d.toISOString().slice(0, 10);
}

function dayList(from, to) {
  const out = [];
  let guard = 0;
  for (let d = from; d <= to && guard < 10000; d = addDays(d, 1), guard++) out.push(d);
  return out;
}

function writeJsonAtomic(file, data) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const tmp = `${file}.tmp-${process.pid}-${Date.now()}`;
  fs.writeFileSync(tmp, JSON.stringify(data, null, 2), "utf8");
  fs.renameSync(tmp, file);
}

function acquireLock() {
  try {
    const st = fs.statSync(LOCK_FILE);
    if (Date.now() - st.mtimeMs > LOCK_STALE_MS) fs.unlinkSync(LOCK_FILE);
  } catch {
    /* 无锁 */
  }
  try {
    const fd = fs.openSync(LOCK_FILE, "wx");
    fs.writeSync(fd, String(process.pid));
    fs.closeSync(fd);
    return true;
  } catch {
    return false;
  }
}

function releaseLock() {
  try {
    fs.unlinkSync(LOCK_FILE);
  } catch {
    /* 忽略 */
  }
}

async function withRetry(fn, label, attempts = 4) {
  let lastErr;
  for (let i = 0; i < attempts; i++) {
    try {
      return await fn();
    } catch (err) {
      lastErr = err;
      if (i === attempts - 1) break;
      const wait = Math.min(5000, 500 * 2 ** i);
      log(`${label} 失败，${wait}ms 后重试: ${redactError(err)}`);
      await new Promise((r) => setTimeout(r, wait));
    }
  }
  throw lastErr;
}

const NORMALIZED_DOMAINS = [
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
];

const RAW_KEYS = [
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
];

const DAILY_REPORT_KEYS = [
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
];

const CORE_RAW_KEYS = new Set([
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
  "vitality",
  "training_load",
]);

const CORE_DAILY_KEYS = new Set([
  "sleep",
  "steps",
  "calories",
  "heart_rate",
  "stress",
  "spo2",
  "intensity",
  "valid_stand",
]);

function slugFor(key) {
  return key.replace(/[^A-Za-z0-9_.-]+/g, "__");
}

const TASKS = [];
for (const domain of NORMALIZED_DOMAINS) {
  TASKS.push({
    key: `domain:${domain}`,
    kind: "domain",
    domain,
    critical: true,
    priority: 0,
  });
}
for (const key of RAW_KEYS) {
  TASKS.push({
    key: `raw:${key}`,
    kind: "raw",
    rawKey: key,
    critical: CORE_RAW_KEYS.has(key),
    priority: CORE_RAW_KEYS.has(key) ? 1 : 3,
  });
}
for (const key of DAILY_REPORT_KEYS) {
  TASKS.push({
    key: `daily:${key}:daily_report`,
    kind: "daily",
    dailyKey: key,
    dailyTag: "daily_report",
    critical: CORE_DAILY_KEYS.has(key),
    priority: CORE_DAILY_KEYS.has(key) ? 2 : 3,
  });
}
TASKS.push({
  key: "daily:goal:daily_fitness",
  kind: "daily",
  dailyKey: "goal",
  dailyTag: "daily_fitness",
  critical: true,
  priority: 2,
});
TASKS.push({
  key: "profile",
  kind: "profile",
  critical: false,
  priority: 4,
});
for (const t of TASKS) t.slug = slugFor(t.key);

const SCHEMA = [
  `CREATE TABLE IF NOT EXISTS mifit_activity_daily (
     date date PRIMARY KEY,
     epoch_s bigint,
     activity_count integer,
     activity_min double precision,
     active_kcal double precision
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_consumption_daily (
     date date PRIMARY KEY,
     epoch_s bigint,
     resting_kcal double precision,
     active_kcal double precision,
     intake_kcal double precision,
     total_kcal double precision
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_heart_rate (
     epoch_s bigint PRIMARY KEY,
     bpm integer,
     kind text
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_heart_rate_daily (
     date date PRIMARY KEY,
     epoch_s bigint,
     avg_bpm integer,
     max_bpm integer,
     min_bpm integer,
     resting_bpm integer
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_sleep (
     date date PRIMARY KEY,
     epoch_s bigint,
     asleep_min double precision,
     deep_min double precision,
     light_min double precision,
     rem_min double precision,
     awake_min double precision,
     avg_hr_bpm double precision,
     min_hr_bpm double precision,
     max_hr_bpm double precision,
     avg_spo2_pct double precision,
     min_spo2_pct double precision,
     max_spo2_pct double precision,
     sessions jsonb NOT NULL DEFAULT '[]'::jsonb,
     source text NOT NULL DEFAULT 'daily_report'
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_spo2 (
     epoch_s bigint PRIMARY KEY,
     spo2_pct double precision
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_spo2_daily (
     date date PRIMARY KEY,
     epoch_s bigint,
     avg_spo2_pct double precision,
     max_spo2_pct double precision,
     min_spo2_pct double precision
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_steps_daily (
     date date PRIMARY KEY,
     epoch_s bigint,
     steps integer,
     distance_m double precision,
     step_calories double precision
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_stress_daily (
     date date PRIMARY KEY,
     epoch_s bigint,
     avg_stress_level double precision,
     max_stress_level double precision,
     min_stress_level double precision,
     relaxed_min double precision,
     mild_min double precision,
     moderate_min double precision,
     severe_min double precision
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_weight (
     epoch_s bigint PRIMARY KEY,
     weight_kg double precision,
     bmi double precision
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_workouts (
     start_epoch_s bigint PRIMARY KEY,
     end_epoch_s bigint,
     utc_offset_s integer,
     sport text,
     source_sport_code integer,
     duration_s double precision,
     distance_m double precision,
     active_kcal double precision,
     total_kcal double precision,
     avg_hr_bpm double precision,
     max_hr_bpm double precision,
     steps double precision
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_workout_detail (
     start_epoch_s bigint PRIMARY KEY,
     end_epoch_s bigint,
     sport text,
     data jsonb NOT NULL,
     updated_at timestamptz NOT NULL DEFAULT now()
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_profile (
     id boolean PRIMARY KEY DEFAULT true CHECK (id),
     fetched_at timestamptz NOT NULL DEFAULT now(),
     records jsonb NOT NULL DEFAULT '[]'::jsonb,
     raw jsonb NOT NULL DEFAULT '[]'::jsonb
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_raw (
     key text NOT NULL,
     time bigint NOT NULL,
     sid text,
     update_time bigint,
     zone_name text,
     zone_offset integer,
     value jsonb,
     PRIMARY KEY (key, time)
   )`,
  `CREATE INDEX IF NOT EXISTS mifit_raw_time_brin ON mifit_raw USING brin (time)`,
  `CREATE TABLE IF NOT EXISTS mifit_daily_report (
     key text NOT NULL,
     tag text NOT NULL,
     time bigint NOT NULL,
     value jsonb,
     raw jsonb,
     PRIMARY KEY (key, tag, time)
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_sync_state (
     id boolean PRIMARY KEY DEFAULT true CHECK (id),
     last_sync_at timestamptz,
     last_from date,
     last_to date,
     rows_upserted bigint NOT NULL DEFAULT 0,
     last_status text,
     last_error text
   )`,
  `INSERT INTO mifit_sync_state (id) VALUES (true) ON CONFLICT (id) DO NOTHING`,
  `CREATE TABLE IF NOT EXISTS mifit_sync_key (
     key text PRIMARY KEY,
     kind text NOT NULL,
     critical boolean NOT NULL DEFAULT true,
     updated_at timestamptz NOT NULL DEFAULT now()
   )`,
  `CREATE TABLE IF NOT EXISTS mifit_sync_window (
     key text NOT NULL,
     window_from date NOT NULL,
     window_to date NOT NULL,
     state text NOT NULL,
     run_id text NOT NULL,
     row_count integer NOT NULL DEFAULT 0,
     changed_count integer NOT NULL DEFAULT 0,
     digest text,
     fetched_at timestamptz NOT NULL DEFAULT now(),
     duration_ms integer,
     error text,
     PRIMARY KEY (key, window_from, window_to)
   )`,
  `CREATE INDEX IF NOT EXISTS mifit_sync_window_key_idx ON mifit_sync_window (key)`,
  `CREATE TABLE IF NOT EXISTS mifit_sync_task_log (
     id bigserial PRIMARY KEY,
     run_id text NOT NULL,
     key text NOT NULL,
     kind text NOT NULL,
     critical boolean NOT NULL,
     window_from date NOT NULL,
     window_to date NOT NULL,
     status text NOT NULL,
     rows_processed integer NOT NULL DEFAULT 0,
     rows_changed integer NOT NULL DEFAULT 0,
     duration_ms integer,
     error text,
     created_at timestamptz NOT NULL DEFAULT now()
   )`,
  `CREATE INDEX IF NOT EXISTS mifit_sync_task_log_run_idx ON mifit_sync_task_log (run_id)`,
  `CREATE INDEX IF NOT EXISTS mifit_sync_task_log_key_time_idx ON mifit_sync_task_log (key, created_at DESC)`,
  `CREATE TABLE IF NOT EXISTS mifit_sync_key_state (
     key text PRIMARY KEY,
     last_attempt_at timestamptz,
     last_success_at timestamptz,
     last_status text,
     last_error text,
     last_rows integer NOT NULL DEFAULT 0,
     last_changed integer NOT NULL DEFAULT 0,
     consecutive_failures integer NOT NULL DEFAULT 0,
     updated_at timestamptz NOT NULL DEFAULT now()
   )`,
];

const n = (v) => (v === undefined ? null : v);
const int = (v) => (v === undefined || v === null ? null : Math.round(Number(v)));
const float = (v) => (v === undefined || v === null ? null : Number(v));
const bigint = (v) => (v === undefined || v === null ? null : Math.round(Number(v)));

const COLUMNS = {
  activity_daily: {
    table: "mifit_activity_daily",
    key: "date",
    cols: [
      ["date", "date"],
      ["epoch_s", "bigint"],
      ["activity_count", "int"],
      ["activity_min", "float8"],
      ["active_kcal", "float8"],
    ],
    map: (r) => ({
      date: n(r.date),
      epoch_s: bigint(r.epoch_s),
      activity_count: int(r.activity_count),
      activity_min: float(r.activity_min),
      active_kcal: float(r.active_kcal),
    }),
  },
  consumption: {
    table: "mifit_consumption_daily",
    key: "date",
    cols: [
      ["date", "date"],
      ["epoch_s", "bigint"],
      ["resting_kcal", "float8"],
      ["active_kcal", "float8"],
      ["intake_kcal", "float8"],
      ["total_kcal", "float8"],
    ],
    map: (r) => ({
      date: n(r.date),
      epoch_s: bigint(r.epoch_s),
      resting_kcal: float(r.resting_kcal),
      active_kcal: float(r.active_kcal),
      intake_kcal: float(r.intake_kcal),
      total_kcal: float(r.total_kcal),
    }),
  },
  heart_rate: {
    table: "mifit_heart_rate",
    key: "epoch_s",
    cols: [
      ["epoch_s", "bigint"],
      ["bpm", "int"],
      ["kind", "text"],
    ],
    map: (r) => ({
      epoch_s: bigint(r.epoch_s),
      bpm: int(r.bpm),
      kind: n(r.kind),
    }),
  },
  heart_rate_daily: {
    table: "mifit_heart_rate_daily",
    key: "date",
    cols: [
      ["date", "date"],
      ["epoch_s", "bigint"],
      ["avg_bpm", "int"],
      ["max_bpm", "int"],
      ["min_bpm", "int"],
      ["resting_bpm", "int"],
    ],
    map: (r) => ({
      date: n(r.date),
      epoch_s: bigint(r.epoch_s),
      avg_bpm: int(r.avg_bpm),
      max_bpm: int(r.max_bpm),
      min_bpm: int(r.min_bpm),
      resting_bpm: int(r.resting_bpm),
    }),
  },
  sleep: {
    table: "mifit_sleep",
    key: "date",
    cols: [
      ["date", "date"],
      ["epoch_s", "bigint"],
      ["asleep_min", "float8"],
      ["deep_min", "float8"],
      ["light_min", "float8"],
      ["rem_min", "float8"],
      ["awake_min", "float8"],
      ["avg_hr_bpm", "float8"],
      ["min_hr_bpm", "float8"],
      ["max_hr_bpm", "float8"],
      ["avg_spo2_pct", "float8"],
      ["min_spo2_pct", "float8"],
      ["max_spo2_pct", "float8"],
      ["sessions", "jsonb"],
      ["source", "text"],
    ],
    map: (r) => ({
      date: n(r.date),
      epoch_s: bigint(r.epoch_s),
      asleep_min: float(r.asleep_min),
      deep_min: float(r.deep_min),
      light_min: float(r.light_min),
      rem_min: float(r.rem_min),
      awake_min: float(r.awake_min),
      avg_hr_bpm: float(r.avg_hr_bpm),
      min_hr_bpm: float(r.min_hr_bpm),
      max_hr_bpm: float(r.max_hr_bpm),
      avg_spo2_pct: float(r.avg_spo2_pct),
      min_spo2_pct: float(r.min_spo2_pct),
      max_spo2_pct: float(r.max_spo2_pct),
      sessions: Array.isArray(r.sessions) ? r.sessions : [],
      source: "daily_report",
    }),
  },
  spo2: {
    table: "mifit_spo2",
    key: "epoch_s",
    cols: [
      ["epoch_s", "bigint"],
      ["spo2_pct", "float8"],
    ],
    map: (r) => ({
      epoch_s: bigint(r.epoch_s),
      spo2_pct: float(r.spo2_pct),
    }),
  },
  spo2_daily: {
    table: "mifit_spo2_daily",
    key: "date",
    cols: [
      ["date", "date"],
      ["epoch_s", "bigint"],
      ["avg_spo2_pct", "float8"],
      ["max_spo2_pct", "float8"],
      ["min_spo2_pct", "float8"],
    ],
    map: (r) => ({
      date: n(r.date),
      epoch_s: bigint(r.epoch_s),
      avg_spo2_pct: float(r.avg_spo2_pct),
      max_spo2_pct: float(r.max_spo2_pct),
      min_spo2_pct: float(r.min_spo2_pct),
    }),
  },
  steps: {
    table: "mifit_steps_daily",
    key: "date",
    cols: [
      ["date", "date"],
      ["epoch_s", "bigint"],
      ["steps", "int"],
      ["distance_m", "float8"],
      ["step_calories", "float8"],
    ],
    map: (r) => ({
      date: n(r.date),
      epoch_s: bigint(r.epoch_s),
      steps: int(r.steps),
      distance_m: float(r.distance_m),
      step_calories: float(r.step_calories),
    }),
  },
  stress_daily: {
    table: "mifit_stress_daily",
    key: "date",
    cols: [
      ["date", "date"],
      ["epoch_s", "bigint"],
      ["avg_stress_level", "float8"],
      ["max_stress_level", "float8"],
      ["min_stress_level", "float8"],
      ["relaxed_min", "float8"],
      ["mild_min", "float8"],
      ["moderate_min", "float8"],
      ["severe_min", "float8"],
    ],
    map: (r) => ({
      date: n(r.date),
      epoch_s: bigint(r.epoch_s),
      avg_stress_level: float(r.avg_stress_level),
      max_stress_level: float(r.max_stress_level),
      min_stress_level: float(r.min_stress_level),
      relaxed_min: float(r.relaxed_min),
      mild_min: float(r.mild_min),
      moderate_min: float(r.moderate_min),
      severe_min: float(r.severe_min),
    }),
  },
  weight: {
    table: "mifit_weight",
    key: "epoch_s",
    cols: [
      ["epoch_s", "bigint"],
      ["weight_kg", "float8"],
      ["bmi", "float8"],
    ],
    map: (r) => ({
      epoch_s: bigint(r.epoch_s),
      weight_kg: float(r.weight_kg),
      bmi: float(r.bmi),
    }),
  },
  workouts: {
    table: "mifit_workouts",
    key: "start_epoch_s",
    cols: [
      ["start_epoch_s", "bigint"],
      ["end_epoch_s", "bigint"],
      ["utc_offset_s", "int"],
      ["sport", "text"],
      ["source_sport_code", "int"],
      ["duration_s", "float8"],
      ["distance_m", "float8"],
      ["active_kcal", "float8"],
      ["total_kcal", "float8"],
      ["avg_hr_bpm", "float8"],
      ["max_hr_bpm", "float8"],
      ["steps", "float8"],
    ],
    map: (r) => ({
      start_epoch_s: bigint(r.start_epoch_s),
      end_epoch_s: bigint(r.end_epoch_s),
      utc_offset_s: int(r.utc_offset_s),
      sport: n(r.sport),
      source_sport_code: int(r.source_sport_code),
      duration_s: float(r.duration_s),
      distance_m: float(r.distance_m),
      active_kcal: float(r.active_kcal),
      total_kcal: float(r.total_kcal),
      avg_hr_bpm: float(r.avg_hr_bpm),
      max_hr_bpm: float(r.max_hr_bpm),
      steps: float(r.steps),
    }),
  },
};

const RAW_COLS = [
  ["key", "text"],
  ["time", "bigint"],
  ["sid", "text"],
  ["update_time", "bigint"],
  ["zone_name", "text"],
  ["zone_offset", "int"],
  ["value", "jsonb"],
];

const DAILY_COLS = [
  ["key", "text"],
  ["tag", "text"],
  ["time", "bigint"],
  ["value", "jsonb"],
  ["raw", "jsonb"],
];

function isAllZeroValue(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const nums = Object.entries(value).filter(
    ([k, v]) =>
      !k.toLowerCase().includes("time") &&
      !k.toLowerCase().endsWith("timestamp") &&
      typeof v === "number"
  );
  return nums.length > 0 && nums.every(([, v]) => v === 0);
}

function dedupeRows(rows, keyFn, preferLarger = false) {
  const map = new Map();
  for (const row of rows) {
    const k = keyFn(row);
    if (!preferLarger) {
      map.set(k, row);
      continue;
    }
    const prev = map.get(k);
    const size = JSON.stringify(row.value ?? "").length;
    const prevSize = prev ? JSON.stringify(prev.value ?? "").length : -1;
    if (!prev || size >= prevSize) map.set(k, row);
  }
  return [...map.values()];
}

function validatePayload(task, data) {
  if (!data || typeof data !== "object" || Array.isArray(data)) {
    throw new Error("暂存文件不是 JSON 对象");
  }
  if (task.kind === "domain") {
    if (!Array.isArray(data.records)) throw new Error("域结果缺少 records 数组");
    return;
  }
  if (!Array.isArray(data.raw)) throw new Error("结果缺少 raw 数组");
}

function prepareRows(task, data) {
  if (task.kind === "domain") {
    if (task.domain === "workout_detail") {
      const rows = dedupeRows(
        (data.records || [])
          .map((r) => {
            const w = r && typeof r.workout === "object" && r.workout ? r.workout : {};
            return {
              start_epoch_s: bigint(w.start_epoch_s),
              end_epoch_s: bigint(w.end_epoch_s),
              sport: n(w.sport),
              data: r,
            };
          })
          .filter((r) => r.start_epoch_s !== null),
        (r) => String(r.start_epoch_s)
      );
      return {
        profile: false,
        rows,
        table: "mifit_workout_detail",
        keyColumns: ["start_epoch_s"],
        cols: [
          ["start_epoch_s", "bigint"],
          ["end_epoch_s", "bigint"],
          ["sport", "text"],
          ["data", "jsonb"],
        ],
      };
    }
    const spec = COLUMNS[task.domain];
    if (!spec) throw new Error(`没有字段映射: ${task.domain}`);
    const rows = dedupeRows(
      (data.records || []).map(spec.map).filter((r) => r[spec.key] !== null),
      (r) => String(r[spec.key])
    );
    return { profile: false, rows, table: spec.table, keyColumns: [spec.key], cols: spec.cols };
  }
  if (task.kind === "raw") {
    const rows = [];
    for (const r of data.raw || []) {
      if (!r || typeof r !== "object") continue;
      const ts = Number(r.time);
      if (!Number.isFinite(ts)) continue;
      const key = typeof r.key === "string" && r.key ? r.key : task.rawKey;
      if (isAllZeroValue(r.value)) continue;
      rows.push({
        key,
        time: Math.round(ts),
        sid: n(r.sid),
        update_time: bigint(r.update_time),
        zone_name: n(r.zone_name),
        zone_offset: int(r.zone_offset),
        value: r.value === undefined ? null : r.value,
      });
    }
    return {
      profile: false,
      rows: dedupeRows(rows, (r) => `${r.key}\u0000${r.time}`, true),
      table: "mifit_raw",
      keyColumns: ["key", "time"],
      cols: RAW_COLS,
    };
  }
  if (task.kind === "daily") {
    const rows = [];
    for (const r of data.raw || []) {
      if (!r || typeof r !== "object") continue;
      const ts = Number(r.time);
      if (!Number.isFinite(ts)) continue;
      rows.push({
        key: typeof r.key === "string" && r.key ? r.key : task.dailyKey,
        tag: typeof r.tag === "string" && r.tag ? r.tag : task.dailyTag,
        time: Math.round(ts),
        value: r.value === undefined ? null : r.value,
        raw: r,
      });
    }
    return {
      profile: false,
      rows: dedupeRows(rows, (r) => `${r.key}\u0000${r.tag}\u0000${r.time}`),
      table: "mifit_daily_report",
      keyColumns: ["key", "tag", "time"],
      cols: DAILY_COLS,
    };
  }
  if (task.kind === "profile") {
    return {
      profile: true,
      rows: [
        {
          records: Array.isArray(data.records) ? data.records : [],
          raw: Array.isArray(data.raw) ? data.raw : [],
        },
      ],
      table: "mifit_profile",
      keyColumns: ["id"],
      cols: [
        ["records", "jsonb"],
        ["raw", "jsonb"],
      ],
    };
  }
  throw new Error(`未知任务类型: ${task.kind}`);
}

function buildApplySql(task, prepared) {
  const { rows, table, cols, keyColumns, profile } = prepared;
  let changedSql;
  if (profile) {
    changedSql = `INSERT INTO mifit_profile (id, fetched_at, records, raw)
      SELECT true, now(), records, raw
      FROM jsonb_to_recordset($1::jsonb) AS x(records jsonb, raw jsonb)
      ON CONFLICT (id) DO UPDATE SET
        fetched_at = now(), records = EXCLUDED.records, raw = EXCLUDED.raw
      WHERE mifit_profile.records IS DISTINCT FROM EXCLUDED.records
         OR mifit_profile.raw IS DISTINCT FROM EXCLUDED.raw
      RETURNING 1`;
  } else {
    const names = cols.map((c) => c[0]);
    const typeList = cols.map((c) => `${c[0]} ${c[1]}`).join(", ");
    const updateCols = cols.filter((c) => !keyColumns.includes(c[0]));
    const updates = updateCols.map((c) => `${c[0]} = EXCLUDED.${c[0]}`).join(", ");
    const diff = updateCols
      .map((c) => `${table}.${c[0]} IS DISTINCT FROM EXCLUDED.${c[0]}`)
      .join(" OR ");
    changedSql = `INSERT INTO ${table} (${names.join(", ")})
      SELECT ${names.join(", ")}
      FROM jsonb_to_recordset($1::jsonb) AS x(${typeList})
      ON CONFLICT (${keyColumns.join(", ")}) DO UPDATE SET ${updates}
      WHERE ${diff}
      RETURNING 1`;
  }

  return `WITH changed AS (
      ${changedSql}
    ),
    w AS (
      INSERT INTO mifit_sync_window
        (key, window_from, window_to, state, run_id, row_count, changed_count, digest, fetched_at, duration_ms, error)
      VALUES ($2, $5::date, $6::date, 'clean', $7, $8, (SELECT count(*) FROM changed), $9, now(), $10, NULL)
      ON CONFLICT (key, window_from, window_to) DO UPDATE SET
        state = 'clean',
        run_id = EXCLUDED.run_id,
        row_count = EXCLUDED.row_count,
        changed_count = EXCLUDED.changed_count,
        digest = EXCLUDED.digest,
        fetched_at = now(),
        duration_ms = EXCLUDED.duration_ms,
        error = NULL
      RETURNING 1
    ),
    l AS (
      INSERT INTO mifit_sync_task_log
        (run_id, key, kind, critical, window_from, window_to, status, rows_processed, rows_changed, duration_ms)
      VALUES ($7, $2, $3, $4, $5::date, $6::date, 'success', $8, (SELECT count(*) FROM changed), $10)
      RETURNING 1
    ),
    s AS (
      INSERT INTO mifit_sync_key_state
        (key, last_attempt_at, last_success_at, last_status, last_error, last_rows, last_changed, consecutive_failures, updated_at)
      VALUES ($2, now(), now(), 'success', NULL, $8, (SELECT count(*) FROM changed), 0, now())
      ON CONFLICT (key) DO UPDATE SET
        last_attempt_at = now(),
        last_success_at = now(),
        last_status = 'success',
        last_error = NULL,
        last_rows = EXCLUDED.last_rows,
        last_changed = EXCLUDED.last_changed,
        consecutive_failures = 0,
        updated_at = now()
      RETURNING 1
    )
    SELECT (SELECT count(*)::int FROM changed) AS changed,
           (SELECT count(*)::int FROM w) AS windows,
           (SELECT count(*)::int FROM l) AS logs,
           (SELECT count(*)::int FROM s) AS states`;
}

function buildFailureSql() {
  return `WITH w AS (
      INSERT INTO mifit_sync_window
        (key, window_from, window_to, state, run_id, row_count, changed_count, digest, fetched_at, duration_ms, error)
      VALUES ($1, $4::date, $5::date, 'failed', $6, 0, 0, NULL, now(), $7, $8)
      ON CONFLICT (key, window_from, window_to) DO UPDATE SET
        state = 'failed',
        run_id = EXCLUDED.run_id,
        row_count = 0,
        changed_count = 0,
        fetched_at = now(),
        duration_ms = EXCLUDED.duration_ms,
        error = EXCLUDED.error
      WHERE mifit_sync_window.state <> 'clean'
      RETURNING 1
    ),
    l AS (
      INSERT INTO mifit_sync_task_log
        (run_id, key, kind, critical, window_from, window_to, status, rows_processed, rows_changed, duration_ms, error)
      VALUES ($6, $1, $2, $3, $4::date, $5::date, 'failed', 0, 0, $7, $8)
      RETURNING 1
    ),
    s AS (
      INSERT INTO mifit_sync_key_state
        (key, last_attempt_at, last_success_at, last_status, last_error, last_rows, last_changed, consecutive_failures, updated_at)
      VALUES ($1, now(), NULL, 'failed', $8, 0, 0, 1, now())
      ON CONFLICT (key) DO UPDATE SET
        last_attempt_at = now(),
        last_status = 'failed',
        last_error = EXCLUDED.last_error,
        last_rows = 0,
        last_changed = 0,
        consecutive_failures = mifit_sync_key_state.consecutive_failures + 1,
        updated_at = now()
      RETURNING 1
    )
    SELECT (SELECT count(*)::int FROM w) AS windows,
           (SELECT count(*)::int FROM l) AS logs,
           (SELECT count(*)::int FROM s) AS states`;
}

function loadConfig() {
  const env = loadEnv();
  const today = shanghaiDate(0);
  const databaseUrl = process.env.DATABASE_URL || env.DATABASE_URL;
  const pythonBin =
    process.env.MIFIT_PYTHON ||
    env.MIFIT_PYTHON ||
    "/home/ubuntu/mifit-venv/bin/python";
  const days = Number(argValue("--days") || process.env.MIFIT_DAYS || env.MIFIT_DAYS || 10);
  let explicitTo = argValue("--to");
  let explicitFrom = argValue("--from");
  if (explicitFrom && !explicitTo) explicitTo = today;
  if (!explicitFrom && explicitTo) explicitFrom = addDays(explicitTo, -(Math.max(1, days) - 1));
  if ((explicitFrom && !/^\d{4}-\d{2}-\d{2}$/.test(explicitFrom)) ||
      (explicitTo && !/^\d{4}-\d{2}-\d{2}$/.test(explicitTo))) {
    throw new Error(`日期格式错误: ${explicitFrom} ~ ${explicitTo}`);
  }
  const onlyRaw = argValue("--only");
  const only = onlyRaw
    ? onlyRaw.split(",").map((s) => s.trim()).filter(Boolean)
    : null;
  if ((process.env.NEON_DIRECT || env.NEON_DIRECT) === "1") process.env.NEON_DIRECT = "1";
  return {
    databaseUrl,
    pythonBin,
    today,
    days,
    explicitFrom,
    explicitTo,
    audit: AUDIT,
    epoch: env.MIFIT_EPOCH || DEFAULT_EPOCH,
    chunkDays: Math.max(1, Number(argValue("--chunk-days") || env.MIFIT_CHUNK_DAYS || 14)),
    auditDays: Math.max(1, Number(env.MIFIT_AUDIT_DAYS || 35)),
    tailDays: Math.max(1, days),
    delay: Number(process.env.MIFIT_DELAY || env.MIFIT_DELAY || 0.2),
    requestTimeout: Number(process.env.MIFIT_REQUEST_TIMEOUT || env.MIFIT_REQUEST_TIMEOUT || 15),
    retries: Math.max(1, Number(process.env.MIFIT_RETRIES || env.MIFIT_RETRIES || 2)),
    concurrency: Math.max(
      1,
      Number(argValue("--concurrency") || process.env.MIFIT_CONCURRENCY || env.MIFIT_CONCURRENCY || 3)
    ),
    timeoutCritical: Number(env.MIFIT_TIMEOUT_CRITICAL_MS || 90000),
    timeoutOptional: Number(env.MIFIT_TIMEOUT_OPTIONAL_MS || 22000),
    optionalCooldownMs: Number(env.MIFIT_OPTIONAL_COOLDOWN_HOURS || 72) * 3600 * 1000,
    archiveKeepDays: Number(env.MIFIT_ARCHIVE_KEEP_DAYS || 14),
    only,
  };
}

function selectTasks(cfg) {
  let tasks = TASKS.slice();
  if (cfg.only) {
    tasks = tasks.filter((t) =>
      cfg.only.some((o) => t.key === o || t.key.startsWith(o) || (o === "core" && t.critical))
    );
  }
  return tasks.sort((a, b) => a.priority - b.priority || a.key.localeCompare(b.key));
}

function splitRange(from, to, chunkDays) {
  const windows = [];
  let cur = from;
  let guard = 0;
  while (cur <= to && guard++ < 10000) {
    let end = addDays(cur, chunkDays - 1);
    if (end > to) end = to;
    windows.push({ from: cur, to: end });
    cur = addDays(end, 1);
  }
  return windows;
}

function planTasks(tasks, coverage, cfg) {
  const { today, epoch, tailDays, auditDays, chunkDays, explicitFrom, explicitTo, audit } = cfg;
  const plan = [];
  for (const task of tasks) {
    let windows = [];
    if (task.kind === "profile") {
      const from = explicitFrom || today;
      const to = explicitTo || today;
      windows = [{ from, to }];
    } else if (explicitFrom) {
      windows = splitRange(explicitFrom, explicitTo, chunkDays);
    } else if (audit) {
      const start = epoch < addDays(today, -(auditDays - 1)) ? addDays(today, -(auditDays - 1)) : epoch;
      windows = splitRange(start, today, chunkDays);
    } else {
      const covered = coverage.daysByKey.get(task.key) || new Set();
      const needed = new Set();
      for (let i = 0; i < tailDays; i++) {
        const d = addDays(today, -i);
        if (d >= epoch) needed.add(d);
      }
      for (let d = epoch; d <= today; d = addDays(d, 1)) {
        if (!covered.has(d)) needed.add(d);
      }
      const sorted = [...needed].sort();
      let rangeStart = null;
      let prev = null;
      for (const d of sorted) {
        if (rangeStart === null) {
          rangeStart = d;
          prev = d;
          continue;
        }
        if (addDays(prev, 1) !== d) {
          for (const w of splitRange(rangeStart, prev, chunkDays)) {
            windows.push(w);
          }
          rangeStart = d;
        }
        prev = d;
      }
      if (rangeStart !== null) {
        for (const w of splitRange(rangeStart, prev, chunkDays)) windows.push(w);
      }
    }
    for (const w of windows) {
      plan.push({
        task,
        from: w.from,
        to: w.to,
        priorRowCount: coverage.priorCounts.get(`${task.key}|${w.from}|${w.to}`) ?? null,
        timeoutMs: task.critical ? cfg.timeoutCritical : cfg.timeoutOptional,
      });
    }
  }
  return plan;
}

async function ensureSchema(sql) {
  const has = (
    await withRetry(
      () =>
        sql.query(
          "SELECT to_regclass('public.mifit_sync_key_state') IS NOT NULL AS ok",
          []
        ),
      "检查表结构"
    )
  )[0].ok;
  if (!has) {
    for (const stmt of SCHEMA) {
      await withRetry(() => sql.query(stmt, []), "建表", 4);
    }
  }
  await withRetry(
    () =>
      sql.query(
        "ALTER TABLE mifit_sleep ADD COLUMN IF NOT EXISTS source text NOT NULL DEFAULT 'daily_report'",
        []
      ),
    "迁移 mifit_sleep.source",
    4
  );
}

function deriveSleepRecords(rawRows) {
  const stageMap = { 2: "deep", 3: "light", 4: "rem", 5: "awake" };
  const offsetDefault = 28800;
  const sessionsByDate = new Map();
  const dedupe = new Map();
  for (const r of rawRows) {
    let v = r.value;
    if (typeof v === "string") {
      try {
        v = JSON.parse(v);
      } catch {
        continue;
      }
    }
    if (!v || typeof v !== "object" || Array.isArray(v)) continue;
    const wake = Number(v.wake_up_time ?? r.time);
    const bed = Number(v.bedtime ?? 0);
    const duration = Number(v.duration ?? 0);
    if (!Number.isFinite(wake) || !Number.isFinite(bed) || bed <= 0 || duration <= 0) continue;
    const offsetS = Number.isFinite(Number(v.timezone)) && Number(v.timezone) > 0
      ? Number(v.timezone) * 900
      : offsetDefault;
    const date = new Date((wake + offsetS) * 1000).toISOString().slice(0, 10);
    const dkey = `${date}|${bed}`;
    const prev = dedupe.get(dkey);
    if (!prev || wake > prev.wake || (wake === prev.wake && duration > prev.duration)) {
      dedupe.set(dkey, { date, bed, wake, duration, v, offsetS });
    }
  }
  for (const s of dedupe.values()) {
    const v = s.v;
    const deep = Number(v.sleep_deep_duration ?? 0) || 0;
    const light = Number(v.sleep_light_duration ?? 0) || 0;
    const rem = Number(v.sleep_rem_duration ?? 0) || 0;
    const awake = Number(v.sleep_awake_duration ?? 0) || 0;
    const avgHr = Number(v.avg_hr);
    const minHr = Number(v.min_hr);
    const maxHr = Number(v.max_hr);
    const avgSpo2 = Number(v.avg_spo2);
    const stages = Array.isArray(v.items)
      ? v.items
          .filter((it) => it && Number.isFinite(Number(it.start_time)) && Number.isFinite(Number(it.end_time)))
          .map((it) => ({
            start_epoch_s: Math.round(Number(it.start_time)),
            end_epoch_s: Math.round(Number(it.end_time)),
            stage: stageMap[Number(it.state)] || "unknown",
          }))
      : [];
    const session = {
      start_epoch_s: Math.round(s.bed),
      end_epoch_s: Math.round(s.wake),
      utc_offset_s: s.offsetS,
      asleep_min: s.duration,
      deep_min: deep,
      light_min: light,
      rem_min: rem,
      awake_min: awake,
      avg_hr_bpm: avgHr > 0 ? avgHr : null,
      min_hr_bpm: minHr > 0 ? minHr : null,
      max_hr_bpm: maxHr > 0 ? maxHr : null,
      avg_spo2_pct: avgSpo2 > 0 ? avgSpo2 : null,
      stages,
    };
    if (!sessionsByDate.has(s.date)) sessionsByDate.set(s.date, []);
    sessionsByDate.get(s.date).push(session);
  }
  const records = [];
  for (const [date, sessions] of [...sessionsByDate.entries()].sort((a, b) => a[0].localeCompare(b[0]))) {
    sessions.sort((a, b) => a.start_epoch_s - b.start_epoch_s);
    const sum = (field) => sessions.reduce((acc, s) => acc + Number(s[field] || 0), 0);
    const asleep = sum("asleep_min");
    if (asleep <= 0) continue;
    const hrSessions = sessions.filter((s) => s.avg_hr_bpm !== null && s.asleep_min > 0);
    const hrWeight = hrSessions.reduce((acc, s) => acc + s.asleep_min, 0);
    const avgHr = hrWeight > 0
      ? hrSessions.reduce((acc, s) => acc + s.avg_hr_bpm * s.asleep_min, 0) / hrWeight
      : null;
    const mins = sessions.map((s) => s.min_hr_bpm).filter((x) => x !== null);
    const maxs = sessions.map((s) => s.max_hr_bpm).filter((x) => x !== null);
    const spo2s = sessions.map((s) => s.avg_spo2_pct).filter((x) => x !== null);
    const epochS = Math.floor(new Date(`${date}T00:00:00+08:00`).getTime() / 1000);
    records.push({
      date,
      epoch_s: epochS,
      asleep_min: asleep,
      deep_min: sum("deep_min"),
      light_min: sum("light_min"),
      rem_min: sum("rem_min"),
      awake_min: sum("awake_min"),
      avg_hr_bpm: avgHr,
      min_hr_bpm: mins.length ? Math.min(...mins) : null,
      max_hr_bpm: maxs.length ? Math.max(...maxs) : null,
      avg_spo2_pct: spo2s.length ? spo2s.reduce((a, b) => a + b, 0) / spo2s.length : null,
      min_spo2_pct: null,
      max_spo2_pct: null,
      sessions,
    });
  }
  return records;
}

async function reconcileSleepFromRaw(sql) {
  const rawRows = await withRetry(
    () =>
      sql.query(
        `SELECT time, value FROM mifit_raw WHERE key = 'sleep' ORDER BY time`,
        []
      ),
    "读取原始睡眠用于派生"
  );
  const records = deriveSleepRecords(rawRows);
  if (records.length === 0) return { n: 0, dates: [] };
  const query = `WITH changed AS (
      INSERT INTO mifit_sleep
        (date, epoch_s, asleep_min, deep_min, light_min, rem_min, awake_min,
         avg_hr_bpm, min_hr_bpm, max_hr_bpm, avg_spo2_pct, min_spo2_pct, max_spo2_pct, sessions, source)
      SELECT date, epoch_s, asleep_min, deep_min, light_min, rem_min, awake_min,
             avg_hr_bpm, min_hr_bpm, max_hr_bpm, avg_spo2_pct, min_spo2_pct, max_spo2_pct, sessions, 'derived_raw'
      FROM jsonb_to_recordset($1::jsonb) AS x(
        date date, epoch_s bigint, asleep_min float8, deep_min float8, light_min float8,
        rem_min float8, awake_min float8, avg_hr_bpm float8, min_hr_bpm float8, max_hr_bpm float8,
        avg_spo2_pct float8, min_spo2_pct float8, max_spo2_pct float8, sessions jsonb
      )
      ON CONFLICT (date) DO UPDATE SET
        epoch_s = EXCLUDED.epoch_s,
        asleep_min = EXCLUDED.asleep_min,
        deep_min = EXCLUDED.deep_min,
        light_min = EXCLUDED.light_min,
        rem_min = EXCLUDED.rem_min,
        awake_min = EXCLUDED.awake_min,
        avg_hr_bpm = EXCLUDED.avg_hr_bpm,
        min_hr_bpm = EXCLUDED.min_hr_bpm,
        max_hr_bpm = EXCLUDED.max_hr_bpm,
        avg_spo2_pct = EXCLUDED.avg_spo2_pct,
        min_spo2_pct = EXCLUDED.min_spo2_pct,
        max_spo2_pct = EXCLUDED.max_spo2_pct,
        sessions = EXCLUDED.sessions,
        source = 'derived_raw'
      WHERE mifit_sleep.source = 'derived_raw'
      RETURNING date::text AS date
    )
    SELECT coalesce(array_agg(date ORDER BY date), ARRAY[]::text[]) AS dates,
           count(*)::int AS n
    FROM changed`;
  const resp = await withRetry(
    () => sql.query(query, [JSON.stringify(records)]),
    "派生补齐 mifit_sleep",
    6
  );
  const dates = Array.isArray(resp?.[0]?.dates)
    ? resp[0].dates
    : resp?.[0]?.dates
      ? String(resp[0].dates).replace(/^\{|\}$/g, "").split(",").filter(Boolean)
      : [];
  return { n: records.length, changed: Number(resp?.[0]?.n ?? 0), dates };
}

async function upsertRegistry(sql) {
  const rows = TASKS.map((t) => ({ key: t.key, kind: t.kind, critical: t.critical }));
  await withRetry(
    () =>
      sql.query(
        `INSERT INTO mifit_sync_key (key, kind, critical, updated_at)
         SELECT key, kind, critical, now()
         FROM jsonb_to_recordset($1::jsonb) AS x(key text, kind text, critical boolean)
         ON CONFLICT (key) DO UPDATE SET
           kind = EXCLUDED.kind, critical = EXCLUDED.critical, updated_at = now()`,
        [JSON.stringify(rows)]
      ),
    "写入同步 key 注册表"
  );
}

async function loadCoverage(sql) {
  const rows = await withRetry(
    () =>
      sql.query(
        `SELECT key, window_from::text AS f, window_to::text AS t, row_count
         FROM mifit_sync_window WHERE state = 'clean'`,
        []
      ),
    "读取覆盖账本"
  );
  const daysByKey = new Map();
  const priorCounts = new Map();
  for (const row of rows) {
    if (!daysByKey.has(row.key)) daysByKey.set(row.key, new Set());
    const set = daysByKey.get(row.key);
    for (const d of dayList(row.f, row.t)) set.add(d);
    priorCounts.set(`${row.key}|${row.f}|${row.t}`, Number(row.row_count || 0));
  }
  const stateRows = await withRetry(
    () =>
      sql.query(
        `SELECT key, consecutive_failures, last_attempt_at
         FROM mifit_sync_key_state WHERE last_status = 'failed'`,
        []
      ),
    "读取熔断状态"
  );
  const keyStates = new Map();
  for (const row of stateRows) {
    const ts = row.last_attempt_at;
    const attemptMs = ts instanceof Date ? ts.getTime() : ts ? Date.parse(String(ts)) : 0;
    keyStates.set(row.key, {
      consecutiveFailures: Number(row.consecutive_failures || 0),
      lastAttemptAt: Number.isFinite(attemptMs) ? attemptMs : 0,
    });
  }
  return { daysByKey, priorCounts, windowCount: rows.length, keyStates };
}

function fetchTask(cfg, item, outFile) {
  return new Promise((resolve, reject) => {
    fs.mkdirSync(path.dirname(outFile), { recursive: true });
    const task = item.task;
    const retries = task.critical ? cfg.retries : 1;
    const reqTimeout = task.critical ? cfg.requestTimeout : Math.min(cfg.requestTimeout, 12);
    const child = spawn(
      cfg.pythonBin,
      [
        "-u",
        path.join(__dirname, "export.py"),
        "--task",
        task.key,
        "--from",
        item.from,
        "--to",
        item.to,
        "--out",
        outFile,
        "--delay",
        String(cfg.delay),
        "--request-timeout",
        String(reqTimeout),
        "--retries",
        String(retries),
      ],
      { env: { ...process.env }, stdio: ["ignore", "pipe", "pipe"] }
    );
    let stdout = "";
    let stderr = "";
    let settled = false;
    let timedOut = false;
    const append = (prev, chunk) => (prev + chunk.toString()).slice(-200000);
    const timer = setTimeout(() => {
      timedOut = true;
      try {
        child.kill("SIGKILL");
      } catch {
        /* 忽略 */
      }
    }, item.timeoutMs);
    child.stdout.on("data", (d) => {
      stdout = append(stdout, d);
    });
    child.stderr.on("data", (d) => {
      stderr = append(stderr, d);
    });
    child.on("error", (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(new Error(`${task.key} 启动失败: ${redactError(err)}`));
    });
    child.on("close", (code) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      for (const line of `${stderr}\n${stdout}`.trim().split(/\r?\n/)) {
        if (line.trim()) log(line.trim(), false);
      }
      if (timedOut) {
        reject(new Error(`任务超时 ${item.timeoutMs}ms 已终止`));
        return;
      }
      if (code !== 0) {
        const msg = (stderr || stdout || "").trim().split(/\r?\n/).filter(Boolean).slice(-2).join(" | ");
        reject(new Error(redactError(msg) || `退出码 ${code}`));
        return;
      }
      if (!fs.existsSync(outFile)) {
        reject(new Error("任务未写出暂存文件"));
        return;
      }
      resolve();
    });
  });
}

async function recordFailure(sql, task, item, runId, durationMs, errMsg) {
  const params = [task.key, task.kind, task.critical, item.from, item.to, runId, durationMs, errMsg];
  await withRetry(() => sql.query(buildFailureSql(), params), `记录失败 ${task.key}`, 5);
}

async function executeItem(ctx, item, runDir) {
  const { sql, cfg, runId, priorCounts, failedOptionalKeys, keyStates } = ctx;
  const task = item.task;
  const started = Date.now();
  const keyState = keyStates.get(task.key);
  const coolingDown =
    !task.critical &&
    keyState &&
    keyState.consecutiveFailures >= 3 &&
    keyState.lastAttemptAt > 0 &&
    Date.now() - keyState.lastAttemptAt < cfg.optionalCooldownMs;
  if (!task.critical && (failedOptionalKeys.has(task.key) || coolingDown)) {
    const result = {
      key: task.key,
      kind: task.kind,
      critical: false,
      window_from: item.from,
      window_to: item.to,
      status: "skipped",
      rows_processed: 0,
      rows_changed: 0,
      duration_ms: 0,
      error: coolingDown
        ? `可选 key 连续失败 ${keyState.consecutiveFailures} 次，熔断冷却中`
        : "同一 key 本轮前序窗口已失败，跳过剩余窗口",
    };
    log(`[${task.key}] ${item.from}..${item.to} 跳过: ${result.error}`);
    return result;
  }
  const outRel = path.join("tasks", `${task.slug}__${item.from}__${item.to}.json`);
  const outFile = path.join(runDir, outRel);
  try {
    await fetchTask(cfg, item, outFile);
    const text = fs.readFileSync(outFile, "utf8");
    const digest = crypto.createHash("sha256").update(text).digest("hex");
    let data;
    try {
      data = JSON.parse(text);
    } catch {
      throw new Error("暂存文件 JSON 解析失败");
    }
    validatePayload(task, data);
    const prepared = prepareRows(task, data);
    const prior = priorCounts.get(`${task.key}|${item.from}|${item.to}`);
    if (prior > 0 && prepared.rows.length === 0) {
      throw new Error(`异常空结果: 同一窗口上次 ${prior} 行，本次 0 行`);
    }
    const durationMs = Date.now() - started;
    const applySql = buildApplySql(task, prepared);
    const params = [
      JSON.stringify(prepared.rows),
      task.key,
      task.kind,
      task.critical,
      item.from,
      item.to,
      runId,
      prepared.rows.length,
      digest,
      durationMs,
    ];
    const resp = await withRetry(
      () => sql.query(applySql, params),
      `提交 ${task.key} ${item.from}..${item.to}`,
      6
    );
    const changed = Number(resp?.[0]?.changed ?? 0);
    log(
      `[${task.key}] ${item.from}..${item.to} 成功 行=${prepared.rows.length} 变化=${changed} 耗时=${(durationMs / 1000).toFixed(1)}s`
    );
    return {
      key: task.key,
      kind: task.kind,
      critical: task.critical,
      window_from: item.from,
      window_to: item.to,
      status: "success",
      rows_processed: prepared.rows.length,
      rows_changed: changed,
      duration_ms: durationMs,
      digest,
      file: outRel.replace(/\\/g, "/"),
    };
  } catch (err) {
    const durationMs = Date.now() - started;
    const errMsg = redactError(err);
    if (!task.critical) failedOptionalKeys.add(task.key);
    try {
      await recordFailure(sql, task, item, runId, durationMs, errMsg);
    } catch (recordErr) {
      log(`记录失败状态出错 ${task.key}: ${redactError(recordErr)}`, true);
    }
    log(
      `[${task.key}] ${item.from}..${item.to} 失败 耗时=${(durationMs / 1000).toFixed(1)}s: ${errMsg}`,
      task.critical
    );
    return {
      key: task.key,
      kind: task.kind,
      critical: task.critical,
      window_from: item.from,
      window_to: item.to,
      status: "failed",
      rows_processed: 0,
      rows_changed: 0,
      duration_ms: durationMs,
      error: errMsg,
      file: null,
    };
  }
}

function cleanupOldRuns(keepDays, currentRunId) {
  let entries = [];
  try {
    entries = fs.readdirSync(RUNS_DIR, { withFileTypes: true });
  } catch {
    return;
  }
  const cutoff = Date.now() - Math.max(1, keepDays) * 86400 * 1000;
  for (const ent of entries) {
    if (!ent.isDirectory() || ent.name === currentRunId) continue;
    const p = path.join(RUNS_DIR, ent.name);
    try {
      const st = fs.statSync(p);
      if (st.mtimeMs < cutoff) fs.rmSync(p, { recursive: true, force: true });
    } catch {
      /* 清理失败不影响主流程 */
    }
  }
}

async function verify(sql) {
  const tables = [
    ...Object.values(COLUMNS).map((s) => s.table),
    "mifit_workout_detail",
    "mifit_profile",
    "mifit_raw",
    "mifit_daily_report",
  ];
  const countsSql = tables
    .map((t) => `SELECT '${t}' AS t, count(*)::int AS n FROM ${t}`)
    .join(" UNION ALL ");
  const counts = await withRetry(() => sql.query(countsSql, []), "统计各表行数");
  for (const r of counts) log(`${r.t}: ${r.n} 行`);
  const state = (
    await withRetry(
      () =>
        sql.query(
          `SELECT last_status, last_sync_at,
                  to_char(last_from, 'YYYY-MM-DD') AS last_from,
                  to_char(last_to, 'YYYY-MM-DD') AS last_to,
                  rows_upserted, last_error
           FROM mifit_sync_state WHERE id = true`,
          []
        ),
      "读取状态"
    )
  )[0];
  log(
    `同步状态: ${state?.last_status ?? "无"} ${state?.last_sync_at ?? ""} 范围 ${state?.last_from ?? "-"}..${state?.last_to ?? "-"} 变化 ${state?.rows_upserted ?? 0} 行`
  );
  if (state?.last_error) log(`最近错误: ${String(state.last_error).slice(0, 300)}`);

  const cfg = loadConfig();
  const today = cfg.today;
  const checkEnd = addDays(today, -1);
  const windows = await withRetry(
    () =>
      sql.query(
        `SELECT key, window_from::text AS f, window_to::text AS t, row_count
         FROM mifit_sync_window WHERE state = 'clean'`,
        []
      ),
    "读取覆盖账本"
  );
  const coverage = new Map();
  for (const w of windows) {
    if (!coverage.has(w.key)) coverage.set(w.key, new Set());
    const set = coverage.get(w.key);
    for (const d of dayList(w.f, w.t)) set.add(d);
  }
  let total = 0;
  let complete = 0;
  const criticalMissing = [];
  const optionalMissing = [];
  for (const task of TASKS) {
    if (task.kind === "profile") continue;
    total++;
    const set = coverage.get(task.key) || new Set();
    let missing = 0;
    for (let d = cfg.epoch; d <= checkEnd; d = addDays(d, 1)) {
      if (!set.has(d)) missing++;
    }
    if (missing === 0) complete++;
    else if (task.critical) criticalMissing.push(`${task.key}:${missing}天`);
    else optionalMissing.push(`${task.key}:${missing}天`);
  }
  log(`基线覆盖: 完整 ${complete}/${total} 个 key，关键缺口 ${criticalMissing.length} 个，可选缺口 ${optionalMissing.length} 个`);
  if (criticalMissing.length) log(`关键 key 覆盖缺口: ${criticalMissing.slice(0, 30).join(", ")}`, true);
  else log("关键 key 覆盖完整");

  const failedStates = await withRetry(
    () =>
      sql.query(
        `SELECT key, last_status, consecutive_failures, left(coalesce(last_error, ''), 160) AS err
         FROM mifit_sync_key_state
         WHERE last_status IS DISTINCT FROM 'success'
         ORDER BY consecutive_failures DESC, key LIMIT 30`,
        []
      ),
    "读取 key 状态"
  );
  if (failedStates.length) {
    log(`最近未成功的 key ${failedStates.length} 个:`);
    for (const r of failedStates) {
      log(`  ${r.key} [${r.last_status}] 连续失败 ${r.consecutive_failures}: ${r.err}`);
    }
  } else {
    log("所有 key 最近状态均为 success");
  }
  const recentFailures = await withRetry(
    () =>
      sql.query(
        `SELECT run_id, key, window_from::text AS f, window_to::text AS t,
                left(coalesce(error, ''), 200) AS err, created_at
         FROM mifit_sync_task_log
         WHERE status = 'failed'
         ORDER BY id DESC LIMIT 12`,
        []
      ),
    "读取失败日志"
  );
  if (recentFailures.length) {
    log(`最近失败任务 ${recentFailures.length} 条:`);
    for (const r of recentFailures) {
      log(`  ${r.key} ${r.f}..${r.t} ${String(r.created_at)}: ${r.err}`);
    }
  }
  const sleepLatest = await withRetry(
    () =>
      sql.query(
        `SELECT date::text AS date, asleep_min, deep_min, rem_min, awake_min
         FROM mifit_sleep ORDER BY date DESC LIMIT 3`,
        []
      ),
    "读取最近睡眠"
  );
  if (sleepLatest.length) {
    log("最近结构化睡眠:");
    for (const r of sleepLatest) {
      log(
        `  ${r.date} 睡眠${Math.round(Number(r.asleep_min || 0))}分 深睡${Math.round(Number(r.deep_min || 0))}分 REM${Math.round(Number(r.rem_min || 0))}分 清醒${Math.round(Number(r.awake_min || 0))}分`
      );
    }
  }
  const rawSleep = await withRetry(
    () =>
      sql.query(
        `SELECT to_char(max(to_timestamp(time)) AT TIME ZONE 'Asia/Shanghai', 'YYYY-MM-DD HH24:MI') AS latest,
                count(*)::int AS n
         FROM mifit_raw WHERE key = 'sleep'`,
        []
      ),
    "读取原始睡眠"
  );
  if (rawSleep[0]) {
    log(`原始睡眠最新: ${rawSleep[0].latest ?? "-"}，共 ${rawSleep[0].n} 行`);
  }
}

async function main() {
  if (HELP) {
    console.log(
      [
        "用法: node sync.mjs [选项]",
        "  --verify                 查看行数、覆盖缺口和最近失败",
        "  --plan                   只输出计划任务",
        "  --audit                  强制重拉最近审计窗口",
        "  --from/--to YYYY-MM-DD   显式范围回填",
        "  --days N                 尾部回看天数，默认 10",
        "  --only key1,key2         只跑指定 key 或前缀，也可用 core",
        "  --chunk-days N           每个任务窗口最大天数，默认 14",
        "  --concurrency N          并发任务数，默认 3",
        "  --quiet                  只在失败和汇总时输出到控制台",
      ].join("\n")
    );
    return;
  }
  rotateLog();
  const started = Date.now();
  const cfg = loadConfig();
  if (!cfg.databaseUrl) throw new Error("缺少 DATABASE_URL");
  if (!fs.existsSync(cfg.pythonBin)) throw new Error(`找不到 python: ${cfg.pythonBin}`);
  if (!fs.existsSync(path.join(__dirname, "export.py"))) throw new Error("缺少 export.py");
  const sql = createClient(cfg.databaseUrl);

  if (VERIFY) {
    await ensureSchema(sql);
    await verify(sql);
    return;
  }

  if (!acquireLock()) {
    log("已有同步进程在运行，本次跳过", true);
    return;
  }
  try {
    await ensureSchema(sql);
    await upsertRegistry(sql);
    const coverage = await loadCoverage(sql);
    const tasks = selectTasks(cfg);
    const plan = planTasks(tasks, coverage, cfg);
    const keyCount = new Set(plan.map((p) => p.task.key)).size;
    const criticalTasks = plan.filter((p) => p.task.critical).length;
    if (PLAN) {
      log(`计划: ${plan.length} 个窗口任务，${keyCount} 个 key，其中关键任务 ${criticalTasks} 个`, true);
      for (const item of plan.slice(0, 200)) {
        log(
          `  ${item.task.critical ? "关键" : "可选"} ${item.task.key} ${item.from}..${item.to} 超时${item.timeoutMs}ms`
        );
      }
      if (plan.length > 200) log(`  ... 其余 ${plan.length - 200} 个任务省略`);
      return;
    }
    if (plan.length === 0) {
      log("没有需要执行的任务", true);
      return;
    }

    const runId = `${new Date().toISOString().replace(/[-:]/g, "").replace(/\.\d+Z$/, "Z")}-${crypto
      .randomBytes(3)
      .toString("hex")}`;
    const runDir = path.join(RUNS_DIR, runId);
    fs.mkdirSync(path.join(runDir, "tasks"), { recursive: true });
    log(
      `开始同步 run=${runId} 任务=${plan.length} key=${keyCount} 并发=${cfg.concurrency} 模式=${
        cfg.explicitFrom ? `显式 ${cfg.explicitFrom}..${cfg.explicitTo}` : cfg.audit ? `审计 ${cfg.auditDays} 天` : `增量 尾部${cfg.tailDays}天`
      }`,
      true
    );

    const ctx = {
      sql,
      cfg,
      runId,
      priorCounts: coverage.priorCounts,
      keyStates: coverage.keyStates,
      failedOptionalKeys: new Set(),
    };
    const results = [];
    let cursor = 0;
    async function worker() {
      for (;;) {
        const idx = cursor++;
        if (idx >= plan.length) break;
        const item = plan[idx];
        const result = await executeItem(ctx, item, runDir);
        results.push(result);
      }
    }
    const workers = Array.from({ length: Math.min(cfg.concurrency, plan.length) }, () => worker());
    await Promise.all(workers);

    let sleepDerived = null;
    try {
      sleepDerived = await reconcileSleepFromRaw(sql);
      log(
        `[sleep派生] 从原始睡眠计算 ${sleepDerived.n} 天，补齐或更新 ${sleepDerived.changed} 天` +
          `${sleepDerived.dates?.length ? ` ${sleepDerived.dates.join(",")}` : ""}`
      );
    } catch (err) {
      log(`[sleep派生] 失败: ${redactError(err)}`, true);
    }

    results.sort((a, b) => {
      const p = String(a.key).localeCompare(String(b.key));
      if (p !== 0) return p;
      return String(a.window_from).localeCompare(String(b.window_from));
    });
    const failed = results.filter((r) => r.status === "failed");
    const criticalFailed = failed.filter((r) => r.critical);
    const optionalFailed = failed.filter((r) => !r.critical);
    const skipped = results.filter((r) => r.status === "skipped");
    const totalRows = results.reduce((s, r) => s + Number(r.rows_processed || 0), 0);
    const totalChanged = results.reduce((s, r) => s + Number(r.rows_changed || 0), 0);
    const status = criticalFailed.length > 0 ? "failed" : optionalFailed.length > 0 ? "degraded" : "success";
    const errorText =
      failed.length > 0
        ? failed
            .slice(0, 30)
            .map((r) => `${r.key} ${r.window_from}..${r.window_to}: ${r.error}`)
            .join("; ")
            .slice(0, 4000)
        : null;
    const allFrom = results.map((r) => r.window_from).filter(Boolean).sort()[0] || cfg.today;
    const allTo = results.map((r) => r.window_to).filter(Boolean).sort().slice(-1)[0] || cfg.today;
    try {
      await withRetry(
        () =>
          sql.query(
            `UPDATE mifit_sync_state
             SET last_sync_at = now(), last_from = $1, last_to = $2,
                 rows_upserted = $3, last_status = $4, last_error = $5
             WHERE id = true`,
            [allFrom, allTo, totalChanged, status, errorText]
          ),
        "更新同步状态"
      );
    } catch (err) {
      log(`更新同步状态失败: ${redactError(err)}`, true);
    }

    const durationMs = Date.now() - started;
    const manifest = {
      run_id: runId,
      started_at: new Date(started).toISOString(),
      finished_at: new Date().toISOString(),
      duration_ms: durationMs,
      status,
      mode: cfg.explicitFrom ? "explicit" : cfg.audit ? "audit" : "incremental",
      range_from: allFrom,
      range_to: allTo,
      tasks: results.length,
      key_count: keyCount,
      rows_processed: totalRows,
      rows_changed: totalChanged,
      failed_critical: criticalFailed.length,
      failed_optional: optionalFailed.length,
      skipped: skipped.length,
      sleep_derived: sleepDerived,
      tasks_detail: results,
    };
    writeJsonAtomic(path.join(runDir, "manifest.json"), manifest);
    const publicManifest = { ...manifest, run_dir: `runs/${runId}` };
    writeJsonAtomic(path.join(ARCHIVE_DIR, "latest.json"), publicManifest);
    writeJsonAtomic(path.join(ARCHIVE_DIR, "manifest.json"), publicManifest);
    cleanupOldRuns(cfg.archiveKeepDays, runId);

    log(
      `同步${status === "success" ? "完成" : status === "degraded" ? "降级完成" : "失败"}：任务 ${results.length}，` +
        `成功 ${results.length - failed.length - skipped.length}，失败关键 ${criticalFailed.length}，失败可选 ${optionalFailed.length}，` +
        `跳过 ${skipped.length}，处理 ${totalRows} 行，变化 ${totalChanged} 行，耗时 ${(durationMs / 1000).toFixed(1)}s`,
      true
    );
    for (const r of failed.slice(0, 15)) {
      log(`失败: ${r.key} ${r.window_from}..${r.window_to}: ${r.error}`, r.critical);
    }
    if (failed.length > 15) log(`另有 ${failed.length - 15} 个失败任务，详见 ${path.join("logs", "sync.log")}`);
    if (status === "failed") process.exitCode = 1;
  } finally {
    releaseLock();
  }
}

main().catch((err) => {
  log(`同步失败: ${redactError(err)}`, true);
  process.exit(1);
});
