#!/usr/bin/env node
/**
 * 小米运动健康云端数据 -> 本地 JSON 归档 + Neon Postgres
 *
 * 用法:
 *   node sync.mjs               滚动导出最近 7 天并写入 Neon
 *   node sync.mjs --verify      查看 Neon 各表行数与日期范围
 *   node sync.mjs --days 30     覆盖默认滚动天数
 *   node sync.mjs --from 2026-12-15 --to 2026-12-18
 */

import fs from "node:fs";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { createClient } from "./lib/neon-http.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const LOG_DIR = path.join(__dirname, "logs");
const LOG_FILE = path.join(LOG_DIR, "sync.log");
const ARCHIVE_DIR = path.join(__dirname, "archive");
const LOCK_FILE = path.join(__dirname, "sync.lock");
const LOCK_STALE_MS = 2 * 60 * 60 * 1000;

const args = process.argv.slice(2);
const VERIFY = args.includes("--verify");
const QUIET = args.includes("--quiet");
const argValue = (name) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
};

fs.mkdirSync(LOG_DIR, { recursive: true });
fs.mkdirSync(ARCHIVE_DIR, { recursive: true });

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

async function withRetry(fn, label, attempts = 8) {
  let lastErr;
  for (let i = 0; i < attempts; i++) {
    try {
      return await fn();
    } catch (err) {
      lastErr = err;
      if (i === attempts - 1) break;
      const wait = Math.min(5000, 500 * 2 ** i);
      log(`${label} 失败，${wait}ms 后重试: ${err.message}`);
      await new Promise((r) => setTimeout(r, wait));
    }
  }
  throw lastErr;
}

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
     sessions jsonb NOT NULL DEFAULT '[]'::jsonb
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

function runExport(pythonBin, from, to, delay) {
  const res = spawnSync(
    pythonBin,
    [
      path.join(__dirname, "export.py"),
      "--from",
      from,
      "--to",
      to,
      "--out",
      ARCHIVE_DIR,
    ],
    {
      encoding: "utf8",
      timeout: 750000,
      maxBuffer: 16 * 1024 * 1024,
      env: { ...process.env, MIFIT_DELAY: String(delay) },
    }
  );
  if (res.stdout) {
    for (const line of res.stdout.trim().split(/\r?\n/)) if (line) log(line);
  }
  if (res.stderr) {
    for (const line of res.stderr.trim().split(/\r?\n/)) if (line) log(line);
  }
  if (res.error) throw new Error(`export.py 启动失败: ${res.error.message}`);
  if (res.status !== 0) throw new Error(`export.py 退出码 ${res.status}`);
  return JSON.parse(fs.readFileSync(path.join(ARCHIVE_DIR, "manifest.json"), "utf8"));
}

async function upsertRows(sql, table, key, cols, rows, label) {
  if (rows.length === 0) return 0;
  const names = cols.map((c) => c[0]);
  const typeList = cols.map((c) => `${c[0]} ${c[1]}`).join(", ");
  const updates = names
    .filter((c) => c !== key)
    .map((c) => `${c} = EXCLUDED.${c}`)
    .join(", ");
  const query = `INSERT INTO ${table} (${names.join(", ")})
    SELECT ${names.join(", ")} FROM jsonb_to_recordset($1::jsonb) AS x(${typeList})
    ON CONFLICT (${key}) DO UPDATE SET ${updates}`;
  const BATCH = 2000;
  for (let i = 0; i < rows.length; i += BATCH) {
    const chunk = rows.slice(i, i + BATCH);
    await withRetry(
      () => sql.query(query, [JSON.stringify(chunk)]),
      `写入 ${table} ${i + 1}-${i + chunk.length}`
    );
  }
  return rows.length;
}

async function upsertDomain(sql, domain, records) {
  const spec = COLUMNS[domain];
  if (records.length === 0) return 0;
  const rows = records.map(spec.map).filter((r) => r[spec.key] !== null);
  return upsertRows(sql, spec.table, spec.key, spec.cols, rows, domain);
}

async function upsertWorkoutDetail(sql, records) {
  const rows = records
    .map((r) => {
      const w = r && typeof r.workout === "object" && r.workout ? r.workout : {};
      return {
        start_epoch_s: bigint(w.start_epoch_s),
        end_epoch_s: bigint(w.end_epoch_s),
        sport: n(w.sport),
        data: r,
      };
    })
    .filter((r) => r.start_epoch_s !== null);
  return upsertRows(
    sql,
    "mifit_workout_detail",
    "start_epoch_s",
    [
      ["start_epoch_s", "bigint"],
      ["end_epoch_s", "bigint"],
      ["sport", "text"],
      ["data", "jsonb"],
    ],
    rows,
    "workout_detail"
  );
}

async function upsertProfile(sql, data) {
  await withRetry(
    () =>
      sql.query(
        `INSERT INTO mifit_profile (id, fetched_at, records, raw)
         VALUES (true, now(), $1::jsonb, $2::jsonb)
         ON CONFLICT (id) DO UPDATE SET
           fetched_at = now(), records = EXCLUDED.records, raw = EXCLUDED.raw`,
        [JSON.stringify(data.records ?? []), JSON.stringify(data.raw ?? [])]
      ),
    "写入 mifit_profile"
  );
  return 1;
}

async function upsertRawRows(sql, fallbackKey, rawRows) {
  const rows = [];
  for (const r of rawRows) {
    if (!r || typeof r !== "object") continue;
    const ts = Number(r.time);
    if (!Number.isFinite(ts)) continue;
    const key = typeof r.key === "string" && r.key ? r.key : fallbackKey;
    if (r.value && typeof r.value === "object" && !Array.isArray(r.value)) {
      const nums = Object.entries(r.value).filter(
        ([k, v]) =>
          !k.toLowerCase().includes("time") &&
          !k.toLowerCase().endsWith("timestamp") &&
          typeof v === "number"
      );
      if (nums.length > 0 && nums.every(([, v]) => v === 0)) continue;
    }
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
  return upsertRows(
    sql,
    "mifit_raw",
    "key, time",
    [
      ["key", "text"],
      ["time", "bigint"],
      ["sid", "text"],
      ["update_time", "bigint"],
      ["zone_name", "text"],
      ["zone_offset", "int"],
      ["value", "jsonb"],
    ],
    rows,
    "mifit_raw"
  );
}

async function upsertDailyReport(sql, fallbackKey, fallbackTag, rawRows) {
  const rows = [];
  for (const r of rawRows) {
    if (!r || typeof r !== "object") continue;
    const ts = Number(r.time);
    if (!Number.isFinite(ts)) continue;
    rows.push({
      key: typeof r.key === "string" && r.key ? r.key : fallbackKey,
      tag: typeof r.tag === "string" && r.tag ? r.tag : fallbackTag,
      time: Math.round(ts),
      value: r.value === undefined ? null : r.value,
      raw: r,
    });
  }
  return upsertRows(
    sql,
    "mifit_daily_report",
    "key, tag, time",
    [
      ["key", "text"],
      ["tag", "text"],
      ["time", "bigint"],
      ["value", "jsonb"],
      ["raw", "jsonb"],
    ],
    rows,
    "mifit_daily_report"
  );
}

async function verify(sql) {
  const tables = [
    ...Object.values(COLUMNS).map((s) => s.table),
    "mifit_workout_detail",
    "mifit_profile",
    "mifit_raw",
    "mifit_daily_report",
  ];
  for (const table of tables) {
    const r = (
      await withRetry(
        () => sql.query(`SELECT count(*) AS n FROM ${table}`, []),
        `统计 ${table}`
      )
    )[0];
    log(`${table}: ${r.n} 行`);
  }
  const state = (
    await withRetry(
      () => sql.query("SELECT * FROM mifit_sync_state WHERE id = true", []),
      "读取状态"
    )
  )[0];
  log(`同步状态: ${state?.last_status ?? "无"} ${state?.last_sync_at ?? ""}`);
}

async function main() {
  rotateLog();
  const started = Date.now();
  const env = loadEnv();
  const databaseUrl = process.env.DATABASE_URL || env.DATABASE_URL;
  const pythonBin =
    process.env.MIFIT_PYTHON ||
    env.MIFIT_PYTHON ||
    "/home/ubuntu/mifit-venv/bin/python";
  const delay = Number(process.env.MIFIT_DELAY || env.MIFIT_DELAY || 0.2);
  const days = Number(argValue("--days") || process.env.MIFIT_DAYS || env.MIFIT_DAYS || 7);
  const to = argValue("--to") || shanghaiDate(0);
  const from = argValue("--from") || shanghaiDate(days - 1);

  if (!databaseUrl) throw new Error("缺少 DATABASE_URL");
  if (!fs.existsSync(pythonBin)) throw new Error(`找不到 python: ${pythonBin}`);
  if (!fs.existsSync(path.join(__dirname, "export.py"))) throw new Error("缺少 export.py");
  if (!/^\d{4}-\d{2}-\d{2}$/.test(from) || !/^\d{4}-\d{2}-\d{2}$/.test(to)) {
    throw new Error(`日期格式错误: ${from} ~ ${to}`);
  }

  if (!acquireLock()) {
    log("已有同步进程在运行，本次跳过");
    return;
  }

  try {
    const sql = createClient(databaseUrl);
    if (VERIFY) {
      await verify(sql);
      return;
    }

    log(`开始导出 ${from} ~ ${to}（${days} 天）`);
    const hasSchema = (
      await withRetry(
        () => sql.query("SELECT to_regclass('public.mifit_raw') IS NOT NULL AS ok", []),
        "检查 schema"
      )
    )[0].ok;
    if (!hasSchema) {
      log("创建或补齐表结构");
      for (const stmt of SCHEMA) {
        await withRetry(() => sql.query(stmt, []), "建表");
      }
    }

    const manifest = runExport(pythonBin, from, to, delay);
    const errors = [...(manifest.errors || [])];
    let totalRows = 0;

    for (const [domain, info] of Object.entries(manifest.domains || {})) {
      const data = JSON.parse(fs.readFileSync(path.join(ARCHIVE_DIR, info.file), "utf8"));
      const count =
        domain === "workout_detail"
          ? await upsertWorkoutDetail(sql, data.records || [])
          : await upsertDomain(sql, domain, data.records || []);
      totalRows += count;
      log(`${domain}: 写入 ${count} 条`);
    }
    if (manifest.profile) {
      const data = JSON.parse(
        fs.readFileSync(path.join(ARCHIVE_DIR, manifest.profile.file), "utf8")
      );
      totalRows += await upsertProfile(sql, data);
      log("profile: 写入 1 条");
    }

    let rawRows = 0;
    let rawKeys = 0;
    for (const [key, info] of Object.entries(manifest.raw || {})) {
      const data = JSON.parse(fs.readFileSync(path.join(ARCHIVE_DIR, info.file), "utf8"));
      const count = await upsertRawRows(sql, key, data.raw || []);
      rawRows += count;
      if (count > 0) {
        rawKeys += 1;
        log(`raw ${key}: 写入 ${count} 行`);
      }
    }
    totalRows += rawRows;
    log(`原始 key 合计 ${rawKeys} 个有数据，写入 ${rawRows} 行`);

    let dailyRows = 0;
    for (const [name, info] of Object.entries(manifest.daily || {})) {
      const data = JSON.parse(fs.readFileSync(path.join(ARCHIVE_DIR, info.file), "utf8"));
      const count = await upsertDailyReport(sql, info.key, info.tag, data.raw || []);
      dailyRows += count;
      if (count > 0) log(`daily ${name}: 写入 ${count} 行`);
    }
    totalRows += dailyRows;

    for (const e of errors) log(`导出失败: ${e}`, true);

    const status = errors.length === 0 ? "success" : "partial";
    await withRetry(
      () =>
        sql.query(
          `UPDATE mifit_sync_state
           SET last_sync_at = now(), last_from = $1, last_to = $2,
               rows_upserted = $3, last_status = $4, last_error = $5
           WHERE id = true`,
          [from, to, totalRows, status, errors.length ? errors.join("; ").slice(0, 2000) : null]
        ),
      "更新同步状态"
    );

    const secs = ((Date.now() - started) / 1000).toFixed(1);
    if (errors.length > 0) {
      log(`部分完成：写入 ${totalRows} 条，失败 ${errors.length} 个域，耗时 ${secs}s`);
      process.exitCode = 1;
    } else {
      log(`完成：写入 ${totalRows} 条，耗时 ${secs}s`);
    }
  } finally {
    releaseLock();
  }
}

main().catch((err) => {
  log(`同步失败: ${err.message}`, true);
  process.exit(1);
});
