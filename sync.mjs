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
const TMP_DIR = path.join(__dirname, ".tmp");
const LOCK_FILE = path.join(__dirname, "sync.lock");
const LOCK_STALE_MS = 2 * 60 * 60 * 1000;

const DOMAINS = [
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
];

const args = process.argv.slice(2);
const VERIFY = args.includes("--verify");
const QUIET = args.includes("--quiet");
const argValue = (name) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
};

fs.mkdirSync(LOG_DIR, { recursive: true });
fs.mkdirSync(ARCHIVE_DIR, { recursive: true });
fs.mkdirSync(TMP_DIR, { recursive: true });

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

function exportDomain(mifitBin, domain, from, to) {
  const tmp = path.join(TMP_DIR, `${domain}.json`);
  fs.rmSync(tmp, { force: true });
  const res = spawnSync(
    mifitBin,
    ["export", domain, "--from", from, "--to", to, "--json", tmp],
    { encoding: "utf8", timeout: 180000, maxBuffer: 8 * 1024 * 1024 }
  );
  if (res.error) throw new Error(`${domain} 启动 mifit 失败: ${res.error.message}`);
  if (res.status !== 0) {
    const detail = (res.stderr || res.stdout || "").trim().slice(0, 400);
    throw new Error(`${domain} 导出失败 (退出码 ${res.status}): ${detail}`);
  }
  const text = fs.readFileSync(tmp, "utf8");
  const data = JSON.parse(text);
  if (!Array.isArray(data.records)) {
    throw new Error(`${domain} 返回结构异常：缺少 records 数组`);
  }
  fs.rmSync(tmp, { force: true });
  const archivePath = path.join(ARCHIVE_DIR, `${domain}.json`);
  const archiveTmp = archivePath + ".tmp";
  fs.writeFileSync(archiveTmp, text, "utf8");
  fs.renameSync(archiveTmp, archivePath);
  return data;
}

async function exportWithRetry(mifitBin, domain, from, to, attempts = 4) {
  let lastErr;
  for (let i = 0; i < attempts; i++) {
    try {
      return exportDomain(mifitBin, domain, from, to);
    } catch (err) {
      lastErr = err;
      if (i === attempts - 1) break;
      const wait = 1500 * 2 ** i;
      log(`${domain} 导出失败，${wait}ms 后重试: ${err.message}`);
      await new Promise((r) => setTimeout(r, wait));
    }
  }
  throw lastErr;
}

async function upsertDomain(sql, domain, records) {
  const spec = COLUMNS[domain];
  if (records.length === 0) return 0;
  const rows = records.map(spec.map).filter((r) => r[spec.key] !== null);
  if (rows.length === 0) return 0;
  const names = spec.cols.map((c) => c[0]);
  const typeList = spec.cols.map((c) => `${c[0]} ${c[1]}`).join(", ");
  const updates = names
    .filter((c) => c !== spec.key)
    .map((c) => `${c} = EXCLUDED.${c}`)
    .join(", ");
  const query = `INSERT INTO ${spec.table} (${names.join(", ")})
    SELECT ${names.join(", ")} FROM jsonb_to_recordset($1::jsonb) AS x(${typeList})
    ON CONFLICT (${spec.key}) DO UPDATE SET ${updates}`;
  await withRetry(
    () => sql.query(query, [JSON.stringify(rows)]),
    `写入 ${spec.table}`
  );
  return rows.length;
}

async function verify(sql) {
  const domains = Object.entries(COLUMNS);
  for (const [domain, spec] of domains) {
    const r = (
      await withRetry(
        () => sql.query(`SELECT count(*) AS n FROM ${spec.table}`, []),
        `统计 ${spec.table}`
      )
    )[0];
    log(`${domain}: ${r.n} 行`);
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
  const mifitBin =
    process.env.MIFIT_BIN || env.MIFIT_BIN || "/home/ubuntu/mifit-venv/bin/mifit";
  const days = Number(argValue("--days") || process.env.MIFIT_DAYS || env.MIFIT_DAYS || 7);
  const to = argValue("--to") || shanghaiDate(0);
  const from = argValue("--from") || shanghaiDate(days - 1);

  if (!databaseUrl) throw new Error("缺少 DATABASE_URL");
  if (!fs.existsSync(mifitBin)) throw new Error(`找不到 mifit: ${mifitBin}`);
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
        () => sql.query("SELECT to_regclass('public.mifit_sync_state') IS NOT NULL AS ok", []),
        "检查 schema"
      )
    )[0].ok;
    if (!hasSchema) {
      log("首次运行，创建表结构");
      for (const stmt of SCHEMA) {
        await withRetry(() => sql.query(stmt, []), "建表");
      }
    }

    let totalRows = 0;
    const errors = [];
    for (const domain of DOMAINS) {
      try {
        const data = await exportWithRetry(mifitBin, domain, from, to);
        const count = await upsertDomain(sql, domain, data.records);
        totalRows += count;
        log(`${domain}: 导出 ${data.records.length} 条，写入 ${count} 条`);
      } catch (err) {
        errors.push(`${domain}: ${err.message}`);
        log(`${domain} 同步失败: ${err.message}`, true);
      }
    }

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
