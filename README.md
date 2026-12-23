# mifit-neon-backup

小米手环数据每日增量同步到 Neon Postgres。每个 key 的每个日期窗口独立拉取、独立超时、独立校验、单事务提交；失败只影响对应 key，不会杀掉整次导出。

仓库地址：https://github.com/Tokisaki-Galaxy/mifit-neon-backup

## 架构

```
小米手环
   | 蓝牙同步
小米运动健康 App
   | 自动上传
小米云端
   | mifit 单任务拉取（每个 key、每个窗口独立进程）
mifit-neon-backup
   ├── archive/runs/<run_id>/    不可变运行归档，manifest 最后原子发布
   │   ├── tasks/*.json          每个 key 窗口的原始响应
   │   └── manifest.json         本轮任务结果、摘要和错误
   ├── archive/latest.json       指向最近一次完整运行
   └── Neon Postgres
         ├── mifit_*_daily           每日汇总
         ├── mifit_heart_rate        分钟级心率
         ├── mifit_spo2              血氧采样
         ├── mifit_workouts          运动摘要
         ├── mifit_workout_detail    运动详情
         ├── mifit_raw               全部原始健康 key
         ├── mifit_daily_report      每日原始汇总接口
         ├── mifit_sync_window       每个 key 的窗口覆盖账本
         ├── mifit_sync_task_log     每次任务运行日志
         ├── mifit_sync_key_state    每个 key 最近状态和连续失败数
         └── mifit_sync_state        全局最近同步状态
```

- 服务器：`ptbj`，部署目录 `/home/ubuntu/mifit-neon-backup`
- `mifit`：`/home/ubuntu/mifit-venv/bin/mifit`，授权会话在 `/home/ubuntu/.mifit/session.json`
- 每日定时器：`mifit-neon-backup.timer`，每天 10:00 运行，补跑错过的任务
- 每周审计：`mifit-neon-audit.timer`，周日 03:30 强制重拉最近 35 天修复迟到和修订数据
- 单任务拉取器：`export.py --task ...`，只拉一个域、一个原始 key、一个每日汇总 key 或档案
- 数据库原子性：每个成功任务用一条带 CTE 的 SQL 同时 upsert 数据、写覆盖账本、写运行日志、更新 key 状态；任一步失败整条回滚
- Neon 连接支持 `NEON_DIRECT=1` 直连，服务器上实测约 0.1 秒一次查询
- 服务器位于北京，访问小米云端和 Neon 均使用直连，不经过代理；实测小米接口直连约 0.06 秒，经香港代理约 2.8 秒

## 同步策略

- 覆盖账本记录每个 key 已完整拉取过的日期窗口，只有 `state = 'clean'` 的窗口算覆盖。
- 每次增量同步计算两部分：最近 10 天尾部窗口，以及 `MIFIT_EPOCH` 到今天的覆盖缺口。缺口按最大 14 天分块。
- 迟到数据、次日补传和接口修订由尾部窗口和每周深度审计修复，不依赖事件时间水位线。
- 同一窗口重拉时，只有数据内容变化的行才更新；`mifit_sync_window` 记录原始行数和实际变化行数。
- 校验项目包括响应结构、有限时间戳、重复主键去重、同一窗口上次有行本次却为 0 的异常空结果隔离。
- 失败不会覆盖已有 `clean` 覆盖记录；失败任务只写入任务日志和 key 状态。
- 关键 key 全部成功时状态为 `success`；仅可选 key 失败为 `degraded` 且退出码 0；关键 key 失败为 `failed` 且退出码 1。
- 尾部回看默认 10 天，覆盖手环本地约 7 天保留期和每日汇总接口当前约 3 天的延迟。

## 数据模型

| 表 | 主键 | 说明 |
|---|---|---|
| `mifit_activity_daily` | `date` | 活动次数、活动分钟、活动消耗 |
| `mifit_consumption_daily` | `date` | 静息消耗、活动消耗、摄入、总消耗 |
| `mifit_heart_rate` | `epoch_s` | 分钟级心率采样，含 `kind` |
| `mifit_heart_rate_daily` | `date` | 日均、最高、最低、静息心率 |
| `mifit_sleep` | `date` | 睡眠汇总及 `sessions` 分段 JSON，`source` 区分每日汇总和原始派生 |
| `mifit_spo2` | `epoch_s` | 血氧采样 |
| `mifit_spo2_daily` | `date` | 血氧日均、最高、最低 |
| `mifit_steps_daily` | `date` | 步数、距离、步数消耗 |
| `mifit_stress_daily` | `date` | 压力平均值、极值和各区间时长 |
| `mifit_weight` | `epoch_s` | 体重和 BMI |
| `mifit_workouts` | `start_epoch_s` | 运动摘要 |
| `mifit_workout_detail` | `start_epoch_s` | 运动详情 JSON，含逐秒样本和 GPS 轨迹 |
| `mifit_profile` | 单行 | 用户档案和每日目标 |
| `mifit_raw` | `key, time` | 全部原始健康 key 的完整行 |
| `mifit_daily_report` | `key, tag, time` | 每日汇总接口原始行 |
| `mifit_sync_key` | `key` | 同步 key 注册表、是否关键 |
| `mifit_sync_window` | `key, window_from, window_to` | 窗口状态、行数、变化数、响应摘要和耗时 |
| `mifit_sync_task_log` | `id` | 每次任务运行结果、错误和耗时 |
| `mifit_sync_key_state` | `key` | 最近尝试、最近成功、连续失败数 |
| `mifit_sync_state` | 单行 | 最近一次同步的总范围、变化行数和状态 |

原始数据中所有非时间字段都为 0 的行会被跳过，不写入 `mifit_raw`；结构化日汇总表不做这个过滤，避免丢失步数为 0、深睡为 0 这类有实际含义的数据。

## 服务器运维

```bash
# 手动触发一次增量同步
sudo systemctl start mifit-neon-backup.service
sudo systemctl show mifit-neon-backup.service -p Result,ExecMainStatus --no-pager
tail -n 40 /home/ubuntu/mifit-neon-backup/logs/sync.log

# 查看覆盖缺口、最近失败和最新睡眠
cd /home/ubuntu/mifit-neon-backup
/home/ubuntu/.nvm/versions/node/v26.12.1/bin/node sync.mjs --verify

# 查看计划任务，不访问云端
/home/ubuntu/.nvm/versions/node/v26.12.1/bin/node sync.mjs --plan

# 只跑指定 key
/home/ubuntu/.nvm/versions/node/v26.12.1/bin/node sync.mjs --only raw:sleep,domain:sleep

# 显式范围回填
/home/ubuntu/.nvm/versions/node/v26.12.1/bin/node sync.mjs --from 2026-12-15 --to 2026-12-23

# 手动触发深度审计
sudo systemctl start mifit-neon-audit.service

# 查看定时器
systemctl list-timers 'mifit-neon-*' --no-pager
```

## 归档和重放

- 每次运行写入 `archive/runs/<run_id>/`，任务文件写到 `tasks/`，全部任务结束后才原子写 `manifest.json`、`archive/latest.json` 和 `archive/manifest.json`。
- 运行失败时不会覆盖上一份完整运行的清单，也不会把失败批次混入上一份归档。
- 运行目录默认保留 14 天，可用 `MIFIT_ARCHIVE_KEEP_DAYS` 调整；完整历史数据保存在 Neon。
- 失败任务对应的暂存文件保留在运行目录中，可用于排查或直接重放，不需要重新请求小米接口。

## 本地开发

```powershell
cd Z:\Code\GitHub\mifit-neon-backup
npm install
$env:MIFIT_PYTHON="C:\Users\tokisaki\.conda\envs\mifit\python.exe"
node sync.mjs --plan
node sync.mjs --from 2026-12-15 --to 2026-12-18
node sync.mjs --verify
```

`.env` 中的 `DATABASE_URL` 包含数据库密码，不提交到仓库。服务器上的 `mifit` 会话文件同样不提交。

## 注意事项

- 手环本地健康数据约保留 7 天，超过期限且手机长期未同步会丢段；手机端小米运动健康需要保持后台白名单并定期同步。
- 每日汇总接口可能落后原始数据数天。同步结束时会从 `mifit_raw` 的 `sleep` 键派生缺少的 `mifit_sleep` 行，`source = 'derived_raw'`；每日汇总接口将来返回同一天数据时自动替换为 `source = 'daily_report'` 的权威行
- 派生睡眠会按醒来日期合并主睡眠和午睡，同一入睡时间的重复记录保留覆盖时间更长的一条。
- 可选 key 使用更短超时和单次尝试，连续失败 3 次后进入 72 小时熔断冷却，只偶尔探测，不会阻塞关键 key；最近状态可在 `mifit_sync_key_state` 和 `--verify` 中查看
- 服务器直连小米云端和 Neon；`mihomo` 代理不再是同步依赖。
- 运动详情可能含 GPS 轨迹，用户档案含出生日期等个人信息，数据库和服务器归档目录都按敏感数据保存。
- `mifit` 会话可能过期，过期后日志会报导出失败，需要在手机重新扫码登录并替换服务器上的 `session.json`。
