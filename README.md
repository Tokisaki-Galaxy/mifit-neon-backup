# mifit-neon-backup

小米手环数据每日导出与 Neon 备份。服务器从手机小米运动健康云端拉取最近 7 天数据，整包归档为本地 JSON，再按域写入 Neon Postgres。

仓库地址：https://github.com/Tokisaki-Galaxy/mifit-neon-backup

## 架构

```
小米手环
   | 蓝牙同步
小米运动健康 App
   | 自动上传
小米云端
   | mifit export（服务器每天 10:00）
mifit-neon-backup
   ├── archive/*.json          最近 7 天原始导出快照
   └── Neon Postgres
         ├── mifit_*_daily     每日汇总
         ├── mifit_heart_rate  分钟级心率
         ├── mifit_spo2        血氧采样
         ├── mifit_workouts    运动摘要
         └── mifit_sync_state  最近同步状态
```

- 服务器：`ptbj`，部署目录 `/home/ubuntu/mifit-neon-backup`
- `mifit`：`/home/ubuntu/mifit-venv/bin/mifit`，授权会话在 `/home/ubuntu/.mifit/session.json`
- 定时器：`mifit-neon-backup.timer`，每天 10:00 运行，补跑错过的任务
- 同步方式：滚动导出最近 7 天，全部按主键 upsert，重跑幂等；即使某天手机没同步，补同步后仍能在 7 天窗口内补齐
- 本地归档只保留每域最近一次导出快照，完整历史保存在 Neon

## 数据模型

| 表 | 主键 | 说明 |
|---|---|---|
| `mifit_activity_daily` | `date` | 活动次数、活动分钟、活动消耗 |
| `mifit_consumption_daily` | `date` | 静息消耗、活动消耗、摄入、总消耗 |
| `mifit_heart_rate` | `epoch_s` | 分钟级心率采样，含 `kind` |
| `mifit_heart_rate_daily` | `date` | 日均、最高、最低、静息心率 |
| `mifit_sleep` | `date` | 睡眠汇总及 `sessions` 分段 JSON |
| `mifit_spo2` | `epoch_s` | 血氧采样 |
| `mifit_spo2_daily` | `date` | 血氧日均、最高、最低 |
| `mifit_steps_daily` | `date` | 步数、距离、步数消耗 |
| `mifit_stress_daily` | `date` | 压力平均值、极值和各区间时长 |
| `mifit_weight` | `epoch_s` | 体重和 BMI |
| `mifit_workouts` | `start_epoch_s` | 运动摘要 |
| `mifit_workout_detail` | `start_epoch_s` | 运动详情 JSON，含逐秒样本和 GPS 轨迹 |
| `mifit_profile` | 单行 | 用户档案和每日目标，保留原始字段 |
| `mifit_raw` | `key, time` | 全部原始健康 key 的完整行，含 `light_sensitivity_value`、`body_momentum`、`calories`、`valid_stand` 等 |
| `mifit_daily_report` | `key, tag, time` | 每日汇总接口原始行，含 `goal` 和心率区间等扩展字段 |
| `mifit_sync_state` | 单行 | 最近同步时间、日期范围、写入行数、状态和错误 |

各表字段与小米运动健康云端字段一一对应，空值存 `null`。`export.py` 通过 `mifit` SDK 一次拉取全部数据域、53 个原始 key、每日汇总和用户档案；本地 `archive/` 保存原始 JSON 快照。

`light_sensitivity_value` 和 `body_momentum` 是手环内部传感器和算法每分钟写入的原始值，小米运动健康 App 不展示，当前账号全部为 0。同步仍会拉取这两个 key，但跳过值为 0 的行，只有出现非 0 值时才写入本地归档和 `mifit_raw`。

## 服务器运维

```bash
# 手动触发一次
sudo systemctl start mifit-neon-backup.service
sudo systemctl show mifit-neon-backup.service -p Result,ExecMainStatus --no-pager
tail -n 20 /home/ubuntu/mifit-neon-backup/logs/sync.log

# 查看定时器
systemctl list-timers mifit-neon-backup.timer --no-pager

# 覆盖同步状态（直接跑脚本）
cd /home/ubuntu/mifit-neon-backup
/home/ubuntu/.nvm/versions/node/v26.12.1/bin/node sync.mjs --verify
/home/ubuntu/.nvm/versions/node/v26.12.1/bin/node sync.mjs --days 30
```

## 本地开发

```powershell
cd Z:\Code\GitHub\mifit-neon-backup
npm install
$env:MIFIT_PYTHON="C:\Users\tokisaki\.conda\envs\mifit\python.exe"
node sync.mjs --from 2026-12-15 --to 2026-12-18
node sync.mjs --verify
```

`.env` 中的 `DATABASE_URL` 包含数据库密码，不提交到仓库。服务器上的 `mifit` 会话文件同样不提交。

## 注意事项

- 手环本地健康数据约保留 7 天，超过期限且手机长期未同步会丢段；手机端小米运动健康需要保持后台白名单并定期同步。
- 每日任务只从云端读取，不能补回从未成功上传云端的记录。
- 运动详情可能含 GPS 轨迹，用户档案含出生日期等个人信息，数据库和服务器归档目录都按敏感数据保存。
- 睡眠体积主要是 `sessions` 分段和原始健康数据，记录数不多；高频原始 key 每分钟一条，一年约百万行，Neon 配额仍可支撑多年。
- `mifit` 会话可能过期，过期后日志会报导出失败，需要在手机重新扫码登录并替换服务器上的 `session.json`。
