# backupctl：NAS 网盘加密备份调度器

运行于群晖 NAS（DSM 7.x）宿主机的守护进程，采用 Python 3.8+ 纯标准库编写，无第三方 pip 依赖。

## 功能阶段说明

- **Phase 1（只读看板）**：采集运行状态、解析上传与打包日志、扫描目录树覆盖情况、监控硬盘 SMART 与存储空间，并通过 DSM 任务计划发送告警；**不会启动任何打包或上传任务**。
- **Phase 2（规则编辑）**：支持校验、应用与回滚 `batches.json`，增删打包容器的共享挂载目录，标记排除路径或跳过指定包。
- **Phase 3（调度接管，`scheduling_enabled: true`）**：按 `schedule.json` 自动触发打包与上传，支持暂停/恢复、立即执行、停止上传、卡住自动重试与窗口内重启补启动。
- **Phase 4（月度增量）**：当全量队列清空后按月度计划估算增量规模并自动触发增量打包（首次增量超过阈值时会拦截并等待人工确认）。

## 目录结构

```text
/volume1/docker/backupctl/
  agent/
    backupctl.py        主入口与轮询循环（支持 --once / --skip-tree / --no-notify）
    bc_config.py        配置加载与默认值
    bc_util.py          时间(+08:00)、原子写 JSON、日志脱敏
    bc_runner.py        外部命令执行封装（含超时控制）
    bc_logs.py          打包/上传日志解析与速度曲线提取
    bc_tree.py          目录树扫描、覆盖度计算与失效路径候选匹配
    bc_collect.py       状态文件聚合（overview/packages/storage/health/batches/log_tail）
    bc_schedule.py      schedule.json 校验、窗口计算与历史备份
    bc_jobs.py          三期任务调度、互斥检测、卡住重试与手动动作
    bc_inc.py           四期月度增量估算与触发判断
    bc_versions.py      batches.json 初始版本记录与历史版本管理
    bc_alerts.py        告警生成、去重、静音、恢复通知与每日汇总
    bc_notify.py        告警队列写入与 DSM 任务触发（synowebapi）
    bc_requests.py      Web 面板请求队列处理与回执生成
    job_wrapper.sh      任务包装器（flock 互斥锁、容器查重、启动令牌标记）
    fallback_upload.sh  兜底上传脚本（防重入并透传退出码）
    notify_task.sh      DSM 告警任务脚本（输出并清空通知队列）
    start.sh            单实例启动脚本
    watchdog.sh         每小时看门狗拉起脚本
  config.json           实际配置文件（由 config.example.json 复制修改）
  schedule.json         调度计划文件（由调度器维护）
  status/               输出给 Web 面板只读的状态文件
  requests/             Web 面板写入的请求队列及 done/ 回执
  state/                内部状态、锁文件、SMART 基线与告警队列
  backups/              batches.json / compose.yaml / schedule.json 历史备份（各保留 30 份）
```

## 快速部署

1. 将 `agent/` 与 `config.example.json` 复制到 NAS 目录（默认 `/volume1/docker/backupctl`）：
   ```sh
   mkdir -p /volume1/docker/backupctl
   chmod 755 /volume1/docker/backupctl/agent/*.sh
   cp /volume1/docker/backupctl/config.example.json /volume1/docker/backupctl/config.json
   ```
2. 根据 NAS 实际路径核对 `config.json` 中的 `paths` 与 `notify.task_id`。
3. 执行单次只读验证（不常驻、不发通知）：
   ```sh
   cd /volume1/docker/backupctl/agent
   /bin/python3 backupctl.py --config /volume1/docker/backupctl/config.json --once --skip-tree --no-notify
   ls -l ../status
   ```
4. 启动常驻进程：
   ```sh
   sh /volume1/docker/backupctl/agent/start.sh
   tail -f /volume1/docker/backupctl/agent.log
   ```
5. 在 DSM「控制面板 → 任务计划」中以 `root` 配置以下任务：
   - **开机触发**：`sh /volume1/docker/backupctl/agent/start.sh`
   - **每小时看门狗**：`sh /volume1/docker/backupctl/agent/watchdog.sh`
   - **告警通知脚本**（记住任务 ID 填入 `config.json` 的 `notify.task_id`）：`sh /volume1/docker/backupctl/agent/notify_task.sh`（勾选“出错时通知”，队列有内容时脚本输出并 `exit 1` 触发 DSM 通知）。

## 关键配置项（`config.json`）

| 键 | 默认值 | 说明 |
| --- | --- | --- |
| `phase` | `1` | 运行阶段：`1` 只读看板、`2` 规则编辑、`3` 调度接管、`4` 增量调度 |
| `scheduling_enabled` | `false` | 调度总开关；须与 `phase >= 3` 同时开启才自动启动打包/上传 |
| `paths.*` | `/volume1/...` | 调度器、打包容器、暂存区、数据卷及系统工具路径 |
| `notify.task_id` | `20` | DSM 任务计划中告警通知任务的 ID |
| `thresholds.*` | 见示例 | 磁盘余量、卡住时间窗、低速判定、OpenList 内存、outbox 积压阈值 |
| `times.*` | `19:30 / 18:00 / ...` | 每日目录树扫描、远端 cookie 预检、红色告警汇总、SMART 检查时刻 |
| `inc.*` | 见示例 | 月度增量开关、首次增量安全上限、积压天数与补打期限 |

## 本地测试

全部测试使用合成脱敏 fixtures 与假命令执行器，无需连接真实 NAS 或 Docker：

```sh
cd backupctl
python -m unittest discover -s tests -v
python -m py_compile agent/*.py
```
