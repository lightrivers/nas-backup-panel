# nas-backup-panel

群晖 NAS（DSM 7.x）网盘加密备份调度器（`backupctl`）与统一 Web 管理 / 下行流量均衡面板（`web-downlink`）。

本项目将宿主机轻量级只读/调度守护进程与只读容器化的单页 Web 控制台解耦组合，通过本地状态目录与请求队列文件通信，适合长期在群晖 NAS 上无人值守运行加密打包备份，并按线路实时上下行比例自动调控下行流量。

## 核心特性

- **双进程解耦架构**
  - `backupctl`：运行于 NAS 宿主机（Python 3.8+ 纯标准库，零第三方依赖），负责日志解析、目录树覆盖度扫描、打包规则校验、定时打包/上传调度、卡住自动重试、SMART 与存储监控，以及触发 DSM 任务计划告警。
  - `web-downlink`：运行于只读根文件系统的轻量 Docker 容器（`python:3.12-alpine`，无外部 CDN），提供现代单页控制台（默认端口 `8686`），集中展示备份进度、计划编排、规则编辑、速度曲线、操作审计及下行流量均衡控制。
- **备份调度与安全护栏**
  - 渐进式模式控制（`phase 1..4` + `scheduling_enabled`），支持只读看板、规则编辑、自动调度与月度增量。
  - `flock` 单实例与任务互斥锁、启动令牌确认（`*.started`）、已上传包不可变保护、上传/打包窗口冲突校验，以及 `batches.json` / `schedule.json` / `compose.yaml` 自动留存最近 30 份历史备份。
- **下行流量比例均衡（可选）**
  - 读取宿主机 `/proc/net/dev` 实时统计线路当日累计下行/上行字节，支持目标比例（含滞回阈值）、保底速率、分时段运行、循环启停与每日上限。
  - 支持将“预估上行”直接联动至 `backupctl` 的上传计划与近 7 晚实测速度（`source=auto`）。
  - 支持标准 HTTP(S) 测速源、B 站视频流与直播流拉取（内容仅在内存中读取并立即丢弃，不写磁盘）。
- **认证与网络边界**
  - 默认仅放行私有网段（RFC1918）、Tailscale（`100.64.0.0/10`）及本机回环地址，非内网来源直接 `403`。
  - 使用群晖 DSM 账号与两步验证（2FA）登录，支持可选同主机兼容认证服务单点互通，不可达时自动回退至直连本机 DSM 登录。

## 整体架构

```text
+-----------------------------------------------------------------------+
| 群晖 NAS 宿主机 (DSM 7.x)                                              |
|                                                                       |
|  +---------------------------+      status/*.json (只读挂载 :ro)      |
|  | backupctl (Python 3.8+)   | ------------------------------------+  |
|  | - 日志/状态/目录树采集     |                                     |  |
|  | - 打包/上传/增量定时调度   | <----------------------------------+  |
|  | - DSM 告警队列触发        |      requests/*.json (读写挂载)     |  |
|  +-------------+-------------+                                     |  |
|                |                                                   v  |
|                v                                    +--------------+--+
|  +---------------------------+                      | web-downlink    |
|  | 打包/上传容器编排          |                      | (Docker :8686)  |
|  | (packer/uploader/openlist)|                      | - 备份监控/编排  |
|  +---------------------------+                      | - 下行比例均衡   |
|                                                     | - DSM 2FA 登录   |
+-----------------------------------------------------------------------+
```

## 目录结构

```text
nas-backup-panel/
├── README.md                  # 项目总览与快速部署说明
├── LICENSE                    # MIT License
├── backupctl/                 # 宿主机调度器（Python 3.8+ 标准库 + Shell 包装）
│   ├── README.md              # 调度器详细说明、配置项与排错手册
│   ├── config.example.json    # 配置文件示例
│   ├── agent/                 # backupctl.py, bc_*.py, start.sh, watchdog.sh 等
│   └── tests/                 # 调度器单元测试与脱敏合成 fixtures
└── web-downlink/              # 统一 Web 管理面板与下行流量均衡容器
    ├── README.md              # Web 面板 API、部署与下行算法说明
    ├── Dockerfile             # python:3.12-alpine 极简镜像
    ├── compose.yaml           # Docker Compose 编排模板
    ├── .env.example           # 环境变量示例
    ├── app/                   # auth.py, backup.py, traffic.py, index.html, login.html
    └── tests/                 # Web 面板单元测试与本地集成测试
```

## 快速部署概览

> 完整部署步骤与参数详解请分别参阅 [backupctl/README.md](backupctl/README.md) 与 [web-downlink/README.md](web-downlink/README.md)。

1. **部署宿主机调度器 `backupctl`**
   - 将 `backupctl/agent/` 与 `backupctl/config.example.json` 复制到 NAS（默认 `/volume1/docker/backupctl`），复制为 `config.json` 并按实际目录调整 `paths`。
   - 先用单次只读模式验证环境：
     ```sh
     cd /volume1/docker/backupctl/agent
     /bin/python3 backupctl.py --config /volume1/docker/backupctl/config.json --once --skip-tree --no-notify
     ```
   - 验证无误后通过 `sh start.sh` 启动常驻进程，并在 DSM 任务计划中配置开机启动、每小时看门狗（`watchdog.sh`）与告警通知任务（`notify_task.sh`）。

2. **部署 Web 面板 `web-downlink`**
   - 将 `web-downlink/` 内的 `app/`、`Dockerfile`、`compose.yaml` 上传到 NAS（例如 `/volume1/docker/downlink`），创建可写的 `data/` 目录。
   - 复制 `.env.example` 为 `.env`，修改 `WEB_ALLOWED_USER` 为你的群晖管理员账号（建议同时确认 `WEB_PORT` 与防火墙放行规则）。
   - 启动服务：
     ```sh
     sudo docker compose up -d --build
     ```
   - 通过内网或 Tailscale 访问 `http://<NAS-IP>:8686/` 使用群晖账号登录。

## 安全注意事项

- **严禁直接暴露到公网**：面板登录与内网 IP 白名单面向局域网及 Tailscale 私有网络设计，请勿通过公网端口转发或公网反向代理直接暴露 `8686` 端口。
- **凭据隔离**：`rclone.conf`、7z 加密密码、B 站登录凭据（`data/bili_auth.json`）及浏览器会话（`data/web_sessions.json`）均保存在宿主机/容器数据卷本地（`0600` 权限），不会写入仓库、网页响应或运行日志。
- **流量源合规**：HTTP 测试源请仅使用合法的自建测速端点或授权测速接口，切勿将公共开源镜像站作为持续拉流源。

## 本地测试

仓库内置纯离线单元测试与基于本地回环的集成测试（使用合成 fixtures 与本地假服务端，不访问真实 NAS 或外网）：

```sh
# 1. 调度器全量测试（建议在 Python 3.8+ 下运行）
cd backupctl
python -m unittest discover -s tests -v

# 2. Web 面板与下行服务全量测试（含本地集成测试，耗时约 1.5 - 2 分钟）
cd ../web-downlink
python -m unittest discover -s tests -v
```

## License

[MIT](LICENSE)
