# nas-backup-panel

群晖 NAS（DSM 7.x）加密分卷备份调度器（`backupctl`）与统一 Web 管理 / 下行流量均衡面板（`web-downlink`）。

![Synology DSM](https://img.shields.io/badge/Synology-DSM%207.x-2B5B84)
![Python](https://img.shields.io/badge/Python-3.8%2B%20%7C%20Stdlib-3776AB)
![Docker](https://img.shields.io/badge/Docker-Alpine%203.12-2496ED)
![License](https://img.shields.io/badge/License-MIT-green)

> 将宿主机轻量只读调度守护进程与只读容器化的单页 Web 控制台解耦组合，通过本地 JSON 状态与请求文件通信——适合在群晖 NAS 上长期无人值守运行加密打包备份，并按线路实时上下行比例自动调控下行流量。

![网盘备份与下行流量监控主界面](docs/images/home-day.png)

---

## 界面一览

### 1. 备份进度与存储巡检（夜间模式）
集中查看各批次加密分卷的打包/上传状态、分卷数与云端核对结果，同步掌握 NAS 剩余空间、暂存区（outbox）占用及远端核对明细。

![备份进度与存储巡检](docs/images/home-night.png)

### 2. 目录树覆盖度与打包规则编排
自动扫描 NAS 共享文件夹覆盖度，识别未纳入备份的目录或失效条目，支持直接在网页端调整分卷分组并生成带版本回滚的安全草稿。

![目录树覆盖度与打包规则](docs/images/rules.png)

### 3. 下行流量比例均衡面板
实时读取网卡上下行统计，按设定的目标比例（含滞回区间、时段窗口与每日上限）自动调节下行速率，并可自动联动今晚计划上传量提前均衡。

![下行流量比例均衡](docs/images/downlink.png)

---

## 核心特性

- **双进程安全解耦**
  - **`backupctl`**（宿主机 Python 3.8+ 纯标准库，零第三方依赖）：负责日志解析、目录树覆盖度扫描、打包规则校验、定时打包/上传调度、卡住自动重试、SMART 与存储监控，以及触发 DSM 任务计划告警。
  - **`web-downlink`**（只读根文件系统 Docker 容器，`python:3.12-alpine`，无外部 CDN）：提供响应式单页控制台（默认端口 `8686`，支持日/夜双主题），集中管理备份进度、计划编排、规则编辑、速度曲线、操作审计及下行流量均衡。
- **渐进式调度与多重护栏**
  - 支持 `phase 1..4` 与 `scheduling_enabled` 渐进放开权限（只读看板 → 规则编辑 → 自动调度 → 月度增量）。
  - 内置 `flock` 单实例与任务互斥锁、启动令牌确认（`*.started`）、已上传包不可变保护、上传/打包窗口冲突校验，以及 `batches.json` / `schedule.json` / `compose.yaml` 自动保留最近 30 份历史快照。
- **下行流量比例均衡（可选）**
  - 读取宿主机 `/proc/net/dev` 实时统计当日累计下行/上行字节，支持目标比例、保底速率、分时段运行、循环启停与每日上限。
  - 支持将“预估上行”自动联动至 `backupctl` 的上传计划与近 7 晚实测速度（`source=auto`）。
  - 支持标准 HTTP(S) 测速源、B 站视频流与直播流拉取（流数据仅在内存中读取后立即丢弃，绝不落盘）。
- **内网边界与群晖 2FA 登录**
  - 默认仅放行私有网段（RFC1918）、Tailscale（`100.64.0.0/10`）及本机回环地址，非内网来源直接拦截 `403`。
  - 集成群晖 DSM 账号与两步验证（2FA）登录，并支持可选同主机兼容认证服务单点互通，不可达时自动回退至直连本机 DSM 登录。

---

## 整体架构

```mermaid
flowchart LR
  subgraph NAS["群晖 NAS 宿主机 (DSM 7.x)"]
    A["backupctl 守护进程<br/>(Python 3.8+ 纯标准库)<br/>采集日志 · 目录树 · SMART · 定时调度"]
    C["打包 / 上传容器编排<br/>(7z 加密分卷 / rclone / openlist)"]
    S[("status/*.json<br/>状态快照目录")]
    R[("requests/*.json<br/>操作请求队列")]
    A -->|"定时写出状态"| S
    R -->|"轮询消费并校验执行"| A
    A -->|"调度执行 / 互斥锁"| C
  end

  subgraph Docker["web-downlink 只读容器 (:8686)"]
    W["Web 单页控制台 + 下行引擎<br/>(python:3.12-alpine · 无外部 CDN)"]
  end

  S -.->|"只读挂载 (:ro)"| W
  W -->|"只写白名单请求 (rw)"| R
  U["管理员浏览器<br/>(LAN / Tailscale + DSM 2FA)"] <-->|"HTTP + Session"| W
```

---

## 目录结构

```text
nas-backup-panel/
├── README.md                  # 项目总览与快速部署说明
├── LICENSE                    # MIT License
├── docs/images/               # 界面展示截图（使用脱敏模拟数据生成）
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

---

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
   - 复制 `.env.example` 为 `.env`，修改 `WEB_ALLOWED_USER` 为你的群晖管理员账号（建议同时确认 `WEB_PORT` 与 DSM 防火墙放行规则）。
   - 启动服务：
     ```sh
     sudo docker compose up -d --build
     ```
   - 通过内网或 Tailscale 访问 `http://<NAS-IP>:8686/` 使用群晖账号登录。

---

## 安全注意事项

- **严禁直接暴露到公网**：面板登录与内网 IP 白名单面向局域网及 Tailscale 私有网络设计，请勿通过公网端口转发或公网反向代理直接暴露 `8686` 端口。
- **凭据隔离**：`rclone.conf`、7z 加密密码、B 站登录凭据（`data/bili_auth.json`）及浏览器会话（`data/web_sessions.json`）均保存在宿主机/容器数据卷本地（`0600` 权限），不会写入仓库、网页响应或运行日志。
- **流量源合规**：HTTP 测试源请仅使用合法的自建测速端点或授权测速接口，切勿将公共开源镜像站作为持续拉流源。

---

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

---

## License

[MIT](LICENSE)
