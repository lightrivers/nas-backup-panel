# web-downlink：统一 Web 管理面板与下行流量均衡服务

运行于群晖 NAS（Docker Compose，`python:3.12-alpine` 只读根文件系统）的轻量级 Web 服务，提供：
1. **网盘备份统一控制台**（`app/backup.py` + `app/index.html`）：展示调度器状态、进度总览、今晚计划与时间轴、打包规则编辑、速度曲线、操作审计与日志尾巴。
2. **下行流量均衡生成器**（`app/traffic.py`）：通过宿主机 `/proc/net/dev` 实时跟踪线路上下行累计比例，按目标比例自动调控下载速率（支持 HTTP(S) 测速源、B 站视频流与直播流，下载内容仅在内存中读取后立即丢弃）。
3. **内网认证与安全网关**（`app/auth.py` + `app/login.html`）：群晖 DSM 账号 + 两步验证（2FA）登录，支持可选同主机兼容认证服务（`PHOTO_FM_URL`）单点登录，不可达时自动回退直连 DSM 校验。

## 文件组成

| 路径 | 说明 |
| --- | --- |
| `app/traffic.py` | 主服务：HTTP 服务、令牌桶限速、网卡比例控制、下载引擎与 B 站源 |
| `app/backup.py` | 网盘备份后端模块：只读 `BACKUP_STATUS_DIR`、写入 `BACKUP_REQUEST_DIR` |
| `app/auth.py` | 登录鉴权、2FA 转发/兜底与来源 IP 限速 |
| `app/index.html` | 单文件前端页面（原生 JS + 内联 CSS，无外部 CDN） |
| `app/login.html` | 登录页 |
| `Dockerfile` | 基于 `python:3.12-alpine` 构建，仅复制运行所需 5 个文件 |
| `compose.yaml` | `network_mode: host`、`read_only: true`、256 MB 内存上限、日志轮转 |

## NAS 部署步骤

1. 在 NAS 上创建项目目录（如 `/volume1/docker/downlink`），上传 `app/`、`Dockerfile`、`compose.yaml` 并创建可写的 `data/` 子目录。
2. 复制 `.env.example` 为 `.env`，根据需要修改：
   ```dotenv
   WEB_PORT=8686
   WEB_ALLOWED_USER=admin
   DSM_URL=http://127.0.0.1:5000
   ```
3. 启动容器：
   ```sh
   sudo docker compose up -d --build
   sudo docker compose logs -f --tail=50
   ```
4. 在局域网或 Tailscale 下访问 `http://<NAS-IP>:8686/` 使用群晖账号登录。

> **安全边界**：服务内置来源网段白名单（仅放行 RFC1918 私有地址、`100.64.0.0/10` Tailscale 网段及 `127.0.0.0/8` / `::1`），非内网来源直接返回 `403`。请勿将其暴露到公网或挂载于公网反向代理之后。

### 更换局域网与 DSM 防火墙
程序内不写死任何固定局域网 IP 或子网段；更换局域网或调整端口时，只需在群晖 **DSM 防火墙** 中放行对应内网网段对 `8686`（或自定义 `WEB_PORT`）的访问，并通过新的内网或 Tailscale 地址访问即可（若多网卡名称变化，在网页“统计网卡”中重新选择或保持 `auto`）。

## 主要功能说明

### 比例模式与预估上行联动
- **比例计算**：基于 `/proc/net/dev` 统计网卡自每日重置时刻起的累计 TX/RX 增量，目标下行 = `target_ratio × 当日 TX`，带 97% 滞回阈值防止在临界点频繁启停连接。
- **预估上行联动（`source=auto`）**：默认读取 `backupctl` 写入的 `/backupctl/status/overview.json`，按今晚实际上传窗口及近 7 晚实测平均上传速度提前平滑分摊下行；调度器离线或状态过期时自动回退为手动配置值（`manual_fallback`）。

### 网盘备份接口（`/api/backup/*`）
- `GET /api/backup/overview` / `packages` / `runs` / `speed` / `tree` / `storage` / `health` / `schedule` / `log` / `batches` / `uplink`
- `POST /api/backup/request`：写 `<id>.json.tmp` 后原子重命名为 `<id>.json`，由宿主机 `backupctl` 每 10 秒轮询执行并返回回执（`GET /api/backup/request/<id>`）。
- 若未挂载 `/backupctl/status` 与 `/backupctl/requests`，仅 `/api/backup/*` 返回缺失或未连接提示，下行流量模块完全不受影响。

### 凭据与数据持久化
- `data/config.json`：运行配置（不含任何登录凭据）。
- `data/stats.json`：当日累计、网卡基线与历史小时数据。
- `data/bili_auth.json`、`data/web_sessions.json`：均以 `0600` 权限保存在本地数据卷，绝不出现在配置接口、状态接口或日志中。

## 本地测试

所有测试均在 `127.0.0.1` 本地回环与假服务端下运行（含速率控制与假 B 站流媒体集成测试，完整运行耗时约 1.5 - 2 分钟）：

```sh
cd web-downlink
python -m unittest discover -s tests -v
python -m py_compile app/*.py
```

若本机无 `/proc/net/dev`（例如 Windows 开发环境），网卡比例相关功能会自动降级为 `ratio_available=false` 并通过对应降级路径测试。
