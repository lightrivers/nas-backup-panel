#!/bin/sh
# 兜底上传：兜底期 DSM 任务 12 调用它，代替直接调 run_job.sh upload。
#
# 互斥全部交给任务包装脚本 `agent/job_wrapper.sh`：
#   - wrapper 用 state/upload.lock（flock，持有到任务结束、不传给 run_job.sh）和
#     uploader 容器检查挡住重复启动；拿不到锁 / 容器在跑 → 退出 200（让位）；
#     docker 查询失败 / 没有 timeout / flock 故障 → 退出 201（不确定，没启动）；
#   - 调度器 Popen 的也是同一个 wrapper，所以调度器崩溃、重启、写状态失败都不影响互斥；
#   - 本脚本只加一把"防两份兜底同时进入"的锁（fd 9），**持有到 wrapper 返回**，
#     只对 wrapper 那次调用关掉 fd，别让 run_job.sh 继承。flock 退 1 = 另一份兜底在跑
#     （跳过，退 0）；flock 其他非零 = 自锁本身故障（退 1，让 DSM 报错提醒，不能静默跳过）。
#
# 退出码（翻译给 DSM）：
#   200 = 调度器/别人已在上传，正常让位 → 0（不触发 DSM"脚本异常"邮件）
#   201 = 容器状态不确定（docker 查询失败/没有 timeout/flock 故障），可能当晚没人上传
#         → 1（让 DSM 出错通知提醒）
#   其他 = run_job.sh 的退出码，原样返回（DSM 的"出错时通知"照旧生效）
#
# 可用环境变量覆盖（测试/特殊部署用）：
#   BACKUPCTL_ROOT  调度器根目录（默认本脚本上一级）
#   NASBACKUP_DIR   nasbackup 目录（默认 /volume1/docker/nasbackup）
#   BACKUPCTL_LOG   日志（默认 <root>/agent.log）
#   DOCKER_BIN      docker 路径（默认 /usr/local/bin/docker，找不到就用 PATH 里的 docker）
#   BACKUPCTL_DOCKER_TIMEOUT  docker ps 超时（默认 10 秒，传给 wrapper）
set -u

# PATH 固定（11-25 事故）：DSM 任务 12 由 sudo 拉起，PATH 里没有 /usr/local/bin，
# 直接用 docker 会 command not found。入口脚本统一先固定这一串。
# BACKUPCTL_PATH 只给测试/特殊部署覆盖用（本机没有 flock 等命令时）；
# 部署时不要设置，固定值里包含 /usr/local/bin（docker）和 /usr/bin（timeout/flock/python3）。
PATH="${BACKUPCTL_PATH:-/usr/local/sbin:/usr/local/bin:/usr/syno/sbin:/usr/syno/bin:/usr/sbin:/usr/bin:/sbin:/bin}"
export PATH

DIR=$(cd "$(dirname "$0")" && pwd)
ROOT="${BACKUPCTL_ROOT:-$(dirname "$DIR")}"
NASBACKUP_DIR="${NASBACKUP_DIR:-/volume1/docker/nasbackup}"
LOG="${BACKUPCTL_LOG:-$ROOT/agent.log}"
WRAPPER="$ROOT/agent/job_wrapper.sh"

# 辅助命令（date/tee）不继承自锁 fd 9，免得卡住的 tee 把防重入锁拖住。
log() {
    printf '[fallback] %s %s\n' \
        "$(date '+%Y-%m-%d %H:%M:%S' 9>&- 2>/dev/null)" "$*" | tee -a "$LOG" 9>&-
}

mkdir -p "$ROOT/state" 2>/dev/null

if ! command -v flock >/dev/null 2>&1; then
    log "没有 flock，无法防止两份兜底同时进入，本次不启动（请检查 DSM 环境）"
    exit 1
fi

if [ ! -f "$WRAPPER" ]; then
    log "找不到 $WRAPPER，无法兜底上传"
    exit 1
fi
if [ ! -f "$NASBACKUP_DIR/run_job.sh" ]; then
    log "找不到 $NASBACKUP_DIR/run_job.sh，无法兜底上传"
    exit 1
fi

# 防两份兜底同时进入。flock -n 的退出码要分开看（M3 第四轮）：
#   0 = 拿到了；1 = 锁被占（另一份兜底在跑，正常跳过）；
#   其他 = flock 本身出错（锁文件有问题、命令异常…），不能当成"另一份在跑"而静默跳过，
#   否则可能一整晚没人上传还没人知道 → 退 1，让 DSM 的"出错时通知"提醒。
# 锁文件打不开时 `exec 9>` 会让整个 shell 直接退出（POSIX sh 的行为），所以先单独试写。
LOCK="$ROOT/state/fallback_upload.lock"
if ! ( : >"$LOCK" ) 2>/dev/null; then
    log "无法创建 $LOCK，无法防止双起，本次不启动"
    exit 1
fi
exec 9>"$LOCK" 2>/dev/null || { log "无法打开 $LOCK，无法防止双起，本次不启动"; exit 1; }
flock -n 9
self_rc=$?
if [ "$self_rc" -eq 1 ]; then
    log "另一份兜底正在运行，本次跳过"
    exit 0
fi
if [ "$self_rc" -ne 0 ]; then
    log "flock 失败（退出码 $self_rc，不是『锁被占』），无法防止双起，本次不启动"
    exit 1
fi

log "兜底：交给任务包装（锁/容器检查在 wrapper 里）：sh $WRAPPER upload $*"
# 不用 exec：要把 wrapper 的退出码翻译给 DSM。自锁 fd 9 保持到 wrapper 返回，
# 只对这一次调用关掉（wrapper / run_job.sh 都看不到 fd 9）。
sh "$WRAPPER" upload "$@" 9>&-
rc=$?
case "$rc" in
    200) exit 0 ;;      # 让位（有同类任务在跑/启动）
    201) exit 1 ;;      # 不确定（docker 查询失败/没有 timeout/flock 故障）
    *)   exit "$rc" ;;  # run_job.sh 的真实退出码
esac
