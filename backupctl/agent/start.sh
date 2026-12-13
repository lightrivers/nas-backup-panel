#!/bin/sh
# backupctl 启动脚本（DSM 任务计划“开机触发”调用；也可以手工 sh start.sh 启动）。
#
# - flock 保证只有一份在跑；start.sh 退出后锁由后台 python 进程继承，仍然有效。
# - 输出重定向到 <root>/agent.log；调度器自己按 5 MB × 3 轮转（agent.log / .1 / .2）。
# - 前台调试：sh start.sh --foreground
set -u

# PATH 固定（11-25 事故）：DSM 任务计划经 sudo 拉起时 PATH 只有
# /usr/bin:/bin:/usr/sbin:/sbin，没有 /usr/local/bin，docker 就找不到了。
# 所有会被系统定时任务/兜底脚本拉起的入口都先固定这一串。
# BACKUPCTL_PATH 只给测试/特殊部署覆盖用（本机没有 flock 等命令时）；
# 部署时不要设置，固定值里包含 /usr/local/bin（docker）和 /usr/bin（timeout/flock/python3）。
PATH="${BACKUPCTL_PATH:-/usr/local/sbin:/usr/local/bin:/usr/syno/sbin:/usr/syno/bin:/usr/sbin:/usr/bin:/sbin:/bin}"
export PATH

DIR=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$DIR")
LOG="${BACKUPCTL_LOG:-$ROOT/agent.log}"
LOCK="$ROOT/agent.lock"
CONFIG="${BACKUPCTL_CONFIG:-$ROOT/config.json}"

mkdir -p "$ROOT/status" "$ROOT/state" "$ROOT/requests/done" "$ROOT/backups" 2>/dev/null || exit 1

PY=/bin/python3
[ -x "$PY" ] || PY=python3

run_agent() {
    exec 9>"$LOCK" || exit 1
    if ! flock -n 9; then
        echo "backupctl 已在运行（$LOCK 被占用），本次不启动"
        return 0
    fi
    cd "$DIR" || return 1
    exec "$PY" -u backupctl.py --config "$CONFIG" --root "$ROOT" >>"$LOG" 2>&1
}

start_background() {
    exec 9>"$LOCK" || return 1
    if ! flock -n 9; then
        echo "backupctl 已在运行（$LOCK 被占用），本次不启动"
        return 0
    fi
    cd "$DIR" || return 1
    nohup "$PY" -u backupctl.py --config "$CONFIG" --root "$ROOT" >>"$LOG" 2>&1 &
}

if [ "${1:-}" = "--foreground" ]; then
    run_agent
    exit 0
fi

# 后台常驻：python 进程继承 fd 9 上的 flock 锁；nohup 防止任务计划结束时被挂断
start_background
echo "backupctl 已在后台启动（配置 $CONFIG，日志 $LOG）"
