#!/bin/sh
# backupctl 看门狗（DSM 任务计划“每小时”调用）：发现没在跑就拉起来。
#
# 判定方法：用 flock 试着锁 agent.lock；能锁上说明没有进程持有它 → 没在跑。
# 锁上后必须立刻释放，否则 start.sh 自己锁不到。
set -u

# PATH 固定：DSM 任务计划（sudo 拉起）的 PATH 不含 /usr/local/bin，见 start.sh 注释。
# BACKUPCTL_PATH 只给测试/特殊部署覆盖用（本机没有 flock 等命令时）；
# 部署时不要设置，固定值里包含 /usr/local/bin（docker）和 /usr/bin（timeout/flock/python3）。
PATH="${BACKUPCTL_PATH:-/usr/local/sbin:/usr/local/bin:/usr/syno/sbin:/usr/syno/bin:/usr/sbin:/usr/bin:/sbin:/bin}"
export PATH

DIR=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$DIR")
LOCK="$ROOT/agent.lock"

exec 9>"$LOCK" 2>/dev/null || exit 1
if flock -n 9; then
    exec 9>&-
    echo "[$(date '+%F %T')] backupctl 没在运行，拉起"
    sh "$DIR/start.sh"
else
    exit 0
fi
