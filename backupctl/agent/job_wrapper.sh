#!/bin/sh
# 任务包装：调度器和兜底脚本都通过它启动打包/上传。
#
# 锁归这一层，不归调度器：
#   - 用 state/<kind>.lock 做非阻塞互斥；拿不到（flock 退出 1）= 同类任务正在启动或
#     正在跑 → 退出 200（让位）；
#   - 锁由本进程持有到任务结束（含被杀），**不传给 run_job.sh 及其子进程**（子 shell 里
#     先关闭 fd，见最后一段），所以不会被 docker 客户端、tee 等残留进程拖着不放；
#   - 调度器进程崩溃、重启、写状态文件失败都不影响互斥。
# 启动前还查一次同类容器（DSM 任务 15/手动/Docker 里残留的），在跑也退出 200。
# docker 查询失败（超时/报错）、PATH 里没有 timeout、flock 本身故障（锁文件打不开、
# flock 返回的不是"锁被占"的 1）都按"不确定"处理：不启动、退出 201，日志里写明原因。
# 200/201 是这一层保留的退出码（run_job.sh 正常只会返回 0/1/2/137 之类）；兜底脚本
# 会把 200 翻成 0（让位不算错）、201 翻成 1（让 DSM 出错通知提醒）。
#
# 信号：收到 TERM/INT/HUP 时把同一个信号转发给 run_job.sh 那个子进程，等它收尾
# （默认最多 120 秒，BACKUPCTL_STOP_GRACE 可调），**期间继续持锁**；超时才自己退出。
# SIGKILL 无法处理：锁随本进程释放、任务可能还在跑，残余风险见 README 11.6。
#
# 启动标记（M3 第四轮）：**所有预检通过、即将运行 run_job.sh 的那一刻**，原子写
# `$ROOT/state/<kind>.started`（先写 .tmp 再 mv），内容是 token / 本进程 pid / 时间。
# 调度器只在"标记里的 token == 它这次给的 token"时才算任务真的启动了；锁被占、
# 容器在跑、退出码都不能用来推断启动。没有令牌（兜底/手动直接调）也写，token 为空。
# 任务结束时不删标记（下次启动覆盖）。
#
# 用法：job_wrapper.sh <upload|pack> [run_job.sh 的参数…]
#
# 可用环境变量覆盖（测试/特殊部署用）：
#   BACKUPCTL_ROOT       调度器根目录（默认本脚本上一级）
#   NASBACKUP_DIR        nasbackup 目录（默认 /volume1/docker/nasbackup）
#   BACKUPCTL_LOG        日志（默认 <root>/agent.log）
#   BACKUPCTL_LAUNCH_TOKEN 调度器给的启动令牌（写进启动标记；没有就写空）
#   DOCKER_BIN           docker 路径（默认 /usr/local/bin/docker，找不到就用 PATH 里的）
#   BACKUPCTL_DOCKER_TIMEOUT  docker ps 超时秒数（默认 10）
#   BACKUPCTL_TIMEOUT_BIN  timeout 命令（默认 PATH 里的 timeout；没有就退出 201）
#   BACKUPCTL_STOP_GRACE  收到 TERM/INT/HUP 后等任务进程退出的秒数（默认 120）
set -u

# PATH 固定（11-25 事故）：调度器/兜底经 sudo 或 DSM 任务拉起时 PATH 可能只有
# /usr/bin:/bin:/usr/sbin:/sbin（没有 /usr/local/bin 里的 docker），这里统一固定。
# timeout/flock/python3 在 /usr/bin，docker 在 /usr/local/bin，两条路径都必须有。
# BACKUPCTL_PATH 只给测试/特殊部署覆盖用（本机没有 flock 等命令时）；
# 部署时不要设置，固定值里包含 /usr/local/bin（docker）和 /usr/bin（timeout/flock/python3）。
PATH="${BACKUPCTL_PATH:-/usr/local/sbin:/usr/local/bin:/usr/syno/sbin:/usr/syno/bin:/usr/sbin:/usr/bin:/sbin:/bin}"
export PATH

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT="${BACKUPCTL_ROOT:-$(dirname "$HERE")}"
NASBACKUP_DIR="${NASBACKUP_DIR:-/volume1/docker/nasbackup}"
LOG="${BACKUPCTL_LOG:-$ROOT/agent.log}"
DOCKER="${DOCKER_BIN:-/usr/local/bin/docker}"
[ -x "$DOCKER" ] || DOCKER=docker
DOCKER_TIMEOUT="${BACKUPCTL_DOCKER_TIMEOUT:-10}"
TIMEOUT_BIN="${BACKUPCTL_TIMEOUT_BIN:-timeout}"
STOP_GRACE="${BACKUPCTL_STOP_GRACE:-120}"
LAUNCH_TOKEN="${BACKUPCTL_LAUNCH_TOKEN:-}"

YIELD_CODE=200          # 让位：锁被占 / 同类容器在跑（没启动）
UNSURE_CODE=201         # 不确定：docker 查询失败 / 没有 timeout / flock 故障（没启动）

KIND="${1:-}"
if [ "$#" -ge 1 ]; then shift; fi

case "$KIND" in
    upload) SERVICE=uploader ;;
    pack)   SERVICE=packer ;;
    *)
        echo "usage: $0 <upload|pack> [args...]" >&2
        exit 2
        ;;
esac

RUN_JOB="$NASBACKUP_DIR/run_job.sh"
LOCK="$ROOT/state/$KIND.lock"
STARTED="$ROOT/state/$KIND.started"
# 第五轮：每次启动另写一份按令牌命名的标记，别的启动（如兜底，令牌为空）覆盖不到它。
# 令牌只接受 4–64 位十六进制，其他值当作没有令牌（不写按令牌命名的文件）。
STARTED_TOKEN_FILE=
case "$LAUNCH_TOKEN" in
    *[!0-9a-f]*|"") ;;
    *) [ "${#LAUNCH_TOKEN}" -ge 4 ] && [ "${#LAUNCH_TOKEN}" -le 64 ] \
           && STARTED_TOKEN_FILE="$STARTED.$LAUNCH_TOKEN" ;;
esac

# 辅助命令（date/tee/sleep/tr…）一律不继承锁 fd 8：否则一个卡住的 tee 就能把锁拖住。
log() {
    printf '[wrapper] %s %s\n' \
        "$(date '+%Y-%m-%d %H:%M:%S' 8>&- 2>/dev/null)" "$*" | tee -a "$LOG" 8>&-
}

# 启动标记：预检都过了、马上要跑任务时才写。先写 .tmp 再 mv，调度器不会读到半份。
write_started() {
    started_tmp="$STARTED.tmp.$$"
    {
        printf 'token=%s\n' "$LAUNCH_TOKEN"
        printf 'pid=%s\n' "$$"
        printf 'at=%s\n' "$(date '+%Y-%m-%d %H:%M:%S %z' 8>&- 2>/dev/null)"
    } >"$started_tmp" 8>&- 2>/dev/null || { rm -f "$started_tmp" 8>&- 2>/dev/null; return 1; }
    if [ -n "$STARTED_TOKEN_FILE" ]; then
        # 先写按令牌命名的那份（调度器确认只认它），再更新通用的那份（展示用）。
        cp "$started_tmp" "$STARTED_TOKEN_FILE.tmp.$$" 8>&- 2>/dev/null \
            && mv -f "$STARTED_TOKEN_FILE.tmp.$$" "$STARTED_TOKEN_FILE" 8>&- 2>/dev/null \
            || { rm -f "$started_tmp" "$STARTED_TOKEN_FILE.tmp.$$" 8>&- 2>/dev/null; return 1; }
    fi
    mv -f "$started_tmp" "$STARTED" 8>&- 2>/dev/null \
        || { rm -f "$started_tmp" 8>&- 2>/dev/null; return 1; }
    return 0
}

# 任务还没起来就要退出时，收回本次的令牌标记，免得调度器把"没跑"当成"已启动"。
revoke_started() {
    [ -n "$STARTED_TOKEN_FILE" ] && rm -f "$STARTED_TOKEN_FILE" 8>&- 2>/dev/null
    return 0
}

[ -f "$RUN_JOB" ] || { log "找不到 $RUN_JOB，本次不启动"; exit 1; }
if ! command -v flock >/dev/null 2>&1; then
    log "没有 flock，无法保证互斥，本次不启动（环境异常）"
    exit "$UNSURE_CODE"
fi
mkdir -p "$ROOT/state" 2>/dev/null
# 用子 shell 试写：重定向失败在 POSIX sh 里会让整个 shell 直接退出（`:` 是特殊内建），
# 那样就写不出 201 了。
if ! ( : >>"$LOCK" ) 2>/dev/null; then
    log "无法创建 $LOCK，无法确认锁状态，本次不启动"
    exit "$UNSURE_CODE"
fi

# 1) 非阻塞拿锁。flock 退出 1 = 锁被占（同类任务正在启动/在跑，正常让位）；
#    其他非零 = flock 本身出错（不确定），不能当成"有人在上传"。
exec 8>>"$LOCK"
flock -n 8
lock_rc=$?
if [ "$lock_rc" -eq 1 ]; then
    log "已有同类任务（$LOCK 被占用），本次不启动（让位）"
    exit "$YIELD_CODE"
fi
if [ "$lock_rc" -ne 0 ]; then
    log "flock 失败（退出码 $lock_rc，不是『锁被占』），无法确认锁状态，本次不启动"
    exit "$UNSURE_CODE"
fi

# 2) 同类容器在跑（DSM 任务、手动、或旧 wrapper 留下的）。直接取输出、保留退出码，
#    不要用管道，免得把 docker ps 的失败掩盖成"没有容器"。
#    没有 timeout 就不查：查不清的时候宁可让位，也不无界等待（201）。
if ! command -v "$TIMEOUT_BIN" >/dev/null 2>&1; then
    log "PATH 里没有 timeout，无法限制 docker ps 的等待时间，本次不启动（容器状态不确定）"
    exit "$UNSURE_CODE"
fi
names=$("$TIMEOUT_BIN" "$DOCKER_TIMEOUT" "$DOCKER" ps \
    --filter 'label=com.docker.compose.project=nasbackup' \
    --filter "label=com.docker.compose.service=$SERVICE" \
    --format '{{.Names}}' 2>&1 8>&-)
rc=$?
if [ "$rc" -ne 0 ]; then
    log "docker ps 失败（退出码 $rc：$names），无法确认容器状态，本次不启动"
    exit "$UNSURE_CODE"
fi
if [ -n "$names" ]; then
    log "已有 $SERVICE 容器在运行（$(printf '%s' "$names" | tr '\n' ' ' 8>&-)），本次不启动"
    exit "$YIELD_CODE"
fi

# 4) 跑任务：子进程关闭 fd 8（不继承锁），本进程持有锁直到任务结束。
#    放后台 + wait 才能收信号：收到 TERM/INT/HUP 就转发给任务进程、等它收尾（有上限），
#    期间锁一直在本进程手里。任务退出码原样返回（DSM 的"出错时通知"照旧）。
CHILD=
PREV_BG=
CHILD_DONE=0
CHILD_RC=
FORWARDED=0

on_signal() {
    sig="$1"
    if [ "$CHILD_DONE" -ne 0 ]; then
        log "收到 SIG$sig，任务已经结束（退出码 $CHILD_RC），直接退出"
        exit "$CHILD_RC"
    fi
    # 第六轮：`cmd &` 与 `CHILD=$!` 之间收到信号时，子任务其实已经起来了——
    # 用 $! 认出它（和 fork 前记下的 PREV_BG 不同才算），按"已有子任务"处理。
    if [ -z "$CHILD" ] && [ -n "$PREV_BG" ] && [ "$!" != "$PREV_BG" ]; then
        CHILD="$!"
    fi
    if [ -z "$CHILD" ]; then
        revoke_started
        log "收到 SIG$sig（任务还没开始），收回启动标记，包装进程退出"
        exit 143
    fi
    if [ "$FORWARDED" -ne 0 ]; then
        log "又收到 SIG$sig，任务进程 $CHILD 还没退出，继续等"
        return 0
    fi
    FORWARDED=1
    log "收到 SIG$sig，转发给任务进程 $CHILD，等它退出（最多 ${STOP_GRACE} 秒，期间继续持锁）"
    kill -"$sig" "$CHILD" 2>/dev/null
    waited=0
    while kill -0 "$CHILD" 2>/dev/null; do
        if [ "$waited" -ge "$STOP_GRACE" ]; then
            log "任务进程 $CHILD 在 ${STOP_GRACE} 秒内没有退出，包装进程先退出（锁随本进程释放，任务可能还在跑）"
            exit 143
        fi
        sleep 1 8>&- 2>/dev/null
        waited=$((waited + 1))
    done
    wait "$CHILD" 2>/dev/null
    rc=$?
    log "$KIND 结束（退出码 $rc，被 SIG$sig 打断）"
    exit "$rc"
}

# 先装 trap，再写启动标记、再起子进程：标记写好但子进程还没起来时收到 TERM，
# 处理函数会收回本次的令牌标记再退出（第五轮：否则调度器会把"没跑"当成"已启动"）。
trap 'on_signal TERM' TERM
trap 'on_signal INT' INT
trap 'on_signal HUP' HUP

# 3) 预检都过了：原子写启动标记（调度器只认按令牌命名的那份），再跑任务。写不出来就
#    不启动：没有标记，调度器会当作"没启动"，与其两边对不上，不如这里就退 201。
if ! write_started; then
    revoke_started
    log "无法写启动标记 $STARTED，无法确认启动，本次不启动"
    exit "$UNSURE_CODE"
fi

log "开始 $KIND（锁 $LOCK）：sh $RUN_JOB $KIND $*"
# 先起一个空后台命令，让 $! 一定有值（NAS 的 sh 是 bash，set -u 下 ${!:-} 会报未绑定）。
: 8>&- &
wait "$!" 2>/dev/null
PREV_BG="$!"
( exec sh "$RUN_JOB" "$KIND" "$@" ) 8>&- &
CHILD=$!

wait "$CHILD"
rc=$?
CHILD_RC="$rc"
CHILD_DONE=1
trap - TERM INT HUP
log "$KIND 结束（退出码 $rc）"
exit "$rc"
