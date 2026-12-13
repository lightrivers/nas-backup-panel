#!/bin/sh
# DSM 任务 20「网盘备份告警」：打印通知队列并清空。
#
# 调度器把通知文字写进 QUEUE（每行一条 "[红/黄] 标题：详情"），再触发本任务。
# 本脚本有意在有内容时 exit 1 —— 借 DSM 任务计划的"出错时通知"把 stdout
# 发到 DSM 通知中心和邮件；队列为空时 exit 0，不通知。
#
# 任务计划里建议：用户 root，脚本 sh /volume1/docker/backupctl/agent/notify_task.sh，
# 并勾选"发送运行详细信息/出错时通知"。
set -u

# PATH 固定：任务 20 由 DSM 拉起；本脚本只用到 sh 内建命令，固定 PATH 是为了
# 与其它入口一致，避免以后加命令时踩 sudo 没有 /usr/local/bin 的坑。
# BACKUPCTL_PATH 只给测试/特殊部署覆盖用（本机没有 flock 等命令时）；
# 部署时不要设置，固定值里包含 /usr/local/bin（docker）和 /usr/bin（timeout/flock/python3）。
PATH="${BACKUPCTL_PATH:-/usr/local/sbin:/usr/local/bin:/usr/syno/sbin:/usr/syno/bin:/usr/sbin:/usr/bin:/sbin:/bin}"
export PATH

QUEUE="/volume1/docker/backupctl/state/notify_queue.txt"

if [ -s "$QUEUE" ]; then
    cat "$QUEUE"
    : > "$QUEUE"
    exit 1
fi

exit 0
