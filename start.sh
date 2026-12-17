#!/usr/bin/env bash
# Run locally on ONE Linux machine. Docker owns the worker after the handshake.
set -euo pipefail
umask 077
fail() { printf '错误  %s\n' "$*" >&2; exit 1; }
[[ $# == 1 ]] || fail "用法  bash start.sh '<YYYY-MM-DDTHH:MM:SS+08:00>'"
at=$1
[[ "$at" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(Z|[+-][0-9]{2}:[0-9]{2})$ ]] ||
    fail "开始时间须包含日期、秒和时区，例如 2030-01-01T10:00:00+08:00"
start=$(date -d "$at" +%s) || fail "请在 Linux 上使用 GNU date 并检查时间格式"
end=$((start + 16 * 3600))
container=exchange-latency-$start
root="$HOME/latency-runs"
here=$(cd "$(dirname "$0")" && pwd -P)
image=docker.io/library/python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64
printf '统一开始  %s\n' "$at"
date -u -d "@$start" '+UTC 开始  %F %T'
date -u -d "@$end"   '+UTC 结束  %F %T（16 小时）'
(( $(date +%s) < start )) || fail "统一开始时间已过，请为所有机器指定同一未来时间"

command -v docker >/dev/null || fail "当前机器缺少 Docker"
security=$(docker info --format '{{json .SecurityOptions}}') || fail "当前账号无法使用本机 Docker"
user="$(id -u):$(id -g)"
if [[ "$security" == *rootless* ]]; then
    # Container root maps to the unprivileged host user in rootless mode.
    user=0:0
    linger=$(loginctl show-user "$(id -u)" -p Linger --value 2>/dev/null || true)
    [[ "$linger" != no ]] || fail "Rootless Docker 用户服务可能随注销退出，请先确保其持续运行"
    [[ "$linger" == yes ]] || echo "提示  请确认 Rootless Docker 在注销后仍运行"
fi
ntp=$(timedatectl show -p NTPSynchronized --value 2>/dev/null || true)
[[ "$ntp" != no ]] || fail "时钟未同步，请检查 NTP"
[[ "$ntp" == yes ]] || echo "提示  无法确认 NTP 状态，请检查时钟同步"
if systemctl is-active --quiet exchange-latency.service 2>/dev/null; then
    fail "已有系统采样服务正在运行"
fi
active=$(docker ps -q --filter label=local.exchange-latency=v2)
[[ -z "$active" ]] || fail "这台机器已有采样容器 ${active}，未重复启动"
if docker inspect --type container "$container" >/dev/null 2>&1; then
    fail "该时段已有容器，请查看 docker logs --tail 20 $container"
fi
while true; do
    printf '输入本机唯一名称（例如 n1）> ' >/dev/tty
    IFS= read -r node </dev/tty
    [[ "$node" =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]{0,47}$ ]] && break
    echo "请用 1 到 48 位英文字母、数字、点、横线、下划线，以字母或数字开头"
done

mkdir -p "$root"
[[ ! -e "$root/latest" || -L "$root/latest" ]] || fail "$root/latest 已存在且不是符号链接"
docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
(( $(date +%s) < start )) || fail "准备期间已超过开始时间，未启动"
run=$(mktemp -d "$root/$node-$start.XXXXXXXX")
data="$run/data"
mkdir "$data"
# Keep a per-run copy so another checkout cannot change a restarted worker.
cp "$here/scripts/exchange_latency.py" "$run/probe.py"
sha256sum "$run/probe.py" | cut -d ' ' -f1 > "$run/sha256"
printf '%s\n' "$container" > "$data/container"
printf '本次数据目录  %s\n' "$data"
db="/data/$node.sqlite3"
opts=(--user "$user" --env HOME=/data --read-only --cap-drop ALL
      --security-opt no-new-privileges
      --mount "type=bind,src=$run/probe.py,dst=/probe.py,readonly"
      --mount "type=bind,src=$data,dst=/data")
python=(python3 -I -B -u /probe.py)
# Initialize once. Every restart uses the same database, slots and deadline.
docker run --rm --network none "${opts[@]}" "$image" "${python[@]}" prepare \
    --root /data --node "$node" --start-at "$at" --hours 16
(( $(date +%s) < start )) || fail "初始化期间已超过开始时间，未启动"
docker run -d --restart on-failure:10 --stop-timeout 60 --name "$container" \
    --label local.exchange-latency=v2 --label "local.exchange-latency.node=$node" \
    "${opts[@]}" "$image" "${python[@]}" worker "$db"
for attempt in {1..15}; do
    if docker exec "$container" "${python[@]}" ready "$db" 2>/dev/null; then
        ln -s "$data" "$root/.latest-$start-$$"
        mv -Tf "$root/.latest-$start-$$" "$root/latest"
        echo "$node 已确认采样进程心跳，可关闭 SSH。"
        echo "进度  docker exec $container python3 -I -B /probe.py status $db"
        echo "日志  docker logs --tail 20 $container"
        echo "停止  docker stop $container"
        echo "恢复  docker start $container"
        echo "结果  $root/latest/"
        exit 0
    fi
    sleep 1
done
docker logs --tail 20 "$container" || true
fail "未确认心跳，请检查 docker inspect $container 及本次数据目录"
