# Exchange Latency Probe

在多台候选 Linux 服务器上，按相同的 UTC 时间窗口测量 Gate、Binance、Lighter、Hyperliquid 和 Ondo Perps 的公开 API 延迟。程序只运行在当前机器，不登录交易账户，不发订单，不读取交易密钥，也不会连接其他测试机。数据和报告保留在本地。

## 每台机器运行一次

准备 Linux、Bash、Git、GNU coreutils 和本地 Docker Engine。当前登录用户需要能直接运行 `docker info`，脚本不会请求管理员密码。机器需能访问 GitHub、Docker Hub 和交易所的公开 API，支持 IPv4，并已校时。每台建议预留至少 200 MB 数据空间，另计镜像空间。

先确定一个所有机器共用的未来时间，建议预留 15 分钟以上用于拉取和启动。将下方 `START` 换为该时间，例如 `2030-01-01T09:00:00+08:00` 或 `2030-01-01T01:00:00Z`。通过 SSH 逐台登录，粘贴同一段命令。

```bash
START='<共同的未来时间，包含时区>'
D=$(mktemp -d "$HOME/probe.XXXXXXXX") &&
git clone -q --depth 1 -b v1.0.0 https://github.com/yfsper233/exchange-latency-probe.git "$D" &&
bash "$D/start.sh" "$START"
```

每台只输入一个不同的名字，例如 `n1`、`n2`、`n3`、`n4`。Git 签出版本标签时显示 detached HEAD 属于预期行为。启动脚本会显示 UTC 起止时间，在独立目录保存采样程序和数据库，启动 [Docker 后台容器](https://docs.docker.com/reference/cli/docker/container/run/#detached-mode--d---detach)，确认心跳后提示可以断开 SSH。程序等到统一时间才开始访问交易所，采样窗口固定 **16 小时**。准备时已经错过开始时间的机器会拒绝启动。

### 检查进度与恢复

启动成功时会打印可直接使用的命令。重新登录同一账号后，也可以这样查看最近五分钟的进度。

```bash
C=$(cat "$HOME/latency-runs/latest/container")
docker logs --tail 20 "$C"
docker exec "$C" sh -c 'python3 -I -B /probe.py status /data/*.sqlite3'
```

开始前会显示 `No elapsed sample window yet.`。提前结束用 `docker stop "$C"`。截止时间前恢复用 `docker start "$C"`。运行期间请保留容器和本次结果目录。

- 使用固定摘要的官方 Python 3.12 镜像，无需在宿主机安装 Python。容器采用 Docker 默认网络，建议各机保持相同的网络模式。
- 主进程异常退出时使用 [on-failure:10](https://docs.docker.com/engine/containers/start-containers-automatically/)。重启后继续写同一数据库，保留原截止时间，不追补空档。关机或 Docker 服务重启后请检查容器，必要时手动恢复。[Rootless Docker](https://docs.docker.com/engine/security/rootless/tips/) 需确保用户注销后守护进程仍运行。
- 各连接单独重连、超时和退避。HTTP 429 至少等待 60 秒并遵守更长的 Retry-After。HTTP 400、401、403、418、451 会暂停该入口。请遵守交易所的访问和速率限制。

## 看哪些数据

完成后查看 `~/latency-runs/latest/`。目录里有按机器命名的 SQLite 原始数据、总体报告 `summary.csv`、按 UTC 小时统计的 `hourly.csv`，以及有请求时按对端 IP、CDN、节点、缓存状态分组的 `routes.csv`。这些文件包含机器标签、时间、公开服务器 IP 等信息，请勿提交到公开仓库。

收齐各台已结束的 `.sqlite3` 文件后，可在有 Python 3.8+ 的 Linux 或 macOS 上，在仓库根目录重新统计共同时间窗。每个文件须有不同的机器名、相同的目标集合。

```bash
python3 -I scripts/exchange_latency.py report results/*.sqlite3 --out compare
```

先按同一目标、同一请求类型比较成功率 `ok_pct`、漏采 `missing` 和最长连续未成功时长 `max_missed_s`。再比较 P50、P95、P99、P99.9、`jitter_p95` 和最差小时。分位数对成功样本做线性插值。抖动为相邻采样槽的绝对耗时差，跳过空档和长连接切换。漏采可能来自退避、拒绝或停机，不能直接按网络丢包解读。

| 目标 | WebSocket 公开请求 | HTTPS 请求 |
|---|---|---|
| Gate 现货与永续 | 共用交易入口的 spot.ping、futures.ping | 现货时间、BTC_USDT 合约 ticker |
| Binance 现货与永续 | 行情订阅列表，另测交易 WS API 的 time、ticker.price | 现货及永续时间 |
| Lighter | 只读行情流和 /stream 分别测应用心跳 | 市场 1 的 orderBookOrders |
| Hyperliquid | ping，另测 WS post → info → BTC l2Book | POST /info 公开盘口 |
| Ondo Perps | 应用心跳 | BTC-USD.P 深度 |

- `ws` 每 2 秒、`ws_api` 每 5 秒测一次应用层往返。每 10 秒在同一连接上发协议 Ping，匹配 Pong 后记录 `ws_ping` 或 `ws_api_ping`。
- `rest` 每 5 秒测一次，从请求发出到读完响应，优先复用连接。`warm_n`、`warm_p50` 和 `warm_p99` 只看复用成功样本。`cold` 每分钟建一次新连接，包含解析、建连和响应处理。
- TCP 建连和 Linux TCP_INFO 反映到 TCP 终止点的路径。CloudFront、Cloudflare 等标记支持判断接入情况，缓存命中时不能推断回源时延。
- 只有同一次成功请求提供有效的 [Gate 进出时间戳](https://www.gate.com/docs/developers/apiv4/en/) 才计算 `gateway_ms`，按样本从请求 RTT 扣除该区间得到 `outside_ms`。后者还可能包括代理、客户端和传输时间。缺少证据时留空。公开请求不能测得下单鉴权、风控、撮合或成交确认的完整延迟。

## 离线测试

```bash
bash -n start.sh
python3 -I -B -m unittest discover -s tests -v
```

需要在前台短测时，可运行 `python3 -I scripts/exchange_latency.py run --node demo --seconds 90`。该命令会直接访问上表的公开接口，关闭终端会影响运行。
