# HTTP 压测

[项目首页](../../README.md) · [HTTP 模块](../../modules/http/README.md) · [性能报告索引](../../docs/README.md#按问题查性能报告) · [原始数据](../../docs/benchmarks/)

首次运行可以从[准备程序](#准备)和[纯回环运行](#纯回环运行)开始。若只想确认路由和协议是否可用，先用 [HTTP 快速开始](../../modules/http/README.md#快速开始)发送单个请求。

| 想验证什么 | 对应场景 |
| --- | --- |
| 请求解析、上传和下载 | [场景与协议](#场景与协议) · [大文件与流水线](#大文件上传和-http1-流水线) |
| 处理器或阶段改动对尾延迟的影响 | [阶段执行与换代](#http-阶段执行与换代) · [固定速率与积压](#固定速率与积压) |
| Windows HTTP/3 集中上传和旧版首次升级 | [复测方法与结果](../../docs/http3-upload-cutover.md) · [双后端入口](quic-ingress/README.md) |
| Windows HTTP/3 同址直连升级 | [旧端兼容补丁与命令](upgrade/legacy/README.md) · [持续建连和集中上传结果](../../docs/http3-direct-upgrade.md) |
| 代理连接复用和跨机吞吐 | [Linux 分机运行](#linux-分机运行) · [连接池诊断](#linux-反代连接池诊断) |
| 结果是否可比 | [网络损伤矩阵](#网络损伤矩阵) · [测量口径](#测量口径) |

## HTTP/3 迁移与 0-RTT 互通测试

在 Linux 回环地址上启动 Maia，启用 v3、`http3_zero_rtt = true` 和默认 TLS 会话配置。使用单个 worker，允许主机名 `localhost`，让 `GET /` 返回固定的 200 响应，正文不超过 1 MiB。测试只接受 IPv4 回环目标，允许自签名测试证书。在仓库根目录运行以下命令。

```sh
cd tools/http-load
AEG_MAIA_H3_MIGRATION_ADDR=127.0.0.1:9443 \
AEG_MAIA_H3_0RTT_ADDR=127.0.0.1:9443 \
CGO_ENABLED=0 go test -count=1 -v -run '^TestH3(Migration|ZeroRTT)$' .
```

- `TestH3Migration` 仅在 Linux 编译。同一连接先更换源端口，再切换到 `127.0.0.2`，检查两次路径验证和三次请求的响应。多 worker 场景可以只设置迁移测试的地址。
- `TestH3ZeroRTT` 取得票据后重连，首个 ClientHello 携带 P-384 密钥份额以避免 HelloRetryRequest。测试在放行服务端握手包前观察到请求流 0 的 0-RTT 数据，并核对会话恢复、早期数据接受、包确认和 HTTP/3 响应。

未设置对应环境变量的测试会跳过。使用 `-count=1` 可避免复用 Go 测试缓存。

**跨队列迁移与排空**　Linux 上还可以用独立测试启动两个 worker 和两个 UDP 队列。测试用进程 ID 验证换端口后的流量确实到达另一队列，确认原连接仍由原 worker 处理。随后在三条各 128 KiB 的响应仍在传输时，分别执行优雅停机、重载切换到 TCP、同址重载，逐条核对响应并等待旧 worker 退出。使用绝对路径指定 Maia 程序，在 `tools/http-load` 下运行。

```sh
AEG_MAIA_TEST_BIN=/absolute/path/to/aeg-maia go test -count=1 -v -run '^TestH3MigrationDrain$' ./reload
```

## HTTP 阶段执行与换代

[HTTP 阶段引擎对比](../../docs/http-phase-engine.md#如何复测) 使用 [phases.py](phases.py) 在相同 CPU 分配下交替运行重构前后的二进制。另有 [HTTP/3 换代测试](reload/h3_linux_test.go)，让上游阻塞原连接上的并发流，新连接收到新代响应后再放行旧流。

[尾延迟与上传复测](../../docs/http-phase-tail.md)使用 [tail.py](tail.py)。在独立 Linux 回环环境中准备同一 Go 客户端 `client` 和两个服务端程序 `before`、`optimized`。`focus` 还需要初次重构的 `phase`。在该目录或通过 `--bin` 指定目录运行。

```sh
python3 tail.py --bin /lab --suite focus --rounds 8 --ms 2000 >focus.csv
python3 tail.py --bin /lab --suite coverage --rounds 4 --ms 1500 >coverage.csv
python3 tail.py --bin /lab --suite h3-tail --rounds 8 --ms 2200 >h3-tail.csv
python3 tail.py --bin /lab --suite h3-cpu --competitors 3 --rounds 8 --ms 1500 >h3-cpu.csv
```

- `focus` 测 HTTP/1 4 KiB POST 闭环和 HTTP/2、HTTP/3 GET 定速 10000 次/秒。每四轮平衡一次各版本的执行位置和相邻次序。`repeat` 从 `before` 启动独立进程并重新建连，供估计同一二进制的波动。
- `coverage` 补齐三个协议的 GET、4 KiB POST 在闭环和定速下剩余九组负载。成对交替运行 `before` 和 `optimized`。
- [`h3-tail`](../../docs/http3-phase-tail.md) 只比较 HTTP/3 闭环 GET、闭环 4 KiB POST 和每秒 10000 次 4 KiB POST。使用重构前的 `before` 和本轮的 `optimized`，交替先后次序。
- [`h3-cpu`](../../docs/http3-competition.md) 只测 HTTP/3 闭环 4 KiB POST。交替启动 `before` 和 `optimized`，共用 `client`，每次建立 4 个连接，每个连接 4 路并发，校验两字节响应。需至少 3 个可用 CPU。首个 CPU 运行 Worker 及 `--competitors` 个持续占用 CPU 的普通优先级进程，后两个运行客户端。竞争进程覆盖全部轮次，退出时回收。默认 0 个，仅在隔离的压测环境中增加。记录的 `UdpOutDatagrams` 包括同一网络命名空间内两端的发包量。
- `main_runqueue_ns`、`main_slices` 是窗口两端 Linux `/proc/<pid>/task/<pid>/schedstat` 的差，统计所有 Worker 主线程在运行队列中等待的纳秒数和运行次数。等待不含主动休眠，宿主机未调度虚拟 CPU 的时间也无法靠这个指标完整区分。字段值为零时请检查内核是否提供调度统计。
- `p99_us` 从实际发起请求开始计时。`planned_p99_us` 从预定到达开始计时，包含前次请求阻塞和客户端调度时间。`planned_tail_*` 仅分解按计划耗时排序的慢请求。各分位值对应的请求可能不同，不能直接相减分解耗时。
- [固定速率与积压](#固定速率与积压)中的 `serial_blocked_mean`、`pool_blocked_mean`、`ready_mean` 和 `unstarted_mean` 也写入 `phases.py` 和 `tail.py` 的定速 CSV，配合 `in_flight_mean` 和 `backlog_mean` 查看。旧客户端缺少的新增指标留空，不能按零计入统计。

## 场景与协议

单独复测 Linux 固定 CPU 的反代上传时，可用 [pinned-upload.sh](pinned-upload.sh)。它在压测客户端预热完成后采集各 worker 的连接分布，在计时窗口两端采集 CPU 计数。环境、命令及结果见[绑核上传复测](../../docs/linux-performance.md#linux-pinned-upload)。

`run.py` 只对容器本地的 Maia 实例发请求。明文 HTTP/1.1 反代也可用 Go 程序[分机运行](#linux-分机运行)。`inline` 直接访问明文 HTTP/1.1 内联路由，`h1` 通过 HTTP/1.1 反代访问定长上游，`tls`（HTTPS HTTP/1.1）、`h2` 和 HTTP/3 命中内联路由。默认均校验 200 和两字节正文 `ok`。用 `off` 和 `on` 在相同 HTTP/3 负载下比较合并开关。两种协议的服务路径不同。分别参见 [HTTP/1 与 HTTP/2 实测](../../docs/http-measurements.md)和 [HTTP/3 高并发压测](../../docs/http3-performance.md#http-concurrency)。

模拟上游（`-proto origin`）使用每条连接独立的缓冲区读取请求行和请求头，分片跳过超长请求头，所有连接共用只读响应。这样可以减少逐请求分配和上游垃圾回收对回环压测的影响。比较代理版本时应固定模拟上游和压测客户端的二进制，单独更换上游的试验应另列结果。

## 准备

在 Linux 仓库根目录装配 Release 程序，并用 Go 1.22 构建独立的压测客户端。两个服务端程序必须能在目标容器中运行。使用交叉编译时将对应架构的程序复制到同一目录即可。

```sh
set -eu
out="$PWD/target/http-load"
mkdir -p "$out"
for plan in default https; do
    cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build \
        --plan "builds/$plan.toml" --output-dir "target/assembled/$plan" --release
    cp "target/assembled/$plan/target/release/aeg-maia" "$out/load-$plan"
done
(cd tools/http-load && CGO_ENABLED=0 go build -mod=readonly -o "$out/client" .)
cp tools/http-load/*.py "$out/"
```

## bj-02 静态文件压测

在 bj-02 同机测试 1 KiB 静态文件时，日常回归用 16,000 RPS，容量验证用 20,000 RPS，观察积压恢复用 22,000 RPS。每档 512 条固定串行连接、4 个 worker、15 秒，Maia 与 Nginx 逐个运行，选档各测 3 轮。保留 200,000 RPS 作为过载对照。见[选档依据](../../docs/http-static.md#http-static-bj-parameters)和[每档六组的稳定性复测](../../docs/http-static.md#http-static-bj-deadline)。这些实验到点停发，使用单独的发压器副本，窗口后只收取在途响应。

这组参数用于同机静态文件测试。下文分机反代的目标速率与测试方法保持不变。

## Linux 分机运行

在 ARM64 Linux 上对比静态构建时，可按[装配说明](../../docs/module-assembly.md#linux-arm64-静态构建的读钟优化)生成优化版。保留原版，固定客户端、上游、IRQ、接收分流和每个 worker 的连接池上限，只替换反代可执行文件。[持续处理能力报告](../../docs/http-proxy-baselines.md#http-proxy-capacity-linux)列出了 20 万 RPS 持续 15 秒的逐轮结果。

示例在隔离测试网内使用三台 Linux 节点。压测端 `10.77.1.1` 和上游 `10.77.2.2` 各用 2 vCPU 和同一份 `client`。反代用 4 vCPU，分别经 `10.77.1.2` 和 `10.77.2.1` 接入两段网络。三台虚拟机若共用宿主，物理 CPU 竞争仍可能影响结果。

`-target` 仅用于 `-proto h1`，`-origin-listen` 仅用于 `-proto origin`，默认值分别为 `127.0.0.1:9843` 和 `127.0.0.1:9844`。两者均要求回环或私有 IPv4 字面量和非零端口。仅在获准压测的网络中使用，限制上游只接受反代访问。示例的 8080 和 8443 均使用明文 HTTP/1.1。

先在上游执行以下命令，等它输出 `ready`。

```sh
GOMAXPROCS=2 ./client -proto origin -origin-listen 10.77.2.2:8443
```

在反代节点保存以下 `load.toml`，用 `./load-default run -c load.toml` 启动，等 4 个 worker 就绪。

```toml
[process]
workers = 4
pid_file = "maia.pid"
drain_timeout_ms = 500

[modules.http]
listen = [{ address = "10.77.1.2:8080" }]
access_log = false
max_connections = 2048
max_connections_per_ip = 2048
idle_timeout_ms = 30000
proxy_max_in_flight = 2048
proxy_pool_max_idle = 128

[[modules.http.routes]]
path = "/bench"
proxy_pass = "10.77.2.2:8443"
proxy_max_in_flight = 2048
```

最后在压测端启动 512 条连接，每秒计划 20 万次请求，持续 15 秒。

```sh
GOMAXPROCS=2 ./client -proto h1 -target 10.77.1.2:8080 -c 512 \
    -rate 200000 -duration 15s -stall-probe -window-only
```

压测端输出 `ready` 表示预热完成。采集三端计数器初值后输入 `go` 并回车。收尾结束输出 `done` 时连接仍保持打开，采集终值后输入 `quit` 并回车，最后一行是 JSON。两次同步均按换行放行。核对 `scheduled = ok = 3000000`、`errors = unsent = 0`，按[固定速率与积压](#固定速率与积压)解读截止快照。测完停止反代和上游，清理临时文件。

`-window-only` 需配合 `-stall-probe`、正速率和不超过 120 秒的计时窗口。成功轮次的 `timeline_ms` 仅覆盖窗口内的计划、发起和完成数，恰在截止时发起的请求不计入，恰在截止时完成的计入最后一桶。该模式省略 `slow_requests`，延迟分位数和 `ok` 仍包括收尾。直接调用 Go 程序不会启动 Python 唤醒探针。

### HTTP/1.1 定速请求派发

参见[Linux 三机对照与逐请求日志](../../docs/http-proxy-baselines.md#http-proxy-stages-linux)。该报告分开比较了代理调度变化与压测端派发变化。

[Linux 反代 CPU 和积压复测](../../docs/http-proxy-linux.md#http-proxy-kernel-linux)另有固定反代二进制的派发对照。比较两种派发时，请同时看 `backlog_mean` 和 `serial_blocked_mean + pool_blocked_mean`。共享派发中第一项等待恒为零，等候领取的计划仍属于积压。

上面的 Go 客户端默认使用 `-h1-dispatch=fixed`。要单独观察慢连接对后续请求的影响，保持反代、上游、客户端二进制和其他参数相同，再运行一轮共享派发。照常在 `ready` 和 `done` 后分别输入 `go` 和 `quit`。

```sh
GOMAXPROCS=2 ./client -proto h1 -target 10.77.1.2:8080 -c 512 \
    -rate 200000 -duration 15s -stall-probe -window-only -h1-dispatch=shared
```

两种模式共用从 0 开始的全局序号，第 `k` 个计划的偏移为 `floor(k × 1,000,000,000 / rate)` 纳秒。每条连接始终串行收发。结果中的 `h1_dispatch` 标明派发模式。

- `fixed` 将序号 `k` 固定分给编号 `k % c` 的连接。上例中连接 0 依次处理序号 0、512、1024，相邻计划间隔 2.56 ms。前序响应变慢时，后续请求会在该连接上等待，即使其他连接空闲也不能接手。
- `shared` 让每条空闲连接原子领取下一个全局序号。若计划时刻未到，连接持有该序号并等待，到点后才可发起。已领取的请求不会转交给另一条连接。未领取的计划可由先空闲的连接处理，实际发起或完成顺序可能与领取顺序不同。时间线和计划延迟都按实际领取的序号重建。窗口结束后仍继续执行剩余计划。请求失败会消耗该序号，客户端停止在该连接上派发，其他连接可继续领取新序号，但不会重试失败请求。

`shared` 仅适用于直接运行 Go 客户端的明文 HTTP/1.1 定速 GET（`-proto h1`、`-rate > 0`、`-upload-bytes 0`、`-pipeline 1`）。适合可在任意连接执行的独立请求。需要保持会话顺序或各连接固定到达率时使用 `fixed`。`run.py` 保持默认派发。比较反代版本时应固定派发模式，单独报告切换模式的影响。共享派发可能改变不同连接和 worker 承担的请求量，积压下降不能直接折算成反代吞吐提升。

### 临时分散反代网卡中断和接收处理

仅在独占的 4 vCPU Linux 测试虚拟机内使用 [split_rx.py](split_rx.py)。先核对 `/proc/interrupts` 与两张网卡的 `/sys/class/net/<接口>/device`，把示例的接口和 IRQ 换成实际值。工具只支持各有一个独立 IRQ、单收发队列的 virtio-net 设备，要求 CPU 0–3 全部在线。

```sh
python3 split_rx.py eth0 14 eth1 15
python3 split_rx.py eth0 14 eth1 15 -- sleep 60
```

第一行只预览。第二行需写入权限，在子命令期间把两个 IRQ 分别交给 CPU 0、1，并将两张卡的 `rx-0/rps_cpus` 设为十六进制 `c`，让 CPU 2、3 分担接收处理。在这 60 秒内从另一终端运行一轮压测。工具在子命令前后校验实际 IRQ 亲和性和 RPS 掩码，退出、报错或收到 SIGINT、SIGTERM 时尝试恢复原值。请保留预览，遇到强制终止或恢复失败时人工核对。工具不调整 irqbalance 等服务，避免其他程序同时改写这些设置。分散中断不能保证独占宿主物理核心。

要单独比较接收分流的 CPU 成本，可以在两条命令中都给脚本加 `--per-interface-rps`。此时 IRQ 位置不变，前端网卡的掩码为 `4`（CPU 2），上游网卡为 `8`（CPU 3）。只在测试期间使用，前后端流量不对称时要同时检查每核负载、软中断耗时和积压。[分机复测](../../docs/http-proxy-linux.md#http-proxy-io-linux)列出了两种模式的对照。

```sh
python3 split_rx.py --per-interface-rps eth0 14 eth1 15
python3 split_rx.py --per-interface-rps eth0 14 eth1 15 -- sleep 60
```

复现[三机反代对照](../../docs/http-proxy-baselines.md#http-proxy-split-linux)时，基线保持上文配置和原始网卡设置。优化组在同一个反代二进制上将 `proxy_pool_max_idle` 从 128 改为 256，再在分流生效期间执行同样的压测。这个参数按 worker 计，4 个 worker 的空闲保留上限合计从 512 增到 1,024。先检查上游和文件描述符预算，避免把这组容量直接作为其他业务的默认值。

### 对照 20 万 RPS 持续 15 秒的积压

复现[积压对照报告](../../docs/http-proxy-linux.md#http-proxy-napi-linux)时，两组都把上面示例的 `proxy_pool_max_idle` 设为 256，保持 4 个 worker、相同的反代程序和中断分流，客户端显式指定 `-h1-dispatch=fixed`。先确认两张网卡的 `gro_flush_timeout` 和 `napi_defer_hard_irqs` 初始值均为 0。每轮重新启动服务，等网卡设置生效后再预热。以下命令从 `tools/http-load` 执行，按实际路径替换程序与配置文件。

```sh
python3 split_rx.py --defer-irqs eth0 14 eth1 15
python3 split_rx.py eth0 14 eth1 15 -- /path/to/load-default run -c /path/to/load.toml
python3 split_rx.py --defer-irqs eth0 14 eth1 15 -- /path/to/load-default run -c /path/to/load.toml
```

第一行仅预览。后两行分别用于 A 和 B，逐轮运行，每轮排空后停止反代，等待脚本退出并恢复设置再启动下一轮。A 不读写 NAPI 参数。B 在两张卡上设置 `gro_flush_timeout=150000`（150 微秒）和 `napi_defer_hard_irqs=2`，启用 [NAPI 软件中断合并](https://docs.kernel.org/networking/napi.html#software-irq-coalescing)。缺少设备属性时脚本在写入前报错。恢复范围仅限读到的设备级设置，已有按 NAPI 实例定制的机器不适用。

这个选项会影响两张网卡的全部流量，低并发下可能增加等待。不要与 `--per-interface-rps` 一起用于本组对照。每轮核对 300 万次成功、零错误和零漏发，比较 `backlog_mean` 和 `backlog_at_deadline`，并单列排空时间与低并发延迟。

## Linux 反代连接池诊断

在隔离的 Linux 回环环境中，[run.py](run.py) 从 `/proc/net/snmp` 读取 TCP 主动打开数，在预热结束、发出 `go` 前和收到 `done` 后各采集一次。下游不重拨且同一网络命名空间没有其他主动建连时，可用 `TcpActiveOpens` 的增量估计新建上游连接数。分机运行时在反代节点按相同时间边界采集。该指标无法区分空池、容量淘汰和对端关闭。

[Linux 反代诊断报告](../../docs/http-proxy-baselines.md#http-proxy-clock-sched-linux)与[修复后对照](../../docs/http-proxy-baselines.md#http-proxy-remediation-linux)中的逐 worker 连接池计数来自历史诊断构建。当前版本已移除这套计数器，历史实现和字段读取说明见提交 `2bc2a92`。

## 纯回环运行

已有 `docker.io/library/python:3.12-slim` 镜像且内含 OpenSSL 时，完成上面的程序装配即可直接运行。纯回环只用 Go 客户端，无需 curl、iproute2、`NET_ADMIN` 或额外的内核队列模块。

```sh
podman run --rm --pull=never --network=none \
    -v "$out:/suite:ro" docker.io/library/python:3.12-slim \
    sh -ec 'cd /tmp && cp /suite/load-* /suite/client /suite/*.py . && exec python3 -u run.py --no-shaping "$@"' \
    load --modes h1 --workers 2 --pool 128 --concurrency 128 --rate 72000 --duration 5000 --rounds 3
```

`--no-shaping` 要求容器内只有 `lo`，附加 RTT 和丢包率均默认为零。显式传入非零 `--rtt`、`--loss` 或启用 `--curl-requests` 会报错。每轮记录 `shaping=false`，保留 `TcpActiveOpens` 等网络统计、CPU 和内存数据，省略队列报文与丢弃计数。带队列的矩阵使用 `shaping=true`，即使附加延迟和丢包均为零，也应分组比较。

### HTTP/3 多队列回环对照

最新的[多队列 GET 跨窗对照](../../docs/http3-get-residency.md)包含两批 12 秒窗、同端口复测和独立的上传三方对照。逐窗 CSV 另列 Worker CPU、RSS、发压晚发与积压。比较 P99.9 时请同时查看配对差值、跨窗 MAD 和最慢窗口。

参见[短响应尾延迟复测](../../docs/http3-get-latency.md)。两版服务必须共用同一个客户端二进制。当前 HTTP/3 GET 在每条连接上复用只读请求头模板，每次请求独立开流、发送 FIN，并从开流到读完正文使用同一超时。仍校验最终状态、HTTP 版本、响应长度、完整内容和 EOF。POST、HTTP/1 和 HTTP/2 的发送路径不变。与旧版 `RoundTrip` 客户端比较时需另做对照。

使用 Linux、至少 4 个允许的逻辑 CPU、Python 3.11 或更新版本、OpenSSL 和 iproute2。将用同一依赖锁和 `builds/https.toml` 构建的两个版本分别放在 `$out/before` 和 `$out/after`。从仓库根目录运行，`$out` 使用绝对路径。

```sh
(cd tools/http-load && CGO_ENABLED=0 go build -o "$out/client" .)
sudo unshare -n sh -ec 'ip link set lo up
    exec python3 -B tools/http-load/h3_workers.py --bin "$1" --ports 20000 23000 26000' \
    load "$out" > "$out/h3-workers.jsonl"
```

可追加 `--duration-ms 6000` 将闭环和定速的单窗测量时长都改为 6 秒。省略时沿用闭环 1,950 ms、定速 2,750 ms。预热和收尾时间另计。

脚本只在仅有回环接口的网络命名空间运行。每个端口组、每种负载依次测量两版，再按相反顺序各测一次，下一组交换首发版本。两名 Worker 与发压端分核。8 队列和双队列 GET 各用 128 路，双队列 4 KiB POST 用 64 路。32 监听定速组只向第一个地址以 8,000 RPS 上传。每次启动校验各监听实际队列数，遇到客户端失败、漏发或 UDP 收发错误会停止。原始记录先写入 JSONL，分析时检查命令退出状态和窗口总数。示例共 48 个窗口。另加 `--stall-probe` 可独立采集诊断数据。

也可单独为 Go 客户端指定 `H3_PORT_BASE`。仅 HTTP/3 生效，连接 i 使用起点加 i 的 UDP 源端口，冲突或越界会报错。成功时输出 `h3_port_base`。默认仍由系统选择端口。固定源端口方便配对，不能保证跨网络命名空间的包哈希或 Worker 分布完全相同。

### 大文件、上传和 HTTP/1 流水线

用本目录的 Go 客户端和 `run.py` 一起复测。以下三种负载互斥，均直连 Maia。保留相同客户端、轮数、CPU 配置和容器镜像，分别替换服务端程序进行对照。

```sh
maia_loopback() {
    podman run --rm --pull=never --network=none \
        -v "$out:/suite:ro" docker.io/library/python:3.12-slim \
        sh -ec 'cd /tmp && cp /suite/load-* /suite/client /suite/*.py . && exec python3 -u run.py --no-shaping "$@"' \
        load --workers 1 --duration 3000 --rounds 3 "$@"
}
for size in 65536 1048576 8388608; do
    maia_loopback --modes inline --static-bytes "$size" --concurrency 1 8 32
done
maia_loopback --modes inline tls h2 off on --upload-bytes 65536 --concurrency 32 --streams 32
maia_loopback --modes inline --pipeline 204 --concurrency 1 32
```

- `--static-bytes` 指定 1 B 至 8 MiB 的文件。脚本在容器临时目录写入可复现的二进制文件，配置 `static_root`，通过 `GET /bench` 下载。客户端预热前独立生成相同的预期内容，完整比对每次响应并检查长度和 EOF。大文件按 32 KiB 分块校验。HTTP/1 使用标准库解析响应头。`static_bytes` 和 `body_bytes` 均记录文件大小，正文吞吐量为 `rps × static_bytes / 1048576` MiB/s。结果包含热页缓存和客户端校验开销。
- `--upload-bytes` 指定每个 `POST /bench` 的 1 B 至 64 KiB 定长正文，上传字节数记为 `upload_bytes`。默认响应为 `ok`，可用 `--body-bytes` 修改响应大小。静态文件和上传均支持 `inline`、`tls`、`h2`、`off`、`on`。观察 HTTP/3 上传时同时检查 `UdpRcvbufErrors` 和 `UdpInErrors`。
- `--pipeline` 在 `inline` 闭环中指定每批 1–256 个 GET，默认 1。深度大于 1 时，每条连接一次发出整批，按序校验所有响应后再发下一批。`ok`、`within`、`rps` 和各延迟分位数均按批统计，`latency_unit=batch`。用 `requests_ok`、`requests_within` 和 `request_rps` 读取完整成功批次对应的请求数、窗口内请求数和每秒请求数。`h1_head_bytes` 始终是单个请求头大小。

Go 客户端在开始屏障前按每路请求量预留延迟样本空间。闭环按预热速度估算，各路合计最多预留 1,048,576 个实际延迟样本。定速按计划量分摊，实际延迟、计划延迟和发起滞后三组数组各最多预留 4,194,304 个元素，合计最多 96 MiB 样本数据。20 万 RPS、15 秒、512 路时，默认每路每组预留 5,860 个元素，避免在计时阶段集中扩容。共享派发额外记录序号和等待领取的时长，每个样本增加 16 字节。为容纳不均匀的连接负载，每路预留量增加约 25%，本例为 7,325 个样本，仍受相同的总样本数上限约束，合计最多预留 160 MiB。预留上限只约束初始容量，超出后仍会扩容并记录全部样本，汇总也需额外内存。比较服务端版本时请固定客户端版本。

HTTP/2 和 HTTP/3 响应校验复用临时缓冲。HTTP/3 定长上传仅用于返回一个最终响应的 `/bench`。客户端在独立请求流上并行收发，按 8 KiB 的原分帧大小直接写入共享正文，校验完整响应，并等待本地写入和关闭写端都成功后才计入成功数。服务端在收到完整正文后才返回成功。若服务端提前拒绝，阻塞写入会被中断。详见 [HTTP/3 P99.9 排查](../../docs/http3-performance.md#http3-p999-investigation)。

在 `tools/http-load` 目录执行 `CGO_ENABLED=0 go test -mod=readonly ./...` 和 `python3 -B -m unittest` 可检查文件校验、上传分帧、流水线及指标统计。

### HTTP/1 满载尾延迟

沿用纯回环命令，将最后一行换为以下参数，可在同一个服务端上比较响应校验开销。短请求头共 40 B，加 `--h1-head-bytes 1024` 可发送 1 KiB 的完整请求头。推荐同一环境交替测量至少 6 轮，区分吞吐、客户端 CPU 时间、P99 和 P99.9。见[调度与响应解析实测](../../docs/http-measurements.md#http-h1-client)。

```sh
    load --modes inline --concurrency 32 --duration 1500 --rounds 6 --isolate-cpus --client-procs 2 --h1-parser auto
    load --modes inline --concurrency 32 --duration 1500 --rounds 6 --isolate-cpus --client-procs 2 --h1-parser stdlib
```

- `inline` 和 `h1` 默认使用 `auto`。完整的标准 Maia 200 定长响应头已在缓冲区时，直接核对状态行、字段布局、分帧长度和完整正文。头部分片、额外字段或其他格式交给 Go 标准库。`stdlib` 强制每次使用 `http.ReadResponse`。两种模式均拒绝已缓冲的多余响应数据，保持每条连接一个在途请求。
- `h1_parser`、`h1_head_bytes` 和 `h1_fallbacks` 分别记录解析策略、实际头部大小和计时阶段自动回退次数。`stdlib` 下回退次数为零。旧版客户端使用标准库，不提供回退计数。`tls`、HTTP/2 和 HTTP/3 沿用原解析方式。
- 仅运行 `inline` 时不启动模拟上游，绑核要求为 worker 数加客户端 CPU 数。可用 `--rate 130000` 对比相同到达速率。更改客户端并行度、亲和性或解析策略后需分开报告结果。

复测单并行度下的[吞吐及 wrk 长请求 P95](../../docs/http-measurements.md#http-h1-scheduling)时，保持 `GOMAXPROCS=1`，用下面两行分别测试单核与原先的双核亲和性。去掉 `--h1-head-bytes 1024` 可复测短请求。

```sh
    load --modes inline --concurrency 32 --duration 1500 --rounds 6 --isolate-cpus --client-procs 1 --client-cpus 1 --h1-head-bytes 1024
    load --modes inline --concurrency 32 --duration 1500 --rounds 6 --isolate-cpus --client-procs 1 --client-cpus 2 --h1-head-bytes 1024
```

### 不绑核时分开控制 Go 并行度

`--client-procs` 和 `--origin-procs` 分别设置 Go 压测端和模拟上游的 `GOMAXPROCS`，默认都是 2。输出的 `client_procs` 和 `origin_procs` 记录本轮设置。它们控制并行执行 Go 代码的上限，CPU 亲和性由 `--isolate-cpus` 单独控制。单 worker、32 并发时，可将上述命令的最后一行替换为以下参数，分别对照 2/2、1/2、1/1，观察同机竞争。不同并行度需要分组报告。

```sh
    load --modes h1 --workers 1 --pool 128 --concurrency 32 --duration 2700 --rounds 8 --client-procs 1 --origin-procs 2
```

[4 vCPU 配对复测](../../docs/http-proxy-baselines.md#http-proxy-four-cpu-followup)也包含单条 HTTP/2 连接的测法，使用 `--modes h2 --concurrency 32 --streams 32`。

### 隔离 worker、客户端和上游

Go 压测默认不绑核。指定 `--isolate-cpus` 后，脚本在建连和预热完成后为每个 worker 单独分配一个 CPU，检查各线程的实际亲和性后开始计时。客户端在 `--client-procs 1` 下默认使用一个 CPU，其他并行度默认使用两个。可用 `--client-cpus 1` 或 `--client-cpus 2` 显式选择，不改变 Go 并行度。模拟上游默认使用两个 CPU，可用 `--origin-cpus 1` 缩减为一个。容器可用逻辑 CPU 数至少为各角色所需数量之和。生成的 `cpu_affinity` 字段记录 Linux CPU 编号，worker 按 PID 递增排列。

```sh
podman run --rm --pull=never --network=none \
    -v "$out:/suite:ro" docker.io/library/python:3.12-slim \
    sh -ec 'cd /tmp && cp /suite/load-* /suite/client /suite/*.py . && exec python3 -u run.py "$@"' \
    load --no-shaping --isolate-cpus --modes h1 --workers 4 --pool 128 \
    --concurrency 512 --rate 130000 --duration 5700 --rounds 3
```

在 4 vCPU 上复查单 worker、32 并发满载，建议固定压测端和模拟上游各 1 个 Go 调度处理器，各绑 1 个独立 vCPU。0.543 ms 是一次历史测量值，不作为共享 CPU 满载测试的通过条件。按同一配置比较每轮 P99、吞吐、每请求 worker CPU 及错误数。4 worker 时无法在这台 VM 内分开所有角色。

```sh
podman run --rm --pull=never --network=none \
    -v "$out:/suite:ro" docker.io/library/python:3.12-slim \
    sh -ec 'cd /tmp && cp /suite/load-* /suite/client /suite/*.py . && exec python3 -u run.py "$@"' \
    load --no-shaping --isolate-cpus --client-procs 1 --origin-procs 1 --origin-cpus 1 --modes h1 --workers 1 \
    --pool 128 --concurrency 32 --duration 2700 --rounds 6
```

仅对比绑核时，去掉 `--isolate-cpus` 和 `--origin-cpus 1`，保留两项并行度参数。复测共享 CPU 的默认 2/2 时，四项都去掉，结果单列。分配亲和性无法保证宿主独占物理核心。建连前绑核可能改变连接在各 worker 的分布，需分开报告。见[原 4 vCPU 复测](../../docs/http-proxy-baselines.md#http-proxy-four-cpu)和[反代 CPU 隔离复测](../../docs/http-proxy-baselines.md#http-proxy-isolation)。

## 网络损伤矩阵

需要支持 `sch_netem`、`prio` 和 `u32` 的 Linux 内核。容器内需要 Python 3、OpenSSL、支持 HTTP/3 的 curl 和 iproute2。可用已有镜像或按下例准备。

```sh
mkdir -p "$out/image"
podman build -t localhost/maia-http-load -f - "$out/image" <<'EOF'
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends python3 openssl curl iproute2 \
    && curl -V | grep -w HTTP3 && rm -rf /var/lib/apt/lists/*
EOF
```

下面的函数每次启动一个仅有回环接口的临时容器。脚本会替换容器内 `lo` 的根队列，不能在宿主网络运行。使用只读挂载，临时证书、配置和 PID 文件留在容器内。每项测量输出一行 JSON，诊断信息写入标准错误。

```sh
maia_http_load() {
    podman run --rm --network=none --cap-add=NET_ADMIN \
        -v "$PWD/target/http-load:/suite:ro" localhost/maia-http-load \
        sh -ec 'cd /tmp && cp /suite/load-* /suite/client /suite/*.py . && exec python3 -u run.py "$@"' load "$@"
}
mkdir -p "$out/logs"
maia_http_load > "$out/logs/matrix.jsonl" 2> "$out/logs/matrix.err"
maia_http_load --modes off on --concurrency 1 --rtt 0 --loss 0 --rounds 10 --curl-requests 1000 > "$out/logs/curl1.jsonl" 2> "$out/logs/curl1.err"
maia_http_load --modes off on --concurrency 16 --rtt 0 --loss 0 --rounds 4 --curl-requests 500 --curl-warmup 50 > "$out/logs/curl16.jsonl" 2> "$out/logs/curl16.err"
maia_http_load --modes off on --concurrency 16 --rtt 10 --loss 0 1 --rounds 2 --curl-requests 80 --curl-warmup 10 > "$out/logs/curlwan.jsonl" 2> "$out/logs/curlwan.err"
maia_http_load --concurrency 1024 --rtt 0 --loss 0 --rounds 2 > "$out/logs/dense.jsonl" 2> "$out/logs/dense.err"
maia_http_load --concurrency 1024 --rtt 50 --loss 1 --rounds 2 > "$out/logs/densewan.jsonl" 2> "$out/logs/densewan.err"
maia_http_load --modes off on --concurrency 128 --streams 1 --rtt 0 10 --loss 0 --rounds 2 > "$out/logs/many.jsonl" 2> "$out/logs/many.err"
maia_http_load --modes off on --concurrency 128 --streams 64 --rtt 0 10 --loss 0 --rounds 2 > "$out/logs/mux.jsonl" 2> "$out/logs/mux.err"
maia_http_load --modes off on --concurrency 32 512 --rtt 0 --loss 0 --rounds 1 --default-rate > "$out/logs/defaults.jsonl" 2> "$out/logs/defaults.err"
maia_http_load --concurrency 512 --rtt 0 --loss 0 --duration 15000 --rounds 1 > "$out/logs/long.jsonl" 2> "$out/logs/long.err"
maia_http_load --concurrency 512 --rtt 10 50 --loss 1 --duration 10000 --rounds 1 > "$out/logs/wanlong.jsonl" 2> "$out/logs/wanlong.err"
maia_http_load --modes off on --concurrency 128 --rtt 50 --loss 0.1 1 --duration 4000 --rounds 4 > "$out/logs/tail.jsonl" 2> "$out/logs/tail.err"
maia_http_load --modes off on --default-rate --concurrency 512 --rtt 50 --loss 0 --duration 4000 --rounds 4 > "$out/logs/verifywan.jsonl" 2> "$out/logs/verifywan.err"
maia_http_load --modes off on --default-rate --concurrency 128 --streams 1 --rtt 0 --loss 0 --duration 4000 --rounds 4 > "$out/logs/verifymany.jsonl" 2> "$out/logs/verifymany.err"
maia_http_load --modes off on --default-rate --concurrency 128 --streams 64 --rtt 10 --loss 0 --duration 4000 --rounds 4 > "$out/logs/verifymux.jsonl" 2> "$out/logs/verifymux.err"
maia_http_load --modes off on --default-rate --concurrency 224 --rtt 0 --loss 0 --rounds 3 > "$out/logs/limit7.jsonl" 2> "$out/logs/limit7.err"
maia_http_load --modes off on --default-rate --concurrency 512 --rtt 0 10 --loss 0 1 --rounds 2 --body-bytes 900 > "$out/logs/body900.jsonl" 2> "$out/logs/body900.err"
maia_http_load --modes off on --default-rate --concurrency 512 --rtt 0 10 --loss 0 1 --rounds 2 --body-bytes 1024 > "$out/logs/body1024.jsonl" 2> "$out/logs/body1024.err"
maia_http_load --modes off on --default-rate --concurrency 224 --rtt 0 --loss 0 --duration 22000 --rounds 2 > "$out/logs/limitlong.jsonl" 2> "$out/logs/limitlong.err"
maia_http_load --modes on --concurrency 224 --rtt 0 --loss 0 --duration 22000 --rounds 1 > "$out/logs/lifted.jsonl" 2> "$out/logs/lifted.err"
```

文件名去掉扩展名即结果 CSV 的 `test` 列。上述命令逐个执行，单独复测某组时只需保留对应行。

## 固定速率与积压

[20 万 RPS 持续 15 秒的全链路排查](../../docs/http-proxy-linux.md#http-proxy-chain-linux)给出了固定 512 条连接的实测分解。可以用其中四笔连续请求核对串行阻塞怎样传到下一笔。诊断版额外记录三端收包、调度、连接池和写回时间，标准压测程序保持原有报文与计时路径。

[Linux worker 前后对照](../../docs/http-proxy-linux.md#http-proxy-worker-linux)在相同网络参数下分别比较两版代理，列出上一轮处理、本批分发、平均积压和 15 秒截止积压。三台虚拟机和两核单机的结果分列。

[截止积压回退复测](../../docs/http-proxy-linux.md#http-proxy-recovery-linux)按毫秒重建上轮回退的 8 对，分别对照连续限批、只限一轮和固定配置上限。报告将插桩得到的等待时间与无插桩测得的积压分开统计。

[Nginx 与 Maia 的 Linux 分机对照](../../docs/http-proxy-linux.md#http-proxy-nginx-linux)将 20 万 RPS 的积压分到固定连接、发起和在途三个阶段，同时核对 16 万 RPS、闭环吞吐、响应头和缓冲配置。跨代理复测使用随报告提供的压测副本，避免不同响应头顺序使一方回退到通用解析。

例如固定双 worker、每个 worker 最多 128 条空闲上游连接，按每秒 72,000 次请求运行 5 秒。切换 `--pool 32`、`96` 和 `128` 可对照新建上游连接与尾延迟。

```sh
maia_http_load --modes h1 --concurrency 128 --workers 2 --pool 128 --rate 72000 \
    --duration 5000 --rtt 0 --loss 0 --rounds 3
```

- `--rate 0` 默认闭环。正值按所有并发循环合计，首个请求计划在窗口起点，窗口右端点排除。`scheduled` 为计划总数。各循环串行执行分配给自己的请求，滞后时继续补发，预热仍按闭环运行。
- `p99_us` 从实际发起算起，`planned_p99_us` 从计划到达算起，`lag_p99_us` 为发起延迟。三者均只统计成功请求并包含收尾。分位数不能直接相加。
- 定速测试有成功请求时，`planned_tail_count` 统计计划至完成耗时达到或超过该轮计划 P99 的请求，包含并列样本。测量结束后对这批请求计算下列均值，单位为微秒。对应模式的阻塞、可发后等待和实际请求三项相加为这批请求的平均耗时，可能明显高于 P99。
  - `planned_tail_blocked_mean_us` 从计划时刻起，等待同一并发循环上一请求完成的时间。首个请求或上一请求已完成时为零。HTTP/2 和 HTTP/3 的不同循环即使共用连接也独立计算。`shared` 下此项恒为零。
  - `planned_tail_pool_blocked_mean_us` 仅在 `shared` 下输出，逐请求计算 `max(0, 领取时刻 - 计划时刻)` 后取均值。领取时刻在客户端原子领取序号后立即采样。这段等待包含客户端调度延迟，不能据此断言所有连接都在收发，也不能用它测量反代上游连接池的等待。
  - `planned_tail_ready_mean_us` 从计划时刻和上一请求完成时刻中较晚的一个算到实际发起。`shared` 取计划时刻和领取时刻中的较晚者作为起点。此项包含客户端调度和唤醒开销。
  - `planned_tail_request_mean_us` 从实际发起至响应校验完成的时间，包含客户端、网络、代理和上游耗时。
- 窗口结束时，`backlog_at_deadline = scheduled - within - errors_within`，含在途和未发起的 `unstarted_at_deadline`。收尾后 `unsent = scheduled - ok - errors`，表示循环出错后未再发起的计划数。`drain_ms` 为实际超出窗口的毫秒数，`drain_ok` 和 `drain_errors` 统计此期间完成的成功和失败请求。
- 定速计划全部发出且全部成功时，额外输出以下指标，单位均为请求数。闭环、有错误或漏发的轮次省略这些字段。
  - `in_flight_at_deadline` 计入截止前已发起、截止后才完成的请求。恰好在截止时完成的请求已计入 `within`。
  - 默认派发下，`serial_blocked_at_deadline` 是未发起且前序请求尚未完成的数量。`ready_at_deadline` 是未发起但无前序请求或前序已完成的数量，每条串行通道最多一个。两者之和为 `unstarted_at_deadline`。这里的可发只表示不再等待前序请求，无法据此判定线程是否得到了调度。恰好在截止时发起的请求归入未发起。
  - `shared` 下，`pool_blocked_at_deadline` 是截止前尚未被客户端连接领取的计划数，恰在截止时领取也归入此项。`ready_at_deadline` 只计截止前已领取但未发起的数量。`unstarted_at_deadline = pool_blocked_at_deadline + ready_at_deadline`，`serial_blocked_at_deadline` 恒为零。跨模式应比较总积压、未发起和在途数量，单看串行阻塞清零无法判断等待是否改善。
  - `unstarted_mean` 和 `in_flight_mean` 分别是已到计划时刻但尚未发起、已发起但尚未完成的时间加权平均请求数。`backlog_mean` 是两者之和。在途时间包含客户端、网络、代理和上游的耗时。
  - `serial_blocked_mean` 统计固定派发中等待同一连接前序请求完成的平均计划数。`pool_blocked_mean` 统计共享派发中等待客户端连接领取的平均计划数。两种模式中未适用的一项为零。`ready_mean` 统计前序已完成或已领取、但尚未实际发出的平均计划数。三项之和为 `unstarted_mean`。只积分每段与计时窗口重叠的部分，排空后计算。三者都在压测端计量，不能直接当作反代内部队列深度。
  - 测量结束后用每条请求的原始时间重建两个区间，截去窗口外的部分，分别累加区间长度再除以窗口时长。例如 5 ms 窗口内累计等待发起 4.5 请求毫秒、在途 7 请求毫秒，平均积压为 2.3 个请求。比较多轮时可同时看均值和截止快照，区分持续积压和临近截止的突发波动。
- `error_counts` 按失败请求统计计时和收尾阶段的错误，`error` 只给出一个样本。每个并发循环在首次失败后停止。同一连接关闭可能导致多路请求失败，因此这些计数不能直接用作连接关闭次数。建连与预热失败的分类见标准错误。
  - HTTP 状态按 `http_503` 等分别计数，HTTP/2 流拒绝计入 `h2_refused_stream`。
  - `quic_internal_error` 统计远端 QUIC 传输层 `INTERNAL_ERROR`（0x1）。`h3_request_rejected` 和 `h3_excessive_load` 分别统计远端 HTTP/3 的 `H3_REQUEST_REJECTED`（0x10b）和 `H3_EXCESSIVE_LOAD`（0x107）。这三项均排除本地错误和 HTTP/3 的 `H3_INTERNAL_ERROR`（0x102）。
  - 其余错误按 `eof`、`reset`、`timeout`、`invalid_response`、`other` 统计。
- `TcpActiveOpens` 是隔离环境预热后至收尾的 TCP 主动打开数，可在下游不重拨时估计反代新建上游连接数。

### 对齐慢请求、定速积压与 vCPU 唤醒延迟

Go 客户端默认输出 `ge_50ms` 和 `ge_100ms`。计数包含收尾阶段的成功请求，按实际发起至完整校验耗时判断，等于阈值也计入。整轮累计数可能重复计算同一连接上的多次慢请求。计划延迟可以在没有任何 50 ms 请求时超过 200 ms，见[原始样本与复现时间线](../../docs/http-proxy-baselines.md#http-proxy-stallprobe)。

下面的诊断命令需要本目录新版客户端和 `stallprobe.py`。闭环和定速 Go 客户端均支持 `--stall-probe`。探针会增加调度开销，请保留关闭该开关的对照，不要同时运行独立探针。

闭环使用 `--rate 0`。它没有计划到达时刻，因而省略 `timeline_ms`。客户端复用发起和完成时钟，记录最长成功请求的位置和实际耗时至少 50 ms 的成功请求区间，包含截止后完成的请求。为限制占用，各并发槽平分最多 65,536 条明细的存储预算。超出时 `slow_requests_omitted` 给出未记录的条数，Python 省略 `peak_slow`。分位数、慢请求计数与最大值仍使用全部成功请求。HTTP/3 的 `lane` 是客户端串行循环编号，不能直接当作 Worker 或 QUIC 连接 ID。

```sh
podman run --rm --pull=never --network=none \
    -v "$out:/suite:ro" docker.io/library/python:3.12-slim \
    sh -ec 'cd /tmp && cp /suite/load-default /suite/client /suite/*.py . && exec python3 -u run.py "$@"' \
    load --no-shaping --modes h1 --workers 4 --concurrency 512 --pool 128 \
    --client-procs 2 --origin-procs 2 --rate 130000 --duration 6500 --rounds 8 \
    --stall-probe > "$out/stalls.jsonl"
```

- `start_unix_ns` 取 Go 实际放行各路请求的起点。定速发压结束后根据各路已有样本重建 `timeline_ms`。第 i 项为第 i 毫秒内的 [计划数、发起数、完成数]，左闭右开，从 0 到最后完成，包含收尾。累计计划减发起为桶末未发，累计发起减完成为桶末在途。请求失败时不提供时间线。末次完成达到 120 秒时省略时间线并输出 `timeline_error`。
- `max_start_us`、`max_end_us` 给出最长成功请求的起止时间。`slow_requests` 逐条记录实际耗时 ≥ 50 ms 的并发循环编号 `lane` 及相对起止微秒。`stall_probe.peak_slow` 标出同时在途的这类请求最多时的数量、区间与编号。HTTP/1 每路独占一个连接，HTTP/2、HTTP/3 可能共用连接。
- 预热结束后，每个允许的 Linux CPU 启动一个普通优先级的绑核进程，每次睡眠 1 ms。相邻采样间隔减去 1 ms 达到 1 ms 时，`stall_probe.events` 记录 [CPU 编号、应醒微秒、实醒微秒]，裁剪至测量和收尾区间。`peak_late` 为同时迟到核数最多时的最长交集。全核迟到也可能来自虚拟机内排队，需结合宿主采样判断。
- `stall_probe.max_request_late` 将晚醒区间裁剪到最长成功请求的实际起止时间。`at_least_two` 和 `all_cpus` 分别统计至少两核及全部采样核同时晚醒的累计墙钟时间 `total_us` 和最长连续时间 `longest_us`。核数变化但仍满足条件的区间只计一次。两项存在包含关系，不能相加或直接从请求耗时中扣除。仅有一个核时省略 `at_least_two`。采样覆盖不完整时返回 `unavailable`，没有请求时标时省略该字段。
- 探针按单调时钟测量间隔，开始前换算到虚拟机 Unix 时间，与 Go 起点自动对齐。`offset_shift_us` 为前后两次时钟偏移量的变化，明显跳变时不宜精确对时。`cpus` 的采样数和进程 CPU 微秒数包括起止屏障附近的开销。
- 单独采样时可用 `python3 stallprobe.py --duration-ms 6500 --origin-ms "$origin_ms"`，原点为同一虚拟机的 Unix 毫秒时间，可有小数。该参数只改变输出零点，采样立即开始。省略时以本次采样开始为零。

## 测量口径

- 默认按 32、128、512 个在途请求，附加 RTT 0、10、50 ms，双向各自随机丢包 0%、0.1%、1% 做全组合，每组两轮，第二轮反转三项测试的顺序。每个方向的 `netem` 只匹配客户端和服务端之间的端口 9843。上游端口 9844 不经过损伤队列。
- Go 客户端使用固定数量的并发循环，每次读完响应再发下一个请求。HTTP/1 每个循环独占一条 TCP 连接。HTTP/2 和 HTTP/3 按 `--streams` 分配给已建立的连接，压测默认每条最多 32 路，取值 1 到 1024。超过 128 路时，压测工具会将服务端的 `max_concurrent_streams` 提高到指定值。禁用客户端 UDP GSO。客户端和上游各用最多两个 Go 调度处理器。`--workers` 默认 1，范围 1–256。`--pool` 仅用于 `h1`，压测默认 1024，范围 0–1024。
- 每路至少预热 400 ms，全部完成后同时开始。每项计时默认 2,000 ms，`within` 是窗口内完成且校验成功的请求数，`rps` 按此计数。窗口结束后等待在途请求，`ok`、延迟、CPU 和报文差值包括收尾，`elapsed_s` 记录实际时长。延迟单位为微秒，使用最近秩。单次请求限时 4 秒，出错的循环停止，不自动重连。
- `cpu_ns` 取所有 worker 主线程调度时间差之和，`file_cpu_ns` 取 `maia-static` 文件线程之和，`worker_cpu_ns` 已包含所有 worker 的主线程与辅助线程。每请求服务端 CPU 时间用 `worker_cpu_ns / ok` 计算，流水线改用 `requests_ok` 作分母。`client_cpu_ms` 为压测进程用户态与内核态时间之和。
- `rss_kib` 是收尾时所有 worker 的 RSS 之和。`rss_hwm_kib` 为各进程自启动以来的 Linux `VmHWM` 之和，包含预热，多个进程的峰值可能出现在不同时间。
- 队列统计中的 `up` 指去往服务端，`down` 指去往客户端。`packets` 和 `drops` 分别为通过及丢弃数。计数边界可能包含前一阶段的迟到 ACK。另采集容器网络命名空间内的 TCP 重传与 UDP 错误。
- `--default-rate` 保留 HTTP/2 和 HTTP/3 默认每连接每秒 16,384 条新流的上限。省略该参数时，压测配置将其提高到 1,000,000。输出中的 `max_streams_per_sec` 记录对应值。连接数、同 IP 限额和反代池大小仅为压测调整。不要将这些实验参数直接用于线上。
- `--body-bytes` 用于 Go 客户端的所有协议，指定非 2 字节大小时改用等长的重复字符 `x`。校验完整正文，定长快速路径按 Content-Length 读取，通用路径读到响应正文 EOF。
- `--curl-requests` 改用多个独立的 curl 进程，每个进程在一条连接上串行发送指定次数的 GET，默认另预热 100 次。统计 `time_total`，要求首次建连并复用，`wall_s` 包含建连和预热。
- 核对每条记录的 `failure`、`errors`、`warmup_errors` 和 `curl_failures`。建连或预热失败的用例没有有效吞吐，不能当作 0 请求/秒或与成功样本一起取平均。随机丢包每轮独立，短时最大值不能作为延迟保证。

若 curl 提前退出，缺少输出记录的计划请求计入 `missing` 和 `warmup_missing`。只有已输出的失败样本才计入 `errors` 和 `warmup_errors`。样本缺失或进程失败的轮次不能用于容量评估。
