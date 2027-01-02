# AEG Maia 本次实测记录

2027-01-02 分两批从当时的远程 `master` 导出干净源码，独立构建 Release 程序。HTTP 与 Core UDP 重载沿用提交 `1150717548ff06abc2b9a8e07b1f649b528850c4` 的原始测量。Stream TCP 与 UDP 转发补测使用提交 `a044a4e8088b78fef7d4fccfdb0b7ba44a3757dd`。两次提交的程序输入摘要相同，根包版本均为 0.1.0。

两批测量使用 Apple M3 Pro 主机上的 Podman AppleHV 虚拟机，Linux 7.1.3-200.fc44.aarch64，4 个虚拟 CPU，4 GiB 内存。容器设置 `--network=none`，所有流量均在容器回环接口内。客户端和服务端共用虚拟机，未绑核，未注入延迟或丢包。结果只反映短时回环负载，不能用于推算生产容量、跨机网络、Windows 表现或默认手册首页的加载耗时。

## HTTP 实测结果

每个场景测 7 轮。表中吞吐量、P99 和 P99.9 均为各轮指标的中位数，范围列给出最低和最高吞吐量。

| 场景 | 请求/秒 | 请求/秒范围 | P99（ms） | P99.9（ms） |
| --- | ---: | ---: | ---: | ---: |
| HTTP/1.1 明文 · 2 B | 311,383.5 | 302,899.5–314,147.5 | 0.482 | 0.815 |
| HTTP/2 TLS · 2 B | 291,609 | 282,654.5–294,518 | 1.092 | 1.444 |
| HTTP/3 QUIC · 2 B | 272,743.5 | 247,657–284,131.5 | 1.165 | 1.466 |
| HTTP/1.1 反向代理 · 2 B | 110,612 | 108,632.5–111,994 | 1.502 | 1.887 |
| HTTP/1.1 静态文件 · 4 KiB | 62,568.5 | 58,846.5–64,192.5 | 0.394 | 0.516 |

35 轮计时内完成 14,601,844 次请求，另有 3,695 次在收尾阶段完成，共校验 14,605,539 次，错误 0 次。所有轮次都保留在统计中。

- HTTP/3 第 7 轮吞吐量最低，该轮 P99.9 为 3.122 ms，单次请求最长 6.058 ms。7 轮的 P99.9 范围为 1.408–3.122 ms。
- HTTP/2 第 2、5 轮采样期间，容器网络命名空间的 `TcpRetransSegs` 分别增加 2 和 1。该计数来自内核，无法据此确定单个请求的延迟原因。

## Stream 转发实测

压测采用 `builds/stream.toml` 装配的真实 Stream 服务。客户端通过单个 worker 访问同机 Go 回显上游，另用同样的客户端直连上游作为参考。每种负载分别做 7 轮转发和 7 轮直连，表中各项均取对应的 7 轮中位数。

| 协议与载荷 | 转发往返/秒 | 单向 MiB/s | 转发 P50（ms） | 转发 P99（ms） | 转发 P99.9（ms） | 直连往返/秒 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TCP 64 B | 193,942 | 11.84 | 0.645 | 1.012 | 1.394 | 714,752 |
| TCP 16 KiB | 109,017.5 | 1,703.40 | 1.164 | 1.423 | 1.955 | 373,721 |
| UDP 64 B | 229,846.5 | 14.03 | 0.487 | 1.114 | 1.262 | 703,367.5 |
| UDP 1,200 B | 197,691.5 | 226.24 | 0.583 | 1.325 | 1.634 | 527,097 |

28 轮转发在计时窗口内完成 **10,191,865 次往返**，含收尾共校验 10,195,447 次。28 轮直连含收尾共校验 31,870,877 次。全部 56 轮均保留，回显错误、超时、TCP 重传段增量和 UDP 收发缓冲区错误均为 0。UDP 转发完成 5,980,384 次往返，内核收、发各计 23,921,536 个数据报，与转发路径一致。

| 转发场景 | 往返/秒范围 | P99.9 范围（ms） | 最长单次往返（ms） | worker CPU 时间中位数（ns/往返） | 收尾后 worker RSS 范围（KiB） |
| --- | ---: | ---: | ---: | ---: | ---: |
| TCP 64 B | 185,916–197,240.5 | 1.272–2.718 | 14.191 | 3,660.6 | 3,828–3,832 |
| TCP 16 KiB | 105,534–111,100.5 | 1.531–4.652 | 13.007 | 6,729.0 | 3,836–3,844 |
| UDP 64 B | 225,375.5–232,630.5 | 1.243–2.140 | 6.430 | 3,404.8 | 3,892–3,900 |
| UDP 1,200 B | 195,178–200,309 | 1.436–2.487 | 6.828 | 4,056.1 | 3,888–3,904 |

TCP 16 KiB 转发的 P99.9 在第 4、7 轮分别达到 4.384 和 4.652 ms。直连也有波动，TCP 64 B 第 3 轮降至 519,937.5 往返/秒，最长一次往返为 18.470 ms。客户端、代理和回显端共用 4 个虚拟 CPU，直连和转发又是分开计时的。两组结果之差不能直接解释为代理自身开销。

这些值描述 128 路预热后的明文闭环转发。单向 MiB/s 只计算一次请求的应用载荷。测试未覆盖连接建立速率、持续单向传输的峰值带宽、TLS 或多后端调度。

## Core 普通 UDP 连续重载

10,000 个持久会话连续经历 12 次重载，源 IP、源端口及后端均保持不变。每次重载及随后的复查各收到 10,000 个回复。新会话接入新后端，最终登记 10,001 个会话，8 个分区全部就绪。驱动错误、队列丢包和内核 UDP 收发缓冲区错误计数均为 0。

| 指标 | 12 轮中位数（ms） | 范围（ms） |
| --- | ---: | ---: |
| 重载耗时 | 15.087 | 12.298–18.421 |
| 窗口 P50 | 0.286 | 0.276–0.308 |
| 窗口 P99 | 1.061 | 0.526–1.428 |
| 遍历全部会话 | 51.852 | 49.564–53.683 |

驱动同时监测重载状态并遍历会话。本批每轮遍历都比重载耗时长，窗口样本也覆盖切换完成后的流量。重载耗时衡量新旧进程完成交接所需的时间，不能据此推算服务中断时长。

## 记录与复算

以下文件放在 [measurements](measurements/) 下，仅供离线核验。

- `build.json` 记录 HTTP 与 Core UDP 的受测提交、环境、构建配置和原始文件清单摘要。`raw.sha256` 覆盖该批原始输出、装配依赖锁文件和程序摘要清单。
- `SHA256SUMS` 记录实际运行的客户端、脚本和二进制文件摘要。运行前后的宿主与虚拟机文件摘要已核对。包内不含可执行文件、私钥或临时镜像。
- `http.jsonl` 记录四个 2 B 场景的 28 轮采样。`static.jsonl` 记录 7 轮 4 KiB 静态文件采样。`udp.txt` 记录普通 UDP 会话交接与重载。
- `stream-build.json` 和 `stream.sha256` 单独记录 Stream 的受测提交和文件摘要。清单覆盖 [56 轮采样](measurements/stream.jsonl)、`stream-Cargo.lock`、`stream-SHA256SUMS` 和[本次新增的负载工具源码](../../stream-load/)。`stream-SHA256SUMS` 对应实际运行的 Stream 程序、Go 客户端与回显端共用的程序、Python 编排脚本。

在仓库根目录使用 Node.js 22 或更高版本执行以下命令。测试会校验摘要、逐轮数据、各指标中位数与静态表格，不会启动服务。第二条命令打印本次报告的输入字段。

```sh
node --test tools/handbook/report/report.test.mjs
node --input-type=module <<'JS'
import { readMeasurements } from './tools/handbook/report/measurements.mjs'
console.log(JSON.stringify(await readMeasurements(), null, 2))
JS
```

手册生成器核对当前程序输入摘要后，将基础批次完整提交号传给 `renderReport(revision)`。缺少版本、缩写和其他版本均返回“当前版本尚无实测数据”。Stream 补测还须匹配基础批次的程序输入和运行环境。数据缺失、摘要不一致、采样不完整或含错误时，构建会失败。无脚本时可按场景和指标展开数据表。图表复用这些表格，每次只呈现一个场景的一项指标。

## 统计口径

HTTP 使用 `builds/http-only.toml` 装配的同一个二进制，1 个 worker，关闭访问日志。每路预热至少 400 ms，建连和握手在计时前完成。客户端闭环发压，每轮计时 2 秒。四个 2 B 场景按轮交替使用正向、反向顺序，每个场景每轮重新启动服务。Go 客户端和模拟上游各设 `GOMAXPROCS=2`。

- `inline` 使用 HTTP/1.1 明文、128 个长连接和内联响应。每次收到并校验响应后再发下一个请求。
- `h2` 使用 HTTP/2 与 TLS，4 个连接，每连接 32 路并行流，每连接每秒新建流上限设为 100 万。
- `off` 使用 HTTP/3 与 QUIC，4 个连接，每连接 32 路并行流，每连接每秒新建流上限设为 100 万，小响应合并关闭。
- `h1` 使用 HTTP/1.1 明文反向代理，128 个客户端长连接，上游是同机 Go 服务，返回固定长度响应，代理空闲连接池上限为 1,024。
- 静态文件单独运行 `inline --static-bytes 4096`，客户端用 16 个明文 HTTP/1.1 长连接请求已预热的 `/bench` 文件，使用标准库解析并完整校验响应。

每轮吞吐量为计时内完成的成功请求数 `within` 除以 2 秒。延迟从客户端实际发起请求计至响应校验完成，包含收尾请求。客户端将本轮所有并发通道的样本合并排序，按向上取整的排名取 `p99_us` 和 `p999_us`。`errors` 已含收尾错误。所有指标均先按原始精度取中位数，再按页面精度显示。

Stream 的计时和数据校验方法如下。

- 使用 128 条持久 TCP 连接或 128 个持久 UDP 会话，单个数字 IP 上游。TCP 双向按固定长度收发，代理缓冲区为 16 KiB。UDP 每次发一个数据报并等待同尺寸回包，回显端由一个 goroutine 处理单个套接字。未启用 TLS、PROXY Protocol、主动探测或限速。
- 每次单独启动客户端和回显端，两者各设 `GOMAXPROCS=2`。转发场景同时启动新的 Maia 进程。奇数轮依次测 TCP 64 B、TCP 16 KiB、UDP 64 B、UDP 1,200 B，每组先直连再转发。偶数轮将全部 8 项倒序执行。
- 每路闭环预热至少 400 ms。驱动在起跑前核对每一跳的已连接套接字数，随后统一计时 2 秒。每路最多 1 个在途请求。载荷包含 8 字节通道号、8 字节递增序号和校验内容。客户端逐字节比对回显，收发超时为 4 秒，失败立即停止该路，不重试。
- 吞吐量取 `within / 2`，单向有效载荷取每秒往返数乘载荷字节数再除以 1,048,576。每次往返只计一次应用发送量，回包和代理第二跳均不重复计入。延迟从写入前计至完整校验结束，含收尾。每轮先合并所有通道的纳秒样本，按向上取整的排名取分位数。
- 网络计数取容器网络命名空间在发出起跑指令前至客户端退出后的差值，含收尾。UDP 直连每次往返经过 2 个数据报，转发经过 4 个，内核收、发计数各自按此校验。`worker_cpu_ns` 为同一采样区间内 worker 存活线程的调度运行时间差。每轮除以 `ok` 后再取中位数，包含连接收尾期间的工作。`worker_rss_kib` 在客户端退出后读取，此时 TCP 连接可能已释放，UDP 会话仍可能驻留。该值不能代表峰值内存。

普通 UDP 重载使用 Core 的 `tools/udp_sessions.rs` 测试代理，单独验证会话交接。初始 4 个 worker，随后按 2、3 交替重载。重载耗时取第 2 至 13 代的 `ready_and_retired_us`，从发出命令计至驱动确认新一代就绪且旧代退出，包含每次状态查询之间的 2 ms 等待，排除首代冷启动。

每轮取一次 `phase=reload` 的完整遍历，遍历耗时取 `elapsed_us`。每个会话发出 8 字节请求并校验回包。前 156 个窗口各 64 个会话，最后一个窗口 16 个会话。窗口 P50 与 P99 按每轮 157 批的整批收发时间计算，不能当作单包延迟。`phase=after` 用于复查交接结果，单独计数。

## 复测步骤

准备 Rust 1.95.0、Linux ARM64 musl 目标、Homebrew Clang 22.1.7、Go 1.22.1 及已缓存的依赖。本次使用 macOS 交叉编译，容器内使用 Python 3.14.6，HTTP 测试另需 OpenSSL 3.5.7。将 `REPORT` 设为本说明旁的 `measurements/` 目录的绝对路径。以下公共环境适用于两批测试，构建命令分别在对应的干净源码根目录运行。

```sh
set -eu
WORK="$(mktemp -d)"
mkdir -p "$WORK/lab"
export CARGO_NET_OFFLINE=true CARGO_TARGET_DIR="$WORK/target"
export CC_aarch64_unknown_linux_musl=/opt/homebrew/opt/llvm/bin/clang
export AR_aarch64_unknown_linux_musl=/opt/homebrew/opt/llvm/bin/llvm-ar
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld
T=aarch64-unknown-linux-musl
```

### Stream 转发

使用受测提交 `a044a4e` 的 Maia 源码和本报告随附的负载工具。工具在本次补测时新增，须从发布报告的目录读取。Go 默认在程序中记录 Git 状态。本次 Go 构建在 `a044a4e` 工作区中进行，当时工具尚未提交。若需核对 Go 程序的逐字节摘要，可在该提交的独立检出目录中复制一份 `tools/stream-load` 后从该副本构建。

```sh
DRIVER="$(cd "$REPORT/../../../stream-load" && pwd)"
mkdir -p "$WORK/stream"
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- generate \
  --plan builds/stream.toml --output-dir target/assembled/stream --release
cp "$REPORT/stream-Cargo.lock" target/assembled/stream/Cargo.lock
cargo build --locked --release --manifest-path target/assembled/stream/Cargo.toml --target "$T"
cp "$WORK/target/$T/release/aeg-maia" "$WORK/stream/maia-stream"
cp "$DRIVER/run.py" "$WORK/stream/"
(cd "$DRIVER" && CGO_ENABLED=0 GOOS=linux GOARCH=arm64 GOPROXY=off go build -trimpath -mod=readonly -o "$WORK/stream/stream-load" .)
```

将 `$WORK/stream` 放入 Linux ARM64 容器。使用 `--network=none --ulimit nofile=131072:131072`，保留可读的 `/proc` 和可写临时目录。以下命令从该目录运行，预跑和正式采样分别使用独立容器。预跑每项只计时 200 ms，不进入报告。正式采样约需 2 分半钟，任一项失败即停止。

```sh
python3 run.py --smoke > smoke.jsonl
python3 run.py > stream.jsonl
```

### HTTP 与 Core UDP 重载

在受测提交 `1150717` 的源码根目录使用上述公共环境。

```sh
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- generate \
  --plan builds/http-only.toml --output-dir target/assembled/http-only --release
cp "$REPORT/assembled-Cargo.lock" target/assembled/http-only/Cargo.lock
cargo build --locked --release --manifest-path target/assembled/http-only/Cargo.toml --target "$T"
cargo build --locked --release --example udp_sessions --target "$T"
cp "$WORK/target/$T/release/aeg-maia" "$WORK/lab/load-default"
cp "$WORK/lab/load-default" "$WORK/lab/load-https"
cp "$WORK/target/$T/release/examples/udp_sessions" "$WORK/lab/"
cp tools/http-load/run.py "$WORK/lab/"
(cd tools/http-load && CGO_ENABLED=0 GOOS=linux GOARCH=arm64 GOPROXY=off go build -mod=readonly -o "$WORK/lab/client" .)
```

将上述 `lab` 目录置于隔离的 Linux ARM64 容器中，确保有 Python 3、OpenSSL、可写临时目录、可用的 Linux 进程信息和回环接口。文件描述符软硬上限设为 131072。每条命令从该目录在独立容器中执行，标准输出另存为对应的原始文件。UDP 驱动进程需要普通进程号，使用父进程启动，避免直接作为容器的 PID 1 查询 master 状态。

```sh
python3 run.py --no-shaping --workers 1 --rounds 7 --duration 2000 --concurrency 128 --modes inline h2 off h1 > http.jsonl
python3 run.py --no-shaping --workers 1 --rounds 7 --duration 2000 --concurrency 16 --modes inline --static-bytes 4096 > static.jsonl
python3 -c 'import subprocess; subprocess.run(["./udp_sessions", "10000", "--diagnostics", "--reloads=12"], check=True)' > udp.txt
```

发布新批次时，先核对受测源码和运行环境。保留程序摘要、装配锁文件和测量记录，按对应清单的文件顺序重算 SHA-256，更新元数据中的提交号、日期、环境及 `manifest_sha256`。审核后同步更新 `measurements.mjs` 的摘要约束、程序输入指纹、场景说明和测试预期，再运行测试和手册构建。仅当程序输入及环境均匹配时才可保留另一批的结果，逐场景标明实际来源。
