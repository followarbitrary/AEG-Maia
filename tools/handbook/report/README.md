# AEG Maia 本次实测记录

2027-01-02 从本地与远端 `master` 一致的提交 `1150717548ff06abc2b9a8e07b1f649b528850c4` 导出源码，独立构建 Release 程序。仓库根包版本为 0.1.0。运行环境为 Apple M3 Pro 主机上的 Podman AppleHV 虚拟机，Linux 7.1.3-200.fc44.aarch64，4 个虚拟 CPU，4 GiB 内存。容器设置 `--network=none`，所有流量均在容器回环接口内。客户端和服务端共用虚拟机，未绑核，未注入延迟或丢包。

本次只测短时回环负载。HTTP 使用仅装配 HTTP 模块的程序，普通 UDP 使用 Core 测试代理。两者均未测量 Stream 模块的转发性能。结果不能用于推算生产容量、跨机网络、Windows 表现或默认手册首页的加载耗时。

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

## 普通 UDP 连续重载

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

- `build.json` 记录受测提交、环境、构建配置和原始文件清单摘要。`raw.sha256` 覆盖本次原始输出、装配依赖锁文件和程序摘要清单。
- `SHA256SUMS` 记录实际运行的客户端、脚本和二进制文件摘要。运行前后的宿主与虚拟机文件摘要已核对。包内不含可执行文件、私钥或临时镜像。
- `http.jsonl` 记录四个 2 B 场景的 28 轮采样。`static.jsonl` 记录 7 轮 4 KiB 静态文件采样。`udp.txt` 记录普通 UDP 会话交接与重载。

在仓库根目录使用 Node.js 22 或更高版本执行以下命令。测试会校验摘要、逐轮数据、各指标中位数与静态表格，不会启动服务。第二条命令打印本次报告的输入字段。

```sh
node --test tools/handbook/report/report.test.mjs
node --input-type=module <<'JS'
import { readMeasurements } from './tools/handbook/report/measurements.mjs'
console.log(JSON.stringify(await readMeasurements(), null, 2))
JS
```

`renderReport(revision)` 只接受本批受测程序的完整提交号。缺少版本、缩写和其他版本均返回“当前版本尚无实测数据”，不附带图表样式、脚本或数值。受测版本匹配但数据缺失、摘要不一致、采样不完整或含错误时，构建会失败。页面仅写入经审核的构建标识、测试条件、指标和计数。无脚本时可按场景和指标展开数据表。图表复用这些表格，每次只呈现一个场景的一项指标。

## 统计口径

HTTP 使用 `builds/http-only.toml` 装配的同一个二进制，1 个 worker，关闭访问日志。每路预热至少 400 ms，建连和握手在计时前完成。客户端闭环发压，每轮计时 2 秒。四个 2 B 场景按轮交替使用正向、反向顺序，每个场景每轮重新启动服务。Go 客户端和模拟上游各设 `GOMAXPROCS=2`。

- `inline` 使用 HTTP/1.1 明文、128 个长连接和内联响应。每次收到并校验响应后再发下一个请求。
- `h2` 使用 HTTP/2 与 TLS，4 个连接，每连接 32 路并行流，每连接每秒新建流上限设为 100 万。
- `off` 使用 HTTP/3 与 QUIC，4 个连接，每连接 32 路并行流，每连接每秒新建流上限设为 100 万，小响应合并关闭。
- `h1` 使用 HTTP/1.1 明文反向代理，128 个客户端长连接，上游是同机 Go 服务，返回固定长度响应，代理空闲连接池上限为 1,024。
- 静态文件单独运行 `inline --static-bytes 4096`，客户端用 16 个明文 HTTP/1.1 长连接请求已预热的 `/bench` 文件，使用标准库解析并完整校验响应。

每轮吞吐量为计时内完成的成功请求数 `within` 除以 2 秒。延迟从客户端实际发起请求计至响应校验完成，包含收尾请求。客户端将本轮所有并发通道的样本合并排序，按向上取整的排名取 `p99_us` 和 `p999_us`。`errors` 已含收尾错误。所有指标均先按原始精度取中位数，再按页面精度显示。

普通 UDP 使用 Core 的 `tools/udp_sessions.rs`。初始 4 个 worker，随后按 2、3 交替重载。重载耗时取第 2 至 13 代的 `ready_and_retired_us`，从发出命令计至驱动确认新一代就绪且旧代退出，包含每次状态查询之间的 2 ms 等待，排除首代冷启动。

每轮取一次 `phase=reload` 的完整遍历，遍历耗时取 `elapsed_us`。每个会话发出 8 字节请求并校验回包。前 156 个窗口各 64 个会话，最后一个窗口 16 个会话。窗口 P50 与 P99 按每轮 157 批的整批收发时间计算，不能当作单包延迟。`phase=after` 用于复查交接结果，单独计数。

## 复测步骤

在该提交的干净源码目录准备 Rust 1.95.0、Linux ARM64 musl 目标、Homebrew Clang 22.1.7、Go 1.22.1 及已缓存的依赖。本次使用 macOS 交叉编译，容器内使用 Python 3.14.6 与 OpenSSL 3.5.7。将 `REPORT` 设为本说明旁的 `measurements/` 目录的绝对路径，再在受测源码根目录执行。生成装配项目后，复制保留的装配锁文件以固定复测依赖。

```sh
set -eu
WORK="$(mktemp -d)"
mkdir -p "$WORK/lab"
export CARGO_NET_OFFLINE=true CARGO_TARGET_DIR="$WORK/target"
export CC_aarch64_unknown_linux_musl=/opt/homebrew/opt/llvm/bin/clang
export AR_aarch64_unknown_linux_musl=/opt/homebrew/opt/llvm/bin/llvm-ar
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld
T=aarch64-unknown-linux-musl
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

发布新批次时，先核对受测源码和运行环境。保留程序摘要、装配锁文件和测量记录，按 `raw.sha256` 的文件顺序重算 SHA-256，更新 `build.json` 中的提交号、日期、环境及 `manifest_sha256`。审核数据后同步更新 `measurements.mjs` 中的 `measuredRevision` 与 `metadataDigest`（`build.json` 的 SHA-256）、手册生成器的程序源码指纹、场景说明和测试预期。重新运行测试和手册构建。避免在同一份报告里混用不同批次。
