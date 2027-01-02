# AEG Maia 本次实测记录

2027-01-02 从本地与远端 `master` 一致的提交 `4cab15639c7e6a7db146ab43ececf146ae574275` 导出源码，独立构建 Release 程序。仓库根包版本为 0.1.0。运行环境为 Apple M3 Pro 主机上的 Podman AppleHV 虚拟机，Linux 7.1.3-200.fc44.aarch64，4 个虚拟 CPU，4 GiB 内存。容器设置 `--network=none`，所有流量均在容器回环接口内。客户端和服务端共用虚拟机，未绑核，未注入延迟或丢包。

本次只测短时回环负载。结果不能用于推算生产容量、跨机网络、Windows 表现或默认手册首页的加载耗时。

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

HTTP 使用 `builds/http-only.toml` 装配的同一个二进制，1 个 worker，关闭访问日志。每路预热 400 ms，闭环发压，7 轮，每轮计时 2 秒。每轮交替使用正向、反向的场景顺序。Go 客户端和模拟上游各设 `GOMAXPROCS=2`。

- `inline` 使用 HTTP/1.1 明文、128 个长连接和内联响应。每次收到并校验响应后再发下一个请求。
- `h2` 使用 HTTP/2 与 TLS，4 个连接，每连接 32 路并行流，每连接每秒新建流上限设为 100 万。
- `off` 使用 HTTP/3 与 QUIC，4 个连接，每连接 32 路并行流，每连接每秒新建流上限设为 100 万，小响应合并关闭。
- `h1` 使用 HTTP/1.1 明文反向代理，128 个客户端长连接，上游是同机 Go 服务，返回固定长度响应，代理空闲连接池上限为 1,024。
- 静态文件单独运行 `inline --static-bytes 4096`，客户端用 16 个明文 HTTP/1.1 长连接请求已预热的 `/bench` 文件，使用标准库解析并完整校验响应。

每轮吞吐量为计时内完成的成功请求数 `within` 除以 2 秒。延迟从客户端实际发起请求计至响应校验完成，包含收尾请求，按每轮的 `p99_us`、`p999_us` 换算成毫秒。右侧中位数先按原始精度计算，再按页面精度显示。35 轮累计计时内成功 13,907,979 次，含收尾成功 13,911,675 次，错误共 0 次。`errors` 已含收尾错误。

普通 UDP 使用 Core 的 `tools/udp_sessions.rs`。10,000 个持久会话，8 个分区，初始 4 个 worker，后续按 2、3 交替连续重载 12 次。重载耗时取第 2 至 13 代的 `ready_and_retired_us`，从发出命令计至新一代就绪且旧代退出。首代冷启动排除。每次重载期间恰好完成一次 `phase=reload` 遍历，窗口最多 64 个会话，共 157 个窗口。窗口 P50 与 P99 统计的是整批收发时间。结束时 10,000 个会话的源地址端口及后端均保持稳定，新会话已使用新后端，错误为 0。

## 复测步骤

在该提交的干净源码目录准备 Rust 1.95.0、Linux ARM64 musl 目标、Homebrew LLVM、Go 1.22.1 及已缓存的依赖。本次使用 macOS 交叉编译。将 `REPORT` 设为本说明旁的 `measurements/` 目录的绝对路径，再在受测源码根目录执行。生成装配项目后，复制保留的装配锁文件以固定复测依赖。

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

将上述 `lab` 目录置于隔离的 Linux ARM64 容器中，确保有 Python 3、OpenSSL、可写临时目录、可用的 Linux 进程信息和回环接口。文件描述符软硬上限设为 131072。每条命令从该目录在独立容器中执行，标准输出另存为对应的原始文件。UDP 驱动进程需要普通进程号，使用父进程启动，避免直接作为容器的 PID 1 查询 master 状态。首次直接启动时未通过此项检查，尚未开始采样，已排除该次启动的输出。

```sh
python3 run.py --no-shaping --workers 1 --rounds 7 --duration 2000 --concurrency 128 --modes inline h2 off h1 > http.jsonl
python3 run.py --no-shaping --workers 1 --rounds 7 --duration 2000 --concurrency 16 --modes inline --static-bytes 4096 > static.jsonl
python3 -c 'import subprocess; subprocess.run(["./udp_sessions", "10000", "--diagnostics", "--reloads=12"], check=True)' > udp.txt
```

发布新批次时，先核对受测源码和运行环境。保留程序摘要、装配锁文件和测量记录，按 `raw.sha256` 的文件顺序重算 SHA-256，更新 `build.json` 中的提交号、日期、环境及 `manifest_sha256`。审核数据后同步更新 `measurements.mjs` 中的 `measuredRevision` 与 `metadataDigest`（`build.json` 的 SHA-256）、手册生成器的程序源码指纹、场景说明和测试预期。重新运行测试和手册构建。避免在同一份报告里混用不同批次。
