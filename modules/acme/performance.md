# ACME 签发、热更新与请求开销验证

## 测量结果

四轮共完成 **12,923,383 次请求和 83,323 次完整握手**，测量期内没有请求或握手失败。相对 master，动态证书组普通 HTTP 请求吞吐变化在 +0.35% 到 +1.80% 之间，TCP + TLS 为 +1.03%，QUIC 为 −1.36%。四轮短测没有显示持续的普通请求吞吐下降。小幅正差也不足以断言存在性能提升。

QUIC 需要单独看。动态证书组的握手 p50 从基线的 1.552 ms 变为 1.633 ms，p99 从 2.018 ms 变为 2.056 ms。首轮 p99 达 4.420 ms，后三轮分别为 2.022、2.007 和 2.090 ms。初版 ACME 也有一轮达 2.530 ms。表中所有轮次均保留。

[单并发 QUIC 复测](tests/bench-serial.csv) 仅改变客户端并发数并单独测量 QUIC，共完成 25,960 次握手。动态证书组与基线的吞吐分别为 813.15 和 813.45 次/秒，相差 −0.04%。p50 分别为 1,217.5 和 1,215.5 微秒，p99 分别为 1,459.5 和 1,466 微秒。此轮静态 https 组也有一次 3.587 ms 的 p99。单并发下没有复现双并发的差距，现有样本无法把尾延迟尖峰归因于证书查找，也不能排除小幅开销。

每秒完成的请求或完整握手次数如下。

| 工作负载 | base | https | old | acme | acme 相对 base | acme 相对 https |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| HTTP/1 | 205,049.8 | 207,023.0 | 207,359.6 | 207,350.2 | +1.12% | +0.16% |
| HTTP/2 | 123,012.6 | 122,768.6 | 122,181.0 | 123,448.4 | +0.35% | +0.55% |
| HTTP/3 | 74,731.2 | 74,342.1 | 76,246.9 | 76,079.4 | +1.80% | +2.34% |
| TCP + TLS | 1,314.4 | 1,324.8 | 1,324.8 | 1,328.0 | +1.03% | +0.24% |
| QUIC | 1,290.2 | 1,291.8 | 1,277.1 | 1,272.7 | -1.36% | -1.48% |

下表给出延迟，单位为微秒。

| 工作负载 | base p50 / p99 | https p50 / p99 | old p50 / p99 | acme p50 / p99 | acme 各轮 p99 范围 |
| --- | ---: | ---: | ---: | ---: | ---: |
| HTTP/1 | 31.5 / 173.5 | 31 / 170 | 30.5 / 168 | 30.5 / 170.5 | 166–172 |
| HTTP/2 | 59 / 220 | 59 / 218 | 59 / 221.5 | 58.5 / 223 | 213–262 |
| HTTP/3 | 95 / 314 | 94.5 / 309.5 | 94 / 315.5 | 93.5 / 310 | 304–313 |
| TCP + TLS | 1514 / 1902.5 | 1505.5 / 1877.5 | 1511 / 1890.5 | 1504.5 / 1881.5 | 1840–1921 |
| QUIC | 1551.5 / 2017.5 | 1616.5 / 2007.5 | 1634 / 2111.5 | 1632.5 / 2056 | 2007–4420 |

[各轮原始数据](tests/bench.csv) 中的 `count` 是测量期内成功完成的操作数，`ops_sec` 为每秒完成量，`p50_us` 和 `p99_us` 是客户端观测值。任一连接、响应状态、协议、证书或正文校验失败均终止该轮。表中采用四轮各项指标的中位数，百分比基于未取整的中位数。没有剔除慢轮次。

## 对照与限制

| 数据标识 | 代码和装配 | 证书来源 |
| --- | --- | --- |
| base | master `089992e`，https | 静态 PEM |
| https | 本次修复，https | 静态 PEM |
| old | 初版 `226cde1`，acme | 动态，已持久化 |
| acme | 本次修复，acme | 动态，已持久化 |

- Apple M3 Pro 上的 Podman Linux ARM64 虚拟机，4 vCPU，4 GiB，内核 7.1.3-200.fc44.aarch64。Rust 1.95.0，release，`aarch64-unknown-linux-musl`。Go 1.22.1，quic-go 0.48.2。四组共同依赖的版本保持一致。服务端单 Worker 绑定 vCPU 0，客户端绑定 2、3 并设置 `GOMAXPROCS=2`。通过回环地址访问，每组都重新启动服务。使用相同的 ECDSA P-256 私钥和 90 天证书。动态组在启动前预置同一份有效证书，启用后台维护，未触发外部网络访问。四轮对照完成后，另加了启动阶段的账号目录校验和证书发布前的密钥用途校验。请求和握手路径未再变更。单并发复测和最终端到端回归包含这两项检查。
- 固定响应体为 2 字节，关闭访问日志。各组统一将每连接的流、帧及控制帧限制设为 524288 次/秒，避免测试先触发每连接的保护阈值。生产配置不变。四种构建平衡轮换顺序，每项预热 350 毫秒、计时 2 秒。
- HTTP/1 为明文长连接，HTTP/2 与 HTTP/3 分别复用 TLS 和 QUIC 连接，均为 8 个闭环并发客户端。TLS 为 TCP 建连加 TLS 1.3 完整握手，QUIC 为新 UDP 套接字和 HTTP/3 ALPN 握手。两项均为 2 并发，包含客户端验证及关闭开销，禁止会话恢复。此处的 p99 不包含开放负载模型中的计划排队时间。
- 请求压测覆盖日常流量。普通 URI 未命中注入前缀时不查挑战共享区。有其他阶段处理器时，仅在执行阶段检查前缀。静态证书路径只取原有引用，动态路径按 SNI 读取本进程不可变快照并检查有效期。握手不解析 PEM，不读取状态文件或共享证书区，也不等待签发者锁。
- 这些是单机稳态结果。不能据此推断公网 CA 速度、生产峰值容量、Windows 性能或轮换瞬间的 p99。证书轮换后，相关 TLS 上下文会清空恢复缓存并在握手超时窗口内暂停写入，期间可能有更多完整握手。多 Worker 热更新的正确性另用下面的测试验证。

## 正确性验证

[回环 CA 测试](tests/acme_test.go) 校验签名、CSR、两个域名的 HTTP-01，以及 3 个 Worker 之间的结果可见性。签发前没有占位证书。续期时持续发起 HTTP/1、HTTP/2、HTTP/3 新连接，校验证书链、序号及响应内容，同时保留一条原有连接。检查 ARI 提前续期、拒绝续期后继续使用旧证书、重启后的退避和故障接管。最终 release 回归在成功续期期间完成 425 个并发探测请求，在拒绝续期期间完成 134 个，全部通过。拒绝后等待时间按 CA 响应持久化为 7,200 秒，重启并强制终止新签发者后仍未重复下单。运行命令见[模块说明](README.md#本地验证)。

另用本地 Pebble v2.7.0 严格模式验证两个独立 SNI。终止持锁 Worker 后，恢复到 3 个 Worker，单一签发者接管，Worker 代保持不变，20 次 HTTPS 请求均成功，未多生成私钥。低权限 Worker 使用 UID/GID 99 时也成功签发，目录模式为 0700，文件模式为 0600。这些测试没有向公网上的 CA 下单。

### 回归范围

- Linux ARM64 的 Rust 标准测试通过 2,713 项。另单独运行并通过 6 项需要独立上游或特权环境的测试，合计 2,719 项。其余 12 项默认忽略的用例中，11 项为独立性能或压力测试，1 项要求带 HTTP/3 的 curl。此环境的 curl 仅带 HTTP/2，HTTP/3 使用 quic-go 验证。
- 独立进程测试覆盖跨 Worker 通信、共享内存、定时器、UDP 会话和升级。共享内存测试含 4 个进程各 100,000 次操作、分片和持锁者死亡。ACME 自身测试另含 4 个读线程与 2,048 次挑战槽重用、快速切换证书链和私钥、替换文件锁、过期和跨代挑战失效、落盘中断后的恢复。
- macOS 上所选 Rust 单元及文档测试通过 2,003 项。Windows GNU 目标通过交叉 Clippy 检查，未做 Windows 原生运行验证。

## 复现稳态测试

需要本地 Git 历史、Rust、Go、Python 3、OpenSSL 和 Linux `taskset`，以及可用的 vCPU 0、2、3。以下命令从仓库根目录执行，使用独立输出目录。实测在 macOS 交叉构建，将四个可执行文件和 `probe` 放在同一个目录后，在 Linux 内运行最后一行。以下示例直接在 Linux ARM64 运行，其他架构请同步调整构建目标。

```sh
set -eu
work=$(mktemp -d)
mkdir "$work/bin" "$work/base" "$work/old"
git archive 089992e | tar -x -C "$work/base"
git archive 226cde1 | tar -x -C "$work/old"
cargo build --locked --manifest-path tools/maia-build/Cargo.toml
target=aarch64-unknown-linux-musl
rustup target add "$target"
build_variant() {
    tools/maia-build/target/debug/maia-build generate --core "$1" \
        --plan "$1/builds/$2.toml" --output-dir "$work/app-$3"
    cargo build --manifest-path "$work/app-$3/Cargo.toml" --target-dir "$work/build" \
        --release --target "$target"
    cp "$work/build/$target/release/aeg-maia" "$work/bin/$3"
}
build_variant "$work/base" https base
build_variant "$work/old" acme old
build_variant "$PWD" https https
build_variant "$PWD" acme acme
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go -C tools/http-load build -mod=readonly \
    -o "$work/bin/probe" ../../modules/acme/tests/bench.go
python3 modules/acme/tests/bench.py "$work/bin" > "$work/results.csv"
MAIA_BENCH_SERIAL_QUIC=1 python3 modules/acme/tests/bench.py "$work/bin" > "$work/serial.csv"
```
