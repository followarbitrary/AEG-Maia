# Stream 四层代理

Stream 转发 TCP 字节流和 UDP 数据报，不解析应用协议。可将 TLS 加密流量透传给后端，证书和握手由后端处理。监听由模块声明，Core 负责绑定和交接。未配置监听时不开放端口。

## 启动

在仓库根目录执行以下命令。示例在同一个 `127.0.0.1:9000` 上提供两种服务。请先启动 TCP 后端 9001、9002 和 UDP 后端 9003。

```sh
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/stream.toml --output-dir target/assembled/stream --release
app="$PWD/target/assembled/stream/target/release/aeg-maia"
"$app" check -c examples/stream.toml
"$app" run -c examples/stream.toml
```

在另一终端用 `aeg-maia status --json` 检查当前代和 UDP 托管状态。修改配置后先运行 `check`，再用 `aeg-maia -s reload` 切换，用 `aeg-maia -s stop` 优雅停机。控制命令需使用同一可执行文件和工作目录，或用 `-p` 指明 PID 文件。Windows 使用对应的 `aeg-maia.exe`。

[Stream 计划](../../builds/stream.toml)只注册 Stream。可以按[模块装配说明](../../docs/module-assembly.md)将其和 HTTP、Echo 一同编入应用，例如使用 `--module modules/http --module modules/stream` 并指定新的输出目录。多个模块共用 `memory.region_bytes`，请用实际装配的程序检查完整配置。

## 配置监听

完整配置见 [examples/stream.toml](../../examples/stream.toml)。可以分别重复 `[[modules.stream.tcp]]` 和 `[[modules.stream.udp]]`。两种监听都需要以下字段。

| 字段 | 含义 |
| --- | --- |
| `name` | 同一传输协议内唯一的非空名称，不能包含 `::`。UDP 重载时保持名称不变。 |
| `listen` | 数值 IP 和非零端口，可使用通配地址，例如 `0.0.0.0:9000` 或 `[::]:9000`。 |
| `backends` | 1 至 64 个不同的单播端点，支持 `"127.0.0.1:9001"` 和 `{ address = "[::1]:9002", weight = 2 }` 混用。端口和权重取 1 至 65535，默认权重 1。只支持数值地址。 |

配置检查拒绝同协议内可确认的本机转发环路，包括指向通配监听的回环地址、已声明的本机地址和 UDP 源地址。运行时还会拒绝将流量直接转回本次连接或数据报的实际本地目的地址。涉及未声明网卡的多跳环路及外部 NAT 回流需要部署时核对。IPv6 链路本地地址必须带接口索引，其他地址不允许作用域编号。

负载均衡按 **worker 和监听** 独立计算。默认 `balance = "round_robin"` 使用平滑加权轮询。TCP 按新连接、UDP 按新会话选择。各 worker 在启动时重置调度顺序，少量连接在多个 worker 间分散时，比例可能偏离权重。

## TCP

建连期间先保留客户端数据在内核缓冲区。后端拒绝连接、不可达或超时时，在剩余时间内改试其他后端，每个端点最多一次。遇到本机资源耗尽或检测到客户端重置时停止建连。成功建连后固定后端，任一方向发生不可恢复的 I/O 错误即关闭连接，避免重放字节。正常 EOF 会在该方向的数据写完后传递 FIN，另一方向仍可继续发送。重载后旧 worker 继续服务已有连接，直到双向结束、超时或 Core 强制排空。

| 选项 | 默认值 | 范围和行为 |
| --- | --- | --- |
| `balance` | `"round_robin"` | 也可选 `"least_conn"`。按当前连接数除以权重选择最小者，平局时使用平滑加权轮询。计入正在建连和半关闭的连接。 |
| `max_connections` | 1024 | 1 至 1048576。每个 worker 每个监听的上限，超限关闭新连接。 |
| `buffer_bytes` | 16384 | 1024 至 65536。每个方向最多保留一块未写完的缓冲区。写入受阻时暂停对应方向的读取。 |
| `connect_timeout_ms` | 5000 | 1 至 86400000。每次建连的最长等待时间。 |
| `connect_budget_ms` | 10000 | 1 至 86400000。从接纳客户端开始的总建连时限。省略时取 `connect_timeout_ms` 的两倍，最高 86400000。每次尝试的时限还受剩余时间除以剩余候选数（含本次）的限制。 |
| `idle_timeout_ms` | 60000 | 1 至 86400000。建连后双向均无进展的时限。 |

每个已连接的代理会话占用两个 TCP 套接字。同一 worker 的各监听按容量共享空闲暂存区，按 2 的幂向上取整，每种容量最多保留一块，共计最多 127 KiB。待写数据独占原缓冲区。请结合并发上限规划文件描述符和内存。

## UDP

`[modules.stream.udp.session]` 直接使用 [Core 托管 UDP 配置](../../docs/udp-sessions.md#模块接入)，仅支持 `datagram` 粒度和加权轮询。客户端 IP 和端口、实际本地目的 IP 和端口共同标识会话。每个会话独占一个连接到后端的 UDP 套接字，保留报文边界和零长度报文，不要求请求和响应一一对应。

- 默认源地址为 `127.0.0.1`，端口范围为 10000 至 29999。远端后端须配置同地址族、可路由的本机 `source_ips`。用 `source_port_first` 和 `source_port_last` 划出独用段，避免与其他监听、后端、服务或系统临时端口重叠。
- 默认 `max_sessions = 4096`，`idle_timeout_ms = 60000`。过期后源端点还会隔离 `reuse_hold_ms`，默认 120000 毫秒。源池需同时容纳活跃会话、隔离端点和换代预留。资源不足时新数据报可能被丢弃。可通过 `status --json` 的 `managed_udp` 检查已登记会话、交接阶段和已检测到的丢包。
- 示例配置预留 32 MiB 共享区，使用平台默认接收队列。Linux 默认 8 个队列，须与 `owner_partitions` 相同。Windows 固定 1 个接收队列，默认 8 个逻辑分区。
- **兼容的配置重载和二进制热升级**保留已托管且未过期会话的原后端、源 IP 和端口。旧 worker 退出后新 worker 仍能接收迟到响应。可调整后端列表和 worker 数，新会话按新配置选择。保留监听名、地址、整个 `session` 计划和共享区布局。切换间隙仍受内核队列和 UDP 丢包影响。
- 两端都需支持[普通 UDP 热升级](../../docs/udp-sessions.md#二进制热升级)扩展帧。修改源池、超时、容量等会话计划需安排完整重启，原会话随之结束。

## 回归

```sh
cargo test --locked --manifest-path modules/stream/Cargo.toml
export AEG_MAIA_STREAM_TEST_BIN="$PWD/target/assembled/stream/target/release/aeg-maia"
cargo test --locked --features runtime-tests --test stream_runtime
```

[进程测试](../../tests/stream_runtime.rs)在 Linux 和 Windows 启动独立装配的程序，覆盖双向转发、半关闭、失败切换、负载均衡、端口隔离和 TCP/UDP 同端口重载。
