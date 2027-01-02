# Stream 四层代理

Stream 转发 TCP 字节流和 UDP 数据报。TCP 可以透传 TLS、按 ClientHello 的 SNI 分流，也可以在代理上终止 TLS 并单独加密上游连接。监听由模块声明，Core 负责绑定和交接。未配置监听时不开放端口。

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
| `backends` | 1 至 64 个不同的单播端点，支持 `"127.0.0.1:9001"` 和 `{ address = "[::1]:9002", weight = 2 }` 混用。也支持 `"db.example.org:5432"`。端口和权重取 1 至 65535，默认权重 1。 |

配置检查拒绝同协议内可确认的本机转发环路，包括指向通配监听的回环地址、已声明的本机地址和 UDP 源地址。运行时还会拒绝将流量直接转回本次连接或数据报的实际本地目的地址。涉及未声明网卡的多跳环路及外部 NAT 回流需要部署时核对。IPv6 链路本地地址必须带接口索引，其他地址不允许作用域编号。

## 上游与调度

每个监听的默认后端列表和每一条 SNI 规则分别形成一个后端组。**同一组的调度、连接计数、故障和探测状态在各 worker 间共享**。兼容重载时配置不变的组继续使用原状态。修改组的后端、顺序、权重、调度算法、健康策略或上游传输设置会创建独立状态。在原路径替换上游 CA 文件或客户端证书链并重载后，新组不会继承旧证书校验失败造成的冷却时间。TCP 按新连接、UDP 按新会话选择，已有连接和会话保持原后端。

| `balance` | 适用协议 | 行为 |
| --- | --- | --- |
| `round_robin` | TCP、UDP | 默认，平滑加权轮询。 |
| `least_conn` | TCP | 比较活动连接数除以权重，平局时用平滑加权轮询。计入拨号中、半关闭和旧代排空中的连接。 |
| `ip_hash` | TCP、UDP | 将客户端 IP 的哈希值映射到加权区间，首选不可用时按列表顺序查找。 |
| `consistent_hash` | TCP、UDP | 用客户端 IP 和后端地址做加权 Rendezvous 一致性哈希。增删一个节点时，未受该节点影响的客户端仍然选中原节点。 |

两种哈希都忽略客户端端口，将 IPv4 映射地址归一化为 IPv4。TCP 收到可信 PROXY 头时使用其中的源 IP。所有后端都不可用时关闭新 TCP 连接或拒绝新 UDP 会话。哈希选路也遵守故障摘除。

监听地址仍须是数值 IP。上游支持带端口的 ASCII DNS 名，允许尾点。配置校验只检查语法。每个 worker 在启动时预热 [Core 异步解析器](../../src/net/resolver.rs)，成功缓存 60 秒，失败缓存 5 秒，每个名称最多保留 8 个地址。一个名称只占一个权重和一个健康状态。TCP 在总建连期限内尝试多个解析结果。遇到本机不支持的地址族时继续尝试其他地址。若当前 worker 的解析队列已满，TCP 会尝试其他可用节点，并保留原节点的健康状态。UDP 使用首个符合源地址族和路由约束的结果。UDP 首包到达时若解析仍在进行，先尝试其他可用后端。没有可用结果时该包会被丢弃。已建会话不随 DNS 变化迁移。

DNS 结果还会检查本机监听、单播地址、UDP 源池和地址族。为避免解析变化引入环路，禁止 DNS 后端指向已知的同协议本机 Stream 监听。请使用数字地址配置需要的本机转发链。

## 主动检查与被动摘除

在每个监听内设置 `health`。以下示例的两个 TCP 后端都接受 TCP 连接探测。

```toml
[[modules.stream.tcp]]
name = "database"
listen = "127.0.0.1:5432"
backends = ["db-a.example.org:5432", { address = "db-b.example.org:5432", weight = 2 }]
balance = "least_conn"
health = { max_fails = 2, fail_timeout_ms = 30000, interval_ms = 5000, timeout_ms = 1000, fall = 3, rise = 2 }
```

| 字段 | 默认值 | 用途 |
| --- | --- | --- |
| `max_fails` | 1 | 连续失败达到阈值后临时摘除。设为 0 关闭被动摘除。 |
| `fail_timeout_ms` | 10000 | 从被动摘除到允许重试的等待时间。 |
| `interval_ms` | 0 | 0 关闭主动探测。正值指定上次探测完成后，下一次探测的最短间隔。 |
| `timeout_ms` | 1000 | 一次探测的总期限，包括解析和所有地址尝试。 |
| `fall`、`rise` | 2、1 | 主动探测连续失败和恢复所需的连续成功次数，均须大于 0。 |
| `send`、`expect` | 无 | UDP 开启主动检查时必填。发送单个数据报，完整响应必须逐字节匹配，两个字符串各 1 至 1024 个 UTF-8 字节。 |

时间单位为毫秒，正值上限为 86400000。探测在 worker 的事件循环中异步推进，同一节点由一个 worker 领取探测任务，每个 worker 最多同时进行 32 个探测。建议超时明显大于事件循环的 10 毫秒轮询间隔。主动摘除需由成功探测恢复。被动摘除后启动的探测连续成功达到 `rise` 时，可以提前结束冷却。摘除前发出的探测即使随后成功，也不能提前恢复节点。worker 开始排空或因本地资源不足无法完成探测时，会交还任务，保留原有健康状态。

- TCP 主动检查只验证 TCP 建连，连接成功后立即关闭，无 PROXY 头、TLS 握手或业务数据。实际连接的解析、拨号及上游 TLS 握手失败可触发被动摘除。成功转发后不重放数据。
- UDP 主动检查使用独立的临时源端口。例如 `health = { interval_ms = 5000, timeout_ms = 1000, send = "ping", expect = "pong" }`。被动检查使用已连接套接字报告的拒绝、重置、不可达和超时错误。如果多个配置项当前选择同一 IP 和端口，它们都会收到该端点的被动检查结果。已移除的端点不再影响新组。单纯没有响应不会触发被动摘除。

## TCP

普通透传在拨号期间将客户端数据留在内核缓冲区。后端拒绝连接、不可达或超时时，在剩余时间内改试其他后端，每个配置节点最多选择一次，域名节点的每个候选地址最多拨号一次。遇到本机资源耗尽或检测到客户端重置时停止建连。成功建连后固定后端，任一方向发生不可恢复的 I/O 错误即关闭连接，避免重放字节。正常 EOF 会在该方向的数据写完后传递 FIN，另一方向仍可继续发送。重载后旧 worker 继续服务已有连接，直到双向结束、超时或 Core 强制排空。

| 选项 | 默认值 | 范围和行为 |
| --- | --- | --- |
| `max_connections_per_ip` | 0 | 按监听名和有效客户端 IP 跨 worker、跨代计数，超限拒绝新连接。0 关闭计数，重载时从 0 开启只统计之后接纳的连接。 |
| `max_connections` | 1024 | 1 至 1048576。每个 worker 每个监听的上限，超限关闭新连接。 |
| `buffer_bytes` | 16384 | 1024 至 65536。每个方向最多保留一块未写完的缓冲区。写入受阻时暂停对应方向的读取。 |
| `connect_timeout_ms` | 5000 | 1 至 86400000。每次建连的最长等待时间。 |
| `connect_budget_ms` | 10000 | 1 至 86400000。从接纳客户端开始的总建连时限，含 PROXY 头、ClientHello 预读、DNS 和两端 TLS。省略时取 `connect_timeout_ms` 的两倍，最高 86400000。每次尝试的时限还受剩余时间除以可用候选数（含本次）的限制。已摘除的节点不参与分配。 |
| `idle_timeout_ms` | 60000 | 1 至 86400000。建连后双向均无进展的时限。TLS 密文实际写入套接字也算进展。等待限速额度和定时器唤醒的时间不计入空闲时长。 |

每个已连接的代理会话占用两个 TCP 套接字。同一 worker 的各监听按容量共享空闲暂存区，按 2 的幂向上取整，每种容量最多保留一块，共计最多 127 KiB。待写数据独占原缓冲区。请结合并发上限规划文件描述符和内存。

### PROXY Protocol、SNI 和 TLS

```toml
[[modules.stream.tcp]]
name = "edge"
listen = "127.0.0.1:8443"
backends = ["default.example.org:443"]
sni_routes = { "db.example.org" = ["db.internal.example.org:443"], "*.example.org" = ["other.example.org:443"] }
proxy_protocol = true
trusted_proxies = ["127.0.0.1", "::1"]
send_proxy_protocol = "v2"
```

本例要求前置代理发送 v1 或 v2 头，后端必须先读取 v2 头再处理原始 TLS 流。三个功能可以单独开启。

1. 入站 `proxy_protocol = true` 必须同时配置 `trusted_proxies`，按直连对端的精确 IP 匹配。仅在受控网络允许可信代理访问该监听。缺失或损坏的头、非信任对端会导致连接关闭。v1 UNKNOWN 和 v2 LOCAL 等无端点头用直连 IP 限流和调度，转发时也不声明端点。
2. `sni_routes` 按大小写无关的精确名称优先匹配，再尝试单层通配符。没有 SNI 或未命中时使用默认 `backends`，命中组全部不可用时直接关闭。仅配置分流时要求合法的 TLS ClientHello，最多预读 128 KiB，支持跨 record 分片，原始字节按顺序透传。省略分流和入站 TLS 时可直接转发任意 TCP 协议。
3. `send_proxy_protocol` 取 `"off"`（默认）、`"v1"` 或 `"v2"`。开启时将原始源和目的端点写在上游 TLS 或数据之前，不复制入站 TLV。

在同一个 TCP 监听内增加以下任一项可单独启用对应方向的 TLS。两项一起使用时，代理解密入站流并与后端独立握手。证书路径按 Core 配置规则解析，使用实际证书运行 `check`。

```toml
tls = { certificate = "edge.pem", private_key = "edge.key", handshake_timeout_ms = 5000 }
upstream_tls = { ca_file = "origin-ca.pem", handshake_timeout_ms = 5000 }
```

- `tls` 使用 PEM 证书链和匹配私钥。支持 `server_names`、`sni` 证书列表、`unknown_sni`、`missing_sni`，以及 `client_auth` 和 `client_ca_file`。证书选择独立于后端分流，TLS 握手成功后再选后端。
- `upstream_tls` 始终验证证书。默认使用系统信任根，指定 `ca_file` 可改用私有 CA。默认验证后端 DNS 名并发送相应 SNI，数字 IP 则验证 IP SAN。可设置精确的 `server_name` 覆盖该监听所有组的身份，或成对提供 `client_cert` 和 `client_key`。两端都不协商 ALPN。详见 [Core TLS](../../docs/tls.md)。

## 上下行限速

`upload_rate` 是客户端到后端的每秒字节数，`download_rate` 是后端到客户端的每秒字节数。两个方向独立，均默认 0 表示不限速。设置在监听上，例如 `upload_rate = 1048576` 和 `download_rate = 4194304`。

- TCP 按连接计费，通过定时器和背压延迟写入。初始额度约 10 毫秒，空闲时最多积累约 100 毫秒且不超过 64 KiB。TLS 终止时统计应用明文，透传时统计实际转发的字节，不计代理生成的 PROXY 头。
- UDP 按会话计费，每个方向最多积累 1 秒额度，余额不足时丢弃完整数据报。满额时允许单个超出额度的包，之后按实际长度扣费。重载交接后新 worker 重新计费。

## 共享内存与升级

启用 Stream 监听后新增 `stream::pool` 和 `stream::admission` 两个共享区。**从未包含这些区域的旧版本升级，需要完整重启一次**。从无监听切换到首个监听，或删除最后一个监听也会改变布局。使用 HTTP 等模块混合装配时请检查总预算。

设 `B = memory.region_bytes / 80 + max(0, memory.region_bytes - 16 MiB) / 16`，各项整数向下取整。调度区取 `min(B, 256 KiB)`，每个后端占 128 字节，每个组每个 worker 另占 128 字节（`least_conn` 每 12 个后端占一块，向上取整）。IP 区取 `min(B, 4 MiB)`，每个启用限额的监听、IP、worker 组合占 40 字节。表满或探测范围内没有可用记录时拒绝新连接。重载时需要为新旧两代同时保留容量，调大 `region_bytes` 需重启。

## UDP

`[modules.stream.udp.session]` 直接使用 [Core 托管 UDP 配置](../../docs/udp-sessions.md#模块接入)，使用 `datagram` 粒度，支持加权轮询和两种哈希策略。客户端 IP 和端口、实际本地目的 IP 和端口共同标识会话。每个会话独占一个连接到后端的 UDP 套接字，保留报文边界和零长度报文，不要求请求和响应一一对应。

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

[进程测试](../../tests/stream_runtime.rs)在 Linux 和 Windows 启动独立装配的程序，覆盖双向转发、半关闭、失败切换、负载均衡、端口隔离和 TCP/UDP 同端口重载。[扩展用例](../../tests/stream_runtime/features.rs)覆盖跨代配额、主被动健康检查、域名、SNI、PROXY、两端 TLS、原路径更新 CA 后重载和限速。Linux 另测 worker 异常退出后的资源回收。
