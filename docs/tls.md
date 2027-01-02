# 核心 SSL/TLS 与业务协议适配

[返回文档目录](README.md) · [入站上下文](#入站上下文的生命周期) · [动态证书](#动态证书) · [出站 TLS](#出站-tls) · [入站 TLS](#tcp-入站-tls) · [证书与启动](#装配与运行) · [Session](#session-策略) · [SNI](#http-sni-证书选择) · [入站 mTLS](inbound-tls.md)

## 分层设计

TCP 入站和出站 TLS 共享核心层的 `aeg_maia::net::tls` 和 `Connection`，握手与密文收发均由 reactor 驱动。HTTP 模块按监听向核心声明证书映射、SNI 策略、ALPN 与会话参数。出站 TLS 策略可以配置在代理路由、命名上游组或单个节点上。其他协议可以独立配置证书和 ALPN。

```text
core socket / readiness reactor
  -> Connection 的 Plain / TLS I/O 分派
  -> 业务统一 Read / Write（HTTP / 其他协议）

readiness callback -> 有界握手状态机 -> 完成 / 失败回调
incoming wire bytes -> 有界 ClientHello 采集 -> 后续指纹算法
```

`Connection::start_tls_context` 与 `Connection::start_tls_client_context` 升级同一连接的读写实现。协议层沿用 `Read`、`Write` 和 `flush`，由核心处理底层套接字。HTTP 适配层根据每个监听启用的协议选择入站 ALPN。普通代理请求和主动探测根据[上游 HTTP 版本](../modules/http/README.md#上游-http-版本)选择出站 ALPN。HTTP/3 入站使用[独立的 QUIC 握手流程](#http3-入站-tls)。

## 入站上下文的生命周期

[核心 TLS 管理器](../src/net/tls/context.rs)按模块名和本地名称管理入站上下文。可复用的 `rustls::ServerConfig` 对应 OpenSSL 的 `SSL_CTX`。每条 TCP 或 QUIC 连接在 worker 内创建独立的 `ServerConnection`，对应 `SSL`。同一连接上的 HTTP 请求或多路复用流沿用该连接的握手结果。

1. [模块校验](../src/module.rs)时，核心先收集所有模块的动态证书声明，再由 `Module::validate_and_declare_tls` 返回 `TlsContextSpec` 列表。每个启用 TLS 的 `listen` 内联表或 `[[modules.http.listeners]]` 表都有独立的 TLS 上下文，按该监听的协议指定 TCP 和 QUIC 的 ALPN。`listen` 全为字符串时，共用 `http::default` 上下文。混用字符串和内联表时，字符串地址仍继承模块设置，每个启用 TLS 的地址各有独立上下文。核心校验静态证书、私钥、动态证书引用、客户端 CA 和所有 SNI 项，构建所需的上下文。`check` 完成后释放校验结果。
2. [Linux master](../src/process/master.rs) 将模板与本代监听分配一起保存。worker 在 `fork` 后调用 `for_worker()`，复用已加载的静态证书和客户端证书校验器，给每个传输创建私有 Session 缓存。同代补拉沿用该代模板，不重新打开入站 PEM 文件。
3. [Windows worker](../src/process/windows.rs) 从 `Init` 配置快照重建上下文，复用这次校验的结果。master 在启动消息中附上静态公开证书链、动态证书声明和客户端 CA 的摘要。文件缺失、密钥不匹配或证书摘要不同都会阻止 worker 就绪。核心不将私钥内容和 TLS 对象写入 IPC 或共享内存。
4. [HTTP 启动](../modules/http/src/lib.rs)时通过 `ctx.tls.tcp` 和 `ctx.tls.quic` 取得各监听所需的类型化句柄。缺少必需的上下文会使启动失败。连接路径无需解析配置、查找上下文或读取证书文件。

## 动态证书

入站默认身份和 `tls.sni` 都可以引用模块发布的证书。以下片段假设装配中已有名为 `vault` 的模块，且它声明了覆盖 `www.example.com` 的 `edge` 绑定。

```toml
[modules.http]
listen = [{ address = "0.0.0.0:443", versions = ["v1", "v2", "v3"], tls = true }]

[modules.http.tls]
server_names = ["www.example.com"]
certificate = "provider://vault/edge"
private_key = "provider://vault/edge"
unknown_sni = "reject"
missing_sni = "reject"
```

- 提供方通过 `Module::certificate_providers` 返回 [CertificateDeclaration](../src/net/tls/provider.rs)。每项包含模块内唯一的名称、非空且不重复的精确 DNS 名和 32 字节的稳定配置摘要。摘要不随证书轮换变化。模块注册顺序不影响引用。
- `certificate` 和 `private_key` 必须使用完全相同的 `provider://模块名/绑定名`。引用处指定的每个 DNS 名都必须在声明中。动态绑定只接受精确名称，静态 SNI 可继续使用单标签通配符。未知、重复或未使用的绑定使配置校验失败。校验阶段无需证书文件。
- 各 worker 在启动时通过 `ctx.tls.publisher(self.name(), "edge")` 获取独立句柄。提供方负责获取、保存和分发证书，在每个 worker 调用 `publish(version, chain_pem, key_pem)`。版本号从 1 开始严格递增，撤回使用更高版本的 `withdraw(version)`。更新无需 reload。
- `validate_certificate` 可在持久化前预检。发布时核心再次校验 PEM 格式、叶证书与私钥匹配、所有声明名称的 SAN 覆盖和证书链的有效期。证书链和私钥分别限 1 MiB。证书来源的信任策略由提供方负责。校验失败或版本过旧时保留旧快照。
- TCP 和 QUIC 使用同一个解析器。新握手原子读取证书和私钥的快照，检查整条链的有效时间，不读取文件或等待提供方。选中的动态证书尚未发布、已过期或已撤回时握手失败，即使存在静态默认证书也不回退。已建立连接不受影响。
- 轮换或撤回会清空所有引用该绑定的 TLS 上下文的 TCP 和 QUIC 会话缓存，旧票据无法恢复会话或用于 0-RTT。为避免旧握手稍后写回票据，缓存在一个 `handshake_timeout_ms` 周期内暂停接收新票据，完整握手照常工作。
- 自定义传输也要执行上下文配置的握手超时，并保留上下文绑定的会话缓存。手动替换 `session_storage` 或对配置副本调用 `configure_sessions` 会使新缓存无法收到轮换通知。

## 出站 TLS

**每种 TLS 策略对应可复用的上下文，每条新建的 TLS 连接对应独立的握手实例。** [Core 的客户端上下文](../src/net/tls/client.rs)由 `TlsContextManager` 管理。以 TCP 为例，`rustls::ClientConfig` 对应 `SSL_CTX`，`rustls::ClientConnection` 对应 `SSL`。

1. [HTTP 模块](../modules/http/src/reverse_proxy/tls.rs)通过 `Module::client_tls_policies` 声明上游 TLS 策略，包括没有显式配置 `proxy_tls` 的 HTTPS 和 WSS。节点策略整体覆盖继承策略。未引用的组和被完全覆盖的策略仍校验显式文件，无需为它们加载系统信任根。
2. master 在启动和重载时通过 Core 预建上下文。校验开关、CA 内容、客户端证书链、传输协议和 ALPN 相同的策略共用一个模板。TCP 的 `http/1.1` 与 `h2` 分别使用 TLS 1.2 或 1.3，QUIC 的 `h3` 只用 TLS 1.3。目标名称和握手期限由连接使用，无需为每个域名或请求创建上下文。需要系统信任根时，Core 在本轮配置校验中加载一次。若没有可用根证书，`check`、启动或本次重载会失败。
3. Linux worker 在 `fork` 后继承本代上下文，复用校验器和客户端证书解析器，重置私有会话缓存。同代补拉也沿用原模板，无需再次读取系统根和显式 PEM 文件。Windows worker 按与入站相同的流程从配置快照重建，在就绪前核对显式 CA、公开证书链和实际使用的系统信任锚摘要。私钥和 TLS 对象不通过 IPC 传输。
4. HTTP worker 启动时通过 `ctx.tls.client_tcp` 和 `ctx.tls.client_quic` 取出预建句柄。缺失策略会导致绑定失败。[拨号流程](../modules/http/src/reverse_proxy/dial.rs)先尝试从连接池取出匹配的连接。命中 Keepalive 时直接复用原 TLS 实例和握手结果。只有新建连接才创建新的 TLS 实例，此时即便使用会话恢复也会执行握手。

[Stream 的上游 TLS](../modules/stream/src/transport.rs) 使用 `ClientTlsProtocol::TcpNoAlpn` 声明 TCP 策略，在 worker 启动时通过 `ctx.tls.client_tcp_without_alpn(&policy, host)` 取得句柄。发往上游的 ClientHello 省略 ALPN 扩展。Stream 始终验证上游证书，优先使用 `upstream_tls.server_name`，省略时按配置中的后端域名或 IP 地址验证。

普通代理使用 `proxy_http_version`，[WebSocket 反向代理](../modules/http/README.md#websocket-反向代理)使用 `websocket_upstream_version`。两者独立选择，默认 `"v1"` 使用 HTTP/1.1 TLS 配置。`"v2"` 的 TLS 连接只提供 `h2`，明文连接直接发送 HTTP/2 前言。`"v3"` 通过[核心 QUIC 客户端](../src/net/quic/client.rs)使用 TLS 1.3 和 `h3`，每个上游都必须启用 TLS。HTTP/2 和 HTTP/3 使用 TLS 时都会校验协商的 ALPN，失败时不降级。客户端证书、信任根、服务端名称和握手超时沿用上游的 TLS 策略。

HTTP/1.1 Upgrade 独占连接。HTTP/2 和 HTTP/3 可在同一 worker 内复用已认证的上游连接，普通请求和 WebSocket 扩展 CONNECT 会话各用一条独立的流。复用要求[连接池分区](../modules/http/README.md#上游连接池)、协议、上游 authority、验证开关、服务端名称、信任根和客户端证书身份一致，且对端地址仍在当前 DNS 结果中。连接不会跨 worker 或 reload 代共享。带 NTLM 或 Negotiate 认证的会话单独建连。

HTTP 模块启用核心的 `quic-client` 特性，出站 QUIC 由 `quinn-proto` 处理传输状态，UDP 就绪通知沿用 worker 的连接事件循环，无需 Tokio。每条上游 QUIC 连接按 `max_concurrent_streams` 预留接收窗口，另预留 128 KiB 发送窗口和 16 KiB 握手缓冲。默认 128 条流时，三项合计约 1.36 MiB，另计数据报、流状态和应用缓冲。同一连接的多个请求和 WebSocket 会话共享一份传输预算，空闲连接仍占用预算。入站 QUIC 仍由核心的 `Server` 处理。

`Connector` 完成 TCP 建连后已将连接注册到 reactor。[`ReverseProxyHandler`](../modules/http/src/reverse_proxy.rs) 调用 `start_tls_client_context` 传入包含校验名称的 TCP 上下文句柄和握手期限，通过 `watch_io` 接收通知。`tls_ready()` 仅检查状态，等待期间返回 `Ok(false)`，校验成功返回 `Ok(true)`。握手失败和超时会保留错误。代理只在 TLS 握手完成后写入 HTTP 请求，待 `flush` 确认密文已发出再接收下一批正文。

普通 HTTP/1.1 上游连接只有在请求和响应均完整结束后才可回池。[连接池](../modules/http/src/reverse_proxy/pool.rs)在入池时调用 `can_pool()`，取出时调用 `try_watch_idle()`，检查通过后才将就绪通知交给新请求。空闲 TLS 连接收到通知时，`is_reusable_tls()` 会复查 TLS 记录边界、未读数据、待写密文、关闭状态及底层套接字。连接池还校验配置的上游地址、当前 DNS 候选、证书名称、校验开关、信任根策略和客户端证书身份。配置示例见 [上游 TLS](../modules/http/README.md#上游-tls)。

出站默认使用系统信任根并认证后端。`ca_file` 将信任范围限定为指定的 PEM 证书包。双向 TLS 还需设置 `client_cert` 与 `client_key`。`verify = false` 仍校验握手签名，但无法确认后端身份。

使用 `proxy_pass` 或 `proxy_backends` 时，继续在路由上配置 `proxy_tls`。使用 `proxy_upstream` 时，在[命名上游组](../modules/http/README.md#命名上游组)的 `tls` 表中设置相同字段，引用路由不能覆盖它。下例假定两个节点都持有覆盖 `api.example.com` 的服务端证书。HTTP Host 仍取选中节点的地址和端口。

```toml
[modules.http.upstreams.api]
backends = [
    { address = "https://10.0.0.8:8443", weight = 2 },
    { address = "https://10.0.0.9:8443" },
]
health = { path = "/ready" }

[modules.http.upstreams.api.tls]
server_name = "api.example.com"
handshake_timeout_ms = 5000
# 使用私有 CA 时启用下一行
# ca_file = "certs/origin-ca.pem"
# 上游要求双向认证时成对启用
# client_cert = "certs/client-chain.pem"
# client_key = "certs/client-key.pem"

[[modules.http.routes]]
match_type = "prefix"
path = "/api/"
proxy_upstream = "api"
```

节点的 `tls = { ... }` 会**完整替换**所在组或路由的策略。仅设置节点级 `server_name` 时，其余字段会采用默认值，包括系统信任根和不发送客户端证书。若仍需私有 CA 或双向认证，请在节点上重新指定相应文件。组内禁止混用明文和 TLS 节点。

[主动健康检查](../modules/http/README.md#负载均衡和健康检查)使用与业务请求相同的节点 TLS 策略。所有代的 worker 按上游组和节点协调探测，多条路由引用同一命名组时共用探测结果。各 worker 独立维护连接池和 TLS 连接。上游状态按 TLS 配置区分，文件按路径识别。在原路径替换证书后 reload，新代重新加载凭据，同时沿用原组的轮询进度和健康状态。

## TCP 入站 TLS

worker 接收 TCP 连接并通过准入检查后，使用启动时保存的句柄升级 TLS。握手状态和超时属于这条连接，协议解析器继续使用同一个 `Connection`。

```rust
use aeg_maia::net::{Connection, Connector, tls};
use std::io;

fn enable_tls(connection: &mut Connection, connector: &Connector,
              context: &tls::TcpTlsContext) -> io::Result<()> {
    connection.start_tls_context(context)?;
    connector.register_connection(connection)
}
```

Linux worker 将连接 reactor 接入主 epoll，Windows worker 通过 WSAPoll 等待连接事件。两者均由可读/可写事件驱动握手与密文收发，并按 TLS 状态更新兴趣，避免持续监听可写事件产生忙转。周期维护仅处理注册、兴趣和超时，不轮询握手网络 I/O。握手回调脱锁执行且至多一次；没有网络事件时超时也会生效。

TLS `Read` / `Write` 面向明文队列，`flush` 在密文未发完时返回 `WouldBlock`。核心事件循环负责将密文写入套接字。`Connection::io_progress()` 保留双向密文字节总数，`Connection::tls_write_progress()` 只累计套接字接受的密文字节，包含 TLS 控制记录。两个计数器溢出时回绕，明文连接均返回 0。

HTTP 等待响应刷写时，只按发送计数的增量刷新空闲时间并检查最低发送速率。接收到的数据和写入 rustls 队列的明文均不计入。`write_timeout_ms` 覆盖最终响应和随后的 `close_notify` 刷写，超过期限直接关闭。

QUIT 不停止核心对仍存活 TLS 连接的服务。HTTP 对尚未完成握手、尚无 HTTP 请求的连接采用取消策略；已有请求继续按原排空规则处理。Drop 取消未交付的握手回调并关闭连接。

## HTTP/3 入站 TLS

启用 `v3` 时，[HTTP 模块](../modules/http/src/tls.rs)声明 ALPN `h3`，核心为 QUIC 构建仅支持 TLS 1.3 的上下文。worker 通过 `ctx.connector.udp_listeners` 取得各监听的全部接收队列，按 TLS 上下文交给独立的 [`aeg_maia::net::quic::Server`](../src/net/quic/mod.rs)。核心通过 `DatagramSocket` 收发 UDP 数据报，在 [QUIC 握手](../src/net/quic/handshake.rs)中按加密级别重组 CRYPTO 帧并调用 rustls。握手受 `handshake_timeout_ms` 和连接空闲期限约束。

[HTTP/3 入站 0-RTT](../modules/http/README.md#连接迁移nat-重绑定与-0-rtt) 默认关闭。`[modules.http]` 下的 `http3_zero_rtt = true` 仅对 QUIC 的 TLS 上下文生效，要求启用有状态会话缓存和 TLS 1.3 票据。票据单次使用，按 worker、配置代、初始双向流数量及接收窗口隔离。[早期数据](../src/net/quic/early.rs) 和 1-RTT 共用应用包号空间。验证客户端 Finished 之前不调用应用层处理器，也不向上游转发早期请求。

证书、客户端认证、SNI 和 Session 策略由对应监听的 TLS 配置决定。同一连接上的请求流共享握手快照。正常退出时取消未完成的握手，已完成握手的连接通过 GOAWAY 排空。重载或[二进制热升级](quic-workers.md#二进制热升级)时，已接纳的请求仍由原 QUIC 连接处理。新接收方转交数据报，原 worker 继续使用原来的密钥和客户端认证结果。详见 [HTTP/3 运行限制](../modules/http/README.md#启用-http3)。

## rustls 与 OpenSSL 的选择

当前采用 **rustls 0.23 + ring**，支持 TLS 1.2 / 1.3，无 Tokio、无全局 crypto provider。ring 含本地编译部分，不将整个加密依赖链称为纯 Rust。

| 后端 | 指纹入口 | 本次取舍 |
| --- | --- | --- |
| rustls | 在 `read_tls` 的输入边界采集原始 ClientHello，增量重组 TLS record / handshake | 保持现有有界非阻塞模型；不依赖 OpenSSL 安装，作为默认后端 |
| OpenSSL | 消息回调提供握手消息，但异常或过大消息不保证触发回调 | 同样可做 JA 指纹，但增加 libssl 原生依赖、FFI 和 WANT_READ / WANT_WRITE 适配；需要其特有生态时再考虑 |

参考：[rustls 数据流设计](https://docs.rs/rustls/0.23.49/rustls/#design-overview)、[OpenSSL 消息回调](https://docs.openssl.org/3.5/man3/SSL_CTX_set_msg_callback/)、[JA3 定义](https://github.com/salesforce/ja3#how-it-works)、[JA4 官方规范](https://github.com/FoxIO-LLC/ja4/blob/main/technical_details/JA4.md)。指纹需求本身不要求切换到 OpenSSL。

## JA 系列指纹入口

核心负责采集首条 ClientHello。TCP 按 TLS record 重组分片，QUIC 重组 Initial 级别的 CRYPTO 数据。两者保留原始 handshake、cipher 与 extension 原序、GREASE、重复项和未知项。重复扩展可能被 TLS 校验拒绝。协商后的版本、cipher、ALPN 不足以反推出客户端指纹。

采集器限制为 128 KiB，完整后冻结；超限、截断或畸形不得作为正常指纹输入。当前只保存首条 ClientHello，不采集 HelloRetryRequest 后第二条 ClientHello，不解密 ECH 内层。**本轮提供原始数据入口，尚未输出 JA3/JA4 哈希**。JA4S 另需 ServerHello，JA4H 属于 HTTP 请求层，不混入通用 TLS 后端。

## 装配与运行

[HTTPS 构建计划](<../builds/https.toml>)只装配 HTTP 模块。以下命令从仓库根目录执行，使用 `target/assembled/http-tls` 作为构建目录。

```sh
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/https.toml --output-dir target/assembled/http-tls --release
mkdir -p certs
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -keyout certs/localhost-key.pem -out certs/localhost.pem -subj /CN=localhost -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1'
```

[主配置](../examples/maia.toml)默认在 `127.0.0.1:8080` 提供明文 HTTP/1.1。生成证书后，取消 `BEGIN OPTIONAL TLS` 和 `END OPTIONAL TLS` 之间所有配置项和表头的注释。该段已包含第二个监听和模块证书配置。保留 8080 监听，标记行、`OPTIONAL SNI` 和 `OPTIONAL ECHO` 仍保持注释。

每个 `[[modules.http.listeners]]` 用 `include` 加载自己的路由文件。路径相对于主配置所在目录解析。

| 监听 | 路由文件 | `GET /health` | `GET /admin` |
| --- | --- | --- | --- |
| `http://localhost:8080` | [listeners/http.toml](../examples/listeners/http.toml) | `ok` | 404 |
| `https://localhost:8443` | [listeners/https.toml](../examples/listeners/https.toml) 中的 `localhost` 站点 | `admin` | `TLS only` |

8443 在 TCP 上通过 ALPN 协商 HTTP/1.1 或 HTTP/2，在 UDP 上通过 QUIC 提供 HTTP/3。要单独验证一个协议，只在第二个监听的 `versions` 数组中保留对应项。

```sh
./target/assembled/http-tls/target/release/aeg-maia check -c examples/maia.toml
./target/assembled/http-tls/target/release/aeg-maia run -c examples/maia.toml
# 在另一终端比较两个监听的响应。
curl -i http://localhost:8080/health
curl -i http://localhost:8080/admin
curl -i --http1.1 --cacert certs/localhost.pem https://localhost:8443/health
curl -i --http1.1 --cacert certs/localhost.pem https://localhost:8443/admin
# v2，curl -V 应列出 HTTP2，响应状态行应为 HTTP/2 200。
curl -i --http2 --cacert certs/localhost.pem https://localhost:8443/health
# v3，curl -V 的功能列表须包含 HTTP3
curl -i --http3-only --resolve localhost:8443:127.0.0.1 --cacert certs/localhost.pem https://localhost:8443/health
```

示例证书仅供开发；生产使用受信任 CA 签发的证书链（叶证书在前），私钥为未加密 PEM，限制文件权限，不提交真实私钥。Windows 上的程序名为 `aeg-maia.exe`，可运行 `check`、`run` 和进程控制命令。若用上述命令生成证书，需自行准备 OpenSSL。

### 监听与证书

建议按上例用 `[[modules.http.listeners]]` 和 `include` 分文件管理监听路由。也可以沿用 `listen` 内联表。以下独立片段只在 8443 启用 HTTP/2 over TLS。

```toml
[modules.http]
listen = [{ address = "127.0.0.1:8443", versions = ["v2"], tls = true }]

[modules.http.tls]
certificate = "certs/localhost.pem"
private_key = "certs/localhost-key.pem"
handshake_timeout_ms = 10000
```

证书和 PID 文件的相对路径以启动工作目录为基准。HTTPS 和 HTTP-only 构建使用同一个 HTTP 模块，默认构建也支持 TLS。

使用静态路径时，`check` 会验证 PEM 和密钥匹配，不创建套接字或线程。启动时，核心按实际打开的文件身份检查入站证书、客户端 CA、出站 CA、客户端证书和相关私钥与 PID、日志文件的冲突。证书文件只接受一个或多个 X.509 证书段，私钥文件只接受一个受支持的私钥段。段外只允许空白字符，不能混入其他类型的 PEM 段或说明文字。worker 启动时取得本代上下文。TCP 通过 `ctx.connector.register_connection` 注册到核心 reactor。证书缺失、密钥错误或握手失败时不会回退到明文。

`listen` 内联表支持以下字段。

| 字段 | 取值与默认行为 |
| --- | --- |
| `address` | 必填，使用数字 IP 和非零端口，例如 `"127.0.0.1:8443"` 或 `"[::1]:8443"`。 |
| `versions` | 默认 `["v1"]`。可选 `"v1"`、`"v2"`、`"v3"`，数组非空且不得重复。 |
| `tls` | 布尔值，默认 `false`。**即使配置了 `[modules.http.tls]`，省略该字段仍使用明文。** `true` 要求存在该证书配置。包含 `"v3"` 时必须设为 `true`。 |
| `routes`、`sites` | 可选的默认路由和站点列表。任一字段存在时，即使为空数组，也只使用该监听自己的路由和站点。 |

内联表不继承模块的协议和 TLS 开关。旧式字符串数组和高级 `[[modules.http.listeners]]` 表保留继承规则。需要为单个地址指定独立证书或客户端认证策略时，使用[高级监听配置](../modules/http/README.md#按监听配置协议和-tls)中的 `[modules.http.listeners.tls]`。未被任何监听引用的模块 TLS 策略只检查结构，不加载证书文件。

通过 `client_auth` 与 `client_ca_file` 可启用[入站 mTLS](inbound-tls.md)，默认关闭。上游 TLS 可按路由独立启用。配置检查会拒绝旧的 `tls_profile` 字段和独立 TLS 模块配置。

- `versions = ["v1"]` 只声明 `http/1.1`，也接受未发送 ALPN 的客户端。
- `versions = ["v2"]` 只声明 `h2`。若未协商出 `h2`，连接在分派请求前关闭，不回退 HTTP/1.1。明文 HTTP/2 使用 [prior knowledge](<../modules/http/README.md#启用-http2>)，不支持 HTTP/1.1 升级。
- `versions = ["v3"]` 只监听 UDP，要求 TLS 1.3 和 ALPN `h3`。
- [多协议模式](../modules/http/README.md#多协议共存与-alpn)下，`versions = ["v1", "v2", "v3"]` 同时启用 TCP 和 QUIC。TCP 按服务端优先级选择 `h2`、`http/1.1`，缺少 ALPN 时使用 HTTP/1。QUIC 仅使用 `h3`。两种传输共享证书选择器，Session 缓存独立。
- SNI 在握手时选择证书。`allowed_hosts` 在握手后按各请求的 Host 或 HTTP/2、HTTP/3 的 `:authority` 独立校验。

## Session 策略

核心 `SessionPolicy` / `configure_sessions` 提供协议无关、有界、带单调时钟 TTL 的内存 Session 存储。HTTP 只解析配置并映射该策略，不自行存储会话。[主配置](../examples/maia.toml)的 `OPTIONAL TLS` 段将会话设置放在以下子表中，四项均取默认值。

```toml
[modules.http.tls.session]
enabled = true
capacity = 256         # 1..=65536
lifetime_secs = 86400  # 1..=604800；本地缓存 TTL
tls13_tickets = 2      # 0..=8
```

`enabled = false` 同时禁用服务器 Session 缓存和新 ticket 签发。`tls13_tickets = 0` 只控制 TLS 1.3 新 ticket 数量，不表示禁用 TLS 1.2 Session。当前使用有状态恢复，显式关闭无状态 ticket 加密器；`lifetime_secs` 是本地缓存保留时间，不修改 rustls 向客户端声明的 ticket lifetime，实际恢复还受协议和客户端限制。

同一 worker 的同一个 TLS 上下文内，HTTP/1 和 HTTP/2 共用 TCP 的 Session 缓存，可恢复 TLS 1.2 和 1.3 会话。QUIC 使用独立的缓存，仅恢复 TLS 1.3 会话。不同 TLS 上下文、worker 和代的缓存相互隔离，不持久化会话。重载会建立新缓存。跨 SNI 恢复仍须通过 rustls 的服务名校验。

容量满时采用 FIFO 淘汰；读取不刷新插入次序或 TTL，替换同一个 key 则重新计时。到期项在访问缓存时清理，不启动额外线程或定时器。

## HTTP SNI 证书选择

同一监听上的 HTTP/1、HTTP/2 和 HTTP/3 共用该监听的域名策略，由核心根据 ClientHello 的 SNI 选择证书。顶层证书是 fallback 证书，`server_names` 将明确名称绑定到它。额外名称和证书可以放在 `sni` 列表中，或通过[站点 TLS 配置](../modules/http/README.md#虚拟主机与独立站点)绑定该站点的全部精确 DNS 名。

每个 TLS 监听只将自己提供的站点证书加入 SNI 映射。每个 TLS 上下文独立检查名称冲突，不同监听可以为同一域名提供不同站点和证书。监听 TLS 配置中的 `server_names` 和 `sni` 负责握手时的证书选择。要[按监听配置独立路由](../modules/http/README.md#按监听配置独立路由)，在监听下声明 `routes` 或 `sites`。两者都省略时，该监听继承模块顶层的路由和站点。

要在示例的 8443 监听上增加 `api.example.test`，请先启用 `OPTIONAL TLS`，准备该域名的证书和私钥。然后启用[主配置](../examples/maia.toml)中的 `OPTIONAL SNI`，将该域名加入 `allowed_hosts`，并取消 [listeners/https.toml](../examples/listeners/https.toml) 中第二个站点及其路由的注释。以下片段独立演示多证书配置。

```toml
[modules.http.tls]
certificate = "certs/default.pem"
private_key = "certs/default-key.pem"
server_names = ["www.example.test"]
unknown_sni = "reject"  # fallback（默认）或 reject
missing_sni = "reject"  # fallback（默认）或 reject；与 unknown 独立

[[modules.http.tls.sni]]
server_names = ["api.example.test", "api2.example.test"]
certificate = "certs/api.pem"
private_key = "certs/api-key.pem"
```

顶层 `server_names` 和 `tls.sni` 支持精确 ASCII DNS 名和[单标签通配符](inbound-tls.md#sni-选择次序)，忽略大小写。精确名称优先。通配符 `*.example.test` 只匹配一层子域名。名称不能含尾随点、IP 或端口。需要国际化域名时显式提供合法 ASCII A-label，不做自动 IDNA 转换。规范化后重复或冲突名称、缺少名称的 SNI 项会被拒绝；check 会加载验证所有静态证书及私钥，并校验动态证书引用。使用静态文件时须确保证书 SAN 覆盖配置名称，客户端执行证书验证。

`unknown_sni = "reject"` 要求 SNI 命中已配置的精确名称或通配符。空 `server_names` 不代表接受任意名称。`missing_sni` 独立决定无 SNI 客户端能否使用默认证书。未配置新选项时均为 fallback，兼容旧单证书行为。握手阶段先用 SNI 选择证书，收到请求后再检查 Host 允许列表。配置虚拟主机时还会检查 SNI 和 Host 是否属于同一站点，跨站请求返回 421。严格拒绝无 SNI 后，直接访问 IP 的客户端通常会失败，应使用域名或 curl `--resolve`。

## TLS 与业务上下文

核心 `TlsHandshakeInfo` 包含客户端证书指纹 `client_cert_sha256`、验证后的 SNI、协商 ALPN、TLS 版本、cipher suite、是否恢复，以及原始 ClientHello。`TlsHandshakeInfo.client_hello` 和 `Connection::client_hello()` 的类型为 `Option<Arc<ClientHello>>`。采集器、握手结果、回调和 HTTP 快照共享同一份原始字节和扩展。可以用 `.as_deref()` 借用解析结果，握手失败后仍可读取已经完整采集的首条 ClientHello。TCP 采集内存独立于 HTTP 的 `max_buffer_bytes`。QUIC 重组的握手数据、保留的首条 ClientHello 和已认证客户端证书链计入该预算。

所有平台都可通过 `hello.iter_extensions()` 按原始顺序遍历 `(u16, &[u8])`，包括重复项和未知项。`hello.extension(id)` 直接借用指定扩展的首个值。Windows 上这两种查询默认从原始握手报文借用扩展数据。直接访问 `hello.extensions` 时会首次生成并缓存兼容的 `Vec<Extension>`，后续查询可见该列表的内容，QUIC 会把这部分容量计入该连接的预算。

**Windows Rust API 迁移**　Windows 上的 `ClientHello` 现在有私有字段。原来通过结构体字面量构造的调用方请改用 `ClientHello::from_handshake(raw)`，其中 `raw` 包含握手头和正文，不包含 TLS 记录头。原来通过解构或移动字段取得扩展列表的调用方，可改用迭代器。拥有可变 `ClientHello` 时，可用 `std::mem::take(&mut hello.extensions)` 取走列表，原列表随之清空。通过共享引用读取且确需独立副本时，可用 `hello.extensions.clone()`。直接修改原始字节会影响尚未生成列表时的扩展查询，建议将握手快照视为只读。`Extension` 和 `Extension.data` 的类型保持不变。Linux 仍保留原有的全部公共字段和直接构造方式。

HTTP 在握手完成后保存 `Arc<TlsHandshakeInfo>`。处理器在请求头校验完成后通过 `HttpContext` 的 `ctx.request.tls` 或 `ctx.tls` 读取握手信息，访问日志通过 `AccessLog.tls` 携带同一份信息。同一连接的握手快照由所有 HTTP/1 请求或 HTTP/2、HTTP/3 并发流共享，明文请求为 `None`。

HTTP 注册 `tls_server_name`、`tls_alpn`、`tls_version`、`tls_cipher_suite`、`tls_resumed` 和 `tls_client_cert_sha256` 日志变量。无 TLS/业务上下文时显示 `-`；TLS 版本显示如 `TLSv1.3`，cipher 显示 `0x1301`，恢复状态显示 `true` / `false`。HTTP URL scheme 在构造访问上下文时即使用 HTTPS，不仅在最终日志字符串上替换。

TLS 已完成且 HTTP 解析失败时，产生最终错误响应的请求也会记录，缺少的 host、URI、method 保持空缺。未协商出要求的 `h2` 或 HTTP/2 流在响应前被重置时，不产生访问记录。握手失败或 QUIC 协议错误直接断开时也可能没有 HTTP 记录。日志不输出私钥、Session 内容、证书或原始 ClientHello；业务如要使用指纹字段，应显式消费快照，遵守隐私和日志限长策略。

静态证书文件不自动热监控。替换 CA、静态证书或私钥后请执行 `-s reload` 强制重载。[`-s reload-if-changed`](../README.md#按配置变化重载) 只比较配置输入，无法识别原路径下证书内容的变化。候选校验失败时保留旧代。成功后新 worker 使用新代的证书，旧 TCP 请求和已接纳的 QUIC 请求流继续使用原握手快照完成排空。Windows 同代补拉仍需读取匹配的 PEM 文件，使用系统信任库时还要求有效信任锚集合与本代一致。轮换证书时建议使用版本化路径，保留旧文件直到旧代退出。

```sh
./target/assembled/http-tls/target/release/aeg-maia -s reload -p aeg-maia.pid
./target/assembled/http-tls/target/release/aeg-maia -s stop -p aeg-maia.pid
cargo test --locked --lib net::
cargo test --locked --manifest-path modules/http/Cargo.toml
# Linux，另需 openssl / curl。热升级测试从上文的 HTTPS 装配切换到默认装配。
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
export AEG_MAIA_TEST_BIN="$PWD/target/assembled/default/target/release/aeg-maia"
export AEG_MAIA_TLS_TEST_BIN="$PWD/target/assembled/http-tls/target/release/aeg-maia"
# 同时验证 HTTP/3 入站 mTLS、同址多 worker 换代与热升级
cargo test --locked --features runtime-tests,quic-client --test https_runtime
# 单独运行 HTTP/3 的 curl 互操作测试，curl -V 须包含 HTTP3
cargo test --locked --features runtime-tests --test https_runtime http3_verified_reload -- --ignored
```

Windows 上的 [进程测试](<../tests/windows_runtime/tls.rs>) 使用默认装配，自动生成测试证书，覆盖 HTTPS、HTTP/2 ALPN、静态文件传输和通配地址 UDP 交接。[HTTP/3 热升级回归](../tests/windows_runtime/quic_upgrade.rs) 校验在途请求体和响应体，并检查旧 HTTPS 连接存续时已排空的 UDP 套接字能否释放。在支持 MsQuic 的 PowerShell 7.4 及以上环境中，还可强制执行 HTTP/3 请求并验证重载、热升级前后的证书和响应，命令见 [README](<../README.md#验证>)。Linux epoll / fork 回归仍在 Linux 上单独执行。
