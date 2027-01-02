# Core 网络接口

业务模块用 [`Module` 的监听接口](core-module-api.md#tcpudp-与-quic-监听) 声明网络需求，具体签名见 [`src/module.rs`](../src/module.rs)。Master 校验配置、准备证书、绑定监听并在换代时交接。Worker 在 `start` 里创建私有状态，用 `ctx.connector`、`ctx.tls` 和 `ctx.timers` 驱动连接。配置回调中不要打开套接字、启动解析线程或访问上游。

| 需要实现的功能 | 从哪里开始 | 现有实现 |
| --- | --- | --- |
| 接收 TCP 连接 | `listeners` → `on_connection` → `watch_io` → `tick` | [Echo 的连接表和就绪队列](../modules/echo/src/lib.rs) |
| 主动连接上游 | `Resolver` → `ConnectRequest` → `Connecting::poll` | [HTTP 上游建连](../modules/http/src/reverse_proxy/dial.rs) |
| 双向转发和半关闭 | 两端分别订阅读写就绪，缓冲区满时暂停来源端 | [Stream 的 TCP 转发](../modules/stream/src/tcp.rs) |
| 托管 UDP 会话 | `udp_listeners` → `udp_policy` → `udp_handler` | [Stream 的 UDP 选路](../modules/stream/src/udp.rs) |
| TCP 上的 TLS 或 QUIC | 先声明上下文，在 Worker 中按传输类型取句柄 | [HTTP 的监听与协议初始化](../modules/http/src/lib.rs) |

## 声明监听与接收 TCP

`Module::listeners(&self, config: &Config) -> Result<Vec<ListenerSpec>, String>` 声明 TCP，`udp_listeners` 用相同签名声明 UDP。一个 [`ListenerSpec`](../src/net.rs) 包含 `name: String` 和 `address: SocketAddr`。没有监听需求时返回空数组。

- 名称非空、不含 `::`，在本模块同一传输协议内唯一。回调收到的就是这个局部名称。
- 地址使用数字 IP 和非零端口。同一协议下，同 IP 族的通配地址与同端口的具体地址冲突。TCP 与 UDP 可用相同地址。
- [接收循环](../src/process/acceptor.rs) 在 Worker 获准接入后执行 `accept`，释放接收锁后将连接所有权交给 `on_connection(&self, listener: &str, connection: AcceptedConnection, ctx: &WorkerContext) -> Result<(), String>`。

### 把连接放入就绪队列

1. 根据 `listener` 找到策略，检查容量，分配 Worker 私有连接 ID。可用单调递增的 ID，或把槽位号和复用代数组合到 `u64`。拒绝连接时直接释放传入的对象。
2. 调用 `ctx.connector.register_connection(&connection)?`。同一个 Connector 重复注册是幂等的，另一个仍存活的网络事件循环已持有此连接时返回 `AlreadyExists`。在返回 `String` 错误的模块回调里，可用 `.map_err(|e| e.to_string())?` 转换 I/O 错误。
3. 调用 `connection.watch_io(waker)`。明文连接从订阅读事件开始。把连接、读写偏移、唤醒器和定时器 ID 保存到连接表。若协议要求服务端先发数据，立即安排一次执行。
4. 唤醒时只把连接 ID 放进就绪队列，重复通知合并。每轮 `tick` 取有限个 ID，校验代数并清除相应的排队标记，再执行该连接的读写。唤醒器只需持有 ID 和队列，避免把连接自身留在引用环里。

[`AcceptedConnection` 和 `ConnectedConnection`](../src/net.rs) 都是 `Connection` 的别名。`origin()` 返回 `ConnectionOrigin::Accepted` 或 `Connected`。TCP 可用 `peer_addr()`、`local_addr()` 查询地址，按需调用 `set_tcp_nodelay(true)`。Unix 流对这些接口返回 `Unsupported`。

## 非阻塞读写与续跑

`Connection` 实现 `std::io::Read` 和 `Write`。收到唤醒后再次尝试 I/O，按实际结果推进状态。Linux 使用边沿触发，已读写了一部分数据时，不能假定还会有下一次通知。

| 本轮结果 | 下一步 |
| --- | --- |
| 非空缓冲区读到 `Ok(0)` | 对端写方向已结束。完成已接收的请求和待发数据，再按协议收尾。 |
| 读写返回 `Ok(n)`，`n > 0` | 只推进 `n` 字节。短写时保留剩余内容和偏移。非空写入返回零时按 `WriteZero` 处理。 |
| `Interrupted` | 在本轮预算内重试。 |
| `WouldBlock` | 等待对应的就绪通知或超时。明文写受阻时打开写兴趣，写完后关闭写兴趣。 |
| 已用完本轮预算，仍能立即推进 | 自行将 ID 排入下一轮，令 `has_pending_work()` 返回 `true`。只在等待 I/O 或未来期限时应返回 `false`。 |
| 连接重置、读写超时等终止错误 | 释放这一条连接的资源，继续服务其他连接。 |

### 分批发送明文响应

下面的函数适用于先写完响应再读下一条请求的明文协议。调用者把 `sent` 保存在连接状态里。返回 `Resume` 时主动排队，`Wait` 时等写通知，`Done` 时立即检查已缓冲的输入并尝试读取下一条请求。

```rust
use aeg_maia::net::Connection;
use std::io::{self, ErrorKind, Write};

enum Turn {
    Done,
    Wait,
    Resume,
}

fn write_turn(c: &mut Connection, data: &[u8], sent: &mut usize) -> io::Result<Turn> {
    for _ in 0..8 {
        if *sent == data.len() {
            c.set_interest(true, false);
            return Ok(Turn::Done);
        }
        let end = data.len().min(sent.saturating_add(8192));
        match c.write(&data[*sent..end]) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(n) => *sent += n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                c.set_interest(false, true);
                return Ok(Turn::Wait);
            }
            Err(e) => return Err(e),
        }
    }
    Ok(Turn::Resume)
}
```

`set_interest(readable, writable)` 持续订阅指定方向。`set_interest_once(readable, writable)` 在第一次就绪通知后解除明文订阅，适合双向代理因另一端背压而暂停读取。恢复时先试读写，再按阻塞方向重新订阅。Linux 明文流短读后，`can_park_read()` 为真时可等待下次读事件。TLS 由 Core 根据握手和密文队列管理兴趣。

### 明文错误与文件发送

要在读取应用层数据前检查传输错误，调用 [`Connection::check_plain_error() -> io::Result<()>`](../src/net.rs)。检查不会取走数据。对端正常结束写方向仍可返回成功，发现的传输错误则保留给后续读写。TLS 连接不能使用此接口。

[文件发送接口](../src/net/sendfile.rs)仅用于明文 TCP。文件缺页可能使系统调用阻塞，通常将文件发送交给专用线程，仍由拥有连接的 Worker 订阅写就绪并串行安排各次写入。TLS 需要将文件内容读出后通过 TLS 流写入。

| 调用 | 返回值 | 使用约束 |
| --- | --- | --- |
| `Connection::file_sender()` | `io::Result<FileSender>` | Linux 和 macOS 可取得一个文件发送句柄。持有期间不能再创建第二个句柄、半关闭写方向或升级 TLS。 |
| `FileSender::send_at(file, offset, len)` | `io::Result<usize>` | `file` 为 `&File`，从 `u64` 偏移尝试发送至多 `len` 字节，不改变文件游标。连接释放后再发送会失败。 |
| `Connection::write_before_file(bytes)` | `io::Result<usize>` | Linux 专用。写出紧接本轮文件内容的前缀。发送提示只作用于这次写入，短写时先补全前缀。 |
| `Connection::send_file_at(file, offset, len)` | `io::Result<usize>` | Linux 专用。在本轮直接尝试发送，适合已预热且可接受文件缺页风险的路径。不得同时持有 `FileSender`。 |

每次成功只按返回值推进偏移和剩余长度。仍有待发数据却返回 0 时检查文件是否提前结束。`WouldBlock` 时等待写就绪，`Unsupported` 时可从当前偏移改用普通分块读写。发送内容在客户端消费完成前应保持不变。

### Linux 直接派发和跨线程唤醒

[`net::dispatch_ready(module: &'static str, id: u64) -> bool`](../src/net/direct.rs) 是可选的快速路径。在连接的 `Waker` 中传入注册模块名和私有 ID。

- 返回 `true` 时，Core 将本批连续属于同一模块的 ID 交给 `on_network_ready(&self, ids: &[u64], ctx: &WorkerContext) -> Result<(), String>`。检查过期 ID，去重并限制每条连接的工作量。剩余任务转到 `tick`。
- 返回 `false` 时，调用方自行排队。Windows、定时器、后台线程、独立 Connector 轮询均需走这条路径。参见 [HTTP 调度器](../modules/http/src/scheduler.rs)。
- Linux 和 Windows 的后台任务可预先取得 `ctx.connector.worker_waker()?`。先把结果和 ID 放入模块队列，再调用 `wake()`。该句柄只唤醒 Worker 的等待循环，具体任务由模块调度。

[Worker 循环](../src/process/worker.rs) 已负责网络事件派发与连接维护。模块通常无需调用 `dispatch_network_events()` 或 `service_connections()`。独立测试使用 `Connector::new()` 时，前者非阻塞派发一批事件，后者维护订阅和握手期限。

## 主动连接与域名解析

### 解析上游地址

数字 IP 可直接构造 `RemoteEndpoint::new(addr)?`，地址必须具体且端口非零。域名交给 Worker 内共享的 [`Resolver`](../src/net/resolver.rs)。`Resolver::new()` 延迟到首次查询才启动后台线程。

| 调用或返回值 | 如何处理 |
| --- | --- |
| `lookup(host, port)` | 返回 `io::Result<Option<Arc<[RemoteEndpoint]>>>`。由模块安排下次查询和总截止时间。 |
| `lookup_watched(host, port, &ctx.connector, &waker, &mut watch)` | 返回类型相同。将 `watch: Option<ResolveWatch>` 留在任务状态中。解析完成时先通知任务，再唤醒 Worker，随后用同一接口取结果。 |
| `Ok(None)` | 已经排队或正在解析，等待完成。 |
| `Ok(Some(peers))` | 最多 8 个去重地址。由模块安排候选顺序、剩余预算和失败切换。 |
| `Err(WouldBlock)` | 新查询未能入队。应退避后重试或拒绝当前请求。其他错误按解析失败处理。 |

丢弃 `ResolveWatch` 只取消本次订阅。丢弃 Resolver 会取消排队任务并回收线程，已进入系统解析器的调用可能延迟退出。不要在持有完成回调需要的锁时等待线程退出。

### 建立上游连接

[`Connector`](../src/net/connector.rs) 每次发起一次非阻塞建连。默认超时 5 秒，显式超时须为正且能转换为单调时钟期限。下面的函数在每次被调度时推进一次建连。返回等待状态时，调用者保留 `Connecting`，并用 [`ctx.timers.schedule_at(deadline, ...)`](core-worker-api.md#注册和取消定时器) 安排超时唤醒。

```rust
use aeg_maia::module::WorkerContext;
use aeg_maia::net::{
    ConnectOptions, ConnectRequest, ConnectedConnection, Connecting, RemoteEndpoint,
};
use std::{
    io,
    task::Waker,
    time::{Duration, Instant},
};

fn begin(ctx: &WorkerContext, peer: RemoteEndpoint, remaining: Duration) -> io::Result<Connecting> {
    let options = ConnectOptions::new(remaining)?.with_tcp_nodelay(true);
    ctx.connector.connect(ConnectRequest::new(peer, options))
}

enum Dial {
    Waiting(Instant),
    Connected(ConnectedConnection),
}

fn advance(attempt: &mut Connecting, waker: &Waker) -> io::Result<Dial> {
    match attempt.poll()? {
        None => Ok(Dial::Waiting(attempt.watch_io(waker.clone())?)),
        Some(mut stream) => {
            stream.watch_io(waker.clone());
            Ok(Dial::Connected(stream))
        }
    }
}
```

- `Connecting::watch_io` 是一次性订阅。就绪或到期后再次执行 `advance`。仍在等待时重新订阅，复用已有的超时定时器。建立成功后取消建连定时器，新连接已在同一 Connector 上注册，可以立即发送请求或启动 TLS。
- `poll()` 可能返回 `TimedOut` 或底层连接错误。成功交付、轮询失败或调用 `cancel()` 后，本次尝试结束，再次轮询返回 `NotConnected`。放弃未完成的尝试时调用 `cancel()` 或直接释放它。
- Unix 流使用 `"unix:/run/app.sock".parse::<UnixEndpoint>()?` 和 `ctx.connector.connect_unix(&endpoint, options)?`，同样得到 `Connecting`。非 Unix 平台返回 `Unsupported`。套接字文件由上游维护。

## TLS 上下文与握手

### 配置阶段声明，Worker 启动时取用

| 用途 | 配置回调 | Worker 侧接口 |
| --- | --- | --- |
| 入站证书和协议 | `validate_and_declare_tls` 返回 [`Vec<TlsContextSpec>`](../src/net/tls/context.rs)。覆盖该方法后要在其中完成校验。 | `ctx.tls.tcp(module, name)?` 或 `ctx.tls.quic(module, name)?` 返回对应上下文的引用。可克隆句柄后保存。 |
| 出站身份与信任根 | `client_tls_policies` 返回 [`Vec<ClientTlsDeclaration>`](../src/net/tls/client.rs)。按需声明 `ClientTlsProtocol::Tcp(alpn)`、`TcpNoAlpn` 或 `Quic(alpn)`。 | 通过 `ctx.tls` 的 `client_tcp`、`client_tcp_without_alpn` 或 `client_quic` 取得相应的客户端上下文。 |
| 动态证书 | `certificate_providers` 返回 [`Vec<CertificateDeclaration>`](../src/net/tls/provider.rs)。使用方通过 `provider://模块名/绑定名` 引用。 | `ctx.tls.publisher(module, name)?` 取得 `CertificatePublisher`。版本号从 1 开始，发布与撤回共用递增序列。用新版本调用 `publish(version, chain, key)` 或 `withdraw(version)`。发布失败保留上个快照。 |

入站上下文名在模块内唯一。对应传输的 ALPN 列表为 `None` 时禁用该传输。TCP 可用 `Some(vec![])` 表示不协商 ALPN，QUIC 至少声明一个标识。出站也要声明使用系统信任根的默认策略。缺少声明或传输类型不匹配会导致 Worker 查找失败。证书发布器作用于本 Worker，多进程分发可参考 [ACME](../modules/acme/src/distribution.rs)。

动态证书提供方可先用 [`tls::validate_certificate(chain, key, server_names)`](../src/net/tls/provider.rs) 核对 PEM、密钥配对、名称覆盖和有效期。证书来源的信任策略由提供方负责。`tls::normalize_server_name(name)` 校验精确 ASCII DNS 名并转为小写，不接受通配符、IP 字面量、端口或末尾的点。

### 入站策略预检

[`TlsContextSpec`](../src/net/tls/context.rs) 声明一个模块局部身份。`tcp_alpn`、`quic_alpn` 内每个标识 1 至 255 字节，每份列表含长度前缀共不超过 65535 字节。启用 `quic_zero_rtt` 还需要 QUIC ALPN、开启会话恢复并签发 TLS 1.3 票据。`SniCertificateConfig` 声明按域名选择的证书，`SniPolicy` 为 `Fallback` 或 `Reject`。`ClientAuth` 可选 `Off`、`Optional` 或 `Required`，后两种都要设置客户端 CA。

| 调用 | 返回值 | 用途 |
| --- | --- | --- |
| `TlsContextSpec::validate_structure()` | `Result<(), String>` | 检查名称、路径格式、协议、超时、SNI 与会话约束，不打开文件。 |
| `TlsContextSpec::validate()` | `Result<(), String>` | 独立预检配置的身份和材料，完成后释放上下文。使用动态证书时应在完整注册表中预检。 |
| `TlsContextSpec::load_tcp()` | `Result<Arc<rustls::ServerConfig>, String>` | 在运行时注册表之外构造独立 TCP 配置。未启用 TCP 时失败。 |

独立工具可使用 [`tls::load_server_config(cert_path, key_path)`](../src/net/tls.rs) 读取无 ALPN 的 TCP 服务端配置。`tls::load_certified_key(cert_path, key_path)` 校验证书和私钥是否匹配并返回签名材料。`tls::parse_certificates(bytes)` 只解析证书 PEM，拒绝混入其他内容。仅有空白时返回空证书链，要求证书的调用方须额外检查非空。

### 出站策略与客户端句柄

[`ClientTlsPolicy`](../src/net/tls/client.rs) 默认验证对端，使用系统信任根，握手期限 `handshake_timeout_ms` 默认 5000，范围 1 至 300000。显式设置 `ca_file` 替换系统根。`client_cert` 和 `client_key` 必须成对出现。可用 `server_name` 指定精确 DNS 名，同时用于校验证书和发送 SNI。

模块在 `client_tls_policies` 中为每个策略返回一项 `ClientTlsDeclaration`。例如同一组上游既使用 TCP 的 HTTP/2，又使用 QUIC 的 HTTP/3，声明如下。

```rust
use aeg_maia::net::tls::{ClientTlsDeclaration, ClientTlsPolicy, ClientTlsProtocol};

fn upstream_tls(policy: ClientTlsPolicy) -> ClientTlsDeclaration {
    ClientTlsDeclaration {
        location: "gateway.upstream".into(),
        policy,
        protocols: vec![
            ClientTlsProtocol::Tcp(b"h2".to_vec()),
            ClientTlsProtocol::Quic(b"h3".to_vec()),
        ],
    }
}
```

`Tcp(alpn)` 和 `Quic(alpn)` 各带一个 1 至 255 字节的 ALPN 标识。无需协商应用协议的 TCP 服务可声明 `protocols: vec![ClientTlsProtocol::TcpNoAlpn]`。`protocols` 为空时仅预检策略及显式文件，适用于被其他策略完全覆盖的声明。规划和校验在配置阶段完成，Worker 可重复使用已准备的句柄，每条新连接独立握手。

| 调用 | 返回值 | 用途 |
| --- | --- | --- |
| `ClientTlsPolicy::validate_structure()` | `Result<(), String>` | 检查超时、路径、名称与证书配对，不读文件或解析 DNS。 |
| `ClientTlsPolicy::validate_files()` | `Result<(), String>` | 检查显式 CA、客户证书和私钥，无需加载系统信任根。 |
| `ClientTlsPolicy::identity(host)` | `Result<ServerName<'static>, String>` | 指定名称优先，否则从主机名或 IP 推导。使用 IP 身份时校验证书 IP SAN，不发送 DNS SNI。 |
| `ClientTlsDeclaration::validate()` | `Result<(), String>` | 对单项声明执行客户端模板预检。 |
| `TlsContextManager::validate_clients(policies)` | `Result<(), String>` | 对整组声明预检，不保留模板。错误中包含 `location` 以便定位。 |
| `TlsContextManager::client_tcp(policy, host, alpn)` | `Result<TcpClientTlsContext, String>` | 从 `ctx.tls` 绑定目标主机和已声明的 TCP 协议，如 `b"h2"`。 |
| `TlsContextManager::client_tcp_without_alpn(policy, host)` | `Result<TcpClientTlsContext, String>` | 绑定已声明的 `TcpNoAlpn` 上下文，ClientHello 省略 ALPN 扩展。 |
| `TlsContextManager::client_quic(policy, host, alpn)` | `Result<QuicClientTlsContext, String>` | 取得 QUIC 专用的 TLS 1.3 句柄，如 `b"h3"`。 |
| `ClientTlsContext::key()` | `&ClientTlsKey` | 两种句柄共有。池键中的 TLS 身份部分，还须结合端点、传输、协议和业务隔离要求。 |
| `ClientTlsContext::client_config()` | `&Arc<rustls::ClientConfig>` | 访问可复用的客户端配置。 |
| `ClientTlsContext::server_name()` | `&ServerName<'static>` | 访问当前目标的认证身份。 |

### 在同一条 TCP 连接上启动 TLS

1. 如需 [PROXY protocol](proxy-protocol.md#core-接口)，在已注册并设置唤醒器的明文连接上先调用 [`Receiver::poll` 或 `Sender::poll`](../src/net/proxy_protocol.rs)。`Progress::Pending` 等待就绪，`Yield` 主动续跑，`Ready` 后立刻进入下一阶段。模块自行设置头部超时。
2. 在应用层读写前调用入站 `connection.start_tls_context(&server)?` 或出站 `connection.start_tls_client_context(&client, timeout)?`。出站时取握手限时与剩余建连时间的较小值。入站连接也可先升级再注册。握手失败时关闭连接。
3. 由 Core 驱动握手，调用 `tls_ready()` 查询状态。`Ok(false)` 表示仍在等待，`Ok(true)` 表示成功，`Err` 表示失败。也可在升级后调用一次 `on_tls_handshake(callback)`，接收 `Result<TlsHandshakeInfo, TlsFailure>`。回调在锁外执行，连接释放会取消尚未开始的回调。
4. 用 `tls_info()` 读取协商的 ALPN、SNI、协议版本及客户端证书摘要等信息。`has_tls_plaintext()` 可检查可读明文，`tls_write_progress()` 统计写到套接字的密文字节。明文写入成功后仍可能有密文待发。关闭前调用 `send_close_notify()`，保留连接直到 `flush()` 成功或超时。

若使用 PROXY 头，`proxy_protocol::MAX_V1_BYTES` 为 107 字节，含 CRLF。`MAX_V2_BYTES` 为 4096 字节，含 16 字节前缀。`ProxyInfo.command` 为 `Command::Proxy` 时，先检查 `endpoints: Option<ProxyEndpoints>`，再读取其中的 `source` 和 `destination`。v1 UNKNOWN 和 v2 UNSPEC 可没有地址。v2 LOCAL 对应 `Command::Local`，忽略固定前缀后的内容。仅对已限制来源的监听信任代理提供的地址。

### 直接使用 TLS 配置

已有 rustls 配置时可用 [`Connection` 的底层入口](../src/net.rs)。它们均在明文连接上原地升级，应在应用数据读写前调用。已升级或已关闭写方向时返回 `AlreadyExists`，超时必须为正且可转换为单调时钟期限。升级失败应释放连接。

| 调用 | 返回值 | 用途 |
| --- | --- | --- |
| `Connection::start_tls_server(config, timeout)` | `io::Result<()>` | 入站，传入 `Arc<rustls::ServerConfig>` 和 `Duration`。 |
| `Connection::start_tls_client(config, server_name, timeout)` | `io::Result<()>` | 出站，传入 `Arc<rustls::ClientConfig>`、`ServerName<'static>` 和 `Duration`。 |
| `Connection::is_tls()` | `bool` | 当前传输是否已切换到 TLS。 |
| `Connection::is_handshaking()` | `bool` | 握手仍在进行时为真。成功、失败和明文连接都会返回假。 |
| `Connection::tls_ready()` | `io::Result<bool>` | 用此方法区分握手成功、等待和已记录的错误。会检查超时，不驱动网络 I/O。 |

### 理解底层 TlsStream

[`TlsStream<S: Read + Write>`](../src/net/tls.rs) 把非阻塞传输和 TLS 状态机组合起来。业务模块通过 `Connection` 工作，以下接口用于理解 Core 就绪处理和编写独立测试。`Read`、`Write` 和 `flush` 不驱动网络。握手中写明文返回 `WouldBlock`，应用写缓冲上限为 64 KiB。

| 调用 | 返回值 | 说明 |
| --- | --- | --- |
| `TlsStream::new(io, config, timeout)` | `io::Result<TlsStream<S>>` | 构造入站流并捕获首个 ClientHello。出站连接使用上面的客户端升级入口。 |
| `TlsStream::poll_io()` | `io::Result<()>` | 由 Core 的就绪处理驱动，每次最多 16 轮，读写各最多 64 KiB。暂时无法推进也可返回成功。 |
| `TlsStream::check_timeout()` | `io::Result<()>` | 检查已有错误和握手时限。超时返回 `TimedOut`，后续调用会再次返回已记录的错误。 |
| `TlsStream::is_handshaking()` | `bool` | 读取 TLS 状态机的握手状态，另需处理驱动结果。 |
| `TlsStream::wants_read()` | `bool` | 是否需要继续监听可读事件。 |
| `TlsStream::wants_write()` | `bool` | 是否有待写出的密文。 |
| `TlsStream::io_progress()` | `u64` | 成功接收和发出的密文字节总和，包括握手流量。 |
| `TlsStream::write_progress()` | `u64` | 仅计传输层已接受的密文字节。两种计数都可能回绕，比较快照时应考虑溢出。 |
| `TlsStream::client_hello()` | `Option<&hello::ClientHello>` | 捕获的首个入站 ClientHello。即使握手随后失败也可能存在。 |
| `TlsStream::negotiated_alpn()` | `Option<&[u8]>` | 协商得到的应用协议。 |
| `TlsStream::server_name()` | `Option<&str>` | 入站 SNI 或出站 DNS 身份。 |
| `TlsStream::client_cert_sha256()` | `Option<[u8; 32]>` | 成功完成入站双向认证后客户端叶证书的 SHA-256。 |
| `TlsStream::protocol_version()` | `Option<u16>` | 协商的 TLS 版本编号。 |
| `TlsStream::cipher_suite()` | `Option<u16>` | 协商的密码套件编号。 |
| `TlsStream::resumed()` | `bool` | 握手是否恢复了已有会话。 |
| `TlsStream::send_close_notify()` | `()` | 排入关闭通知。仍需继续驱动发送，重复调用安全。 |

### 读取首个 ClientHello

[`tls::hello::ClientHello`](../src/net/tls/hello.rs) 保留客户端提供的原始顺序和 GREASE 值。`raw_handshake` 含握手头与消息体，不含 TLS 记录头。可读取 `legacy_version`、`cipher_suites` 和 `compression_methods`。协商结果从 `tls_info()` 取得。解析扩展时，`Ok(None)` 表示没有该值，格式错误应单独处理。

| 调用 | 返回值 | 用途 |
| --- | --- | --- |
| `ClientHelloCapture::new()` | `ClientHelloCapture` | 为分段到达的 TLS 记录创建采集器，调用方管理超时和 EOF。 |
| `ClientHelloCapture::feed(input)` | `io::Result<()>` | 分次送入字节，首条消息完成前含记录头最多处理 `MAX_CAPTURE_BYTES`，即 128 KiB。失败后不再接受输入，完成后忽略后续数据。 |
| `ClientHelloCapture::client_hello()` | `Option<&ClientHello>` | 得到已完整捕获的第一条 ClientHello。 |
| `ClientHello::from_handshake(raw)` | `io::Result<ClientHello>` | 已持有不含记录头的完整握手消息时直接解析，适用于 QUIC。 |
| `ClientHello::iter_extensions()` | 迭代 `(u16, &[u8])` | 保留重复和未知扩展。Windows 直接访问 `extensions` 才按需创建 `OwnedExtensions`，迭代可避免额外副本。 |
| `ClientHello::extension(id)` | `Option<&[u8]>` | 返回指定 ID 的第一个扩展负载。 |
| `ClientHello::server_name()` | `io::Result<Option<&[u8]>>` | 获取首个原始主机名字节，仍需做名称校验。 |
| `ClientHello::alpn()` | `io::Result<Option<Vec<&[u8]>>>` | 按客户端提供的顺序读取协议列表。 |
| `ClientHello::supported_versions()` | `io::Result<Option<Vec<u16>>>` | 读取支持的协议版本。 |
| `ClientHello::supported_groups()` | `io::Result<Option<Vec<u16>>>` | 读取命名组列表。 |
| `ClientHello::signature_algorithms()` | `io::Result<Option<Vec<u16>>>` | 读取签名算法列表。 |
| `ClientHello::ec_point_formats()` | `io::Result<Option<&[u8]>>` | 读取点格式列表。 |

更多配置约束见 [TLS 上下文](tls.md#入站上下文的生命周期) 与 [出站 TLS](tls.md#出站-tls)。

## UDP 接收与会话托管

独立的出站 UDP 探测可调用 `ctx.connector.connect_datagram(peer: RemoteEndpoint)`。返回的 [`udp::ConnectedDatagram`](../src/net/udp.rs) 使用系统分配的临时源端口。`send(&[u8])`、`recv(&mut [u8])` 均返回 `io::Result<usize>`。模块负责在 tick 中限量轮询并检查超时，收到 `WouldBlock` 时让出事件循环。此类套接字仅属于本 worker，不参加会话托管或换代交接。

对每个 `udp_listeners` 声明的普通监听，`udp_policy(&self, config: &Config, name: &str) -> Result<UdpPolicy, String>` 选择接收方式。Core 在配置阶段检查平台、地址和池容量。普通套接字在 `start` 中查找，在 `tick` 中限量收发。

| 策略 | 可用平台与资源 | 模块如何接入 |
| --- | --- | --- |
| `PlainSingle`，默认 | 每个地址交给一个 Worker | `ctx.connector.udp_listener(self.name(), name)` 返回 `Option<DatagramSocket>`，未分配给当前 Worker 时为 `None`。 |
| `PlainGroup(n)` | Linux 固定 1 至 256 个接收队列 | 遍历 `ctx.connector.udp_listeners(self.name(), name)` 并保存所有本地队列。缩容后一个 Worker 可能负责多个队列。 |
| `SharedConcurrent` | Windows 多个 Worker 并发读取同一个独占绑定的套接字 | 各 Worker 通过 Connector 取用分配到的监听，模块处理会话亲和性。 |
| `Managed(plan)` | Core 管理分区、会话和上游套接字 | 实现 `udp_handler`，由 Core 调用处理器。Connector 不向模块提供这些套接字。 |

### 普通数据报

[`DatagramSocket`](../src/net/datagram.rs) 的 `recv_from(&mut buf)` 返回 `io::Result<(usize, SocketAddr)>`。零长度是有效数据报。当前没有数据或本代尚未取得接收权时返回 `WouldBlock`，可用 `is_receiving()` 查看接收权。每轮限量读取，达到上限时安排续跑。

普通回复用 `send_to(bytes, peer)`。通配监听可用 `recv_from_local(&mut buf)` 取得 `(len, peer, local_ip)`，再用 `send_from_to(bytes, local_ip, peer)` 从同一目的 IP 回包。`local_ip` 为 `None` 时由系统选择源地址。交出接收权后，仍可用保留的套接字发出最后的回复。

### 托管会话

`udp_handler(&self, config: &Config, name: &str) -> Result<Box<dyn udp::Handler>, String>` 在预检时会被构造并丢弃，分配到监听的 Worker 在模块启动前另行构造实例。创建处理器时不要依赖 `start` 初始化的资源。

- [`Handler::upstream(client, local) -> Option<SocketAddr>`](../src/net/udp.rs) 只为新流选后端。`None` 拒绝建流。兼容换代保留已托管且未过期会话的原后端和源端点。
- `Handler::on_backend_error(&Flow)` 接收上游套接字报告的拒绝、重置、不可达和超时错误。没有回包本身不会触发此回调。`Handler::on_remove(id)` 通知本地记录已移除，可释放流量计数等私有数据。整个处理器销毁时仍应通过 Drop 释放剩余资源。
- `Granularity::Datagram` 使用 `on_client` 和 `on_upstream`。读取 `packet[..len]`，将结果写回同一缓冲区。`Some(n)` 转发前 n 字节，`Some(0)` 转发空包，`None` 不发送。默认回调原样转发。
- `Granularity::Request` 要求 1 至 4096 字节的状态扩展、非零 `schema` 和匹配的 `request_schema()`。用 `on_request` 返回 [`RequestAction`](../src/net/udp/request.rs)。跨代只保留可独立解释的状态字节，异步任务需自行完成或取消。详见[请求与异步完成](udp-sessions.md#请求与异步完成)。`Granularity::Session` 是预留值，当前校验会拒绝。

规划时可用 `ManagedUdp::conflicts(addr)` 判断监听是否占用源端点池中的端口和 IP。同一地址族的通配监听也会匹配池内 IP。`ManagedUdp::compatible(next)` 要求整个计划相同。

### 请求方向、发送结果与取消原因

[`udp::Request`](../src/net/udp/request.rs) 的 `direction` 表示准备发送的方向。`RequestAction::Send` 和带发送内容的异步完成会通过 `Handler::on_send_result(op, flow, state, result)` 报告终态。过期请求不能修改已被复用的槽。具体处理见[发送队列](../src/process/udp/runtime.rs)与[异步完成](../src/process/udp/runtime/operations.rs)。

| 枚举成员 | 含义 | 模块应做什么 |
| --- | --- | --- |
| `Direction::ToUpstream` | 收到客户端数据 | 处理请求，按会话选择的上游转发。 |
| `Direction::ToClient` | 收到上游数据 | 处理响应并发往原客户端。 |
| `SendResult::Sent` | 本机内核接受了完整的数据报，含零长度包 | 标记本机发送成功。需要端到端确认时仍要等待协议响应。 |
| `SendResult::Failed` | 发送出错或长度不符 | 释放对应预留并记录发送错误。 |
| `SendResult::Expired` | 已超过请求或发送等待期限，或发送权被撤销 | 清理过期预留，沿用原请求期限。 |
| `SendResult::QueueFull` | 待发队列的包数或字节预算已满 | 释放预留并记录容量不足，避免立即循环重试。 |
| `CancelReason::Expired` | 操作到期，或取消后收到迟到结果 | `cancel_operation` 仅在确认取消终结时返回真。否则等待终态并用 `discard_operation` 释放结果。 |
| `CancelReason::Conflict` | 无法按原会话和请求版本重新匹配异步结果 | 在 `discard_operation` 释放旧结果，不重放操作，不写入新请求。 |
| `CancelReason::Detached` | 处理器失去对未完成任务的管理权 | 在最后一次 `cancel_operation` 中回收本地资源，包括等待取消确认的任务。 |

`Request.now_ms` 使用同一 Master 下各 Worker 共享的单调毫秒时钟。`Request.deadline_ms` 给出新操作的最晚期限，继续已有请求时要保留更早的原始期限。异步任务必须用整个 `Operation` 保存结果并原样交回。仅保存 `slot` 会在请求槽复用时混淆新旧请求。示例见[请求处理器测试](../src/process/udp/runtime/tests/requests.rs)。

## QUIC 服务与客户端

### 服务端接入顺序

1. 通过 `udp_listeners` 声明地址，对相应名称让 `is_quic_listener(name)` 返回 `true`。`udp_policy` 保留默认值。Linux 上 `quic_receive_queues` 可返回 `PerWorker`、`Auto` 或 `AtLeast(n)`。前两种分别按 Worker 数分配和自动预留，第三种指定队列下限，`n` 取 1 至 256。Windows 不接受 `AtLeast`。参见[接收队列与换代](quic-workers.md#接收队列与换代)。
2. 声明 QUIC TLS 上下文，使用 TLS 1.3 和应用所需的 ALPN。若模块所有本地 UDP 队列都属于同一个 QUIC 服务，调用 `ctx.connector.quic_server_with_context(self.name(), config, tls, app, ctx.timers.clone())`。该方法用上下文的握手时限覆盖 `quic::Config` 中的同名值。
3. 混合普通 UDP、多个应用或证书时，按监听名收集全部对应队列，分别调用 [`quic::Server::new(config, tls.server_config().clone(), app, sockets, timers)`](../src/net/quic/mod.rs)。此时自行填写正确的握手时限。没有队列的 Worker 可以保留空服务实例。
4. 在 `tick` 中调用 `server.tick(admit) -> Result<Vec<A::Event>, String>` 并处理返回的业务事件。`admit(peer)` 返回 `Some(budget)` 接纳新连接，返回 `None` 丢弃此次尝试。多个端点可复用 `ReceiveBatch` 并依次调用 `tick_with_batch`。
5. 将 `server.has_pending_work()` 纳入模块续跑判断。停止接入时调用 `server.quiesce()`，继续驱动直到 `server.is_drained()`。还要为旧代转交报文时，即使 `connection_count()` 为零也可能尚未排空。

### 应用协议与流

[QUIC 应用与客户端接口](core-quic-api.md)给出了完整的 `quic::Application` 实现示例，以及每个回调的参数、返回值和使用时机。首次实现只需定义五个关联类型，实现 `open`、`wants_write`、`poll` 和连接的 `Budget`。按需补充单向控制流、取消、迁移和排空逻辑。

配置并发时要区分 `Application::max_concurrent_bidi_streams()` 与 `quic::Config.max_bidi_total`。前者限制同时开放的双向流，后者限制本连接累计接纳数。详见[连接、流和超时](core-quic-api.md#连接流和超时)。

### 出站 QUIC

启用 Core 的 `quic-client` 特性后，使用 `Client::connect_with_context` 建连。每次唤醒、期限到达以及流 I/O 后驱动连接。多个请求共用连接时可用 `drive_with_streams` 按流 ID 通知对应请求。完整调用顺序见[出站 QUIC](core-quic-api.md#出站-quic)。

## 撤销注册与排空

- **连接结束**　从连接表移除 ID，调用 `ctx.timers.cancel(timer_id)`，释放 DNS 订阅、建连尝试和连接。Connector 仅持有连接状态的弱引用，释放 `Connection` 会取消监听，Core 随后回收注册项。已进入模块队列的过期 ID 仍须过滤。`set_interest(false, false)` 只暂停明文通知。
- **只关闭写方向**　先发完应用缓冲区，再为明文连接调用 `shutdown_write()`。可继续读取对端数据。Linux 和 macOS 若使用 [`FileSender`](../src/net/sendfile.rs)，先释放它，再半关闭或升级 TLS。文件缺页可能阻塞，文件发送可交给专用线程。
- **连接复用**　确认响应边界完整后调用 `can_pool(tls)`。再次分配前用 `try_watch_idle(waker)` 检查传输状态并更换所有者。返回 `false` 时保留原订阅，避免把残留数据交给下一个请求。
- **模块停止**　在 `quiesce` 停止创建新工作，在 `tick` 继续处理已有连接。用 `is_drained` 检查连接、待发数据和在途任务。最后在 `stop` 取消剩余工作、回收线程和私有资源。单条连接处理失败应局部清理，`tick` 或 `on_network_ready` 返回的错误会向 Worker 主循环传播。
