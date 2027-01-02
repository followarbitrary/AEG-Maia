# QUIC 应用与客户端接口

业务模块在 [网络接口页](core-network-api.md#服务端接入顺序) 声明 UDP 监听和 TLS 上下文，在 Worker 内实现 `aeg_maia::net::quic::Application`。Core 管理握手、可靠传输、流量控制和重传。应用负责请求边界、处理进度、缓冲预算和错误码。

| 开发任务 | 入口 |
| --- | --- |
| 首次实现协议 | 从[最小双向流示例](#最小双向流示例)开始，实现三个必选方法。 |
| 增加并发限制、取消或超时 | 先区分[服务端限制](#服务端限制与调度)，再看[双向流](#双向流的接纳与取消)和[读写调度](#读写调度与续跑)。 |
| 扩展控制流和换代逻辑 | 参见[单向流](#单向流与连接级状态)和[排空](#错误码与排空)。 |
| 主动连接上游 | 启用 `quic-client`，按[出站 QUIC](#出站-quic)的步骤驱动连接。 |

## 最小双向流示例

这个示例协议让每个客户端双向流上传一段字节，以 FIN 表示输入结束。服务端逐片计数，最后返回一个 8 字节的大端整数并结束发送。事件中记录流 ID 和计数，便于观察请求处理。此事件只表示应用已生成回答，对端确认由传输层处理。

```rust
use aeg_maia::net::quic::{Action, Application, Budget, Context, Input, Output};
use std::time::Instant;

struct CountBytes;
struct Limit;

impl Budget for Limit {
    fn buffer_limit(&self) -> usize {
        1 << 20
    }

    fn retain(&mut self, bytes: usize) -> bool {
        bytes <= self.buffer_limit()
    }
}

impl Application for CountBytes {
    type Budget = Limit;
    type Session = ();
    type Uni = ();
    type Bidi = (u64, u64);
    type Event = (u64, u64);

    fn open(&self, _: &Limit, id: u64, _: Instant) -> Option<Self::Bidi> {
        Some((id, 0))
    }

    fn wants_write(_: &Self::Bidi) -> bool {
        false
    }

    fn poll(
        _: &mut Self::Session,
        stream: &mut Self::Bidi,
        input: &mut Input<'_>,
        output: &mut Output,
        ctx: &mut Context<'_, Self>,
    ) -> Result<Action, u64> {
        let n = input.available().len();
        stream.1 += n as u64;
        input.consume(n);
        if input.finished() && !output.finish {
            output.data.extend(stream.1.to_be_bytes());
            output.finish = true;
            ctx.events.push(*stream);
        }
        Ok(Action::Continue)
    }
}
```

把 `CountBytes` 传给 `quic_server_with_context`，为此协议配置独立 ALPN，客户端选用同一标识。示例用 `server.tick(|_| Some(Limit))` 为每个连接单独限制传输缓冲，应用没有额外的待写数据源，所以 `wants_write` 返回 `false`。要限制整个 Worker 的内存，需让所有 `Limit` 实例从同一额度池申请和归还字节。流 ID 仅在本连接内唯一，多连接统计可在 `Budget` 中保存业务连接编号，创建流时复制到 `Bidi`。

完整的套接字互通示例见 [StreamingEcho](../src/net/quic/wire_tests/outbound.rs)，有多个控制流的实现见 [HTTP/3](../modules/http/src/v3/mod.rs)。下表按调用顺序列出[接口定义](../src/net/quic/application.rs)，参数列省略了方法的接收者及类型标注。

## 服务端限制与调度

### 连接、流和超时

`quic::Config` 作用于一个 Worker 内同一服务管理的监听。模块填写以下字段，时间单位为毫秒。具体判定见[连接定时器](../src/net/quic/connection.rs)和[流调度](../src/net/quic/flows.rs)。

| 字段或回调 | 类型或返回值 | 作用 |
| --- | --- | --- |
| `Config.max_connections` | `usize` | 此服务可保留的连接上限，握手中的连接也占用名额。多个流共用一个连接。 |
| `Config.handshake_timeout_ms` | `u64` | 从建立连接状态开始限制握手时间。使用已准备的 TLS 上下文时由上下文提供。 |
| `Config.idle_timeout_ms` | `u64` | 首次接纳请求前和处理双向流时使用的传输空闲时间。 |
| `Config.keep_alive_timeout_ms` | `u64` | 已接纳过双向流且所有双向流都已结束时使用的空闲时间。传输空闲时间还受对端通告和丢包恢复所需最短时间影响。 |
| `Config.drain_timeout_ms` | `u64` | 限制 QUIC 连接排空时间。要为仍在处理的流留出完成期限。 |
| `Config.max_bidi_total` | `usize` | 单条连接累计接纳的双向流数。0 表示不限，达到非零上限后开始排空。 |
| `Application::max_concurrent_bidi_streams()` | `usize` | **同时**开放的对端双向流上限，每连接读取一次。范围 1 至 1024，默认 128。超界会导致连接建立失败。 |

例如，同时上限为 8、累计上限为 100 时，先前完成的流腾出并发名额，累计计数仍然保留。接纳第 100 条流后停止接纳新流，已接纳的流继续执行。并发默认值和上界分别由 `DEFAULT_CONCURRENT_BIDI_STREAMS`、`MAX_CONCURRENT_BIDI_STREAMS` 定义。

### 在 Worker 中驱动服务

以下接口来自 [quic::Server 与 Connector](../src/net/quic/mod.rs)。`A` 表示应用类型。传入 `Arc<rustls::ServerConfig>` 时必须配置 TLS 1.3 和所需 ALPN。

| 调用 | 返回值 | 使用时机 |
| --- | --- | --- |
| `Connector::quic_server_with_context(module, config, tls, app, timers)` | `Server<A>` | 整个模块的本地 UDP 监听都属于同一服务时，传入 `&QuicTlsContext`。 |
| `Connector::quic_server(module, config, tls, app, timers)` | `Server<A>` | 同样收集该模块的全部 UDP 监听，直接传入服务端配置并自行设置握手时限。 |
| `Server::new(config, tls, app, sockets, timers)` | `Server<A>` | 混合协议或多证书时，显式提供该服务的 `Vec<DatagramSocket>`。没有本地队列也能创建。 |
| `Server::tick(admit)` | `Result<Vec<A::Event>, String>` | 处理有限一批报文和就绪事件。新连接调用 `admit(peer: SocketAddr)`，返回 `Some(budget)` 接纳，`None` 丢弃本次尝试。 |
| `Server::tick_with_batch(batch, admit)` | `Result<Vec<A::Event>, String>` | 顺序驱动多个服务时，将同一个 `&mut ReceiveBatch` 依次传入。可用 `ReceiveBatch::default()` 初始化。 |
| `Server::has_pending_work()` | `bool` | 为真时由模块安排下轮执行。 |
| `Server::take_capacity_rejections()` | `u64` | 读取并清零因本地上限或准入拒绝而丢弃的 Initial 尝试次数。重试会重复计数。 |
| `Server::connection_count()` | `usize` | 当前服务的活连接数，包含等待握手的连接。 |
| `Server::quiesce()` | `()` | 停止接纳并通知存量连接排空。随后仍需驱动 `tick`。 |
| `Server::is_drained()` | `bool` | 连接已清空且无需继续转交旧代报文时返回真。 |

## 连接状态与预算

| 关联类型或调用 | 类型约束或返回值 | 何时使用 |
| --- | --- | --- |
| `Application::Session` | `Default` | 每连接一份。TLS 认证后的各条流共享该状态。 |
| `Application::Uni` | `Default` | 每条对端单向流的解析状态。 |
| `Application::Bidi` | 自定义类型 | 每条双向流的请求、响应和业务进度。 |
| `Application::Event` | 自定义类型 | 往 `ctx.events` 追加，由本轮 `tick` 返回给模块。 |
| `Application::Budget` | `quic::Budget` | 连接的准入凭据和缓冲配额。连接释放时一并释放。 |
| `Budget::buffer_limit()` | `usize` | 必须实现。返回含本连接现有占用在内的可用总字节数。 |
| `Budget::retain(bytes)` | `bool` | 必须实现。用新的总字节数原子替换旧占用。额度不足时返回 `false` 并保持原值。 |
| `Budget::validated()` | `()` | 路径经 Handshake 报文确认后归还待验证地址配额。默认无操作。未经验证就释放的连接也要在销毁时归还额度。 |
| `Application::migrate(budget, peer)` | `bool` | 验证新路径后迁移来源配额。默认允许。拒绝迁移时须保证旧路径和旧配额可继续使用。 |
| `Application::session_buffered(session)` | `usize` | 报告连接级应用存储，计入待生成帧的开销，默认 0。 |

例如，某连接已占 32 KiB，`retain(49152)` 成功时只需再扣 16 KiB。若申请失败，该连接仍占 32 KiB。减少占用时退还差额，销毁凭据时退还余量。

## 双向流的接纳与取消

`id` 是流 ID，`now` 是 Worker 的单调时钟 `Instant`。接纳时返回 `None` 可以只拒绝当前流。返回类型为 `Result<_, u64>` 的应用回调若返回 `Err(code)`，Core 会按应用错误码关闭整条连接。

| 调用 | 返回值 | 处理约定 |
| --- | --- | --- |
| `Application::on_stream(session, now)` | `Result<(), u64>` | 每条新发现的对端流一次。包括首次因重置才被发现、尚未分配业务状态就被拒绝的流。可用于计数或限流。 |
| `Application::open(budget, id, now)` | `Option<Self::Bidi>` | 必须实现。为新请求分配状态。返回 `None` 时不会调用该流的 `poll`。 |
| `Application::try_open(budget, id, now)` | `Poll<Option<Self::Bidi>>` | 默认直接返回 `Poll::Ready` 包装的 `open` 结果。仅在尚未执行任何预留时可返回 `Pending`。Core 保存输入，后续有限次重试沿用原始开始时间，最后直接调用 `open`。 |
| `Application::on_reset(session, now)` | `Result<(), u64>` | 收到对端的 RESET_STREAM 或 STOP_SENDING 时调用。主动取消不计入。 |
| `Application::abandon_bidi(session, id)` | `()` | 双向流被拒绝或在正常完成前重置时清理关联状态。即使尚未成功创建 `Bidi` 也要能处理。 |

## 读写调度与续跑

### 驱动一条双向流

| 调用 | 返回值 | 处理约定 |
| --- | --- | --- |
| `Application::poll(session, stream, input, output, ctx)` | `Result<Action, u64>` | 必须实现。处理本轮连续输入，追加输出并登记下次唤醒。三个成功动作的含义见下表。 |
| `Application::wants_write(stream)` | `bool` | 必须实现。有待生成的数据时返回真，供调度器分配写额度。若得到正额度仍未输出，须自行安排唤醒或期限。 |
| `Application::wants_initial_write()` | `bool` | 默认关闭。启用后，当收到 FIN 且另有 MAX_STREAMS 更新待发时，允许在首次声明可写之前取得一次有限的写额度。 |
| `Application::receive_blocked(stream)` | `bool` | 默认关闭。等待另一条流的输入时返回真，暂停增加本流接收额度。连接级流控独立推进。 |
| `Application::take_buffered_fin(stream, limit)` | `Option<VecDeque<u8>>` | 仅在剩余内容已经全部缓冲且长度不超过 `limit` 时交出完整尾段。禁止在此读数据源或等待 I/O。默认 `None`，继续普通写调度。 |
| `Application::append_buffered_fin(stream, data, limit)` | `Result<bool, u64>` | 在首次写出的前缀后追加完整尾段。`limit` 只计算新增字节。返回 `Ok(false)` 时保持前缀和来源不变。默认调用上一方法。 |
| `Application::MIN_WRITE` | `usize` | 生成一个应用片段所需的最少空间，默认 1 字节。 |
| `Application::INCREMENTAL_BIDI_INPUT` | `bool` | 默认 `false`。支持逐片消费输入的协议可开启，允许 Windows 共享 Winsock 队列采用较小的初始双向流接收窗口。 |

### 输入、输出和事件

| 接口 | 类型或返回值 | 操作 |
| --- | --- | --- |
| `Input::new(bytes, fin)` | `Input` | 包装连续片段，可用于测试应用回调。运行时由 Core 提供。 |
| `Input::available()` | `&[u8]` | 本轮尚未消费的连续字节。空片段也可能带有 FIN。 |
| `Input::consume(size)` | `()` | 仅推进已处理字节。不得超过 `available().len()`，否则会越界。 |
| `Input::has_final_size()` | `bool` | 已知结束偏移，前面仍可能缺少数据。 |
| `Input::ends_stream()` | `bool` | 当前连续片段的末尾就是 FIN。 |
| `Input::finished()` | `bool` | 已到达 FIN 且连续片段已消费完。 |
| `Output.data` | `VecDeque<u8>` | 按协议顺序追加待发字节。已交付的部分由 Core 维护偏移和重传。 |
| `Output::MAX_FRAME_PAYLOAD` | `usize` | 调度器在单个 STREAM 帧可放入的最大负载，当前为 1088 字节。 |
| `Output::queued_capacity(len)` | `usize` | 估算可靠发送 `len` 字节所需的队列容量，除负载外按每 1024 字节向上取整预留 20 字节帧开销。 |
| `Output.finish` | `bool` | 输出完成后设为真，Core 在队列末尾发送 FIN。 |
| `Action::Continue` | 成功动作 | 保留流并继续调度。 |
| `Action::StopReceiving` | 成功动作 | 停止接收输入，仍发送排队中的输出。 |
| `Action::Reset` | 成功动作 | 终止当前流的两个方向并释放应用状态。 |

`Context` 将本次调用的预算、握手信息和调度入口交给应用。流式输出按 `allowance` 生成，实际可发送量还受拥塞和流量控制限制。服务端单轮调度上限 `WRITE_QUANTUM` 为 8 KiB。

| 接口 | 类型或返回值 | 操作 |
| --- | --- | --- |
| `Context::new(app, tls, events, now, waker, deadline)` | `Context` | 构造一轮调用，初始写额度为零。实际运行中由调度器在回调前分配额度。 |
| `Context.app` | `&A` | 读取当前应用配置。 |
| `Context.tls` | `&Arc<TlsHandshakeInfo>` | 读取此连接的握手快照，包括 SNI 和 ALPN。 |
| `Context.now` | `Instant` | 以本轮时间核对协议期限。 |
| `Context.allowance` | `usize` | 下一批生成数据的建议上限。为零时仍可解析、检查期限和生成有界的回复头。 |
| `Context.reply_credit` | `usize` | 已缓冲回复在本轮可使用的流和连接额度，使用它仍须另行核算内存。 |
| `Context.events` | `&mut Vec<A::Event>` | 追加要交付给 Worker 的事件。 |
| `Context.waker` | `&Waker` | 可以克隆。异步结果就绪后唤醒对应流。 |
| `Context::wake_at(at)` | `()` | 设置绝对期限，同轮多次调用取最早值。下一轮仍要等待时重新登记。 |

协议如使用 QUIC 变长整数，`quic::varint(&mut input)` 成功时返回 `Some(u64)` 并推进切片，输入不完整时返回 `None` 且保留切片。该函数接受非最短编码。需要最短编码的字段由协议层另行校验。`quic::put(n, &mut vec)` 写出最短编码，传入的数必须小于 `1 << 62`。参见[编码实现](../src/net/quic/packet.rs)。

## 单向流与连接级状态

### 发送服务端控制流

| 调用或常量 | 返回值或类型 | 处理约定 |
| --- | --- | --- |
| `Application::start(session)` | `Option<Vec<u8>>` | 返回 `Some(bytes)` 创建首条服务端单向流，ID 为 3。默认 `None`，此时也不会创建额外的单向流。 |
| `Application::EXTRA_UNI_STREAMS` | `u64` | 首条之后的长期单向流数，默认 0，ID 依次为 7、11 等。 |
| `Application::take_uni(session, id)` | `Vec<u8>` | 启动时及处理应用输入输出后，按顺序取走额外流的待发字节，首次包含协议前言。默认返回空数组。 |
| `Application::batch_uni(id)` | `bool` | 默认 `false`。独立反馈可设为真，延迟到本轮末尾批量发送。响应依赖的控制数据必须及时发送。 |
| `Application::uni_credit(session, id, bytes)` | `()` | 在双向流回调前告知非批量额外流的剩余流控额度，便于应用避免生成依赖受阻控制流的回复。 |

### 接收对端控制流

Core 在同轮先处理单向输入，再调度双向流。每次回调成功后会消费交付的全部字节。若协议帧尚不完整，将所需片段保存到有界的 `Uni` 状态中。收到完整 FIN 后还会以空切片和 `fin = true` 通知结束。

| 调用 | 返回值 | 处理约定 |
| --- | --- | --- |
| `Application::receive_uni(session, stream, bytes, fin)` | `Result<(), u64>` | 更新单向流解析状态和连接共享状态。默认接受并忽略输入。 |
| `Application::receive_uni_at(session, stream, bytes, fin, now)` | `Result<(), u64>` | 可访问应用配置及时间，适合对控制流计量。默认转交给 `receive_uni`。 |
| `Application::uni_buffered(stream)` | `usize` | 返回当前单向流额外持有的字节数，默认 0。 |
| `Application::reset_uni(stream)` | `Result<(), u64>` | `Some(&Uni)` 表示对端单向流重置，`None` 表示对端对服务端单向流发送 STOP_SENDING。 |
| `Application::reset_uni_pending(session, stream, bytes)` | `Result<(), u64>` | 对端重置可能先于已缓冲前缀的交付。可检查连续前缀以识别流类型。默认转交给 `reset_uni(Some(stream))`。 |

## 错误码与排空

| 关联常量或调用 | 类型或返回值 | 作用 |
| --- | --- | --- |
| `Application::NO_ERROR` | `u64` | 正常关闭或停止接收时的应用码。 |
| `Application::CANCELLED` | `u64` | 取消流时使用。 |
| `Application::REJECTED` | `u64` | 未接纳请求时使用。 |
| `Application::OVERLOADED` | `u64` | 超过缓冲等容量约束时使用。 |
| `Application::draining(session)` | `bool` | 默认 `false`。返回真请求连接进入排空，停止接纳新流。 |
| `Application::drain(session, next_bidi)` | `Vec<u8>` | 开始排空且首条服务端单向流仍存在时调用。参数给出下一双向流 ID，可构造最终通知字节，如 GOAWAY。 |
| `Application::shutdown(session)` | `()` | Worker 退出时通知长期流完成各自的关闭握手。仅达到累计流数上限时，Core 触发排空而不要求长期流立即关闭。 |

四个应用码默认均为 0。实现具体协议时按该协议设置，均须能编码为 QUIC 变长整数。传输错误及 TLS 告警由 Core 分别处理。

## 出站 QUIC

为依赖 `aeg-maia` 开启 `quic-client` 特性。在 Worker 中通过 [客户端 TLS 声明](core-network-api.md#出站策略与客户端句柄) 取得 `QuicClientTlsContext`。以下调用属于 [quic::Client](../src/net/quic/client.rs)。握手和流 I/O 均为非阻塞操作。

### 建连并驱动 UDP

| 调用 | 返回值 | 使用方式 |
| --- | --- | --- |
| `Client::connect_with_context(connector, peer, tls, timeout, waker, max_streams)` | `io::Result<Client>` | 传入 `&ctx.connector`、`RemoteEndpoint`、客户端上下文引用、正的 `Duration`、`&Waker` 和并发双向流上限。 |
| `Client::connect(connector, peer, tls, server_name, timeout, waker)` | `io::Result<Client>` | 直接传入 `Arc<rustls::ClientConfig>` 和 `ServerName<'static>`。并发默认 128。须启用 TLS 1.3，仅配置一个 1 至 255 字节的 ALPN。 |
| `Client::connect_with_stream_limit(connector, peer, tls, server_name, timeout, waker, max_streams)` | `io::Result<Client>` | 在上一调用基础上设置并发上限。两种接受 `max_streams` 的入口均要求 1 至 `MAX_CLIENT_BIDI_STREAMS`，当前为 1024。 |
| `Client::deadline()` | `Option<Instant>` | 下次维护时间，包括握手和丢包计时器。模块另行设置请求与空闲期限。 |
| `Client::drive()` | `io::Result<bool>` | 每次唤醒、期限到达、流 I/O 后驱动。成功且 ALPN 匹配时返回 `Ok(true)`，`Ok(false)` 仍在握手。发生错误后停止复用。 |
| `Client::drive_with_streams(ready)` | `io::Result<bool>` | 通过 `FnMut(u64)` 按双向流 ID 通知所属请求。握手、控制流及 UDP 仍由连接唤醒器负责。 |
| `Client::stream_limit()` | `usize` | 本地并发双向流上限，实际开流还要检查对端信用额度。 |
| `Client::buffered_bytes()` | `usize` | 用于预算的保留容量，空闲时也计入完整收发窗口。 |

### 发送、接收和释放

1. 完成握手后打开请求流。对短读、短写只推进实际字节数。`WouldBlock` 时保存偏移，继续按连接通知和期限驱动。
2. 发送完调用 `finish`，同时继续读取响应。若收到取消发送通知，仍可读取对端响应。
3. 请求正常结束后释放流，提前取消时通知对端。连接退役时停止分配新请求，处理完现有流后释放客户端对象，UDP 订阅随之撤销。

| 调用 | 返回值 | 使用方式 |
| --- | --- | --- |
| `Client::open(bidi)` | `io::Result<u64>` | `true` 打开双向流，`false` 打开本地单向流，最多 3 条。暂缺并发名额或对端流控额度时可尝试其他连接。 |
| `Client::accept_uni()` | `io::Result<u64>` | 接受对端发起的单向流，最多 8 条，暂无可接收流时返回 `WouldBlock`。 |
| `Client::write(id, buf)` | `io::Result<usize>` | 单次最多排入 16 KiB，保留未写完的部分。 |
| `Client::finish(id)` | `io::Result<()>` | 在已有数据后排入 FIN。 |
| `Client::flushed(id)` | `bool` | 对端确认全部数据和 FIN，且未要求停止发送时为真。 |
| `Client::stopped(id)` | `bool` | 对端已要求停止发送。读方向仍可用。 |
| `Client::read(id, buf)` | `io::Result<usize>` | 按流内顺序读取。非空目标缓冲读到零表示 EOF，重置返回 `ConnectionReset`。 |
| `Client::release(id)` | `()` | 释放已完成的双向流名额，保留尚未确认的发送数据和 FIN，提前结束时停止接收剩余响应。 |
| `Client::cancel(id, error_code)` | `()` | 放弃一个双向流，其他流继续工作。超过 QUIC 变长整数范围的错误码回退到 0。 |
| `Client::reusable()` | `bool` | 为假时停止向该连接分配新请求。暂时没有名额不要求退役。 |
| `Client::peer_close_code()` | `Option<u64>` | 收到对端应用关闭码时返回 `Some(code)`。连接已终止，仍可用 `read` 取出已收到的数据。 |
