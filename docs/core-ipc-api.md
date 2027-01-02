# 控制消息与 Linux 平台接口

需要给另一个 Worker 发送业务数据时，使用 [`ctx.peer_transport`](core-worker-api.md#跨-worker-消息与控制-ipc)。排查启动、换代和读者恢复时，可按本页核对 [Master](../src/process/master.rs) 和 [Worker](../src/process/worker.rs) 交换的控制消息。控制通道由 Core 管理，业务模块没有写入该通道的句柄。

## 如何读控制帧

[`aeg_maia::ipc`](../src/ipc.rs) 提供 Linux 和 Windows 共用的二进制编解码接口。同一个 Master 和它启动的 Worker 使用相同的协议版本。两个 Master 之间的[二进制升级](../README.md#二进制热升级)使用单独的交接协议。

| 接口 | 返回值 | 使用约定 |
| --- | --- | --- |
| `Packet::encode(&self)` | `io::Result<Vec<u8>>` | 生成完整消息。`ControlMessage` 的帧头与负载合计最多 `MAX_FRAME_SIZE`（256 KiB）。 |
| `Packet::decode(bytes)` | `io::Result<Self>` | 从完整数据报解码。用 `ControlMessage::decode` 同时检查长度、负载字段与尾随字节。 |
| `Packet::descriptor_count(&self)` | `usize` | 指明本消息要求附带的文件描述符数。描述符由通道单独传递。 |
| `FrameHeader::encode(&self)` | `io::Result<[u8; HEADER_SIZE]>` | 按小端序编码帧头。消息编号使用协议中的固定值。 |
| `FrameHeader::decode(bytes)` | `io::Result<FrameHeader>` | 只接受恰好 `HEADER_SIZE`（20 字节）的头。核对 `FRAME_MAGIC`（`MAIA`）、`FRAME_VERSION`（11）、类型与描述符数量，并要求 `flags` 和 `reserved` 为 0。 |

### 启动、成员和退出

下表列出 v11 的 `kind` 编号。就绪、激活和完全退出是不同的时点。排查某个槽位时，还要核对进程实例号 `incarnation`，避免把补拉前的事件算给新 Worker。

| 消息 | 编号与方向 | 含义 |
| --- | --- | --- |
| `ControlMessage::Init` | 1 · Master → Worker | `InitFrame` 带展开的配置和 `WorkerIdentity`。若快照过大，配置预检就会失败。 |
| `ControlMessage::Ready` | 2 · Worker → Master | 模块启动完成，等待激活。 |
| `ControlMessage::Activate` | 3 · Master → Worker | 允许接纳新工作。UDP 的读取权还要按监听交接。 |
| `ControlMessage::PrepareUpgrade` | 22 · Master → Worker | 新 Master 先准备接入资源，暂时保持 `accepting = false`，等待正式激活。 |
| `ControlMessage::Activated` | 4 · Worker → Master | 确认激活或升级准备完成。升级准备阶段收到此帧时，新 Worker 仍未获准接入。 |
| `ControlMessage::Quit` | 5 · Master → Worker | 停止接纳新工作，开始排空。 |
| `ControlMessage::Quiesced` | 6 · Worker → Master | 确认已停止接纳，存量工作仍可能继续。进程退出需另行确认。 |
| `ControlMessage::AddPeer` | 7 · Master → Worker | 用 `PeerInfo` 更新可通信进程的身份。 |
| `ControlMessage::RemovePeer` | 8 · Master → Worker | 按 `PeerKey` 中的槽位和实例号删除对应成员。 |
| `ControlMessage::Failed` | 9 · Worker → Master | 通过 `FailureFrame` 报告失败原因。 |

### UDP 读取权与托管恢复

普通 UDP、QUIC 的[队列换代](quic-workers.md#接收队列与换代)和托管 UDP 的[会话恢复](udp-sessions.md#故障恢复)有不同的确认条件。判断托管恢复是否完成时，还要核对访问期 `access` 和登记通道的 `epoch`。

| 消息 | 编号与方向 | 含义 |
| --- | --- | --- |
| `ControlMessage::UdpOwnership` | 10 · Master → Worker | 用布尔值授予或撤销整组 UDP 读取权。 |
| `ControlMessage::UdpRelease` | 11 · 双向 | Master 指定需释放的监听索引，Worker 停止相应读取后回送同一组严格递增的索引。 |
| `ControlMessage::QuitAwaitUdp` | 12 · Master → Worker | 立即停止新接入，等待已提交的 UDP 交接完成后退出。 |
| `ControlMessage::UdpGrant` | 13 · Master → Worker | 先启用已完成交接的一部分队列。 |
| `ControlMessage::StopManagedUdp` | 17 · Master → Worker | 仅暂停指定访问期的托管 UDP 运行时，其他业务可继续。 |
| `ControlMessage::ManagedUdpStopped` | 18 · Worker → Master | 通过独立控制通道确认已停止相应访问期的托管处理。 |
| `ControlMessage::RestoreManagedUdp` | 19 · Master → Worker | 旧访问期必须匹配，且新访问期必须递增。交付新的登记通道，在原 Worker 内重建托管运行时。 |
| `ControlMessage::RegistryLost` | 20 · Worker → Master | 报告登记通道中断，携带原访问期和通道代号。 |
| `ControlMessage::RegistryResume` | 21 · Master → Worker | 在相同访问期内[更换登记通道](udp-sessions.md#更换登记通道)。`through` 表示已有终态的连续前缀，只需继续处理尚未确认的后缀。 |

### 日志文件重开

| 消息 | 编号与方向 | 含义 |
| --- | --- | --- |
| `ControlMessage::ReopenLog` | 14 · Master → Worker | Linux 按日志文件首次出现的顺序指定索引，附带新文件描述符。 |
| `ControlMessage::ReopenHandle` | 15 · Master → Worker | Windows 由 Worker 复制 Master 的句柄并核对文件身份。 |
| `ControlMessage::LogReopened` | 16 · Worker → Master | 返回索引和结果。替换失败时保留旧文件。 |

Linux 的 14、19 和 21 号控制帧各带一个文件描述符。Windows 通过句柄复制或经验证的命名管道完成对应操作。运行中可按[日志轮转与重开](../README.md#日志轮转与-reopen)检查实际输出。

## Linux 通道与就绪等待

以下 [`aeg_maia::platform` 接口](../src/platform/linux.rs) 仅在 Linux 公开。Windows 进程机制见 [Windows 运行方式](../README.md#windows-运行方式)。业务连接的就绪事件通过 [Core 网络接口](core-network-api.md) 订阅。

下面的独立程序创建一对本地端点，发送一个不带描述符的就绪帧。它只在本进程内测试编解码和事件等待，无需启动 Master。

```rust
use aeg_maia::ipc::ControlMessage;
use aeg_maia::platform::{Channel, Poller};
use std::{io, os::fd::AsRawFd};

fn main() -> io::Result<()> {
    let (tx, rx) = Channel::pair()?;
    let mut poller = Poller::new()?;
    poller.add(rx.as_raw_fd(), 42)?;
    tx.send(&ControlMessage::Ready, None)?;
    assert!(poller.wait(1000)?.contains(&42));
    let frame = rx.recv::<ControlMessage>()?.expect("ready frame");
    assert!(matches!(frame.message, ControlMessage::Ready));
    assert!(frame.fd.is_none());
    poller.delete(rx.as_raw_fd())
}
```

### 消息与描述符所有权

| 接口 | 返回值或字段类型 | 使用约定 |
| --- | --- | --- |
| `Channel::pair()` | `io::Result<(Channel, Channel)>` | 创建非阻塞的 Unix `SOCK_SEQPACKET` 端点对，设置 close-on-exec。每个数据报保留消息边界。 |
| `Channel::from_owned(fd)` | `Channel` | 接管已有 Unix 顺序包套接字的 `OwnedFd`，不复制、不修改标志。收发仍按非阻塞方式执行。 |
| `Channel::send(msg, fd)` | `io::Result<()>` | 传入 `&T`（`T: Packet`）和 `Option<RawFd>`。数量不符报 `InvalidInput`，发送不会接管原描述符。遇到 `WouldBlock` 时保留消息及描述符，待可写后再试。 |
| `Channel::recv<T>()` | `io::Result<Option<Received<T>>>` | 一次解码一帧。`Ok(None)` 表示暂时无数据，对端关闭会返回 `UnexpectedEof`。完整帧上限 `MAX_PACKET` 等于 `MAX_FRAME_SIZE`。 |
| `Received.message` | `T` | 已解码的消息。 |
| `Received.fd` | `Option<OwnedFd>` | 由接收方持有，设置了 close-on-exec。未转移所有权时随对象释放。 |

### 事件与信号

| 接口 | 返回值 | 使用约定 |
| --- | --- | --- |
| `Poller::new()` | `io::Result<Poller>` | 创建 epoll 实例，独立实例初始每批最多 128 个事件。 |
| `Poller::add(fd, token)` | `io::Result<()>` | 登记可读事件。传入借用的 `RawFd` 和调用方分配的 `u64` 标识。 |
| `Poller::wait(timeout_ms)` | `io::Result<Vec<u64>>` | 返回就绪标识。0 表示立即检查，-1 表示无限等待。超时或被中断时可返回空列表，事件循环应继续检查定时任务。 |
| `Poller::delete(fd)` | `io::Result<()>` | 从 epoll 删除监听，不关闭调用方持有的描述符。 |
| `Signals::new()` | `io::Result<Signals>` | Master 在启动线程和派生子进程前调用。在当前线程屏蔽所管理的信号，创建非阻塞 signalfd。销毁对象只关闭描述符，保留线程的信号掩码。 |
| `Signals::drain()` | `io::Result<Vec<i32>>` | 读完当前可用的信号编号。管理范围为 HUP、TERM、INT、QUIT、CHLD、USR1、USR2。 |
| `platform::reset_worker_signals()` | `io::Result<()>` | Linux 子进程关闭继承的 signalfd 后，由 Core 恢复 TERM 和 INT 的默认处理、忽略 PIPE，并解除受管信号的屏蔽。 |
| `platform::send_signal(pid, signal)` | `io::Result<()>` | 把两个 `i32` 参数传给系统的 `kill`，失败返回系统错误。管理 Maia 服务时使用[进程控制命令](../README.md#进程控制与-pid-文件)核对目标。 |
