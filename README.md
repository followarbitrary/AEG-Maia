# AEG Maia

AEG Maia 是采用 Rust 2024 版的薄核心模块系统，生产构建支持 **Rust 1.85 及以上版本**，不使用 Tokio。核心和 HTTP 的测试证书生成依赖需要 Rust 1.88 及以上版本。根 package `aeg-maia` **只提供 library crate `aeg_maia`**（含公共 `cli::main(registry_factory)`），不内置业务模块或应用 binary。独立业务 crate 由前置工具按显式清单组装成 `aeg-maia` 可执行程序；Logging 是 core 内置服务，不参与业务模块选择。

> Linux 和 Windows 均支持原生多进程运行。Linux 从单线程 master 直接 `fork`，Windows 由 master 启动同一可执行文件的独立 worker 进程。两个平台共用进程监督、模块生命周期和换代策略。

[文档目录](docs/README.md) · [模块开发](docs/module-assembly.md) · [TLS](docs/tls.md) · [定时器](docs/timer-runtime.md) · [性能报告](docs/README.md#按问题查性能报告)

## 构建与运行

在仓库根目录执行。构建工具和业务模块是独立 crate；根目录 `cargo build` 只构建 core，不会生成应用程序。完整的新模块开发、清单格式和构建选项见[模块开发与编译装配](<docs/module-assembly.md>)。

```sh
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
./target/assembled/default/target/release/aeg-maia check -c examples/maia.toml
./target/assembled/default/target/release/aeg-maia run -c examples/maia.toml
# 在另一个终端请求重载，配置由 master 读取
./target/assembled/default/target/release/aeg-maia -s reload
./target/assembled/default/target/release/aeg-maia -s stop
# 完整停止master并等待，再在当前前台启动，不是平滑reload
./target/assembled/default/target/release/aeg-maia -s restart -c examples/maia.toml
```

Windows 上可以从仓库根目录用 PowerShell 启动。示例监听 `127.0.0.1:8080`。构建命令中 `--` 后面的 `--release` 选择组装应用的构建模式。

```powershell
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
$maia = ".\target\assembled\default\target\release\aeg-maia.exe"
& $maia check -c examples/maia.toml
& $maia run -c examples/maia.toml

# 在同一工作目录的另一个 PowerShell 终端中运行
$maia = ".\target\assembled\default\target\release\aeg-maia.exe"
Invoke-RestMethod http://127.0.0.1:8080/health
& $maia -s reload
& $maia -s stop
```

Windows 下的控制命令须与 master 处于同一登录会话，能访问 PID 文件和命名事件。完整重启用 `& $maia -s restart -c examples/maia.toml`，该命令会等待旧 master 退出并在前台接管服务。

| 构建计划 | 有序业务注册组 |
| --- | --- |
| [default](<builds/default.toml>) | HTTP，然后 Echo（含 `echo` / `echo_secondary` 两实例） |
| [http-only](<builds/http-only.toml>) | 仅 HTTP |
| [https](<builds/https.toml>) | 仅 HTTP（通过内部 TLS 适配启用 HTTPS） |
| [core-only](<builds/core-only.toml>) | `modules = []`，仅 core / 内置 Logging |

工具不默认选择业务模块，也不按名称排序、补依赖模块或由 core 限制业务组合。业务注册组顺序完全来自计划或重复 `--module` 参数；Echo 两实例是一个注册组，编译者不能据此控制组内实例顺序。模块的 Rust 依赖写在自己的 Cargo 清单中，业务依赖不会反向加入 core。**构建计划决定编译进哪些模块；运行配置只配置已有模块，reload 不能增删编译模块。**

前台运行，不自行 daemonize；可由 systemd / 容器管理。默认配置路径为 `maia.toml`。相对 PID 路径以**启动时工作目录**为基准，不是配置所在目录；控制命令用 `-p PATH` 选择 PID 文件。
多个实例必须使用不同 PID 文件和监听地址。Linux 使用独占 flock 并由子进程关闭继承的锁 fd。Windows 使用 `LockFileEx` 锁住 PID 正文外的一个字节，worker 不继承锁。持锁期间控制端可以读取 PID，其他进程不能写入或替换 PID 文件。**PID 文件退出后保留，不手动删除运行中的 PID 文件**；未锁的陈旧文件不能用于发送信号，restart 通过锁是否释放判断退出，避免 PID 僵尸与复用问题。
Linux master 在发布 PID 前已屏蔽并接管控制信号，因此启动期收到 reload 不会触发 SIGHUP 的默认终止动作；PID 可见仍不代表 worker 已就绪，正在建代时的 reload 按后文规则处理。

[Echo crate](<modules/echo/Cargo.toml>) 提供有界非阻塞 TCP 行协议演示模块，只有选择其注册组的应用才包含它。向监听端口发送一行文本，可观察响应中的 generation、slot、pid、shared，便于验证换代和共享计数器。现有连接在 QUIT 后继续处理，客户端关闭后排空；因此无限排空时长连接可以让旧进程一直存活。

## Windows 运行方式

[Windows 性能报告](docs/windows-performance.md)汇总 [1 到 1,024 并发与重载](docs/windows-performance.md#windows-load)、[内存回收与小缓冲预算](docs/windows-performance.md#windows-memory)和[突发建连与反代池](docs/windows-performance.md#windows-performance-comparison)的逐轮结果和复现方法。

- [TCP 接收](src/process/acceptor.rs)使用 Winsock 的 `SOMAXCONN_HINT(4096)` 请求监听队列容量，提供程序不支持时回退到原来的 1024 参数。实际队列容量由系统决定。
- [Windows 进程入口](src/process/windows.rs)为每次启动创建独立的本机消息管道，双方检查内核报告的对端 PID。master 把 worker 加入带 `KILL_ON_JOB_CLOSE` 的 Job Object 后才发送启动数据，master 异常退出时由系统清理已加入的进程。宿主需要允许创建子进程并加入该作业。
- Windows worker 以相同参数重新进入程序，按传入的 v5 Init 快照构建模块变量表、打开共享映射。配置文件日志时，worker 通过 `DuplicateHandle` 复制 master 已打开的日志句柄并核对文件身份。即使日志被改名，补拉进程仍写入本代原文件，成功 reload 后才切换到新路径。worker 不读取配置 TOML。自定义宿主需要让同一命令行再次进入 `aeg_maia::run` 并构造等价的注册表。环境变量 `AEG_MAIA_WORKER_BOOTSTRAP` 由核心保留。
- [Windows 平台层](src/platform/windows.rs)在 Init 前传送该 worker 的监听声明、peer 目录、已确认退出记录及日志句柄信息。启动元数据最多 256 KiB，另有至多 4096 个目标进程专用 Winsock 记录。TCP 和 UDP 监听由 master 绑定，通过 `WSADuplicateSocketW` 交给指定 worker。TCP 共享接收，UDP 每个地址只有一个接收方。
- [网络循环](src/net/reactor_windows.rs)通过 WSAPoll 等待监听、连接和后台线程唤醒。每轮最多派发 64 条连接。全量轮询发现至少 128 条连接就绪时，最多保留后续 3 个完整批次的连接编号。随后每轮按当前订阅的读写事件复查一批，超时设为 0，同时检查监听、UDP 和后台唤醒。网络等待上限为 10 ms。
- [worker](src/process/worker.rs) 每轮优先处理控制管道。正常接收业务时，若首次检查 [peer 邮箱](src/peer/windows.rs)未读到消息，100 微秒内可跳过重复检查，该轮网络等待上限降到 1 ms。一次用完 16 次接收机会时，下一轮零等待。启动和排空期间每轮均检查邮箱。master 通过命名事件接收控制命令，每轮检查各 worker 管道，等待上限 20 ms。这些是等待参数，实际响应时间还受系统调度和回调影响。
- [共享区](src/memory/shared/windows.rs)由分页文件支持，master 在换代期间保留映射与互斥量。Windows 用 `WAIT_ABANDONED` 识别持锁线程异常终止，业务区仍需修复后调用 `make_consistent`。每个 worker 的直连邮箱有 8 个本机管道实例，忙时发送方收到 `WouldBlock`。
- `-s stop`、前台 Ctrl+C 和 Ctrl+Break 都由 master 协调优雅排空。Windows 在有限排空期限耗尽后调用 `TerminateProcess`，`kill_timeout_ms` 仍用于确认退出的兜底。正常重载由旧代继续处理在途 TCP 请求和已接纳的 HTTP/3 流。GOAWAY 后的新请求使用新连接。

## 边界与结构

- [库入口](src/lib.rs)：对外库入口与配置检查。
- [配置](src/config.rs)：严格 TOML、默认值和校验；拒绝未知字段/模块名。
- [模块](src/module.rs)：显式注册表、生命周期、WorkerContext、PeerDirectory。
- [事件](src/event.rs)：worker 内同步总线；快照发布、回调不持锁，可重入。
- [定时器](<src/timer.rs>)：Master / Worker 各自私有的 intrusive 时间轮或红黑树；Master 监督进程生命周期，Worker 执行业务定时任务，均由各自事件循环驱动。
- [内存](src/memory.rs)：worker 私有池、模块共享数据区、原子槽及robust进程共享锁。
- [变量](<src/variables.rs>)：配置期注册的统一变量表、不可变快照与运行期Context/Scope动态求值。
- [日志](<src/logging.rs>) 是 core 内置服务，按等级路由到 console、file 或 null。master 同步写入，worker 使用进程私有的有界队列批量写入。
- [网络接口](<src/net.rs>)提供 TCP 共享监听和[连接接收](<src/process/acceptor.rs>)、[UDP 收发](<src/net/datagram.rs>)、[QUIC v1 服务端](src/net/quic/mod.rs)、域名解析和主动连接。
  - Linux 和 Windows 上多个 worker 共享 TCP 监听时，每个 worker 从每批接收 1 条连接开始，连续 4 次接满后将批量翻倍，最多 16 条。监听空闲或未接满时重置，单 worker 始终每批最多接收 16 条。连接分配、CPU 和吞吐量对照见 [Linux 绑核上传复测](docs/linux-performance.md#linux-pinned-upload)。
- [二进制控制帧](<src/ipc.rs>)：版本头、类型化payload、显式定长数值/有界变长数据编解码。
- [Windows 后端](src/platform/windows.rs)提供 Job Object、命名管道和套接字复制。
- [Linux后端](src/platform/linux.rs)：socketpair、SCM_RIGHTS、epoll、signalfd。
- 进程监督器：[master](src/process/master.rs)、[worker](src/process/worker.rs)、[协议](src/process/protocol.rs)，不实现业务协议。
- [公共 CLI](<src/cli.rs>)：参数解析及 `cli::main(registry_factory)`，不引用具体业务模块。
- [前置装配工具](<tools/maia-build/Cargo.toml>)：Cargo 解析应用依赖图前生成独立 workspace、应用 Cargo 清单、入口和有序装配记录；不改根清单。
- [HTTP crate](<modules/http/Cargo.toml>) / [Echo crate](<modules/echo/Cargo.toml>)：各自拥有 Cargo 清单、模块元数据与业务依赖。

master 是**单线程**，只做配置、监听资源、进程表与生命周期协调；每个 worker 加载相同的注册模块。Linux master 直接 `fork` 后进入 worker Rust 逻辑，**不 exec、不启动另一个 binary，也不用线程冒充 worker**。每次 fork 前检查 `/proc/self/task`，需要 Linux procfs。

### 模块生命周期

```text
master: 按装配顺序注册业务模块 -> validate -> listener_plan/udp_listener_plan/shared_plan
         -> 注册core内置变量 -> register_variables(全部业务provider) -> freeze
         -> 统一验证Logging/业务consumer
         -> 准备日志/监听socket/共享映射
         -> 私有timers监督startup / drain / kill / restart backoff
worker: 创建独立timers -> start -> Ready -> Activate(启用监听)
        -> 已连接 TCP 就绪 -> reactor -> on_network_ready（Linux 上选择直接派发的模块）
        -> TCP 监听就绪 -> Accept Mutex -> accept -> 释放锁 -> on_connection
        -> 获得 UDP 接收权 -> UDP 就绪 -> 模块在 tick 中处理数据报或驱动 QUIC 服务端
        -> timers(到期回调) -> tick(存量业务)
        -> QUIT(移除 TCP 监听事件) -> quiesce -> timers/tick -> is_drained -> stop -> timers.shutdown
```

模块 trait 为 `Send + Sync`，仍需遵守 fork 安全约束。构造器、名称查询、`validate`、`register_variables`、`validate_variables`、`listeners`、`udp_listeners` 和 `shared_regions` 都在 master 侧执行，不能创建 socket、运行资源或后台线程，不得带着已持有的锁跨 fork。`start` 在 worker 内创建业务状态、事件订阅及必要线程，`stop` 必须释放资源并等待模块线程退出。worker 回调应有界、非阻塞，慢回调会阻塞该 worker 的控制处理。核心通过 epoll 或 WSAPoll 统一处理监听事件和 accept。HTTP/1 和 HTTP/2 的明文及 TLS 连接都注册到核心 reactor。明文读写由就绪通知驱动，TLS 的握手与密文收发由核心推进。Linux 的 HTTP 模块通过 `on_network_ready` 处理普通网络事件，通过 `tick` 处理续跑和维护。

### 监听资源归属

模块通过 `listeners` 申报 TCP 监听，通过 `udp_listeners` 申报 UDP 监听。两者都返回 `Result<Vec<ListenerSpec>, String>`，由 master 统一绑定和跨代复用。`check` 按协议分别检查地址，同协议下重复绑定或同端口、同 IP 族的通配地址重叠会被拒绝。TCP 和 UDP 可以使用相同的 IP 与端口号。IPv6 监听设置 `v6only`。

worker 获得 TCP 监听套接字，在 Activate 后开始接收连接。QUIT 先移除监听事件，再调用 `quiesce`。Accept Mutex 跨 worker 和代共享，仅覆盖每批最多 16 次 accept，**业务回调前释放**，锁内不做日志 I/O。遇到 fd 或内存压力时，当前 worker 对相应监听暂停 100 ms 再重试。模块通过 `on_connection(listener_name, AcceptedConnection, &WorkerContext)` 接管非阻塞连接，通过 `ctx.connector` 主动连接。业务层无法提取底层 socket。单连接回调拒绝只记录日志并关闭连接。

WorkerContext、事件总线、定时器、线程/连接状态、内存池和进程表全部为进程私有；ctx中的共享区句柄指向映射，并不表示ctx/Arc存储在共享内存里。模块不得绕过maia接口直接创建socket（这是模块开发契约，不是对恶意Rust代码的OS沙箱）。默认所有注册模块参与生命周期；业务排空判定由模块实现。

master 绑定 UDP 监听地址并按本代 worker 顺序轮流分配，换代时协调接收权交接。每个地址同时只由一个 worker 接收数据报，单地址不会随 worker 数量增加而分流。同代补拉沿用原分配。worker 内的核心网络层管理 `DatagramSocket`。普通 UDP 模块通过 `ctx.connector.udp_listener` 获取已分配的非阻塞句柄，HTTP/3 通过 `ctx.connector.quic_server` 启动核心 QUIC 服务端，详见[模块生命周期契约](docs/module-assembly.md#必须遵守的-fork--生命周期契约)。

示例中的 `process.listen` 仅作为主 Echo 模块的兼容监听模板，允许空列表。各模块可使用自己的 `modules.<name>.listen` 申报监听需求。

### Worker 的主动连接与域名解析

Connector是核心网络能力，不依赖HTTP/Stream/Mail。模块在 worker 的 start、连接回调或 tick 中发起请求，保存Connecting并在后续有界tick中poll；不自己实现非阻塞socket/connect/SO_ERROR逻辑。master不会创建、传递或持有这些外连FD，取消/失败/超时/Drop由worker本地释放。

```rust
use aeg_maia::net::{ConnectOptions, ConnectRequest, Connecting, RemoteEndpoint};
use aeg_maia::module::WorkerContext;
use std::net::SocketAddr;

fn begin(ctx: &WorkerContext, address: SocketAddr) -> std::io::Result<Connecting> {
    let request = ConnectRequest::new(RemoteEndpoint::new(address)?, ConnectOptions::default());
    ctx.connector.connect(request)
}
// 后续tick：pending.poll()? 返回None仍在连接，Some(connection)表示成功一次。
// 失败后或成功交付后不可重新poll；pending.cancel()或Drop取消尚未完成的连接。
```

- `RemoteEndpoint` 只接受具体的数字 IP 和非零端口。使用域名时，先调用 [`Resolver::lookup(host, port)`](<src/net/resolver.rs>)，再将返回的候选地址交给 `Connector`。调用方负责安排后续轮询和超时。返回 `Ok(None)` 表示查询正在排队或执行，`Ok(Some(peers))` 包含至多 8 个去重后的 IPv4 或 IPv6 地址。
- socket在connect之前设为nonblocking；poll只做零等待就绪探测，结合SO_ERROR与peer确认，不把SO_ERROR==0误判为已连接。超时使用单调时钟，默认5秒；回调不应循环忙等。
- Connection统一Read/Write与地址查询；AcceptedConnection、ConnectedConnection是相同安全I/O能力的兼容别名，通过ConnectionOrigin区分来源，不允许提取/克隆底层socket。
- 模块在后续 tick 中调用 `Connecting::poll`。成功建立的连接随即注册到 worker 的网络事件循环，可以通过 `Connection::watch_io` 等待读写就绪。应用层协议、候选地址回退和连接池由各模块管理，HTTP 的实现见[反向代理](#反向代理)。

反向代理使用 `Resolver::lookup_watched` 等待解析结果，持有 `ResolveWatch` 直到再次查询或取消。在 Linux 和 Windows 上，解析完成后都会唤醒 worker。建连期间若 `Connecting::poll` 返回 `Ok(None)`，可调用 `Connecting::watch_io` 注册一次性通知，并用返回的截止时间安排超时检查。在通知或期限到达时再次检查连接，仍处于等待状态时重新订阅。

同一 HTTP worker 内的请求共享一个 `Resolver`。构造时不启动线程，首次查询域名时才启动两个后台线程，通过 `ToSocketAddrs` 调用系统解析器。只在 worker 内发起查询，配置检查不执行 DNS 查询。停止时丢弃尚未开始的任务，等待正在执行的系统查询结束后回收线程。系统查询无法中途取消，可能延迟 worker 退出。

同一主机名的并发查询会合并，忽略 ASCII 大小写，不同端口共享解析结果。每个解析器最多排队 64 个查询，队列满时新名称返回 `WouldBlock`。缓存最多 256 项，包括正在解析的主机名。成功结果缓存 60 秒，失败缓存 5 秒。

## 定时器：进程私有双后端与公共接口

core 公开 `aeg_maia::timer::{TimerBackend, TimerService, TimerId, TimerError, DispatchBudget, DispatchStats}`。`TimerBackend::{Wheel, RbTree}` 是两种**生产后端**：`TimerService::new()` / `default()` 选择 Wheel，`TimerService::with_backend(backend)` 显式选择，`backend()` 查询构造时的选择。模块直接使用 `ctx.timers`，不需注册定时器模块或创建线程。Linux 和 Windows 的 master 及各 worker 均独立驱动所选队列。

```toml
[timer]
backend = "wheel" # 默认；改为 "rbtree" 选择生产红黑树
```

该顶层配置对应 `Config.timer.backend`，不是 `[modules.timer]`；只接受小写 `wheel` / `rbtree`。Master 创建私有服务，仅监督 Pending 代 startup、活跃代补生 worker startup、非零 drain 超时、终止后的强制退出超时及 restart backoff。每个 Worker 在启动后按配置快照创建全新服务，仅处理本进程业务定时器；新旧代、不同 worker 与 Master 互不驱动对方队列。**TimerId、节点、回调与 action inbox 不通过 IPC 或共享内存传递**；配置快照只传后端选择，进程管理仍用既有控制 IPC / 信号。切换后端必须完整重启 Master；不同 backend 的 reload 明确拒绝且保留活跃代，不迁移 live timers。同 backend 正常 reload。完整职责与测试方法见[定时器运行时设计](<docs/timer-runtime.md>)。

```rust
use aeg_maia::module::WorkerContext;
use aeg_maia::timer::{TimerError, TimerId};
use std::time::Duration;

// 在模块start/连接回调/tick中调用，模块状态保存ID供quiesce/stop取消。
fn arm(ctx: &WorkerContext) -> Result<TimerId, TimerError> {
    let logger = ctx.logger.clone();
    ctx.timers.schedule_once(Duration::from_millis(250), move |id| {
        let _ = logger.info("my_module", format!("timer fired: {id:?}"));
    })
}
// ctx.timers.reset(id, Duration::from_secs(1))?; // 保留ID，重置截止时间
// ctx.timers.cancel(id);                         // 取消并释放捕获对象
```

| 接口 | 语义 |
| --- | --- |
| `new()` / `default()` / `with_backend(TimerBackend)` / `backend()` | 创建 Wheel 默认或指定后端的私有服务，查询其固定选择；无运行中切换接口 |
| `schedule_once(delay, callback)` / `schedule_at(Instant, callback)` | 单次；截止时间向上取整，零延迟也不在注册时内联调用，已过去且达到量化tick的任务立即可执行 |
| `schedule_interval(interval, callback)` | 首次在一个周期后执行；固定频率、ID不变；零周期报错 |
| `cancel(id) -> bool` | 取消尚未选中执行的回调；已选中的可能仍执行 |
| `reset(id, delay)` / `reset_at(id, Instant)` | 保留回调/ID；周期定时器以新截止时间重启相位，周期不变；非法时间不破坏原任务 |
| `contains(id)` / `len()` / `is_empty()` | 查询尚待执行的任务；已触发的单次ID失效，不复用，其他服务的ID无效 |
| `dispatch(max_callbacks)` | 兼容入口，采用默认维护/耗时预算，返回实际回调数；传0不做工作 |
| `dispatch_with_budget(DispatchBudget)` | 独立设置维护节点数、回调数及软耗时，返回`DispatchStats`计数/积压/忙状态/耗时 |
| `next_timeout(max_wait)` | 返回poll等待时间；到期维护/回调积压时返回0；`ctx.timers`已由core驱动，模块不得自行派发 |
| `shutdown()` | 永久关闭全部clone，丢弃待执行任务并拒绝新增/重置；幂等，不等待已选中回调 |

- **共同精度与 intrusive 存储**：两种后端统一按单调时钟将绝对截止时间向上量化到 1ms，不提前触发；亚毫秒周期向上取整至 1ms，超出 u64 毫秒或 `Instant` 可表示范围返回 `OutOfRange`。`TimerEvent` 直接内嵌 wheel 双链 / RB 链接，`entries` 保存同一事件；链接以稳定 u64 ID 索引，不是裸指针，没有另外 Box 分配的树包装节点。reset 复用同一节点，cancel 无墓碑残留。业务对象仍保存 `TimerId` 负责取消与生命周期，不暴露内部链接供业务修改。
- **算法取舍**：Wheel 是 8 层 × 256 槽、底层 1ms 的时间轮；HashMap 索引配合 intrusive 桶链使插入 / 取消 / 重置为期望 O(1)。位图按占用桶跳跃，不逐毫秒扫描空时间；粗层边界可能产生级联工作。RbTree 是带旋转、颜色与黑高约束的真实红黑树，键为 `(deadline_tick, stable_id)`，缓存最小节点；注册 / 取消 / 重置为 O(log N) 树操作（ID 查找期望 O(1)），最早截止查询 O(1)，没有级联。它不是旧基准里的 Box LLRB，也不是 BTreeMap。复杂度不能代替实际负载与内存测量。
- **双预算与续跑**：Worker core 先处理控制/连接，再以每轮最多 **256 个节点维护单位 + 64 次回调**、**1ms 软总耗时**推进服务，随后运行模块 tick。Wheel 每次降层或到期入 READY 计 1 次维护，同一节点可多次计数；RB 每个 due 节点摘树并入 READY 计 1 次维护，其 O(log N) 删除 / 修复是这个单位内部的工作，不按每次旋转计数。因此二者维护数不能直接当 CPU 加速比。未完成节点保留链接 / 索引，可在轮间取消 / 重置；Wheel 游标不越过未完成维护。两种后端都用已观察时间截点合并周期，避免滞后处理造成追赶。维护与回调预算独立，允许任一计数为 0；`max_duration = Duration::ZERO` 不执行维护 / 回调。
- **派发与延迟**：到期维护、回调或模块可立即继续的工作使下一次 poll 零等待，让业务tick与定时器分轮推进。正常等待保留既有10ms上限，并向上取整到毫秒。软耗时在每次迁移/回调前检查，无法抢占正在执行的回调、析构、锁等待或OS调度；既不保证整次派发硬性小于1ms，也不保证HTTP尾延迟。预算降低连续占用，但会增加定时器过载时的触发延迟和总处理轮数。
- **周期和重入**：自动错过的多个周期合并为一次，下一次排到本轮时间截点之后，避免追赶风暴。下次任务在回调前安装，因此回调可用自身ID取消/重置。显式reset到已到期时间或新增立即任务可在本轮再次执行，但总数仍受budget限制。同截止时间顺序不保证。
- **并发与异常**：可clone到模块线程注册/取消，但不会主动唤醒事件循环，跨线程新任务最多另受 Worker 正常10ms等待影响。回调在派发线程同步执行，不持队列锁；回调和捕获对象析构可重入注册/取消等接口。递归/并发dispatch返回0，不并发运行回调。panic向调用者传播，不毒化队列锁，周期的下次任务仍已安排。
- **生命周期**：QUIT期间继续派发以帮助在途业务排空，定时器本身不延长`is_drained`判定；模块应在quiesce停止周期性新工作，在stop取消自己的定时器。启动失败、运行失败及正常退出均在stop后shutdown；析构也有关闭兜底。丢弃ID不取消任务，丢弃一个service clone不关闭其他clone；回调捕获service强clone形成的引用环需cancel/shutdown解除。

Master 同样使用有界派发，但回调只投递本地 action inbox；dispatch 返回、队列锁与 inbox 锁释放后，主循环才执行启动或终止 worker 等生命周期动作。子进程事件核对完整 slot / generation / incarnation（及 pid）与 `TimerId`，Pending 事件核对 generation 与 `TimerId`，防止陈旧事件作用于新身份。Master 的 poll 等待为 `timers.next_timeout(20ms)`，即既有 20ms 上限与下一定时边界取较小值，并向上取整到毫秒；有到期积压则零等待，不再逐轮全表扫描 child / restart 超时。Pending 提交前仍保留 O(1) `startup_deadline` 硬边界核对，到期 timer 积压未完成时暂缓提交，避免预算使超时建代被误提交。`drain_timeout_ms = 0` 仍表示无限排空，正常优雅退役不建立自动 TERM / KILL 倒计时。

独立事件循环可以显式选择预算；worker业务只使用注册/取消等接口，不自行调用派发：

```rust
use aeg_maia::timer::{DispatchBudget, TimerBackend, TimerService};
use std::time::Duration;
let timers = TimerService::with_backend(TimerBackend::RbTree);
assert_eq!(timers.backend(), TimerBackend::RbTree);
let stats = timers.dispatch_with_budget(DispatchBudget {
    max_maintenance: 256,
    max_callbacks: 64,
    max_duration: Duration::from_millis(1),
});
// stats.maintenance / stats.callbacks / stats.has_pending / stats.busy / stats.elapsed
```

详见[定时器运行时](docs/timer-runtime.md)。旧版时间轮与 Box LLRB 的[维护预算](docs/timer-runtime.md#timer-queues)和[单热点续期](docs/timer-runtime.md#timer-hot-reset)实验单列，生产双后端实测见 [Linux 组件基准](docs/linux-performance.md#linux-components)。

## 核心 TLS 与 HTTP 内部 HTTPS 适配

TCP `Connection` 通过 rustls 支持 TLS 1.2 和 TLS 1.3，握手与密文收发由核心 reactor 驱动。启用 TLS 后，TCP 上的 HTTP/1 和 HTTP/2 分别使用 ALPN `http/1.1` 和 `h2`。HTTP/3 仅通过 UDP 上的 QUIC 使用 TLS 1.3 和 ALPN `h3`。三者共用 `[modules.http.tls]` 证书配置。含 HTTP 的构建都可以启用 TLS，无需额外模块。证书准备和握手细节见 [TLS 设计说明](<docs/tls.md>)。

核心提供有容量和 TTL 限制的 Session 缓存，HTTP 通过 `[modules.http.tls.session]` 配置，默认按 worker 和代隔离。HTTP 支持按精确 DNS 名选择 SNI 证书，未知或缺失 SNI 可分别配置 fallback 或 reject。`Request.tls` 与 `AccessLog.tls` 共享握手快照，包含 SNI、ALPN、版本、cipher 和恢复状态。

## HTTP 模块

HTTP 模块由独立的 `maia-module-http` 包提供，经所选模块清单的注册入口加入应用，默认无监听。[HTTP/1](<modules/http/src/v1/mod.rs>)、[HTTP/2](<modules/http/src/v2/mod.rs>) 和 [HTTP/3](<modules/http/src/v3/mod.rs>) 共用[配置](<modules/http/src/config.rs>)、[请求、响应和 Handler 接口](<modules/http/src/types.rs>)及[路由器](<modules/http/src/router.rs>)。`[modules.http]` 下的 `version` 或 [`versions`](#多协议共存与-alpn) 对全部监听生效。单版本模式默认 `"v1"` 接受 HTTP/1.0 和 HTTP/1.1，`"v2"` 仅接受 HTTP/2，`"v3"` 仅接受 HTTP/3。

三个协议使用同一套[九阶段请求引擎](docs/http-phase-engine.md)。可在 `[modules.http]` 下设置 `phase_modules`，通过 reload 增删已编入的子模块实例或改变排序。默认空列表保留原有处理路径。每个 worker 按本代快照冻结执行表，挂起中的请求由原表恢复。参见[尾延迟与上传吞吐](docs/http-phase-tail.md)和 [HTTP/3 竞争与换代复测](docs/http3-competition.md)。

[统一运行配置](<examples/maia.toml>) 同时适用于默认构建和仅包含 HTTP 的构建。默认在 `127.0.0.1:8080` 提供明文 HTTP 服务。同一文件中还提供了静态文件、反向代理、Echo、TLS、会话缓存和额外 SNI 证书的配置示例，取消相应注释后才会启用。以下命令用于单独构建、检查和运行 HTTP 服务。

```sh
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/http-only.toml --output-dir target/assembled/http-only --release
./target/assembled/http-only/target/release/aeg-maia check -c examples/maia.toml
./target/assembled/http-only/target/release/aeg-maia run -c examples/maia.toml
curl -i http://localhost:8080/health
```

最小配置如下。process.listen 只是独立 Echo 模块的兼容监听模板，core 不据此绑定端口；设为空也使这份配置可用于同时编入 Echo 的默认应用，避免额外启用 Echo 监听。未编入 Echo 时不要添加 `[modules.echo]` / `[modules.echo_secondary]`。

```toml
[process]
listen = []

[modules.http]
version = "v1"
listen = ["127.0.0.1:8080"]
allowed_hosts = ["localhost", "127.0.0.1", "api.example.com"]

[[modules.http.routes]]
path = "/health"
method = "GET"
status = 200
body = "ok\n"
headers = { "Content-Type" = "text/plain; charset=utf-8" }

[[modules.http.routes]]
path = "/json"
body = '{"ok":true}'
headers = { "Content-Type" = "application/json" }
```

### 多协议共存与 ALPN

同一个 HTTP 实例可以在每个监听地址上启用多个协议。将单版本的 `version` 换成 `versions`，两者互斥。列表至少包含一项，只能使用 `v1`、`v2`、`v3`，不能重复。省略两项时沿用 HTTP/1。

```toml
[modules.http]
listen = ["127.0.0.1:8443"]
versions = ["v1", "v2", "v3"]

[modules.http.tls]
certificate = "certs/localhost.pem"
private_key = "certs/localhost-key.pem"

[[modules.http.routes]]
path = "/health"
body = "ok\n"
headers = { "Alt-Svc" = 'h3=":8443"' }
```

| 传输 | 选择规则 |
| --- | --- |
| TCP，启用 TLS 和 v1、v2 | ALPN 优先选择 `h2`，其次是 `http/1.1`，与列表顺序无关。未发送 ALPN 的客户端使用 HTTP/1。客户端提供的协议都不匹配时握手失败。 |
| TCP，明文 v1、v2 | 根据连接起始字节识别完整 HTTP/2 前言，支持分片。前言不匹配时将已读字节交给 HTTP/1。连接选定协议后保持不变。 |
| UDP，启用 v3 | 在同一 IP 和端口号上单独监听 QUIC，要求 TLS 1.3 和 ALPN `h3`。只启用 v3 时只绑定 UDP。 |

Linux 上，协商和选定协议后的请求处理共用同一个连接槽位。若一次网络通知同时带来部分 HTTP/2 前言和对端写入结束信号，worker 会安排[下一轮读取](#http-资源限额与超时)，及时关闭连接并归还准入额度。

所有 TCP 监听共用 TLS 开关。仅启用 v2 的 HTTPS 仍要求协商出 `h2`。启用 v3 时须配置 `[modules.http.tls]`。TCP 与 QUIC 共用证书和准入限额，各有独立的 Session 缓存。客户端可通过示例中的 `Alt-Svc` 获知 HTTP/3 的对外端口，服务端不会自动添加该字段。验证时可按[证书与运行说明](docs/tls.md#装配与运行)依次使用 `--http1.1`、`--http2` 和 `--http3-only`。

### 虚拟主机与独立站点

[可运行的双站点配置](examples/http-sites.toml)在主文件中配置 `localhost`，用 `site_files = ["sites/api.toml"]` 引入[独立 API 站点](examples/sites/api.toml)。两个站点都提供 `/health`，分别返回 `main` 和 `api`。使用前面构建的程序启动明文示例。

```sh
bin=./target/assembled/http-only/target/release/aeg-maia
"$bin" check -c examples/http-sites.toml
"$bin" run -c examples/http-sites.toml
# 另开终端
curl -i --http1.1 http://localhost:8080/health
curl -i --http2-prior-knowledge -H 'Host: api.example.test' http://127.0.0.1:8080/health
```

**站点如何匹配**

1. 每个请求先通过全局 `allowed_hosts` 检查，未获允许返回 403。HTTP/1 使用有效 Host，HTTP/2 和 HTTP/3 使用已校验的 `:authority` 或 Host。
2. 每个 `[[modules.http.sites]]` 声明一组 `server_names`。优先匹配带显式端口的名称，再匹配不带端口的名称。域名忽略大小写和末尾的点，支持 IPv4 和带方括号的 IPv6。重复名称会导致配置检查失败。
3. 可用 `server_names = ["*"]` 指定默认站点，也可保留顶层 `[[modules.http.routes]]` 处理未匹配的主机。两种默认方式互斥。配置了站点且没有默认站点时，未知主机返回 421。命中站点后，找不到路径或方法只在该站点内返回 404 或 405。
4. 启用虚拟主机且客户端发送 SNI 时，SNI 和请求主机须在该请求端口上指向同一站点，允许同站别名。跨站请求返回 421。每个请求或流都会重新检查，上传在接收正文前检查。缺少 SNI 时沿用 `missing_sni` 策略。

**哪些设置属于站点**

- 内联站点使用 `[[modules.http.sites.routes]]`、`[modules.http.sites.upstreams.api]` 和可选的 `[modules.http.sites.tls]`。独立文件每份定义一个站点，从顶层 `server_names` 开始，直接写 `[[routes]]`、`[upstreams.api]` 和 `[tls]`。支持内联响应、静态目录、反向代理和路由缓存。
- 各站点分别编译路由、方法表和缓存。同名上游优先使用站点内的定义，未定义时可以引用全局组。站点内的独立上游按 `server_names` 中的首个名称区分跨代状态。仅更改域名大小写、尾点、等价的 IPv6 写法或端口前导零时，保留原有的健康状态和调度进度。更换首个名称或增删显式端口会切换到另一组状态。监听、协议、连接额度、缓冲预算、超时和日志策略全局共享。
- 站点证书用 `certificate` 和 `private_key` 配置，需要全局 TLS 默认证书。该站点所有名称都必须是精确 DNS 名，不能含端口、尾点、IP 或通配符，也不能重复声明在全局 TLS 的 `server_names` 或 `sni` 中。省略站点证书时沿用全局 SNI 规则，使用 `unknown_sni = "reject"` 时须将共用默认证书的域名列入全局 TLS 的 `server_names`。
- `site_files` 路径相对主配置文件所在目录解析，证书、静态目录等资源路径仍相对启动工作目录。主进程在检查、启动和重载时读取文件，按列表顺序追加到内联站点，worker 使用同一份展开后的快照。修改后执行 `reload`，文件缺失或校验失败时原配置继续生效。文件不支持嵌套引入。
- 最多 256 个站点，每站最多 256 个名称。站点独立证书和全局 `tls.sni` 合计最多 128 项，另有一份默认证书。全局和各站点合计最多 1024 条路由、1024 个上游组。外部站点文件总计最多 8 MiB，展开后的完整二进制控制帧仍受 256 KiB 限制。

### WebSocket 服务端

在任一 HTTP 实例中追加一条 GET 路由就能启用 [WebSocket](https://www.rfc-editor.org/rfc/rfc6455.html)。内置处理器逐条回显文本和二进制消息。启用 TLS 后，同一条路由使用 `wss://`。

```toml
[[modules.http.routes]]
path = "/ws"
websocket = true
```

同一份路由配置适用于三个版本。客户端按协商出的 HTTP 版本选择握手方式。

| HTTP 版本 | 客户端握手 | 成功响应 | 会话范围 |
| --- | --- | --- | --- |
| `"v1"` | HTTP/1.1 GET 和 `Upgrade: websocket` | 101 | 整条连接 |
| `"v2"` | HTTP/2 扩展 CONNECT（[RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html)） | 200 | 单条 HTTP/2 流 |
| `"v3"` | HTTP/3 扩展 CONNECT（[RFC 9220](https://www.rfc-editor.org/rfc/rfc9220.html)） | 200 | 单条 QUIC 双向流 |

顶层或任一站点配置了 WebSocket 路由时，HTTP/2 和 HTTP/3 服务端会在 SETTINGS 中发送 `SETTINGS_ENABLE_CONNECT_PROTOCOL = 1`。这项能力按连接通告。每次握手仍会先根据请求的主机名和 TLS SNI 选择站点，再匹配该站点的 GET 路由。客户端收到后可用 `:method = CONNECT`、`:protocol = websocket`、`:scheme`、`:authority` 和 `:path` 发起握手，省略 `Connection`、`Upgrade`、`Sec-WebSocket-Key` 和 `Content-Length`。成功响应不含 `Sec-WebSocket-Accept`。握手后双方用 DATA 传送 WebSocket 帧，同一连接上的其他流仍可处理普通 HTTP 请求。

启动后可在同源页面的浏览器控制台运行以下代码。连接建立后会收到一条“你好”，随后正常关闭。

```js
const ws = new WebSocket("/ws")
ws.onopen = () => ws.send("你好")
ws.onmessage = event => {
  console.log(event.data)
  ws.close(1000)
}
```

- 握手要求 `Sec-WebSocket-Version: 13` 且无 HTTP 请求正文。访问日志按握手记录一次，日志与业务回调保留实际方法 `GET` 或 `CONNECT`。版本不支持时返回 426 和 `Sec-WebSocket-Version: 13`。普通 GET 访问内置回显路由返回 400。代理路由需要显式开启升级。
- 握手沿用 `allowed_hosts`、路径规范化和 IP 限额。提供 `Origin` 时，协议、主机和有效端口必须与当前 HTTP 或 HTTPS 请求同源。无 `Origin` 的客户端也可以连接。需要用户身份的业务应在握手回调中单独鉴权。
- 支持分片消息、UTF-8 校验、客户端掩码、Ping/Pong 和双向关闭握手。每条收发消息受 `max_body_bytes` 限制，默认 64 KiB，分片按合并后的大小计算。接收帧和控制帧分别受 `max_frames_per_sec` 和 `max_control_frames_per_sec` 限制。连接及可信代理转发的客户端 IP 一直占用名额，跨轮缓冲计入 `max_buffer_bytes`。
- 升级后使用 `idle_timeout_ms`（默认 15 秒）。需要长期空闲连接时可调大该值，或让应用定期通信。分片和未收完的帧受 `body_timeout_ms` 和最低读速率约束，写帧沿用 HTTP 的写期限和速率限制。空闲超时或 worker 排空时尝试发送 1001。HTTP/1.1 本地会话等待关闭确认最多 5 秒，其他更短的期限仍生效。HTTP/2 和 HTTP/3 本地会话在此时发送关闭帧并结束该流。HTTP/3 重载交接 UDP 监听时，由原 worker 处理已建立会话的关闭握手，仍受排空期限约束。
- `websocket = true` 不能与缓存、静态目录或自定义响应混用。可与[反向代理](#websocket-反向代理)组合。目前不协商压缩扩展，不支持通用 CONNECT 隧道。

自定义业务可用 [`Router::with_handler_factory`](modules/http/src/router.rs) 为目标路由绑定实现了 [`Handler::websocket`](modules/http/src/types.rs) 的处理器。返回 `Err(Response::empty(403))` 可拒绝握手，返回 `Ok(Upgrade::new(session))` 则创建独立会话。可用 `with_protocol` 选择客户端提供的子协议。[Rust 示例及接口](modules/http/src/websocket.rs) 展示了按会话保存状态和响应消息的方式。需要主动推送时实现 `Session::poll_outbound`，队列为空时保存唤醒器并返回 `Action::None`。限制队列长度并通过 `buffered_bytes` 报告保留容量，所有回调都应快速返回。

### 启用 HTTP/2

将最小配置中的 `[modules.http]` 改为以下配置，保留普通 HTTP 路由。帧解析、HPACK 编解码和流控由 HTTP 模块自行实现。HTTP/2 支持 [WebSocket 扩展 CONNECT](#websocket-服务端)，暂不支持 `Upgrade: h2c`、通用 CONNECT 隧道和服务端推送。

```toml
[modules.http]
version = "v2"
listen = ["127.0.0.1:8080"]
allowed_hosts = ["localhost", "127.0.0.1"]
max_concurrent_streams = 128
```

使用 `curl -V` 确认功能列表包含 `HTTP2`。按下表选择一种接入方式，重新检查并运行配置，在另一终端请求 `/health`，应看到 `HTTP/2 200` 和正文 `ok`。

| 接入方式 | 配置 | 验证命令 |
| --- | --- | --- |
| 明文 prior knowledge | 不配置 `[modules.http.tls]`，客户端直接发送 HTTP/2 连接前言和 SETTINGS | `curl -i --http2-prior-knowledge http://localhost:8080/health` |
| HTTPS | 按[证书示例](<docs/tls.md#装配与运行>)启用 TLS 并改为监听 `8443`，ALPN 必须协商出 `h2` | `curl -i --http2 --cacert certs/localhost.pem https://localhost:8443/health` |

- 每条连接的 HPACK 请求解码表和响应编码表相互独立，容量各为 4096 字节。响应表按对端的 `SETTINGS_HEADER_TABLE_SIZE` 缩小，设为 0 时清空并停用，调高后可恢复，最多 4096 字节。响应只索引日期、内容类型、长度、缓存策略等可复用字段。`Cookie`、`Set-Cookie`、`Authorization` 和 `Proxy-Authorization` 标记为禁止索引，`X-Request-Id` 不入表。
- 每条 TCP 连接最多同时处理 `max_concurrent_streams` 个流，默认 128，取值 1 到 1024。超过并发上限或[跨代共享准入表](#http-容量规划)的流记录耗尽时，用 `REFUSED_STREAM` 拒绝新流。`keep_alive = false` 只接收一个请求，达到 `keep_alive_max_requests` 或进入排空时发送 `GOAWAY`，已接收的流继续处理。
- `max_header_bytes` 按解压后的字段名和值的字节数加每字段 32 字节累计，包含伪头。HTTP/2 明文配置下限为 166 字节，使用 TLS 时为 167 字节。普通字段最多 64 个，拆分的 Cookie 分别计数，从 `:authority` 补出的 Host 也占一个名额。`:scheme` 须与明文或 TLS 一致。缺少 `:authority` 时使用 `host`，两者并存时主机和有效端口须一致。处理器通过 `Request.version` 读取 `Version::Http2`，通过 `Request.host()` 读取选定的主机和端口。
- 请求字段名须使用小写，伪头必须先于普通字段。响应字段名自动转为小写。`check` 拒绝路由配置中的 `HTTP2-Settings` 以及首尾含空格或制表符的响应字段值。
- 请求和响应使用 DATA 传输正文，以 `END_STREAM` 标记结束。`max_body_bytes` 限制正文总字节数，流控同时约束连接和单个流。支持 `Expect: 100-continue`，尾部字段单独校验，不合并到请求头。流级协议错误通过 `RST_STREAM` 处理，连接级协议错误可触发 `GOAWAY`。仅重置且未生成最终响应的流不写访问日志。

HTTP/2 的接收窗口按连接和流分别计量。握手时，从这条连接的可用缓冲额度中扣除最低配置预算，再取余量的一半作为连接窗口目标，最多 512 KiB。目标达到 128 KiB 时，单流窗口取目标的一半，最多 128 KiB。否则两者都沿用 65,535 字节。服务器先发送流窗口设置，再用 `WINDOW_UPDATE` 增加连接额度。窗口包含 DATA 填充，不预分配内存。实际排队的数据仍受共享预算限制。单流用尽自己的窗口后，其他流仍可使用剩余的连接额度。详见 [HTTP/1 与 HTTP/2 性能实测](docs/http-measurements.md)中的[流控与选路](docs/http-measurements.md#http-optimization)、[内存复制与文件传输](docs/http-measurements.md#http-copy-sendfile)。

#### HTTP/2 入站速率限制

以下字段配置在 `[modules.http]`，取值为 1 到 4294967295 的整数，不能用 0 关闭。每条连接独立计数，初始可用一秒额度，后续按时间连续恢复，最多积累一秒额度。同一帧可消耗多项额度。任一项超限时，服务端发送带 `ENHANCE_YOUR_CALM` 的 `GOAWAY` 并关闭连接。

| 字段 | 默认值 | 计量方式 |
| --- | ---: | --- |
| `max_frames_per_sec` | 262144 | 每个入站帧计 1 次，包含 DATA 和未知类型 |
| `max_control_frames_per_sec` | 16384 | PING、PRIORITY、GOAWAY、CONTINUATION、未知类型、无正文的 DATA 和增量小于 4096 的 WINDOW_UPDATE 各计 1 次。SETTINGS 每项计 1 次，每帧至少计 1 次 |
| `max_streams_per_sec` | 16384 | 每个 HEADERS 计 1 次，包括被拒绝的流和尾部字段块 |
| `max_resets_per_sec` | 1024 | 每个客户端发来的 RST_STREAM 计 1 次 |
| `max_hpack_bytes_per_sec` | 16777216 | HEADERS 和 CONTINUATION 中的压缩头部块字节数，扣除填充和优先级信息 |

### 启用 HTTP/3

1. 按[证书与运行说明](docs/tls.md#装配与运行)准备证书和私钥。在 [examples/maia.toml](examples/maia.toml) 中取消 `BEGIN OPTIONAL TLS` 与 `END OPTIONAL TLS` 之间的注释。
2. 在已有的 `[modules.http]` 中改为 `version = "v3"` 和 `listen = ["127.0.0.1:8443"]`，保留 `chunked_response = false`。缺少 TLS 配置或启用 chunked 响应都会导致检查失败。
3. 使用上面的 HTTP 构建执行 `check` 和 `run`。该实例只监听 UDP，远程部署时须放行对应的 UDP 端口。在另一终端用支持 HTTP/3 的 curl 验证。`--http3-only` 禁止回退到 TCP，成功时可见 `HTTP/3 200` 和正文 `ok`。

```sh
curl -i --http3-only --resolve localhost:8443:127.0.0.1 --cacert certs/localhost.pem https://localhost:8443/health
```

核心的 [`aeg_maia::net::quic::Server`](src/net/quic/mod.rs) 实现 QUIC v1，负责 UDP 收发、连接建立、丢包恢复和[流调度](src/net/quic/flows.rs)。服务端握手和密码运算复用现有 rustls 与 ring。出站 WebSocket 使用[独立的 QUIC 客户端](src/net/quic/client.rs)，由核心的 `quic-client` 特性引入 `quinn-proto`。

[HTTP/3 模块](modules/http/src/v3/mod.rs) 调用 `Server` 并实现 `Application` 接口，负责 ALPN `h3` 配置、请求配额、路由、[HTTP/3 帧与控制流](modules/http/src/v3/frame.rs)和 [QPACK](modules/http/src/v3/qpack.rs)。每个请求独占一条双向流，`Request.version` 为 `Version::Http3`。HTTP/3 沿用现有路由、静态文件、流式处理器、反向代理、请求 ID 和访问日志。普通代理请求使用 HTTP/1.1 访问上游。[WebSocket 反向代理](#websocket-反向代理)可独立选择上游协议。

- QPACK 支持静态表、动态表、字面量和 Huffman 解码。每条连接通过 SETTINGS 声明请求动态表容量上限 4096 字节。`[modules.http]` 下的 `http3_qpack_blocked_streams` 默认为 0，客户端只能引用已确认的动态表项。这样可避免插入指令迟迟未到时后续请求一直等待，代价是确认前可能多发送一些字面量。设为 1–16 可允许相应数量的流在原有超时内等待插入，16 为旧行为。响应压缩仍遵循客户端的设置。详见[QPACK 与连接复用复测](docs/http3-performance.md#http-followup)。
- 响应动态表容量由对端 SETTINGS 决定，上限为 4096 字节，索引字段策略与 HTTP/2 相同。未收到非零容量时只使用静态表和字面量。若对端不允许阻塞，只引用已确认的表项。每条连接最多跟踪 128 个待确认的响应字段块。达到上限或内存、流控额度不足时，可回退到静态表和字面量。响应依赖的编码器指令先于响应头排队，同一轮处理请求产生的解码确认和取消指令合并发送。
- 要求 `:scheme` 为 `https`，`:authority` 和 `Host` 至少提供一个，同时提供时必须相同。请求头和尾部分别受 `max_header_bytes` 限制，按解压后的字段名与值加每项 32 字节计算，包含伪头。配置下限为 167 字节，默认值为 16384 字节。
- 地址未验证的 QUIC 握手最多占用 `ceil(max_connections / 2)` 个名额。此上限跨 worker 和代共享，连接总数及直连 IP 限制仍生效。收到并验证 Handshake 包后归还握手名额，连接名额保留至关闭。握手子配额满时丢弃新连接的 Initial，客户端需稍后重试。
- 传输空闲计时器在成功接收数据包后以及此后第一次成功发出需要确认的数据包时重置。结合对端的非零上限后，空闲期限至少为当前基础探测超时（PTO）的三倍。握手、请求、写入和排空期限分别生效。长连接在握手确认、当前密钥阶段的发送已获确认后，可在接近加密包数上限时主动换钥。
- 支持 `100 Continue`。DATA 帧的正文分段交付，受 `max_body_bytes` 限制，有 `Content-Length` 时须与实际长度一致。尾部字段仅校验。请求超时可返回 408，响应写入超时重置该流，帧序列或 QPACK 解码错误可关闭整条连接。
- 每条 QUIC 连接最多同时接收 `max_concurrent_streams` 条双向请求流（默认 128，取值 1 到 1024），另允许 8 条单向流。[跨代共享准入表](#http-容量规划)的流记录耗尽时，用 `H3_REQUEST_REJECTED` 拒绝新请求，其他流继续处理。`keep_alive = false` 只接纳一个请求。`keep_alive_max_requests` 默认 0，不限制每条连接的请求总数。设置正数后达到上限会发送 GOAWAY。
- `max_connections` 和 `max_buffer_bytes` 由同一 master 下的所有 worker 和代共享。缓冲预算包含 HTTP 数据、QPACK 动态表和待确认引用、阻塞的字段块、QUIC 重组与待确认帧、握手数据和首条 ClientHello。自定义处理器返回的 `Reply::Buffered` 正文在读完或取消前按流计入预算。若正文与必要的发送缓冲合计超限，该流可返回 503。配置中的固定响应由路由共享，只计各流实际发送时持有的缓冲。超过连接数或直连 IP 限额时丢弃新连接的 Initial 包。头部和正文期限按流计算，`body_timeout_ms` 包含读头时间。最低读写速率分别按接收的正文和生成的响应正文计。
- 接收数据、调度通知和流级期限按流唤醒，休眠的上游读取器无需随其他流一起轮询。其余可写流轮流使用连接的发送额度，单次最多排入 8 KiB 流数据。发送窗口随拥塞控制调整，同时受对端流量控制和共享缓冲预算限制。
- 仅支持固定网络路径，接收的 UDP 载荷最多 1472 字节。支持 [WebSocket 扩展 CONNECT](#websocket-服务端)。不支持连接迁移、NAT 端口变化、0-RTT、服务端推送或通用 CONNECT 隧道。
- 正常退出或重载时，旧代停止接纳新连接和新请求，向已握手的连接发送 GOAWAY。已接纳的流继续使用原连接，旧 worker 负责处理正文、响应、重传和确认。同址换代时新接收方根据服务端 CID 将旧流的数据报转交原 worker。无接替者的旧 QUIC 地址保留接收权直至排空或再次交接。新请求应在新连接上发送。详见[换代边界与实测](docs/http-phase-engine.md#http3-旧流如何完成)。

QUIC 在接管 UDP 监听套接字时，尝试为每个监听套接字申请 2 MiB 接收缓冲，保留已有的较大缓冲，实际值受内核限制。该内核队列不计入 HTTP 共享缓冲预算。每个持有监听器的 QUIC 服务端复用一组收包缓冲，Linux 为 16 个槽，其他平台为 1 个槽。每槽存放 1473 字节和地址等元数据，最后一个字节用来识别超长包。Linux 在有积压时使用 `recvmmsg`，内核不支持或过滤该调用时回退到单包读取。

每轮先收最多 8 个包。此时若只有一条连接就绪，先处理该连接的输入和 ACK，否则本轮可继续接收到 64 个包。每条连接每轮最多发 16 个包。本轮发出的应用层数据报累计达到 8 KiB 时，检查一次发送队首。若下一个待发送帧来自已排入 FIN 且总长度不超过 8 KiB 的请求流，连接提前让出本轮并重新排队。队首是重传帧、控制帧或大响应尾部时仍沿用原发包上限。

请求已收完、响应正文已在内存中且流控、调度和缓冲额度都足够时，跨多个包的同步响应可一次排入头部与正文。STREAM 帧可各多带最多 64 字节以分摊短尾，单流每轮仍最多排入 8 KiB。该路径不提前读取异步正文，也不需要开启下方的小响应选项。详见[HTTP/3 P99.9 排查与分段实测](docs/http3-performance.md#http3-p999-investigation)。

QUIC 请求流的接收窗口从 64 KiB 起步，连接从 512 KiB 起步。接收方持续快速消费、测到往返时延且有足够共享预算时，窗口可逐步增至单流 1 MiB、连接 2 MiB。控制流保持原窗口。额度按需发放，不预分配这些字节。已公布的额度无法收回，预算骤减时仍可能因实际缓存超限而关闭连接。发送端仅在链路繁忙、有 RTT 样本时提高原 256 KiB 的拥塞窗口上限，最高 2 MiB，丢包仍触发退避。每个包号空间有 4096 个已跟踪的在途包时暂停普通数据发送，超时探测可以临时超过此门限。详见[文件传输与窗口复测](docs/http3-performance.md#h3-window)。

`[modules.http]` 下的 `http3_coalesce_small_responses` 默认 `false`。开启后，若有待发送的双向流额度更新，且流控、发送与内存额度允许，同步响应的头部、定长正文及分帧开销合计不超过 1 KiB 时可在同一轮入队。这类小响应在没有待发额度时仍分轮发送，不等待定时器。无论开关是否启用，正常完成的双向流都会合并发送 `MAX_STREAMS`。从第一条流释放额度起，目标间隔为 1 ms，剩余额度降至一半或更低时立即入队。详见[短响应回环复测](docs/http3-performance.md#h3-small)和[高并发、RTT 与丢包测试](docs/http3-performance.md#http-concurrency)。建议用目标客户端测量尾延迟后再开启。大文件窗口调整独立生效。

#### HTTP/3 入站速率限制

每条连接独立计费，使用与 HTTP/2 相同的连续补充方式和一秒突发容量。达到任一上限后再次超额会触发 `H3_EXCESSIVE_LOAD`。已有配置中前四个选项现在也对 v3 生效。设置过低时，正常建连所需的控制流也可能被拒绝。

| 字段 | 默认值 | 计量方式 |
| --- | ---: | --- |
| `max_frames_per_sec` | 262144 | 每个 HTTP/3 帧计一次，包含跳过的未知帧。跨多个片段的帧只计一次 |
| `max_control_frames_per_sec` | 16384 | 控制帧、未知帧、空 DATA 和 QPACK 指令。SETTINGS 按项目数计，至少一次 |
| `max_streams_per_sec` | 16384 | 新观察到的客户端双向流与单向流，包含首次即复位或被拒绝的流 |
| `max_resets_per_sec` | 1024 | 收到的 RESET_STREAM 与 STOP_SENDING |
| `max_qpack_bytes_per_sec` | 16777216 | HEADERS 的压缩字段块与 QPACK 指令字节数。HTTP/2 仍用 `max_hpack_bytes_per_sec` |

### 路由与运行限制

在现有路由后可以继续添加前缀和正则路由。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/users/"
body = "matched users\n" # 静态文本，不会插入路径内容

[[modules.http.routes]]
match_type = "prefix"
path = "/assets/"
body = "matched assets\n" # 匹配 /assets/ 前缀的请求都返回这段文本

[[modules.http.routes]]
match_type = "regex"
path = '/items/[0-9]+' # 自动全路径匹配；无需手写锚点
body = "matched a numeric item\n"
```

- `listen` 使用数字 IP 和端口。master 创建监听。worker 通过 `Connection` 处理 HTTP/1 和 HTTP/2，通过核心 QUIC 服务端处理 HTTP/3 的传输。HTTP 连接状态、缓冲和请求 ID 均为 worker 私有。
- Linux 多 worker 同时启用 HTTP/2 和 HTTP/3 时，单个 worker 每轮对每个监听地址最多接收 2 条新 TCP 连接，减少一批长连接集中在同一个 worker 的机会。若 HTTP 监听地址数少于 worker 数，已有 QUIC 连接的 worker 每轮最多接收 1 条。启用 HTTP/1 反代接入均衡的实例沿用原有策略。接入时尚未协商 ALPN，因此混合监听上的 HTTP/1.1 新连接也受影响。已建立的连接仍沿用原来的每轮处理预算。
- `[modules.http]` 下的 `tcp_nodelay` 默认 `true`，只对 HTTP/1 和 HTTP/2 有效。HTTP 在接纳连接后、TLS 握手前设置 `TCP_NODELAY`，减少流水线小响应等待 TCP 确认的延迟。设为 `false` 可重新启用 Nagle 算法。该选项覆盖本 HTTP 实例的明文和 HTTPS 连接，其他模块的 TCP 默认值保持不变。
- `allowed_hosts` 默认 `["*"]`。域名大小写不敏感，支持 IPv4、括号 IPv6 及可选端口。未配置端口时允许请求使用任意端口，配置端口后要求精确匹配。不做 DNS、IDNA 或子域通配。生产部署应显式限制域名。
- 三个版本允许的请求方法最长为 32 字节，超长方法返回 501。完成请求头解析和客户端限额检查后，HTTP 在读取后续正文或解码 chunk 前检查 Host 白名单和路径。Host 不在白名单时返回 403，已通过协议解析的请求若 Host 或路径非法则返回 400。HTTP/1 请求声明了非零 `Content-Length` 或使用 chunked 时，提前拒绝的响应携带 `Connection: close`，并丢弃剩余输入。HTTP/1 的无正文请求仍遵循 keep-alive 配置。HTTP/2 和 HTTP/3 只结束被拒绝的流。
- `RouteConfig.match_type` 只接受 `exact`（默认）、`prefix`、`regex`，旧值 `pattern` 明确拒绝。`exact` 对 `path` 按字面完整匹配；`prefix` 对规范化路径执行字面的 `starts_with`，不按路径段匹配：`/api` 包含 `/api/v1` 和 `/apix`，`/api/` 仅包含其自身及子路径，不含 `/api`。在 `exact` / `prefix` 中，`:name`、`{name}`、`*`、`**` 均为普通字符，没有参数或通配模式语义。每条 `path` 或正则表达式最多 4096 字节，默认区分大小写。
- 三种路由都使用去掉 query 后的规范化路径。合并连续斜杠，解码百分号转义的字母、数字和 `-._~`，其余合法转义的十六进制字母统一大写。例如 `/%61dmin` 和 `//admin` 都按 `/admin` 路由，保留有意义的末尾斜杠。独立的 `.` 或 `..` 路径段（含编码形式）、反斜杠、残缺或非法转义、百分号编码的控制字符以及 `%2F`、`%5C`、`%3F`、`%23`、`%25` 返回 400。exact 和 prefix 配置必须使用规范形式，否则 check 和 reload 会拒绝配置。正则表达式直接匹配规范化结果。
- `regex` 使用 Rust `regex` 语法，自动全路径匹配（不是子串搜索）；表达式须为非空 ASCII 文本，不能含原始空白或控制字符，可使用 `[0-9]+`、`(?i)` 等语法。不支持前后向断言或反向引用，使用无回溯引擎，单条编译大小上限 256KiB、嵌套深度上限 64。前缀路由预先建立有序区间索引。正则组达到 8 个时尝试合并为上限 1 MiB 的 `RegexSet`，合并失败时按原顺序逐条匹配。
- 路由器先选路径组，再按方法选择处理器。同一 `(match_type, path)` 的各个方法属于同一组。匹配优先级为 `exact > prefix > regex`。多个前缀匹配时选择**最长前缀**。多个正则匹配时，按各组在配置中首次出现的顺序选择第一组。
- 没有匹配的路径组时返回 404。选中的组不支持请求方法时返回 405 和 `Allow`。**每次请求只使用选定的处理器**，即使它返回 404，也不会继续尝试其他路由或目录。
- `method` 默认 GET，最多 32 个 ASCII token 字符，同组最多 32 种显式方法。HEAD 优先使用显式 HEAD 路由，否则使用 GET 处理器。HEAD 只发送响应头，使用 Content-Length 时保留表示长度。
- 内联响应处理器按原样发送 `body` 中的 UTF-8 文本，支持 JSON 字符串和自定义 Content-Type，不插入路径、正则捕获组或变量。要从磁盘读取文件，可在路由上配置 [`static_root`](#静态文件服务)。[反向代理](#反向代理)支持单个地址、路由内的节点列表和多条路由共用的命名上游组。
- 内联响应通过 `Arc<[u8]>` 共享正文。HEAD 只读取表示长度，GET 编码时将正文写入输出缓冲。HTTP/1 的 Content-Length 和 chunked 两种编码都预先计算完整长度并一次分配，预算仍按实际容量扣减。自定义 `Handler` 构造 `Response` 时可用 `body: bytes.into()` 将 `Vec<u8>` 转为共享正文。

### HTTP/1 传输与限制

- 支持HTTP/1.0、HTTP/1.1、Content-Length请求体、keep-alive、TCP分片到达的请求和流水请求。HTTP/1.1 还支持唯一的 `Transfer-Encoding: chunked` 请求编码：解析十六进制 chunk 大小、合法 chunk extensions 和安全 trailers；trailers 仅验证，不合并到请求 headers。chunk 大小行、extensions、trailers 等编码元数据均有界；`max_body_bytes` 限制**解码后的请求体字节数**，不能用编码元数据或超多小块绕过资源限制。
- 拒绝重复 Host 或 Content-Length、TE 与 CL 并存、obs-fold、非法头部以及超限的头部或正文。HTTP/1.0 携带 Transfer-Encoding 返回 400，未知 Transfer-Encoding 返回 501。
- HTTP/1.1 的 `Expect: 100-continue` 忽略大小写。请求通过帧边界、客户端限额、Host、路径和业务预检后，如果还需要读取正文，先发送一次 `100 Continue`。正文已完整到达、无正文或 HTTP/1.0 请求跳过中间响应。未知期望返回 417。中间响应不增加请求计数，不单独写访问日志，也不重置上传期限。
- HTTP/1 请求行前允许完整 CRLF 空行，仍计入头部字节限制。HTTP(S) absolute-form 使用目标 URI 的主机和端口执行白名单检查、路由和日志记录，HTTP/1.1 仍要求一个合法的 Host 头。`Request.uri` 保留路径和查询，空路径补为 `/`。仅 `OPTIONS` 可使用 `*` 目标，内置路由器返回 204，并在方法集合不超过 8 KiB 时附上 `Allow`。
- 全局 HTTP 配置（`[modules.http]`，不是路由字段）：`keep_alive` 默认 `true`；设为 `false` 时响应后关闭连接。`keep_alive_timeout_ms` 是可省略的毫秒值，范围 `1..=86400000`，省略时回退到 `idle_timeout_ms`；**仅用于响应完整发送后、空闲等待下一请求的阶段**，不替代请求处理期间无 I/O 的 `idle_timeout_ms`。`keep_alive_max_requests` 默认 `0`（无限），最大 `1000000`；达到上限时 HTTP/1 在响应中发送 `Connection: close`，不再处理该连接剩余的 pipeline 请求。
- `chunked_response` 默认 `false`。设为 `true` 时 HTTP/1.1 普通响应以每块最多8KiB编码已有静态 body，使用 `Transfer-Encoding: chunked` 而不发送 Content-Length；HTTP/1.0 回退 Content-Length。HEAD 不发送任何数据块，也不发送零长度终止块；204/304 不使用 chunked，205 使用 `Content-Length: 0`；错误响应仍可使用 Content-Length。HTTP/2 和 HTTP/3 使用 DATA 帧。启用 HTTP/3 且未启用 HTTP/1 时要求该选项为 `false`。两者均禁用 `Transfer-Encoding` 和 `Connection`。

### HTTP 资源限额与超时

- **同一 master 下的所有 HTTP 监听和 worker 共用 TCP 与 QUIC 连接总数、IP 配额和缓冲预算**，包括补拉进程和正在排空的旧代。默认 `max_connections = 1024`，配置 4 个 worker 也只接纳 1024 条连接。任何 worker 都可使用空闲名额。曾按 worker 数拆分限额的部署，请按整个实例的目标配置总连接数、单 IP 限额和缓冲预算。
- reload 可调整上述限额和 worker 数量。新 worker 按新配置检查所有代的实际占用，旧 worker 按原配置完成在途请求。下调限额本身不会强制断开在途连接。HTTP/3 的在途连接也继续计费。比如旧代还占用 80 条连接时将上限调到 64，新代要等总数降到 63 才能再接纳一条。提高 `max_connections` 或 `max_concurrent_streams` 前请核对[共享区容量](#http-容量规划)。
- `max_header_bytes` 默认 16384，最多 64 个普通头字段。`max_body_bytes` 默认 65536，`idle_timeout_ms` 默认 15000。单条配置路由的内联正文最多 64 KiB；自定义响应头最多59项/15872字节，为系统头预留5项/512字节，最终响应头总计最多64项/16KiB；配置总大小仍受二进制控制快照256KiB上限约束。系统按协议生成正文长度、传输编码、连接控制和请求 ID 字段，配置不得覆写帧边界或逐跳头。
- `max_connections_per_ip` 默认 64，设为 0 关闭默认单 IP 限制。接收连接时超出总数或直连 IP 限制，只有单独启用明文 HTTP/1 的监听才尝试一次非阻塞 503 后关闭。明文混合监听、明文 HTTP/2 和尚未完成 TLS 握手的 TCP 连接直接关闭，HTTP/3 丢弃新连接的 Initial 包。同一 master 下每秒最多写一条 HTTP 接入拒绝告警，后续拒绝计数合并到下一条告警。QUIC 按批累计本地连接上限与共享准入拒绝的尝试次数，重试会重复计数。可信反向代理和共享 NAT 出口的配置见下文。
- `max_buffer_bytes` 默认 67108864（64 MiB），限制同一 master 下所有 worker 跨轮保留的 HTTP 输入、解析和输出缓冲总容量。[HTTP/3](#启用-http3) 的 QUIC 缓冲和首条 ClientHello 也计入该预算。若旧代占用已超过新预算，新代可用额度为 0。预算不覆盖[路由响应缓存](#路由响应缓存)、内核套接字、QUIC 服务端固定收包槽、TLS 库的内部状态、日志、业务对象和单轮临时分配，进程 RSS 可能更高。
- 当 `max_buffer_bytes / max_connections` 至少为 32 KiB 时，允许按以下规则预扣或复用额度。预扣会占用真实共享额度，用量清零或连接关闭时归还。较小预算下按实际容量记账。
  - HTTP/1 可复用已登记的不超过 512 B 的额度。混合 TCP 监听在选定 HTTP/1 后才启用复用。从超过复用上限的占用缩小时按实际用量归还。
  - 仅启用明文 HTTP/1 且任一路由配置了静态文件服务时，接入时可在同一把锁内为每个连接登记 2 KiB 可复用额度，前提是计费后仍有至少一半预算可用。默认路由和各虚拟主机的连接都适用，单代配置下这部分预留最多占总预算的 1/16。
  - HTTP/2 在分配流槽时可预扣 512 B，QUIC 连接在缓冲增长时可额外预扣 4 KiB。两者都要求预扣后至少留出 8 KiB 的共享写入空间。
  - HTTP/2 短请求可复用首次预扣。增额成功或缩容时无法确认共享余量至少为 8 KiB，就恢复按实际用量记账。QUIC 缩容时若检测到共享余量不足 8 KiB，按实际用量归还。否则，连接内闲置额度超过 8 KiB 时只保留 4 KiB。
- HTTP/1 超预算时尽力返回 503 并关闭。内置 HTTP/1 反代分块响应的解码缓冲起始为 1 KiB 或与响应头一同读入的剩余字节数，取较大值。较长的元数据行先申请额度再扩容，最多 8 KiB。已经发出响应头后若额度不足则终止传输。
- Windows HTTP/1 反代可直接接管超过 4 KiB 的定长响应预读正文。较短的部分预读正文交给读取器消费，释放后即归还额度。HTTP、QUIC 连接表及轮询数组容量达到 64 且占用持续两秒不超过四分之一时，worker 会尝试缩容。进程将内存归还给系统的时机还取决于分配器。
- Linux 和 Windows 的 HTTP/1 定长上传在请求头解析完成、上游允许继续接收后，可以从接收块直接交给转发器。流水线请求仍由解析器处理。两端都是明文的内置反代在上一批写完后可将后续单批增至 24 KiB，受剩余正文长度、可用缓冲和每轮 32 KiB 读写总限额约束。首批、TLS 和分块编码仍按最多 8 KiB 读取。Windows 每个读线程复用 24 KiB 接收块，另可缓存一块已发完的 24 KiB 上传缓冲。短写时待发块仍归连接持有并计费。
- HTTP/2 每条连接固定预留 16 KiB，其中 8 KiB 用于 HPACK 收发两张动态表，8 KiB 用于可复用发送缓冲。输入缓冲、头部块分片、排队的 DATA 以及动态表和发送缓冲超出预留的部分按实际容量另计。自定义处理器的 `Reply::Buffered` 正文按每流保留的完整长度计入，内置路由共享的内联正文无需逐流重复计费。每流定长正文的读取空间按正文长度和 8 KiB 的较小值预留，未知长度按 8 KiB 预留。连接预留失败时关闭连接，单流缓冲不足时尽力向该流返回 503。
- HTTP/2 的 `check` 为一条连接、完整接收窗口、头部块、帧和小响应留出空间，要求 `max_buffer_bytes` 至少为 `107016 + max(max_header_bytes, 16384)` 字节。默认头部上限下最低为 123,400 字节。
- 每个请求从首字节开始计时。`header_timeout_ms` 默认 5000，`body_timeout_ms` 默认 30000，后者包含读头耗时。读写进展只刷新空闲计时，不推迟绝对期限。HTTP/1 和 HTTP/2 的头部和请求体分别经过 `min_read_grace_ms`（默认 2000）后检查平均速率。`min_read_bytes_per_sec` 默认 128，设为 0 仅停用速率检查。chunked 请求体只计实体字节。HTTP/3 只检查正文读取速率。HTTP/1 请求未收完就超时或速率过低时返回 408 并关闭。HTTP/2 每个流独立计时。流或连接的接收窗口耗尽时，暂停受影响流的正文最低读速率计时，窗口更新刷出或对端已使用新额度时恢复。与上游等待重叠的时间只扣除一次。空闲和绝对期限仍生效。上传超时可单独向该流返回 408，连接前言、帧或头部块接收超时会关闭连接。
- 每个响应从入队所在轮次开始计时，`write_timeout_ms`（默认 30000）涵盖错误响应和 TLS 刷写。经过 `min_write_grace_ms`（默认 2000）后，检查本次响应的平均发送速率。`min_write_bytes_per_sec` 默认 128，设为 0 只停用速率检查。两个时间配置均接受 1 到 86400000 毫秒。HTTP/3 按流检查生成的正文速率。HTTP/1 和 HTTP/2 按实际写入套接字的字节计数，HTTPS 包括 TLS 记录开销，接收数据和排队的明文不算发送进展。HTTP/2 还按流检查 DATA 发送进度，单流超时可重置该流。连接写入超时或速率过低时直接关闭连接。异步读取器在等待上游或磁盘数据时暂停最低写速率计时。客户端写阻塞、TLS 刷写和等待流控窗口期间已有数据可发送时仍检查写速率。详见[上游响应超时](#上游响应超时)。
- Linux worker 在同一个 epoll 上等待控制、监听、已连接 TCP 和后台唤醒事件。已连接 TCP 使用边沿触发（ET）。HTTP/1 和 HTTP/2 在 worker 私有的分页连接池内复用槽位，使用代数校验迟到事件。普通网络事件保持 epoll 返回顺序，直接交给 HTTP，不再进入就绪队列排序。同一批内的上下游事件命中同一连接时合并处理。每次等待的事件数上限由 `process.network_event_batch` 控制，默认 512。控制、监听和 UDP 保留各自的处理预算和触发方式。
- 定时器、异步完成、排空和预算耗尽后的续跑仍使用独立队列，每轮最多处理 64 项，达到 1 ms 后在两条连接之间让出。首项保证推进，单次回调耗时可能超过预算。自定义 TCP 模块应读写至 `WouldBlock`，提前让出时必须主动续跑。Windows 沿用原生等待机制。
- HTTP/1 和 HTTP/2 每条连接按 32 KiB 的 I/O 预算推进。文件线程上的原生发送单独按批次限制。每轮每连接 HTTP/1 最多处理 4 个请求。HTTP/2 最多解析 64 帧（其中 HEADERS 最多 4 帧），轮流推进最多 8 个就绪或超时的流。发送窗口恢复后，优先调度等待最久且有可用窗口的流。等待读写的明文连接只订阅所需事件，TLS 兴趣由核心维护。连接超时由 worker 定时器唤醒，支持 wheel 和 rbtree。预算耗尽或还有就绪连接时，下一轮网络轮询零等待，已缓冲的流水请求无需额外网络事件。
- QUIT 唤醒所有 HTTP 连接，关闭空闲 keep-alive，在途请求仍受原有期限约束。排空期间 HTTP/1 连接还受 `header_timeout_ms`、`body_timeout_ms`、`idle_timeout_ms` 三者最大值限制，HTTP/2 连接受 `body_timeout_ms` 和 `write_timeout_ms` 中较大值限制。HTTP/3 排空保护时间为头部和正文期限中的较大值，加上空闲、有效上游响应和写出期限。新确认的响应流数据会刷新此保护时间，各阶段自身期限不变。进程级 `drain_timeout_ms` 可更早终止排空，0 保留原有的无进程级期限语义。重载成功后新 worker 使用新路由，旧 TCP 请求和已接纳的 QUIC 请求流按旧快照排空。
- Windows 上刚写完响应的 HTTP/1 长连接在排空时会短暂等待客户端紧接着发来的请求。定时器在最后一次活动后 50 毫秒唤醒连接，仍受更早的超时限制。唤醒后再检查一次套接字，仍无数据就关闭。旧 worker 最多再处理一个请求，回复时声明 `Connection: close`。从未处理过请求的空闲连接立即关闭。
- HTTP/1 未完成请求缓存解析进度：头部只扫描新增数据及最多3字节的分隔符重叠，完整头部仅解码一次，避免细分片输入造成二次复杂度；没有新输入时不重新解析或复制请求头。CRLF / 头结束标记搜索及换行校验使用 `memchr` 的 SIMD 加速（支持的 CPU 自动选择、其他平台回退），不需要 nightly 或 `target-cpu=native`。已缓存的 pipeline 仍按每tick预算继续推进。已可靠识别为 HEAD 的请求即使被协议检查拒绝，错误响应也不发送 body。
- HTTP 各版本共用 token、URI 和字段值的字节校验。HTTP/2、HTTP/3 在一次扫描中校验普通字段名的合法字符和小写约束。x86_64 使用 SSSE3，AArch64 使用 NEON。长度从 8 字节起启用向量查表，所有加载均在切片内完成。更短的输入和不支持相应指令的 CPU 走标量路径。
  HPACK 和 QPACK 遇到以连续五位短码开头的 Huffman 字符串时，每组 5 字节可解出 8 个字符。其余内容由共享状态表每步读取 4 位，并校验结束符和填充。可用 `cargo bench --manifest-path modules/http/Cargo.toml --bench huffman` 测量解码耗时。
  HTTP/1 解析器的请求行空格、完整头部的 CRLF 分行及字段冒号也直接调用架构搜索后端：x86_64 使用 SSE2，较长输入在检测到 AVX2 后使用32字节扫描；AArch64 使用 NEON。结构解码仅在有界头部已通过 CRLF / UTF-8 校验后进行，不扫描正文或 pipeline 后继。
  解析微基准：`cargo bench --manifest-path modules/http/Cargo.toml --bench parser`，覆盖完整头部、长 URI、多头字段和1/64/1024字节分片；分类器标量/原生 SIMD 对照使用 `--bench byteclass`。这是纯解析耗时，不代表 TCP/HTTP 端到端吞吐。实现边界与本机前后对照见[解析性能说明](<docs/http-measurements.md#http-parser-performance>)。

### 访问日志与请求 ID

- `access_log` 默认 `true`。日志变量 `{path}` 始终只保留原始编码的路径。`{uri}` 和 `{request_url}` 默认也省略查询串，后者包含协议和请求 Host。仅当 `[modules.http]` 显式设置 `access_log_include_query = true` 时，这两个字段才包含查询串，可能将令牌等敏感信息写入所有 info 输出。三个字段各自最多 1024 字节，按 UTF-8 边界截断，URL 的协议和 Host 也计入上限。`{http_host}` 和 `{http_method}` 分别限为 512 和 32 字节，过长时末尾保留 `...` 标志。建议把状态码、请求 ID 和客户端来源放在可变长度字段之前。
- worker 启动时根据日志模板选择要保留的字段。模板引用其他模块定义的变量时，HTTP 会保留全部访问字段供自定义 getter 读取，仍按相同规则移除查询串和限制长度。独立调用 `AccessLog::from_request` 始终使用默认策略。业务处理器可以读取含查询串的 `Request.uri`。
- `Request.client_ip` 和 `AccessLog.client_ip` 为本次请求用于限额的 IP，对应日志变量 `client_ip` 和 `remote_addr`。`Request.peer_addr`、`AccessLog.peer_addr` 和日志变量 `peer_addr` 始终保留原始 TCP 或 QUIC 对端地址。`remote_port` 始终是对端端口，经过代理时无法从转发头推断客户端端口。请求头无法解析或未收齐时，客户端 IP 回退为对端 IP。`http_host` 是请求 Host。无 HTTP 上下文的生命周期日志为 `-`。日志在 HTTP 状态锁外渲染入队，不记录请求体。handled 表示已处理请求或已排队响应，不承诺客户端已收到完整响应。
- 请求头解析成功后，即使准入、上传校验或正文读取失败，访问日志仍按模板采集请求方法、Host 和 URI，查询串遵循同一脱敏规则。请求头尚未解析成功或缓冲预算不足以保留请求头时，只记录请求 ID、状态码和已知的连接信息。
- `request_id` 由系统时间戳、32 字节系统安全随机数和有界样本做 SHA-256，截取 128 位编码为 32 位小写十六进制。每次从前 1 KiB 随机选取最多 256 字节，HTTP/1 采样请求行和头部，HTTP/2 采样不含查询串的路径，HTTP/3 采样解析出的 URI，解析失败时样本可为空。请求体不参与。响应头和访问日志使用同一个 ID。随机源失败时，HTTP/1 关闭连接，HTTP/2 重置当前流，HTTP/3 拒绝请求，均不分派业务。请求 ID 用于关联日志，不能用作鉴权凭据。

### 自定义 Handler 和流式传输

默认注册入口在每个 worker 启动时调用 `Router::new(config)`。路由器通过 [`RouteHandlers`](<modules/http/src/handlers.rs>) 绑定内联响应处理器、[`StaticFileHandler`](<modules/http/src/static_files.rs>) 或 [`ReverseProxyHandler`](<modules/http/src/reverse_proxy.rs>)。同一 worker 内引用同一个[命名上游组](#命名上游组)的路由共用一个代理处理器。内置和自定义处理器都实现 [`Handler`](<modules/http/src/types.rs>)，沿用模块的 Host 白名单、路径校验、请求 ID、连接限额和超时策略。

HTTP/1.0、HTTP/1.1、HTTP/2 和 HTTP/3 都通过 [`HttpContext`](<modules/http/src/types.rs>) 向处理器传递请求。每个请求独享一个上下文，包含解析后的 `ctx.request`、服务端生成的 `ctx.request_id` 和上传期间选定的处理器。响应头 `X-Request-Id` 和访问日志使用同一个 ID。客户端传来的同名请求头只能通过 `ctx.header("x-request-id")` 等请求头接口读取。连接复用、帧解析、头压缩和流量控制由各协议实现管理。

**自定义处理器迁移**　将 `Handler` 的请求参数、`BodySink::finish` 和 `Router::select` 的调用参数从 `&Request` 改为 `&HttpContext`。原有的 `ctx.path()`、`ctx.version`、`ctx.body` 等只读访问可以继续使用。调用只处理 HTTP 消息的函数时可传入 `&ctx.request`。独立调用 `v1::parser::parse_request` 仍得到包含 `Request` 的 `ParsedRequest`，直接调用路由器时可以用 `HttpContext::new(parsed.request, request_id)` 构造上下文。

上传请求在 `prepare_upload` 和 `validate_head` 阶段已经可以读取请求 ID。完成准入和请求头校验后，`begin_body` 和后续回调可以读取对端地址、客户端 IP 和可选的 TLS 信息。`ExchangeContext` 仍由同一 worker 的请求共享。

自行装配应用时，一个应用只注册一个名为 `http` 的实例。可用 `HttpModule::with_handler(Arc::new(MyHandler))` 将整个 HTTP 实例交给可安全跨 fork 继承的处理器。需要在 worker 创建资源时，使用 `HttpModule::with_handler_factory`。工厂在每个 worker 启动时接收 `&WorkerContext` 和 `&HttpConfig`。

要替换个别路由，在模块工厂内调用一次 `config.route_handlers()`，让 `Router::with_handler_factory` 的闭包复用这个工厂。下面的注册函数让配置中的 `GET /health` 返回当前 worker 的运行秒数。其余路由交给 `handlers.build(route)`，包括引用命名上游组的路由。

```rust
use aeg_maia::module::Registry;
use maia_module_http::{Handler, HttpContext, HttpModule, MatchType, Response, RouteConfig, Router};
use std::{sync::Arc, time::Instant};

struct Health(Instant);

impl Handler for Health {
    fn handle(&self, _ctx: &HttpContext) -> Response {
        Response {
            status: 200,
            headers: vec![],
            body: format!("uptime={}s\n", self.0.elapsed().as_secs())
                .into_bytes()
                .into(),
        }
    }
}

pub fn register_http(registry: &mut Registry) -> Result<(), String> {
    let module = HttpModule::with_handler_factory(|_ctx, config| {
        let mut handlers = config.route_handlers();
        let bind = |route: &RouteConfig| -> Result<Arc<dyn Handler>, String> {
            if route.match_type == MatchType::Exact
                && route.path == "/health"
                && route.method == "GET"
            {
                return Ok(Arc::new(Health(Instant::now())));
            }
            handlers.build(route)
        };
        Ok(Arc::new(Router::with_handler_factory(config, bind)?))
    });
    registry.register(Arc::new(module))
}
```

已有的 `route.build_handler()` 仍可单独构建内联响应、静态文件、`proxy_pass` 和 `proxy_backends` 路由。遇到 `proxy_upstream` 时，它会因缺少组配置而报错。自定义工厂可用 `config.site_for_route(route)` 查看所属站点。站点代理和命名上游请将工厂收到的原始路由引用传给 `handlers.build(route)`，以便绑定站点的上游和健康状态。启用站点后，此方法会拒绝克隆、自行构造或来自另一份配置的代理路由，避免误用同名全局上游。如果自定义处理器包装了其他处理器，请转发 `Handler::on_worker_start`，让内部代理绑定 Host 策略和共享状态、注册探测，并让静态文件处理器初始化线程池。未绑定 worker 策略的代理会省略 `X-Forwarded-Host`。`Router` 会为每个不同的处理器实例调用一次该方法。

| 业务场景 | 接口与行为 |
| --- | --- |
| 小请求 | 实现 `Handler::handle(&HttpContext) -> Response`。默认使用 `BodyMode::Buffer`，缓冲请求体最多 1 MiB，缓冲响应体最多 64 KiB。 |
| 流式上传 | 在 `begin_body` 返回 `BodyMode::Stream`。每个请求独享一个 `BodySink`，通过 `chunk` 接收解码后的字节。全部正文和 trailers 验证成功后只调用一次 `finish`，由它返回最终响应。取消、超时或格式错误时直接释放 sink，持久化操作应在 `finish` 中提交。 |
| 忽略正文 | `BodyMode::Discard` 逐段校验和计数，完成后将空正文传给 `respond`。内联响应和静态文件处理器使用此模式。无正文请求直接进入 `respond`，默认调用 `handle`。 |
| 流式下载 | 覆盖 `respond` 或通过 `BodySink::finish` 返回 `StreamResponse::new(status, headers, length, reader).into()`。给定长度时发送 Content-Length，未知长度时 HTTP/1.1 使用 chunked，HTTP/1.0 发送完关闭连接，HTTP/2 用 `END_STREAM` 结束该流，HTTP/3 用 QUIC FIN 标记结束。HEAD 只发送头部。 |
| 需要等待读写就绪的处理器 | 上传期间在 `begin_body` 返回 `BodyMode::Exchange`。无正文或已完成上传的请求可返回 `Reply::Pending`。worker 调用 `Exchange::poll`，根据网络事件、文件线程通知或定时器唤醒并继续处理。该方法接收 `worker: &ExchangeContext`，可通过 `worker.connector` 和 `worker.resolver` 访问共享的连接器和解析器。 |

`max_body_bytes` 默认 65536，限制解码后的总字节数。流式上传、反向代理和丢弃模式可显式调高到 1 MiB 以上。每次读写按连接预算推进，响应端每次按需读取最多 8 KiB，发送完上一块才读取下一块。

三个 HTTP 版本的上传请求均通过 `Handler::prepare_upload` 校验并选定处理器，默认实现调用 `validate_head`。路由器将匹配结果保留到本次请求完成，不在正文处理期间重新匹配。

- HTTP/1 的非零定长请求和 chunked 请求，以及 HTTP/2 和 HTTP/3 在请求头之后仍开放的上传流，都会在接收正文前调用一次 `begin_body`。即使后续只收到结束标记，处理器也可以在此拒绝上传。请求头已标记流结束时跳过上传回调。
- 上传期间 `Wait` 和 `Yield` 暂停最低读速率计时。`body_timeout_ms` 到期统一返回 408，不触发 `upstream_timeout`。暂停期间若空闲期限先到，返回 504。处理器主动 `Yield` 时不会因此报告上游故障。请求收齐后，等待异步响应头使用 `idle_timeout_ms`，代理使用 `proxy_response_timeout_ms`，超时返回 504。
- 处理器提供的响应头先检查 64 项上限，再移除全部自定义 `X-Request-Id`。系统补齐响应头后再次校验数量和大小。无效的同步响应头返回 500，通过 `ExchangePoll::Ready` 返回的无效响应头返回 502。

HTTP/2 和 HTTP/3 的未知长度响应在用完流量控制额度时允许有界预读，以便在恰好读完正文时及时结束流。HTTP/3 在定长读取器从上游等待中唤醒时也允许预读，最多在流内暂存一个字节。HTTP/2 发送较短的定长同步响应时，若流控允许且当前批次连同帧头和正文不超过预留的 8 KiB，会在排入响应头的同一轮读取一次正文。HTTP/3 通过 `http3_coalesce_small_responses` 单独控制此行为。这两个版本的异步读取器仍等待单独调度。HTTP/1 在上游响应头之后已经收齐不超过 4 KiB 的定长正文且预算允许时，会合并写出。Linux 和 macOS 上的明文 HTTP/1 可以直接接管超过 4 KiB 的定长预读数据，连同响应头分片写出，之后复用这块空间接收余下正文。对于上游分块响应，解码器每次最多合并 64 段已缓冲的有效载荷，且不超过 8 KiB 或调用方提供的空间。已有数据可交付时，不再等待读取下一块。

HTTP/1 调用 `Exchange::poll_http1`，默认实现转调 `poll`。只转发 `poll` 的自定义包装器仍按 8 KiB 为上游分块响应预留解码缓冲。如需按需扩容，应同时转发 `poll_http1` 和其缓冲提示。

普通 `BodySink` 在上传完成后返回最终响应。回调和 `Read` 数据源在 worker 上同步执行，应尽快返回。普通流式响应遇到读取错误（含 `WouldBlock`）或定长响应提前结束时，HTTP/1 关闭连接，HTTP/2 和 HTTP/3 重置该流。只有通过 `ExchangePoll::Ready` 交付的非阻塞读取器可以在注册唤醒后返回 `WouldBlock`，等待下一次就绪事件。

[完整流式示例](<modules/http/examples/streaming.rs>) 在 worker 工厂中追加两条路由，用 `Router::with_handler_factory` 绑定上传和下载处理器。`POST /count` 返回收到的字节数，`GET /bytes` 生成 2 MiB 正文。下列命令在 Linux 仓库根目录运行，将上传上限设为 8 MiB。

```sh
mkdir -p target
sed 's/^max_body_bytes = 65536$/max_body_bytes = 8388608/' examples/maia.toml > target/streaming.toml
cargo run --manifest-path modules/http/Cargo.toml --example streaming -- run -c target/streaming.toml
# 在另一个终端运行
head -c 2097152 /dev/zero | curl --http1.1 -H 'Expect: 100-continue' --data-binary @- http://localhost:8080/count
curl -fsS http://localhost:8080/bytes | wc -c
```

### 路由响应缓存

在需要缓存的 `GET` 路由里加 `cache = {}` 即可使用默认值。省略 `cache` 时关闭。HTTP/1、HTTP/2 和 HTTP/3 都支持静态文件、反代、内联响应和通过 `Router::with_handler_factory` 绑定的自定义路由。直接调用 `route.build_handler()` 或替换整个路由器时不会自动添加这一层。

**只对公开且可在用户间共享的内容启用。** 命中时仍检查 Host、路径和准入限制，但会跳过文件查找、上游访问和业务处理器。不要用于按客户端 IP、登录状态或其他身份信息返回不同内容的接口。下面分别缓存静态目录和一个公开接口。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/assets/"
static_root = "public"
cache = { ttl_secs = 60, max_entries = 1024, max_bytes = 8388608, max_object_bytes = 262144 }

[[modules.http.routes]]
path = "/catalog"
proxy_pass = "127.0.0.1:9000"
cache = { ttl_secs = 10 }
```

| 路由内的字段 | 默认值 | 作用 |
| --- | ---: | --- |
| `cache.ttl_secs` | 60 | 最长保留秒数，1 到 604800。命中不续期 |
| `cache.max_entries` | 1024 | 可命中条目上限，1 到 65536。在途填充也占名额，满额时允许暂存一个替换候选，仍受字节预算限制 |
| `cache.max_bytes` | 8388608 | 每条路由、每个 worker 独立的字节预算，1 到 `isize::MAX` |
| `cache.max_object_bytes` | 65536 | 单份正文上限，1 到 16777216 字节，不能超过 `max_bytes` |

- 仅存完整的无请求体 GET 的 200 响应。隐式 HEAD 可命中 GET，独立配置的 HEAD 走自己的处理器。命中响应带 `Age`，每次生成新的 `X-Request-Id`。缓存键区分明文和 TLS、Host（忽略大小写，保留端口）、原始编码路径与查询串，并区分 `Accept`、`Accept-Encoding`、`Accept-Language`、`Origin`、`User-Agent` 等[受支持的请求头](modules/http/src/cache.rs)。每个目标最多保留 32 种表示。未配置 `Vary` 的内置静态文件处理器对这些请求头返回相同的内容，复用同一份缓存。反代和自定义处理器保留请求头区分。
- 带 Cookie、授权、范围、条件、缓存指令或未识别请求头的请求直接访问原处理器，不读取或更新缓存。含 `private`、`no-store`、`no-cache`、`Set-Cookie` 等的响应不入缓存。`Vary` 只接受 `Accept`、`Accept-Encoding`、`Accept-Language`。响应的 `s-maxage`、`max-age`、`Expires` 依次优先，扣除已消耗的时间后还受本地 TTL 限制。缺少这些指令时使用配置 TTL。过期后重新取完整响应。
- 静态文件命中时不检查磁盘。文件被替换或删除后，旧内容可能继续提供至过期。需要立即切换时推荐使用带版本的 URL。新 worker 和重载后的新一代从空缓存开始。同一路由组内，POST、PUT、DELETE 等写请求返回 2xx 或 3xx 后，会清除**当前 worker** 中该目标的各个版本。其他 worker 仍按自身 TTL 到期。
- `max_bytes` 计入正文、键、响应头、填充容量和对索引、分配开销的保守估算。内置内联正文已由路由持有，所有协议共用该分配，每个键只追加元数据。路由预算无法精确预测进程 RSS。估算总用量时要考虑启用缓存的路由数、worker 数和重载期间的新旧进程。正文与元数据之和超出预算时仍正常返回原响应。
- 已收齐的缓冲响应可以按最近最少使用顺序替换旧条目。每次检查至多 32 个候选，无法腾出足够容量时保留原有条目。流式响应只用剩余字节暂存，已知长度先预留，未知长度按收到的数据增长。填充期间不等待其他请求，空间不足时跳过本次缓存。建议为正在传输的对象预留足够的字节预算，尤其是大文件。流式替换要等数据收齐才生效，超限、中断和截断不会挤走旧条目。被慢读者引用的条目在最后一次读取结束后才释放预算。
- 每条有活动条目的路由至多使用一个 worker 定时器，分批回收已过期的条目和未完成的副本。写入失效立即取消对应的在途填充，原客户端继续正常收取响应。
- HTTP/1 命中可以直接发送缓存中的共享字节。明文静态文件在确认可填充后才切换到文件线程读取，拒存时保留原生发送路径。Linux 明文 HTTP/1 对符合条件且至少 128 KiB 的文件使用匿名内存文件保存快照，封存后可用 `sendfile` 发送。每个进程最多占用 128 个此类描述符，同时限制在描述符软上限的 1/16 以内。无法创建快照时保留原文件发送。快照数据计入缓存预算，查看内存时还需考虑内核共享内存页。

### 静态文件服务

只有在 `[[modules.http.routes]]` 中设置 `static_root` 的路由才启用文件服务。每条路由可指定独立目录。`[modules.http]` 顶层不接受此字段。要公开 `public/images/` 下的文件，请先创建该目录，然后加入以下路由。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/images/"
static_root = "public"
headers = { "Cache-Control" = "public, max-age=3600" }
```

- 文件处理器将**完整的规范化路径**拼接到根目录下，保留匹配前缀。`GET /images/a.png?v=1` 读取 `public/images/a.png`，`GET /images/` 读取 `public/images/index.html`。即使存在 `public/a.png`，这条路由也不会处理 `/a.png`。只有匹配到文件处理器时才查找文件，找不到时直接返回 404。
- 只允许 `GET`（默认）和 `HEAD`，`status` 必须为 200，`body` 必须为空。可省略这三个字段。文件按打开时的长度流式发送，HEAD 保留 Content-Length 并省略正文。
- 成功响应默认按扩展名设置 `Content-Type`，未知类型使用 `application/octet-stream`，并附上 `X-Content-Type-Options: nosniff`。路由的 `headers` 可以覆盖这两项。默认给 `X-Content-Type-Options` 预留一个位置，至多配置 58 个响应头。显式配置该头时，上限为 59 个。
- 文件服务支持 Unix 和 Windows。Windows 从打开的根目录句柄逐段查找，拒绝重解析点、备用数据流及短文件名别名。相对路径以启动工作目录为基准。`check` 校验配置，worker 启动时按路由打开根目录，打开失败会导致该 worker 启动失败。处理器从根目录描述符逐段打开普通文件，拒绝隐藏路径、符号链接和特殊文件，不提供目录列表。打开后检查文件描述符，硬链接计数不为 1 的文件返回 404。
- 每个启用文件服务的 worker 都有两个文件线程，供该 worker 上的所有静态路由共享。首次读取、常规文件查找和大文件发送由文件线程负责。符合下述条件的 Linux 热小文件可由 HTTP worker 直接发送。`StaticFileHandler::respond` 对合法路径返回 `Reply::Pending`。每个 worker 最多同时保留 128 个文件任务或正在发送的文件流。另有最多 384 个请求可按到达顺序等候名额，等候时不打开文件、不分配正文，取消时移出队列或转交名额。等候沿用原响应头超时，等候队列也满时返回 503。HEAD 不读正文。
- Linux 明文 HTTP/1 的内置静态文件处理器在本地 ext 系列、XFS、Btrfs、tmpfs 上可直接发送 1 B 至 8 KiB 的热文件。要求内核允许 `openat2(RESOLVE_CACHED)`，配置预算每连接至少 32 KiB。每个 worker 最多保留 64 条热文件提示。首次完整读取后有效期为 1 秒。提示生效满半秒后，若单次发送完整文件且记录未变化、未过期，可续期。每次请求都从根目录重新打开并校验文件身份、时间、类型和链接数。路径超过 8 段、跨挂载、文件已变化、需要响应缓存填充或查找无法立即完成时，仍交给文件线程。
- 热文件响应头用 `MSG_MORE` 提示紧接着有正文，同一轮通过 `sendfile` 发送，短写按实际进度计入 32 KiB 读写预算。写阻塞等待套接字就绪。记录过期时后续发送改交文件池，内核不支持时从同一文件当前偏移分块读取。近期读过的页仍可能被回收，缺页可能暂时阻塞 worker。发布文件时应原子替换，避免原地修改。见 [bj-02 小文件 sendfile 对照](docs/http-static.md#http-static-bj-sendfile)和[截止积压复测](docs/http-static.md#http-static-bj-deadline)。
- Linux 和 macOS 明文 HTTP/1 未走上述路径的 1 B 至 1 KiB GET 可在查找时读完正文。要求配置预算每连接至少 32 KiB，且连接已有 2 KiB 可复用额度或可用缓冲充足。查找任务按最多 1 KiB 正文记账。完成后 HTTP/1 接管同一块内存，与响应头一起向量写出，短写从原偏移继续。Linux 上，同一个 worker 的多个完成通知在读取前只写一次 `eventfd`。见 [bj-02 静态文件优化与 Nginx 对照](docs/http-static.md#http-static-bj-optimized)。
- Linux 和 macOS 的明文 HTTP/1 对至少 64 KiB 且无需填充缓存的文件自动使用原生 `sendfile`。响应头发送完毕后，每次在文件线程上提交至多 256 KiB，同一连接只保留一个任务。短写按实际发送字节推进，套接字不可写时等待写就绪。文件系统不支持时，从已校验的同一文件句柄和当前偏移回退到普通块读取。遇到文件提前结束或不可恢复的读写错误时关闭连接。发布新版本请先写新文件，再原子替换路径，避免原地改写客户端仍在接收的数据。macOS 仅支持库和独立传输测试，完整多进程运行时支持 Linux 和 Windows。
- 其余文件、TLS、HTTP/2、HTTP/3 及其他平台使用文件线程池分块读取。GET 按实际读取块容量计入缓冲预算。普通块最多 8 KiB，且不超过配置预算的一半。文件达到 64 KiB 时，若共享缓冲余量至少为 128 KiB 且有大块名额，则改用 64 KiB 块。每个 worker 的大块名额为 `max_buffer_bytes / 8 / workers / 65536` 向下取整。名额用完、共享表忙或余量不足时沿用普通块。余量检查只提供选择块大小的依据，并发请求仍可能在最终记账时耗尽预算。
- Windows 明文 HTTP/1 直接从文件线程池返回的块写入套接字，与同一轮的其他读写共用 32 KiB 限额。短写后保留未发送部分，整块发送完才提交下一次读取。TLS、HTTP/2 和 HTTP/3 仍通过原有读取器传输。
- 使用仅含公开文件的本地目录，禁止不可信用户写入。目录索引和编码别名可能指向同一文件，例如 `/pub:one/` 与 `/pub%3Aone/index.html`。精确路由仅约束匹配的 URI，受限资源应移出公开根目录，并在最终资源上统一授权。链接计数检查不能替代目录权限。取消请求可以释放排队的读取数据，已经进入内核的文件操作需要等待返回。慢存储可能占满文件线程或延长停机时间。

### 反向代理

在 `[[modules.http.routes]]` 中选择一种代理目标。已有的单节点和内联多节点配置可继续使用。

| 路由字段 | 适用场景 | TLS 与健康策略 |
| --- | --- | --- |
| `proxy_pass` | 一个 HTTP 或 HTTPS 地址 | 路由的 `proxy_tls`、`proxy_health` |
| `proxy_backends` | 一条路由独享一组节点 | 路由的 `proxy_tls`、`proxy_health` |
| `proxy_upstream` | 多条路径或方法共用一个[命名上游组](#命名上游组) | 组的 `tls`、`health` |

下面两条路由把 `/api/` 下的 GET、HEAD 和 POST 请求发往本机 9000 端口。仅配置 GET 时，HEAD 会复用该处理器，POST 则返回 405。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/api/"
method = "GET"
proxy_pass = "localhost:9000"

[[modules.http.routes]]
match_type = "prefix"
path = "/api/"
method = "POST"
proxy_pass = "localhost:9000"
```

`proxy_pass` 接受 ASCII 域名、IPv4 或带方括号的 IPv6 地址。可以写 `http://api.example.com` 或 `https://api.example.com`，默认端口分别为 80 和 443。省略协议时必须指定非零端口，例如 `localhost:9000`、`127.0.0.1:9000` 或 `[::1]:9000`，默认使用明文 HTTP。上游地址不接受路径、查询串或用户信息。同一条路由不能同时配置 `static_root`、自定义 `status`、`body` 或 `headers`。

自定义路由工厂可用 `ReverseProxyHandler::from_authority("https://api.example.com")?` 创建处理器。需要指定证书名称或 CA 时调用 `ReverseProxyHandler::from_upstream(peer, Some(&policy))?`，其中 `policy` 为 [`ProxyTlsConfig`](<modules/http/src/reverse_proxy/tls.rs>)。已有 `RemoteEndpoint` 时可用 `ReverseProxyHandler::new(upstream)` 创建明文 HTTP 处理器。

#### WebSocket 反向代理

在 GET 代理路由上设置 `websocket = true`，用 `websocket_upstream_version` 单独选择上游协议。HTTP/1.1、HTTP/2、HTTP/3 入口都可连接下表中的任意一种上游。

| 路由配置 | 上游传输 | 握手 |
| --- | --- | --- |
| `"v1"`（默认） | TCP 或 TLS | HTTP/1.1 GET Upgrade |
| `"v2"` | TCP 明文直连，或 TLS 协商 `h2` | [HTTP/2 扩展 CONNECT](https://www.rfc-editor.org/rfc/rfc8441.html) |
| `"v3"` | UDP 上的 QUIC v1，TLS 1.3 协商 `h3` | [HTTP/3 扩展 CONNECT](https://www.rfc-editor.org/rfc/rfc9220.html) |

下例将 `/ws` 和原始查询串转发到本机的明文 HTTP/2 上游，将 `/chat` 转发到使用系统信任根的 HTTP/3 上游。

```toml
[[modules.http.routes]]
path = "/ws"
websocket = true
proxy_pass = "ws://127.0.0.1:9000"
websocket_upstream_version = "v2"

[[modules.http.routes]]
path = "/chat"
websocket = true
proxy_pass = "wss://chat.example.com:443"
websocket_upstream_version = "v3"
```

- 可选 `proxy_pass`、`proxy_backends` 或 `proxy_upstream`。上游 `ws://` 和 `wss://` 分别沿用 HTTP 和 HTTPS 的端口及 TLS 策略。使用这两种地址的路由都要开启 WebSocket。普通路由与升级路由共用命名上游时，用 `http://`、`https://` 或主机加端口。客户端与上游的 TLS 可独立配置。
- 握手沿用[服务端](#websocket-服务端)的同源检查。Maia 保留客户端的 `Origin` 和子协议列表，去除扩展提议，按代理规则重建 `Host` 和转发头。如果上游也检查来源，应允许对外服务的源。
- 连接 HTTP/1.1 上游时，Maia 转发 HTTP/1.1 客户端的握手密钥，或为每条入站扩展 CONNECT 流生成新的密钥，并校验上游 101 和 `Sec-WebSocket-Accept`。
- 连接 HTTP/2、HTTP/3 上游时，Maia 等待上游在 SETTINGS 中启用扩展 CONNECT，再发送 `:protocol = websocket`。`:authority` 取自选中节点，`:scheme` 取决于上游 TLS。上游握手不携带 HTTP/1.1 升级头或密钥。每个会话独占一条双向流。上游未启用扩展 CONNECT 或 ALPN 不匹配时返回 502，不自动降级。
- 校验上游握手和子协议后，Maia 向 HTTP/1.1 客户端返回 101 及对应的 `Sec-WebSocket-Accept`，向 HTTP/2 或 HTTP/3 客户端返回 200。无效的握手返回 502。上游扩展 CONNECT 的 3xx、4xx、5xx 拒绝响应在收完后转发，正文上限为 64 KiB，超限或长度不符返回 502。握手成功后，`max_body_bytes` 按每条 WebSocket 消息计算。
- 普通 HTTP 请求和主动健康检查仍使用 HTTP/1.1。只监听 HTTP/2 或 QUIC 的后端可以使用被动健康检查，无需配置主动探测路径。
- 同一 worker 下的 HTTP/2、HTTP/3 上游自动[复用连接](modules/http/src/reverse_proxy/multiplexed/shared.rs)。先按负载均衡和健康状态选节点，再匹配[连接池分区](#上游连接池)、协议、含端口的上游 authority、当前解析结果和 TLS 身份。同一站点内的并发握手可共用一次建连。跨站点共享上游连接需显式引用全局组。每条连接的并发会话数受 `[modules.http]` 下的 `max_concurrent_streams`（默认 128，取值 1 到 1024）和上游流额度共同限制。该配置与 HTTP/2、HTTP/3 入站连接共用，HTTP/1.1 入口转发到这两种上游时也生效。额度不足或收到 GOAWAY 后，新会话可另建连接。单流取消不影响其他会话，物理连接故障会影响该连接上的会话。已发送的 CONNECT 不会重放。
- 最后一个会话结束后，可复用的上游连接与普通 HTTP/1.1 连接共用空闲池容量和过期时间。设 `proxy_pool_max_idle = 0` 可关闭空闲保留，活动连接仍能承载并发会话。HTTP/1.1 Upgrade、NTLM 和 Negotiate 认证使用专用连接。文件描述符和共享协议缓冲按物理连接计费，空闲期间继续计入预算。HTTP/3 的传输窗口预算随并发上限调整。默认 128 条流时，每条上游连接为传输窗口和握手预留约 1.36 MiB，另计流状态和实际缓冲。
- 每个会话单独占用 worker、组和节点的在途名额，直到会话关闭。两个方向分别按帧检查并流式转发，保留客户端掩码、分片和 Ping/Pong，慢接收方只暂停本方向的读取。消息大小和帧速率限制分别作用于两端。收到 Close 后等待对端最多 5 秒。排空或超时时，在完整帧边界尝试向两端发送关闭帧。
- 自定义处理器可调用 `ReverseProxyHandler::from_authority("wss://chat.example.com")?.with_websocket_upstream(WebSocketUpstream::V3)?`。`with_websocket()` 保留默认的 HTTP/1.1 上游握手。

#### 命名上游组

在 `[modules.http.upstreams.api]` 定义一次后端列表，再用 `proxy_upstream = "api"` 引用。下例让 GET、HEAD 和 POST 共用轮询进度与健康状态。两个后端都需提供 `GET /health`，正常时返回 2xx。

```toml
[modules.http.upstreams.api]
max_in_flight = 512
backends = [
    { address = "127.0.0.1:9001", weight = 2, max_in_flight = 256 },
    { address = "localhost:9002" },
]
health = { path = "/health", interval_ms = 300, timeout_ms = 150, fall = 1, rise = 1 }

[[modules.http.routes]]
match_type = "prefix"
path = "/shared/"
proxy_upstream = "api"

[[modules.http.routes]]
match_type = "prefix"
path = "/shared/"
method = "POST"
proxy_upstream = "api"
```

最多声明 1024 个组。组名区分大小写，限 1 到 64 个 ASCII 字母、数字、点、下划线或连字符。含点的名称要用引号，例如 `[modules.http.upstreams."api.v2"]`。`check` 检查所有组和引用，即使某个组尚未被路由使用。引用不存在的组，或在引用路由上再设置 `proxy_pass`、`proxy_backends`、`proxy_tls`、`proxy_health`，都会报错。

同一组的路由共享平滑加权轮询进度、失败与恢复计数、摘除状态和探测时间。**只要组名和上游配置一致，reload 和 worker 补拉都会沿用这些状态**，单 worker 部署也一样。上游配置包括按顺序排列的后端地址和权重、组和节点在途上限、TLS 配置及健康检查策略。更改组名、节点顺序、权重或策略会使用独立状态，旧代在途请求仍按原配置处理。DNS 缓存、连接池和 TLS 连接由各 worker 独立维护。

#### 负载均衡和健康检查

多后端组和开启健康检查的组通过共享区同步选路状态。运行时只有在锁忙时才会短暂重试，每次操作最多尝试获取锁 8 次。仍忙时延后处理，不重复执行已取得锁的更新。同一 worker 按顺序上报该组的结果。

单条路由可以直接使用 `proxy_backends`。下面的路由将 GET 和 HEAD 请求按 2∶1 分配给两个 HTTPS 后端。两个节点都使用系统信任根，无需配置证书文件。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/balanced/"
proxy_backends = [
    { address = "https://api-a.example.com", weight = 2 },
    { address = "https://api-b.example.com", weight = 1 },
]
proxy_health = { path = "/ready", interval_ms = 5000, timeout_ms = 2000, fall = 2, rise = 2 }
```

命名组的 `backends` 和路由内的 `proxy_backends` 都支持 1 到 64 个不同的地址，`weight` 默认 1，范围 1 到 65535。组内所有节点使用相同的传输协议，避免 HTTPS 故障时降级到明文。代理先选择健康节点，再查找本 worker 的连接池。

内联代理用匹配类型、方法和路径标识路由。只要这些字段和上游配置保持不变，所有代的 worker 就共用轮询和健康状态。上例两个节点都健康时，从初始状态依次选择 A、B、A、A、B、A。另一条路由即使写了相同的 `proxy_backends`，也有自己的轮询进度和探测计划。需要合并时请引用同一个命名组。

多节点默认记录实际请求的失败。DNS 或连接错误、TLS 握手失败、上游超时、响应解析或读取错误及 HTTP 5xx 都计入被动健康检查。仅当等待上游正文的读取间隔超时先于或等于响应总写时限时，才会因该次等待计入上游失败。上传绝对期限到期、响应总时限先到、客户端中断或下游背压不会导致摘除。worker 本地文件描述符、临时端口、内存、事件监听名额或套接字缓冲不足时，代理在能返回错误响应的阶段返回 503，停止重试，主动和被动检查都保持原有健康状态。上游实际返回的 503 仍按上游错误计数。单节点需要显式配置 `health` 或 `proxy_health` 才启用健康管理。

| 组的 `health` 或路由的 `proxy_health` 字段 | 默认值 | 行为 |
| --- | --- | --- |
| `path` | 省略 | 指定规范化路径后，worker 激活时开始主动 GET 探测。收到合法的最终 2xx 响应头视为成功。探测沿用节点的 DNS、Host、SNI、证书和双向认证配置，使用独立连接。 |
| `interval_ms` | 5000 | 50 到 86400000 毫秒。有主动探测时从上次探测结束开始计时。无主动探测时，故障节点在冷却期结束后可接受一个试探请求。 |
| `timeout_ms` | 2000 | 单次主动探测的总时限，1 到 300000 毫秒，包含解析、连接、握手和等待响应头。 |
| `fall` | 1 | 连续失败多少次后摘除节点。主动探测和业务请求分别计数，任一达到阈值即可摘除。 |
| `rise` | 1 | 摘除后连续成功多少次才恢复。启用主动探测时只靠探测恢复，否则使用冷却后的试探请求。 |

**每组的每个节点每轮由一个 worker 发起探测。** 同组的多条路由和新旧 worker 共用探测计划。每次探测的租期为 `timeout_ms` 加 100 毫秒。若负责探测的 worker 退出，其他 worker 可在租期到期后接手。过期的结果或节点摘除前启动的旧探测不能恢复节点。每个 worker 最多同时运行 32 个探测，超出时按到期顺序等待。停止接收新请求时取消探测。没有可选节点时立即返回 503。

仅启用被动检查时，同一节点在冷却结束后同时只允许一个试探请求。试探期间的 worker 若异常退出，其他 worker 在试探期限结束后可重新尝试。期限覆盖请求读取、等待上游响应和响应写入，总计 `max(header_timeout_ms, body_timeout_ms) + proxy_response_timeout_ms + write_timeout_ms + 100` 毫秒。

**故障转移只发生在上游接受第一个 HTTP 请求字节之前。** 代理按剩余候选节点分配建连时间，依次尝试其他健康节点，每个节点至多选择一次。切换节点时更新 Host 并保留原始请求目标和正文。写入开始后发生的错误不会触发重发，已收到的 5xx 响应仍返回给当前客户端。所有节点共用 5 秒建连预算，HTTPS 额外计入组内最长的握手时限，客户端侧的超时仍然生效。

HTTP 使用[跨代共享区](#跨代共享区)保存上游状态。需要跨 worker 协同时，在配置中声明代理路由，并通过 [`RouteHandlers`](#自定义-handler-和流式传输) 绑定。直接在 worker 工厂中调用 `ReverseProxyHandler::from_backends(&nodes, tls, health)?` 创建的组仅在这个 worker 内共享状态。

#### 上游 TLS

普通代理配置 `proxy_pass = "https://api.example.com"` 即可使用 TLS 1.2 或 1.3，ALPN 只提供 HTTP/1.1。WebSocket 上游的 ALPN 由 `websocket_upstream_version` 决定。入站 HTTP 和 HTTPS 监听都可以访问 HTTPS 上游。

- **默认开启校验**。`verify = true` 时验证证书链、有效期和目标名称。worker 从系统证书库加载信任根，系统没有可用根证书时会报告错误。普通单向 HTTPS 无需配置客户端证书和私钥。
- **私有 CA**。仅在需要特定信任根时设置 `ca_file`，此时只信任该文件中的 CA。文件限 1 MiB，只包含一个或多个 PEM 证书和空白字符。
- **双向 TLS**。仅当后端要求客户端认证时成对设置 `client_cert` 和 `client_key`。前者是 PEM 客户端证书链，后者是匹配的私钥。配置检查会拒绝缺项、文件无法读取或密钥不匹配的情况。证书更换后重新加载配置。
- **关闭校验有风险**。`verify = false` 会跳过服务端证书链、有效期和身份校验，连接仍加密，但无法防止上游被冒充。握手签名仍须正确。仅建议临时调试时使用。
- 默认使用节点域名发送 SNI 并校验证书。直连 IP 时省略 SNI，按证书 IP SAN 校验。`server_name` 可覆盖为精确的 ASCII 域名，仅影响握手。下例 TCP 目标和 HTTP Host 仍为 `10.0.0.8:8443`。
- `handshake_timeout_ms` 默认 5000，范围 1 到 300000 毫秒。未能切换到其他节点时，握手超时返回 504，其他握手错误返回 502。握手失败时不发送 HTTP 请求。
- 在无协议的 `host:port` 上设置 TLS 策略也会启用 TLS。显式 `http://` 与 TLS 策略互斥。内联路由使用 `proxy_tls`，命名组使用 [`[modules.http.upstreams.api.tls]`](docs/tls.md#出站-tls)。节点可用 `tls = { ... }` **完整替换**继承的策略。若该节点仍需私有 CA 或客户端证书，请在节点策略内一起写明。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/internal/"
proxy_pass = "https://10.0.0.8:8443"

[modules.http.routes.proxy_tls]
server_name = "origin.example.com"
ca_file = "certs/origin-ca.pem"
# 仅在上游要求双向认证时启用以下两项
# client_cert = "certs/client-chain.pem"
# client_key = "certs/client-key.pem"
```

#### 请求与响应转发

- 代理按规范化路径选路，转发时保留请求方法、**原始编码的完整路径和查询串**。访问 `http://localhost:8080/api/items?id=42` 时，上游收到 `GET /api/items?id=42 HTTP/1.1` 和 `Host: localhost:9000`。即使连接到了 `127.0.0.1`，Host 仍使用配置的上游主机名和端口。客户端的 Host 或 absolute-form 目标无法改变上游地址。
- Maia 在客户端一侧处理 `Expect: 100-continue`，转发前删除 `Expect`、`Forwarded`、`X-Forwarded-*`、`X-Real-IP` 和 `X-Request-Id` 等字段。根据有效客户端 IP 和入站连接是否使用 TLS 生成 `X-Forwarded-For` 和 `X-Forwarded-Proto`。
- **只有显式配置不含 `"*"` 的 `allowed_hosts` 且有效 Host 匹配时，代理才生成 `X-Forwarded-Host`。** 默认配置仍允许合法 Host 访问路由，但省略该转发头。若上游使用它生成绝对链接或重定向，请配置明确的域名。白名单只写域名会接受并转发任意合法端口，需要固定端口时请写完整的 `域名:端口`。
- 请求和响应都移除逐跳头和 `Connection` 指定的字段，不转发 trailers。HTTP/1 请求的 `Connection` 指定 Host、Content-Length 或 Transfer-Encoding 时返回 400。HTTP/2 请求含 `Connection` 会触发流级协议错误，HTTP/3 返回 400。端到端头保留重复项，例如多条 `Set-Cookie`。响应的 `X-Request-Id` 由 Maia 生成。
- 普通 HTTP 代理到上游使用 HTTP/1.1。HTTP/2 和 HTTP/3 流式上传保留已声明的 `Content-Length`。收到流结束标记（HTTP/2 的 `END_STREAM` 或 QUIC 的 FIN）并通过尾部校验后才转发最后一个字节。长度为 0 时，暂留的是请求头结束标记的最后一个字节。未声明长度时使用 chunked，校验通过后才发送终止块。等待期间仍可转发上游提前返回的最终响应。
- 上游响应可使用 Content-Length、chunked 或关闭连接标记正文结束。代理逐段解码并按客户端协议重新编码。两端都使用非阻塞 I/O，写入受阻时暂停从另一端拉取正文。明文上游每次就绪只通知一次，重试读写后按需重新订阅，避免客户端受流控限制时反复唤醒 worker。
- 数字 IP 直接作为连接目标。域名通过 [worker 的共享解析器](#worker-的主动连接与域名解析) 查询，解析队列已满且无法接纳新主机名时返回 503。没有可复用的上游连接时，代理通过 `Connector` 按顺序尝试最多 8 个候选地址，**单次解析与建连合计最多 5 秒**。请求开始写入后不会自动重发。

#### 上游响应超时

在 `[modules.http]` 下配置 `proxy_response_timeout_ms`，取值为 1 到 86400000 毫秒，省略时沿用 `idle_timeout_ms`（默认 15000）。此设置适用于所有代理路由，独立于连接池回收和健康检查。

- 请求接收完成后，等待完整最终响应头的时间包含余下的建连和发送时间。零散的响应头不会延长期限。此时超时返回 504，连接失败或响应格式错误返回 502。上传期间仍受 `body_timeout_ms` 限制，因上游背压而暂停读取的时间不计入客户端最低读取速率。
- 响应开始后，每次等待下一段上游正文都受该超时限制。等待期间暂停客户端最低写速率计时，`write_timeout_ms` 仍限制整个响应的发送时间。已发送最终响应头后发生超时，HTTP/1 关闭连接，HTTP/2 和 HTTP/3 重置对应的流。
- HTTP/3 还受 QUIC 连接空闲期限约束。长轮询时，服务端 `idle_timeout_ms` 和对端协商的空闲上限都要容纳预期的静默时间。

例如，允许上游在 60 秒内返回响应头，或在两段正文间最多静默 60 秒，单次 SSE 响应最长发送 10 分钟。把以下字段合并到现有的 `[modules.http]`，并让上游在空闲期限前发送心跳。写入总时限到期后客户端需要重连。

```toml
proxy_response_timeout_ms = 60000
write_timeout_ms = 600000
```

#### 上游并发与文件描述符

旧 TOML 可省略新增字段，使用下表默认值。直接构造完整 Rust 结构体字面量的调用方需要补齐新增字段，涉及 `HttpConfig`、`RouteConfig`、`UpstreamConfig` 和 `ProxyBackend`。以下上限分别按 worker 计算，均接受 1 到 65536。旧代排空期间，各代仍有独立额度。规划后端总容量时需要计入所有进程和指向同一地址的不同组。

| 配置位置 | 字段 | 默认值 | 作用范围 |
| --- | --- | ---: | --- |
| `[modules.http]` | `proxy_max_in_flight` | 1024 | 本 worker 的全部业务代理请求 |
| `[modules.http.upstreams.<名称>]` | `max_in_flight` | 512 | 引用此组的所有路由 |
| 含 `proxy_pass` 或 `proxy_backends` 的路由 | `proxy_max_in_flight` | 512 | 当前路由，`proxy_pass` 的单节点也使用此值 |
| `backends` 或 `proxy_backends` 数组元素 | `max_in_flight` | 256 | 该组中的单个节点 |

业务请求在选路前取得 worker 和组名额，等待共享锁或重试时继续持有，直到读完上游正文、取消或最终失败。取用空闲连接或新建连接前都需要节点名额，重试更换节点时释放旧节点名额。调度跳过已满节点，容量不足时返回 503，计入 `ExchangeContext::proxy_overload_rejections()`，不降低上游健康评分。主动探测另有每 worker 32 个并发上限。排空时若有待写回的健康结果，最后一条连接结束后最多再尝试 100 ms，进程排空期限可能更早结束。

Unix 上可读取文件描述符软上限时，代理套接字预算为软上限扣除启动时可统计的已开描述符和 32 个预留后的一半，向下取整，最低为 0。已开数量仅在 Linux 可读 `/proc/self/fd` 时扣除。建连、探测、在用和空闲套接字共用此预算，满时优先回收空闲连接。该估算无法保证其他模块增长时仍有足够描述符，部署时应同时核算入站连接、文件和日志。

#### 上游连接池

每个 worker 的所有代理路由和客户端共享一个上游连接池的容量。站点内的代理路由和本站命名组只能在该站点及其别名之间复用连接。顶层代理路由和全局命名组共用全局分区，多个站点引用同一全局组时也使用这个分区。只有规范化后的主机名或 IP、端口一致，且连接的对端地址仍在当前候选列表中，才会复用该连接。两个域名即使解析到同一 IP 也不会共用连接。明文和 TLS 连接分开复用。HTTPS 还要求校验开关、证书名称、信任根策略和客户端身份相同。自定义 CA 和客户端证书链按内容的 SHA-256 指纹区分。复用时无需重新建连或握手。以下字段放在 `[modules.http]` 中。

| 字段 | 默认值 | 范围 | 行为 |
| --- | --- | --- | --- |
| `proxy_pool_max_idle` | 128 | 0 到 1024 | 每个 worker 的空闲上游连接总数上限。池满时淘汰最早进入空闲状态的连接。设为 0 时不保留空闲连接。新默认值按需保留连接，较原默认值每个 worker 最多多占 96 个空闲套接字。文件描述符或上游连接紧张时可显式设为 32。 |
| `proxy_pool_idle_timeout_ms` | 30000 | 1 到 86400000 | 上游连接的最长空闲时间，单位为毫秒。 |

普通代理请求向上游发送 HTTP/1.1 和 `Connection: keep-alive`。仅在请求已完整发送、响应已完整读完且允许持久连接时才回收连接。检测到 FIN、额外数据、提前响应、HTTP/1.0、`Connection: close` 或依靠关闭连接确定正文结束时，连接不再复用。TLS 连接存在未发送的密文、未读的明文、不完整的记录或 `close_notify` 时也会被淘汰。收到完整的 TLS 1.3 会话票据后可继续复用。取出空闲连接后若首次写入失败且尚未写入任何请求字节，除本地资源不足外，代理会尝试新建连接。

普通 HTTP/1.1 请求每次从池中取连接时，代理最多检查 4 个匹配项，跳过已过期或失效的连接。Windows 上若未找到可复用的连接，且选中上游的在途请求数超过非零空闲池上限，代理会在新建连接前最多让出 3 轮调度，再次检查池中是否已有归还的连接。等待计入原连接期限，禁用池时直接建连。

共享连接适用于逐请求认证。带 `Authorization: NTLM` 或 `Authorization: Negotiate` 的请求会绕过共享池。代理不保证多轮认证期间的连接亲和性。

客户端的 HTTP 或 HTTPS 连接按独立的 keep-alive 策略复用。若上游在客户端上传完成前给出最终响应，Maia 转发该响应后关闭 HTTP/1 连接，或结束相应的 HTTP/2 或 HTTP/3 流。[WebSocket 代理](#websocket-反向代理)需要显式开启，支持 HTTP/1.1 Upgrade 和 HTTP/2、HTTP/3 扩展 CONNECT，不支持通用 CONNECT 隧道。

### 可信入口代理与共享 NAT 出口

当其他代理位于 Maia 前方时，可在 `[modules.http]` 中指定可信来源并调整客户端限额。这些设置影响入站请求的地址识别。路由的 `proxy_pass`、`proxy_backends` 或 `proxy_upstream` 决定出站连接的目标。示例地址需替换为实际地址。

```toml
[modules.http]
max_connections_per_ip = 64
trusted_proxies = ["192.0.2.10", "2001:db8:100::/64"]
max_connections_per_ip_overrides = { "203.0.113.8" = 256 }
```

默认 `trusted_proxies = []`，所有连接都按 TCP 或 QUIC 对端 IP 限额，忽略 `X-Forwarded-For`。使用**反向代理**时，仅将受控代理的 IPv4、IPv6 地址或专用 CIDR 加入列表，最多 256 项。CIDR 必须使用网络地址且前缀长度大于 0。入口代理应使用实际看到的来源 IP 覆盖客户端传来的同名头，或将该 IP 追加到最右侧。不要把普通客户端所在的网段列为可信代理。

来自可信代理的 HTTP 和 HTTPS 请求会按出现顺序合并多行 `X-Forwarded-For`，从右向左跳过可信代理，使用遇到的第一个非可信 IP。如果所有地址均可信，取最左侧地址。缺少该头时按对端 IP 计数。只接受不带端口的纯 IP，IPv4 映射地址与对应 IPv4 共用名额。需要检查的部分有非法地址或超过 32 跳时返回 400，随后关闭 HTTP/1 连接或结束相应的 HTTP/2 或 HTTP/3 流。

同一 master 下的所有 worker 合并计算同一 IP 的直连 TCP 或 QUIC 连接和可信代理转发的在途请求。即使此前对该 IP 未设限，reload 启用或收紧限额时也会计入旧代的现有占用。直连连接从接入到关闭占用一个名额，HTTP/2 和 HTTP/3 多路复用不重复占用。可信代理的每个请求（包括流水请求、并发流和未携带 `X-Forwarded-For` 的请求）都在请求头校验通过后、处理请求体前重新取址并申请名额。超限时返回 503，HTTP/1 关闭连接，HTTP/2 和 HTTP/3 只结束该流。HTTP/2 流结束时先归还请求和正文缓冲预算。客户端 IP 名额在 HTTP/1 和 HTTP/2 上保留到响应刷写完成（包括 TLS），在 HTTP/3 上保留到该流的响应得到确认。取消流或断开连接也会释放相应名额。空闲的代理连接不占用客户端名额，仍受 `max_connections`、缓冲预算和超时约束。

在**纯 NAT** 环境中，服务端只能看到共享出口 IP。可用 `max_connections_per_ip_overrides` 为已知出口单独调整限额。上例允许 `203.0.113.8` 在所有代的 worker 上合计保持 256 条连接。此表按最终客户端 IP 精确匹配，最多 256 项，取值范围为 0 到 65536。设为 0 只关闭该 IP 的单独限额。配置例外不会赋予代理信任，也不会提高实例总连接上限。

在 Windows 上，为减少先于客户端首包关闭导致的 TCP 重置，明文 HTTP/1 对暂未收到数据的拒绝连接延迟发送固定 503。每个 worker 最多临时保留 16 个这样的套接字，收到首包或到达 25 毫秒期限后在事件循环中尝试发送并关闭。它们不进入业务处理，也不占用已准入名额。队列已满时立即尝试发送，无法保证对端一定收到。

## 日志系统

模块使用进程私有的WorkerContext.logger，不直接操作日志文件，也不需要全局logger。支持trace/debug/info/warn/error五个等级；默认trace/debug丢弃，info/warn/error输出console（**stderr**，不污染CLI标准输出）。

```toml
[logging]
format = "{timestamp} [{level:<5}] pid={pid} {role} gen={generation} slot={slot} [{target}] {message}"
# directory缺省为系统临时目录下的maia；取消注释可显式覆盖。
# directory = "logs"

[logging.outputs]
trace = ["null"]
debug = ["/dev/null"]
info = ["console", "file:maia.log"]
warn = ["file:warn.log"]
error = ["console", "file:error.log"]
```

每个等级是**精确路由**，不隐含继承到其他等级的输出；数组支持同时输出到多处。空数组也会静音，null、/dev/null、dev/null均表示直接丢弃（不真正打开设备文件，Windows也适用）。缺省字段保留默认值。file:PATH以追加方式打开，不截断已有文件；file只能指向普通文件，不能与PID或当前配置文件指向同一个文件。

Windows 的 PID 和日志路径使用普通相对路径或完整绝对路径，拒绝盘符相对路径、无盘符根路径、设备命名空间、命名管道、保留设备名（如 `NUL.log`）和备用数据流。

文件日志的默认目录为std::env::temp_dir()/maia（例如Linux通常为/tmp/maia，Windows通常为%TEMP%\maia）。logging.directory可显式覆盖此目录；相对directory以**启动工作目录**为基准，directory="."可保留原先按工作目录解析文件名的行为。file:后的相对路径以directory为基准，绝对路径直接使用、不受directory影响。比如file:nested/app.log默认写入系统临时目录下maia/nested/app.log，directory="logs"时则写入启动工作目录下logs/nested/app.log。master打开文件前会**自动递归创建父目录**；仅console/null或空路由不会创建日志目录。Unix上新目录使用0700再受umask约束，不改变既有目录权限；目录创建/文件打开失败会报错，不会悄悄改写到另一个目录。

format支持{timestamp}（UTC ISO 8601毫秒）、{unix_ms}、{level}、{pid}、{role}、{generation}、{slot}、{target}、{message}。PID在记录时获取，不误用fork前的master PID；无generation/slot时显示“-”。用{{和}}输出花括号，用:<N、:>N、:^N控制左/右/居中对齐（宽度1..128），例如{level:<5}。格式保持单行，禁止字面控制字符；动态字段中的控制字符转义。模板上限4096字节，单条记录（含换行）也限制4096字节，超长内容按UTF-8边界截断。

### 统一变量系统与内置 Logging

Logging 是 core 内置服务，不是可选业务 crate，无需在计划、模块元数据或 Registry 中显式注册，也不依赖 HTTP/Echo。所有字段（包括timestamp、level、pid等日志元数据）都在同一个variables::Registry中登记并由同一个resolve接口求值，不再使用任意占位符或日志私有的变量定义/求值旁路；绑定值仅是运行期上下文数据。

配置阶段先注册 core 内置变量，再按业务顺序调用全部 `register_variables` 注册名字/动态 getter；**冻结同一份变量快照之后**，统一验证 Logging 模板和各业务模块的 `validate_variables` 消费者。业务 provider 可以晚于 consumer 注册，不需为了日志调整装配顺序。check 和 reload 校验均拒绝未知变量、重名或非法名字，但**不调用getter、不创建日志目录或文件**。check_with_variables保留这次校验得到的同一份不可变快照，master用它准备logger；Linux worker 继承选中代的注册表和句柄。Windows worker 根据配置快照重新注册变量，复制 master 的日志句柄并核对文件身份。两者均不通过 IPC 传函数或请求数据。

业务模块变量机制示意（这里只展示声明，不是HTTP协议实现；实际HTTP服务由 `maia_module_http::register` 注册，不要再同时注册下面的同名示例模块）：

```rust
use aeg_maia::{config::Config, module::{Module, WorkerContext}, variables::{RegistryBuilder, Scope}};
use std::borrow::Cow;

struct RequestFields { host: String, id: String, path: String }
struct HttpModule;
impl Module for HttpModule {
    fn name(&self) -> &str { "http" }
    fn register_variables(&self, _: &Config, variables: &mut RegistryBuilder) -> Result<(), String> {
        for (name, field) in [("http_host", 0), ("request_id", 1), ("path", 2)] {
            variables.register(name, move |context| {
                let Some(request) = context.get::<RequestFields>() else { return Ok(None); };
                let value = match field {
                    0 => &request.host, 1 => &request.id, _ => &request.path,
                };
                Ok(Some(Cow::Borrowed(value.as_str())))
            })?;
        }
        Ok(())
    }
}

fn request_finished(ctx: &WorkerContext, request: &RequestFields) -> std::io::Result<()> {
    let scope = Scope::new().with_data(request);
    ctx.logger.info_with_context("http", "request completed", &scope)
}
```

业务 crate 的注册入口只注册业务模块，Logging 自动可用。前置工具负责生成调用这些入口的应用；手动调用 core API 时，同样不注册日志服务：

```rust
let mut modules = aeg_maia::module::Registry::new();
modules.register(std::sync::Arc::new(HttpModule))?;
```

上述HTTP模块注册后，可直接配置：

```toml
[logging]
format = "{timestamp} [{level:<5}] [{target}] {message} id={request_id} host={http_host} path={path}"
```

- names区分大小写、ASCII [A-Za-z_][A-Za-z0-9_]*、长度1..64字节。全局重名直接报错；冻结后的Registry没有注册API。
- 未注册变量是配置错误；已注册但当前运行上下文无数据时才显示“-”，显式空字符串保留为空。对齐、单行转义和4096字节上限保持不变。
- getter只在运行阶段、且模板实际引用时调用；禁用等级不求值。同一条记录重复出现的变量只求值一次，新记录重新取值。provider Err/panic导致本条渲染失败，不把错误当成空值；module可处理io::Error，core的report仍使用非递归stderr紧急诊断。
- Scope借用业务对象或普通名字/值；Context/getter通用，不引用Logging，其他消费者也可用ctx.variables.resolve。getter应快速、无日志递归、无阻塞IO，不捕获活跃请求/持锁状态，不能在配置注册阶段执行。
- register_readonly用于只读变量。Logging注册的元数据都是只读；字段便利接口with_fields、*_with_fields保留，但只是统一变量上下文适配器：名字必须已注册，不能覆盖只读变量；最多64绑定/64单条值，同数组内不允许重复。优先级为显式记录值 > 绑定值 > 动态getter > 已注册缺省“-”。
- Registry、getter、Scope、请求对象与logger上下文全部为进程私有。换代成功后新worker/master使用新快照，旧worker继续旧快照；失败回滚不修改活跃代。共享区仍只有业务bytes/原子/锁，不存普通Rust容器。
- 独立 `Logger::open` 仅提供 Logging 内置变量；自定义 provider 需由调用方构建完整变量 Registry，再用 `open_with_variables`。应用 `run` / `check` 自动准备内置日志服务。配置沿用顶层 `[logging]`，不使用 `[modules.logging]`；保留名 `logging` 不能用于业务模块。
- 只有编入并注册 HTTP 的应用才声明十个 HTTP 变量及五个 TLS 上下文变量（`tls_server_name`、`tls_alpn`、`tls_version`、`tls_cipher_suite`、`tls_resumed`）；TCP echo只提供自己的listener上下文，所以这些字段在Echo/生命周期日志仍为-。未编入 HTTP 时引用这些名字会被check作为未知变量拒绝；Logging不会伪造业务值。


### 普通日志调用

```rust
// 在Module生命周期/连接回调内，target使用模块名。
let _ = ctx.logger.info(self.name(), format_args!("started generation={}", ctx.generation));
let _ = ctx.logger.warn(self.name(), "connection limit reached");
// 方法返回io::Result<()>，模块可自行处理输出错误，不必忽略。
```

Logger 可克隆并跨模块线程使用。`enabled(Level)` 可避免为禁用的等级构造消息。配置和句柄由进程私有，master 在创建 worker 前打开文件，Linux worker 继承对应代的句柄，Windows worker 复制对应代的句柄。master 和独立创建的 Logger 同步写入，尝试全部目标并返回首个写入错误。慢设备仍会阻塞这些同步调用。

启用输出的 worker 在 fork 后启动一个写入线程。调用线程在锁外求值变量并渲染单条记录，队列只接收已渲染的文本。每个 worker 最多排队 1024 条，写入线程按 FIFO 每次取最多 64 条，不等待凑满。连续同等级记录合并写入，每次写入不超过 4096 字节。

**队列满时丢弃新记录并返回 `WouldBlock`**。入队成功不代表写入成功。`Logger::dropped_records()` 统计满队列丢弃条数，`failed_batches()` 统计至少一个目标写入失败的批次数。worker 正常退出时最多等待 1 秒排空，超时或强制退出可能丢失未写完的记录。不保证跨进程或跨文件顺序、网络文件系统上的记录原子性或 fsync 持久性。

手动 reload 同时更新日志配置：候选代先验证模板并预打开新输出，失败保留活跃代及原日志；成功promotion后master切换，新的worker使用新配置，旧代排空仍保留旧日志快照。Linux 新 worker 会关闭不属于自身日志快照的继承 fd，避免多次换代积累无用日志句柄。check校验语法/模板及变量注册关系，不求值getter、不创建日志文件或目录，因此不保证输出路径在运行时可打开。失败换代可能留下已创建的日志目录/空文件，不会删除它们以免误删其他进程的数据。当前不自动轮转/压缩，不提供独立reopen信号。

## 配置与换代

完整配置见[示例](examples/maia.toml)。时间字段单位为毫秒。默认值为 workers=2，network_event_batch=512，startup_timeout_ms=5000，drain_timeout_ms=0，kill_timeout_ms=5000，max_draining_generations=2，draining_overflow=reject。
主配置和站点配置都必须是普通文件。每次检查、启动或重载时，master 先解析入口所在目录，再从该目录读取主配置及相对引用的站点文件。可以将整套 TOML 放在同一个版本目录，原子切换目录软链接后执行 `reload`。只切换主文件软链接时，相对引用仍从入口所在目录解析。PID 文件的相对路径仍以启动工作目录为准。

```text
Linux SIGHUP / Windows reload 事件
  -> master重新加载/校验TOML和模块配置
  -> 检查排空代数限制，准备监听资源
  -> 建立新 worker 的控制通道并启动进程
  -> master通过channel发送配置快照，worker不读配置文件
  -> 全部Ready，发送Activate
  -> 全部确认 Activated（新 worker 已能接收 TCP 连接）
  -> 收回需要交接的 UDP 接收权，向旧代发送 QUIT，进入不可回滚阶段
  -> 旧代停止 accept，确认 Quiesced 并开始排空
  -> 旧接收方确认释放冲突地址或退出后，授予新 worker 相应的 UDP 接收权
```

同一协议的不变地址复用监听 socket。TCP 允许两代短暂同时 accept，旧代收到 QUIT 前仍可能接到少量连接。启动、就绪或激活失败时清理新代并保留旧代，无法撤销新代已处理的请求。UDP 按 worker 交接接收权。同一 worker 分到的地址一起等待所有冲突地址释放，其他 worker 可独立接收。QUIC 连接和密钥留在旧进程，已交接地址上的旧流通过 worker 间的直接通道接收数据报。

- **reload 成功仅表示已发出重载请求**，不表示配置有效或换代完成；结果看 master 标准错误日志。标准 Unix 信号和 Windows 自动重置事件都可能合并重复请求；正在启动或已有延迟 reload 时，新 reload 拒绝并记日志，不无限排队。
- reload 只更换运行配置，不能通过 TOML 增删编译进应用的业务模块；未注册的 `[modules.<name>]` 会被拒绝。更换业务模块组合需重新装配、构建并完整重启 master，不是热插件加载。
- `timer.backend` 只能在完整启动时选择；同值可正常 reload，不同值明确拒绝，需完整重启 master，不对 Master 或任何 Worker 迁移 live timers。
- `process.network_event_batch` 指定 Linux worker 每次 epoll 等待最多返回的事件总数，取值 1 到 65536，默认 512。控制和网络事件共用上限。已有事件就立即返回，无需等满批次。上一轮耗时不改变下一次等待的上限，未返回的就绪事件留在内核，已取出的事件全部分发。调大此值会增加每个 worker 的事件缓冲区占用，reload 后由新一代 worker 使用新值。详见 [Linux worker 限批与截止积压复测](docs/http-proxy-linux.md#http-proxy-recovery-linux)。
- startup_timeout_ms 限制模块启动及 Ready/Activated 握手。即使 drain_timeout_ms 为 0，退役时仍在启动的补拉进程也受原启动期限约束，直到确认激活或停止接收。
- QUIT 入发送队列时标记主动退役，之后不补拉，即使发送或排空中异常退出。
- drain_timeout_ms=0：无限排空，不自动 terminate，也不触发 kill 倒计时。
- Linux 排空超时后发送 SIGTERM，等待 `kill_timeout_ms` 后仍未退出再发送 SIGKILL。退役 worker 关闭控制通道时，若仍有未读的成员变更通知，master 可能先遇到连接重置或写入失败。master 会读取已排队的确认消息，只有收到 `Quiesced` 后才等待 waitpid 的退出状态，并保留 `kill_timeout_ms` 兜底。活跃 worker 或未确认退役的 worker 异常断开仍按故障处理。
- 达到 draining 上限时，reject 拒绝 reload；terminate_oldest 强制终止最老的必要数量排空代，**确认退出后**才继续建立新代。强制策略可能丢连接。
- 监听地址可增删。旧 worker 在 QUIT 时移除 TCP 监听，master 收到 Quiesced 确认后可释放不再使用的 TCP 监听。旧 worker 保留 UDP 句柄以继续发送数据报，未交接的 QUIC 地址还可接收在途请求数据和 ACK。每代保留独立的监听归属计划，路由变更不改变旧连接所属模块。
- 更改 `pid_file`、`memory.shared_bytes`、`memory.region_bytes` 或[跨代共享区](#跨代共享区)的名称、大小、顺序，需完整重启 master。HTTP 在预留容量内增删监听、调整限额或更换上游配置可直接 reload。
- Linux 上 Stop 发送 SIGQUIT，所有代优雅排空；SIGTERM/SIGINT 对 master 表示快速停止，按 kill_timeout_ms 兜底。停止阶段不 reload、不补拉。
- master 正常结束回收所有直属 worker；Linux 使用 PDEATHSIG，Windows 使用 Job Object 清理 master 异常退出时遗留的 worker。

### 进程表与补拉

表项身份为 `slot + generation + incarnation + pid`。活跃代 worker 意外退出时：

1. 通过 Linux waitpid 或 Windows 进程句柄确认退出，通知其他 worker 删除旧 incarnation 的 peer 身份元数据；控制通道 EOF 不能单独作为退出依据。
2. slot 的滑动时间窗口记录失败次数，指数退避：默认100ms起、上限5000ms、60秒窗口最多5次补拉。
3. 创建控制通道并启动新 worker，复用原 slot、保持原 generation，提升 incarnation。
4. 向其他 worker 发送不带 FD 的 AddPeer 更新身份元数据；补拉进程也完成 Ready/Activate。

超过上限后 slot 停用并记日志，不无上限重试；人工 reload 可新建完整一代。max_retries=0 禁用补拉；启动失败同样消耗预算；主动排空代不补拉。

## IPC 与内存

### 通信 fd

本节介绍 Linux 的描述符和信号机制。Windows 的对应机制见 [Windows 运行方式](#windows-运行方式)。两端使用相同的 v5 控制帧和 peer 数据格式。

worker 在 epoll 报告控制通道就绪后才接收消息，每轮优先处理最多 64 帧，剩余帧由水平触发事件继续唤醒。Linux 的 `Channel::recv` 每个接收线程复用一组 256 KiB 帧缓冲和辅助数据缓冲，同一线程上的多个通道共用这组缓冲。

master 与 worker 使用非阻塞 Unix SOCK_SEQPACKET socketpair 和 epoll。外部配置仍为 TOML。[控制协议 v5](src/ipc.rs) 使用 20 字节小端头（magic、version、kind、payload_len、fd_count、保留位），头与 payload 合计最多 256 KiB。Init 配置快照在 `workers` 之后用一个小端 u64 编码 `network_event_batch`。快照保留定时器后端标记，并按顺序用两个小端 u64 编码 `shared_bytes` 和 `region_bytes`。`UdpOwnership(bool)` 控制帧使用类型 10，载荷为一个字节，0 收回、1 授予全部 UDP 接收权。`UdpRelease(indices)` 使用类型 11，传递严格递增的监听索引，worker 完成按地址释放后原样回执。若优雅停机与接收权交接重叠，类型 12 的 `QuitAwaitUdp` 要求已提交的新接收方先停止接纳请求，等旧代释放监听后只为旧 QUIC 流转交数据。这些消息均不携带 FD。共享映射由 fork 继承。控制帧不传递映射内容、定时器对象、TimerId、节点或回调。

协议分别编码固定宽度整数、布尔和枚举标记、带长度前缀的 UTF-8 字符串、路径及有界递归 TOML 值。模块配置保留整数、浮点和日期时间等类型，拒绝 nan 和 inf，编码不依赖 Rust 结构体布局、指针或主机字长。单集合最多 4096 项，整帧 TOML 最多 8192 个节点，嵌套深度最多 32 层，超限直接报错。

InitFrame/WorkerIdentity、RemovePeerFrame/PeerKey、FailureFrame 和 FrameHeader 封装相关字段。解码拒绝错误的 magic、版本或类型、非零保留位、异常长度、尾随字节、无效 UTF-8、过深嵌套、重复键和错误的 FD 声明。所有运行时控制消息（包括 AddPeer）必须携带 0 个 FD。Channel 核验实际收到的 FD 数，遇到解码、截断或数量错误就释放 OwnedFd。v1 到 v4 控制帧及旧 JSON 帧都会被拒绝。

worker 在 fork 后从 master 继承 peer 身份快照和各槽位最近一次确认退出的启动序号，运行中通过不带 FD 的 AddPeer/RemovePeer 更新目录。`WorkerContext::incarnation` 标识本次启动，`PeerDirectory::reaped()` 只记录 master 确认的退出。单凭 peer 目录中没有某个身份，无法判断它已退出。每个worker仅保留自己的master-worker控制端，不建立两两socketpair网格，也不借用其他worker的channel。退出/补拉通知带incarnation，避免slot复用后的旧通知误删新身份；peer目录仍覆盖活跃代与排空代。核心管理控制fd与跨worker共享监听fd；连接fd由worker侧Acceptor接受或Connector主动创建，再交给模块安全I/O包装。业务不直接调用raw socket接口，master不是所有网络FD的创建者。

PeerDirectory 只提供身份元数据，直接业务消息由 `WorkerContext::peer_transport` 提供。每个 worker 独占一个非阻塞 Unix datagram 抽象地址邮箱，地址包含每个 master 的随机命名空间及 slot/incarnation。master 在 fork 前创建本次邮箱，fork 后关闭自己的副本。发送方直接投递目标 worker 的邮箱，master 不转发、不接收业务 payload。worker 将邮箱接入自己的 epoll，每个 worker 只额外持有一个数据邮箱 FD。控制帧出站遇到 WouldBlock 时排队重试。peer 身份更新使用控制协议 v5，不携带 FD。**peer 业务数据帧的独立协议保持不变**。底层 Channel 保留通过 sendmsg 辅助数据 SCM_RIGHTS 传递 FD 的能力。
master 对每个 worker 的待发控制队列同时限制为 1024 帧及 1MiB 编码字节（含帧头）。正常背压保留队首和 FIFO；触限前先尝试发送并重检预算，避免把批量拓扑更新误判为拥塞。真实背压下仍超过任一上限则记录原因、清理该队列并 SIGKILL 不可达 worker，等待 waitpid 后按原补拉/退役策略处理，不静默跳过生命周期消息，也不停止其他 worker。该限制不改变 worker 间直连业务消息的独立数据通道。

模块调用`ctx.peer_transport.try_send(&target, module_name, payload)`，由目标模块的`Module::on_peer_message(PeerMessage, &WorkerContext)`处理；`PeerMessage.sender`给出经检查的源身份。应从当前`ctx.peers.peers()`选择完整目标，不要只保存slot：补拉或跨代后，陈旧身份不能静默投递给新进程。数据帧独立于控制帧，携带完整源/目标身份和模块名；Linux接收端核对内核SCM_CREDENTIALS中的发送PID、当前peer目录及目标身份。未知/失效源、错误目标、畸形或截断帧及意外传入FD会被拒绝；意外FD被关闭。

单条payload最多`peer::MAX_PEER_PAYLOAD`（16KiB），模块名最多256个UTF-8字节。发送是原子、非阻塞的，不建立隐式用户态队列：WouldBlock时由模块保存有界待发送状态并在后续tick重试，不要让它作为tick错误退出整个worker。成功仅表示本地内核接收该数据报，不保证对方已执行回调或业务成功；接收方退出、peer拓扑与数据到达顺序等可能导致消息无法处理。业务需要ACK、超时、幂等或重试时自行定义，不提供持久化、恰好一次或自动RPC。每轮最多处理16条数据消息，先处理控制消息，避免业务邮箱持续繁忙饿死生命周期。

peer回调在排空期间仍可执行，模块应停止发起不必要的新请求，但保留在途回复所需资源；通过`is_drained`计入未完成peer任务，并在stop中终止自己的线程/重试队列。默认回调拒绝消息；回调返回错误仅记录该消息失败，不直接终止worker。事件总线仍只在单个worker内同步发布，不是此跨worker数据通道的替代品。

每次建代在fork前保守预检RLIMIT_NOFILE，低限额时拒绝候选代并保留活跃代。上限256 worker是配置校验边界，不承诺任意nofile下均可并存多代；master的峰值还包括各worker的控制端和fork前临时复制的listener fd，但不再有peer fd复制。部署时应随worker数量、监听数及draining上限提高nofile。

这些是同一应用内的可信worker，不是互不信任插件间的安全边界。数据邮箱检查内核PID和worker身份以排除陈旧/无关来源，但不声称隔离同进程内的恶意Rust模块；也没有加密或业务授权。控制通道本身不提供模块级消息鉴权。

### 私有内存池

BufferPool 在 worker 启动后创建，不在 master 建带锁缓存。2次幂分桶，RAII 归还时清零整个桶，限制**空闲缓存字节**并周期清理过期项。默认8MiB缓存、30秒 idle；缓存不是内存预算，不限制业务分配及正在使用的缓冲。回收将内存归还分配器，但分配器可能保留页，**不保证 RSS 立即下降**。

### 跨代共享区

Linux master 在首次 fork 前创建一块 `MAP_SHARED | MAP_ANONYMOUS` 映射。Windows master 创建命名文件映射，worker 启动时通过名称打开。**所有 worker 使用同一块映射**，包括只有一个 worker 的部署、补拉进程、reload 创建的新代和正在排空的旧代。完整重启 master 会重建映射并清空数据。

模块通过 `Module::shared_regions` 声明 `RegionSpec { name, bytes }`，Registry 为名称添加 `module::` 前缀。worker 通过 `ctx.shared` 访问这些区域。名称、大小和顺序在 master 生命周期内固定，各代可按相同偏移读写数据。

```toml
[memory]
shared_bytes = 1048576
region_bytes = 1048576
```

| 参数 | 默认值 | 用途 |
| --- | --- | --- |
| `shared_bytes` | 1 MiB | 映射的基础空间，至少 4096 字节，包括 Accept Mutex 和原子计数槽。 |
| `region_bytes` | 1 MiB | 所有模块的具名区域共用的额外预算，包括区域锁及对齐开销。只在没有具名区域时才可设为 0。 |

映射大小为 `shared_bytes` 加上具名区域实际所需的额外空间。Linux 和 Windows 的 `check`、启动和 reload 都会检查布局。任一参数变更都需完整重启 master。旧配置中的 `generation_shared_bytes` 仍可作为 `region_bytes` 的别名，两者请只写一个。升级时请按下述容量要求核对旧值。

#### HTTP 容量规划

注册 HTTP 模块时就预留准入表和上游状态池。即使最初没有 HTTP 监听，也可以在 reload 时启用。两者与其他模块共用 `region_bytes`，实际 HTTP 请求和响应缓冲仍在 worker 进程内，单独受 `max_buffer_bytes` 限制。

- `http::admission` 的容量为 `C = min(floor(region_bytes / 128), 131072)` 条记录。表在 Linux 占 `48 + 72 × C` 字节，在 Windows 占 `56 + 72 × C` 字节（含共享 IP 哈希种子），另计锁和对齐开销。每条 TCP 或 QUIC 连接占一条记录，每个 HTTP/2 或 HTTP/3 在途请求流再占一条。所有代共用这张表，reload 后旧代的连接和流仍占用记录。
- 启用 HTTP 监听时，`check` 要求 HTTP/1 满足 `max_connections ≤ C`，HTTP/2 和 HTTP/3 均满足 `max_connections + max_concurrent_streams ≤ C`。同时启用 HTTP/2 和 HTTP/3 时，两者共用流记录，按同一上限检查一次。无监听时仍预留共享区，跳过容量检查。
- 准入表为连接预留 `max_connections` 条记录，HTTP/2 和 HTTP/3 在途请求流合计最多使用 `C - max_connections` 条。默认 `C = 8192`，预留 1024 条连接记录后，可用流记录为 7168 条。每个 worker 有共享的 WebSocket 上游连接时，还会从中占用一条记录，汇总这些连接的缓冲。无可用记录时，新建的 WebSocket 上游连接由单个会话独占并计费。流记录耗尽时，HTTP/2 用 `REFUSED_STREAM`、HTTP/3 用 `H3_REQUEST_REJECTED` 拒绝新流。提高 `max_concurrent_streams` 不会增加共享区的流记录总数。
- `http::upstream_pool` 使用 `region_bytes` 的 3/8，默认 384 KiB。被路由引用的多节点组和显式开启健康检查的单节点组使用该池。每个使用该池的 worker、每个不同的组和组内每个节点各占一个 104 字节的块。多条路由引用同一[命名组](#命名上游组)只计一组，内联代理按路由分别计算。
- reload 时请为并存的 worker 和不同版本的上游配置留足空间。新旧代优先复用相同的组。仍由存活进程使用的组会保留，旧进程退出后才可回收其独占的空间。若候选代没有足够空间启动，master 保留原活跃代。

准入表记录连接和流的归属、IP 计数、保留的缓冲容量和拒绝告警计数。持锁进程异常退出后，其他 worker 从完整记录重建索引。master 确认退出后，存活或补拉的 worker 按槽位和启动序号分批归还配额，禁用自动补拉时也能回收。只有申请新额度时遇到锁竞争或尚有待归还的额度，才在快速尝试后继续让出 CPU 并重试。同一 worker 相邻两次刷新之间共用 2 ms 的额外重试软预算。查询可用缓冲、缩减占用、释放连接或流槽时，单次操作最多探测一次共享锁。未能立即完成的退款在本地排队，共享表仍保留原有扣款。真实超限直接拒绝，共享区故障交给 worker 错误处理。重试耗尽仍拒绝新增占用。重试只涉及准入表，不会重发上游请求。

HTTP/2 新流登记若因共享表繁忙而未执行，且该连接已登记的缓冲额度足以保留未读帧，worker 会先处理其他工作，再按原顺序重试。每个新流最多延后 4 个调度轮次，各轮仍共用该 worker 的 2 ms 软预算。延后期间不重复扣减帧、流或 HPACK 速率额度，不重置读超时。真实流配额耗尽时立即返回 `REFUSED_STREAM`。持续繁忙或无法在已有额度内保留帧时也会拒绝新流。

HTTP/3 新流同样只在共享登记尚未执行时延后，最多重试 4 轮。等待期间由 QUIC 对接收数据计费并保留首次到达时间，流量限制只统计一次。排空、配额耗尽或重试用尽时拒绝该流。同轮完整处理的 HTTP/3 请求头无需单独登记，异步响应和未收齐的请求仍须在跨轮前完成登记。

出现登记失败时，worker 每秒最多汇总一次 `HTTP reservations refused`。其中 `admission_busy` 统计繁忙导致的申请失败，`buffer_limit` 统计共享表拒绝的缓冲增额。两者均按申请次数计数。HTTP/2、HTTP/3 延后操作分别按秒汇总到 INFO 日志的 `h2_deferred`、`h3_deferred`，同一流可计多次，最终成功的流也可能触发此计数。连接和 IP 容量限制仍独立生效。多 worker 反代回归场景及测试结果见[反代与短响应复测](docs/http-proxy-baselines.md#http-proxy-retest)。

### 共享区访问与恢复

共享区只存同步原语、原子和模块定义的业务字节。原子槽支持顺序一致的 `load`、`store` 和 `fetch_add`，至少保留计数槽 0。worker 上下文、连接、Rust 容器、指针、普通 Rust Mutex 和名称偏移元数据保留在各进程内。

Windows 的 `RegionGuard::set_hint` 可在锁内发布一个非零 `u32` 提示值，写入 0 或再次调用 `with_bytes` 会清除它。`SharedMemory::region_hint` 无需申请内核互斥量即可尝试读取，结果可能已经过期。该值放在原有锁的填充空间，不占用应用原子槽。HTTP 用它估算缓冲余量，按每一代的预算分别计算。提示不可用、用量无法编码或本 worker 有待归还的额度时回到锁内查询。实际增额始终在锁内重新核算。

Linux 上每个业务区独立采用 PTHREAD_PROCESS_SHARED + PTHREAD_MUTEX_ROBUST：try_region在竞争时返回None；guard仅通过HRTB闭包with_bytes访问业务字节，借用不能逃逸闭包（不提供Deref或切片getter），避免robust持有线程死亡与泄漏guard组合产生安全Rust别名。业务schema/版本/编码由模块实现。持有者死亡后新guard的owner_died=true，模块修复或清零后必须make_consistent；不修复就释放会使该区域ENOTRECOVERABLE，核心不会擅自修复业务数据。每锁额外的共享原子终态标记保证poison后稳定报错，也规避部分glibc在重复trylock时返回Busy的缺陷。guard绑定获取线程，不能Send/Sync。pthread ownerdeath只覆盖未解锁的持锁线程实际死亡；Rust panic若先展开并正常解锁，不自动报告EOWNERDEAD，也不回滚半写数据。模块需自行用版本/提交标志保证业务一致性，锁不是事务。Accept Mutex不保护业务数据，因此owner死亡时core可直接恢复其一致性。

master 自己不获取这些锁。持有 guard 的进程不得 fork，也不能把 master 中的锁或 guard 带进子进程。**其他 worker 持锁时 master 照常可以 fork**，新 worker 继承其他 worker 正在使用的同一块映射。

**当前不是通用消息队列或跨进程堆。** 多槽消息布局、通知、容量/满队列策略和崩溃一致性需要你按业务确定，模块可在这层基础上扩展。原子槽安全不代表多字段更新是事务；进程可能在两次 store 间崩溃。共享区要求 Linux 或 Windows 目标支持 64 位原子操作。完整重启master会重建共享区，不持久化数据。

## 验证

根 Cargo 清单只面向 core；`cargo test` 不会自动测试独立业务 crate 或构建应用。默认还包含自带 Probe 的独立 `peer_runtime` 和 `timer_runtime`（Linux 和 Windows 均运行真实进程）；需要装配产物的回归受 `runtime-tests` 测试 feature 控制，此 feature 不是业务模块选择开关。

```sh
# core 单元/文档与默认测试目标
cargo test --all-targets
cargo test --doc
# 独立业务模块和前置工具
cargo test --manifest-path modules/http/Cargo.toml
cargo test --manifest-path modules/echo/Cargo.toml
cargo test --manifest-path tools/maia-build/Cargo.toml
```

Linux 上的完整运行期测试需要默认装配、HTTPS 装配、`openssl` 和 `curl`。常规测试包含 HTTP/2 明文、ALPN 和代理回归。HTTP/3 互操作测试在 CI 的独立 Linux 任务中运行。本地需要支持 HTTP/3 的 curl，按下方命令单独执行。

```sh
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/https.toml --output-dir target/assembled/https --release
export AEG_MAIA_TEST_BIN="$PWD/target/assembled/default/target/release/aeg-maia"
export AEG_MAIA_TLS_TEST_BIN="$PWD/target/assembled/https/target/release/aeg-maia"
cargo test --features runtime-tests --all-targets

# curl --version 显示 HTTP3 时，单独运行 HTTP/3 证书验证、重载、大文件下载和上游提前响应测试
cargo test --features runtime-tests --test https_runtime http3_verified_reload -- --ignored

# 可选，用独立 Go 客户端和上游验证 HTTP/3 WebSocket 回显、跨版本反代、握手拒绝和双向数据
mkdir -p target/ws-run
go build -C tools/http-load -mod=readonly -o ../../target/ws-run/ws-connect ../../tests/common/websocket_connect.go
cargo test --locked --features runtime-tests --test https_runtime websocket_connect -- --ignored --nocapture

# 可选，单 worker 回环对照默认设置与关闭 TCP_NODELAY 时每批 1、2、16 个请求的延迟中位数
cargo test --release --features runtime-tests --test http_runtime small_response_pipeline_latency -- --ignored --nocapture
```

在 Windows 上完成上面的默认 Release 装配后，可以直接验证进程换代、IPC、崩溃恢复、共享限额、代理、静态文件、TLS、HTTP/2 和 UDP 交接。最后一条额外测试需要 PowerShell 7.4 以上以及支持 MsQuic 的 .NET 环境，会强制使用 HTTP/3。

```powershell
$env:AEG_MAIA_TEST_BIN = (Resolve-Path "target/assembled/default/target/release/aeg-maia.exe").Path
cargo test --locked --features runtime-tests --all-targets
cargo test --locked --features runtime-tests --test windows_runtime -- --ignored --exact tls::verified_http3_get_over_msquic_before_and_after_reload
```

各平台的专有回归需要在对应系统执行。交叉编译只检查构建。

`--locked` / `--offline` 的可复现构建、各 crate 格式与 Clippy 检查说明见[开发指引](<docs/module-assembly.md#验证与交付>)。本节是验证步骤，不表示本轮已经全部执行或通过。

下面两段为此前版本的历史结果，不代表本轮 intrusive 双后端 / Master 监督定时器已通过验证；本轮结果以最终交付记录为准。

此前六项审查修复实测：Windows core 143 项、HTTP 95 项、Echo 4 项、装配 CLI 4 项及 core 文档 4 项通过；装配工具 3 项输出解析、10 项清单/锁、4 项路径防误写回归及 1 项真实离线 Cargo 外部依赖集成通过。WSL2 Linux / musl 实际执行 core 196 项（8 线程重复 5 轮）、HTTP 95 项、Echo 4 项、装配 CLI 4 项、35 项进程集成、13 项 HTTP 集成及独立 peer 场景通过；装配工具另实跑 3 项输出解析、10 项清单/锁和 5 项 Unix 路径回归。HTTP 无新字节探针的重复解析分配从每 tick 134 次降为 0，HEAD 417 错误响应实测不再发送 body。默认装配 Windows/Linux debug 构建、各工程格式和 Clippy 检查通过；GNU 仅交叉检查，未执行 glibc 产物，Linux 的 Cargo 离线外部依赖集成未执行。

模块装配阶段的历史实测（不代表本次修复重跑）：Windows core 143 项、HTTP 87 项、Echo 4 项、装配 CLI 4 项及 core 文档 4 项通过；装配工具 3 项输出解析单测、10 项清单/锁回归和 1 项真实离线 Cargo 外部依赖集成通过。在 WSL2 Linux / musl 中实际执行 core 190 项、HTTP 87 项、Echo 4 项、装配 CLI 4 项、33 项进程集成、11 项 HTTP 集成及独立 peer 场景通过。默认组合 Windows release、HTTP-only/core-only 构建与配置 check、锁定离线重建，以及环境/配置隐式目标的实际产物路径验证通过。各工程格式与 Clippy 检查通过；这些 Linux 结果不是 GNU/glibc 运行结果，Windows 也未执行 Linux 专有后端。

<details>
<summary>拆分前的历史验证边界（不代表本轮结果）</summary>

此前 HTTP 版本记录了 Windows 单元/命令/文档测试、Windows 与 Linux musl release 构建及配置 check；并曾在 WSL2 Linux 6.18.33.2 中实际执行 musl 库测试、多进程/HTTP 集成和 worker 直连消息回归。它不是 GNU/glibc 运行结果，也不是当前独立 crate / 装配工具改造的验证。当前轮次的测试命令、平台和结果应以最终交付报告及 CI 为准。

</details>

## 尚未扩展

动态库模块、通用可靠共享内存消息队列、模块依赖排序、CPU亲和性/降权/资源硬限制、监控导出和日志轮转。上述内容没有擅自加入首版。
