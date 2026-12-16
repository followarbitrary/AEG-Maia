# AEG Maia

Rust **stable / Edition 2024** 薄核心模块系统，不使用 Tokio。根 package `aeg-maia` **只提供 library crate `aeg_maia`**（含公共 `cli::main(registry_factory)`），不内置业务模块或应用 binary。独立业务 crate 由前置工具按显式清单组装成 `aeg-maia` 可执行程序；Logging 是 core 内置服务，不参与业务模块选择。

> 当前实现 Linux 后端。Windows 可编译配置、事件、模块抽象和私有内存池，并执行 check；进程运行、共享映射和控制命令明确返回不支持，不伪装为已实现。

## 构建与运行

在仓库根目录执行。构建工具和业务模块是独立 crate；根目录 `cargo build` 只构建 core，不会生成应用程序。完整的新模块开发、清单格式和构建选项见[模块开发与编译装配](<docs/module-assembly.md>)。

```sh
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
./target/assembled/default/target/release/aeg-maia check -c examples/maia.toml
./target/assembled/default/target/release/aeg-maia run -c examples/maia.toml
# 另一个终端；reload只发送SIGHUP，不读取候选配置
./target/assembled/default/target/release/aeg-maia -s reload
./target/assembled/default/target/release/aeg-maia -s stop
# 完整停止master并等待，再在当前前台启动，不是平滑reload
./target/assembled/default/target/release/aeg-maia -s restart -c examples/maia.toml
```

Windows 对应程序名为 `aeg-maia.exe`，支持 `check` / `--help`；不支持的进程运行与控制命令明确报错，不要把编译成功或跳过的 Linux 测试当作运行期验证。上例 `--release` 位于 `--` 后，选择的是**组装应用**的构建模式。

| 构建计划 | 有序业务注册组 |
| --- | --- |
| [default](<builds/default.toml>) | HTTP，然后 Echo（含 `echo` / `echo_secondary` 两实例） |
| [http-only](<builds/http-only.toml>) | 仅 HTTP |
| [https](<builds/https.toml>) | 仅 HTTP（通过内部 TLS 适配启用 HTTPS） |
| [core-only](<builds/core-only.toml>) | `modules = []`，仅 core / 内置 Logging |

工具不默认选择业务模块，也不按名称排序、补依赖模块或由 core 限制业务组合。业务注册组顺序完全来自计划或重复 `--module` 参数；Echo 两实例是一个注册组，编译者不能据此控制组内实例顺序。模块的 Rust 依赖写在自己的 Cargo 清单中，业务依赖不会反向加入 core。**构建计划决定编译进哪些模块；运行配置只配置已有模块，reload 不能增删编译模块。**

前台运行，不自行 daemonize；可由 systemd / 容器管理。默认配置路径为 `maia.toml`。相对 PID 路径以**启动时工作目录**为基准，不是配置所在目录；控制命令用 `-p PATH` 选择 PID 文件。
多个实例必须使用不同 PID 文件和监听地址。PID 文件采用独占 flock，子进程关闭继承锁 fd。**PID 文件退出后保留，不手动删除运行中的 PID 文件**；未锁的陈旧文件不能用于发送信号，restart 通过锁是否释放判断退出，避免 PID 僵尸与复用问题。
master 在发布 PID 前已屏蔽并接管控制信号，因此启动期收到 reload 不会触发 SIGHUP 的默认终止动作；PID 可见仍不代表 worker 已就绪，正在建代时的 reload 按后文规则处理。

[Echo crate](<modules/echo/Cargo.toml>) 提供有界非阻塞 TCP 行协议演示模块，只有选择其注册组的应用才包含它。向监听端口发送一行文本，可观察响应中的 generation、slot、pid、shared，便于验证换代和共享计数器。现有连接在 QUIT 后继续处理，客户端关闭后排空；因此无限排空时长连接可以让旧进程一直存活。

## 边界与结构

- [库入口](src/lib.rs)：对外库入口与配置检查。
- [配置](src/config.rs)：严格 TOML、默认值和校验；拒绝未知字段/模块名。
- [模块](src/module.rs)：显式注册表、生命周期、WorkerContext、PeerDirectory。
- [事件](src/event.rs)：worker 内同步总线；快照发布、回调不持锁，可重入。
- [定时器](<src/timer.rs>)：Master / Worker 各自私有的 intrusive 时间轮或红黑树；Master 监督进程生命周期，Worker 执行业务定时任务，均由各自事件循环驱动。
- [内存](src/memory.rs)：worker 私有池、模块共享数据区、原子槽及robust进程共享锁。
- [变量](<src/variables.rs>)：配置期注册的统一变量表、不可变快照与运行期Context/Scope动态求值。
- [日志](<src/logging.rs>) 是 core 内置服务，按等级路由到 console、file 或 null。master 同步写入，worker 使用进程私有的有界队列批量写入。
- [网络接口](<src/net.rs>)和[worker acceptor](<src/process/acceptor.rs>)：全局监听需求、被动Acceptor与worker私有主动Connector，统一Connection I/O能力。
- [二进制控制帧](<src/ipc.rs>)：版本头、类型化payload、显式定长数值/有界变长数据编解码。
- [Linux后端](src/platform/linux.rs)：socketpair、SCM_RIGHTS、epoll、signalfd。
- 进程监督器：[master](src/process/master.rs)、[worker](src/process/worker.rs)、[协议](src/process/protocol.rs)，不实现业务协议。
- [公共 CLI](<src/cli.rs>)：参数解析及 `cli::main(registry_factory)`，不引用具体业务模块。
- [前置装配工具](<tools/maia-build/Cargo.toml>)：Cargo 解析应用依赖图前生成独立 workspace、应用 Cargo 清单、入口和有序装配记录；不改根清单。
- [HTTP crate](<modules/http/Cargo.toml>) / [Echo crate](<modules/echo/Cargo.toml>)：各自拥有 Cargo 清单、模块元数据与业务依赖。

master 是**单线程**，只做配置、监听资源、进程表与生命周期协调；每个 worker 加载相同的注册模块。master 直接 `fork` 后进入 worker Rust 逻辑，**不 exec、不启动另一个 binary，也不用线程冒充 worker**。每次 fork 前检查 `/proc/self/task`，需要 Linux procfs。

### 模块生命周期

```text
master: 按装配顺序注册业务模块 -> validate -> listener_plan/shared_plan
         -> 注册core内置变量 -> register_variables(全部业务provider) -> freeze
         -> 统一验证Logging/业务consumer
         -> 准备日志/监听socket/共享映射
         -> 私有timers监督startup / drain / kill / restart backoff
worker: fork后创建独立timers -> start -> Ready -> Activate(注册epoll)
        -> epoll监听事件 -> Accept Mutex -> accept -> 释放锁 -> on_connection
        -> timers(到期回调) -> tick(存量业务)
        -> QUIT(移除监听事件) -> quiesce -> timers/tick -> is_drained -> stop -> timers.shutdown
```

模块 trait 为 `Send + Sync`，但这不等于 fork-safe。构造器、名称查询、validate、register_variables、validate_variables、listeners、shared_regions 是 master 侧纯声明操作，不能创建 socket/运行资源/后台线程，不得带着已持有的锁跨 fork。start 仅创建worker私有业务状态、事件订阅及必要线程，stop 必须释放资源并join模块线程。worker回调应有界、非阻塞；慢回调会阻塞该worker的控制处理。监听fd事件与accept统一由core epoll处理，HTTP 明文和 TLS 连接都注册到核心 reactor。明文读写由就绪通知驱动，TLS 的握手与密文收发由核心推进。模块在 tick 中有界处理业务协议。

### 监听资源归属

模块通过 `listeners(&Config) -> Vec<ListenerSpec>` 申报名称和地址，Registry生成带模块归属的ListenerBinding计划；这些声明表示跨worker共享、具有全局生命周期的监听资源，master只负责其socket/bind/listen与跨代复用；这不表示master创建所有网络FD。accept产生的连接和Connector主动连接都属于对应worker。不同模块或同模块重复绑定同一地址，以及同端口/同IP族的wildcard重叠，check即拒绝，不偷偷加入共享端口分流。IPv6监听设置v6only，IPv4/IPv6分开。

worker继承监听fd并统一注册epoll。Activate后才能accept；QUIT先移除监听事件，再调用quiesce，陈旧就绪事件也不再accept。Accept Mutex跨worker和跨代共享，仅覆盖每次最多16条accept的有界批次，**业务回调前释放**，也不在锁内进行日志IO；accept遇到fd/内存资源压力时，当前worker对应监听暂停epoll 100ms后重试，避免LT忙转。模块通过 `on_connection(listener_name, AcceptedConnection, &WorkerContext)` 接管已设为非阻塞的连接；业务没有全局监听fd、原始bind/connect/accept或底层socket提取API，但可通过ctx.connector发起worker本地连接。单连接回调拒绝只记日志/关闭连接，不视为整个worker失败。

WorkerContext、事件总线、定时器、线程/连接状态、内存池和进程表全部为进程私有；ctx中的共享区句柄指向映射，并不表示ctx/Arc存储在共享内存里。模块不得绕过maia接口直接创建socket（这是模块开发契约，不是对恶意Rust代码的OS沙箱）。默认所有注册模块参与生命周期；业务排空判定由模块实现。

当前统一网络接口覆盖TCP共享监听、Acceptor接收连接以及Connector主动连接；UDP、Unix socket、worker私有监听与DNS尚未扩展，不应由业务自行创建来绕过资源所有权。示例里的process.listen仅作为主echo模块的兼容需求模板，core不直接读取它来绑定；允许空列表。各模块可使用自己的modules.<name>.listen。

### Connector：worker本地主动连接

Connector是核心网络能力，不依赖HTTP/Stream/Mail。模块在fork后的start、连接回调或tick中发起请求，保存Connecting并在后续有界tick中poll；不自己实现非阻塞socket/connect/SO_ERROR逻辑。master不会创建、传递或持有这些外连FD，取消/失败/超时/Drop由worker本地释放。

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

- RemoteEndpoint、ConnectOptions、ConnectRequest封装地址/超时/选项，不直接暴露socket或raw FD。地址仅接受数字IP，拒绝未指定地址及port0，不做同步DNS。
- socket在connect之前设为nonblocking；poll只做零等待就绪探测，结合SO_ERROR与peer确认，不把SO_ERROR==0误判为已连接。超时使用单调时钟，默认5秒；回调不应循环忙等。
- Connection统一Read/Write与地址查询；AcceptedConnection、ConnectedConnection是相同安全I/O能力的兼容别名，通过ConnectionOrigin区分来源，不允许提取/克隆底层socket。
- 当前Connector尝试由模块tick驱动，不声称已自动接入核心epoll外连事件派发；完整业务协议读写/重试/连接池仍归模块。排空时停止发起新工作，并自行决定现有尝试取消或完成。

## 定时器：进程私有双后端与公共接口

core 公开 `aeg_maia::timer::{TimerBackend, TimerService, TimerId, TimerError, DispatchBudget, DispatchStats}`。`TimerBackend::{Wheel, RbTree}` 是两种**生产后端**：`TimerService::new()` / `default()` 选择 Wheel，`TimerService::with_backend(backend)` 显式选择，`backend()` 查询构造时的选择。模块直接使用 `ctx.timers`，不需注册定时器模块或创建线程。Windows 可独立使用和测试两种队列；Master / Worker 进程运行仍只支持 Linux。

```toml
[timer]
backend = "wheel" # 默认；改为 "rbtree" 选择生产红黑树
```

该顶层配置对应 `Config.timer.backend`，不是 `[modules.timer]`；只接受小写 `wheel` / `rbtree`。Master 创建私有服务，仅监督 Pending 代 startup、活跃代补生 worker startup、非零 drain 超时、TERM 后 kill 超时及 restart backoff。每个 Worker 在 fork 后按配置快照创建全新服务，仅处理本进程业务定时器；新旧代、不同 worker 与 Master 互不驱动对方队列。**TimerId、节点、回调与 action inbox 不通过 IPC 或共享内存传递**；配置快照只传后端选择，进程管理仍用既有控制 IPC / 信号。切换后端必须完整重启 Master；不同 backend 的 reload 明确拒绝且保留活跃代，不迁移 live timers。同 backend 正常 reload。完整职责与测试方法见[定时器运行时设计](<docs/timer-runtime.md>)。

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
- **派发与延迟**：到期维护、回调或模块可立即继续的工作使下一次 poll 零等待，让业务tick与定时器分轮推进。正常等待保留既有10ms上限，并向上取整为epoll毫秒。软耗时在每次迁移/回调前检查，无法抢占正在执行的回调、析构、锁等待或OS调度；既不保证整次派发硬性小于1ms，也不保证HTTP尾延迟。预算降低连续占用，但会增加定时器过载时的触发延迟和总处理轮数。
- **周期和重入**：自动错过的多个周期合并为一次，下一次排到本轮时间截点之后，避免追赶风暴。下次任务在回调前安装，因此回调可用自身ID取消/重置。显式reset到已到期时间或新增立即任务可在本轮再次执行，但总数仍受budget限制。同截止时间顺序不保证。
- **并发与异常**：可clone到模块线程注册/取消，但不会主动唤醒epoll，跨线程新任务最多另受 Worker 正常10ms等待影响。回调在派发线程同步执行，不持队列锁；回调和捕获对象析构可重入注册/取消等接口。递归/并发dispatch返回0，不并发运行回调。panic向调用者传播，不毒化队列锁，周期的下次任务仍已安排。
- **生命周期**：QUIT期间继续派发以帮助在途业务排空，定时器本身不延长`is_drained`判定；模块应在quiesce停止周期性新工作，在stop取消自己的定时器。启动失败、运行失败及正常退出均在stop后shutdown；析构也有关闭兜底。丢弃ID不取消任务，丢弃一个service clone不关闭其他clone；回调捕获service强clone形成的引用环需cancel/shutdown解除。

Master 同样使用有界派发，但回调只投递本地 action inbox；dispatch 返回、队列锁与 inbox 锁释放后，主循环才执行发信号 / fork 等生命周期动作。子进程事件核对完整 slot / generation / incarnation（及 pid）与 `TimerId`，Pending 事件核对 generation 与 `TimerId`，防止陈旧事件作用于新身份。Master 的 poll 等待为 `timers.next_timeout(20ms)`，即既有 20ms 上限与下一定时边界取较小值，并向上取整到 epoll 毫秒；有到期积压则零等待，不再逐轮全表扫描 child / restart 超时。Pending 提交前仍保留 O(1) `startup_deadline` 硬边界核对，到期 timer 积压未完成时暂缓提交，避免预算使超时建代被误提交。`drain_timeout_ms = 0` 仍表示无限排空，正常优雅退役不建立自动 TERM / KILL 倒计时。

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

当前双后端的设计、预算单位与验证方式见[定时器运行时设计](<docs/timer-runtime.md>)。旧版 Wheel / Box LLRB 的方法与历史实测保留在[队列对照](<docs/timer-queues.md>)及[单热点续期对照](<docs/timer-hot-reset.md>)，原始 CSV 不变；它们**不是新生产 RB 或本轮 intrusive 改造的性能数据**，也不替代真实 TCP/HTTP 尾延迟压测。

## 核心 TLS 与 HTTP 内部 HTTPS 适配

核心的 `Connection` 通过 rustls 支持 TLS 1.2 和 TLS 1.3。握手由 reactor 驱动，业务代码继续使用 `Read` 和 `Write` 收发数据。HTTP 模块通过 `[modules.http.tls]` 配置内部 TLS 适配器和 HTTP/1.1 的 ALPN 协商，无需单独注册 TLS 业务模块。启用 HTTPS 时，请使用 [HTTPS 构建计划](<builds/https.toml>)，并按需选用[统一配置文件](<examples/maia.toml>)中的 TLS、会话缓存和 SNI 配置段。运行 HTTPS 示例命令前，请先生成有效证书，启用 TLS 配置段，并将 HTTP 监听端口改为 `8443`。启用后，该 HTTP 实例的所有监听地址都使用 TLS。连接生命周期、计算指纹所需的原始 ClientHello 数据和功能限制见 [TLS 设计说明](<docs/tls.md>)。

核心提供显式有界 Session 缓存与 TTL 策略；HTTP 通过 `[modules.http.tls.session]` 配置，worker/代之间默认隔离。HTTP 内部支持精确 DNS SNI 选证书，以及未知/缺失 SNI 的独立 fallback/reject 策略。`Request.tls` 与 `AccessLog.tls` 共享核心握手快照，提供 SNI、ALPN、版本、cipher 和恢复状态，不在每请求复制原始 ClientHello；相关日志变量见 TLS 说明。

## HTTP 模块

HTTP 是独立 package `maia-module-http`，不是 `aeg_maia::http` 或 core feature。目录按版本划分：[共享配置](<modules/http/src/config.rs>)、[通用请求/响应和Handler接口](<modules/http/src/types.rs>)、[路由器](<modules/http/src/router.rs>) 与 [HTTP/1](<modules/http/src/v1/mod.rs>) 分开；[HTTP/2](<modules/http/src/v2/mod.rs>)/[HTTP/3](<modules/http/src/v3/mod.rs>) 只保留扩展目录，配置选择v2/v3会直接拒绝，不会静默降级。HttpModule 经所选模块清单的注册入口加入应用，默认无监听。

[统一运行配置](<examples/maia.toml>) 同时适用于默认构建和仅包含 HTTP 的构建。默认在 `127.0.0.1:8080` 提供明文 HTTP 服务。同一文件中还提供了 Echo、TLS、会话缓存和额外 SNI 证书的配置示例，取消相应注释后才会启用。以下命令用于单独构建、检查和运行 HTTP 服务。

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

在现有路由后还可添加 prefix / regex 路由，例如：

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/users/"
body = "matched users\n" # 静态文本，不会插入路径内容

[[modules.http.routes]]
match_type = "prefix"
path = "/assets/"
body = "matched assets\n" # 不是文件服务，不会读取磁盘

[[modules.http.routes]]
match_type = "regex"
path = '/items/[0-9]+' # 自动全路径匹配；无需手写锚点
body = "matched a numeric item\n"
```

- listen为数字IP:端口；共享监听由master创建，HTTP仅接收worker侧安全Connection，不自行bind/accept。HTTP连接状态/缓冲和请求ID都是fork后的worker私有数据。
- `[modules.http]` 下的 `tcp_nodelay` 默认 `true`。HTTP 在接纳连接后、TLS 握手前设置 `TCP_NODELAY`，减少流水线小响应等待 TCP 确认的延迟。设为 `false` 可重新启用 Nagle 算法。该选项覆盖本 HTTP 实例的明文和 HTTPS 连接，其他模块的 TCP 默认值保持不变。
- `allowed_hosts` 默认 `["*"]`。域名大小写不敏感，支持 IPv4、括号 IPv6 及可选端口。未配置端口时允许请求使用任意端口，配置端口后要求精确匹配。不做 DNS、IDNA 或子域通配。生产部署应显式限制域名。
- 完成请求头解析和客户端限额检查后，HTTP 在读取后续正文或解码 chunk 前检查 Host 白名单和路径。Host 不在白名单返回 403，非法 Host 或路径返回 400。若请求声明了非零 `Content-Length` 或使用 chunked，提前拒绝时响应携带 `Connection: close`，并丢弃剩余输入。无请求体的白名单或路径拒绝仍遵循 keep-alive 配置。
- `RouteConfig.match_type` 只接受 `exact`（默认）、`prefix`、`regex`，旧值 `pattern` 明确拒绝。`exact` 对 `path` 按字面完整匹配；`prefix` 对规范化路径执行字面的 `starts_with`，不按路径段匹配：`/api` 包含 `/api/v1` 和 `/apix`，`/api/` 仅包含其自身及子路径，不含 `/api`。在 `exact` / `prefix` 中，`:name`、`{name}`、`*`、`**` 均为普通字符，没有参数或通配模式语义。每条 `path` 或正则表达式最多 4096 字节，默认区分大小写。
- 三种路由都使用去掉 query 后的规范化路径。合并连续斜杠，解码百分号转义的字母、数字和 `-._~`，其余合法转义的十六进制字母统一大写。例如 `/%61dmin` 和 `//admin` 都按 `/admin` 路由，保留有意义的末尾斜杠。独立的 `.` 或 `..` 路径段（含编码形式）、反斜杠、残缺或非法转义、百分号编码的控制字符以及 `%2F`、`%5C`、`%3F`、`%23`、`%25` 返回 400。exact 和 prefix 配置必须使用规范形式，否则 check 和 reload 会拒绝配置。正则表达式直接匹配规范化结果。
- `regex` 使用 Rust `regex` 语法，自动全路径匹配（不是子串搜索）；表达式须为非空 ASCII 文本，不能含原始空白或控制字符，可使用 `[0-9]+`、`(?i)` 等语法。不支持前后向断言或反向引用，使用无回溯引擎，单条编译大小上限 256KiB、嵌套深度上限 64。前缀路由预先建立有序区间索引。正则组达到 8 个时尝试合并为上限 1 MiB 的 `RegexSet`，合并失败时按原顺序逐条匹配。
- 路径组按 `exact > prefix > regex` 优先级选择；多个 `prefix` 匹配时选择**最长前缀**，不按配置顺序；`regex` 按 `(match_type, path)` **第一次出现的顺序**选择第一个匹配路径组。同一类型、同一 `path` 的多个 method 共享该组，即使配置项不相邻。选定路径组后才查 method / HEAD→GET：命中路径但方法不符直接返回 405 + Allow，**不尝试较短前缀、后续路径组或低优先级类型**；所有路径组都不匹配才返回 404。method 默认 GET，最多 32 个 ASCII token 字符，同组最多 32 种显式 method；HEAD 可显式配置，否则回退 GET，均不发送 body；使用 Content-Length 帧边界时保留表示长度，chunked 响应的 HEAD 规则见下文。
- body 仍是静态 UTF-8 文本，可配 JSON 字符串和 Content-Type；路径内容与 regex 捕获组均不导出或插入 body，没有脚本执行、文件读取或变量插值。
- 路由表通过 `Arc<[u8]>` 共享静态正文。HEAD 只读取表示长度，GET 编码时将正文写入输出缓冲。Content-Length 和 chunked 两种编码都预先计算完整长度并一次分配，预算仍按实际容量扣减。自定义 `Handler` 构造 `Response` 时可用 `body: bytes.into()` 将 `Vec<u8>` 转为共享正文。
- 支持HTTP/1.0、HTTP/1.1、Content-Length请求体、keep-alive、TCP分片到达的请求和流水请求。HTTP/1.1 还支持唯一的 `Transfer-Encoding: chunked` 请求编码：解析十六进制 chunk 大小、合法 chunk extensions 和安全 trailers；trailers 仅验证，不合并到请求 headers。chunk 大小行、extensions、trailers 等编码元数据均有界；`max_body_bytes` 限制**解码后的请求体字节数**，不能用编码元数据或超多小块绕过资源限制。
- 拒绝重复Host/Content-Length、TE+CL（400）、obs-fold、非法头部、超限头/体等歧义；HTTP/1.0 携带 Transfer-Encoding 返回400，未知 Transfer-Encoding 返回501。Expect/100-continue 仍返回417，不发送100中间响应；可用内部 TLS 适配启用 HTTPS，暂不支持升级/h2c、WebSocket、反向代理及HTTP/2/3。
- 全局 HTTP 配置（`[modules.http]`，不是路由字段）：`keep_alive` 默认 `true`；设为 `false` 时响应后关闭连接。`keep_alive_timeout_ms` 是可省略的毫秒值，范围 `1..=86400000`，省略时回退到 `idle_timeout_ms`；**仅用于响应完整发送后、空闲等待下一请求的阶段**，不替代请求处理期间无 I/O 的 `idle_timeout_ms`。`keep_alive_max_requests` 默认 `0`（无限），最大 `1000000`；达到上限的该次响应携带 `Connection: close`，不再处理该连接剩余的 pipeline 请求。
- `chunked_response` 默认 `false`。设为 `true` 时 HTTP/1.1 普通响应以每块最多8KiB编码已有静态 body，使用 `Transfer-Encoding: chunked` 而不发送 Content-Length；HTTP/1.0 回退 Content-Length。HEAD 不发送任何数据块，也不发送零长度终止块；204/304 不使用 chunked，205 使用 `Content-Length: 0`；错误响应仍可使用 Content-Length。这只是静态响应的传输编码选项，**不是流式业务接口，也不会读取文件**。
- max_connections为每worker限制，默认1024；max_header_bytes默认16384、最多64头；max_body_bytes默认65536；idle_timeout_ms默认15000。单路由响应body最多64KiB；自定义响应头最多59项/15872字节，为系统头预留5项/512字节，最终响应头总计最多64项/16KiB；配置总大小仍受二进制控制快照256KiB上限约束。系统生成Content-Length或Transfer-Encoding、Connection和X-Request-Id，配置不得覆写帧边界或跳跃头。
- 每个 worker 对所有 HTTP 监听统一计数。`max_connections_per_ip` 默认 64，设为 0 关闭默认单 IP 限制。接收连接时超出总数或直连 IP 限制，明文连接尝试一次非阻塞 503 后关闭，TLS 握手前直接关闭。每个 worker 每秒最多写一条接入拒绝告警，后续拒绝计数合并到下一条告警。可信反向代理和共享 NAT 出口的配置见下文。
- `max_buffer_bytes` 默认 67108864（64 MiB），限制每个 worker 跨轮保留的 HTTP 输入、解析器和输出缓冲容量。超预算时尽力返回 503 并关闭，连接释放后归还额度。已解码的 chunk 数据和帧元数据会从输入缓冲移除，完成大请求后释放过大的缓冲。预算不覆盖内核套接字、TLS 状态、日志、业务对象和单轮临时分配，进程 RSS 可能更高。
- 每个请求从首字节开始计时。`header_timeout_ms` 默认 5000，`body_timeout_ms` 默认 30000，后者包含读头耗时。读写进展只刷新空闲计时，不推迟绝对期限。头部和请求体分别经过 `min_read_grace_ms`（默认 2000）后检查平均速率。`min_read_bytes_per_sec` 默认 128，设为 0 仅停用速率检查。chunked 请求体只计实体字节。未收完整的请求超时或速率过低时返回 408 并关闭，未开始请求的空闲连接到期直接关闭。
- 每个响应从入队所在轮次开始计时，`write_timeout_ms`（默认 30000）涵盖错误响应和 TLS 刷写。经过 `min_write_grace_ms`（默认 2000）后，检查本次响应的平均发送速率。`min_write_bytes_per_sec` 默认 128，设为 0 只停用速率检查。两个时间配置均接受 1 到 86400000 毫秒。按实际写入套接字的字节计数，HTTPS 包括 TLS 记录开销，接收数据和排队的明文不算发送进展。发送超时或速率过低时直接关闭连接。部署时请根据响应大小和客户端网络条件调整。
- HTTP 每轮最多处理 64 个就绪连接，每个连接最多 4 个请求、32 KiB I/O。等待读写的明文连接只订阅所需事件，TLS 兴趣由核心维护。连接超时由 worker 定时器唤醒，支持 wheel 和 rbtree。预算耗尽或还有就绪连接时，下一轮 epoll 零等待，已缓冲的流水请求无需额外网络事件。
- QUIT 唤醒所有 HTTP 连接，关闭空闲 keep-alive，在途请求仍受原有期限约束。排空期间单个 HTTP 连接还受 `header_timeout_ms`、`body_timeout_ms`、`idle_timeout_ms` 三者最大值限制。进程级 `drain_timeout_ms` 可更早终止排空，0 保留原有的无进程级期限语义。SIGHUP 后新 worker 使用新路由，旧 worker 按旧快照排空。
- 未完成请求缓存解析进度：头部只扫描新增数据及最多3字节的分隔符重叠，完整头部仅解码一次，避免细分片输入造成二次复杂度；没有新输入时不重新解析或复制请求头。CRLF / 头结束标记搜索及换行校验使用 `memchr` 的 SIMD 加速（支持的 CPU 自动选择、其他平台回退），不需要 nightly 或 `target-cpu=native`。已缓存的 pipeline 仍按每tick预算继续推进。已可靠识别为 HEAD 的请求即使被协议检查拒绝，错误响应也不发送 body。
  token / URI / header value 字节校验另有显式架构实现：x86_64 使用 SSSE3 `_mm_shuffle_epi8` 双 nibble 查表，AArch64 使用 NEON `vqtbl1q_u8` / `vandq_u8`；运行时检测特性，短输入、尾部及不支持的 CPU 走标量，不越界读取。
  parser 的请求行空格、完整头部的 CRLF 分行及字段冒号也直接调用架构搜索后端：x86_64 使用 SSE2，较长输入在检测到 AVX2 后使用32字节扫描；AArch64 使用 NEON。结构解码仅在有界头部已通过 CRLF / UTF-8 校验后进行，不扫描正文或 pipeline 后继。
  解析微基准：`cargo bench --manifest-path modules/http/Cargo.toml --bench parser`，覆盖完整头部、长 URI、多头字段和1/64/1024字节分片；分类器标量/原生 SIMD 对照使用 `--bench byteclass`。这是纯解析耗时，不代表 TCP/HTTP 端到端吞吐。实现边界与本机前后对照见[解析性能说明](<docs/http-parser-performance.md>)。
- `access_log` 默认 `true`。日志变量 `{path}` 始终只保留原始编码的路径。`{uri}` 和 `{request_url}` 默认也省略查询串，后者包含协议和请求 Host。仅当 `[modules.http]` 显式设置 `access_log_include_query = true` 时，这两个字段才包含查询串，可能将令牌等敏感信息写入所有 info 输出。三个字段各自最多 1024 字节，按 UTF-8 边界截断，URL 的协议和 Host 也计入上限。建议像示例一样将状态码、请求 ID、方法放在路径等可变长度字段之前。
- worker 启动时根据日志模板选择要保留的字段。模板引用其他模块定义的变量时，HTTP 会保留全部访问字段供自定义 getter 读取，仍按相同规则移除查询串和限制长度。独立调用 `AccessLog::from_request` 始终使用默认策略。业务处理器仍可读取原始 `Request.uri`。
- `Request.client_ip` 和 `AccessLog.client_ip` 为本次请求用于限额的 IP，对应日志变量 `client_ip` 和 `remote_addr`。`Request.peer_addr`、`AccessLog.peer_addr` 和日志变量 `peer_addr` 始终保留原始 TCP 对端地址。`remote_port` 始终是 TCP 对端端口，经过代理时无法从转发头推断客户端端口。请求头校验失败或未收齐时，客户端 IP 回退为 TCP 对端 IP。`http_host` 是请求 Host。无 HTTP 上下文的生命周期日志为 `-`。日志在 HTTP 状态锁外渲染入队，不记录请求体。handled 表示已处理请求或已排队响应，不承诺客户端已收到完整响应。
- `request_id` 每请求重新生成：将系统时间戳、32 字节系统安全随机数，以及请求行/headers 前 1KiB 中随机选取的至多 256 字节窗口做 SHA-256，截取 128 位编码为 32 位小写十六进制。body 不参与；定位头边界最多扫描 1KiB，错误请求只取有界候选头前缀。不使用递增序号或继承的随机种子，响应 `X-Request-Id` 与访问日志保持同值；随机源失败时关闭该连接，不分派业务或生成弱随机 ID。这是概率唯一的关联标识，不是鉴权凭据，也不承诺数学上的零碰撞。

### 反向代理与共享 NAT 出口

按部署需要将以下选项加入现有的 `[modules.http]` 段。示例地址需替换为实际地址。

```toml
[modules.http]
max_connections_per_ip = 64
trusted_proxies = ["192.0.2.10", "2001:db8:100::/64"]
max_connections_per_ip_overrides = { "203.0.113.8" = 256 }
```

默认 `trusted_proxies = []`，所有连接都按 TCP 对端 IP 限额，忽略 `X-Forwarded-For`。使用**反向代理**时，仅将受控代理的 IPv4、IPv6 地址或专用 CIDR 加入列表，最多 256 项。CIDR 必须使用网络地址且前缀长度大于 0。入口代理应使用实际看到的来源 IP 覆盖客户端传来的同名头，或将该 IP 追加到最右侧。不要把普通客户端所在的网段列为可信代理。

来自可信代理的 HTTP 和 HTTPS 请求会按出现顺序合并多行 `X-Forwarded-For`，从右向左跳过可信代理，使用遇到的第一个非可信 IP。如果所有地址均可信，取最左侧地址。缺少该头时按 TCP 对端 IP 计数。只接受不带端口的纯 IP，IPv4 映射地址与对应 IPv4 共用名额。需要检查的部分有非法地址或超过 32 跳时返回 400 并关闭连接。

每个 worker 对同一 IP 的直连 TCP 连接和可信代理转发的在途请求合并计数。直连连接从接入到关闭一直占用名额。可信代理的每个请求（包括流水请求和未携带 `X-Forwarded-For` 的请求）都在请求头校验通过后、处理请求体前重新取址并申请名额，超限时返回 503 并关闭连接。响应发送完成（包括 TLS 刷写）或连接中断后释放名额。空闲的代理连接不占用客户端名额，仍受 `max_connections`、缓冲预算和超时约束。

在**纯 NAT** 环境中，服务端只能看到共享出口 IP。可用 `max_connections_per_ip_overrides` 为已知出口单独调整限额。上例允许 `203.0.113.8` 在每个 worker 上同时保持 256 条连接。此表按最终客户端 IP 精确匹配，最多 256 项，取值范围为 0 到 65536。设为 0 只关闭该 IP 的单独限额。配置例外不会赋予代理信任，也不会提高 worker 总连接上限。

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

每个等级是**精确路由**，不隐含继承到其他等级的输出；数组支持同时输出到多处。空数组也会静音，null、/dev/null、dev/null均表示直接丢弃（不真正打开设备文件，Windows也适用）。缺省字段保留默认值。file:PATH以追加方式打开，不截断已有文件；file只能指向普通文件，不能与PID或当前配置文件指向同一inode。

文件日志的默认目录为std::env::temp_dir()/maia（例如Linux通常为/tmp/maia，Windows通常为%TEMP%\maia）。logging.directory可显式覆盖此目录；相对directory以**启动工作目录**为基准，directory="."可保留原先按工作目录解析文件名的行为。file:后的相对路径以directory为基准，绝对路径直接使用、不受directory影响。比如file:nested/app.log默认写入系统临时目录下maia/nested/app.log，directory="logs"时则写入启动工作目录下logs/nested/app.log。master打开文件前会**自动递归创建父目录**；仅console/null或空路由不会创建日志目录。Unix上新目录使用0700再受umask约束，不改变既有目录权限；目录创建/文件打开失败会报错，不会悄悄改写到另一个目录。

format支持{timestamp}（UTC ISO 8601毫秒）、{unix_ms}、{level}、{pid}、{role}、{generation}、{slot}、{target}、{message}。PID在记录时获取，不误用fork前的master PID；无generation/slot时显示“-”。用{{和}}输出花括号，用:<N、:>N、:^N控制左/右/居中对齐（宽度1..128），例如{level:<5}。格式保持单行，禁止字面控制字符；动态字段中的控制字符转义。模板上限4096字节，单条记录（含换行）也限制4096字节，超长内容按UTF-8边界截断。

### 统一变量系统与内置 Logging

Logging 是 core 内置服务，不是可选业务 crate，无需在计划、模块元数据或 Registry 中显式注册，也不依赖 HTTP/Echo。所有字段（包括timestamp、level、pid等日志元数据）都在同一个variables::Registry中登记并由同一个resolve接口求值，不再使用任意占位符或日志私有的变量定义/求值旁路；绑定值仅是运行期上下文数据。

配置阶段先注册 core 内置变量，再按业务顺序调用全部 `register_variables` 注册名字/动态 getter；**冻结同一份变量快照之后**，统一验证 Logging 模板和各业务模块的 `validate_variables` 消费者。业务 provider 可以晚于 consumer 注册，不需为了日志调整装配顺序。check和SIGHUP均拒绝未知变量、重名或非法名字，但**不调用getter、不创建日志目录或文件**。check_with_variables保留这次校验得到的同一份不可变快照，master用它准备logger；worker直接继承选中代的注册表和句柄，不重新注册，不通过IPC传函数或请求数据。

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

Logger 可克隆并跨模块线程使用。`enabled(Level)` 可避免为禁用的等级构造消息。配置和句柄由进程私有，master 在 fork 前打开文件，worker 继承对应代的句柄。master 和独立创建的 Logger 同步写入，尝试全部目标并返回首个写入错误。慢设备仍会阻塞这些同步调用。

启用输出的 worker 在 fork 后启动一个写入线程。调用线程在锁外求值变量并渲染单条记录，队列只接收已渲染的文本。每个 worker 最多排队 1024 条，写入线程按 FIFO 每次取最多 64 条，不等待凑满。连续同等级记录合并写入，每次写入不超过 4096 字节。

**队列满时丢弃新记录并返回 `WouldBlock`**。入队成功不代表写入成功。`Logger::dropped_records()` 统计满队列丢弃条数，`failed_batches()` 统计至少一个目标写入失败的批次数。worker 正常退出时最多等待 1 秒排空，超时或强制退出可能丢失未写完的记录。不保证跨进程或跨文件顺序、网络文件系统上的记录原子性或 fsync 持久性。

手动SIGHUP reload同时更新日志配置：候选代先验证模板并预打开新输出，失败保留活跃代及原日志；成功promotion后master切换，新的worker使用新配置，旧代排空仍保留旧日志快照。新worker会关闭不属于自身日志快照的继承fd，避免多次换代积累无用日志句柄。check校验语法/模板及变量注册关系，不求值getter、不创建日志文件或目录，因此不保证输出路径在运行时可打开。失败换代可能留下已创建的日志目录/空文件，不会删除它们以免误删其他进程的数据。当前不自动轮转/压缩，不提供独立reopen信号。

## 配置与换代

完整配置见[示例](examples/maia.toml)。时间字段单位为毫秒。默认：workers=2，startup_timeout_ms=5000，drain_timeout_ms=0，kill_timeout_ms=5000，max_draining_generations=2，draining_overflow=reject。
配置入口保存为基于启动工作目录的绝对路径，不固定启动时的软链接目标；每次 reload 重新打开该入口，因此可以原子切换配置文件或配置目录软链接。PID 文件的相对路径仍以启动工作目录解析，不改为相对配置文件目录。

```text
SIGHUP
  -> master重新加载/校验TOML和模块配置
  -> 检查排空代数限制，准备监听资源
  -> 为新worker创建socketpair并直接fork
  -> master通过channel发送配置快照，worker不读配置文件
  -> 全部Ready，发送Activate
  -> 全部确认Activated（新worker已能accept）
  -> 旧代发送QUIT，进入不可回滚阶段
  -> 旧代停止accept，处理旧连接并退出
```

不变地址复用同一监听 socket，允许切换期间短暂同时 accept。不是严格请求分界：QUIT 被处理前旧代仍可能接到少量连接。启动/就绪/激活失败或超时清理新代、保留旧代；回滚点在旧代 QUIT 之前。短暂激活的新代可能已接到请求，故回滚不是业务事务回滚。

- **reload 成功仅表示 SIGHUP 已发送**，不表示配置有效或换代完成；结果看 master 标准错误日志。标准 Unix 信号可能合并；正在启动或已有延迟 reload 时，新 reload 拒绝并记日志，不无限排队。
- reload 只更换运行配置，不能通过 TOML 增删编译进应用的业务模块；未注册的 `[modules.<name>]` 会被拒绝。更换业务模块组合需重新装配、构建并完整重启 master，不是热插件加载。
- `timer.backend` 只能在完整启动时选择；同值可正常 reload，不同值明确拒绝，需完整重启 master，不对 Master 或任何 Worker 迁移 live timers。
- startup_timeout_ms 限制模块启动及 Ready/Activated 握手。
- QUIT 入发送队列时标记主动退役，之后不补拉，即使发送或排空中异常退出。
- drain_timeout_ms=0：无限排空，不自动 terminate，也不触发 kill 倒计时。
- 排空超时后 SIGTERM；从 SIGTERM 起等 kill_timeout_ms 后 SIGKILL。
- 达到 draining 上限时，reject 拒绝 reload；terminate_oldest 对最老的必要数量排空代发送 SIGKILL，**waitpid 确认退出后**才继续建立新代。强制策略可能丢连接。
- 监听地址可增删；旧worker在QUIT时移除epoll并关闭监听fd，master收到Quiesced确认后释放不再使用的监听socket，不等待存量连接排空，避免已删除端口保持LISTEN却无人accept。shared_bytes、共享区域名称/大小/顺序和 pid_file 不允许热变更，需完整重启 master。每代保留独立的监听归属计划，因此路由变更不改变旧连接所属模块。
- Stop 发送 SIGQUIT，所有代优雅排空；SIGTERM/SIGINT 对 master 表示快速停止，按 kill_timeout_ms 兜底。停止阶段不 reload、不补拉。
- master 正常结束回收所有直属 worker；Linux PDEATHSIG 防止 master 意外死亡后遗留 worker。

### 进程表与补拉

表项身份为 `slot + generation + incarnation + pid`。活跃代 worker 意外退出时：

1. SIGCHLD/waitpid 确认退出，通知其他 worker 删除旧 incarnation 的 peer 身份元数据；控制 socket EOF 不替代 waitpid 的生命周期确认。
2. slot 的滑动时间窗口记录失败次数，指数退避：默认100ms起、上限5000ms、60秒窗口最多5次补拉。
3. 新建 socketpair、fork，复用原 slot、保持原 generation，提升 incarnation。
4. 向其他 worker 发送不带 FD 的 AddPeer 更新身份元数据；补拉进程也完成 Ready/Activate。

超过上限后 slot 停用并记日志，不无上限重试；人工 reload 可新建完整一代。max_retries=0 禁用补拉；fork/启动失败同样消耗预算；主动排空代不补拉。

## IPC 与内存

### 通信 fd

worker 在 epoll 报告控制通道就绪后才接收消息，每轮优先处理最多 64 帧，剩余帧由水平触发事件继续唤醒。Linux 的 `Channel::recv` 每个接收线程复用一组 256 KiB 帧缓冲和辅助数据缓冲，同一线程上的多个通道共用这组缓冲。

master-worker 使用非阻塞Unix SOCK_SEQPACKET socketpair + epoll，控制帧是显式二进制协议，外部配置仍为TOML。**控制协议 v3** 使用20字节小端头（magic、version、kind、payload_len、fd_count、保留位），头与payload合计最多256KiB。固定宽度整数、布尔/枚举tag、长度前缀UTF-8字符串、路径以及有界递归TOML Value分别编码；模块配置不是内嵌JSON/TOML文本，整数/浮点/日期时间等类型保留，仍拒绝nan/inf。v3 配置快照新增 timer backend tag，仅表示队列选择，不传 timer 对象、TimerId、节点或回调。单集合最多4096项、整帧TOML节点8192个、嵌套深度32；超限报错而不截断。不是把Rust结构体的内存布局直接发出去，不依赖padding、指针或主机字长。SCM_RIGHTS是sendmsg辅助数据，不是信号。

InitFrame/WorkerIdentity、RemovePeerFrame/PeerKey、FailureFrame及FrameHeader封装相关字段，业务代码不拼接raw字节。解码严格拒绝错误magic/version/type、非零保留位、长度/尾随字节/UTF-8/递归深度异常、重复键、错误FD声明；所有runtime控制消息（包括AddPeer）必须0个FD。Channel同时核验实际收到的FD数，解码/截断/数量错误均释放OwnedFd；v1 / v2 控制帧及旧JSON帧明确拒绝，不再兼容。

worker的初始peer目录由fork继承的`Vec<PeerInfo>`身份快照建立，不复制或持有其他worker的master端控制fd；已运行worker通过不带FD的AddPeer/RemovePeer更新目录。每个worker仅保留自己的master-worker控制端，不建立两两socketpair网格，也不借用其他worker的channel。退出/补拉通知带incarnation，避免slot复用后的旧通知误删新身份；peer目录仍覆盖活跃代与排空代。核心管理控制fd与跨worker共享监听fd；连接fd由worker侧Acceptor接受或Connector主动创建，再交给模块安全I/O包装。业务不直接调用raw socket接口，master不是所有网络FD的创建者。

PeerDirectory只提供身份元数据，直接业务消息由`WorkerContext::peer_transport`提供。每个worker独占一个非阻塞Unix datagram抽象地址邮箱，地址包含每master随机命名空间及slot/incarnation；master在fork前创建本次邮箱，fork后关闭自己的副本。发送方直接投递目标worker的邮箱，master不转发、不接收业务payload；worker将邮箱接入自己的epoll。它既不复用控制socket，也不建立两两FD网格，每worker只额外持有一个数据邮箱FD。控制帧出站遇到WouldBlock时仍排队重试；peer身份更新不携带FD，使用控制协议 v3。**peer 业务数据帧的独立协议不因本次控制帧升级而改变**。底层Channel仍保留通用SCM_RIGHTS能力。
master 对每个 worker 的待发控制队列同时限制为 1024 帧及 1MiB 编码字节（含帧头）。正常背压保留队首和 FIFO；触限前先尝试发送并重检预算，避免把批量拓扑更新误判为拥塞。真实背压下仍超过任一上限则记录原因、清理该队列并 SIGKILL 不可达 worker，等待 waitpid 后按原补拉/退役策略处理，不静默跳过生命周期消息，也不停止其他 worker。该限制不改变 worker 间直连业务消息的独立数据通道。

模块调用`ctx.peer_transport.try_send(&target, module_name, payload)`，由目标模块的`Module::on_peer_message(PeerMessage, &WorkerContext)`处理；`PeerMessage.sender`给出经检查的源身份。应从当前`ctx.peers.peers()`选择完整目标，不要只保存slot：补拉或跨代后，陈旧身份不能静默投递给新进程。数据帧独立于控制帧，携带完整源/目标身份和模块名；Linux接收端核对内核SCM_CREDENTIALS中的发送PID、当前peer目录及目标身份。未知/失效源、错误目标、畸形或截断帧及意外传入FD会被拒绝；意外FD被关闭。

单条payload最多`peer::MAX_PEER_PAYLOAD`（16KiB），模块名最多256个UTF-8字节。发送是原子、非阻塞的，不建立隐式用户态队列：WouldBlock时由模块保存有界待发送状态并在后续tick重试，不要让它作为tick错误退出整个worker。成功仅表示本地内核接收该数据报，不保证对方已执行回调或业务成功；接收方退出、peer拓扑与数据到达顺序等可能导致消息无法处理。业务需要ACK、超时、幂等或重试时自行定义，不提供持久化、恰好一次或自动RPC。每轮最多处理16条数据消息，先处理控制消息，避免业务邮箱持续繁忙饿死生命周期。

peer回调在排空期间仍可执行，模块应停止发起不必要的新请求，但保留在途回复所需资源；通过`is_drained`计入未完成peer任务，并在stop中终止自己的线程/重试队列。默认回调拒绝消息；回调返回错误仅记录该消息失败，不直接终止worker。事件总线仍只在单个worker内同步发布，不是此跨worker数据通道的替代品。

每次建代在fork前保守预检RLIMIT_NOFILE，低限额时拒绝候选代并保留活跃代。上限256 worker是配置校验边界，不承诺任意nofile下均可并存多代；master的峰值还包括各worker的控制端和fork前临时复制的listener fd，但不再有peer fd复制。部署时应随worker数量、监听数及draining上限提高nofile。

这些是同一应用内的可信worker，不是互不信任插件间的安全边界。数据邮箱检查内核PID和worker身份以排除陈旧/无关来源，但不声称隔离同进程内的恶意Rust模块；也没有加密或业务授权。控制通道本身不提供模块级消息鉴权。

### 私有内存池

BufferPool 在 fork 后创建，不在 master 建带锁缓存。2次幂分桶，RAII 归还时清零整个桶，限制**空闲缓存字节**并周期清理过期项。默认8MiB缓存、30秒 idle；缓存不是内存预算，不限制业务分配及正在使用的缓冲。回收将内存归还分配器，但分配器可能保留页，**不保证 RSS 立即下降**。

### 跨代共享区

master在首次fork前创建MAP_SHARED|MAP_ANONYMOUS映射，所有代/补拉进程继承同一映射。共享区只含同步原语、原子和模块定义的业务字节，不放worker ctx、连接、Rust容器/指针或普通Rust Mutex。名称/偏移元数据也保存在进程私有句柄中。

模块通过shared_regions声明RegionSpec{name,bytes}，Registry加上module::命名空间。总shared_bytes包括Accept Mutex、每区锁/业务字节、对齐及剩余AtomicU64槽；至少保留计数槽0。原子API提供SeqCst load/store/fetch_add，不能越过原子槽访问区域数据。

每业务区独立采用PTHREAD_PROCESS_SHARED + PTHREAD_MUTEX_ROBUST：try_region在竞争时返回None；guard仅通过HRTB闭包with_bytes访问业务字节，借用不能逃逸闭包（不提供Deref或切片getter），避免robust持有线程死亡与泄漏guard组合产生安全Rust别名。业务schema/版本/编码由模块实现。持有者死亡后新guard的owner_died=true，模块修复或清零后必须make_consistent；不修复就释放会使该区域ENOTRECOVERABLE，核心不会擅自修复业务数据。每锁额外的共享原子终态标记保证poison后稳定报错，也规避部分glibc在重复trylock时返回Busy的缺陷。guard绑定获取线程，不能Send/Sync。pthread ownerdeath只覆盖未解锁的持锁线程实际死亡；Rust panic若先展开并正常解锁，不自动报告EOWNERDEAD，也不回滚半写数据。模块需自行用版本/提交标志保证业务一致性，锁不是事务。Accept Mutex不保护业务数据，因此owner死亡时core可直接恢复其一致性。

master自己不获取这些锁。禁止持有guard的进程再fork，不能把master中的锁/guard带进子进程；但**其他worker持锁时master照常可以fork**，新worker继承同一同步对象。完整重启master重建映射；跨reload保持固定区域布局，防止新旧代以不同偏移解释业务数据。

**当前不是通用消息队列或跨进程堆。** 多槽消息布局、通知、容量/满队列策略和崩溃一致性需要你按业务确定，模块可在这层基础上扩展。原子槽安全不代表多字段更新是事务；进程可能在两次 store 间崩溃。仅支持有64位原子的Linux目标。完整重启master会重建共享区，不持久化数据。

## 验证

根 Cargo 清单只面向 core；`cargo test` 不会自动测试独立业务 crate 或构建应用。默认还包含自带 Probe 的独立 `peer_runtime` 和 `timer_runtime`（Linux 真进程测试，非 Linux 明确跳过）；需要装配产物的回归受 `runtime-tests` 测试 feature 控制，此 feature 不是业务模块选择开关。

```sh
# core 单元/文档与默认测试目标
cargo test --all-targets
cargo test --doc
# 独立业务模块和前置工具
cargo test --manifest-path modules/http/Cargo.toml
cargo test --manifest-path modules/echo/Cargo.toml
cargo test --manifest-path tools/maia-build/Cargo.toml
```

Linux 上的完整运行期测试需要默认装配、HTTPS 装配、`openssl` 和 `curl`。

```sh
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/https.toml --output-dir target/assembled/https --release
export AEG_MAIA_TEST_BIN="$PWD/target/assembled/default/target/release/aeg-maia"
export AEG_MAIA_TLS_TEST_BIN="$PWD/target/assembled/https/target/release/aeg-maia"
cargo test --features runtime-tests --all-targets

# 可选，单 worker 回环对照默认设置与关闭 TCP_NODELAY 时每批 1、2、16 个请求的延迟中位数
cargo test --release --features runtime-tests --test http_runtime small_response_pipeline_latency -- --ignored --nocapture
```

Windows 可对 Windows 装配产物执行便携 CLI 回归（PowerShell 设置 `$env:AEG_MAIA_TEST_BIN` 为 `.exe` 的绝对路径），但 Linux 专有测试被跳过，不能据此声称 fork/IPC/换代已验证。交叉编译也不等于在目标平台执行；实际运行需 Linux/WSL/容器中的兼容程序及其绝对路径。

`--locked` / `--offline` 的可复现构建、各 crate 格式与 Clippy 检查说明见[开发指引](<docs/module-assembly.md#验证与交付>)。本节是验证步骤，不表示本轮已经全部执行或通过。

下面两段为此前版本的历史结果，不代表本轮 intrusive 双后端 / Master 监督定时器已通过验证；本轮结果以最终交付记录为准。

此前六项审查修复实测：Windows core 143 项、HTTP 95 项、Echo 4 项、装配 CLI 4 项及 core 文档 4 项通过；装配工具 3 项输出解析、10 项清单/锁、4 项路径防误写回归及 1 项真实离线 Cargo 外部依赖集成通过。WSL2 Linux / musl 实际执行 core 196 项（8 线程重复 5 轮）、HTTP 95 项、Echo 4 项、装配 CLI 4 项、35 项进程集成、13 项 HTTP 集成及独立 peer 场景通过；装配工具另实跑 3 项输出解析、10 项清单/锁和 5 项 Unix 路径回归。HTTP 无新字节探针的重复解析分配从每 tick 134 次降为 0，HEAD 417 错误响应实测不再发送 body。默认装配 Windows/Linux debug 构建、各工程格式和 Clippy 检查通过；GNU 仅交叉检查，未执行 glibc 产物，Linux 的 Cargo 离线外部依赖集成未执行。

模块装配阶段的历史实测（不代表本次修复重跑）：Windows core 143 项、HTTP 87 项、Echo 4 项、装配 CLI 4 项及 core 文档 4 项通过；装配工具 3 项输出解析单测、10 项清单/锁回归和 1 项真实离线 Cargo 外部依赖集成通过。在 WSL2 Linux / musl 中实际执行 core 190 项、HTTP 87 项、Echo 4 项、装配 CLI 4 项、33 项进程集成、11 项 HTTP 集成及独立 peer 场景通过。默认组合 Windows release、HTTP-only/core-only 构建与配置 check、锁定离线重建，以及环境/配置隐式目标的实际产物路径验证通过。各工程格式与 Clippy 检查通过；这些 Linux 结果不是 GNU/glibc 运行结果，Windows 也未执行 Linux 专有后端。

<details>
<summary>拆分前的历史验证边界（不代表本轮结果）</summary>

此前 HTTP 版本记录了 Windows 单元/命令/文档测试、Windows 与 Linux musl release 构建及配置 check；并曾在 WSL2 Linux 6.18.33.2 中实际执行 musl 库测试、多进程/HTTP 集成和 worker 直连消息回归。它不是 GNU/glibc 运行结果，也不是当前独立 crate / 装配工具改造的验证。当前轮次的测试命令、平台和结果应以最终交付报告及 CI 为准。

</details>

## 尚未扩展

Windows原生进程监督/IPC后端、动态库模块、通用可靠共享内存消息队列、模块依赖排序、CPU亲和性/降权/资源硬限制、监控导出和日志轮转。上述内容没有擅自加入首版。
