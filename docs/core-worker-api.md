# WorkerContext 与运行时服务

写模块时，先从回调参数 `ctx: &WorkerContext` 取当前 Worker 的配置和服务。一个 Worker 内的模块共用同一份上下文。把模块自己的连接表、计数器句柄和待处理队列保存在进程私有状态里。跨回调只保存需要的值或克隆服务句柄，不能把借用的 `ctx` 留给后台线程。

## WorkerContext 字段速查

[WorkerContext 定义](../src/module.rs)中的 15 个字段都是 `pub`。下表中的权限按模块调用约定说明。类型名省略了 `aeg_maia::` 前缀，`Arc` 和 `AtomicBool` 来自标准库。

| 字段 | 类型 | 用途与权限 | 有效范围 |
| --- | --- | --- | --- |
| `slot` | `usize` | 只读，本 Master 分配的 Worker 槽号。 | 退出后可复用。 |
| `generation` | `u64` | 只读，标识本 Master 的配置代。 | 同代补拉时不变。 |
| `incarnation` | `u64` | 只读，区分同一槽位上的不同进程实例。 | 每次拉起重新分配。 |
| `config` | `Arc<config::Config>` | 只读，访问展开并校验过的配置快照。 | 本代固定，旧 Worker 排空时仍读旧值。 |
| `events` | `Arc<event::EventBus>` | 订阅、发布和取消本进程内的同步事件。 | 每个 Worker 独立，重启后须重新订阅。 |
| `timers` | `timer::TimerService` | 注册、改期、取消本模块的定时器。Core 负责调度和关闭。 | 排空期间仍可触发，停止回调结束后关闭。 |
| `logger` | `logging::Logger` | 按模块名记录日志，可派生带字段的记录器。 | 当前 Worker 的输出队列，克隆共享队列。 |
| `variables` | `variables::Registry` | 只读，按本次操作的上下文解析已注册变量。 | 本代定义固定，每次调用重新求值。 |
| `connector` | `net::Connector` | 建立外连、登记连接就绪通知、取得 Core 分配的 UDP 或 QUIC 资源。 | 当前 Worker，监听和接收权由 Core 管理。 |
| `tls` | `net::tls::TlsContextManager` | 查找已声明的入站和出站 TLS 上下文，证书提供方可获取发布句柄。 | 当前 Worker 的 TLS 实例和会话缓存。 |
| `pool` | `memory::BufferPool` | 借用私有临时缓冲，释放时按预算回收。 | 当前 Worker，模块共用缓存预算。 |
| `shared` | `Arc<memory::SharedMemory>` | 按声明访问共享区和公共原子槽。模块只更新自己负责的数据。 | 同一映射上的各 Worker、重载代和兼容升级进程。 |
| `accepting` | `AtomicBool` | 只读，观察 Core 是否已允许接纳新工作。 | 启动时为假，激活后为真，开始排空前置假。 |
| `peers` | `Arc<dyn module::PeerDirectory>` | 只读，查询其他 Worker 的身份和已确认的退出记录。 | 目录随进程变化，每次查询得到一个快照。 |
| `peer_transport` | `Arc<dyn peer::PeerTransport>` | 向另一 Worker 上的指定模块非阻塞发送业务消息。 | 当前 Worker 的发送端，目标身份可能随时失效。 |

[Worker 主循环](../src/process/worker.rs)先构造上下文，再启动模块。所有模块启动成功后才报告就绪。启动出错时，Core 先停止失败的模块，再逆序停止已启动的模块。清理逻辑要能处理只完成了一部分初始化的状态。正常排空时保留在途任务依赖的资源，停止时取消订阅和定时器，通知并回收模块创建的线程。

## 配置、身份与接纳状态

### 读取当前配置

[Config](../src/config.rs) 的 `process`、`memory`、`timer` 和 `logging` 分别保存进程、内存、定时器和日志配置。`modules` 是 `BTreeMap<String, toml::Value>`，按注册的**实例名**读取。建议在启动时复用配置校验阶段的解析函数，把结果存入模块状态，避免每个请求重新解析。

```rust
use aeg_maia::module::WorkerContext;
use std::sync::atomic::Ordering;

fn worker_limit(ctx: &WorkerContext, instance: &str) -> Option<usize> {
    let section = ctx.config.modules.get(instance)?;
    let value = section.get("max_connections")?.as_integer()?;
    usize::try_from(value).ok()
}

fn can_start_job(ctx: &WorkerContext) -> bool {
    ctx.accepting.load(Ordering::Acquire)
}
```

上例只读取显式配置的非负整数。省略配置表、缺少键或类型不符都会返回 `None`。正式模块应在校验阶段拒绝非法值并明确缺省行为。可参考 [Echo 的配置解析与启动](../modules/echo/src/lib.rs)。

### 选择身份标识

- 写日志或在本 Master 内关联消息时使用 `slot`、`generation`、`incarnation`。同一槽位上的旧消息和新实例须分开处理。
- 持有跨进程共享租约时，记录 `(ctx.peers.shared_slot(ctx.slot), ctx.incarnation)`。在共享区发布代号时用 `ctx.shared.generation_id(ctx.generation)`，使新旧 Master 在兼容升级期间也能分辨先后。
- `accepting` 为假也可能处于激活前或升级准备期。等到 `quiesce` 再执行排空逻辑。即使为真，模块也不能自行调用 `accept`，UDP 的读取权限仍由各监听决定。

## 变量与日志

### 为一次操作提供变量

调用 `variables::validate_name(name)` 可提前校验名称，返回 `Result<(), String>`。独立测试用 `RegistryBuilder::new()` 创建空的变量注册表构建器，`contains(name)` 检查名称是否已注册，`build(self)` 消耗构建器并返回只读的 `variables::Registry`。业务模块使用 Core 传入的构建器，由 Core 统一完成注册和冻结。

[变量服务](../src/variables.rs)将注册阶段的定义与本次请求的实际数据分开。变量名为 1 至 64 字节，匹配 `[A-Za-z_][A-Za-z0-9_]*`。在变量声明回调提供的 `variables::RegistryBuilder` 上，`register_value(name)` 声明普通字段，`register(name, getter)` 注册可覆盖的取值函数，`register_readonly(name, getter)` 注册只读函数。三个方法都返回 `Result<(), String>`，非法名称或重复注册会失败。

| 调用 | 返回与使用方式 |
| --- | --- |
| `ctx.variables.contains(name)`、`is_readonly(name)` | 返回 `bool`。未知名称的只读检查也返回假，判断是否存在请用前者。 |
| `ctx.variables.names()` | 按字典序迭代注册名称，元素为 `&str`。 |
| `Scope::new().with_value(name, value)` | 借用本次操作的字符串，后写的同名值覆盖先前值。只读定义始终执行取值函数。 |
| `scope.with_data(&data)` | 按具体类型借用数据，取值函数通过 `context.get::<T>()` 得到 `Option<&T>`。同类型只保留最后一项。 |
| `ctx.variables.resolve(name, &scope)` | 返回 `Result<Option<Cow<'_, str>>, String>`。已注册但没有值时得到 `Ok(None)`，未注册或求值失败时得到 `Err`。 |

自定义 `variables::Context` 时，`value(name)` 提供按名称查找的字符串，缺值时返回 `Ok(None)`。`data(id: TypeId)` 提供按类型借用的 `Option<&dyn Any>`，调用者用 `get::<T>()` 取得精确类型的引用。未实现的两个查询默认都表示缺值。

### 独立校验和初始化日志

Worker 内的业务模块直接用 `ctx.logger`。Core 已按本代配置打开输出并管理写入队列。编写独立工具或测试装配入口时，可使用 [LoggingModule 和 LogConfig](../src/logging.rs) 单独检查格式、解析路径或创建记录器。无需向业务模块注册表添加 Logging。

| 接口 | 返回值 | 调用约定 |
| --- | --- | --- |
| `logging::builtin_variables()` | `variables::Registry` | 仅含九个只读内置变量，即 `timestamp`、`unix_ms`、`level`、`pid`、`role`、`generation`、`slot`、`target` 和 `message`。 |
| `LoggingModule::builtin_variables()` | `variables::Registry` | 与上面的自由函数等价。模板引用 HTTP 等业务字段时，应使用包含模块变量的注册表。 |
| `LogConfig::validate(&self)` | `Result<(), String>` | 校验模板语法、输出、队列和轮转参数。不打开文件，也不核对模板引用的变量是否已注册。 |
| `LogConfig::validate_registered(&self, vars: &variables::Registry)` | `Result<(), String>` | 先执行静态校验，再逐项核对模板变量名。未知名称会报错。检查期间不执行取值函数，不访问文件系统。 |
| `LogConfig::resolve_file_path(&self, path: impl AsRef<Path>)` | `PathBuf` | 传入去掉 `file:` 前缀的路径。相对路径拼到 `directory` 下，绝对路径原样返回。此操作不查找文件，也不消解符号链接。 |
| `Logger::open(config: &LogConfig)` | `io::Result<Logger>` | 使用内置变量打开输出，适合不依赖模块的独立工具。 |
| `Logger::open_with_variables(config: &LogConfig, vars: variables::Registry)` | `io::Result<Logger>` | 接收完整变量表，先校验再按需创建目录、打开文件。独立记录器直接向输出写入，调用者应处理 I/O 错误。 |
| `LoggingModule::prepare(config: &LogConfig, vars: variables::Registry)` | `io::Result<Logger>` | 委托给 `Logger::open_with_variables`，返回已配置的记录器。只做预检时不要调用这个入口。 |

例如，下面的独立程序先检查模板并查看输出路径，再向默认控制台写一条日志。仅调用 `resolve_file_path` 不会启用文件输出。

```rust
use aeg_maia::logging::{LogConfig, LoggingModule};
use std::{io, path::Path};

fn main() -> io::Result<()> {
    let config = LogConfig {
        directory: "logs".into(),
        format: "{level} [{target}] {message}".into(),
        ..LogConfig::default()
    };
    let vars = LoggingModule::builtin_variables();
    config.validate_registered(&vars).map_err(io::Error::other)?;
    assert_eq!(config.resolve_file_path("app.log"), Path::new("logs").join("app.log"));
    let logger = LoggingModule::prepare(&config, vars)?;
    logger.info("probe", "ready")
}
```

要检查带业务变量的完整配置，调用 [`aeg_maia::check_with_variables(path, &registry)`](../src/lib.rs)。成功时得到 `(Config, variables::Registry)`，其中变量表已包含装配模块声明的变量。只为已有配置生成并校验变量表时可用 [`Registry::variable_plan`](core-module-api.md#registryvariable_plan)。

### 写入带字段的日志

下面假设已注册可覆盖的 `job_id`，且日志格式含 `{job_id}`。在释放业务锁后记录日志，变量函数和消息格式化都在调用线程执行。

```rust
use aeg_maia::{logging::Level, module::WorkerContext, variables::Scope};
use std::io;

fn record_done(ctx: &WorkerContext, job: &str) -> io::Result<()> {
    if !ctx.logger.enabled(Level::Info) {
        return Ok(());
    }
    let scope = Scope::new().with_value("job_id", job);
    ctx.logger.info_with_context("jobs", "completed", &scope)
}
```

| 调用 | 返回与使用方式 |
| --- | --- |
| `ctx.logger.enabled(level)` | 按精确级别判断是否有输出。创建昂贵的消息或上下文前先检查。 |
| `ctx.logger.with_context(role, generation, slot)` | 派生一个 `Logger`，替换角色 `&str`、代号 `Option<u64>` 和槽号 `Option<usize>`，沿用原队列、绑定字段和变量表。单条消息的变量通过 `log_with_context` 传入。 |
| `ctx.logger.info(target, message)`、`log(level, target, message)` | 返回 `io::Result<()>`。级别快捷方法有 `trace`、`debug`、`info`、`warn`、`error`。消息实现 `Display` 即可。 |
| `ctx.logger.with_fields(&[("job_id", job)])` | 返回 `io::Result<Logger>`，把字段复制到新记录器中。原记录器不变。 |
| `ctx.logger.info_with_fields(target, message, fields)` | 借用 `&[(&str, &str)]`，只在本条日志覆盖绑定值。也可用 `log_with_fields` 指定级别。 |
| `ctx.logger.log_with_context(level, target, message, &scope)` | 按格式惰性求值，同一名称每条记录只解析一次。各级别还有下表所列的快捷方法。 |
| `ctx.logger.module_fields()`、`variables()` | 前者按模板顺序迭代引用的非内置字段，后者借用当前变量表。可在启动时据此决定需要采集哪些业务数据。 |
| `ctx.logger.dropped_records()`、`failed_batches()` | 分别返回队列满丢弃的新记录数、至少一个输出写入失败的批次数，类型均为 `u64`。 |

快捷方法省略了 `level`，其余参数与对应的 `log`、`log_with_fields` 或 `log_with_context` 相同，均返回 `io::Result<()>`。

| 级别 | 普通消息 | 临时字段 | 变量上下文 |
| --- | --- | --- | --- |
| `Level::Trace` | `trace` | `trace_with_fields` | `trace_with_context` |
| `Level::Debug` | `debug` | `debug_with_fields` | `debug_with_context` |
| `Level::Info` | `info` | `info_with_fields` | `info_with_context` |
| `Level::Warn` | `warn` | `warn_with_fields` | `warn_with_context` |
| `Level::Error` | `error` | `error_with_fields` | `error_with_context` |

[Logger](../src/logging.rs) 的字段列表最多 64 项，绑定后合计也不能超过 64 项。字段名无效、重复、未知或只读时，字段校验返回 `InvalidInput`。禁用的级别直接跳过单条日志的字段校验。每条记录含换行最多 4096 字节。启用输出时，成功意味着记录已入队。若[写入队列](../src/logging/writer.rs)在指定等待时间后仍满，丢弃新记录并返回 `WouldBlock`，默认不等待。写入线程已停止会返回 `BrokenPipe`。记录失败时避免在事件循环中反复重试。

## 定时器与本地事件

### 注册和取消定时器

[TimerService](../src/timer.rs) 使用单调时钟。回调类型为 `Fn(TimerId) + Send + Sync + 'static`。用 `move` 捕获所需的私有句柄。下面的回调仅标记有工作可做，由后续 `tick` 取走标记并处理一批任务。

```rust
use aeg_maia::{module::WorkerContext, timer::{TimerError, TimerId}};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::time::Duration;

fn schedule_check(ctx: &WorkerContext, due: Arc<AtomicBool>) -> Result<TimerId, TimerError> {
    ctx.timers.schedule_interval(Duration::from_secs(1), move |_| {
        due.store(true, Ordering::Release);
    })
}
```

| 在 `ctx.timers` 上调用 | 返回与使用方式 |
| --- | --- |
| `schedule_once(delay, callback)`、`schedule_at(deadline, callback)` | 传入相对 `Duration` 或绝对 `Instant`，返回 `Result<TimerId, TimerError>`。即使延迟为零也不会在注册时同步执行。 |
| `schedule_interval(interval, callback)` | 同样返回定时器 ID 或错误。首个周期后触发，周期向上取整到毫秒，错过的周期合并处理。回调内可用同一 ID 取消下一次触发。 |
| `reset(id, delay)`、`reset_at(id, deadline)` | 返回 `Result<bool, TimerError>`。保留 ID 和回调，周期长度不变。ID 失效或属于其他服务时返回 `Ok(false)`。 |
| `cancel(id)`、`contains(id)` | 返回 `bool`，分别表示是否取消了待执行任务、是否仍有待执行任务。一次性任务触发后原 ID 失效。 |
| `backend()`、`len()`、`is_empty()` | 查看后端 `TimerBackend::Wheel` 或 `RbTree`、本 Worker 的待执行总数以及队列是否为空。 |

零周期返回 `ZeroInterval`，时间超出可表示范围返回 `OutOfRange`，服务已关闭时注册或改期返回 `Closed`。跨线程调度不会主动唤醒等待中的事件循环。Core 负责 `dispatch_with_budget` 和 `shutdown`。模块应保存自己的 ID，在排空或停止时取消任务。定时器本身不会延长 Worker 的排空时间。详见[定时器运行时](timer-runtime.md)。

### 在同一 Worker 内发布事件

[EventBus](../src/event.rs) 适合进程内同步通知。同一 Worker 内的模块通过 `ctx.events` 交换事件。`EventBus::new()` 创建独立总线，有自己的订阅列表，适合隔离测试。下面把任务完成事件的负载长度交给订阅者统计。

```rust
use aeg_maia::{event::Event, module::WorkerContext};
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

fn observe_once(ctx: &WorkerContext, total: Arc<AtomicUsize>) {
    let id = ctx.events.subscribe("jobs.done", Arc::new(move |event| {
        total.fetch_add(event.payload.len(), Ordering::Relaxed);
    }));
    ctx.events.publish(&Event { topic: "jobs.done".into(), payload: vec![1, 2] });
    ctx.events.unsubscribe(id);
}
```

`subscribe(topic, handler)` 接受 `&str` 和 `Arc<dyn Fn(&Event) + Send + Sync>`，返回本总线的 `SubscriptionId`。`publish(&event)` 返回 `()`，按主题精确匹配，在发布线程按订阅顺序同步调用。回调执行时总线已释放锁，回调的 panic 会传播给发布者。`unsubscribe(id)` 返回是否移除了订阅，已进入本次快照的回调仍会执行。长期订阅应在模块状态保留 ID，停止时从原总线移除。

## 跨 Worker 消息与控制 IPC

### 选择目标和发送消息

用 [PeerDirectory](../src/module.rs) 查询目标，再调用 [PeerTransport](../src/peer.rs)。`PeerInfo` 包含 `slot: usize`、`pid: i32`、`generation: u64` 和 `incarnation: u64`。发送时校验完整身份。下面限定为本代的另一个 Worker，接收模块须已注册并实现消息处理。

```rust
use aeg_maia::module::WorkerContext;
use std::io::{self, Error, ErrorKind};

fn notify(ctx: &WorkerContext, slot: usize, payload: &[u8]) -> io::Result<()> {
    let target = ctx.peers.peer(slot)
        .filter(|p| p.generation == ctx.generation)
        .ok_or_else(|| Error::new(ErrorKind::NotFound, "no peer in this generation"))?;
    ctx.peer_transport.try_send(&target, "jobs", payload)
}
```

| 调用 | 返回与使用方式 |
| --- | --- |
| `ctx.peers.peers()`、`peer(slot)` | 返回其他 Worker 的 `Vec<PeerInfo>` 快照或单个 `Option<PeerInfo>`。目录可能同时包含不同代的进程。 |
| `ctx.peer_transport.try_send(&target, module, payload)` | 一次发送一个数据报，返回 `io::Result<()>`。目标模块名长 1 至 256 个 UTF-8 字节，`&[u8]` 负载最多 `MAX_PEER_PAYLOAD`，即 16 KiB。 |
| `ctx.peers.reaped()` | 返回 `Arc<BTreeMap<usize, u64>>`，记录本 Master 已确认退出的每个槽位的最新实例号。 |
| `ctx.peers.shared_slot(ctx.slot)`、`shared_reaped()` | 返回自己的共享槽号和跨 Master 的退出快照。仅当同一共享槽已确认退出的实例号大于等于租约记录的实例号，才可回收该租约。目录中缺少目标不足以证明进程已退出。 |

创建租约时，由持有者把 `(ctx.peers.shared_slot(ctx.slot), ctx.incarnation)` 一起写入共享记录。[Worker 的进程目录](../src/process/worker.rs)挂接共享映射后，`shared_slot` 返回调用者自己的共享槽。回收方必须读取记录中的槽号，不能用 `shared_slot(peer.slot)` 推算其他进程的共享槽。

目标已变更时返回 `NotFound`，向自己发送、目标模块无效或消息过大时返回 `InvalidInput`。遇到 `WouldBlock` 时由模块决定稍后重试或丢弃。没有自动排队或重发。发送成功仅说明对端内核接收了数据报，接收方目录更新落后时仍可能丢弃消息。需要确认处理结果时，应用应约定消息编号、确认和超时策略。

接收端通过 `on_peer_message` 获得 `PeerMessage { sender, payload }`。回调在排空期间仍可执行。返回错误会让 Core 记录警告并结束本条处理。实现可参考 [ACME 证书发布通知](../modules/acme/src/distribution.rs)和[接收回调](../modules/acme/src/lib.rs)。

### 控制通道由 Core 管理

[控制协议](../src/ipc.rs)用于 Master 与 Worker 之间的配置快照、就绪、激活、成员变化和排空通知。`WorkerContext` 不提供控制通道句柄。模块通过生命周期回调、`accepting` 和 `peers` 感知这些变化。

调试时可用 `Packet` 和 `FrameHeader` 核对消息类型、长度和描述符数量。完整接口、消息编号和独立通道示例见[控制消息与 Linux 平台接口](core-ipc-api.md)。

## 私有缓冲与共享内存

### 按需借用缓冲

同一 Worker 中的模块共用 `ctx.pool`。克隆 [`BufferPool`](../src/memory.rs) 会共享本进程的缓存，其他 Worker 各有独立的池。需要跨进程保留的数据应放在[共享区](core-shared-api.md)。

| 接口 | 返回类型 | 用途与限制 |
| --- | --- | --- |
| `BufferPool::new(max_cached_bytes: usize, idle: Duration)` | `Self` | 创建独立缓冲池。任一参数为零时禁用缓存。运行配置中的 `memory.pool_max_cached_bytes` 和 `memory.pool_idle_ms` 均要求正值。 |
| `BufferPool::acquire(&self, len: usize)` | `PooledBuffer` | 返回恰好 `len` 个可见的零字节。非零容量向上取整到 2 的幂。无法表示的大小会触发 panic，应提前校验外部长度。 |
| `BufferPool::cached_bytes(&self)` | `usize` | 返回闲置缓冲的底层总字节数，包含桶内填充。在用缓冲和管理开销不计入缓存上限。 |
| `BufferPool::reclaim_idle(&self)` | `usize` | 清除闲置时间达到阈值的缓冲，返回此次移除的底层字节数。Core 定期回收 `ctx.pool`。独立创建的池需要调用方安排回收。 |

`let mut buf = ctx.pool.acquire(8192);` 得到的 `PooledBuffer` 可通过 `Deref` 和 `DerefMut` 当作字节切片使用。它持有池的引用。离开作用域或 `drop(buf)` 时，整块分配会清零。超出剩余预算的缓冲直接释放。

### 回收空闲连接表容量

| 接口 | 返回类型 | 用途与限制 |
| --- | --- | --- |
| `ConnectionTableReclaim::target(&mut self, len: usize, capacity: usize)` | `Option<usize>` | 接收表内元素数和当前容量。返回 `None` 时维持容量，返回 `Some(n)` 时由调用者执行 `shrink_to(n)`。 |

为每张本地连接表保留一个 `ConnectionTableReclaim::default()` 实例。每轮都用同一个实例调用 `target`，包括没有连接活动的轮次。容量小于 64 或占用超过四分之一会重置计时。持续低占用至少 2 秒后，空表返回 `Some(0)`，非空表返回 `Some(max(16, 2 * len))`，然后重新计时。可参照 [Stream 的 TCP 会话表](../modules/stream/src/tcp.rs)。

### 绑定命名共享区

从 [`ctx.shared` 的通用接口](core-shared-api.md)可查询完整的方法签名、参数和错误处理。存储常用数据结构时可直接[选择共享容器](core-shared-containers.md)。需要自己管理变长记录时，参照 [Slab 的读写示例](core-shared-slab.md)。

跨 Worker 累计请求数时，先声明 `Counter::zone("requests")`。假设注册实例名为 `jobs`，在启动时查找限定名并绑定一次，后续请求复用返回的句柄。

```rust
use aeg_maia::{containers::Counter, module::WorkerContext};

fn request_counter(ctx: &WorkerContext) -> Result<Counter, String> {
    let region = ctx.shared.region("jobs::requests").map_err(|e| e.to_string())?;
    Counter::attach(region).map_err(|e| e.to_string())
}
```

`counter.add(1)` 和 `counter.sub(1)` 返回修改前的值，`counter.load()` 返回当前值。[标准容器](../src/containers.rs)还提供 `Bitmap` 位操作、`Dict` 字节键值、`RBTree` 有序整数键值、`Queue` 变长队列和 `RingBuffer` 定长队列。各容器的 `attach(region)` 会检查声明布局。

| 接口 | 返回与约束 |
| --- | --- |
| `ctx.shared.zones()`、`region(name)` | 查看 `&[ZoneSpec]` 或按 `模块名::区名` 获取 `io::Result<Region>`。未知名称返回 `InvalidInput`。句柄只在本进程内保存。 |
| `region.spec()`、`header()`、`shard(key)` | 读取声明、检查区域头或按字节键选分片，分别返回 `&ZoneSpec`、`io::Result<RegionHeader>` 和 `usize`。 |
| `region.atomic(shard, offset)` | Atomic 区返回 `io::Result<&AtomicU64>`。分片内的字节偏移必须按 8 对齐且不能越界。多字段发布顺序由调用方保证。 |
| `ctx.shared.try_region(name)`、`region.try_lock(shard)` | 前者仅限单分片 Raw 区，后者按 Raw 分片取锁。成功返回 `Ok(Some(guard))`，竞争时返回 `Ok(None)`，参数或锁异常返回 I/O 错误。 |
| `region.read_slab(shard, validate, read)`、`with_slab(shard, validate, operation)` | 在 Slab 分片锁内只读或修改，返回 `memory::Result<T>`。提供有界的一致性检查用于持锁者异常退出后的恢复。视图只在闭包内有效。 |
| `ctx.shared.load(i)`、`store(i, n)`、`fetch_add(i, n)` | 访问公共原子槽，索引须小于 `ctx.shared.len()`。`fetch_add` 返回旧值。槽 0 由 `counter()` 读取，`increment_counter()` 返回递增后的新值。模块独立统计宜使用命名计数器。 |

### 处理竞争与异常退出

Raw 区写入前检查 `guard.owner_died()`，并用 `begin_update()` 标记写入。后者为真表示上次写入中断。若持锁者异常退出，先验证或修复数据，确认一致后再调用 `make_consistent()`。无法证明一致时用 `quarantine()` 隔离分片。用 `with_bytes` 在闭包内操作数据，或调用 `read(offset, len, align)`、`write(offset, src, align)` 复制字节，对齐可选 1、2、4、8。完整更新后调用 `commit_update()`，释放守卫即可解锁。

容器返回 `Busy` 时可交回事件循环稍后再试，`Full` 表示容量不足，`Stale` 表示句柄失效。遇到 `Corrupt` 或 `Quarantined` 停止使用相关数据。锁内避免网络、磁盘、日志、等待和重入。普通错误不会自动撤销已完成的写入。

共享区只能保存可重定位的数据。将 `Arc`、`Vec`、连接、普通互斥锁和上下文留在 Worker 内。可参考[区域类型与分片](../src/memory/zone.rs)、[共享区访问与恢复](../src/memory/shared/zone.rs)和[共享内存模块接入](shared-memory.md#模块接入)。
