# 进程状态与配置类型

在 Linux 和 Windows 上，独立的 Rust 工具可以用 `aeg_maia::process` 查询本机 Master，读取与 [`status --json`](../README.md#运行状态查询) 相同的[状态快照](../src/process/status.rs)。模块内要看本代的运行参数，直接读取 [`ctx.config`](core-worker-api.md#读取当前配置)。磁盘配置可能已经变更，甚至还没有通过预检。

## 用 Rust 查询正在运行的实例

以下示例适用于已依赖 `aeg-maia` 的独立二进制工程。将代码保存为 `src/main.rs`，在服务工作目录运行。使用自定义 PID 文件时修改传给 `status` 的路径。Linux 查询进程与 Master 须使用相同的有效 UID，位于相同的 PID 命名空间和网络命名空间，双方 PID 均大于 1。Windows 上使用同一登录会话。

```rust
use aeg_maia::process::{self, RuntimeStatus, WorkerState};
use std::path::Path;

fn main() -> Result<(), String> {
    let state: RuntimeStatus = process::status(Path::new("aeg-maia.pid"))?;
    let active = state
        .workers
        .iter()
        .filter(|w| w.state == WorkerState::Active)
        .count();
    println!(
        "master={} active={}/{}",
        state.master_pid, active, state.configured_workers
    );
    for worker in &state.workers {
        let id = &worker.identity;
        println!(
            "slot={} pid={} generation={} incarnation={} state={:?}",
            id.slot, id.pid, id.generation, id.incarnation, worker.state
        );
    }
    if let Some(reload) = &state.last_reload {
        println!(
            "reload #{} {:?} {:?}",
            reload.sequence, reload.command, reload.result
        );
    }
    if let Some(udp) = &state.managed_udp {
        println!(
            "udp={:?} partitions={}/{}",
            udp.phase, udp.serving_partitions, udp.expected_partitions
        );
    }
    Ok(())
}
```

在默认示例中，两个 Worker 都已服务时会看到 `active=2/2`。配置未变时执行 `-s reload-if-changed`，完成后再查询，首次记录显示 `reload #1 IfChanged Skipped`。接着执行 `-s reload`，换代成功后显示 `reload #2 Force Success`。示例用 `Debug` 输出枚举，JSON 使用下表中的字符串。下列内容摘自跳过换代时的 `last_reload` 对象。

```json
{
  "sequence": 1,
  "completed_at_unix_ms": 1798887757076,
  "command": "reload-if-changed",
  "result": "skipped",
  "generation": null,
  "reason": "configuration unchanged"
}
```

### 查询与控制函数

`status` 调用期间如果 PID 文件身份或 Master 发生变化，查询返回错误。热升级后重新查询，以新的 `master_pid` 建立记录。启动与升级入口见[进程控制接口](core-module-api.md#控制命令与重载边界)。

| 函数 | 返回值 | 何时使用 |
| --- | --- | --- |
| `process::status(path: &Path)` | `Result<RuntimeStatus, String>` | 读取一个一致快照，无需重新加载配置。失败时保留错误，不能将失败解释为零个 Worker。 |
| `process::control(path: &Path, command: Control)` | `Result<i32, String>` | 发送异步命令，成功返回目标 PID。重载是否完成要看后续快照。 |
| `process::is_master_running(path: &Path)` | `bool` | 探测 PID 文件锁。打开或检查失败也可能返回 `false`。 |
| `process::is_alive(pid: i32)` | `bool` | 探测给定 PID。无权限时也可能返回 `true`，无法确认进程身份或就绪状态。 |
| `process::run(path: &Path, registry: Registry)` | `Result<(), String>` | 在当前进程启动前台服务，传入配置入口和模块注册表。Linux 使用单线程 Master，Windows 的 Worker 会重新进入此入口。 |
| `process::upgrade(path: &Path, pid_file: &Path, registry: Registry)` | `Result<(), String>` | 从新程序接管原有监听。传入新配置入口、旧 Master 的 PID 文件和新注册表。接管后继续运行前台服务。 |

## RuntimeStatus 快照

同名字段直接对应 JSON 键。除特别说明外，`Option` 的 `None` 输出为 `null`。

| Rust 字段 | 类型 | 读取方式 |
| --- | --- | --- |
| `RuntimeStatus.master_pid` | `u32` | 本次响应的 Master PID，作为区分热升级前后快照的依据。 |
| `RuntimeStatus.state` | `MasterState` | 先判断 Master 是否仍在启动或已开始停服。 |
| `RuntimeStatus.active_generation` | `Option<u64>` | 最近提交的活跃代。停止时仍可能保留代号。 |
| `RuntimeStatus.pending_generation` | `Option<u64>` | 启动中的候选代。等待排空名额时可能尚未分配。 |
| `RuntimeStatus.draining_generations` | `Vec<u64>` | 等待回收的排空代，停服期间还可包含活跃代。 |
| `RuntimeStatus.configured_workers` | `usize` | 当前配置的目标进程数。换代时新旧进程并存，进程表长度可能更大。 |
| `RuntimeStatus.restarting_slots` | `Vec<usize>` | 等待补拉的槽位，用来解释短时缺员。 |
| `RuntimeStatus.workers` | `Vec<WorkerStatus>` | 逐一检查尚未回收的进程。 |
| `RuntimeStatus.reload_in_progress` | `Option<ReloadMode>` | 正在处理的重载，包含等待排空名额的请求。 |
| `RuntimeStatus.last_reload` | `Option<ReloadStatus>` | 本 Master 最近完成的重载记录。首次启动不产生记录。 |
| `RuntimeStatus.managed_udp` | `Option<ManagedUdpStatus>` | 仅用于 Core 托管的普通 UDP 监听。未启用时 JSON 整个省略该键。 |

### Master 与 Worker

| 枚举值 | JSON | 判断依据 |
| --- | --- | --- |
| `MasterState::Starting` | `starting` | 还没有提交活跃代。 |
| `MasterState::Running` | `running` | 已有活跃代。仍要检查 Worker 数及服务状态。 |
| `MasterState::Stopping` | `stopping` | 已开始停止，等待子进程退出。 |

| Rust 字段 | 类型 | 读取方式 |
| --- | --- | --- |
| `WorkerStatus.identity` | `module::PeerInfo` | JSON 把 `slot`、`pid`、`generation` 和 `incarnation` 直接放在 `workers[]` 中。槽位可复用，同代补拉也会改变 `incarnation`。 |
| `WorkerStatus.state` | `WorkerState` | 区分候选代、活跃代和排空中的进程。 |
| `WorkerStatus.quiesced` | `bool` | 已确认停止新接入，仍可处理存量连接。 |

| 枚举值 | JSON | 判断依据 |
| --- | --- | --- |
| `WorkerState::Starting` | `starting` | 还未报告就绪。 |
| `WorkerState::Ready` | `ready` | 初始化完成，等待激活确认。 |
| `WorkerState::Activated` | `activated` | 已确认激活，但候选代尚未提交，或托管 UDP 读者尚未确认服务。 |
| `WorkerState::Active` | `active` | 已激活且属于活跃代，满足相应的 UDP 服务条件。 |
| `WorkerState::Draining` | `draining` | 已安排退役，结合 `quiesced` 判断是否停止新接入。 |
| `WorkerState::Terminating` | `terminating` | 已发起终止或强制清理。 |
| `WorkerState::Exiting` | `exiting` | Master 正在等待进程退出。 |
| `WorkerState::Failed` | `failed` | 控制通道故障，不能据此断定进程已被回收。 |

## 异步重载与完成记录

发送前记下 `master_pid` 和 `last_reload.sequence`，初始序号按 0 处理。检查同一 Master 的新完成记录时，结合命令、候选代和日志判断。重复信号可能合并，并发请求也可能先被拒绝。完成序号不具备请求 ID 的唯一对应关系。

| 命令 | 命令行 | 预期结果 |
| --- | --- | --- |
| `Control::Reload` | `-s reload` | 强制重载，适合原路径替换证书等场景。 |
| `Control::ReloadIfChanged` | `-s reload-if-changed` | 先检查配置输入是否发生变化。 |
| `Control::Reopen` | `-s reopen` | 重开日志文件，不产生重载记录。 |
| `Control::Stop` | `-s stop` | 请求优雅停服，可能取消未完成的重载。 |

| Rust 字段 | 类型 | 读取方式 |
| --- | --- | --- |
| `ReloadStatus.sequence` | `u64` | 从 1 开始，按完成顺序递增。 |
| `ReloadStatus.completed_at_unix_ms` | `u64` | 完成时的 Unix 时间，单位为毫秒。 |
| `ReloadStatus.command` | `ReloadMode` | 与发出的重载方式核对。 |
| `ReloadStatus.result` | `ReloadResult` | 区分提交、跳过和失败分支。 |
| `ReloadStatus.generation` | `Option<u64>` | 本次尝试获得的候选代号。回滚记录中也可能有值。 |
| `ReloadStatus.reason` | `Option<String>` | 原因摘要，详细错误查 Master 日志。 |

| 枚举值 | JSON | 使用场景 |
| --- | --- | --- |
| `ReloadMode::Force` | `reload` | 强制重新读取并尝试换代。 |
| `ReloadMode::IfChanged` | `reload-if-changed` | 仅在输入变化时尝试换代，JSON 保留连字符。 |
| `ReloadResult::Success` | `success` | 已提交，启用托管 UDP 时读者也已确认服务。 |
| `ReloadResult::Degraded` | `degraded` | 已提交但有托管 UDP 读者停用。检查分区覆盖，排除故障后重新加载。 |
| `ReloadResult::Skipped` | `skipped` | 输入未变，继续使用原代。 |
| `ReloadResult::Rejected` | `rejected` | 请求被拒绝，例如配置校验失败或正在交接。 |
| `ReloadResult::RolledBack` | `rolled_back` | 候选代启动或交接失败，提交前回滚。 |
| `ReloadResult::Cancelled` | `cancelled` | Master 停止时取消了重载。 |

## 托管 UDP 的分区覆盖与交接

`ManagedUdpStatus` 汇总所有托管监听。[交接阶段](../src/process/udp/broker.rs)是采样时的状态，查询者可能看不到短暂的中间阶段。判断是否全面恢复时，先看 `phase`，再核对 `serving_partitions` 与 `expected_partitions`。故障处理见[观察交接](udp-sessions.md#观察交接)。

| 枚举值 | JSON | 关注点 |
| --- | --- | --- |
| `UdpPhase::Preparing` | `preparing` | 启动候选代并预装会话，旧代仍可服务。 |
| `UdpPhase::Pausing` | `pausing` | 要求旧读者暂停接收。 |
| `UdpPhase::Freezing` | `freezing` | 结清已接收工作，等待旧读者冻结。 |
| `UdpPhase::Sealing` | `sealing` | 旧读者已冻结，等待候选代确认安装完成。 |
| `UdpPhase::Restoring` | `restoring` | 修复分区、重装读者或恢复执行权。 |
| `UdpPhase::Isolating` | `isolating` | 正在撤销权限，仍需等释放证明或进程退出。 |
| `UdpPhase::Resuming` | `resuming` | 已回滚，等待旧读者确认恢复。 |
| `UdpPhase::PartialServing` | `partial_serving` | 部分读者已服务，检查停用和恢复情况。 |
| `UdpPhase::Unavailable` | `unavailable` | 全部读者停用，已登记的套接字仍由 Master 保留。 |
| `UdpPhase::Detaching` | `detaching` | 新代已服务，等待旧引用解除。 |
| `UdpPhase::Serving` | `serving` | 本代已服务，旧引用已解除。 |
| `UdpPhase::Stopping` | `stopping` | Master 正在停止。 |

### 当前覆盖与累计计数

| Rust 字段 | 类型 | 统计对象 |
| --- | --- | --- |
| `ManagedUdpStatus.phase` | `UdpPhase` | 本次快照的交接阶段。 |
| `ManagedUdpStatus.registered_sessions` | `usize` | 已登记的上游套接字，不含未确认的本地创建。 |
| `ManagedUdpStatus.pending_releases` | `usize` | 等待解除跨进程引用的会话。 |
| `ManagedUdpStatus.serving_readers` | `usize` | 已确认首轮服务的读者角色。 |
| `ManagedUdpStatus.parked_readers` | `usize` | 已停用且未安排替代的读者角色。 |
| `ManagedUdpStatus.expected_partitions` | `usize` | 全部监听的逻辑分区总数。 |
| `ManagedUdpStatus.serving_partitions` | `usize` | 当前已确认服务的分区数，扣除修复中的分区。 |
| `ManagedUdpStatus.reinstalled_readers` | `u64` | 在相同 PID 内重装读者成功的次数。 |
| `ManagedUdpStatus.partition_repairs` | `u64` | 单分区修复完成次数。 |
| `ManagedUdpStatus.registry_reconnects` | `u64` | 替换故障登记通道完成次数。 |
| `ManagedUdpStatus.expired_parked_sessions` | `u64` | 读者停用期间按原空闲期限到期的会话数。 |
| `ManagedUdpStatus.detected_losses` | `u64` | 已观测到的拒绝与损失，不含未上报的网络丢包。 |
| `ManagedUdpStatus.loss_rollbacks` | `u64` | 累计损失变化导致交接受阻的次数。 |
| `ManagedUdpStatus.duplicate_registrations` | `u64` | 对已登记 ID 丢弃重复凭证的次数。 |
| `ManagedUdpStatus.stop_timeouts` | `u64` | 等待停权证明超时次数。超时本身不能证明可重新分配。 |

### 交接时间点

下列 `*_us` 字段来自 Master 的单调时钟，单位为微秒。0 表示事件尚未发生或尚未记录。只在同一 Master、同一 `timing_generation` 内计算时间差，例如用非零的 `covered_us.checked_sub(commit_us)` 求提交至完整覆盖的间隔。不要与 `completed_at_unix_ms` 相减。

| Rust 字段 | 类型 | 观测事件 |
| --- | --- | --- |
| `ManagedUdpStatus.timing_generation` | `u64` | 本组记录所属的换代尝试。 |
| `ManagedUdpStatus.generation_start_us` | `u64` | 开始准备首个候选 Worker。 |
| `ManagedUdpStatus.fork_done_us` | `u64` | 最后一个候选进程接入，Windows 对应进程创建。 |
| `ManagedUdpStatus.pause_us` | `u64` | 开始要求旧读者暂停。 |
| `ManagedUdpStatus.commit_us` | `u64` | 向候选代提交所有权。 |
| `ManagedUdpStatus.first_read_us` | `u64` | 收到第一个进入读循环的确认。 |
| `ManagedUdpStatus.covered_us` | `u64` | 全部读者确认完成首次覆盖。 |
| `ManagedUdpStatus.retired_us` | `u64` | 提交后最近一次观察到旧 Worker 退出。 |

## 从运行参数定位配置类型

下面从 Rust 类型定位 TOML 路径。完整取值范围、默认值和跨字段约束见[主配置](../examples/maia.toml)。`aeg_maia::config` 提供 [Core 配置类型](../src/config.rs)，日志类型从 `aeg_maia::logging` 导入。需要按注册表检查模块或保留变量计划时，使用[应用预检入口](core-module-api.md#加载配置与运行入口)。

| 接口 | 返回值 | 使用场景 |
| --- | --- | --- |
| `Config::load(path: impl AsRef<Path>)` | `Result<Self, String>` | 展开通用 include 并校验 Core 配置。业务模块仍需通过注册表校验。 |
| `Config::validate(&self)` | `Result<(), String>` | 校验内存中的 Core 配置值。 |
| `ConfigSource::open(path: &Path)` | `io::Result<(File, Self)>` | 模块扩展配置时读取普通文件，保留并返回文件身份。 |
| `ConfigSource::open_no_follow(path: &Path)` | `io::Result<(File, Self)>` | 额外拒绝末级符号链接或重解析点。父目录策略仍由调用方决定。 |

| Rust 字段 | 类型 | TOML 入口 |
| --- | --- | --- |
| `Config.process` | `ProcessConfig` | `[process]` 管理新代 Worker 规模、生命周期和异常补拉。 |
| `Config.memory` | `MemoryConfig` | `[memory]` 区分进程私有缓存与共享映射预算。 |
| `Config.timer` | `TimerConfig` | `[timer]` 选择进程私有的定时器后端。 |
| `Config.logging` | `LogConfig` | `[logging]` 提供格式、输出、队列和轮转策略。 |
| `Config.modules` | `BTreeMap<String, toml::Value>` | `[modules.<实例名>]` 保存各模块自行解析的值，按注册实例名查找。 |

### 进程与重启策略

`ProcessConfig` 下的字段与 `process.<字段名>` 对应。以下按开发时常用的类型分组。

| Rust 字段 | 类型 | 用途 |
| --- | --- | --- |
| `ProcessConfig.workers` | `usize` | 每代目标 Worker 数。 |
| `ProcessConfig.pid_file` | `PathBuf` | 当前服务工作目录下的相对路径或绝对路径。 |
| `ProcessConfig.network_event_batch` | `usize` | 每轮网络轮询收取的就绪事件数上限。 |
| `ProcessConfig.worker_cpu_affinity` | `WorkerCpuAffinity` | 按本代启动顺序分配逻辑 CPU。 |
| `ProcessConfig.worker_identity` | `Option<WorkerCredentials>` | Linux 的 `uid` 和 `gid` 均为 `u32`。省略时继承 Master 身份。 |
| `ProcessConfig.worker_limits` | `WorkerLimits` | Linux 资源限制。每个值都是 `Option<u64>`，缺省继承。 |
| `ProcessConfig.startup_timeout_ms` | `u64` | 限制候选代启动时间。 |
| `ProcessConfig.drain_timeout_ms` | `u64` | 限制优雅排空时间，0 表示不设期限。 |
| `ProcessConfig.kill_timeout_ms` | `u64` | 终止后等待强制清理的时限。 |
| `ProcessConfig.max_draining_generations` | `usize` | 并存的排空代数上限。 |
| `ProcessConfig.draining_overflow` | `DrainingOverflow` | 达到排空代数上限时的处理策略。 |
| `ProcessConfig.restart` | `RestartConfig` | 对应 `[process.restart]`，控制同代补拉。 |

| 枚举值 | TOML 值 | 使用场景 |
| --- | --- | --- |
| `WorkerCpuAffinity::Explicit` | `[]` 或 `[0, 1]` | 载荷为 `Vec<usize>`。空数组继承掩码，非空数组为每个 Worker 指定一个可用 CPU，允许重复。 |
| `WorkerCpuAffinity::Auto` | `"auto"` | 按允许的逻辑 CPU 编号升序循环分配。 |
| `WorkerCpuAffinity::AutoAvoidRx` | `"auto_avoid_rx"` | Linux 建代时优先选择累计 NET_RX 较少的 CPU。 |
| `DrainingOverflow::Reject` | `"reject"` | 保留排空代，拒绝新一轮换代。 |
| `DrainingOverflow::TerminateOldest` | `"terminate_oldest"` | 终止最老的排空代并等待回收，可能中断其连接。 |

| Rust 字段 | 类型 | 用途 |
| --- | --- | --- |
| `RestartConfig.max_retries` | `u32` | 每个槽位在窗口内最多补拉次数，0 关闭自动补拉。 |
| `RestartConfig.window_ms` | `u64` | 统计重试次数的时间窗口。 |
| `RestartConfig.backoff_ms` | `u64` | 初始退避时间，0 允许立即重试。 |
| `RestartConfig.max_backoff_ms` | `u64` | 退避上限，不得小于初始值。 |

### Linux Worker 身份与资源

`WorkerCredentials` 对应 `process.worker_identity`，`WorkerLimits` 对应 `process.worker_limits`。资源项为 `None` 时继承 Master 的限制。配置生效时机与核验方法见 [Worker 进程策略](worker-process.md#特权进程的职责)。

| Rust 字段 | 类型 | 系统含义 |
| --- | --- | --- |
| `WorkerCredentials.uid` | `u32` | 非 root 用户 ID。 |
| `WorkerCredentials.gid` | `u32` | 非 root 组 ID。 |
| `WorkerLimits.nofile` | `Option<u64>` | `RLIMIT_NOFILE`，允许分配的最高文件描述符编号加一。 |
| `WorkerLimits.address_space_bytes` | `Option<u64>` | `RLIMIT_AS`，包含继承映射的虚拟地址空间字节数。 |
| `WorkerLimits.cpu_seconds` | `Option<u64>` | `RLIMIT_CPU`，进程累计 CPU 秒数。 |
| `WorkerLimits.file_size_bytes` | `Option<u64>` | `RLIMIT_FSIZE`，单文件大小上限。 |
| `WorkerLimits.core_bytes` | `Option<u64>` | `RLIMIT_CORE`，普通 core 转储大小上限。 |
| `WorkerLimits.nproc` | `Option<u64>` | `RLIMIT_NPROC`，同一实际 UID 下的线程总数上限。 |

### 内存、定时器与常量

| Rust 字段 | 类型 | 用途 |
| --- | --- | --- |
| `MemoryConfig.pool_max_cached_bytes` | `usize` | 每个 Worker 的私有内存池缓存上限。 |
| `MemoryConfig.pool_idle_ms` | `u64` | 私有缓存空闲回收时间。 |
| `MemoryConfig.shared_bytes` | `usize` | 为共享映射的基础区域预留容量。 |
| `MemoryConfig.region_bytes` | `usize` | 具名区域、锁和对齐的额外预算。旧键 `generation_shared_bytes` 也映射到此字段。 |
| `TimerConfig.backend` | `timer::TimerBackend` | `timer.backend` 的 `"wheel"` 对应 `TimerBackend::Wheel`，`"rbtree"` 对应 `TimerBackend::RbTree`。更换后端需要新 Master。 |

| 常量 | 值 | 适用配置 |
| --- | --- | --- |
| `config::DEFAULT_NETWORK_EVENT_BATCH` | `512usize` | 省略 `process.network_event_batch` 时使用。 |
| `config::MAX_NETWORK_EVENT_BATCH` | `65536usize` | `process.network_event_batch` 的上限。 |
| `config::MAX_TIMEOUT_MS` | `86400000u64` | 进程启动、排空、终止、重试窗口与退避，以及 `memory.pool_idle_ms` 的毫秒上限。各项是否允许 0 由对应配置决定。 |
| `config::MIN_SHARED_BYTES` | `4096usize` | `memory.shared_bytes` 的下限。实际布局还需通过共享映射检查。 |

### 按日志级别查找输出

`Config.logging.outputs` 的类型为 [`logging::LogOutputs`](../src/logging.rs)。各字段都是 `Vec<String>`，以 `LogOutputs.warn` 为例，TOML 路径为 `logging.outputs.warn`。下面是程序缺省值，调用方式见[写入带字段的日志](core-worker-api.md#写入带字段的日志)。

| Rust 字段 | 日志级别 | 默认输出 |
| --- | --- | --- |
| `LogOutputs.trace` | `Level::Trace` | `["null"]` |
| `LogOutputs.debug` | `Level::Debug` | `["null"]` |
| `LogOutputs.info` | `Level::Info` | `["console"]` |
| `LogOutputs.warn` | `Level::Warn` | `["console"]` |
| `LogOutputs.error` | `Level::Error` | `["console"]` |
