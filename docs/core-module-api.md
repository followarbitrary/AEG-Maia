# Module 与 Registry 接口

最小模块只需实现 `Module::name`，其余方法都有默认实现。第一次接入可以先完成[从零创建业务模块](core-new-module.md)，再按下表跳转到所需方法的签名和调用约定。

| 要做的事 | 从哪些方法开始 |
| --- | --- |
| 注册并校验实例 | [`name`](#modulename)、[`Registry::register`](#registryregister)、[`validate`](#modulevalidate)，有模块专用文件时加 [`expand_config`](#moduleexpand_config) |
| 接收 TCP 连接 | [`listeners`](#modulelisteners)、[`on_connection`](#moduleon_connection)、[`tick`](#moduletick) |
| 接收普通 UDP 数据 | [`udp_listeners`](#moduleudp_listeners)、[`udp_policy`](#moduleudp_policy)，托管会话还需 [`udp_handler`](#moduleudp_handler) |
| 提供 QUIC 服务 | [`udp_listeners`](#moduleudp_listeners)、[`is_quic_listener`](#moduleis_quic_listener)、[`validate_and_declare_tls`](#modulevalidate_and_declare_tls) |
| 共享数据或注册变量 | [`shared_zones`](#moduleshared_zones)、[`register_variables`](#moduleregister_variables)、[`validate_variables`](#modulevalidate_variables) |
| 在 Worker 中持有状态 | [`start`](#modulestart)、[`quiesce`](#modulequiesce)、[`is_drained`](#moduleis_drained)、[`stop`](#modulestop) |

下文按实际调用阶段说明 [Module 和 Registry](../src/module.rs)。代码块只列签名，省略实现体和默认实现中未使用参数的前导下划线。`Registry` 指业务模块注册表，`variables::Registry` 指变量注册表。类型可从以下路径导入，按需保留。

```rust
use aeg_maia::{
    config::{Config, ConfigSource},
    memory::{RegionSpec, SharedMemory, ZoneSpec},
    module::{
        Module, QuicReceiveQueues, Registry,
        UdpPolicy, WorkerContext,
    },
    net::{
        self, AcceptedConnection, ListenerBinding,
        ListenerSpec,
        tls::{
            CertificateDeclaration, ClientTlsDeclaration,
            TlsContextManager, TlsContextSpec,
        },
    },
    peer, variables,
};
use std::{path::Path, sync::Arc};
```

接口中的 `ctx` 参数见 [WorkerContext 字段速查](core-worker-api.md#workercontext-字段速查)。监听、就绪订阅和非阻塞读写的配合方式见 [Core 网络接口](core-network-api.md)。

## 注册模块实例

[Module](../src/module.rs) 要求 `Send + Sync`。Linux 的单线程 Master 直接 `fork`，Windows 的 Worker 重新运行同一个程序并构造等价的注册表。构造器、注册函数、校验和规划回调不得启动线程、初始化异步运行时、创建套接字或持锁跨越 `fork`。同一配置可能被多次规划，实例名、声明内容和顺序都要稳定。

### `Registry::new`

```rust
pub fn new() -> Self;
```

创建空注册表，等价于 `Registry::default()`。Core 提供日志服务，只有业务模块需要注册。空注册表也可以配合仅包含 Core 配置的程序运行。

### `Module::name`

```rust
fn name(&self) -> &str;
```

**唯一必须实现的方法。** 返回在整个实例生命周期内保持不变的名字。例如返回 `"hello"` 时，Core 在 `[modules.hello]` 中查找配置。一个类型可创建多个实例，给每个实例不同的名字。此方法没有错误返回，名字不合法会在注册时被拒绝。

### `Registry::register`

```rust
pub fn register(
    &mut self,
    module: Arc<dyn Module>,
) -> Result<(), String>;
```

按调用顺序保存实例。实例名区分大小写，空名、重名、包含 `::` 或恰为 `logging`、`include` 的名字均返回 `Err`，失败的实例不会加入表中。装配入口声明的实例列表须与实际注册结果和顺序一致。

### `Registry::modules`

```rust
pub fn modules(&self) -> &[Arc<dyn Module>];
```

借用按注册顺序排列的实例切片。可用 `registry.modules().iter().map(|m| m.name())` 核对实例顺序。Worker 正序启动，逆序停止。例如 B 启动时需要 A 已完成初始化，就先注册 A，再注册 B。

## 加载配置与运行入口

### `Config::load` 和 `Config::validate`

```rust
pub fn load(path: impl AsRef<Path>) -> Result<Self, String>;
pub fn validate(&self) -> Result<(), String>;
```

[Config::load](../src/config.rs) 接收入口 TOML 文件路径，展开通用 `include`，再调用 `Config::validate` 检查进程、内存、日志及模块值中的非有限浮点数等约束。已有内存配置可直接调用 `validate`。两者都不需要业务注册表。

`Config.modules` 的类型是 `BTreeMap<String, toml::Value>`。Core 保留模块值，由各模块解析字段、应用默认值、拒绝非法组合。验证整个应用请使用下面的 `check`。

### `aeg_maia::check`

```rust
pub fn check(
    path: impl AsRef<Path>,
    registry: &Registry,
) -> Result<Config, String>;
```

[检查入口](../src/lib.rs) 借用业务注册表，返回完成模块扩展和校验的配置。错误通过 `Err(String)` 返回。检查会读取所需的 TLS 文件，但不启动 Worker、不绑定监听，也不创建 PID 和日志输出文件。运行时仍可能因端口占用或文件权限失败。

### `aeg_maia::check_with_variables`

```rust
pub fn check_with_variables(
    path: impl AsRef<Path>,
    registry: &Registry,
) -> Result<(Config, variables::Registry), String>;
```

执行与 `check` 相同的检查，额外返回本次校验使用的不可变变量表。适合在测试或嵌入程序中核对模块间的变量引用，无需再注册一遍。

### `aeg_maia::run`

```rust
pub fn run(
    path: impl AsRef<Path>,
    registry: Registry,
) -> Result<(), String>;
```

接收入口路径并取得业务注册表的所有权，在前台运行 Master，正常停机后返回 `Ok(())`。启动失败或进程后端不可用时返回 `Err`。即使刚做过 `check`，运行时也会重新加载。Linux 要求 Master 在每次 `fork` 前保持单线程。Windows 的自定义入口须允许 Worker 用等价注册表重入，保留 `AEG_MAIA_WORKER_BOOTSTRAP` 环境变量。

### `aeg_maia::cli::main`

```rust
pub fn main(
    make_registry: fn() -> Result<Registry, String>,
) -> std::process::ExitCode;
```

[统一命令行入口](../src/cli.rs) 接收一个能构造新注册表的函数指针。程序可直接从自己的 `main` 返回该退出码。帮助、状态查询、停止、重新打开日志和两种重载都跳过注册表工厂。`check`、`run`、升级和重启新 Master 时需要注册表。命令失败时打印错误并返回失败退出码。

## 校验顺序与检查结果

从文件执行 `check`、启动和实际进行的重载共用[加载流程](../src/lib.rs)。定位失败时，按以下次序检查。

1. Core 展开入口及包含文件，校验 Core 字段。Linux 和 Windows 再核对 CPU 掩码。
2. 按注册顺序，只为配置节存在的实例调用 `expand_config`。然后尝试[编码完整 Init 快照](../src/ipc.rs)，过大或无法编码的配置在这里失败。
3. Registry 拒绝 `[modules.logging]` 和未知实例。先收集**所有**模块的证书提供者，再逐个模块执行 `validate_and_declare_tls`、准备入站 TLS、调用 `client_tls_policies` 并准备出站 TLS。完成后核对提供者是否均被引用。
4. 检查 TCP 监听、UDP 接收策略和资源约束，再生成共享区计划。托管 UDP 的处理器也会在规划时构造和检查。
5. 注册 Core 内置日志变量和全部业务变量，冻结变量表，先校验日志模板，再校验各业务消费者。
6. Linux 和 Windows 另按目标平台的[原生布局](../src/process/ownership.rs)核对共享区、对齐开销与容量预算。

第 3 至 5 步是下面三种 Registry 校验方法共用的范围。它们直接接收 `&Config`，不会替调用方展开文件、运行 `expand_config`、检查完整 IPC 快照或核算目标平台映射大小。任一步返回 `Err` 都会中止本次校验。

### `Registry::validate`

```rust
pub fn validate(&self, config: &Config) -> Result<(), String>;
```

只需要判断业务配置能否通过校验时使用。成功返回 `Ok(())`，不保留变量表或 TLS 上下文。

### `Registry::validate_with_variables`

```rust
pub fn validate_with_variables(
    &self,
    config: &Config,
) -> Result<variables::Registry, String>;
```

成功后取得本次校验时冻结的变量表。即使只取变量表，仍会检查 TLS、监听和共享区声明。

### `Registry::validate_with_contexts`

```rust
pub fn validate_with_contexts(
    &self,
    config: &Config,
) -> Result<(variables::Registry, TlsContextManager), String>;
```

同时返回变量表和准备好的 TLS 上下文管理器，供调用方持有。结果只对应本次配置，不会安装到全局或业务注册表。

## 配置展开与 TLS

这里的 `Option<&toml::Value>` 只表示当前实例的配置节。未配置的已注册实例也会收到 `None`，模块需明确选择禁用、使用默认值或报错。接收 `&Config` 的方法可读取整份配置。声明回调中的 `Err` 会使检查或建代失败，错误信息应写明字段和原因，不要包含密钥内容。

### `Module::expand_config`

```rust
fn expand_config(
    &self,
    config: &mut toml::Value,
    directory: &Path,
) -> Result<Vec<ConfigSource>, String>;
```

Core 合并通用 `include` 后传入可修改的模块值和**入口文件所在目录**。默认不改值，返回空列表。只有需导入模块专用文件时才覆盖。Worker 不会对收到的快照再次执行此回调。

通过 [ConfigSource::open](../src/config.rs) 打开普通文件，从返回的 `File` 直接读取数据并写回 `config`。需要拒绝末级符号链接或重解析点时用 `open_no_follow`。释放文件句柄，返回所有输入的 `ConfigSource`，供 Master 按文件身份排查 PID 和日志冲突。读取或解析失败时返回 `Err`。

### `Module::certificate_providers`

```rust
fn certificate_providers(
    &self,
    config: Option<&toml::Value>,
) -> Result<Vec<CertificateDeclaration>, String>;
```

在任何入站上下文准备前声明动态证书，默认返回空列表。每条[声明](../src/net/tls/provider.rs)包含本地绑定名、非空且互异的 DNS 名称和稳定的配置标识。证书与私钥字段都要引用同一个 `provider://模块名/绑定名`。重复声明、缺失引用或未使用的提供者都会使校验失败。证书发布操作留到 Worker 阶段。

### `Module::validate_and_declare_tls`

```rust
fn validate_and_declare_tls(
    &self,
    config: Option<&toml::Value>,
) -> Result<Vec<TlsContextSpec>, String>;
```

Registry 调用此方法校验实例并收集[入站 TLS 策略](../src/net/tls/context.rs)。默认先调用 `self.validate(config)?`，再返回空列表。**覆盖后须自行完成业务校验**，Registry 不会再单独调用 `validate`。每个上下文用模块内唯一名称，声明证书路径或提供者引用，禁用的传输将对应 ALPN 设为 `None`。

### `Module::validate`

```rust
fn validate(
    &self,
    config: Option<&toml::Value>,
) -> Result<(), String>;
```

默认返回 `Ok(())`。无需入站 TLS 的模块通常只覆盖此方法，解析本实例的配置并校验字段。对不支持的字段、越界值或缺失的必填项返回 `Err`。不要把解析结果写进正在服务的实例。

### `Module::client_tls_policies`

```rust
fn client_tls_policies(
    &self,
    config: Option<&toml::Value>,
) -> Result<Vec<ClientTlsDeclaration>, String>;
```

本实例的入站 TLS 准备完成后，列出[出站策略](../src/net/tls/client.rs)的位置、有效策略及 TCP 或 QUIC 的 ALPN 组合，默认返回空列表。使用系统信任根的隐式默认策略也要声明。空的 `protocols` 仅用于校验显式文件，不会创建可连接的协议上下文。

## TCP、UDP 与 QUIC 监听

[监听声明](../src/net.rs)的 `name` 必须非空、不含 `::`，在本模块同一传输内唯一。`address` 用数字 IP 和非零端口。同一种传输、同一地址族和端口下，重复 IP 或通配 IP 与具体 IP 冲突。TCP 和 UDP 可以使用相同端口。声明阶段只返回数据，由 Master 管理套接字。

### `Module::listeners`

```rust
fn listeners(
    &self,
    config: &Config,
) -> Result<Vec<ListenerSpec>, String>;
```

根据配置列出本实例需要的 TCP 监听。默认返回空列表。每个本地名都应能由 `on_connection` 识别，非法地址应在解析或规划时返回错误。

### `Registry::listener_plan`

```rust
pub fn listener_plan(
    &self,
    config: &Config,
) -> Result<Vec<ListenerBinding>, String>;
```

按模块注册顺序调用 `listeners`，再按各模块声明顺序生成带实例名、本地名和地址的绑定列表。声明错误或地址冲突返回 `Err`。可在单元测试中核对路由归属，无需占用端口。

### `Module::udp_listeners`

```rust
fn udp_listeners(
    &self,
    config: &Config,
) -> Result<Vec<ListenerSpec>, String>;
```

一次列出本实例所有普通 UDP 和 QUIC 地址，默认返回空列表。实际分配到某个 Worker 的接收队列可能只覆盖部分地址，不能假设每个 Worker 都持有全部监听。

### `Registry::udp_listener_plan`

```rust
pub fn udp_listener_plan(
    &self,
    config: &Config,
) -> Result<Vec<ListenerBinding>, String>;
```

调用 `udp_listeners`，检查 UDP 名称和地址并按声明顺序返回绑定列表。此方法不检查接收策略。测试队列数量、平台限制或托管源地址冲突时，改用 `Registry::validate` 或 `aeg_maia::check`。

### `Module::udp_policy`

```rust
fn udp_policy(
    &self,
    config: &Config,
    name: &str,
) -> Result<UdpPolicy, String>;
```

完整规划时按监听本地名选择接收方式。默认返回 `Ok(UdpPolicy::PlainSingle)`。不符合目标平台或与 QUIC 策略冲突时校验失败。

| 策略 | 接收方式 |
| --- | --- |
| `PlainSingle` | 每个地址一个接收方。QUIC 监听也须保留这个返回值，实际队列另选。 |
| `PlainGroup(n)` | Linux 的固定队列组，`n` 为 1 至 256。模块需处理分给本 Worker 的每个队列。 |
| `SharedConcurrent` | Windows 多个 Worker 并发读取同一个独占绑定的套接字。 |
| `Managed(plan)` | Core 管理会话、源地址池和交接。还要实现 `udp_handler`。 |

### `Module::is_quic_listener`

```rust
fn is_quic_listener(&self, name: &str) -> bool;
```

收到本地监听名后标记其协议用途。默认 `false`。只有通过 Core QUIC 服务端处理的地址才返回 `true`。该判断会影响接收队列和跨代转发，同名监听的用途必须稳定。

### `Module::quic_receive_queues`

```rust
fn quic_receive_queues(
    &self,
    config: &Config,
) -> Result<QuicReceiveQueues, String>;
```

每次接收规划中，遇到本模块首个 QUIC 地址时调用一次，结果应用于其全部 QUIC 地址。Linux 默认 `PerWorker` 按初始 Worker 数建组。`Auto` 允许预留备用队列，`AtLeast(n)` 至少预留指定数量，范围 1 至 256，Windows 拒绝该显式下限。地址持续绑定时队列组大小不变，超过已有容量的要求会使重载失败。

### `Module::udp_handler`

```rust
fn udp_handler(
    &self,
    config: &Config,
    name: &str,
) -> Result<Box<dyn net::udp::Handler>, String>;
```

为指定的托管 UDP 监听构造处理器。默认返回 `Err`。在[预检](../src/net/udp.rs)时 Core 检查请求格式版本和操作容量后丢弃该实例，在[Worker 内](../src/process/udp/runtime.rs)于模块启动前重新构造。不要在构造过程中打开资源或依赖 `start` 已执行。构造失败会阻止规划或 Worker 初始化。

## 共享区与变量

### `Module::shared_regions`

```rust
fn shared_regions(
    &self,
    config: &Config,
) -> Result<Vec<RegionSpec>, String>;
```

旧接口按本地名称和字节数声明共享区，默认返回空列表。由 `shared_zones` 的默认实现调用。若覆盖了后者，需要自行决定是否合并这些声明。

### `Module::shared_zones`

```rust
fn shared_zones(
    &self,
    config: &Config,
) -> Result<Vec<ZoneSpec>, String>;
```

默认把 `shared_regions` 的每一项转换成单分片的原始字节区。需要类型化布局、分片或业务键版本时直接返回[完整的区域声明](core-shared-api.md#声明区域与分片)。保持区域顺序和布局跨代兼容，提前按容量上限规划。不能把进程内指针、Rust 容器、连接或 `WorkerContext` 写入共享映射。

### `Registry::zone_plan`

```rust
pub fn zone_plan(
    &self,
    config: &Config,
) -> Result<Vec<ZoneSpec>, String>;
```

调用 `shared_zones`，将本地名称限定为 `实例名::区域名`，再追加托管 UDP 所需区域。空名、名称含 `::`、重名、零字节、零分片或零版本都会失败。结果是声明列表，计算实际共享内存大小时还要计入锁、对齐及其他管理开销。

### `Registry::shared_plan`

```rust
pub fn shared_plan(
    &self,
    config: &Config,
) -> Result<Vec<RegionSpec>, String>;
```

先运行 `zone_plan`，再返回只保留限定名和每分片字节数的兼容视图。完整布局检查使用 `zone_plan`，避免丢失分片数、版本和类型信息。

### `Module::register_variables`

```rust
fn register_variables(
    &self,
    config: &Config,
    variables: &mut variables::RegistryBuilder,
) -> Result<(), String>;
```

在 Core 内置只读变量之后，把变量名和惰性取值函数加入构建器，默认直接成功。遇到重名应向上传递注册错误。注册时不要执行取值函数或捕获活动请求、Worker 资源。

### `Module::validate_variables`

```rust
fn validate_variables(
    &self,
    config: &Config,
    variables: &variables::Registry,
) -> Result<(), String>;
```

所有模块完成注册且日志模板通过校验后，使用只读变量表检查本模块消费的变量。允许引用注册顺序靠后的模块提供的名字。默认直接成功，遇到未知变量可返回含字段位置的错误。

### `Registry::variable_plan`

```rust
pub fn variable_plan(
    &self,
    config: &Config,
) -> Result<variables::Registry, String>;
```

单独执行上述变量注册、冻结和校验流程，成功后返回不可变的[变量定义](../src/variables.rs)。注册冲突、日志模板引用未知名字或模块拒绝配置均返回 `Err`。取值函数留在进程内，不通过 IPC 传递。

## 启动与提交

Linux Worker 继承 Master 准备的变量表和 TLS 上下文。[Windows Worker](../src/process/windows.rs) 从控制通道接收已展开的配置快照，重新运行 `Registry::validate_with_contexts`，核对 TLS 材料摘要、托管 UDP 计划并重建共享区布局。Windows 上启动和补拉时，进程仍需能读取这一代声明的证书与信任根。

### `Module::start`

```rust
fn start(&self, ctx: &WorkerContext) -> Result<(), String>;
```

每个 Worker 按注册顺序调用一次。默认直接成功。使用本进程的 `ctx` 初始化私有状态、取得已准备的服务句柄，必要时创建后台线程。此时还未允许接收新 TCP 连接。所有模块都成功后，Worker 才报告 `Ready`。

如果第 3 个模块返回 `Err`，[Worker](../src/process/worker.rs) 会先调用第 3 个模块的 `stop`，然后按第 2、第 1 个模块的顺序清理，后续模块不启动。这里不经过 `quiesce`。初始化一半时也必须能安全执行 `stop`。

### `Module::on_generation_committed`

```rust
fn on_generation_committed(
    &self,
    generation: u64,
    shared: &Arc<SharedMemory>,
);
```

[Master](../src/process/master.rs) 在首次启动或换代提交后按注册顺序调用，每个成功提交的代只调用一次。默认无操作。同代补拉不会触发此回调。这里没有错误返回，也无法再请求回滚。只执行耗时有界的非阻塞通知，例如向共享区写入原子标记。

`generation` 为当前 Master 内的代号。跨二进制升级时，如需在同一映射中比较提交顺序，先用 `shared.generation_id(generation)` 转成映射范围的代号。

## 连接与事件循环

[Worker 主循环](../src/process/worker.rs) 先处理控制消息及托管 UDP，随后分派进程间消息、网络就绪和允许接入的新连接，再推进定时器和各模块的 `tick`。每次回调都要限制工作量，遇到等待条件就交还控制权。单个客户端的协议错误应在连接内部处理，避免结束整个 Worker。

### `Module::accept_budget`

```rust
#[cfg(target_os = "linux")]
fn accept_budget(
    &self,
    ctx: &WorkerContext,
    budget: usize,
) -> usize;
```

仅 Linux 多 Worker 模式在取得接入互斥锁前调用。`budget` 是 Core 给当前监听的批次上限，返回值只能缩小它。返回 `0` 可暂时让出本轮，当前实现最多连续让出 3 次。默认在上限大于 1 且 `prefer_single_accept` 为真时返回 1，否则原样返回。不要阻塞或提前占用连接名额。

### `Module::prefer_single_accept`

```rust
#[cfg(target_os = "linux")]
fn prefer_single_accept(&self, ctx: &WorkerContext) -> bool;
```

默认 `false`。Linux 上可根据当前 Worker 的负载返回 `true`，让默认的 `accept_budget` 把本轮缩到一个连接。自定义 `accept_budget` 后，是否调用这个提示方法由模块决定。

### `Module::on_connection`

```rust
fn on_connection(
    &self,
    listener: &str,
    connection: AcceptedConnection,
    ctx: &WorkerContext,
) -> Result<(), String>;
```

[接入器](../src/process/acceptor.rs) 释放互斥锁后，传入模块本地监听名并移交非阻塞 TCP 连接的所有权。默认返回 `Err`。返回错误时 Core 记录警告并继续处理其他连接。模块负责释放被拒绝的连接，将仍需处理的连接保存在 Worker 私有状态中。

### `Module::on_peer_message`

```rust
fn on_peer_message(
    &self,
    message: peer::PeerMessage,
    ctx: &WorkerContext,
) -> Result<(), String>;
```

接收其他 Worker 直接发送给本实例的消息，传输层已核对发送方身份。默认返回 `Err`。错误仅拒绝该消息并记录警告。排空期间仍可收到消息，处理时要区分未完成的工作和新请求。

### `Module::on_network_ready`

```rust
fn on_network_ready(
    &self,
    ids: &[u64],
    ctx: &WorkerContext,
) -> Result<(), String>;
```

Linux 同步套接字唤醒调用 [net::dispatch_ready](../src/net/direct.rs) 并返回 `true` 时，Core 按就绪顺序将同一模块连续的一组本地 ID 交给此方法。先核对连接槽位的代号，丢弃已失效的 ID。默认返回 `Err`，错误会结束当前 Worker 的事件循环。

`dispatch_ready` 返回 `false` 时，调用方要自行安排后续处理。Windows、后台线程和定时器回调都走这一分支。Linux 边沿触发下，如果还没读写到 `WouldBlock` 就用完预算，也要主动安排下一轮继续处理。

### `Module::tick`

```rust
fn tick(&self, ctx: &WorkerContext) -> Result<(), String>;
```

每轮按注册顺序处理已有连接、主动连接尝试和待办任务，默认直接成功。激活前和排空期间也会执行，创建新业务前应检查 `ctx.accepting`。返回 `Err` 会结束 Worker 循环并进入清理，只用于进程无法继续工作的错误。

### `Module::has_pending_work`

```rust
fn has_pending_work(&self) -> bool;
```

Worker 选择下一次等待时长时查询。默认 `false`。若本轮预算用尽且有可立即执行的工作，返回 `true`，让下一轮不休眠，仍检查控制消息、网络和定时器。等待套接字就绪或未来期限时返回 `false`，避免忙等。检查可以短路，不能依赖此方法推进业务。

## 排空与停止

### `Module::quiesce`

```rust
fn quiesce(&self, ctx: &WorkerContext);
```

Worker 首次收到优雅退出请求时关闭新 TCP 接入并按注册逆序调用，默认无操作。停止创建新业务，取消不再需要的周期任务，保留处理在途请求的资源。`Quiesced` 只表示已停止接入，现有连接可能还在处理。

### `Module::is_drained`

```rust
fn is_drained(&self) -> bool;
```

默认 `true`。排空时，Core 在一轮处理结束后核对 UDP 交接及待发送转发消息等条件，再检查是否所有模块都返回 `true`。只要仍有需要等待的连接、请求或后台任务，就返回 `false`，由后续 `tick` 和回调推进。定时器本身不会阻止退出，这项检查也可能短路。

### `Module::stop`

```rust
fn stop(&self, ctx: &WorkerContext);
```

默认无操作。正常排空完成或事件循环返回错误时，Worker 逆序调用各模块的 `stop`。启动失败时只清理已经尝试启动的实例。释放进程私有资源，取消定时器，通知并回收本模块创建的线程。强制终止、崩溃或回滚清除候选进程时，不能假设清理回调一定执行。

## 控制命令与重载边界

### `aeg_maia::process`

[Linux](../src/process/mod.rs) 和 [Windows](../src/process/windows.rs) 公开以下进程接口。`control` 和 `status` 的 `path` 都指向 PID 文件。`run` 和 `upgrade` 的 `path` 指向配置入口。读取状态的完整示例和结果解释见[进程状态与配置类型](core-status-api.md)。

```rust
use aeg_maia::process::{Control, RuntimeStatus};

pub fn control(
    path: &Path,
    command: Control,
) -> Result<i32, String>;
pub fn status(path: &Path) -> Result<RuntimeStatus, String>;
pub fn is_master_running(path: &Path) -> bool;
pub fn is_alive(pid: i32) -> bool;
pub fn run(path: &Path, registry: Registry) -> Result<(), String>;
pub fn upgrade(
    path: &Path,
    pid_file: &Path,
    registry: Registry,
) -> Result<(), String>;
```

- `Control::Reload` 请求重新加载，`ReloadIfChanged` 仅在配置输入变化时换代，`Reopen` 重新打开日志，`Stop` 请求优雅停机。`control` 成功表示请求已发送，返回目标 Master 的 PID。要确认结果，请查询 [status](../src/process/status.rs) 中的 `active_generation`、`reload_in_progress` 和 `last_reload`。
- `is_master_running` 按 PID 文件检查实例。`is_alive` 只检查指定 PID，不能单凭 PID 判断是否还是同一实例。
- `process::run` 是前台运行的平台入口。`upgrade` 由新程序调用，传入新配置路径、原 Master 的 PID 文件路径和新注册表，接管兼容监听。成功后新程序继续在前台运行。

### 配置变化与回滚

1. **比较输入。** `reload-if-changed` 比较入口及递归包含的文件内容和有序通配匹配列表。没有变化时跳过模块回调。只更换证书或模块专用文件时，用 `reload` 强制加载。
2. **准备候选代。** 重载沿用原注册表。更换编入程序的模块需重新装配并启动新 Master。修改 `worker_identity` 或 `timer.backend` 也需要新 Master。修改 `pid_file`、共享内存预算或不兼容的共享区布局需完整重启。校验或资源准备失败时保留活跃代。
3. **启动和激活。** 普通重载中，Master 等待所有候选 Worker 报告 `Ready` 后发送 `Activate`。各 Worker 开始允许 TCP 接入并回复 `Activated`。候选进程退出、失去控制通道、启动超时或交接准备失败时，Master 可在提交前回滚。首次启动失败时没有旧代可继续服务。
4. **提交与交接。** Master 确认候选代可提交后才调用 `on_generation_committed` 并安排旧代排空。普通重载时，候选 Worker 在提交前可能已经处理了 TCP 请求，回滚无法撤销已产生的外部效果。UDP 接收权另行交接，不能将 `Activated` 当作已获准读取所有队列的通知。二进制升级另有 `PrepareUpgrade` 阶段，新 Worker 等待提交后的 `Activate` 才接入新连接。
5. **退出与恢复。** 活跃代 Worker 异常退出时，Master 按 `process.restart` 在同代补拉，重新执行 `start`。主动退役的 Worker 不再补拉。`drain_timeout_ms = 0` 允许无限排空，非零时按旧 Worker 的配置执行超时终止。若启用 `terminate_oldest`，排空代数达到上限时可能提前终止最老的排空代，其连接无法靠后续回滚恢复。

## 查阅完整的 Rust 类型定义

在仓库根目录为本机平台生成 Core 的公开 API 文档。下面的命令同时包含可选的出站 QUIC 接口。默认输出入口是 `target/doc/aeg_maia/index.html`，可按类型名查找关联函数、字段和 trait 实现。

```sh
cargo doc --locked --lib --no-deps --features quic-client
```

[库入口](../src/lib.rs)列出所有公开模块。Rust 文档会按目标平台和构建特性筛选接口。例如，`process` 只在 Linux 和 Windows 上导出，Linux 专用的接入调度回调不会出现在其他平台的文档中。要检查部署平台的完整类型定义，可在该平台执行上述命令。

| 命名空间 | 适用场景 |
| --- | --- |
| `module`、`config`、`variables` | 声明实例、校验参数、定义和解析变量 |
| `logging`、`event`、`timer` | 输出日志、发布进程内事件、安排定时任务 |
| `net`、`peer` | 管理网络 I/O、建立上游连接、发送 Worker 间的业务消息 |
| `memory`、`containers` | 借用缓冲、声明共享内存、操作跨进程容器 |
| `cli`、`process` | 构造应用入口、运行或控制 Master、查询状态 |
| [`ipc`](../src/ipc.rs)、[`platform`](../src/platform/mod.rs) | Core 的控制协议与系统相关实现。业务接入使用生命周期回调和 [Worker 服务](core-worker-api.md)，由 Core 管理进程和控制通道 |
