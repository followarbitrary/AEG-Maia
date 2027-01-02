# 模块开发与编译装配

[返回文档目录](README.md) · [构建命令](#3-generate--check--build) · [锁文件](#锁文件和离线构建) · [开发模块](#4-新建业务模块) · [验证与交付](#验证与交付)

本文命令从仓库根目录执行。先读[项目边界与运行配置](<../README.md>)；模块契约以 [Module / Registry](<../src/module.rs>) 为准。这里的“模块”是编译期链接的可信 Rust crate，不是动态库插件、运行期包管理器或 OS 安全沙箱。

## 1. 三层职责

- **core**：根 [Cargo 清单](<../Cargo.toml>) 只提供 `aeg_maia` library，以及公共 `cli::main(make_registry: fn() -> Result<Registry, String>) -> std::process::ExitCode`；不反向依赖业务 crate，不内置 HTTP/Echo。Logging 是 core 内置服务，不需要注册。
- **业务 crate**：[HTTP](<../modules/http/Cargo.toml>)（package `maia-module-http`）、[Stream](../modules/stream/README.md)（package `maia-module-stream`）和 [Echo](<../modules/echo/Cargo.toml>)（package `maia-module-echo`）各自拥有 Cargo 清单、模块元数据和依赖；第三方模块也按相同协议接入。TLS 是核心通用网络能力，各协议模块在内部封装自己的配置与适配，不注册独立 TLS 业务模块。
- **前置工具**：[maia-build](<../tools/maia-build/Cargo.toml>) 是独立 crate。先读取显式选择，再在输出目录生成独立 workspace、应用 `Cargo.toml`、`src/main.rs` 和有序 `assembly.toml`，然后才让 Cargo 解析应用依赖图。它不修改根清单，不通过 `build.rs` 事后补业务依赖。

生成的入口按选择顺序调用业务注册函数，再把 registry factory 交给公共 CLI。core 只处理 Registry 和生命周期；新增业务不需要在 core 写特殊分支、业务白名单或 feature 开关。

## 2. 显式选择业务与顺序

[默认计划](<../builds/default.toml>) 的完整格式：

```toml
schema_version = 1
name = "default"

[[modules]]
manifest = "../modules/http/module.toml"

[[modules]]
manifest = "../modules/echo/module.toml"
```

- `manifest` 相对**计划文件所在目录**解析；`[[modules]]` 的出现顺序就是业务注册组顺序。
- 工具不按名字排序、不做拓扑排序、不自动补业务模块。模块自己的 Rust 依赖仍由其 Cargo 清单声明、由 Cargo 解析；这不会自动把另一个 crate 的注册入口加入应用。
- [HTTP-only 计划](<../builds/http-only.toml>) 只选择 HTTP；[core-only 计划](<../builds/core-only.toml>) 显式使用 `modules = []`。Logging 不出现在任何业务计划中。
- [Stream 计划](../builds/stream.toml) 只注册 TCP/UDP 四层代理，可直接使用[独立配置示例](../examples/stream.toml)。
- [HTTPS 计划](<../builds/https.toml>) 与 HTTP-only 一样只注册 HTTP。所有包含 HTTP 的构建均可在运行时[按监听配置协议和 TLS](../modules/http/README.md#按监听配置协议和-tls)。`[[modules.http.listeners]]` 和 `listen` 内联表中的 `versions` 数组可同时选择 `"v1"`、[`"v2"`](../modules/http/README.md#启用-http2) 和 [`"v3"`](../modules/http/README.md#启用-http3)。HTTP/3 使用核心的 QUIC v1 服务端和独立 UDP 监听，必须启用 TLS，无需新增注册组或依赖。[主配置](../examples/maia.toml)的 `OPTIONAL TLS` 段通过 `tls = true` 引用 `[modules.http.tls]`。需要独立证书的监听也可直接配置 `[modules.http.listeners.tls]`。证书配置见 [TLS 说明](tls.md)。
- 必须给 `--plan` 或至少一个 `--module`；两种选择方式互斥。**没有参数不等于默认计划，也不自动启用全部模块。** 空业务应用使用 core-only 计划。
- 一个注册入口可加入多个实例。Echo 的 `echo` / `echo_secondary` 是同一注册组；编译者只控制组与组的顺序，不承诺可拆开选择或重排组内实例。组内一致性由模块作者维护。

不用计划时，重复 `--module`，参数按传入顺序保留；路径可指模块目录或其元数据文件，相对调用时工作目录解析：

```sh
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --module modules/http --module modules/echo/module.toml --output-dir target/assembled/custom --release
```

不能把 `[modules.http]` 等运行配置当成编译选择。未编入的模块配置和未注册变量会被拒绝；已编入模块即使没有配置节也会参与生命周期，校验回调会收到 `None`，是否允许缺省配置由模块自己决定。

## 3. generate / check / build

执行 `cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- --help` 查看装配工具帮助，也可将最后的 `--help` 换成 `-h`。裸执行 `maia-build` 会报 `missing command` 并以非零状态退出。生成的 [`aeg-maia` 应用](../README.md#进程控制与-pid-文件)在无参数时显示运行帮助。

`generate`、`check` 和 `build` 使用相同的选择与输出参数。

```sh
# 只验证元数据并生成应用，不调用 Cargo 编译应用，也不执行模块注册函数
cargo run --manifest-path tools/maia-build/Cargo.toml -- generate --plan builds/default.toml --output-dir target/assembled/default --release

# 生成后执行 cargo check；这不是检查运行 TOML 的 aeg-maia check
cargo run --manifest-path tools/maia-build/Cargo.toml -- check --plan builds/default.toml --output-dir target/assembled/default --release

# 生成后执行 cargo build，输出独立可执行程序
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
```

| 参数 | 含义 |
| --- | --- |
| `--plan PATH` | 读取 schema version 1 的构建计划；与 `--module` 互斥 |
| `--module PATH` | 可重复，显式保留传入顺序；不自动选其他业务模块 |
| `--core PATH` | 选择 core 目录；默认是工具所属仓库的 core，不按当前工作目录猜测 |
| `--output-dir PATH` | 生成应用的根目录；相对路径以当前工作目录为准 |
| `--release` | 应用使用 release profile；缺省为 debug |
| `--target TRIPLE` | 交给应用 Cargo 构建；需要已安装目标工具链和所需 linker |
| `--locked` | 应用 Cargo 不得改变锁文件；不是自动创建锁文件 |
| `--offline` | 应用 Cargo 不联网；依赖和目标构建前提必须事先准备 |

`generate` 也接受这些参数，但不调用应用 Cargo，因此不能据此证明依赖可解析、函数存在、签名匹配或程序可运行。未知字段、版本或非法元数据会被拒绝，不支持任意 Rust 注册表达式。模块源码会参与编译，运行注册函数时也会执行模块代码，因此只装配可信代码。

未指定输出目录时，工具在 core 的 `target/maia/` 下使用有序来源、target/profile 等生成的稳定指纹目录；以工具实际报告路径为准。显式指定输出后，目录中保留独立 Cargo 锁文件和构建缓存。**不同模块选择、顺序或来源/元数据使用不同输出目录**；工具会拒绝与已有装配身份不一致的目录，而不是静默覆盖为另一套应用。同一选择可在同一个显式输出目录构建不同 profile/target，其产物按 Cargo 目录布局共存；`assembly.toml` 记录最近一次生成参数。

未通过 Cargo 环境或配置额外指定目标时，发布构建的可执行程序位置：

```text
<output-dir>/target/release/aeg-maia        # Linux
<output-dir>/target/release/aeg-maia.exe    # Windows
<output-dir>/target/<TRIPLE>/release/aeg-maia[.exe]  # 使用 --target 时
```

未指定 `--release` 时把 `release` 换成 `debug`。例如显式输出为 `target/assembled/default`，Linux 发布产物就是 `target/assembled/default/target/release/aeg-maia`，不是根目录的 `target/release/aeg-maia`。若设置 `CARGO_BUILD_TARGET` 或 Cargo 的 `build.target`，实际路径也可能包含目标 triple；显式 `--target` 可避免依赖隐式目标选择。工具在 `build` 成功后根据 Cargo 的 `compiler-artifact` 事件报告真实可执行程序路径，而不是按宿主平台猜测。`generate` / `check` 只报告工程路径，不声称已经生成程序。交叉编译产物不能直接当宿主程序运行。

调用 Cargo 时保留调用者的工作目录，并继承标准输入和标准错误；标准输出逐行解析产物事件，普通输出和诊断仍转发显示。构建失败保留非零退出状态，输出目录的排他锁持续持有到 Cargo 退出。

不要手工把生成工程加入根 workspace，也不要在生成入口里维护注册列表；改模块源码或计划后重新运行工具。`assembly.toml` 用于审计本次选择及顺序，不是运行配置，也不是热加载清单。同一输出目录用排他锁防止并发生成/构建；异常退出若残留锁，只能在确认没有对应构建进程后人工处理，不能绕过仍在进行的构建。
输出根目录可以显式选择并规范化，但内部 `src` 目录以及工具生成的 `assembly.toml`、`Cargo.toml`、`src/main.rs` 必须是普通目录/文件，不能是符号链接、Windows junction 或其他 reparse point。工具在更新生成文件前检查这些位置，发现异常即拒绝，不沿链接覆盖输出目录外的源码。这是生成路径的防误写保护，不是对同权限恶意进程并发替换路径的安全沙箱；业务源码和 Cargo 构建仍须可信。

### 锁文件和离线构建

工具本身和生成应用属于不同 Cargo 工程。`cargo run` 的 `--` **之前**的 Cargo 参数作用于工具；`--` **之后**的参数才交给 maia-build 并用于应用：

```sh
# 首次构建生成应用锁文件（需要依赖可用）
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release

# 同一装配已有锁文件，且所需依赖已缓存后，再使用严格/离线构建
cargo run --locked --offline --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release --locked --offline
```

生成工程第一次使用 `--locked` 且没有应用锁文件时，遵循 Cargo 行为报错；不要将其解释成工具自动帮你锁定依赖。重新生成不会删除现有锁文件。升级依赖或修改模块依赖后，应明确更新应用锁文件，再执行 `--locked` 校验。各独立 crate 的锁文件只管各自测试/工具构建，不能替代生成应用自己的锁文件。

### Linux ARM64 静态构建的读钟优化

`aarch64-unknown-linux-musl` 的静态程序使用链接时选入的 libc。在只提供 GNU 哈希表的内核 vDSO 上，如果旧运行库没能解析时钟入口，计时可能频繁进入内核。可在独立诊断轮用 `perf stat -e syscalls:sys_enter_clock_gettime -p "$worker_pids" -- sleep 15` 观测预热后的 worker，`worker_pids` 是逗号分隔的 PID。实际是否能走 vDSO 取决于部署内核和时钟源。[分机报告](http-proxy-baselines.md#http-proxy-capacity-linux) 给出了复测条件、对照和适用范围。

[可选构建脚本](../tools/maia-build/musl_release.py) 使用本地 musl 1.2.6 源码及 [Rust 构建脚本采用的三项维护补丁](https://github.com/rust-lang/rust/blob/44a7763b6610270a7523d5227a113f729d1fefa8/src/ci/docker/scripts/musl.sh)。运行前安装 Python 3.12+、GNU Make、patch、LLVM 的 clang / llvm-ar / llvm-ranlib 和带 rust-lld 的 Rust 工具链。下面使用已有装配产物和锁文件，首次生成时执行前两条 Cargo 命令。对比测试应让两版共用同一份应用锁文件。

```sh
set -eu
rustup target add aarch64-unknown-linux-musl
app=target/assembled/default
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- generate \
  --plan builds/default.toml --output-dir "$app" --release
test -f "$app/Cargo.lock" || cargo generate-lockfile --manifest-path "$app/Cargo.toml"

src=target/musl-source
mkdir -p "$src"
curl -fL https://codeload.github.com/ifduyue/musl/tar.gz/refs/tags/v1.2.6 -o "$src/musl.tar.gz"
rev=44a7763b6610270a7523d5227a113f729d1fefa8
for id in 6042 40200 107891; do
  file="musl-cve-2026-$id.diff"
  curl -fL "https://raw.githubusercontent.com/rust-lang/rust/$rev/src/ci/docker/scripts/$file" -o "$src/$file"
done
python3 tools/maia-build/musl_release.py --manifest-path "$app/Cargo.toml" \
  --archive "$src/musl.tar.gz" --patch-dir "$src" --lto
```

脚本校验归档和每份补丁的 SHA-256，在临时目录构建 `libc.a`，仅向应用最终链接步骤传入该目录，保留目标自带的启动文件。脚本核对 LLD 链接映射中时钟和解析器的代码来源，成功后输出 `$app/target/musl-release/aarch64-unknown-linux-musl/release/aeg-maia` 的绝对路径。仅在脚本成功退出后使用该文件。默认装配流程和系统工具链保持原样。

LLVM 不在 PATH 时传入 `--llvm-bin`，例如 `--llvm-bin /opt/homebrew/opt/llvm/bin`。依赖均已缓存时可加 `--offline`。传入 `--lto` 会为这次 Release 设置 fat LTO 和一个代码生成单元，会增加构建耗时与峰值内存。去掉它可单独评估运行库变化。回滚时切回留存的原始 Release 文件即可，部署网络和连接池参数无需更改。

## 4. 新建业务模块

本节用 `modules/hello/` 演示最小注册流程，只需新建以下三个文件，无需修改根 Cargo 清单或 Core。完整的配置校验、定时任务、测试、装配和重载步骤见[从零创建业务模块](core-new-module.md)。各阶段可实现的回调见 [Module 与 Registry 接口](core-module-api.md)。

`modules/hello/Cargo.toml`：模块声明自己的全部依赖；如果使用 serde/toml 等，必须在这里显式添加，不能借用 core 的间接依赖。

```toml
[package]
name = "maia-module-hello"
version = "0.1.0"
edition = "2024"
rust-version = "1.85"

[workspace]

[dependencies]
aeg-maia = { path = "../.." }
```

`modules/hello/module.toml`：与自己的 Cargo 清单位于同一目录。`id` 是元数据身份，不要求等于 Cargo package 名；真实 package 名只从 Cargo 清单读取。

```toml
schema_version = 1
id = "hello"

[registration]
entry = "register"
instances = ["hello"]
```

`entry` 必须是库根部导出的单个 ASCII Rust 函数标识符。`instances` 按注册顺序列出函数实际新增的实例，生成的 factory 会检查这份声明和注册结果是否一致。更改注册顺序时请同步修改清单。

实例名区分大小写。装配工具和 `Registry::register` 都拒绝重复实例名以及保留名 `logging` 和 `include`。Core 使用 `include` [导入运行配置](../README.md#用-include-拆分配置)，因此 `[modules.include]` 不能用作业务配置节。清单的 `id` 仅用于标识模块，可以使用 `id = "include"`，但 `logging` 仍是保留的模块 ID。

`modules/hello/src/lib.rs`：最小的无监听业务模块。资源只能在 worker 生命周期里创建。

```rust
use aeg_maia::module::{Module, Registry, WorkerContext};
use std::sync::Arc;

struct Hello;

impl Module for Hello {
    fn name(&self) -> &str { "hello" }

    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        ctx.logger.info(self.name(), "hello worker").map_err(|error| error.to_string())
    }
}

pub fn register(registry: &mut Registry) -> Result<(), String> {
    registry.register(Arc::new(Hello))
}
```

先独立测试，再显式加入自己的计划或命令：

```sh
cargo test --manifest-path modules/hello/Cargo.toml
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --module modules/hello --output-dir target/assembled/hello --release
```

若加入计划，路径仍相对计划文件；不要再同时传 `--module`。构建会验证函数是否导出及签名是否兼容，应用 `check` 会调用生成的 factory 并验证实际注册实例。不要注册 `LoggingModule`；其公开准备辅助 API 不表示它是业务 `Module`。

### 必须遵守的 fork / 生命周期契约

Linux worker 通过 fork 继承注册表。Windows master 使用相同的可执行文件和命令行参数启动各个 worker，装配工具生成的入口会自动处理。自定义入口必须能再次进入 `aeg_maia::run` 并构造等价的注册表。Windows worker 从控制管道接收配置快照，再执行模块校验、变量注册与共享区规划。声明结果必须在各进程间一致，启动时不要覆盖核心保留的 `AEG_MAIA_WORKER_BOOTSTRAP` 环境变量。

- Core 在解析运行配置时递归展开 [`include`](../README.md#用-include-拆分配置)。任何模块都可以直接拆分 TOML，无需实现额外回调。模块不能将 `include` 用作业务字段。
- 如需处理模块特有的外部文件，可实现 `Module::expand_config`。回调收到已经合并的模块配置和**入口文件**所在目录。`reload-if-changed` 发现配置输入未变时会跳过此回调。用 `config::ConfigSource::open` 打开普通文件，从返回的句柄读取内容，在回调结束前释放句柄。将所有额外输入的 `ConfigSource` 返回给核心。核心按实际读取的文件身份检查 PID 和日志冲突。展开完成后再进行控制帧预检和模块校验，worker 直接接收展开后的快照。
- 构造器、`name`、注册函数、`validate`、`validate_and_declare_tls`、`client_tls_policies`、变量声明/校验、`listeners`、`udp_listeners`、`udp_policy`、`udp_handler`、`is_quic_listener`、`quic_receive_queues`、`shared_regions`、`shared_zones` 都在单线程 master 执行，必须纯声明、无活动资源、无后台线程，不把已持锁状态跨 fork 继承。`Send + Sync` 不等于 fork-safe。
- `start` 在 worker 内初始化私有状态；`tick`、连接和 peer 回调有界、非阻塞。`quiesce` 停止新工作，`is_drained` 统计在途任务，`stop` 释放资源并 join 自己创建的线程。
- 使用 `ctx.timers` 的统一接口注册单次/周期业务任务，保存 `TimerId` 供取消/重置与生命周期管理；core 按顶层 `[timer] backend = "wheel"`（默认）或 `"rbtree"` 选择 intrusive 时间轮 / 真实红黑树。Master 私有服务只做进程生命周期监督；每个 Worker 启动后建立独立业务服务，不继承驱动 Master 队列，不通过 IPC / 共享内存传 timer ID、节点或回调。业务不修改内部链接，不自行 `dispatch`，不启动额外定时线程。Worker 每轮最多 256 个维护单位、64 次回调、1ms 软耗时；Wheel 每次降层 / 入 READY 计 1，RB 每个 due 节点摘树入 READY 计 1，未完成工作跨轮续跑，让业务 tick 获得执行机会，但不能抢占慢回调。两种后端均按 1ms 向上量化、不提前触发、锁外回调；QUIT 期间仍派发，模块应在 quiesce / stop 取消不再需要的任务，定时器本身不阻止排空退出。公共 API 见[定时器说明](<../README.md#定时器进程私有双后端与公共接口>)，职责与验证方式见[运行时设计](<timer-runtime.md>)。
- 入站 TLS 模块实现 `Module::validate_and_declare_tls`，在同一次回调中完成模块校验并返回 [`TlsContextSpec`](../src/net/tls/context.rs) 列表。默认实现调用原有的 `validate` 并返回空列表。覆盖此回调后，Registry 不会再次调用 `validate`。上下文名称在模块内唯一，禁用某种传输时将对应的 ALPN 设置为 `None`。在 `start` 中通过 `ctx.tls.tcp(self.name(), name)` 或 `ctx.tls.quic(self.name(), name)` 取得句柄。详见[入站上下文的生命周期](tls.md#入站上下文的生命周期)。外部测试若手动构造 `WorkerContext`，可以用 `tls: Default::default()` 初始化空管理器。
- 出站 TLS 模块通过 `Module::client_tls_policies` 返回 [`ClientTlsDeclaration`](../src/net/tls/client.rs) 列表，包含配置位置、有效策略和 `protocols`。即使省略证书配置，使用系统信任根的默认策略也要声明。`protocols` 的每个 `ClientTlsProtocol::Tcp(alpn)` 或 `Quic(alpn)` 对应一个单 ALPN 上下文，空列表只校验显式文件。master 通过 Core 在配置阶段按策略去重并创建模板。在 `start` 中调用 `ctx.tls.client_tcp(&policy, host, alpn)` 或 `ctx.tls.client_quic(&policy, host, alpn)` 取得句柄。无需 ALPN 的 TCP 服务声明 `ClientTlsProtocol::TcpNoAlpn`，通过 `ctx.tls.client_tcp_without_alpn(&policy, host)` 取用。在每次新建连接时将句柄交给 `Connection::start_tls_client_context` 或 `quic::Client::connect_with_context`。详见[出站 TLS](tls.md#出站-tls)。
- TCP 通过 `listeners` 申报 `ListenerSpec`，core 负责监听和 accept，并将连接交给 `on_connection`。worker 主动外连用 `ctx.connector`。模块不自行 bind、connect 或 accept。
- UDP 通过 `fn udp_listeners(&self, config: &Config) -> Result<Vec<ListenerSpec>, String>` 申报。core 单独校验 UDP 名称和地址。默认 `UdpPolicy::PlainSingle` 由 master 绑定后按本代 worker 顺序轮流分配，每个地址只有一个接收方。
- 普通 UDP 可按监听名实现 `udp_policy`。Linux 的 `PlainGroup(n)` 和 Windows 的 `SharedConcurrent` 使用 `ctx.connector.udp_listeners(self.name(), name)` 遍历分配到本进程的队列。收发与业务状态由模块管理。
- `Managed` 监听由 Core 驱动，不公开原始监听句柄。模块提供纯构造方法 `udp_handler`，预检时用于验证请求状态版本，Worker 内重新构造。详见[普通 UDP 会话说明](udp-sessions.md)和[异步请求、版本及发送回调](udp-sessions.md#请求与异步完成)。
- 在 `start` 中调用 `ctx.connector.udp_listener(self.name(), name)` 获取 [`DatagramSocket`](../src/net/datagram.rs)。未分配给本 worker 的监听返回 `None`。在 `tick` 中有界调用 `recv_from`、`send_to`。通配地址监听可用 `recv_from_local` 取得目的 IP，再用 `send_from_to` 从该 IP 回复。
- 对需要[多 worker 分流](quic-workers.md)的 QUIC 监听，覆盖 `Module::is_quic_listener(&self, name: &str) -> bool`，按监听名返回 `true`。同一个模块同时使用其他 UDP 协议时，按名称调用 `ctx.connector.udp_listeners(self.name(), name)`，将返回的所有 QUIC 接收队列交给 `Server::new`。
- 自定义 QUIC 模块默认使用 `QuicReceiveQueues::PerWorker`。如需为 Linux 热扩容预留队列，可实现纯声明方法 `Module::quic_receive_queues`，返回 `Auto` 或 `AtLeast(n)`。策略对本模块的所有 QUIC 地址生效，普通 UDP 地址不受影响。
- 使用受管 TLS 上下文的 QUIC 模块在 `start` 中调用 `ctx.connector.quic_server_with_context`，由核心将本 worker 分配给该模块的 UDP 监听交给 [`aeg_maia::net::quic::Server`](../src/net/quic/mod.rs)，在 `tick` 中驱动服务端。核心负责数据报收发、握手、连接和流调度。模块实现 `Application` 接口，定义自己的协议和配额策略。若按对端地址限制连接，需要在 `Application::migrate` 中检查新地址并转移名额，失败时返回 `false` 并保留旧名额。默认实现允许迁移且不调整配额。可参考 [HTTP/3 实现](../modules/http/src/v3/mod.rs)。
- 使用 TCP 的事件驱动模块用 `ctx.connector.register_connection(&connection)` 注册连接，通过 `connection.watch_io(waker)` 接收就绪通知。明文默认订阅读，写操作遇到 `WouldBlock` 时用 `connection.set_interest(false, true)` 订阅可写，输出排空后恢复读兴趣。TLS 由核心根据握手和密文队列设置兴趣。唤醒会在核心释放锁后执行，回调应尽快返回。
- Linux 上，模块可在同步网络唤醒时调用 [`aeg_maia::net::dispatch_ready(name, id)`](../src/net/direct.rs)。返回 `true` 时，核心按就绪顺序将连接 ID 交给对应模块的 `Module::on_network_ready`，模块须校验槽位代数。返回 `false` 时，模块须自行将任务排入工作队列。Linux 已连接 TCP 使用边沿触发，读写尚未到达 `WouldBlock` 就用完预算时，也须主动安排续跑。
- 如果 `tick` 用完预算后还有可立即执行的工作，模块的 `has_pending_work()` 应返回 `true`，让 worker 在下一轮零等待检查控制和网络事件。等待套接字或定时器时返回 `false`，避免忙等。默认实现返回 `false`。HTTP 的[调度器](<../modules/http/src/scheduler.rs>)演示了就绪去重、定时器清理和排空唤醒。
- 变量次序固定为：core 内置只读变量 → 全部业务 provider → freeze → Logging 和全部业务 consumer 校验。变量 getter 只在运行期求值，不能捕获活动请求或在注册阶段做 I/O。
- 使用 `ctx.logger` 在锁外记录日志。变量在调用线程求值，worker 的日志线程批量写入已渲染的记录。队列满时丢弃新记录并返回 `WouldBlock`，可通过 `dropped_records()` 和 `failed_batches()` 查看累计丢弃条数及写入失败批次。配置仍为顶层 `[logging]`。只编入 Echo 不会获得 HTTP 变量，core-only 也不会自动伪造业务变量。
- Rust 容器、上下文、连接、线程和普通锁均为进程私有；共享区可使用[可重定位的容器与 Slab](shared-memory.md)或模块定义的字节布局，仅存放定长数据、偏移、原子及进程共享同步对象。

## 5. 运行配置与 reload

默认和仅包含 HTTP 的构建都可用 `-c examples/maia.toml` 启动。[主配置](../examples/maia.toml)集中管理进程、模块选项和监听。建议在各个 `[[modules.http.listeners]]` 中通过 [`include`](../README.md#用-include-拆分配置) 分别加载路由文件。

- 默认监听 `127.0.0.1:8080` 加载 [listeners/http.toml](../examples/listeners/http.toml)。明文 HTTP/1.1 请求 `/` 读取 `html/index.html`，`/docs/` 提供文档目录，`/health` 返回 `ok`。交付示例时，将 `examples/` 和 `html/` 一起复制到运行目录。确保 worker 可读取静态目录，用实际请求检查首页和章节链接，单独执行 `check` 无法确认文件是否可读。
- 按[证书与启动说明](tls.md#装配与运行)准备证书，再取消主配置中 `OPTIONAL TLS` 整段配置的注释，即可保留 8080 并在 8443 上启用 HTTP/1.1、HTTP/2 和 HTTP/3。[listeners/https.toml](../examples/listeners/https.toml) 中的 `localhost` 站点为 `/health` 返回 `admin`，为 `/admin` 返回 `TLS only`。

编入 Echo 后，两个实例都默认不监听。启用 `OPTIONAL ECHO` 后，`[modules.echo]` 和 `[modules.echo_secondary]` 分别通过自己的 `listen` 数组声明地址。旧版 Echo 配置请参考[监听迁移说明](../README.md#监听资源归属)。

core-only 省略全部业务表且仅使用核心日志变量，无需配置监听。

```toml
[process]
pid_file = "aeg-maia-core.pid"
```

配置检查不打开日志文件，也不保证运行时资源可取得。

运行 CLI 的 `check -c PATH` 检查配置。装配工具的 `check` 只做生成工程的 Cargo 检查。使用 [`-s reload-if-changed`](../README.md#按配置变化重载) 可在入口文件、递归导入文件和通配符匹配列表均未变化时跳过换代。仅更新模块自行读取的外部资源时，请用 `-s reload` 强制重载。两条命令都由 master 异步处理。更改模块组合需重新装配并启动新 master。Linux 和 Windows 上的 TCP、UDP 和 QUIC 服务可用新程序执行 [`-s upgrade`](../README.md#二进制热升级) 保留原监听，独立使用 Core 的程序也可调用 `aeg_maia::process::upgrade(config_path, pid_path, registry)`。PID、排空与回滚限制见[重载限制与退出策略](../README.md#重载限制与退出策略)。

HTTP 可以通过 `phase_modules` 增删已编入的子模块实例、修改参数和调整执行顺序。每个 worker 按本代配置生成只读的[阶段执行表](http-phase-engine.md#初始化和资源所有权)，旧请求在原表上恢复。

使用 DatagramSocket 的 UDP 监听由 master 控制接收权。`is_receiving()` 为 `false` 时读取返回 `WouldBlock`，仍可发送最后的数据报。重载提交后，master 收回冲突地址和普通 UDP 的旧代接收权。旧 QUIC 地址无人接手时，原 worker 继续接收在途数据，直至排空或新一代重新启用该地址。同一队列的所有旧接收方确认释放或退出后，新 worker 即可接收该队列，无需等其他队列交接。相同地址和模块的旧连接数据报经核心保留的 `core::quic` peer 目标直接交回所属 worker。正常退出时保留接收权，由模块在 `quiesce` 中停止接纳新业务，继续处理在途数据。

普通 UDP 和 QUIC 监听在二进制热升级提交前暂停读取，回滚时恢复。模块应将 `WouldBlock` 视为暂时无数据，只有 `quiesce` 才表示进入排空。两端须保持每个 UDP 地址的模块名、协议用途和接收队列数一致。默认 UDP 与 QUIC 的单队列升级帧只携带模块名，模块开发者须保证同一地址的协议用途不变。Linux 按地址和队列编号交接原有套接字。[多个 worker 共享接收队列](quic-workers.md#二进制热升级)时，仍按原连接的服务端 CID 选择转交目标。使用 Core QUIC 的模块通过专用通道接收原连接的数据报。[Stream](../modules/stream/README.md) 通过[托管 UDP](udp-sessions.md#二进制热升级)在兼容的配置重载和热升级中保留原上游套接字。

模块通过 `Module::shared_zones` 或兼容的 `Module::shared_regions` 声明[跨代共享区](shared-memory.md#模块接入)，所有 worker 通过 `ctx.shared` 读写同一块映射。补拉、reload 和兼容二进制升级会继承原有数据。请为可热更新的配置预留固定容量，避免根据当前 worker 数或路由数改变区域布局。所有模块的具名区域、区域头、分片锁、状态和对齐开销共用 `memory.region_bytes` 预算。更改区域名称、大小、顺序、布局、业务键语义、分片数、`memory.shared_bytes` 或 `memory.region_bytes` 通常需要完整重启。兼容升级可以增减少量标准统计计数器，详见[物理布局](shared-memory.md#布局与偏移)。

共享租约请用 `ctx.peers.shared_slot(ctx.slot)` 与 `ctx.incarnation` 标识持有者，核对 `ctx.peers.shared_reaped()` 后再归还退出进程的资源。写入共享区的代号请使用 `ctx.shared.generation_id(ctx.generation)`。原 `ctx.slot` 和 `ctx.generation` 仍用于本 master 的控制和 peer 通道。

`timer.backend` 在运行时选择。更换后端需要新 master，现有定时器队列不会迁移。控制协议 v11 的配置快照包含 `process.network_event_batch`、worker 绑核策略、可选身份和资源限额、定时器后端标记和 `memory.shared_bytes`、`memory.region_bytes` 两项内存参数。`UdpOwnership(bool)` 控制帧使用类型 10，载荷 1 字节，0 撤销、1 授予接收权，不携带 FD。`UdpRelease(indices)` 使用类型 11，请求和回执均带严格递增的监听索引，用于部分交接和再次启用旧地址。类型 12 的 `QuitAwaitUdp` 让优雅停机时尚未获权的接收方停止接纳新业务并等待交接，随后只服务于 QUIC 排空。日志输出列表之后依次编码大小阈值、时间间隔、单字节的 `daily` 开关、可选字符串 `daily_at` 和 `cron`、保留份数和压缩开关。两项可选字符串各以 0 或 1 标记是否存在，存在时紧跟小端 u32 字节数及 UTF-8 内容。随后用小端 u32 编码 `logging.worker_queue_records`，再用小端 u64 编码 `logging.worker_queue_wait_ms`。类型 14 和 15 分别用于 Linux 和 Windows 的日志文件切换，类型 16 确认单个文件的切换结果。类型 13 的 `UdpGrant(indices)` 依次启用已完成交接的接收队列，使用与类型 11 相同的严格递增索引编码。该 worker 的全部接收队列都就绪时发送 `UdpOwnership(true)`。peer 业务数据协议保持不变。

## 验证与交付

根 `cargo test` 只覆盖 core 工程的默认目标，不会发现独立 crate；真实 worker 的独立 peer 回归自行注册 Probe。分别测试全部工程：

```sh
cargo test --locked --all-targets
cargo test --locked --doc
cargo test --locked --manifest-path modules/http/Cargo.toml
cargo test --locked --manifest-path modules/echo/Cargo.toml
cargo test --locked --manifest-path modules/stream/Cargo.toml
cargo test --locked --manifest-path modules/acme/Cargo.toml
cargo test --locked --manifest-path tools/maia-build/Cargo.toml
```

业务装配的 CLI / HTTP / Echo 回归使用默认装配，Stream 回归使用独立的 Stream 装配，HTTPS 回归使用独立的 HTTPS 装配并依赖 `openssl` 和 `curl`。`runtime-tests` 只控制测试目标。

```sh
# Linux，先准备与运行平台匹配的应用
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/https.toml --output-dir target/assembled/http-tls --release
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/stream.toml --output-dir target/assembled/stream --release
export AEG_MAIA_STREAM_TEST_BIN="$PWD/target/assembled/stream/target/release/aeg-maia"
export AEG_MAIA_TEST_BIN="$PWD/target/assembled/default/target/release/aeg-maia"
export AEG_MAIA_TLS_TEST_BIN="$PWD/target/assembled/http-tls/target/release/aeg-maia"
cargo test --locked --features runtime-tests --all-targets
# 用内置 QUIC 客户端验证同址多 worker 分流、补拉与换代
cargo test --locked --features runtime-tests,quic-client --test https_runtime http3_same_address_
# 另行验证 HTTP/3，curl -V 须包含 HTTP3
cargo test --locked --features runtime-tests --test https_runtime http3_verified_reload -- --ignored
```

`AEG_MAIA_TEST_BIN` 必须是被测环境中的绝对路径。Linux 上可另行验证[日志轮转与热升级](../README.md#热升级专项回归)和[降权与受限文件](../README.md#linux-降权与受限文件)。Windows 上按[原生测试步骤](../README.md#windows-原生测试)准备装配并运行多进程回归。单独核对 [MsQuic 客户端测试是否实际执行](../README.md#如何核对-windows-ci)，环境不满足时 CI 可能跳过该步骤中的测试并返回成功。交叉目标构建、目标程序 `check` 和实际多进程集成应分别记录。

跨宿主执行便携 `assembled_cli` 回归时，还可设置 `AEG_MAIA_TEST_ROOT` 为**运行环境的仓库根目录**，用于定位示例配置；通常本机执行无需设置。此变量不替代被测程序路径，也不会把宿主路径自动映射到容器/WSL。

格式/Clippy 同样按工程执行：根及各独立 crate 分别使用 `cargo fmt --manifest-path <Cargo.toml> -- --check`、`cargo clippy --manifest-path <Cargo.toml> --all-targets -- -D warnings`；需要时另检查 `--features runtime-tests` 和交叉目标。不要假定根 `--all` 覆盖独立 workspace。提交模块实现时同时维护元数据、自己的依赖锁文件、计划与回归；提交应用时保留有序装配记录和应用锁文件。本文给出操作步骤，不声称这些检查在本轮已全部通过。
