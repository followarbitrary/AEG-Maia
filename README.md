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
- [内存](src/memory.rs)：worker 私有池、模块共享数据区、原子槽及robust进程共享锁。
- [变量](<src/variables.rs>)：配置期注册的统一变量表、不可变快照与运行期Context/Scope动态求值。
- [日志](<src/logging.rs>)：core 内置服务，统一变量的消费者及按等级路由console/file/null，无后台线程，无需显式注册。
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
worker: start -> Ready -> Activate(注册epoll)
        -> epoll监听事件 -> Accept Mutex -> accept -> 释放锁 -> on_connection
        -> tick(存量业务) -> QUIT(移除监听事件) -> quiesce -> is_drained -> stop
```

模块 trait 为 `Send + Sync`，但这不等于 fork-safe。构造器、名称查询、validate、register_variables、validate_variables、listeners、shared_regions 是 master 侧纯声明操作，不能创建 socket/运行资源/后台线程，不得带着已持有的锁跨 fork。start 仅创建worker私有业务状态、事件订阅及必要线程，stop 必须释放资源并join模块线程。worker回调应有界、非阻塞；慢回调会阻塞该worker的控制处理。监听fd事件与accept统一由core epoll处理；已接管连接的业务协议仍由模块处理，演示模块在tick中进行有界非阻塞IO，不声称所有业务连接读写已经自动接入epoll。

### 监听资源归属

模块通过 `listeners(&Config) -> Vec<ListenerSpec>` 申报名称和地址，Registry生成带模块归属的ListenerBinding计划；这些声明表示跨worker共享、具有全局生命周期的监听资源，master只负责其socket/bind/listen与跨代复用；这不表示master创建所有网络FD。accept产生的连接和Connector主动连接都属于对应worker。不同模块或同模块重复绑定同一地址，以及同端口/同IP族的wildcard重叠，check即拒绝，不偷偷加入共享端口分流。IPv6监听设置v6only，IPv4/IPv6分开。

worker继承监听fd并统一注册epoll。Activate后才能accept；QUIT先移除监听事件，再调用quiesce，陈旧就绪事件也不再accept。Accept Mutex跨worker和跨代共享，仅覆盖每次最多16条accept的有界批次，**业务回调前释放**，也不在锁内进行日志IO；accept遇到fd/内存资源压力时，当前worker对应监听暂停epoll 100ms后重试，避免LT忙转。模块通过 `on_connection(listener_name, AcceptedConnection, &WorkerContext)` 接管已设为非阻塞的连接；业务没有全局监听fd、原始bind/connect/accept或底层socket提取API，但可通过ctx.connector发起worker本地连接。单连接回调拒绝只记日志/关闭连接，不视为整个worker失败。

WorkerContext、事件总线、线程/连接状态、内存池和进程表全部为进程私有；ctx中的共享区句柄指向映射，并不表示ctx/Arc存储在共享内存里。模块不得绕过maia接口直接创建socket（这是模块开发契约，不是对恶意Rust代码的OS沙箱）。默认所有注册模块参与生命周期；业务排空判定由模块实现。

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

## HTTP 模块

HTTP 是独立 package `maia-module-http`，不是 `aeg_maia::http` 或 core feature。目录按版本划分：[共享配置](<modules/http/src/config.rs>)、[通用请求/响应和Handler接口](<modules/http/src/types.rs>)、[路由器](<modules/http/src/router.rs>) 与 [HTTP/1](<modules/http/src/v1/mod.rs>) 分开；[HTTP/2](<modules/http/src/v2/mod.rs>)/[HTTP/3](<modules/http/src/v3/mod.rs>) 只保留扩展目录，配置选择v2/v3会直接拒绝，不会静默降级。HttpModule 经所选模块清单的注册入口加入应用，默认无监听。

默认装配或 HTTP-only 装配可使用[HTTP完整配置](<examples/http.toml>)。下面显式只编译 HTTP：

```sh
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/http-only.toml --output-dir target/assembled/http-only --release
./target/assembled/http-only/target/release/aeg-maia check -c examples/http.toml
./target/assembled/http-only/target/release/aeg-maia run -c examples/http.toml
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

- listen为数字IP:端口；共享监听由master创建，HTTP仅接收worker侧安全Connection，不自行bind/accept。HTTP连接状态/缓冲和请求ID都是fork后的worker私有数据。
- allowed_hosts默认["*"]；域名大小写不敏感，可写IPv4、括号IPv6及可选端口。配置未带端口允许请求任意端口；带端口则精确匹配。不做DNS/IDNA或子域通配，拒绝非法authority；不允许的Host返回403。生产部署应显式限制域名。
- 路由是method+path精确匹配，method最多32个ASCII token字符且同一路径最多32种显式method；path保留百分号编码、不做URL解码/路径正规化，匹配时排除query；未匹配404，方法不符405+Allow。HEAD可显式配置，否则回退GET且不发送body、保留表示Content-Length。body是静态UTF-8文本，可配JSON字符串和Content-Type；没有脚本执行、文件读取或变量插值。
- 支持HTTP/1.0、HTTP/1.1、Content-Length请求体、keep-alive、分块到达的请求和流水请求。这里的分块到达指TCP分片，不是chunked编码。拒绝重复Host/Content-Length、TE+CL、obs-fold、非法头部、超限头/体等歧义；暂不支持chunked(501)、Expect/100-continue(417)、升级/h2c、TLS、WebSocket、反向代理及HTTP/2/3。
- max_connections为每worker限制，默认1024；max_header_bytes默认16384、最多64头；max_body_bytes默认65536；idle_timeout_ms默认15000。单路由响应body最多64KiB；自定义响应头最多59项/15872字节，为系统头预留5项/512字节，最终响应头总计最多64项/16KiB；配置总大小仍受二进制控制快照256KiB上限约束。系统生成Content-Length/Connection和X-Request-Id，配置不得覆写帧边界或跳跃头。
- 每tick轮转最多64连接，每连接最多4请求/32KiB I/O，部分读写、WouldBlock、EOF均由v1状态机处理；不是把HTTP业务读写隐含接入core epoll。QUIT后空闲keep-alive关闭，在途请求有界完成并关闭，仍受idle和全局drain_timeout约束。SIGHUP后新worker使用新路由，旧worker按旧快照排空。
  未完成请求缓存解析进度，没有新输入时不重新解析或复制请求头；已缓存的 pipeline 仍按每tick预算继续推进。已可靠识别为 HEAD 的请求即使被协议检查拒绝，错误响应也不发送 body。
- access_log默认true，通过统一变量注册表输出http_host、request_id、uri、request_url、http_method、http_status。uri保留原query，http_host是请求Host，request_url由实际Host和target组成；无HTTP上下文的生命周期日志为-。日志在HTTP状态锁外写入，不记录请求体，handled日志表示已处理/排队响应，不承诺客户端已收到完整响应。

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

struct RequestFields { host: String, id: String, uri: String, url: String }
struct HttpModule;
impl Module for HttpModule {
    fn name(&self) -> &str { "http" }
    fn register_variables(&self, _: &Config, variables: &mut RegistryBuilder) -> Result<(), String> {
        for (name, field) in [("http_host", 0), ("request_id", 1), ("uri", 2), ("request_url", 3)] {
            variables.register(name, move |context| {
                let Some(request) = context.get::<RequestFields>() else { return Ok(None); };
                let value = match field {
                    0 => &request.host, 1 => &request.id,
                    2 => &request.uri, _ => &request.url,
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
format = "{timestamp} [{level:<5}] [{target}] {message} {http_host} {request_id} {uri} {request_url}"
```

- names区分大小写、ASCII [A-Za-z_][A-Za-z0-9_]*、长度1..64字节。全局重名直接报错；冻结后的Registry没有注册API。
- 未注册变量是配置错误；已注册但当前运行上下文无数据时才显示“-”，显式空字符串保留为空。对齐、单行转义和4096字节上限保持不变。
- getter只在运行阶段、且模板实际引用时调用；禁用等级不求值。同一条记录重复出现的变量只求值一次，新记录重新取值。provider Err/panic导致本条渲染失败，不把错误当成空值；module可处理io::Error，core的report仍使用非递归stderr紧急诊断。
- Scope借用业务对象或普通名字/值；Context/getter通用，不引用Logging，其他消费者也可用ctx.variables.resolve。getter应快速、无日志递归、无阻塞IO，不捕获活跃请求/持锁状态，不能在配置注册阶段执行。
- register_readonly用于只读变量。Logging注册的元数据都是只读；字段便利接口with_fields、*_with_fields保留，但只是统一变量上下文适配器：名字必须已注册，不能覆盖只读变量；最多64绑定/64单条值，同数组内不允许重复。优先级为显式记录值 > 绑定值 > 动态getter > 已注册缺省“-”。
- Registry、getter、Scope、请求对象与logger上下文全部为进程私有。换代成功后新worker/master使用新快照，旧worker继续旧快照；失败回滚不修改活跃代。共享区仍只有业务bytes/原子/锁，不存普通Rust容器。
- 独立 `Logger::open` 仅提供 Logging 内置变量；自定义 provider 需由调用方构建完整变量 Registry，再用 `open_with_variables`。应用 `run` / `check` 自动准备内置日志服务。配置沿用顶层 `[logging]`，不使用 `[modules.logging]`；保留名 `logging` 不能用于业务模块。
- 只有编入并注册 HTTP 的应用才声明这六个HTTP变量；TCP echo只提供自己的listener上下文，所以HTTP字段在Echo/生命周期日志仍为-。未编入 HTTP 时引用这些名字会被check作为未知变量拒绝；Logging不会伪造业务值。


### 普通日志调用

```rust
// 在Module生命周期/连接回调内，target使用模块名。
let _ = ctx.logger.info(self.name(), format_args!("started generation={}", ctx.generation));
let _ = ctx.logger.warn(self.name(), "connection limit reached");
// 方法返回io::Result<()>，模块可自行处理输出错误，不必忽略。
```

Logger可克隆并跨模块线程使用；enabled(Level)可用于避免昂贵的禁用等级消息构造。日志配置/句柄属于进程私有数据，**不放入共享区**。master在fork前打开日志文件，worker继承已准备的对应代句柄；不增加后台线程或日志IPC。每条记录先完整渲染，再以单次append/write输出，多个sink均尝试，返回首个输出错误；不承诺跨文件全局排序、网络文件系统上的记录原子性或fsync持久性。core的best-effort日志失败时仅向stderr发紧急诊断，不递归记录；CLI参数和日志初始化前的失败也仍可在stderr显示。

**日志为同步IO，慢磁盘/console管道可能阻塞调用者**。模块应在私有状态锁、共享区域锁和Accept Mutex外记录日志。core已经在释放Accept Mutex后才记录accept错误。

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

master-worker 使用非阻塞Unix SOCK_SEQPACKET socketpair + epoll，控制帧已改为显式二进制协议，外部配置仍为TOML。版本2使用20字节小端头（magic、version、kind、payload_len、fd_count、保留位），头与payload合计最多256KiB。固定宽度整数、布尔/枚举tag、长度前缀UTF-8字符串、路径以及有界递归TOML Value分别编码；模块配置不是内嵌JSON/TOML文本，整数/浮点/日期时间等类型保留，仍拒绝nan/inf。版本2同时限制单集合4096项、整帧TOML节点8192个、嵌套深度32；超限报错而不截断。不是把Rust结构体的内存布局直接发出去，不依赖padding、指针或主机字长。SCM_RIGHTS是sendmsg辅助数据，不是信号。

InitFrame/WorkerIdentity、RemovePeerFrame/PeerKey、FailureFrame及FrameHeader封装相关字段，业务代码不拼接raw字节。解码严格拒绝错误magic/version/type、非零保留位、长度/尾随字节/UTF-8/递归深度异常、重复键、错误FD声明；所有runtime控制消息（包括AddPeer）必须0个FD。Channel同时核验实际收到的FD数，解码/截断/数量错误均释放OwnedFd，旧版本及旧JSON帧不再兼容。

worker的初始peer目录由fork继承的`Vec<PeerInfo>`身份快照建立，不复制或持有其他worker的master端控制fd；已运行worker通过不带FD的AddPeer/RemovePeer更新目录。每个worker仅保留自己的master-worker控制端，不建立两两socketpair网格，也不借用其他worker的channel。退出/补拉通知带incarnation，避免slot复用后的旧通知误删新身份；peer目录仍覆盖活跃代与排空代。核心管理控制fd与跨worker共享监听fd；连接fd由worker侧Acceptor接受或Connector主动创建，再交给模块安全I/O包装。业务不直接调用raw socket接口，master不是所有网络FD的创建者。

PeerDirectory只提供身份元数据，直接业务消息由`WorkerContext::peer_transport`提供。每个worker独占一个非阻塞Unix datagram抽象地址邮箱，地址包含每master随机命名空间及slot/incarnation；master在fork前创建本次邮箱，fork后关闭自己的副本。发送方直接投递目标worker的邮箱，master不转发、不接收业务payload；worker将邮箱接入自己的epoll。它既不复用控制socket，也不建立两两FD网格，每worker只额外持有一个数据邮箱FD。控制帧出站遇到WouldBlock时仍排队重试；peer身份更新不携带FD，控制协议保持v2。底层Channel仍保留通用SCM_RIGHTS能力。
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

根 Cargo 清单只面向 core；`cargo test` 不会自动测试独立业务 crate 或构建应用。默认还包含自带 Probe 的独立 `peer_runtime`（Linux 真进程测试，非 Linux 明确跳过）；需要装配产物的回归受 `runtime-tests` 测试 feature 控制，此 feature 不是业务模块选择开关。

```sh
# core 单元/文档与默认测试目标
cargo test --all-targets
cargo test --doc
# 独立业务模块和前置工具
cargo test --manifest-path modules/http/Cargo.toml
cargo test --manifest-path modules/echo/Cargo.toml
cargo test --manifest-path tools/maia-build/Cargo.toml
```

Linux 上先构建默认装配，再以绝对路径指定被测程序，才执行完整装配/HTTP/Echo运行期回归：

```sh
cargo run --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
export AEG_MAIA_TEST_BIN="$PWD/target/assembled/default/target/release/aeg-maia"
cargo test --features runtime-tests --all-targets
```

Windows 可对 Windows 装配产物执行便携 CLI 回归（PowerShell 设置 `$env:AEG_MAIA_TEST_BIN` 为 `.exe` 的绝对路径），但 Linux 专有测试被跳过，不能据此声称 fork/IPC/换代已验证。交叉编译也不等于在目标平台执行；实际运行需 Linux/WSL/容器中的兼容程序及其绝对路径。

`--locked` / `--offline` 的可复现构建、各 crate 格式与 Clippy 检查说明见[开发指引](<docs/module-assembly.md#验证与交付>)。本节是验证步骤，不表示本轮已经全部执行或通过。

本次六项审查修复实测：Windows core 143 项、HTTP 95 项、Echo 4 项、装配 CLI 4 项及 core 文档 4 项通过；装配工具 3 项输出解析、10 项清单/锁、4 项路径防误写回归及 1 项真实离线 Cargo 外部依赖集成通过。WSL2 Linux / musl 实际执行 core 196 项（8 线程重复 5 轮）、HTTP 95 项、Echo 4 项、装配 CLI 4 项、35 项进程集成、13 项 HTTP 集成及独立 peer 场景通过；装配工具另实跑 3 项输出解析、10 项清单/锁和 5 项 Unix 路径回归。HTTP 无新字节探针的重复解析分配从每 tick 134 次降为 0，HEAD 417 错误响应实测不再发送 body。默认装配 Windows/Linux debug 构建、各工程格式和 Clippy 检查通过；GNU 仅交叉检查，未执行 glibc 产物，Linux 的 Cargo 离线外部依赖集成未执行。

模块装配阶段的历史实测（不代表本次修复重跑）：Windows core 143 项、HTTP 87 项、Echo 4 项、装配 CLI 4 项及 core 文档 4 项通过；装配工具 3 项输出解析单测、10 项清单/锁回归和 1 项真实离线 Cargo 外部依赖集成通过。在 WSL2 Linux / musl 中实际执行 core 190 项、HTTP 87 项、Echo 4 项、装配 CLI 4 项、33 项进程集成、11 项 HTTP 集成及独立 peer 场景通过。默认组合 Windows release、HTTP-only/core-only 构建与配置 check、锁定离线重建，以及环境/配置隐式目标的实际产物路径验证通过。各工程格式与 Clippy 检查通过；这些 Linux 结果不是 GNU/glibc 运行结果，Windows 也未执行 Linux 专有后端。

<details>
<summary>拆分前的历史验证边界（不代表本轮结果）</summary>

此前 HTTP 版本记录了 Windows 单元/命令/文档测试、Windows 与 Linux musl release 构建及配置 check；并曾在 WSL2 Linux 6.18.33.2 中实际执行 musl 库测试、多进程/HTTP 集成和 worker 直连消息回归。它不是 GNU/glibc 运行结果，也不是当前独立 crate / 装配工具改造的验证。当前轮次的测试命令、平台和结果应以最终交付报告及 CI 为准。

</details>

## 尚未扩展

Windows原生进程监督/IPC后端、动态库模块、通用可靠共享内存消息队列、模块依赖排序、CPU亲和性/降权/资源硬限制、监控导出和日志轮转。上述内容没有擅自加入首版。
