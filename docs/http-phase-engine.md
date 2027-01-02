# HTTP 九阶段执行引擎

[返回文档目录](README.md) · [配置](#启用和换代) · [阶段与结果](#阶段与结果) · [旧流排空](#http3-旧流如何完成) · [功能回归](#运行功能回归) · [性能复测](#如何复测)

HTTP/1、HTTP/2 和 HTTP/3 共用[注册、编译和执行代码](../modules/http/src/phase.rs)。每个 Worker 从本代配置生成一张只读表。请求的改写结果、待执行位置、异步任务和结束记录都归原连接或原流所有。换代时新 Worker 可以改变处理顺序，旧请求的执行位置始终指向旧表。

## 启用和换代

下面的配置可以放入没有其他 HTTP 配置的文件。已有服务可以只复制 `phase_modules` 到 `[modules.http]` 下。访问 `/old?x=1` 会命中 `/health`，访问 `/private` 得到 403。

```toml
[process]
workers = 1

[modules.http]
listen = [{ address = "127.0.0.1:8080" }]
phase_modules = [
  { name = "alias", kind = "server_rewrite", options = { from = "/old", to = "/service" } },
  { name = "rewrite", options = { from = "/service", to = "/health" } },
  { name = "private", kind = "deny", priority = -10, options = { path = "/private" } },
  { name = "delay", priority = 20, options = { path = "/health", ms = 5 } },
]

[[modules.http.routes]]
path = "/health"
body = "ok"
```

- 数组默认空，最多 128 个实例。`name` 全局唯一，长 1–64 字节，可用 ASCII 字母、数字、下划线和连字符。`kind` 省略时取 `name`。同一实现可以配置多个有独立参数的实例。
- 顺序首先由阶段决定。阶段内 `priority` 为有符号 16 位整数，较小者先执行，同值保留声明顺序。实例优先级覆盖注册时的默认值。每个实例至少注册一个回调，同一阶段限一个。
- [内置实现](../modules/http/src/phase/builtins.rs)的 `server_rewrite` 和 `rewrite` 按规范化路径精确匹配，保留原始查询串。配置里的路径使用规范 ASCII 形式，不含查询、片段或点段。`deny` 默认 403，可指定 400–599。`delay` 借助 Worker 定时器等待 1–60000 毫秒，供测试或演示异步访问检查。后两者省略 `path` 时作用于所有请求。
- 通过 reload 可以新增、删除、重排或修改已编入的实现。引入新的 Rust 实现需重新构建并重启 Master。配置、实例或参数校验失败会在发布前拒绝候选。Worker 启动失败走原有回滚，已处理的外部请求无法撤回。

## 初始化和资源所有权

```text
Master   读配置 → 选择子模块 → register → 校验 → 稳定排序 → 编译并冻结预检表
          │
          └─ 按代保留配置，经 Init 传递配置快照
Worker N     同一编译函数 → 绑定资源 → Ready → Activate
              请求 A → Access 挂起 ───────────→ 从原表下一项继续 → 响应 → 释放
Worker N+1                     新表 → 激活 → 请求 B
```

[HttpModule](../modules/http/src/lib.rs) 的 `validate` 在 Master 中预检后释放临时表。`start` 在 Worker 中依据原始配置重新编译，再设置运行时日志开关和释放配置副本。Linux 的 fork、Windows 的独立进程和 Worker 补拉使用相同的配置契约。注册函数必须可重复、无副作用，不能依赖当前时间、指针顺序或无序集合迭代。执行数组、路由、函数对象和 Waker 都不进入共享内存。跨代的连接、IP、缓冲额度和上游共享状态保持原有作用域。

在自定义装配中，把 `HttpModule::new().with_submodule(MyModule)` 注册到顶层 Registry。子模块实现 `HttpSubmodule::name` 与 `register(options, phases)`。例如可用同一对象注册访问和日志回调。

```rust
use maia_module_http::{HttpContext, HttpSubmodule, Phase, PhaseAction, PhaseHandler,
                      PhaseLog, PhaseRegistry};
use std::sync::Arc;

struct Maintenance;
struct Gate;
impl HttpSubmodule for Maintenance {
    fn name(&self) -> &'static str { "maintenance" }
    fn register(&self, options: &toml::Table, phases: &mut PhaseRegistry) -> Result<(), String> {
        if !options.is_empty() {
            return Err("maintenance takes no options".into());
        }
        let gate = Arc::new(Gate);
        phases.register(Phase::Access, 0, gate.clone())?;
        phases.register(Phase::Log, 0, gate)
    }
}
impl PhaseHandler for Gate {
    fn handle(&self, _: Phase, ctx: &HttpContext) -> PhaseAction {
        match ctx.method.as_str() {
            "GET" | "HEAD" => PhaseAction::Next,
            _ => PhaseAction::Reject(503),
        }
    }
    fn log(&self, record: PhaseLog<'_>) {
        // 此处可向进程内计数器记录 record.status。
        let _ = record;
    }
}
```

在有监听的 Worker 中，跨阶段共享的同一对象按首次注册顺序执行一次 `on_worker_start`，适合绑定本地资源。成功启动的对象在启动回滚或正常停止时逆序执行 `on_worker_stop`。启动失败的对象自行清理部分初始化的资源。排空开始后仍需保留存量请求依赖的服务。回调在事件循环中运行，禁止阻塞或重入调度器。

## 通过代码注册提前响应

装配时调用 `HttpModule::with_early_handler`，无需在 `phase_modules` 或路由表中声明实例。工厂函数在 Master 预检和各代 Worker 编译时分别创建对象。资源绑定和释放沿用上面的 Worker 生命周期。

```rust
use maia_module_http::{HttpContext, HttpModule, Phase, PhaseAction, PhaseHandler, Response};
use std::sync::Arc;

struct Probe;
impl PhaseHandler for Probe {
    fn handle(&self, _: Phase, ctx: &HttpContext) -> PhaseAction {
        if ctx.method == "GET" && ctx.original_uri() == "/probe/ready" {
            return PhaseAction::EarlyRespond(Response::empty(204));
        }
        PhaseAction::Next
    }
}

let http = HttpModule::new().with_early_handler("/probe/", || Arc::new(Probe));
```

这些回调在请求头、来源准入、原始 Host、站点和路径校验通过后，按代码注册顺序先于配置的 PostRead 回调执行。前缀必须是规范路径，匹配时按原始 URI 逐字节比较。只有代码注册的回调且没有前缀命中时，请求沿用无扩展的处理路径。

依赖明文入口的扩展可在配置预检时调用 `http_config.validate_cleartext_hosts("v1", &hosts)`。对每个主机名，至少要有一个启用相应协议的明文监听器同时满足 `allowed_hosts` 和站点选择规则。未指定端口的名称允许代理在 Host 中附加端口。该检查不验证外部网络可达性，也不要求配置业务路由。

**提前响应会跳过后续改写、选路和访问检查。** 只用于明确允许提前公开的目标。回调应检查方法、完整目标以及需要限定的主机和传输条件，未命中时返回 `Next`。协议层仍会校验上传帧和响应头，执行原有缓冲限额并记录最终状态。

## 阶段与结果

强制的帧校验、请求 ID、可信代理和 IP 准入不会因重选或恢复而重复。原始 Host 和路径必须通过模块策略。无扩展时跳过空数组，复用现有的上传准备和无正文路由路径。注册扩展后，路由选择在 Routing 观察回调前进行，之后一直保留选中的处理器，直到重写或移交内容。

| 阶段 | 回调可见的状态与职责 |
| --- | --- |
| PostRead | 已完成请求头解析和强制策略，读取请求 ID、来源和 TLS 信息 |
| ServerRewrite | 首次选路前改写站内目标 |
| Routing | 按现有精确、最长前缀、正则和方法规则选路，保留 HEAD、OPTIONS、404 和 405 回退 |
| Rewrite | 改写目标时清空旧选择，仅跳回 Routing |
| PreAccess | 对最终目标执行访问前处理 |
| Access | 顺序检查，可拒绝或挂起。完成前不读取缓存、不启动内容处理、不发送 100 Continue |
| PreContent | 可提前认领响应，跳过后续内容回调 |
| Content | 请求头阶段的最后一个扩展点。无人认领时交给原路由的内联、静态、缓存、代理或自定义 Handler |
| Log | 收到请求 ID 与最终决定的状态码。提交前取消为 None，独立于内置访问日志开关 |

| PhaseAction | 执行语义 |
| --- | --- |
| Next | 继续执行下一项 |
| EarlyRespond(response) | 仅限 PostRead，接收缓冲的 `Response`，正文最多 64 KiB。终止后续业务阶段，保留 Log 回调。上传帧错误优先 |
| Reject(status) | 终止业务阶段，返回 400–599。越界值按 500 处理 |
| Reroute(path) | 仅限两个改写阶段，使用站内规范路径并保留查询。每请求最多 8 次，超过返回 500。可用 `ctx.original_uri()` 读取最初目标 |
| Suspend(task) | 仅限 Access。请求独占任务并保存下一项位置。`Continuation::poll` 可以继续等待、放行或拒绝 |
| Respond(reply) | 仅限 PreContent 或 Content。认领唯一响应。若上传仍在进行，先按协议读取、丢弃并校验正文，帧错误优先 |

非法阶段动作按 500 处理。Log 使用单独的只读回调，每个已创建观察记录的请求至多通知一次。记录点与内置访问日志一致，表示响应状态已决定，传输确认另由协议管理。解析失败或连接级拒绝可能发生在阶段入口之前。内置访问日志使用改写后的目标，查询串仍受原有日志策略约束。

Content 回调此时只看到请求头。依赖正文的业务使用已有的 `Handler::prepare_upload`、`begin_body`、`BodySink` 和 `Exchange`。执行器保留 `Reply::Buffered`、`Stream`、`Pending` 及缓存专用的传输路径。等待访问判定的任务用 `buffered_bytes` 报告持有量，重新轮询后更新预算。任务在 Pending 前注册对应 Waker，在 Drop 中撤销定时器和外部等待。

Linux 将普通 TCP 就绪事件直接交给 HTTP。[控制协议 v11](../src/ipc.rs) 的 Init 快照在 `workers` 之后编码 `process.network_event_batch`，控制新一代 Worker 每次 epoll 等待最多返回的事件数，默认 512。阶段任务的异步完成、定时器和预算耗尽后的续跑仍使用 [Worker 调度队列](../modules/http/src/scheduler.rs)，无需等待新的网络事件。

- [HTTP/1](../modules/http/src/v1/connection.rs) 保留已解析的头、同包正文和后续流水请求，唤醒时无需额外网络输入。无正文拒绝可继续使用连接。未消费上传时错误响应后关闭。
- [HTTP/2](../modules/http/src/v2/stream.rs) 按流订阅唤醒，约束等待中的 DATA 和流控窗口，允许兄弟流先完成。RST 释放原任务。
- [HTTP/3](../modules/http/src/v3/stream.rs) 保留流和 FIN 状态，在恢复前由 QUIC 持有待交付数据。未完成上传的绝对正文期限仍然生效，挂起期间不把等待时间算作客户端低速读取。等待超时按具体阶段返回 408 或 504，缓冲超限走原有错误处理。

WebSocket 握手同样执行路由改写和访问检查。Access 挂起时，提前到达的帧等到升级成功才交给会话。HTTP/1.1 的阶段回调若直接回复，发送普通 HTTP 响应后关闭连接。HTTP/2 和 HTTP/3 的扩展 CONNECT 仅允许通过握手处理器建立隧道。阶段回调可返回状态为 300–599 的缓冲响应来拒绝握手，其他直接回复按 500 处理。排空时，已建立的本地 WebSocket 会话尝试发送关闭码 1001，普通 HTTP 请求继续完成。

## HTTP/3 旧流如何完成

在基线 `cd09be6` 上，同地址重载会撤销 UDP 接收权并立即关闭旧连接。真实 quic-go 客户端在上游返回前收到 `H3_NO_ERROR`。仅让旧 Worker 继续运行仍然不够，它需要收到客户端后续的 DATA、FIN、流控和 ACK。

1. [Master](../src/process/master.rs) 在启动候选时按监听地址、接收队列和模块建立到各旧代的路由。16 字节服务端 CID 保留 8 字节连接随机部分，另 8 字节标识本代 Worker 的监听队列。路由信息随 Linux 启动上下文或 Windows 启动快照传递。同一地址可由[多个 Worker 分流](quic-workers.md)，共享队列上的多个接收方都有到原 Worker 的转交路由。Linux 同一模块和监听地址下的所有队列都能按 CID 找到原 Worker，客户端更换地址或端口后也可转交。
2. 新接收方把命中旧代的短头数据报通过[有界通道](../src/net/quic/relay.rs)交回原 Worker，保留来源和本地 IP。同一 Master 内经 peer 通道校验进程身份。二进制热升级时，两端 Master 核对身份后传递[专用转发通道](../src/process/upgrade/udp.rs)，新 Worker 只能按 Master 给出的路由选择目的地。原 Worker 持有连接、密钥、流、阶段表和原 UDP 发送句柄，继续验证数据包并发送。转交只跳一次。满队列与普通 UDP 丢包一样交由 QUIC 恢复。
3. 旧地址暂时停用时原接收方继续服务已接纳的流。重新启用该地址时，使用 `UdpRelease`（类型 11）按递增监听索引请求并确认释放。同一队列的所有旧接收方确认释放或退出后，Master 可用 `UdpGrant`（类型 13）按索引授予新 Worker 读取权。该 Worker 的全部队列都已就绪时，用 `UdpOwnership(true)`（类型 10）整组授权。正常退出时，最后一个接收方会等旧 Worker 的 QUIC 转发通道关闭。旧 Worker 可继续处理未完成的 TCP 请求。若启动期间旧 Worker 被补拉，无法确认新实例的转发通道状态时，会等该实例退出。
4. [原连接](../src/net/quic/connection.rs) 发送 GOAWAY，停止接纳新的请求流。保护时间为 `max(header_timeout_ms, body_timeout_ms) + idle_timeout_ms + max_proxy_response_timeout_ms + write_timeout_ms`。其中上游响应超时取模块默认值与所有路由覆盖值中的最大值。排空中仅新确认的响应流数据会刷新这一保护时间。重复 ACK、控制流和 PING 无法续期。
5. 已接纳请求完成且 GOAWAY 与响应发送全部得到确认后，旧连接再服务一个限制在 10–250 毫秒内的探测超时，然后静默释放。实测中，立即发送连接关闭帧甚至固定延后关闭都可能使客户端丢掉已确认但尚未读取的正文。

Windows 二进制升级还会转交握手最后阶段的数据报。长头包和同一数据报中的合并包必须使用同一个完整的服务端 CID，并且匹配外部旧代路由。原 Worker 对尚未收到请求的已有连接最多等 200 毫秒，只允许流 0，接纳后立即停止接纳其他请求。若仅见过双向流 0 且正在等待准入，也保留它的输入和剩余重试次数。原握手和排空期限仍生效。普通重载和停止服务不使用该宽限。

Windows 的[管道转发队列](../src/platform/windows/relay.rs)按目标分别排队，每轮最多尝试 128 条消息。每个转发 Worker 的[同代共享队列](quic-workers.md#接收队列与换代)和二进制升级路由共用 16,384 个存储单位，每条消息按 1,632 字节向上取整，编码内容合计至多 25.5 MiB。只在积压时按需分配，另有队列和分配器开销，独立于 HTTP 模块的缓冲预算。目标 Worker 被替换时，旧身份的消息不会发给替代进程。

管道可写时直接转发。跨代管道出现积压后，按完整的 16 字节服务端 CID 分队列，成功转发一个包就轮到下一个 CID。同一 CID 的握手与数据包保持到达顺序。同代队列仍按到达顺序发送。跨代队列另按每个 CID 队首的入队时间检查过期，防止轮转后较新的包遮住超期包。详见[直连升级对照](http3-direct-upgrade.md)。

同代消息等待 100 毫秒后过期。跨代管道若持续推进，按早期版本每轮只能读取 16 个包、每轮预算 16 毫秒计算，满队列的单包保留上限为 16.384 秒。连续 100 毫秒没有推进时，仍丢弃已等待 100 毫秒的包。队列满时允许丢包，转发不会阻塞等待管道可写。保留期不改变应用、连接或进程的排空期限。详见[旧版集中上传实测](http3-upload-cutover.md)。

**保证范围**为正常优雅换代中服务端已接纳的原流。新请求需要新连接。客户端取消、连接或请求超时、进程故障、共享资源耗尽、排空代数溢出策略强退和显式进程级期限仍可结束请求。希望长请求按自身期限完成时，应为 `process.drain_timeout_ms` 留足时间，设为 0 可关闭该进程级期限。重载和兼容的[二进制热升级](../README.md#二进制热升级)期间，新旧 Worker 共用原有准入与缓冲预算。此机制仅转发本机 Core QUIC 旧连接的数据报，不迁移任意 UDP 业务会话。

## 回归覆盖

- [阶段单测](../modules/http/src/phase/tests.rs)验证九阶段顺序、优先级同值时的顺序、启动去重和逆序回滚、路径循环、缓存命中前检查、重复挂起和取消。各协议的测试还覆盖同包正文、兄弟流并行、超时与唤醒竞争、RST 后迟到的唤醒、内存增长与释放。
- [Linux 进程回归](../tests/http_runtime/phases.rs)在真实 SIGHUP 前后验证 HTTP/1 挂起上传时的 IP 占用和 `100 Continue`、HTTP/2 两步 GOAWAY 后的原流恢复、候选配置回滚和优先级切换。
- [HTTP/3 互操作](../tools/http-load/reload/h3_linux_test.go)使用 quic-go v0.48.2 的单连接客户端直接发起请求。常规场景在同一连接上阻塞 3 条流，并行上传场景使用 4 个连接、每连接 4 条流。正常换代先验证新连接，再逐代放行原流，逐字节比对每条 128 KiB 响应。无自动重试和 HTTP/1 降级。另测同端口切到 TCP、混合监听移除再添加、上游等待 450 毫秒超过单项 300 毫秒期限、换代后优雅退出。POST 场景在每条旧流的前 4096 字节到达上游后重载，随后完成 140000 字节上传和 FIN。客户端延后 300 毫秒读取响应，以覆盖已确认未读完的情况。
- 优雅停机也可能恰好发生在旧代撤权与新代获权之间。此时 Master 发送 `QuitAwaitUdp`，已提交的新代立即停止接纳新请求，等待交接完成，只启用旧 QUIC 流的转交。该消息在当前控制协议 v11 中为类型 12。测试暂停旧 Worker，使其无法确认撤权，在新代激活并收到停机指令后恢复旧 Worker，验证其 3 条原流都能完成。

### 运行功能回归

在 Linux 上从仓库根目录执行应用装配和回归。HTTP/3 跨代测试使用独立客户端，要求 Go 1.22 或更新版本。

```sh
cargo test --locked --lib
cargo test --locked --manifest-path modules/http/Cargo.toml
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
export AEG_MAIA_TEST_BIN="$PWD/target/assembled/default/target/release/aeg-maia"
cargo test --locked --features runtime-tests --test http_runtime -- --test-threads=1
(cd tools/http-load && go test -mod=readonly -count=5 -v ./reload)
```

在输出中确认 `TestH3Reload` 和 [`TestH3MigrationDrain`](../tools/http-load/reload/h3_migration_linux_test.go) 的子测试实际运行并通过。未设置 `AEG_MAIA_TEST_BIN` 时，Go 会将这些用例标为 `SKIP`。若构建时设置了目标平台或产物目录，请把环境变量改为装配工具打印的可执行文件绝对路径。

## 初次重构性能对比

[优化后的复测](http-phase-tail.md)记录了 HTTP/1 短请求头复用、HTTP/2 原地编码和 HTTP/3 编码及转发优化后的数据。以下回归和性能结果使用初次重构时的构建与配置。各批数据均以 `cd09be6` 为重构前基线，早于 Linux 直接派发就绪事件、静态文件发送及压测客户端的后续更新。对比当前实现时应以相同的客户端重新测量。

**初次重构的 HTTP/3 原流验证结果为 300/300。** 最终调试装配和 release 装配分别执行 6 个场景，每个场景重复 5 次。每种构建各验证 150 条已接纳的旧流，其中各 30 条在重载前后分段上传。测试同时验证响应正文内容和客户端读到流结束。

macOS ARM64 的 core 和 HTTP 单测分别通过 405 和 738 项。Linux ARM64 的 core 和 HTTP 单测分别通过 498 和 766 项，HTTP 进程测试通过 105 项，运行时 35 项、装配 CLI 6 项、HTTPS 15 项以及独立的 HTTP/3 curl 用例通过。另运行了 peer、两套定时器后端、HTTP 负载工具测试和严格 Clippy。常规测试未计入标为忽略的性能专项。Windows ARM64 MSVC 仅做 core 与 HTTP 的库和测试代码交叉检查，未运行原生 Windows 进程。

基线为 `cd09be65d9f81dbda103eb6ad8b12eaaa0e44548`。两个版本分别从独立构建目录生成 `builds/https.toml` 装配，Cargo.lock 逐字节一致。Rust 1.95.0，Linux ARM64 musl release，Go 1.22.1。Podman 4 vCPU 虚拟机内无外网的回环环境，1 个 Worker 绑定 CPU 0，客户端绑定 CPU 1、2。关闭内置访问日志和 HTTP/3 小响应合并，H2/H3 的每秒流上限调至 100 万。各版本返回相同的两字节正文，客户端检查状态码与响应内容。

HTTP/1.1 使用 16 条明文连接，HTTP/2 使用 TLS，HTTP/3 使用 QUIC。后两者各 4 条连接、每连接 4 条并发流。每组预热 400 毫秒，各轮反转版本顺序。每组使用新的服务进程。测试期间虚拟机曾停止，中断轮次未计入统计，完整轮次全部保留。两批定速测试和一批闭环测试分别统计，避免将不同构建和负载混合。

### 闭环负载

[原始数据](benchmarks/phases/http-phase-closed.csv)包含 6 轮，共 108 个样本，单样本计时 1.5 秒。内联 GET 和 POST 使用相同的原路由，POST 发送 4096 字节。吞吐取计时窗口内的完成数，成功总数含收尾，12,619,104 次请求零错误。表内以各版本的 6 轮中位数表示。配对变化按同轮新版相对旧版的百分比取中位数，括号为最小和最大值。

| 负载 | 请求/秒，前 → 后 | 配对变化 | P99 微秒，前 → 后 | P99.9 微秒，前 → 后 | Worker CPU 微秒/请求，前 → 后 |
| --- | ---: | ---: | ---: | ---: | ---: |
| HTTP/1 GET | 143911 → 157424 | +3.9%（−25% 至 +11%） | 468 → 296 | 1891 → 439 | 4.62 → 4.64 |
| HTTP/2 GET | 88138 → 78468 | −4.1%（−34% 至 +55%） | 882 → 726 | 2773 → 2003 | 6.52 → 8.30 |
| HTTP/3 GET | 44136 → 46957 | −1.5%（−32% 至 +53%） | 1817 → 1164 | 3715 → 2232 | 14.75 → 13.49 |
| HTTP/1 POST | 161215 → 142846 | −8.8%（−36% 至 +43%） | 422 → 326 | 1382 → 923 | 4.67 → 5.23 |
| HTTP/2 POST | 52761 → 49189 | +0.4%（−48% 至 +24%） | 1024 → 1583 | 2649 → 3313 | 15.49 → 16.15 |
| HTTP/3 POST | 29997 → 28698 | +0.1%（−46% 至 +49%） | 1667 → 1557 | 3315 → 3281 | 22.47 → 25.23 |

每组配对吞吐的变化范围都跨过零。短时虚拟机调度和客户端负载的波动很大，特别是 HTTP/1 POST 的吞吐和 HTTP/2 POST 的尾延迟需要进一步关注。这些数据不足以判定生产环境的吞吐变化，也无法证明无回退。

另测两个扩展配置。同步配置包含一次匹配改写、重选路由和一次不匹配的 Access 拒绝规则。异步配置只有一个 1 毫秒定时器，实测耗时包含实际等待、调度和传输时间。以下是同一新版 GET 在不同配置下的中位数。

| 协议 | 默认请求/秒 | 同步请求/秒 | 同步 P99 微秒 | 异步请求/秒 | 异步 P50 / P99 微秒 |
| --- | ---: | ---: | ---: | ---: | ---: |
| HTTP/1 | 157424 | 133049 | 446 | 6408 | 2480 / 3448 |
| HTTP/2 | 78468 | 78524 | 718 | 5921 | 2748 / 3489 |
| HTTP/3 | 46957 | 75036 | 907 | 6238 | 2615 / 3618 |

HTTP/3 同步配置在本次环境中吞吐高于默认配置。测试包含加密、系统调度和客户端排队，不能据此把吞吐差归因于增加回调。换代时中继带来的峰值资源开销也不在本组测量范围内。

### 相同到达率

[原始数据](benchmarks/phases/http-phase-fixed.csv)包含 4 轮，共 48 个样本，每组 10000 请求/秒，持续 1.2 秒。576000 次请求全部完成，零错误。每个并发位置按预定时间发起请求，超出计时窗口后仍等待收尾。以下分别计算各指标的轮次中位数，单位为微秒。

| 负载 | 发出至完成 P50 | 发出至完成 P99 | 计划至完成 P99 | 客户端发出滞后 P99 |
| --- | ---: | ---: | ---: | ---: |
| HTTP/1 GET | 87 → 84 | 664 → 396 | 1634 → 1492 | 1485 → 1380 |
| HTTP/2 GET | 154 → 160 | 1425 → 2127 | 2539 → 3459 | 1975 → 2495 |
| HTTP/3 GET | 211 → 244 | 2063 → 4105 | 3792 → 24486 | 2734 → 22886 |
| HTTP/1 POST | 76 → 64 | 1024 → 1348 | 2376 → 2281 | 1783 → 1530 |
| HTTP/2 POST | 167 → 262 | 2552 → 4469 | 3952 → 14895 | 2995 → 13686 |
| HTTP/3 POST | 297 → 328 | 2447 → 2149 | 3715 → 3760 | 2700 → 2770 |

**固定负载下观察到明显的尾延迟回退。** HTTP/3 GET 和 HTTP/2 POST 从发出到完成的 P99 均上升。计划到达口径还包含等待上一次请求结束和客户端调度的时间。以 HTTP/3 GET 为例，旧版单轮计划 P99 从 1.67 到 118.40 毫秒，新版从 5.36 到 39.17 毫秒。两端都存在较长的发出滞后，不能把整段延迟归给服务端，也不能排除服务端影响。各列的分位数不能相减来计算分段耗时。

### 最终构建定速复测

补齐停机交接窗口后，用最终 release 和相同旧版重新交替运行 4 轮，参数与首批定速测试相同。[复测的 48 个样本](benchmarks/phases/http-phase-fixed-final.csv)共 576000 次请求，零错误。下表为各轮中位数，时间单位为微秒。

| 负载 | 发出至完成 P50 | 发出至完成 P99 | 计划至完成 P99 | Worker CPU/请求 |
| --- | ---: | ---: | ---: | ---: |
| HTTP/1 GET | 52 → 50 | 606 → 654 | 1776 → 1861 | 4.92 → 5.03 |
| HTTP/2 GET | 97 → 94 | 312 → 769 | 1682 → 1947 | 7.85 → 8.35 |
| HTTP/3 GET | 157 → 159 | 642 → 832 | 1778 → 2121 | 12.56 → 12.53 |
| HTTP/1 POST | 58 → 55 | 275 → 444 | 1557 → 1672 | 6.28 → 5.58 |
| HTTP/2 POST | 143 → 147 | 1465 → 573 | 2637 → 1741 | 15.25 → 15.66 |
| HTTP/3 POST | 269 → 274 | 2575 → 1167 | 3701 → 2174 | 20.48 → 21.10 |

**两批定速测试中 HTTP/2 GET、HTTP/3 GET 和 HTTP/1 POST 的发出至完成 P99 均上升。** HTTP/2 POST 的变化方向在复测中翻转。同一旧版两批的 P99 本身也有显著差别。两次测试之间的补丁只用于停机时的接收权交接，无法据此将复测变化归因于这项修正。优先在独立客户端和真实目标机上复核上述三种负载，再确定能否满足现网尾延迟目标。

### 进程内调度开销

为分开观察共享调度和网络端到端开销，在 macOS ARM64 上运行[两批原生 release 微基准](benchmarks/phases/http-phase-dispatch.csv)。每批按版本交替测试 12 轮，每个协议每轮先预热 2 万次，再计时 35 万次。第一批与回归测试有时间重叠，第二批等其他测试结束后重复。以下为每轮平均耗时的中位数，单位为纳秒/请求。

| 请求版本 | 第一批，旧版 → 默认 → 同步扩展 | 第二批，旧版 → 默认 → 同步扩展 |
| --- | ---: | ---: |
| HTTP/1.1 | 195.1 → 196.8 → 436.1 | 199.8 → 206.4 → 464.9 |
| HTTP/2 | 195.0 → 197.5 → 443.1 | 198.8 → 209.7 → 470.3 |
| HTTP/3 | 191.5 → 195.9 → 441.4 | 202.3 → 205.7 → 468.5 |

测试在两个版本的临时源码副本中使用同一固定 GET、Host 和请求 ID，克隆请求、建立 HttpContext、执行准入入口、选择内联路由、生成并检查 200 响应、释放上下文。同步扩展包含相同的改写与访问规则。无网络、TLS、QUIC、协议解析、IP 租约、真实 ID 生成或日志 I/O。HTTP/2 和 HTTP/3 共用多路复用内容分派，微小差异反映测量波动。默认路径增加约 2–11 纳秒，开启该同步组合再增加约 239–263 纳秒。该结果不能解释网络测试中的全部尾延迟变化。

### 如何复测

分别在基线和当前工作树生成 `builds/https.toml` 的 release 装配，复制为同一目录下的 `before`、`after`，核对生成的锁文件。用 `(cd tools/http-load && go build -mod=readonly -o /lab/client .)` 构建相同架构的客户端。在仅有回环网卡的独立 Linux 环境内运行以下命令，要求 Python 3.11 以上、OpenSSL 和至少 3 个可用 CPU。`/lab` 还需包含 [phases.py](../tools/http-load/phases.py) 和 [run.py](../tools/http-load/run.py)。

```sh
python3 /lab/phases.py --bin /lab --rounds 6 --ms 1500 >closed.csv
python3 /lab/phases.py --bin /lab --rounds 4 --ms 1200 --rate 10000 >fixed.csv
```

基线、首批重构版、最终重构版和客户端二进制 SHA-256 依次如下。首批包含闭环与第一批定速测试，最终版用于定速复测和 release 换代回归。

```text
968992d069b128dcf564cf5cdc70e3fada7d099232cb53d3d0fd684ba988f4c5  before
f296fb4f8c9aa30e87d35ffaeaa4d8a61292de6bdf4f63d3dd25b18ecaac8898  after
819edbee1d05caec49c31b3fed84ed906835099279d2378315d424f043806eba  release-final
121cca8a91db2656aa95d80e6944671361ca89ab15383c95a123730afa142907  client
```
