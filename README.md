# AEG Maia

Rust **stable / Edition 2024** 薄核心模块系统，单 package 提供 library crate `aeg_maia` 和 binary `aeg-maia`。不使用 Tokio。

> 当前实现 Linux 后端。Windows 可编译配置、事件、模块抽象和私有内存池，并执行 check；进程运行、共享映射和控制命令明确返回不支持，不伪装为已实现。

## 构建与运行

```sh
cargo build --release
./target/release/aeg-maia check -c examples/maia.toml
./target/release/aeg-maia run -c examples/maia.toml
# 另一个终端；reload只发送SIGHUP，不读取候选配置
./target/release/aeg-maia -s reload
./target/release/aeg-maia -s stop
# 完整停止master并等待，再在当前前台启动，不是平滑reload
./target/release/aeg-maia -s restart -c examples/maia.toml
```

前台运行，不自行 daemonize；可由 systemd / 容器管理。默认配置路径为 `maia.toml`。相对 PID 路径以**启动时工作目录**为基准，不是配置所在目录；控制命令用 `-p PATH` 选择 PID 文件。
多个实例必须使用不同 PID 文件和监听地址。PID 文件采用独占 flock，子进程关闭继承锁 fd。**PID 文件退出后保留，不手动删除运行中的 PID 文件**；未锁的陈旧文件不能用于发送信号，restart 通过锁是否释放判断退出，避免 PID 僵尸与复用问题。

演示模块是 binary 中显式注册的有界非阻塞 TCP 行协议 echo。向监听端口发送一行文本，可观察响应中的 generation、slot、pid、shared，便于验证换代和共享计数器。现有连接在 QUIT 后继续处理，客户端关闭后排空；因此无限排空时长连接可以让旧进程一直存活。

## 边界与结构

- [库入口](src/lib.rs)：对外库入口与配置检查。
- [配置](src/config.rs)：严格 TOML、默认值和校验；拒绝未知字段/模块名。
- [模块](src/module.rs)：显式注册表、生命周期、WorkerContext、PeerDirectory。
- [事件](src/event.rs)：worker 内同步总线；快照发布、回调不持锁，可重入。
- [内存](src/memory.rs)：worker 私有池、模块共享数据区、原子槽及robust进程共享锁。
- [日志](src/logging.rs)：模块日志接口、格式模板及按等级路由console/file/null，无后台线程。
- [监听接口](src/net.rs)和[worker acceptor](src/process/acceptor.rs)：监听需求、统一accept与连接回调。
- [Linux后端](src/platform/linux.rs)：socketpair、SCM_RIGHTS、epoll、signalfd。
- 进程监督器：[master](src/process/master.rs)、[worker](src/process/worker.rs)、[协议](src/process/protocol.rs)，不实现业务协议。
- [主程序](src/main.rs)：参数解析、演示业务模块和库的组装。

master 是**单线程**，只做配置、监听资源、进程表与生命周期协调；每个 worker 加载相同的注册模块。master 直接 `fork` 后进入 worker Rust 逻辑，**不 exec、不启动另一个 binary，也不用线程冒充 worker**。每次 fork 前检查 `/proc/self/task`，需要 Linux procfs。

### 模块生命周期

```text
master: register -> validate -> listener_plan/shared_plan -> 创建socket/共享映射
worker: start -> Ready -> Activate(注册epoll)
        -> epoll监听事件 -> Accept Mutex -> accept -> 释放锁 -> on_connection
        -> tick(存量业务) -> QUIT(移除监听事件) -> quiesce -> is_drained -> stop
```

模块 trait 为 `Send + Sync`，但这不等于 fork-safe。构造器、名称查询、validate、listeners、shared_regions 是 master 侧纯声明操作，不能创建 socket/运行资源/后台线程，不得带着已持有的锁跨 fork。start 仅创建worker私有业务状态、事件订阅及必要线程，stop 必须释放资源并join模块线程。worker回调应有界、非阻塞；慢回调会阻塞该worker的控制处理。监听fd事件与accept统一由core epoll处理；已接管连接的业务协议仍由模块处理，演示模块在tick中进行有界非阻塞IO，不声称所有业务连接读写已经自动接入epoll。

### 监听资源归属

模块通过 `listeners(&Config) -> Vec<ListenerSpec>` 申报名称和地址，Registry生成带模块归属的ListenerBinding计划；master唯一负责socket/bind/listen并复用不变地址。不同模块或同模块重复绑定同一地址，以及同端口/同IP族的wildcard重叠，check即拒绝，不偷偷加入共享端口分流。IPv6监听设置v6only，IPv4/IPv6分开。

worker继承监听fd并统一注册epoll。Activate后才能accept；QUIT先移除监听事件，再调用quiesce，陈旧就绪事件也不再accept。Accept Mutex跨worker和跨代共享，仅覆盖每次最多16条accept的有界批次，**业务回调前释放**，也不在锁内进行日志IO；accept遇到fd/内存资源压力时，当前worker对应监听暂停epoll 100ms后重试，避免LT忙转。模块通过 `on_connection(listener_name, AcceptedConnection, &WorkerContext)` 接管已设为非阻塞的连接；业务没有监听fd、bind/connect/accept或底层socket提取API。单连接回调拒绝只记日志/关闭连接，不视为整个worker失败。

WorkerContext、事件总线、线程/连接状态、内存池和进程表全部为进程私有；ctx中的共享区句柄指向映射，并不表示ctx/Arc存储在共享内存里。模块不得绕过maia接口直接创建socket（这是模块开发契约，不是对恶意Rust代码的OS沙箱）。默认所有注册模块参与生命周期；业务排空判定由模块实现。

当前统一网络接口覆盖TCP监听和接收连接；主动外连、UDP、Unix socket等尚未扩展，不应由业务自行创建来绕过资源所有权。示例里的process.listen仅作为主echo模块的兼容需求模板，core不直接读取它来绑定；允许空列表。各模块可使用自己的modules.<name>.listen。

## 日志系统

模块使用进程私有的WorkerContext.logger，不直接操作日志文件，也不需要全局logger。支持trace/debug/info/warn/error五个等级；默认trace/debug丢弃，info/warn/error输出console（**stderr**，不污染CLI标准输出）。

```toml
[logging]
format = "{timestamp} [{level:<5}] pid={pid} {role} gen={generation} slot={slot} [{target}] {message}"

[logging.outputs]
trace = ["null"]
debug = ["/dev/null"]
info = ["console", "file:maia.log"]
warn = ["file:warn.log"]
error = ["console", "file:error.log"]
```

每个等级是**精确路由**，不隐含继承到其他等级的输出；数组支持同时输出到多处。空数组也会静音，null、/dev/null、dev/null均表示直接丢弃（不真正打开设备文件，Windows也适用）。缺省字段保留默认值。file:PATH以追加方式打开，路径相对**启动工作目录**，不自动创建父目录，不截断已有文件；file只能指向普通文件，不能与PID或当前配置文件指向同一inode。

format支持{timestamp}（UTC ISO 8601毫秒）、{unix_ms}、{level}、{pid}、{role}、{generation}、{slot}、{target}、{message}。PID在记录时获取，不误用fork前的master PID；无generation/slot时显示“-”。用{{和}}输出花括号，用:<N、:>N、:^N控制左/右/居中对齐（宽度1..128），例如{level:<5}。格式保持单行，禁止字面控制字符；动态字段中的控制字符转义。模板上限4096字节，单条记录（含换行）也限制4096字节，超长内容按UTF-8边界截断。

```rust
// 在Module生命周期/连接回调内，target使用模块名。
let _ = ctx.logger.info(self.name(), format_args!("started generation={}", ctx.generation));
let _ = ctx.logger.warn(self.name(), "connection limit reached");
// 方法返回io::Result<()>，模块可自行处理输出错误，不必忽略。
```

Logger可克隆并跨模块线程使用；enabled(Level)可用于避免昂贵的禁用等级消息构造。日志配置/句柄属于进程私有数据，**不放入共享区**。master在fork前打开日志文件，worker继承已准备的对应代句柄；不增加后台线程或日志IPC。每条记录先完整渲染，再以单次append/write输出，多个sink均尝试，返回首个输出错误；不承诺跨文件全局排序、网络文件系统上的记录原子性或fsync持久性。core的best-effort日志失败时仅向stderr发紧急诊断，不递归记录；CLI参数和日志初始化前的失败也仍可在stderr显示。

**日志为同步IO，慢磁盘/console管道可能阻塞调用者**。模块应在私有状态锁、共享区域锁和Accept Mutex外记录日志。core已经在释放Accept Mutex后才记录accept错误。

手动SIGHUP reload同时更新日志配置：候选代先验证模板并预打开新输出，失败保留活跃代及原日志；成功promotion后master切换，新的worker使用新配置，旧代排空仍保留旧日志快照。新worker会关闭不属于自身日志快照的继承fd，避免多次换代积累无用日志句柄。check仅校验语法/模板，不创建日志文件，因此不保证输出路径在运行时可打开。当前不自动轮转/压缩，不提供独立reopen信号。

## 配置与换代

完整配置见[示例](examples/maia.toml)。时间字段单位为毫秒。默认：workers=2，startup_timeout_ms=5000，drain_timeout_ms=0，kill_timeout_ms=5000，max_draining_generations=2，draining_overflow=reject。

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

1. SIGCHLD/waitpid 确认退出，通知其他 worker 删除旧 incarnation 的 channel；不能只以 socket EOF 判断存活，因为其他 worker 持有通信 fd。
2. slot 的滑动时间窗口记录失败次数，指数退避：默认100ms起、上限5000ms、60秒窗口最多5次补拉。
3. 新建 socketpair、fork，复用原 slot、保持原 generation，提升 incarnation。
4. 向其他 worker 发送 AddPeer + SCM_RIGHTS 更新 channel；补拉进程也完成 Ready/Activate。

超过上限后 slot 停用并记日志，不无上限重试；人工 reload 可新建完整一代。max_retries=0 禁用补拉；fork/启动失败同样消耗预算；主动排空代不补拉。

## IPC 与内存

### 通信 fd

master-worker 使用非阻塞 Unix `SOCK_SEQPACKET` socketpair + epoll。帧为 serde JSON 数据体（外部配置为 TOML），单包最大256KiB，模块配置中的浮点数要求有限值（拒绝 nan/inf，避免JSON快照失真）。SCM_RIGHTS 是 sendmsg 辅助数据，不是信号。

worker2 继承现存进程表的通信端；master 将 worker2 的通信端通过 SCM_RIGHTS 发给已存在的 worker1。每个 worker 只读自己的接收端，对其他 worker 只写其 channel；没有额外的两两 socketpair 网格，但每个进程仍持有其他 worker 的通信端。退出/补拉通知带 incarnation，避免 slot 复用后的旧通知误删新 channel。核心管理通信fd和监听fd；连接fd由worker core通过accept取得，再交给模块，业务不直接调用socket创建接口。

PeerDirectory 提供进程表快照。业务数据通过共享内存交换，不提供复用控制 socket 的业务数据发送接口，防止业务流量饿死 QUIT/Activate。控制帧出站遇到 WouldBlock 或 SCM_RIGHTS 在途 fd 限额时排队重试，不静默丢弃；待发送 fd 只记录 slot/incarnation，发送时借用存活表项，不为每条拓扑通知预先 dup fd。

每次建代在 fork 前保守预检 RLIMIT_NOFILE，低限额时拒绝候选代并保留活跃代。上限256 worker是配置校验边界，不承诺任意 nofile 下均可并存多代；master 的峰值还包括 fork 前临时复制的 peer/listener fd。部署时应随 worker 数量、监听数及 draining 上限提高 nofile。

这些是同一应用内的可信 worker，不是互不信任插件间的安全边界；fd 通道不提供消息鉴权。

### 私有内存池

BufferPool 在 fork 后创建，不在 master 建带锁缓存。2次幂分桶，RAII 归还时清零整个桶，限制**空闲缓存字节**并周期清理过期项。默认8MiB缓存、30秒 idle；缓存不是内存预算，不限制业务分配及正在使用的缓冲。回收将内存归还分配器，但分配器可能保留页，**不保证 RSS 立即下降**。

### 跨代共享区

master在首次fork前创建MAP_SHARED|MAP_ANONYMOUS映射，所有代/补拉进程继承同一映射。共享区只含同步原语、原子和模块定义的业务字节，不放worker ctx、连接、Rust容器/指针或普通Rust Mutex。名称/偏移元数据也保存在进程私有句柄中。

模块通过shared_regions声明RegionSpec{name,bytes}，Registry加上module::命名空间。总shared_bytes包括Accept Mutex、每区锁/业务字节、对齐及剩余AtomicU64槽；至少保留计数槽0。原子API提供SeqCst load/store/fetch_add，不能越过原子槽访问区域数据。

每业务区独立采用PTHREAD_PROCESS_SHARED + PTHREAD_MUTEX_ROBUST：try_region在竞争时返回None；guard仅通过HRTB闭包with_bytes访问业务字节，借用不能逃逸闭包（不提供Deref或切片getter），避免robust持有线程死亡与泄漏guard组合产生安全Rust别名。业务schema/版本/编码由模块实现。持有者死亡后新guard的owner_died=true，模块修复或清零后必须make_consistent；不修复就释放会使该区域ENOTRECOVERABLE，核心不会擅自修复业务数据。每锁额外的共享原子终态标记保证poison后稳定报错，也规避部分glibc在重复trylock时返回Busy的缺陷。guard绑定获取线程，不能Send/Sync。pthread ownerdeath只覆盖未解锁的持锁线程实际死亡；Rust panic若先展开并正常解锁，不自动报告EOWNERDEAD，也不回滚半写数据。模块需自行用版本/提交标志保证业务一致性，锁不是事务。Accept Mutex不保护业务数据，因此owner死亡时core可直接恢复其一致性。

master自己不获取这些锁。禁止持有guard的进程再fork，不能把master中的锁/guard带进子进程；但**其他worker持锁时master照常可以fork**，新worker继承同一同步对象。完整重启master重建映射；跨reload保持固定区域布局，防止新旧代以不同偏移解释业务数据。

**当前不是通用消息队列或跨进程堆。** 多槽消息布局、通知、容量/满队列策略和崩溃一致性需要你按业务确定，模块可在这层基础上扩展。原子槽安全不代表多字段更新是事务；进程可能在两次 store 间崩溃。仅支持有64位原子的Linux目标。完整重启master会重建共享区，不持久化数据。

## 验证

```sh
cargo fmt --all -- --check
cargo test --all-targets
cargo test --doc
cargo clippy --all-targets -- -D warnings
```

本轮验证：Linux容器Rust 1.100.1 / Debian glibc 2.41，89项库测试 + 3项命令/演示测试 + 23项真实进程集成测试 + 2项借用逃逸compile-fail文档测试全部通过；release构建及release二进制check成功。Windows Rust 1.97.1，59项库测试 + 3项命令/演示测试 + 2项compile-fail文档测试全部通过。格式检查、Windows本机及Linux交叉目标Clippy -D warnings均通过。

Linux测试覆盖socketpair/SCM_RIGHTS与fd清理、epoll/signalfd、fork共享计数器、换代/启动超时回滚/跨代共享、原slot补拉与退避耗尽、排空上限的两种策略、SIGTERM→SIGKILL升级、peer表增删、48worker在nofile=1024下启动；并验证双模块32并发请求与换代路由交换、模块数据跨代保留、容量拒绝不杀worker、删除监听端口后旧连接继续排空、Accept Mutex回调前释放、SIGKILL持锁恢复、终态poison重复报错、guard忘记后的映射保活。新增日志测试覆盖精确等级路由/tee/null、格式与Unicode边界、PID/配置文件inode保护、FIFO非阻塞拒绝、克隆并发追加、fork后PID、日志热更新与失败回滚、pending期间active补拉和/proc继承fd隔离。Linux并行库测试重复10轮全部通过。Windows不假装执行Linux运行时测试。

## 尚未扩展

Windows原生后端、动态库模块、通用可靠共享内存消息队列、模块依赖排序、CPU亲和性/降权/资源硬限制、监控导出和日志轮转。上述内容没有擅自加入首版。
