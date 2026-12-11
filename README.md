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
\多个实例必须使用不同 PID 文件和监听地址。PID 文件采用独占 flock，子进程关闭继承锁 fd。**PID 文件退出后保留，不手动删除运行中的 PID 文件**；未锁的陈旧文件不能用于发送信号，restart 通过锁是否释放判断退出，避免 PID 僵尸与复用问题。

演示模块是 binary 中显式注册的有界非阻塞 TCP 行协议 echo。向监听端口发送一行文本，可观察响应中的 generation、slot、pid、shared，便于验证换代和共享计数器。现有连接在 QUIT 后继续处理，客户端关闭后排空；因此无限排空时长连接可以让旧进程一直存活。

## 边界与结构

- [库入口](src/lib.rs)：对外库入口与配置检查。
- [配置](src/config.rs)：严格 TOML、默认值和校验；拒绝未知字段/模块名。
- [模块](src/module.rs)：显式注册表、生命周期、WorkerContext、PeerDirectory。
- [事件](src/event.rs)：worker 内同步总线；快照发布、回调不持锁，可重入。
- [内存](src/memory.rs)：worker 私有可回收池、master 管理的共享原子映射。
- [Linux后端](src/platform/linux.rs)：socketpair、SCM_RIGHTS、epoll、signalfd。
- 进程监督器：[master](src/process/master.rs)、[worker](src/process/worker.rs)、[协议](src/process/protocol.rs)，不实现业务协议。
- [主程序](src/main.rs)：参数解析、演示业务模块和库的组装。

master 是**单线程**，只做配置、监听资源、进程表与生命周期协调；每个 worker 加载相同的注册模块。master 直接 `fork` 后进入 worker Rust 逻辑，**不 exec、不启动另一个 binary，也不用线程冒充 worker**。每次 fork 前检查 `/proc/self/task`，需要 Linux procfs。

### 模块生命周期

```text
master: register -> validate
worker: start -> Ready -> Activate -> tick -> quiesce -> is_drained -> stop
```

模块 trait 为 `Send + Sync`，但这不等于 fork-safe。构造器、名称查询和 master 侧 validate 必须不创建运行资源、后台线程，不得带着已持有的锁跨 fork。线程、连接和 worker 事件订阅在 start 内创建；stop 必须释放资源并 join 模块线程。worker 回调应有界、非阻塞；慢回调会阻塞该 worker 的控制处理。核心约每10ms调用 tick，演示业务采用非阻塞轮询，**不是生产级高吞吐网络框架**。

核心把继承的 listener 和 accepting 标志交给模块；模块必须仅在 accepting=true 时接收新业务，quiesce 后只处理存量。多个模块对监听 fd 的分工、业务排空判定属于模块责任。默认所有已注册模块均参与生命周期；modules 配置表提供模块参数，不是动态插件系统。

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
- 监听地址可增删；移除地址等最后相关旧 worker 退出后释放。shared_bytes 和 pid_file 不允许热变更，需完整重启 master。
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

worker2 继承现存进程表的通信端；master 将 worker2 的通信端通过 SCM_RIGHTS 发给已存在的 worker1。每个 worker 只读自己的接收端，对其他 worker 只写其 channel；没有额外的两两 socketpair 网格，但每个进程仍持有其他 worker 的通信端。退出/补拉通知带 incarnation，避免 slot 复用后的旧通知误删新 channel。核心只管理通信 fd 和监听 fd，业务连接由 worker 模块创建。

PeerDirectory 提供进程表快照。业务数据通过共享内存交换，不提供复用控制 socket 的业务数据发送接口，防止业务流量饿死 QUIT/Activate。控制帧出站遇到 WouldBlock 或 SCM_RIGHTS 在途 fd 限额时排队重试，不静默丢弃；待发送 fd 只记录 slot/incarnation，发送时借用存活表项，不为每条拓扑通知预先 dup fd。

每次建代在 fork 前保守预检 RLIMIT_NOFILE，低限额时拒绝候选代并保留活跃代。上限256 worker是配置校验边界，不承诺任意 nofile 下均可并存多代；master 的峰值还包括 fork 前临时复制的 peer/listener fd。部署时应随 worker 数量、监听数及 draining 上限提高 nofile。

这些是同一应用内的可信 worker，不是互不信任插件间的安全边界；fd 通道不提供消息鉴权。

### 私有内存池

BufferPool 在 fork 后创建，不在 master 建带锁缓存。2次幂分桶，RAII 归还时清零整个桶，限制**空闲缓存字节**并周期清理过期项。默认8MiB缓存、30秒 idle；缓存不是内存预算，不限制业务分配及正在使用的缓冲。回收将内存归还分配器，但分配器可能保留页，**不保证 RSS 立即下降**。

### 跨代共享区

master 在首次 fork 前创建 MAP_SHARED|MAP_ANONYMOUS 映射，所有代和补拉进程继承同一映射。SharedMemory 提供 SeqCst AtomicU64 槽的 load/store/fetch_add；槽0约定留给示例计数器，业务使用1..len。只有原子槽，不暴露可变切片或跨进程 Rust 指针，不依赖可能因 SIGKILL 永久锁住的自旋锁。

**当前不是通用消息队列或跨进程堆。** 多槽消息布局、通知、容量/满队列策略和崩溃一致性需要你按业务确定，模块可在这层基础上扩展。原子槽安全不代表多字段更新是事务；进程可能在两次 store 间崩溃。仅支持有64位原子的Linux目标。完整重启master会重建共享区，不持久化数据。

## 验证

```sh
cargo fmt --all -- --check
cargo test --all-targets
cargo clippy --all-targets -- -D warnings
```

本次验证：Linux容器 Rust 1.100.1，43项库测试 + 2项命令测试 + 11项真实进程集成测试全部通过，release构建成功；Windows Rust 1.97.1，30项库测试 + 2项命令测试全部通过。Windows本机及Linux交叉目标均通过 Clippy -D warnings，格式检查通过。

Linux测试覆盖socketpair/SCM_RIGHTS与fd清理、epoll/signalfd、fork共享计数器、换代/启动超时回滚/跨代共享、原slot补拉与退避耗尽、排空上限的两种策略、SIGTERM→SIGKILL升级、peer表增删、48worker在nofile=1024下启动。Windows不假装执行Linux运行时测试。

## 尚未扩展

Windows原生后端、动态库模块、通用可靠共享内存消息队列、模块依赖排序、CPU亲和性/降权/资源硬限制、监控导出和日志轮转。上述内容没有擅自加入首版。
