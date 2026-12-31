# Windows 普通 UDP 多 Worker 直收与验收

[接入与运维](../udp-sessions.md) · [R4 实现复审](maia-udp-review.md#实现复审) · [Windows 原生测试](#windows-原生测试)

同代 Worker 在共享监听上直接收包，每个会话由唯一的 Owner 处理。W1 至 W5 保留评审基线 `f571a1a` 的设计和验收条件。

## 实现与验证范围

**验证状态。** Windows Server 2025 已通过下列四项原生专项和托管会话进程回归。macOS 上的 38 个共享转交算法测试全部通过，其中并发收包与换权核账用例独立重复 100 轮。生产吞吐和最坏饥饿时间需另行压测。

### Managed 监听的接收和等待

- 同代 Worker 分别在独占监听的本进程副本上执行同步 `WSARecvMsg`。获准读取的监听和本进程唤醒 socket 同时进入 [WSAPoll 短轮与全量等待](../../src/net/reactor_windows.rs)。候选预装、停读和被撤权的 Worker 不等公共监听。就绪只触发重查，其他读者先取走时记空读。上游仍按 [每页最多 1,024 个句柄](../../src/process/udp/ready.rs)单独轮询，持续热点不会越过本轮未处理的尾部。
- 每个托管 Worker 共用一个[独立、非阻塞、未连接的 IPv4 回环端点](../../src/net/udp/forward/wake.rs)。本进程线程信号另用已连接 socket。两者均显式避开托管源端口池，无法绑定则安装失败。同一组监听按地址排序，以首个转交区保存公共唤醒目录。重装使用新访问期，旧访问期不能解除新实例的休眠状态。
- 数据发布、载荷归还和连续结清分别推进游标。接收方按来向、发送方按被阻塞方向交换提示位。每个睡眠期只由原子切换成功的一方发一个字节，不携带业务数据或权限。入睡前重查游标和可用额度，丢提示时仍按至多 1 ms 的计划等待复查。实际间隔受调度影响。每轮最多处理 32 条唤醒提示，洪泛或读错时只对该端点退避。超过 32 个阻塞方向时，[重试轮转](../../src/net/udp/route.rs)跨预算继续，完成一轮无进展后让出。
- 共享监听上的异步网络错误按监听、PID 和访问期记录，该读者暂停监听 1 ms。截断与缺失必要地址信息逐包计损，零长度数据报正常处理。句柄无效进入托管角色故障处理。唤醒错误单独统计，不能据此归责某个上游或重新发布已转交的数据。

### 同一 PID 内的单分区重装

以 4 个 Worker、8 个逻辑分区为例。持有 q0 和 q4 的 Worker 可以单独重装 q4。进程读权和唤醒地址保持有效，所有已获读权的 Worker 继续在同一个监听 socket 上直接收包。q0 的队列、借块和完成序号原样保留。

1. [分区关闭](../../src/net/udp/forward/partition.rs)在 Owner 回调安全点写入旧访问期的关闭标记，唤醒各来源。每次 Winsock 取包前记住目标访问期。读完后若命中已关闭或已换权的 q，整包计损。重装期间不会改投其他 Worker。常态只检查一次共享变更序号，变更后才刷新分区表。
2. [每个来源](../../src/net/udp/route.rs)清理该 q 的私有暂存和在借块，再按旧访问期确认停止发布。Owner 逐方向核对停止确认、写者离开、已读包全部结清。证明不全返回 `WouldBlock`，事件循环继续处理健康方向。已撤销来源另由监督进程按成员退役证明清算。来源计未发布损失，Owner 计已发布但未读取的损失，两者互斥。
3. 只重置已停方向的游标。多个方向共用的通知位图保持有效，旧提示只能触发复查。待原有上游 socket 重新导入并获准后，q4 使用更大的独立访问期。旧采样和旧完成票即使与新方向序号相同也会失效。整成员重装时，新的读权须超过该成员已用的全部分区访问期。
4. 换代前按 q 核算租约。Owner 汇总已发布且未读的数据报，来源只报尚未发布的私有暂存。已进入业务层的保留包由服务单独核销。空数据报也占一个名额。每个远端方向的暂存最多 8 包、65,536 字节，未阻塞时无需分配暂存。转交快路径在读写保护期内校验对端身份，暂存直接沿用包内的访问期。

**容量变化。** [转交区](../../src/net/udp/forward/layout.rs)采用 schema 3。每个 bank 比 schema 2 增加每分区一个 8 字节访问期，停止确认复用方向头的空闲字。默认 8 个读者槽、8 个分区、每方向 160 个描述符和每读者三档块数 `[160, 16, 7]` 时，两组共增加 128 字节，每监听转交区净额为 18,197,760 字节。另计共享区头与对齐、会话区、进程私有内存和内核缓冲。旧布局无法原地复用。

### Windows 原生测试

[首次 Windows CI 日志](https://github.com/followarbitrary/AEG-Maia/actions/runs/52963337080/job/163981309287)记录了 `025a0fd` 在 Windows Server 2025、Rust 1.101.0 MSVC 上的结果。四项专项和 `udp_sessions` 通过。随后 `udp_upgrade` 检出拒绝原因丢失，旧 Master 发送拒绝帧后立即断开命名管道，未读数据可能被丢弃。

[升级通道](../../src/process/upgrade/windows.rs)现将拒绝会话保留到客户端退出、出现异常输入或一秒期限届满。Master 在监督循环中非阻塞检查，期间不转移监听或更改接收权。[升级回归](../../tests/udp_upgrade.rs)连续两次发起不兼容升级，要求每次都收到明确的 UDP 拒绝原因，原 Master PID 保持不变，后续 reload 仍能完成。

在安装了 Rust stable 和本机链接工具链的 Windows 主机上，从仓库根目录执行。运行账户需要能启动子进程、创建本地命名共享映射、按进程复制 Winsock socket 并使用 IPv4 回环 UDP。以下命令分别检查共享算法、内核直收、跨进程唤醒、单分区重装和组装进程回归。四个带 `--exact` 的原生用例各应显示一个顶层测试通过，不能把平台过滤后的零用例计作成功。最后两项为独立进程测试，分别检查其退出码。

```powershell
cargo test --locked --lib net::udp::forward::tests::
cargo test --locked --lib net::udp::forward::windows::simultaneous_processes_receive_from_one_exclusive_socket -- --exact --nocapture
cargo test --locked --lib net::udp::forward::windows::last_packet_and_returned_credit_wake_a_sleeping_peer_process -- --exact --nocapture
cargo test --locked --lib net::udp::forward::windows::partition_repair_keeps_sibling_live_across_processes -- --exact --nocapture
cargo test --locked --lib process::udp::journal::transport_tests::fresh_transfer_preserves_one_queued_reply_across_broken_transport -- --exact --nocapture
cargo test --locked --test udp_sessions
cargo test --locked --test udp_upgrade
```

| [原生用例](../../src/net/udp/forward/windows.rs) | 检查内容与判据 |
| --- | --- |
| W1 直收 | 依次启动 1、2、4、8 个独立子进程，父进程只发探测与控制消息，不读取公共监听。先验证零长包，再用单流、8 源两个独立序号区间发包。每窗口最多 5 秒，各 PID 均须返回至少 8 个不同序号的有效响应。重复序号、错误源地址或未知 PID 均失败。 |
| W2 唤醒 | 两个 PID 通过命名映射传递最后一个包，接收方和发送方分别用生产 Connector 等待数据与返回额度。专用提示必须在 5 秒测试等待的前 4 秒内唤醒对端，且内容、方向结清和额度回收均须正确。这一超时只用于识别漏唤醒。 |
| W3 分区换权 | 两个 PID 通过命名映射交换。q2 留下一个旧包，关闭通知唤醒来源。暂不确认时 q0 必须仍能交付。确认后只核销一个旧包，重新授权的 q2 须拒绝旧样本并用原唤醒端点交付新包。 |

[登记通道重连测试](../../src/process/udp/journal.rs)在同一进程内使用一对实际管道，接收端已导入凭证但尚未提交时断开，原 socket 在新管道中生成新凭证。关闭原持有者后只允许从新引用收到一次挂起的回复。它覆盖本机管道和系统复制语义，仍需另做跨 PID 断管与提供程序资源回收测试。

[组装进程回归](../../tests/udp_sessions/repairs.rs)按实际回调选出同一 PID 的两个分区，分别用 Datagram 和 Request 模式触发一次单分区重装，核验健康分区收发、延迟的 Response 1、重装后的新包、后续 4→2 换代与原上游地址和端口。Linux 额外检查 socket inode，并在首次登记刷新前关闭独立登记通道，检查补登记只恢复托管引用、业务数据报只发送一次。

共享算法另测主动丢弃提示、发布后同毫秒复查、33 个阻塞方向、回滚尾包未结时其他分区继续推进、访问期更替和跨监听合并。外部发压、真实 ICMP 混流、目标 Windows 版本连续换代及十万会话资源曲线仍应按后文矩阵单独采集。

## W1　结论与判定标准

**优先验证多个 Worker 进程并发读取同一个公共监听 socket。** Master 以独占方式绑定一次，按目标 PID 复制给同代各 Worker。每个进程独立调用 Winsock 接收。只有指定的会话 Owner 能接纳请求、执行模块、读写该会话的上游 socket 并向客户端回复。Master 只管理句柄、生命周期和授权。

**接收模式和交接粒度分别配置。** 公共监听的收包单位始终是数据报。纯四层默认 Datagram，转交序号仅标识一次投递。Request 模式下由业务模块在 Owner 端解析边界、保存关联并恢复迟到响应。Session 传统排空不属于此处的同会话接管验证。

每物理队列唯一读者继续约束 Linux。Windows 的互斥边界是接收代际和会话执行权。单一公共监听允许同代多读者，旧代和新代不得同时读取。基础直收和交接已有原生回归，持续负载下的公平性、吞吐和停读窗口仍需单独测量。

**R4 重点。** 旧代暂停只挡新读。交接中的读者、执行者和每条方向分别证明进度。每个 PID 安装本监听时取得独立 access_epoch，即使 PID、slot 和 incarnation 没有变化，重装也更换访问期。每个读者仍亲自调用 Winsock。一个会话只有一个能向上游发送、接收并回复客户端的 Owner。

| 层次 | 源码或文档事实 | 设计与待验证项 |
| --- | --- | --- |
| 绑定与复制 | [当前绑定器](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/packet_info_windows.rs#L26) 已采用独占绑定。[duplicate / import](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/platform/windows.rs#L533) 已封装定向复制。[微软 WSADuplicateSocketW 文档](https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-wsaduplicatesocketw) 说明各描述符可独立发起 IO，共享底层状态，进程须自己协调访问 | 保留独占绑定与单一接收缓冲。不使用 SO_REUSEADDR 模拟分流。不能从句柄复制成功推导多个 PID 持续收到数据 |
| 进程分配 | [普通 UDP 分配](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L391) 仅选择一个 slot，[Windows 创建](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L949) 只接受宽度 1。[QUIC 读者选择](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/quic/relay.rs#L596) 有自己的首读者机制 | 保持物理宽度 1，新增公共监听的读者集合。禁用跨进程接收锁与轮值选举，候选预装时无读权 |
| 接收就绪 | [reactor_windows.rs:127–213](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/reactor_windows.rs#L127) 对 UDP 汇总 follower_ready，无法从结果直接得到每个普通监听的就绪项 | 增加带监听身份、接收版本和本地 token 的就绪列表。记录实际接收调用返回值，区分空唤醒与合法零长报文 |
| 数据完整性 | [WSARecvMsg 调用](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/packet_info_windows.rs#L164) 目前走同步参数路径。[地址提取](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/packet_info_windows.rs#L85) 只返回 IP。[Peer](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/peer.rs#L26) 消息上限 16 KiB | 保留目的地址、scope 和接口索引。用分级载荷池、方向描述符与合并唤醒实现一次转交。截断或缺少必需地址信息时拒绝整包 |

旧稿中的 [SIO_CPU_AFFINITY 独立组](https://learn.microsoft.com/en-us/windows/win32/winsock/winsock-ioctls) 可在具备条件时作为性能对照。RSS 亲和和每流固定落点不再是方案三的前置假设。独立组数据、单进程多线程数据和单读者转交数据均不能代替多进程共享监听的运行证据。

## W2　公共监听与同代一次转交

```mermaid
flowchart TB
    C["客户端 · 同一 UDP 地址"] --> L["一个独占绑定的公共监听 socket"]
    M["Master · 独占绑定一次"] -. 持有并按 PID 复制 .-> L
    L -->|直接 recv| R["Worker 0 · Receiver"]
    L -->|直接 recv| O["Worker 1 · Receiver"]
    R -->|本地命中| A["Worker 0 · 分片 A 的 Owner"]
    O -->|本地命中| B["Worker 1 · 分片 B 的 Owner"]
    R -->|同代跨进程 · 一次转交| B
    A <-->|独占 IO| U["上游 socket U"]
    B <-->|独占 IO| V["上游 socket V"]
```

图中每列的接收和执行发生在同一 Worker 的事件循环。分片 A、B 表示不同会话归属。图中仅画出 Worker 0 向 Worker 1 的转交，反方向规则相同。图只画客户端入站，客户端响应由 Owner 使用自己的公共监听引用从原地址直接发出。

1. **启动。** 所有绑定先按主稿第 5.2 节排除固定端点池。创建时一次性设置 IPv6 only、包信息、非阻塞及缓冲策略。沿用 [Windows 启动路径](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/windows.rs#L524) 校验目标进程。每个目标 PID 使用自己的一次性记录调用 WSASocketW，完成导入后验证身份和本地端点。不同进程禁止擅改共享选项、调用 shutdown 或互相覆盖事件选择。
2. **并发接收。** 先用现有 [WSAPoll](https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-wsapoll) 加非阻塞 recvfrom 或 [WSARecvMsg](https://learn.microsoft.com/en-us/windows/win32/api/mswsock/nc-mswsock-lpfn_wsarecvmsg)。每个进程在调用前核验接收许可，预留完整 65,536 B 接收空间与记录并在同一次稳定目录快照内采样监听删除序号 s 和路由序号 `route_sample`，按包数、字节和耗时限制单轮批量。其他进程可先取走就绪数据。成功返回立即记账，遇 WSAEWOULDBLOCK 结束本轮并让出，不持锁重试。分别统计空轮、空读、最长无成功接收间隔、CPU 和饥饿。控制、转交消费、上游回包和定时到期都要有独立预算。
3. **决定归属。** 取包后算完整键哈希。首次分流、发布和目标首次接纳时均核验 `route_sample ≥ q.last_route_change`、路由开放和原授权，只有 Owner 在首查时再核对删除序号与子桶下界。客户端本地路径也执行。缺员关闭、换主和恢复路由各自更新受影响 q，取样后跨过这些变更的包不重新贴新版本。仅换读者时关闭该来源、提升其访问期与相应方向版本，不使其他来源对同一健康 q 的样本失效。旧方向封尾与解除访问前不得复用。不同来源不保证网络线序。
4. **唤醒与背压。** 另建进程间唤醒 socket，共享游标和 pending 位保障可发现性。独立于注册和控制管道。沿用 [Worker 有界等待](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/worker.rs#L725)，由最早工作期限缩短等待。未读完时保留续跑任务。稳态按目标 q 隔离，设防后保留已取尾包。继续反向消费和批量归还，不能双向等待。
5. **交接。** 首条 ArmFence 发出前记 t0，收齐 Armed 再发 Pause，未收齐同样消耗预算。核清来源尾水位 T、归还、损失、资源 F/H 和状态 D。决定点前完成预留，提交后依次下发 OwnerGrant、开放已就绪路由、发 ReceiverGrant。回滚先恢复原 Owner，再用 ResumeReaders 恢复原许可。以真实复读核对时限，保护时即使所有队列都已空也须检查损失增量。

### 一次转交与内存控制

- **每个来源 r 与远端 q 一条环。** 进程对仅共用通知和一次安装。q 的 Owner 在代内名册中的序号 o 固定。r=o 本地直达，r≠o 的环按 `q × (Wmax−1) + r − [r>o]` 紧凑定位。Wmax=Q=8 每组 56 条，4→8→2 时使用 24→56→8 条，缺员不压缩。每条方向独立维护 published、returned、settled、尾水位 T、缺口、结果与授信。描述符写入双方访问期及 q。
- **载荷共享，额度独立。** 每源独写一个分级池，均衡试验组 160 个 2 KiB、16 个 8 KiB、7 个 64 KiB，按实际长度复制一次，零长只发描述符。每外部 q 每档保留一个不可挪用块，其余轮转。每方向 160 个描述符，独立私有待办最多 8 包且 64 KiB，每个读者合计 448 KiB。预留独立探测和保护尾位。慢方向仅拒绝本方向新增项，健康方向继续轮转。目标端本地 q 的消费和待发额度另算。
- **独立推进。** 先控制、反向消费和归还，再按 q 和来源轮转。归还只表示解除了借用，结清要求明确业务结果。到达高水位限制新增借用，保留旧队出队额度。q4 卡在第一项 settled 时，即使与 q0 共用 W0，q0 的窗口仍可独立推进。必须同时测进程整体挂起，不能把进程存活的结果外推到完全停顿。
- **保护期。** Track 后稳态出现非预期损失便取消候选。ArmFence 后遇满环不再主动丢尾，以私有位保留已读整包，停该读者新读并立即请求 Abort，继续消费和控制。原授权恢复后按原顺序和截止继续。多个读者同时持有尾包时公共队列可能溢出，外部序号和内核统计必须另验。
- **比较口径。** 主稿第 9.4 节给出 R4 两组共享转交 17.35 MiB、两代满编私有接收与待办 15 MiB，合计 32.35 MiB，其他开销另列。R3 共享 17.38 MiB、私有 12 MiB 仅作历史对照。R4 每源同时大包位置从 4 增至 7，小包位置从 256 调到 160，须再测小包突发组和同等 28 个大包的对照组。Q 超过 Wmax 时重新计算全部方向与保留容量。

### 让等待中的进程及时醒来

[现有 Signal](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/reactor_windows.rs#L61) 创建连接自身的回环 socket，并在[等待集合](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/reactor_windows.rs#L154)中处理。[普通 Peer 发送](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/peer/windows.rs#L337) 涉及管道连接。保留已有进程内 Signal，另外为每个接收进程建立一个仅绑定回环的非阻塞、未连接 UDP 唤醒 socket，随该 incarnation 发布端点，计入句柄及端口预算。纳入每次短等待和完整 WSAPoll。

1. 发布数据或归还被等待的额度后，先 Release 更新相应游标，设置目标的方向就绪位。位图按 q、来源和数据或授信区分。每个目标进程只需一个休眠握手字。生产者在新方向可推进时以原子交换把 Sleeping 变为 Notified，只有赢得转换者发送合并提示。不能因为慢 q4 的提示位一直为 1 而漏唤醒新就绪的 q0。消费方先处理可推进项，以交换方式取走提示，再置 Sleeping 并用 Acquire 复核游标、通知和已到期限。若有新工作就撤销入睡。若竞争者已置 Notified 则重查。首版握手和位操作用顺序一致原子。
2. 提示不携业务包或权限，接收端按预算排空并重查共享目录、通道版本和游标。重复、伪造、旧 PID 提示最多触发重查。位图只是定位提示，实际进度以游标为准。忙时先按就绪位调度，满额或遇写阻塞的 q 移至等授信、可写或截止集合，不能一直零等待。每轮保留控制与反向授信预算。等待额度的源也接收反向唤醒。
3. 入睡前再次检查，等待取各控制、到期、最迟复查期限的最小值。错误、丢提示、合并或位竞争均由定期扫描兜底。计量从发布至首次消费与至归还两段。实际等待包括整毫秒取整、事件循环处理及调度抖动，不能假定 1 ms 一定醒来。复查上界须与环、块和私有待办一起验证。 示例 `credit_recheck_ms = 1` 仅约束下次检查的计划时间。每轮记录实际最长归还间隔，超预算时缩减认证负载，不能用计时设置替代结果。

### 公共监听、上游和唤醒端点的错误处理

| 事件 | 记账和归属 | 后续动作 |
| --- | --- | --- |
| WSAEWOULDBLOCK 或他人已取走就绪数据 | 空读，撤预留，不增长接收或 T | 本轮让出，保留控制、上游和其他进程的收包能力 |
| 公共监听收到 WSAECONNRESET 等异步网络错误 | 仅归到监听、观察 PID 及访问期，不能按最近客户端、最近发送或当前 q 归责 | 不关闭任意 A，不重发历史 send。记录 ICMP 混流样本，按下述退避 |
| 已连接 A 报错 | 校验 token、实例、owner_epoch 及访问期，通过后仅能定位该 A | 按模块定义处置，匹配具体请求还需协议证据。候选安装期不读取会消耗错误的状态 |
| WSAEMSGSIZE、MSG_TRUNC 或缺必需元数据 | 成功取走但不完整的报文逐个计损。不能作为普通空轮 | 不转发残包，扣本轮工作量，保护期内锁存并撤销正常交接 |
| POLLERR 与可读共现 | 记录错误，按有效授权处理本轮仍可读的数据，不能把错误直接当作监听关闭 | [SO_ERROR](https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-getsockopt) 查询会清除状态。禁止各进程抢读，必要时只让指定诊断者读取 |
| POLLNVAL 或 WSAENOTSOCK | 核实本地句柄、版本和授权，区分旧事件与当前失效 | 隔离确实失效的角色，进入主稿第 8.3 节。唤醒端点单独退避，仍以游标和有限复查兜底 |

依据见 [WSARecvMsg](https://learn.microsoft.com/en-us/windows/win32/api/mswsock/nc-mswsock-lpfn_wsarecvmsg)、[WSAPoll](https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-wsapoll) 与 [现有 QUIC 错误分类](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/quic/mod.rs#L604)。每轮错误也扣工作预算。连续无进展时临时从该进程的短轮和全量等待集合撤下这一句柄，按绝对时限重探，保留控制和其他 IO。首个有效进展即清退避。重探不得晚于适用的业务和复查上限，无法满足时报告降级，统计全监听无读者空窗。不得靠关闭 ICMP 上报通过测试。

### 高并发轮询与进程公平性

**数据结构。** 监听、接收唤醒、授信唤醒与控制检查每轮保留。每进程维护紧凑的本地兴趣数组、稳定 token 到位置的反查、活动列表和冷端轮转游标。仅在添加、删除、可写状态变化时更新。交换末项压缩时同步修正反查，清除旧 revents，派发前核对 token、实例与 owner_epoch。每轮复用已分配的数组，禁止按上游数重新分配或深拷贝。控制管道单独检查，不能直接放入 WSAPoll。

**轮询选择。** 以全量 WSAPoll 为基线。对照组短轮只等监听、唤醒、活跃上游和必要的待写。冷端按固定大小切片，走零等待轮转复查，游标指向上轮最后完成项之后。即使热点一直可读也保留冷端配额。首次覆盖按授权瞬间的存量定界，后加项另有首次检查期限，不能无限推迟旧项。通过本地 token 及覆盖轮次消重。冷热切换和删除交换末项时保留未查项原截止，可能越过游标的项入有界补查队列，已删除项以完整实例的撤销记录核销。补查占用也计入配额，溢出切换为全表复查并记录超限风险。最迟复查时刻按绝对时间安排，短轮不能重置。等待超时取冷端、控制、授信、请求及会话最早截止。若已到期则不睡眠。

**冷端上界。** 对每个 Worker 令 C 为冷端数，B 为每轮必查的冷端条数，R 为含热流处理、控制和调度的实测最慢轮间隔。稳定集合至少检查 `ceil(C/B) × R ≤ cold_scan_interval_ms`，另计动态增删、最长单次扫描和处理积压。250,000 个冷端、目标 2 ms 时，每个进程每秒至少检查 1.25 亿个描述符，即使拆成短轮也不会消失。每轮 4,096 项需 62 轮，最大的 R 约为 32.3 µs。按最早截止和剩余项动态增加下轮复查额度，实际触及此上限时须优先消除逾期，不能以热流为由续期。未达标的档位须放宽经评审的等待目标、减少单进程负荷或拒绝该档，不能把局部快轮报告为整表延迟。

**接管冷端。** Installed 不读不写。准备期建好兴趣表和首轮游标，OwnerGrant 后立即检查存量，不等待后续客户端包。OwnerReady 确认已经开始，ReceiverReady 只确认首次实际尝试监听。每 q 首轮覆盖完毕单报 Covered，记录最早、最晚检查和积压消退。三者独立，Master 才能汇总 Serving。首轮超限单列，不能把扫描代价藏在角色回执中。

**同代不设接收轮值锁。** 所有获准 PID 全程可直接接收。单次就绪批同时受包数、字节、时间约束，测 1、8、32 等批量。空读结束本轮，热点进程主动让出执行预算给待发、上游、反向授信和控制。轮转本地及各远端来源，不能让连续命中的本地队列饿死已发布方向。监测每 PID 成功间隔，调小单轮上限不能保证内核公平。单热流仍受单 Owner 处理速度限制。

### 缺员、取消与连续重载

| 状态 | Windows 处理 |
| --- | --- |
| 提交前候选失败 | 普通 Pause 只挡新读。Abort 保留原读凭证、方向版本、水位和删除样本。Resume 恢复原端补给、Owner、上游及尾包，再由 ResumeReaders 重开原读门。真实停权或 Commit 优先，迟到 Resume 无效 |
| 身份失联 | 先按同版本查证。撤权后须确认双角色 Stopped、双向封尾、所有借用与副本解除、账目核清。活进程凭 AccessRetired 可仅让 UDP 进入 Parked，保留 TCP。原 PID 可用新访问期重新安装。不同 PID 使用同槽必须先回收原进程 |
| 提交后部分不可用 | 旧代读权已解除、故障方向已封住时可先授权安全的同代健康读者。隔离未确认前禁投故障 q，不得重派或回收，单列暂时禁用损失。隔离证据完备才报稳定 PartialServing。无健康读者或无可用 q 就报告不可用 |
| 补拉或下次换代 | 同槽进程安装一次通知和方向表，再分 q 授权。恢复 q4 不改 q0 的环。禁用恢复也须完成 UDP 解除访问，维护者按原期清理。稳定 Parked 可参加下一次换代。恢复尝试、未核方向或首轮覆盖尚未完成则 busy |
| G1 长期排空 | 分方向核销两端 DetachAck 或退出。源活着须核清借出账，源已回收则执行整池作废。候选取消也须撤销所有已授访问。G1 仍有 TCP 时允许 G3 复用空闲组，受排空代数上限约束 |

### 同槽补拉与重新授予读权

```mermaid
sequenceDiagram
    participant R as 健康读者
    participant M as Master
    participant O as 原进程
    participant N as 重装或新进程
    M->>M: 关闭受影响路由，提升版本
    M->>R: 停投旧方向，封尾
    M->>O: Revoke · 读与执行
    R-->>M: 确认旧方向终值
    alt 原进程仍提供 TCP
        O-->>M: 双角色 Stopped · 仅核旧账
        O-->>M: DetachAck · 解除 UDP 访问
    else 原进程已退出
        M->>M: 回收并取得 OS 退出证明
    end
    R-->>M: 解除旧方向及借用
    M->>M: 核清租约与副本，签发 AccessRetired
    M->>M: Parked · 维护或启动另一次访问期
    M->>R: 安装新方向，保留健康池
    M->>N: 安装一次，恢复原 A
    R-->>M: Installed
    N-->>M: Installed · 尚无 IO 权限
    M->>M: 发布执行身份，路由仍关闭
    M->>N: OwnerGrant
    N-->>M: OwnerReady · 上游已启用
    M->>M: 原子开放就绪 q
    M-->>R: 发布新路由版本
    M->>N: ReceiverGrant · 单独授读权
    N-->>M: ReceiverReady · 复读已开始
    N-->>M: Covered · 各分片首轮完成
    M->>M: 汇总 Serving 或降级
```

**同一代的健康进程无需暂停其他 q。** 新进程只能在 Installed、状态可恢复、获准执行后启用上游。原读者收到新路由只更新变更部分。若补拉者仅承担接收，省略它的 OwnerGrant 与 OwnerReady，仍需通道安装和接收许可。未收到命令的依赖等待者不能因他人超时被连带终止。

**临界超时。** 整体时钟只判本次恢复是否达标。命令在通道首次成功发送后获得独立查证窗口。1,999 ms 实发、2,000 ms 总超限、2,001 ms 健康回执仍有效。未发命令先在 Outbox 作废。已发未明先查证再撤权，不按缺 Serving 连坐其他读者。细节见主稿第 8.2 节。

**源死亡的回收。** 下发访问权前登记全体持权者。OS 回收源后封存该池，读取旧方向最终发布值。确认全部活目标解除引用或退出，按已知终态、未结及未知私有尾部分项计量，再签发 PoolRetired 并废弃整池。不能根据不完整的私有账推测空闲块。缺证明时不复用，不建第三组。只死目标时保留源池，活源逐项归还该方向的借出，不影响其他消费者。

### 未决 IO 与取消

首版不预投递重叠收发。即使句柄带 WSA_FLAG_OVERLAPPED，当前同步调用也须等返回并核清已读批次。取消兴趣前可能已有就绪通知，逐项复核权限。已完成未派发、已读取未入环、共享环待消费、用户态待发和登记待确认逐类计数，暂停时都要有唯一负责方。

若另测重叠 IO，则每进程自有操作表、缓冲区和完成上下文。不得假设公共 socket 能任意关联多个完成端口，也不能跨进程共用同一个 [IOCP](https://learn.microsoft.com/en-us/windows/win32/api/ioapiset/nf-ioapiset-createiocompletionport)。停投后逐项取消并核对终态。[CancelIoEx](https://learn.microsoft.com/en-us/windows/win32/fileio/cancelioex-func) 只发出取消请求。已成功的接收仍按旧代已取工作处理，已成功的发送不重发。未完成计数清零、所有结果已消费前不得释放缓冲、关闭所需句柄或确认 Frozen。该对照方案未通过前，首版保持同步非阻塞路径。

## W3　上游托管与恢复

- 保持 [src/platform/windows.rs:211–239](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/platform/windows.rs#L211) 的本机消息管道模式、双向 PID 核验和非阻塞要求。另开每 Worker 一条注册管道，启动元数据只放端点、身份与队列计划。当前 JSON 最多 256 KiB、TCP 和 UDP 监听合计最多 4096 条、Worker 本地 bootstrap 有 30 秒截止时间。它们都不适合作为会话传输渠道，且不能放宽 Master 的启动期限。
- 经 [src/platform/windows.rs:533–570](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/platform/windows.rs#L533) 的 `duplicate/import` 传送。Worker 为 Master PID 逐个生成记录，Master 导入并核对本地地址、上游、类型和归属后确认。候选或活体重装方向反过来，按目标 PID 重新生成。两端约定 Winsock 创建标志和本机 ABI，记录长度由本机构建决定，按实际长度和管道帧预算分批。正常包无此操作。每次完整恢复约需 N 次导出和 N 次导入，批量降低管道往返次数。导入必须核对端点租约，换代沿用 A 的原租约。隔离从最后引用和发送能力核清后起算，引用状态不明的端点保持占用。
- 按主稿第 6.7 节区分登记 k、attempt 和一次性 transfer_id，先分配接收额度、暂存内存与唯一 transfer ID，再执行 duplicate。写 `WouldBlock` 时保留同一帧。已成功写入后收不到 ACK，先查询接收方的导入状态，已消费记录绝不重放。只有原尝试已终止、未产生 Add 且引用核清（证实未导入或已导入但已关闭并核实）才可从仍持有的原 socket 重新 duplicate，重试用新的 attempt 和 transfer ID。候选方向同样须证明未生效且旧引用核清。已导入但未安装或被撤销的描述符由目标关闭，撤销也需确认。[src/process/upgrade/windows.rs:438–465](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/upgrade/windows.rs#L438) 已有保留未发送记录的先例。
- [微软 SPI 说明](https://learn.microsoft.com/en-us/windows/win32/winsock/shared-sockets-in-the-spi-2) 允许提供程序在记录中存放已复制的句柄。来源死在 duplicate 与消息送达之间时，目标可能拿不到该记录。不能凭未知字段直接关句柄，也不能承诺由 provider 自动回收。对 Master 这种常驻目标必须反复测句柄、端口、内存能否回落。出现不可回收增长时，阻止该 provider 上的托管上线，另行评审可逆的交付方案。

## W4　独立验证顺序

先用最小多进程实验验证并发读取，再用可装配的 Probe 证明接管。当前只有文档与源码证据，W0–W5 均未实测。

| 编号 | 操作和观测 | 通过标准 |
| --- | --- | --- |
| W0 | 验证独占绑定、第二个无关进程绑定冲突、逐 PID 复制、进程退出和误目标，覆盖 IPv4、IPv6 与通配地址 | 只创建一个监听对象。关闭某个副本不影响其他合法描述符。重复或错误导入可定位，无泄漏 |
| W1 | 1、2、4、8 个独立 PID 在相同流量下对照。禁用转交，先单独验证成功 recv。使用外部发压机测单热点和多源多流，按接收完成点逐 PID 计数，分开零长成功与空读。预先固定观测窗口、最低接收份额和饥饿上限，记录各 PID 时间线、空唤醒、空读和 CPU | 多流下 2、4、8 进程组中各目标 PID 持续直接收包，时间窗口有重叠。没有轮值接收权。报告分布偏斜和最长饥饿，单一 PID 长期独占不能通过 |
| W2 | 启用会话和一次转交，制造同键首包竞争、不同 PID 连续收同流、单个慢 Owner、双向满环、最后一包发布前挂起、双向丢通知、过期 epoch 和大报文 | 一个会话、一个上游对象、一个有效 Owner。核对转交次数、包长、校验值和来源。高负载溢出可计量，同一内部投递只处理一次。两个载荷相同的独立数据报都要交付 |
| W3 | 保留公共 socket，固定 8 个归属分片，执行 4→8→2→4。验证[主文档](maia-udp-review.md)中 Datagram 的 A、B 和 Request 的 A、B、C。两者均覆盖 B 的两次复测。注入旧读者慢停、未派发、转交未清、D 不追平和待发阻塞 | 核对全部接收者、转交、登记和提交水位，按是否保留旧 TCP 分组核实 UDP 退役与旧进程回收。记录上游 Gen 1 → Master → Gen 2 各次复制的 transfer ID、目标 PID 和导入结果，确认同一对象继续双向收发 |
| W4 | 分别在 duplicate 后未写、写阻塞、写完未导入、导入未确认、ACK 丢失、候选取消时终止参与者。重复执行，记录句柄数、进程私有字节、端口可用性。 | 活体 Master 无持续增长，已托管可恢复，未托管损失可定位。不可验证的 provider 保留为不支持。 |
| W5 | 与平台单进程基线对照，分 1 万、10 万、30 万、50 万做空闲、活跃和高新建率测试。对比整包槽与分级池、活跃与冷 socket、批量和 WSAEWOULDBLOCK 开销。 | 报告有效容量、CPU、吞吐、尾延迟、句柄、重载和回收。未达到的规模逐项列出限制。 |

**W2 和 W3 必加三组复测。** 第一组让目标进程已阻塞在 WSAPoll，由另一 PID 取走并发布最后一个包，之后完全静默。正常通知、丢通知、额度归还通知丢失分别计时。第二组在 8 个 q 中移除一个 Owner，禁补拉并再次 reload，验证健康流量与剩余 A。第三组让 G1 TCP 无限排空，先仅确认一个端点，再保留第三方借用，最后完整解除并交给 G3。三组都要核对未决项、旧访问、错误执行和归还计数。额外按主稿第 12.4 节复测首次查表前删除及端点隔离。

**W3 增加同槽补拉。** P=8、W=4 时先恢复 q0，再恢复 q4，验证健康方向的环、池以及借出进度不变。另测 P=W=8，设置 7 个 Owner 已就绪而第 8 个挂起，禁止把等待读许可的进程误判为故障。分别让取包者挂在首次分流前、最后一次校验后发布前，核对路由版本与原方向封尾。源和目标同时退出时核实所有第三方借用已解除后可进入下一代。

**R4 交叉用例。** W2 分别冻结 q4 结清和整个 W0，q0 与其他进程分报。在 q4 就绪位常亮时只给 q0 发最后一包。再让一个客户端关闭端口，混入健康流、共享监听 ICMP、上游报错和最后一条唤醒丢失。W3 让 W0 停权后仍服务 TCP，延迟最后一个 DetachAck，分别重装原 PID、禁用恢复后再换代，投递旧访问期的消息。W4 覆盖原位终拒与未决交付，W5 在同一负载复测第 9.4 节的五组 R4 容量。

**W5 的验收记录。** 固定硬件与流量后先登记目标 PPS、饥饿窗口、唤醒与回收延迟、CPU 和内存上限。输出每 PID × Owner × q × 包长矩阵，最长消费间隔、每档峰值、按方向损失、每包有效拷贝、WSAPoll 数组构造和扫描耗时、冷端点最长等待、提交与实际恢复间隔。没有统一负载和阈值时只报告结果，不给出生产支持规模。 压测持续覆盖 12 次实际成功换代，按每次尝试报告完成、撤销、超限、缺员与拒绝。分别安排 G1 的 Response 1 在 G2、G3 以及末个冷端上独立出现。

**环境取证命令**可在目标 Windows 主机只读执行。用 [Get-NetAdapterRss](https://learn.microsoft.com/en-us/powershell/module/netadapter/get-netadapterrss) 保存网卡侧配置，并结合实际流量记录解释偏斜。

```powershell
Get-CimInstance -ClassName Win32_OperatingSystem | Select-Object Caption, Version, BuildNumber, OSArchitecture
Get-CimInstance -ClassName Win32_Processor | Select-Object Name, NumberOfLogicalProcessors
Get-NetAdapter | Select-Object Name, InterfaceDescription, Status, LinkSpeed, DriverVersion
Get-NetAdapterRss -Name "*" | Format-List -Property "*"
netsh interface ipv4 show dynamicport udp
netsh interface ipv6 show dynamicport udp
```

应交付按 OS 构建、provider、网卡、驱动、RSS 与 CPU 拓扑区分的结果矩阵。先过 W0、W1 才能声称真实多进程并发直收，再过 W2–W4 才能按所测粒度认定托管和换代通过。分别列出两种粒度的证据。W5 给出容量上限。失败时保存原 API 错误、进程级轨迹、同负荷基线和未决项。禁止静默降级。
