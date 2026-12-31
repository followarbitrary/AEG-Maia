# Maia 普通 UDP 多 Worker 接收与热重载会话连续性

[接入与运维](../udp-sessions.md) · [实现复审](#实现复审) · [核心时序图](udp-reload-original.png) · [Linux 性能与容量](linux-performance.md) · [Windows 原生验收](windows-udp-feasibility.md#windows-原生测试)

**一次兼容 reload 后，同一客户端的新数据报由新代执行，仍用原上游 Socket A。** 新代即使只收到旧响应，也要能主动处理。提交前旧代保留回滚能力，提交后只向前恢复。停读期间允许暂时没有读者，内核排队、实际丢包和恢复时间分别验收。此保证要求会话仍有效且托管及恢复条件成立。

## 实现复审

同一 Master 的兼容 reload 已在 Linux 多进程中通过[核心时序](udp-reload-original.png)及迟到响应测试。4→8→2 连续换代时，客户端可在发出第一包后一直静默。Gen 3 主动接收 Gen 1 的 Response 1，继续用原 socket 处理新数据报。测试同时核对处理 PID、代际、逻辑 ID、后端、源端点和 Linux socket inode。Request 还验证旧请求的规则决策和待回标记。

Linux 已覆盖单分区重装、登记断管和连续换代。旧读者离开登记表后，仍需发完旧代退出计划才能再次重载。十万会话的容量失败、候选预装和退出期的调度竞争见[分档实验与联合采样](linux-performance.md)。

**Windows 已通过原生功能专项，容量验收仍待完成。** 在共享公共 socket 上验证了 1、2、4、8 个进程直接收包。跨进程唤醒、分区重装和同进程登记通道重连也已通过。持续负载下的调度偏斜、丢包、CPU、尾延迟与共享句柄回收见[原生测试与后续验收](windows-udp-feasibility.md#windows-原生测试)。

下表对照 R4 第 12.6 节的三项 P1 和七项 P2。当前接口与策略限制以[会话说明](../udp-sessions.md#如何选择策略)为准。

| 复审项与设计位置 | R4 要求 | 实现和验证 | 剩余边界 |
| --- | --- | --- | --- |
| **P1-A · 活进程撤权**<br>第 8.3 节 | 停权、解除引用、核清账目各有证明。原 PID 可重装 UDP，或只保留 TCP，下一代可接手 | [局部恢复](../udp-sessions.md#故障恢复)支持原 PID 单个 q 重装。Linux 对同一 PID 的兄弟分区检查目标 q 和健康 q 的独立业务、迟到响应、原 inode 和下一次 reload。读者级撤权仍由独立控制通道发一次停止，超时后保留隔离。检查同一 TCP 连接、同 PID 整体恢复和停用期间到期回收 | 局部恢复一次只处理一个 q。拆除本地引用后无法核清的异常升级为整读者隔离，未获停止证明不重新授权 |
| **P1-B · 登记终态**<br>第 6.7 节 | 同一登记可多次尝试，至多一次 Add。待回请求必须有可恢复的 A 才能交接 | [登记账本](../../src/process/udp/journal.rs)绑定访问期、通道版本、连续操作号、尝试和原截止。Linux 实际断管，原 A 在新通道核销，业务包未重复发送。[真实通道和凭证测试](../../src/process/udp/journal.rs)已在 Linux 完成，Windows 仅交叉编译。覆盖确认丢失、连续两次断管、跨批次、过期后拒绝复活、等待换管期间退出并抢救已到凭证、遗漏登记计损 | 每访问期只允许一条活动的有序通道。依赖原进程保有未登记的 A，不能在最后一个内核引用已经消失后重建它 |
| **P1-C · 端点冲突**<br>第 5.2 节 | 启动、候选计划和绑定前统一检查全部 UDP 用途，包含隔离中的端点 | 统一校验普通 UDP、QUIC、通配监听、映射地址、受管源池。Windows 独占绑定，唤醒地址避开上游源池，首个源 IP 不可用时可在同族继续探测 | 同 Master 的托管监听和源池保持不变。外部抢占只能在实际绑定时发现 |
| **P2-A · 临界超时**<br>第 8.2 节 | 从命令真正送出计角色时间，整体超限仅判服务状态，不连带撤权 | 授权、首读、首轮覆盖分开计时。持包或接收退避期间未探测的监听不能确认覆盖。只有重新进入 Serving 才计一次成功换管。单分区重装单独计时，等待过长且尚未移除任何引用时可取消 | 正常整代授权继续使用等差集合压缩。状态按监听汇总，目标分区与修复尝试按有序消息核对 |
| **P2-B · 同进程多分片**<br>第 6.4 节、第 9.4 节 | 逐来源、逐 q 独立投递和结清，按源共享载荷，跨进程合并唤醒 | Windows 直接收包，每个逻辑分区有独立版本。关门时回收旧方向的待发布包与借块，保留健康方向。覆盖旧票据撞号、生产者退出、并发换权、正反向唤醒和丢通知补查。局部拆装按固定上界分段检查，避免慢 q 每轮扫描全部异步操作 | 38 项共享转交测试在 macOS 和 Linux 通过。Windows 原生唤醒延迟、负载偏斜及饥饿时间未测 |
| **P2-C · 尾包额度**<br>第 5.3 节 | 逐池核实可用租约，设防有上限。保不住尾包就撤销并恢复补给 | [逐池预发](../udp-sessions.md#逐池预发租约)按真实源 IP 和分区锁定待用端点，旧端另占会话槽。Windows 分两轮采样，另加配置突发量。候选必须先确认，再复核并启用。覆盖 64/65、跨池缺额、过期授权、持包取消、同族多池轮转。两个源 IP 各 32 端口、48 会话的复现中，旧分配法耗尽首池，新分配后两池各余 8 个预留端点 | 保证的是 Maia 内部独占。采样可能保守重复计算，超出配置预算或外部抢占仍会拒绝或撤销。持包上限为每监听一包 |
| **P2-D · 普通暂停**<br>第 7.5 节 | 只关本地新读入口，回滚沿用原许可、原序号和原队列 | 回滚须等匹配尝试的 Reading、Covered 和 Resumed。已发送的包不重放。新代可先服务，旧引用未解除时再次 reload 明确返回忙。Linux 实测回滚、恢复、下一轮和连续 12 轮 | `rolled_back` 表示候选撤销，实际复读以服务阶段为准 |
| **P2-E · Windows 网络错误**<br>第 6.8 节与 Windows 专项 | 分开公共监听、上游与唤醒错误，禁止按报错 PID 误关会话 | 接收失败区分空读、截断、ICMP 和句柄错误。短时退避保留健康服务和控制通道。监听与唤醒各有诊断计数，通配监听保留本地目的地和作用域 | 原生错误混流、截断、多网卡和异常 CPU 曲线待测 |
| **P2-F · 异步完成**<br>第 4.6 节 | 精确匹配请求和操作，独立请求写入导致的版本冲突重读合并 | [Request](../udp-sessions.md#请求与异步完成) 提供异步令牌、版本冲突校验、完成合并、撤销与实际发送结果。10 项专项覆盖乱序完成、重复和陈旧操作、真实过期、额度和撤权。进程测试用异步请求与跨代分片 | 业务模块负责请求边界和依赖版本。未核实的外部操作阻止正常交接，异常卸载不重放 |
| **P2-G · fork 引用**<br>第 9.7 节 | 按实际继承范围批量证明筛选，最后引用解除后才进入隔离 | fork 后筛除无关上游引用，按实际继承量预留索引。登记高水位允许新记录独立释放。取消与旧引用分离，延迟确认期间继续占用。测试同 inode、原 PID 与新 PID、停用、停止和挂起 | 仍有 FD 表复制和筛选成本，尚未穷举用户态或内核资源耗尽及所有复用交错 |

### 资源和数据路径修复

- **会话资源。** 原固定 128 次探测在仍有空槽时可能拒绝新流。现在用共享位图跳过占满区域，带版本的空闲标记防止旧预占重新生效。异常回收先查待登记位图，再核对访问身份。失败创建可能留下提示位，最坏仍会检查密集槽头。查找、绑定和排队都有上限。
- **数据路径。** 排队过期的数据报、上游响应和重试包不再复活已超时会话。发送按会话和方向保持待发顺序。轮转监听与同一监听的队列，避免极小登记额度被固定首项独占。子 epoll 达到配额时继续调度。
- **托管通道。** 单帧最多 16 项，Linux 成组传 FD，Windows 回压时保留同一目标 PID 的原始凭证。单次扫描为 Windows 整个候选代分配快照，增删按目标读者寻址。Master 复用成员列表。拆分批次后仍有本地消息时主动续跑。
- **内存。** 此前 Linux ARM64 的 Worker 会话记录值体降至 152 B。新版本共用紧凑地址，Worker 会话键值最多 64 B，Master 登记键值最多 96 B。IPv6 和混合地址另有一个堆分配块。Windows 转交算法每个借出描述符的私有记录从 24 B 降到 4 B，默认每读者 7 × 160 项节省 22400 B。上述为结构体开销，不含索引容量、分配器、共享映射和内核资源。默认 Datagram 会话区为位图增加了 3528 B。

## R4 设计基线

> 以下保留评审时的设计、取舍和原始验收标准。源码链接固定在评审基线 `f571a1a06cca9c266790e6ce359d608313ef483e`。下文的“当前实现”和待测项均指该基线，后续进展见[实现复审](#实现复审)。

**本版的取舍。** 不增加业务线程或常驻转发进程。对 Windows，进程级通知仍可合并，进度隔离缩小到 q。对连续换代，允许旧 TCP 长期存在，UDP 访问期、托管引用和内存复用单独证明。对容量，先按真实负载求各项下界，再决定能否启用该档位。

## 交接粒度　新 Worker 从哪里接手

**普通 UDP 四层代理默认按 Datagram 交接。** Core 能识别单个数据报和所属会话，无法从任意 UDP 载荷判断应用请求的起止。一次请求可以跨多个数据报，一个数据报也可能包含多个请求。

| 交接粒度 | 新 Worker 接手的单位 | 原有会话的行为 | 适用场景 |
| --- | --- | --- | --- |
| **Datagram** | 下一个数据报 | 上下行均由新代接手。保留会话映射与 Socket A，逐包转发 | 普通 UDP 四层代理，默认 |
| **Request** | 下一个完整的应用层请求 | 新请求用新规则。已接纳请求保留原决策，新代用迁移的关联信息匹配迟到响应 | 能识别请求边界的业务模块，显式启用 |
| **Session** | 下一个新会话 | 既有会话继续由旧代处理，直到结束、超时或按排空策略终止 | 传统排空模式 |

Datagram 和 Request 都能让同一客户端继续使用原上游 Socket A，同时让旧 Worker 退出。Session 粒度下，同一会话的下一包仍归旧代，持续心跳可能延长旧代存活时间。本稿将它列为传统模式对照，不作为本次已有会话接管的实现或自动回退方案。

## 核心验收　同一 UDP 会话跨代收发

**原图中的 Request 和 Response 在四层测试中只是收发两端的报文标签。** 先用透明代理跑 A、B，再用能识别请求的独立 Probe 验证 B 的请求关联和 C 的乱序完成。两种粒度都要证明上游 socket 未重建、旧代不再承担业务。

各场景独立运行。每例固定客户端 socket 和监听目的地址，使用同一 Master 下的兼容 `reload`。开始交接前，确认会话已进入 `Active`，Master 已核验并持有上游 Socket A 的引用。文中“Socket A”指同一个内核对象，“后端 A”指它连接的服务端。全程保持会话未过期。图中的“交接”包含旧代 `Frozen`、Master 提交归属、新代核对决议与 OwnerGrant、再按接收许可复读。A、B 主图等目标分片和接收组报告 `Serving` 后再发送下一包。C 持续发流，按请求接纳记录判定配置版本。二进制 `upgrade` 的边界见第 10 节。

### A　原图验收 · 同一客户端的后续请求交给 Gen 2

![场景 A 原图。Gen 1 完成第 1 轮，Gen 2 接手第 2 轮，旧进程退出后 Gen 2 继续使用 Socket A 发送 Request 3。](udp-reload-original.png)

1. **交接前**，Gen 1 收到 Request 1，经 A 发给上游，再把 Response 1 回给客户端。客户端验收成功后触发 reload。
2. **交接后，旧进程仍在**，客户端用原 socket 发 Request 2。Gen 2 的接收进程直接从原监听 socket 收包，由同代会话负责人经 A 发出，直接从 A 读回 Response 2，再从原监听地址回复。Gen 1 对这条会话没有任何业务收发或回调。
3. **确认旧进程退出后**，客户端才发 Request 3。Gen 2 继续经 A 发给上游。原图画到这里，验收再要求 Gen 2 将 Response 3 送回原客户端，验证双向通信仍然有效。

为复现图中的退出顺序，测试在 reload 前先建立一条由目标 Gen 1 处理的独立 TCP 连接，利用它让旧进程暂留在排空阶段。客户端收到 Response 2 后关闭这条 TCP 连接，由 Master 确认旧进程已被操作系统回收。该等待有硬超时。生产中 Gen 1 可以在交接后更早退出，UDP 会话不阻塞退出。

### B　跨代回包 · Gen 1 发出 Request 1，Gen 2 接收 Response 1

**客户端发出 Request 1 后，在收到 Response 1 前保持静默。** 先验证 Gen 2 无需等到 Request 2 就能从 Socket A 读出迟到的数据报，再单独验证请求级模块能恢复它与 Request 1 的关联。

```mermaid
sequenceDiagram
    participant C as Client
    participant G1 as Worker Gen 1
    participant G2 as Worker Gen 2
    participant U as Upstream
    C->>G1: Request 1
    G1->>U: Request 1 · Socket A
    Note over U: 暂扣 Response 1
    Note over G1,G2: Gen 1 冻结，移交读写权
    Note over G1,G2: Gen 2 接管并报 Serving
    U-->>G2: Response 1 · Socket A
    G2-->>C: Response 1
    C->>G2: Request 2
    G2->>U: Request 2 · Socket A
    U-->>G2: Response 2 · Socket A
    G2-->>C: Response 2
    Note over G1: 旧进程退出
    C->>G2: Request 3
    G2->>U: Request 3 · Socket A
    U-->>G2: Response 3 · Socket A
    G2-->>C: Response 3
```

1. **上游暂扣响应。** 上游记录 Request 1 的序号和来源，通知测试控制端已收到请求。控制端确认托管已完成后触发 reload。上游继续等待放行，客户端和代理均不得重发 Request 1。交接若等待 Response 1 才能完成，判失败。
2. **Datagram 基线。** 控制端等目标分片和接收组报告 `Serving`，才让上游向原地址发送一次 Response 1。Gen 2 从 A 收到这个独立的上游数据报，按当前数据报规则经原监听地址原样回给客户端。测试端核对载荷与来源，之后才发送 Request 2。后续按 A 的第 2、3 步执行。代理无需知道回包对应哪个请求。
3. **Request 扩展。** 用相同时序另跑一次。客户端为 Request 1 生成独立随机标记。测试模块保存标记与上游键的映射，把会话实例号和上游序号组成的键发给上游。Response 1 不含客户端标记。Gen 2 必须从已发布的会话扩展恢复标记并随响应返回。仅靠上游回显或在 Gen 2 新建同键会话无法通过。该格式仅用于 Probe，Core 不解析业务报文。

两种粒度各做以下两次复测。用事件确认先后，每一步设置超时并记录失败位置。

| Response 1 的放行时机 | 必须观察到的结果 |
| --- | --- |
| 旧代已 `Frozen`，新代尚未获权 | 测试暂缓提交，向 A 发送 Response 1，使用不消费报文的测试观测确认原本为空的 A 已可读，再放行提交。暂停期间双方均未读取，授权后 Gen 2 主动取出积压响应。在客户端收到 Response 1 前，不再发送其他业务报文唤醒 Gen 2。 |
| 旧进程已退出 | 取消测试用的 TCP 等待。确认 Gen 2 已 `Serving` 且 Gen 1 已被回收，再放行 Response 1。即使旧进程已不存在，Gen 2 仍须回包。仅 Request 模式额外核对原请求标记。 |

### C　并发乱序 · 同一会话先完成 V2 新请求，再完成 V1 旧请求

**C 专门验证 支持并发关联的 Request 模块。** 让新请求先完成，再放行旧响应，确认同一会话中的多个请求可以独立匹配。图中 V1、V2 标记是请求接纳时的规则版本，持续心跳和新客户端的流量另行记录。

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Gen 1 · V1
    participant N as Gen 2 · V2
    participant A as Backend A
    C->>O: Request 1
    O->>A: Request 1 · Socket A
    Note over A: 暂扣 Response 1
    Note over O,N: 发布关联，提交并接管
    C->>N: Request 2
    N->>A: Request 2 · Socket A
    A-->>N: Response 2
    N-->>C: Response 2 · V2
    Note over C,A: 先验收 Response 2，再放行 Response 1
    A-->>N: Response 1 · Socket A
    N-->>C: Response 1 · V1
    Note over O,N: 核实旧进程已退出
    C->>N: Request 3
    N->>A: Request 3 · Socket A
    A-->>N: Response 3
    N-->>C: Response 3 · V2
```

1. **固定原流。** 客户端持续发送有独立序号的心跳。控制发包速率，保证正常测试的在途数量不超过 Probe 预留槽数，另测满表。Gen 1 按 V1 接纳 Request 1，上游 A 确认只收到一次并扣住响应。Probe 记录该请求的客户端标记、上游键和 V1 决策。快照后由其他客户端新增一批会话并关闭另一批，核对增量。
2. **改变可观测行为。** V2 将 Probe 在新请求接纳时写入的测试决策码从 1 改成 2，新会话优先选择 B，A 仍可用。确认提交及目标分片、接收组 `Serving` 后，原流发 Request 2。Gen 2 的业务回调必须实际计算出 2，沿用 A。此时另一个新客户端建立的新会话必须走 B。
3. **强制响应逆序。** 客户端收到带正确标记和决策码 2 的 Response 2 后，控制端才放行 Response 1。Gen 2 直接从 A 收回，返回请求 1 自己的标记和决策码 1，不能重新鉴权、计费或执行 Request 1。少一个请求、映射被覆盖或让 Gen 1 代办均失败。测试标记仅由 Probe 使用，透明代理不改生产载荷。
4. **持续流量与退出。** 不设置 A 场景的 TCP 等待。分别用旧配置 `drain_timeout_ms = 5000` 和 `0`。前者持续发流超过 5 秒，后者使用独立的测试观测期限。两次都要求 Gen 1 主动退出并被回收，记录退出原因，强杀不算通过。回收后再经 A 完成第 3 轮。旧代可在迟到回包之前退出。
5. **独立故障对照。** 候选导入失败时要求未提交，后续请求仍由 Gen 1 使用 V1。另一次丢失提交后的确认，重发同一决议或查询状态，下一请求只能由有效的 Gen 2 使用 V2。用外部收发、接纳序号和提交记录核对，禁止按命令返回值或固定休眠判断。

### 三个场景的通过条件

| 检查项 | 验收证据 |
| --- | --- |
| 实际收发者 | 记录每个数据报的内核接收、模块回调、上游发、上游收、监听发的 PID、代际、物理队列、归属分片、incarnation 和 epoch。Request 模式另记请求接纳事件。A 的第 1 轮全由 Gen 1 处理。B、C 的第 1 轮由 Gen 1 接纳并发往上游，Gen 2 收回并回复。三例第 2、3 轮全由 Gen 2 处理。Windows 允许同代接收者将整包交给同代 Owner 一次，记录两端身份。禁止跨代或经 Master 转发。 |
| Datagram 断言 | A、B 及 B 的两次复测按单个数据报核验。Gen 1 使用 V1，提交后由 Gen 2 按 V2 处理下一包，包括来自 A 的迟到回包。由实际执行的规则分支分别累加 V1、V2 上下行统计桶，核对载荷逐字节一致，不要求提供请求 ID、重排、去重或 V1 决策记录。 |
| Request 断言 | 复现 A、B 及 B 的两次复测，并由支持并发关联的 Probe 执行 C。串行能力另测迟到响应隔离。按模块接纳记录核对决策。Gen 2 在同一 Socket A 上用 V2 接纳新请求，同时可用 V1 已保存的关联和决策完成旧请求。 |
| 同一会话、同一 Socket A | 完整会话键、`session_id`、`socket_id`、目标上游和上游看到的源 IP、端口全程不变。只建一次会话和一个上游 socket，换代期间没有重新 bind、connect、shutdown 或注销 A。追踪 Gen 1 → Master → Gen 2 的引用传递，Linux 辅以存活期内的 socket inode，Windows 核对定向复制与导入记录。只看端口或句柄数值不足以判定。 |
| 交接与退出 | 旧代冻结后不再执行该会话，新代获权前不读写。两者业务执行区间不重叠。保留 `Frozen`、提交、`Serving`、旧进程回收和实际收发记录，核对相应场景顺序。旧代关闭自身引用不影响 A。 |
| 客户端与上游 | 在无拥塞、无网络复制的受控回环中，上游对每个测试序号只收到一次请求，客户端从原服务地址各收一份对应响应。另按流号和序号核对心跳及新会话。缺失、重放、错投、超时或证据不足均不能通过。此断言只用于测试，UDP 网络本身没有可靠交付保证。 |

## 01　建议与约束

**Master** 持有监听及已登记上游 socket 的引用，负责发布代际和分片归属。**Receiver** 是直接从监听 socket 收取数据报的 Worker。**Owner** 是当前分片唯一的会话执行者，负责接纳、业务回调、上游双向 IO、对客户端回复及回收。两种职责可在同一进程。共享区保存可恢复的会话事实和版本，Worker 私有对象随进程重建。

| 路径 | 正常运行 | reload 成本与边界 | 评审建议 |
| --- | --- | --- | --- |
| 固定监听、Master 托管、候选预装 | Worker 直收。Windows 非 Owner 收到的整包仅在同代异步转交一次。创建和关闭时批量登记 | Linux 继承 FD、重建私有就绪索引。Windows 定向复制。两端核对最终进度 | 主方案。先验证 Windows 并发读取和 Linux 容量 |
| 每次统一经 IPC 投递存量 FD | 同上 | Linux fork 后无论如何已复制 FD 表，再关闭并全量传一次，增加 Master 峰值压力 | 只作成本对照。显式传输用于 fork 后增量和 Windows |
| 跨代保留队列专用 epoll | 可能少做注册 | 需要解决原注册 FD 身份、遗留事件、共享就绪队列与崩溃恢复，Windows 不适用 | 暂缓，先测量实际瓶颈 |

本次设计有五条可以直接验收的约束。

1. 两个平台都要多个独立 Worker 进程在同一时间段持续直接收包。Linux 每个物理队列唯一读者。Windows 方案三保留一个独占绑定的监听 socket，多个同代读者并发接收。单读者、轮换接收锁、进程内多线程和仅有转交计数均不能通过。
2. 一个会话只允许一个有效 Owner。接收者没有会话执行权时只能投递完整数据报，不能调用业务或操作上游。暂停期间可以暂时没有执行者。Master 不收发业务载荷。
3. 正常转发不等待 Master。已托管的会话在兼容重载时不重新选上游，不重新 bind/connect。未托管窗口、异常丢包和失败原因明确可见。
4. **最后一次可回滚检查在旧代 `Quit` 和 `active.replace` 之前。** 过提交点只向前恢复。候选准备与大部分 O(N) 工作在旧代服务时完成，暂停段只处理有界尾部工作。
5. 无状态模块仍可单队列运行，或单独选择多队列。未启用会话时不分配会话区、注册管道、增量日志和上游事件表。不增加守护进程、业务线程、外部存储或必需 eBPF。

## 02　当前实现与问题根源

下表按基线源码列出已实现的行为，以及新协议要接入的位置。后文新增的数据结构、消息和状态机均属待审设计。

| 核查点 | 当前代码的事实及其影响 |
| --- | --- |
| 模块声明 | [src/module.rs:215–252](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/module.rs#L215) 和 [src/module.rs:497–526](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/module.rs#L497) 用 `Option<QuicReceiveQueues>` 区分用途，普通 UDP 是 `None`。[src/module.rs:528–579](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/module.rs#L528) 已拒绝模块内重名、同族地址冲突及通配重叠。TCP 与 UDP 的地址空间分开。 |
| 组创建与分配 | [src/process/master.rs:214–251](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L214) 已按地址保存 `Vec<UdpSocket>`，[src/process/master.rs:352–450](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L352) 普通监听只交给 `slots[index % W]` 的 0 号队列，发现宽度大于 1 会拒绝。QUIC 扩容超出组宽可多人共读。[src/process/master.rs:948–960](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L948) Linux 对两种监听都调用 `bind_quic_group`。限制首先来自策略和所有权。 |
| 平台绑定 | [src/net/packet_info.rs:11–86](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/packet_info.rs#L11) 先独占 bind 首成员，宽度大于 1 再给它开 `SO_REUSEPORT`，后续成员在 bind 前开启。Windows [src/net/packet_info_windows.rs:26–59](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/packet_info_windows.rs#L26) 走独占单 socket。Linux 这项首成员顺序要保留防误加入的意图并在目标内核回归，[socket(7)](https://man7.org/linux/man-pages/man7/socket.7.html) 对可移植用法要求各成员 bind 前设选项。 |
| 交接与 QUIC 耦合 | [src/process/master.rs:1050–1146](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1050) 以组宽、模块、地址生成 CID 路由计划。[src/net/quic/relay.rs:765–780](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/quic/relay.rs#L765) 按监听数组顺序安装 relay，[src/net/quic/relay.rs:885–919](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/quic/relay.rs#L885) 依据 QUIC 排空状态释放。不能仅去掉普通监听的宽度拒绝，否则普通队列也走入这些分支。 |
| Worker 接口 | [src/net/datagram.rs:306–356](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/datagram.rs#L306) 已有 `udp_listeners` 迭代器，单数接口只返回第一项。[src/net/datagram.rs:85–137](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/datagram.rs#L85) 和 [src/net/datagram.rs:266–302](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/datagram.rs#L266) 的互斥锁使撤读与接收调用串行，撤读后仍可发包。[src/net/datagram.rs:358–434](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/datagram.rs#L358) 的部分释放对未使用 relay 的普通句柄也会停读，不能直接用它暂停单个有状态队列。 |
| 进程生命周期 | [src/process/worker.rs:304–366](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/worker.rs#L304) 先注册未启用监听，再按序 start 和 Ready。[src/process/worker.rs:452–549](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/worker.rs#L452) 激活 TCP 与 UDP 授权分离，`UdpRelease` 回显本地索引，Quit 进入反序 quiesce。[src/process/worker.rs:658–711](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/worker.rs#L658) 在 drain 中仍派发网络、定时器与 tick，退出还受各模块 `is_drained` 约束。 |
| 提交顺序 | [src/process/master.rs:1811–1906](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1811) 等全员 Activated，换 active、写成功状态后才 retire 旧代。[src/process/master.rs:1915–2049](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1915) 和 [src/process/master.rs:1535–1553](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1535) 通过 `UdpOwnership(false)` 或 `UdpRelease`、Quiesced 和退出信息排除冲突，部分 `UdpGrant`、全部 `UdpOwnership(true)`。`udp_granted` 表示已安排授权，未证明 Worker 完成业务恢复。 |
| 资源继承 | [src/process/master.rs:1190–1326](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1190) Linux 单线程 fork，预先克隆分配的监听，子进程关无关 FD，应用策略后运行并 `_exit`。[src/process/windows.rs:484–569](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/windows.rs#L484) 重启程序，用本地管道投递快照和目标进程专用记录。仅有监听副本不能保留模块自行创建的上游 socket。 |
| 出站与事件 | [src/net/connector.rs:283–327](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/connector.rs#L283) 提供流式连接。[src/net/reactor.rs:410–498](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/reactor.rs#L410) 已有 `quic-client` 特性内的私有 `DatagramWatch`，立即启用读兴趣。[src/net/reactor.rs:640–668](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/reactor.rs#L640) 后端用 EPOLLET。普通 listener 的 [src/platform/linux.rs:399–430](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/platform/linux.rs#L399) 则为水平触发。没有通用的已连接 UDP 会话托管接口。 |
| 内存与时间 | [src/lib.rs:95–120](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/lib.rs#L95)、[src/process/master.rs:841–850](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L841)、[src/memory/shared/zone.rs:168–178](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/memory/shared/zone.rs#L168) 固定同一 Master 的预算、有序布局与头。[src/timer.rs:456–471](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/timer.rs#L456) 定时器是进程私有。共享内存不延长 socket 生命周期，保留 socket 也无法重建模块私有状态。 |

目前 `modules/echo` 和 `modules/http` 中没有普通 UDP Proxy。HTTP 的 UDP 声明服务于 HTTP/3。[tests/udp_upgrade.rs:30–82](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/tests/udp_upgrade.rs#L30) 是真实进程的普通 UDP 回显 Probe，[tools/http-load/upgrade/udp_stress.rs:1–60](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/tools/http-load/upgrade/udp_stress.rs#L1) 是升级压测回显目标，均没有本次要求的上游托管。现有 QUIC 的旧流转交保留密钥和连接在旧进程，直接用于长寿命普通 UDP 会继续占住旧代。

单数接口的调用还包括 [QUIC 测试](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/quic/wire_tests.rs#L677) 和数据报模块内测试。以上回显入口保持原兼容测试，新增的多队列 Probe 必须消费所有分配项。普通 UDP 声明从 `udp_receive_plan` 进入 [Master 分配循环](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L361)，再到按平台创建、复制及 Worker 激活。Windows 新路径不得套用 [QUIC 共享队列的读者选举](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/quic/relay.rs#L596)。

## 03　总体架构与职责

下图展示 Linux 的队列分配和两平台共用的上游托管。Windows 公共监听与同代转交见附录 W2。

```mermaid
flowchart TB
    C["客户端 · 同一服务地址"] --> K["内核按流选择固定组成员"]
    K --> Q0["监听 q0"]
    K --> Q1["监听 q1 … q7"]
    Q0 <--> A["Worker A · 活动队列<br/>模块回调与非阻塞 IO"]
    Q1 <--> B["其他 Worker<br/>各自独占队列"]
    A <--> U0["已连接 UDP socket A"]
    B <--> U1["已连接 UDP socket B"]
    U0 <--> U["已选上游"]
    U1 <--> U
    M["Master · 进程监督<br/>监听组与上游托管"]
    M -. 持有引用 .-> Q0
    M -. 持有引用 .-> Q1
    M <-. 批量增删与确认 .-> A
    M <-. 批量增删与确认 .-> B
    M -. 快照及增量 .-> N["候选 Worker · 私有就绪表<br/>未授权不收发"]
    A --- S["共享 Zone<br/>会话与队列归属"]
    B --- S
    N --- S
    M -. 发布归属 .-> S
```

实线箭头表示业务数据，虚线表示控制或引用，短实线表示共享内存访问。上游 socket 由 Worker 创建，Master 手中是同一内核资源的另一个引用。

### 3.1　模块边界

- 保留 `Module::udp_listeners`、`is_quic_listener` 和 `quic_receive_queues`。拟新增带默认实现的按监听策略声明 `udp_policy(config, name)`。内部明确区分 `PlainSingle`、`PlainGroup(Q)`、`Managed(receive_mode, profile)` 和 `Quic(policy)`，冲突声明在 check 被拒绝。前两类沿用普通句柄，组模式必须完整消费迭代器。只有 Quic 安装 CID 路由、QUIC 读者选举和 QUIC 活动统计。普通监听的接收模式按平台校验。Windows 公共监听只按接收组发读权，另按分片发执行权。
- 将 Linux 创建器抽为通用 `bind_udp_group`。公开 `ListenerSpec` 不增加必填字段。内部计划显式携带用途、稳定 listener ID、物理 queue ID、接收组及其版本、归属分片 ID、该 Worker 本地索引和归属版本。控制列表与 QUIC 的索引空间保持一一对应，采用可选计划或显式索引映射，禁止过滤后盲目 zip。Windows 同步更新快照长度与 relay 校验。保留 legacy 单队列升级兼容所需的通道元数据。
- Managed 监听专由 Core 驱动，不出现在可任意 clone 的旧收发接口里。通过拟新增的 Worker 局部会话接口提供 `on_open`、`on_client_datagram`、`on_upstream_datagram`、`on_restore`、`on_detach` 与 `on_close` 等能力。模块决定目的上游、绑定策略、协议动作和可恢复的定长扩展。Core 在 Worker 内完成非阻塞创建、事件注册、时限、托管、授权和实际 IO。模块只能返回受限的收发或关闭指令，不能取得裸 FD。
- 每个 Managed 监听独立声明交接粒度。默认 Datagram 只需要收发完整数据报及会话映射。Request 需要模块明确提供边界识别、在途状态导出与恢复、上游响应匹配以及到期清理能力。Core 负责校验能力与状态版本、同步发布和恢复顺序，业务字段由模块解释。接收模式、Worker 数量和是否托管 socket 均不能推导出请求边界。
- 模块生命周期与队列交接分开。`start` 挂接能力，`tick` 只能消费当前授权的事件，`quiesce` 仍为模块级停止接纳，`stop` 释放私有资源。[worker.rs:178–195](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/worker.rs#L178) 每轮只收有限控制帧，不能假设撤权与 Quit 一定同轮到达。
- 提交前调用拟议的纯校验接口 `validate_restore`，验证状态并预留必要资源。获权后 `on_restore` 只能据已验证的版本和预留空间建立可丢弃的私有状态，不能首次发现缺失的规则或再次申请可能失败的必要资源，不发包、不重新选择上游、不重复计费。`on_detach` 释放本地资源，不触发逻辑关闭。会话删除才执行 `on_close`，不能依赖进程崩溃时回调必达。需要迁移的业务事实必须进入定长记录或它所引用的受管片段池。依赖不可重建私有对象的模块不能声明可接管。模块异步结果按第 4.6 节区分失效、重复和可合并冲突。
- 保持 Master 单线程和每个 Worker 一个事件循环。控制消息优先，托管、候选恢复、监听、上下行、超时分别限条数与耗时。已有工作未做完时只对可推进工作安排零等待续跑，遇到背压等可写或到期。单条业务错误在 UDP 驱动内部处理，避免从 `module.tick()?` 传播为整个 Worker 退出。

### 3.2　物理队列与归属分片

同一个 Master 为物理监听实例保存不可变 `(module, listener_name, family, bind_addr, scope, purpose, group_instance)`，分配不复用的 `listener_id`。同址重排声明不改变身份。相同地址换模块、改名、切换用途、重建实例不继承旧会话。建议首版对已配置的 Managed 监听集合、组宽、会话布局和用途变更在预检拒绝，要求显式维护窗口。无状态与 QUIC 仍遵守原有增删规则，每次仍须通过第 5.2 节的受管端点检查。上游列表和路由权重可热改，仅影响新会话，旧会话保留原上游直至关闭。

**Linux。** 多队列显式给定 Q，首版建议 1–256。每个 q 恰分配一次，按代内 Worker 顺序 `slots[(base + q) % W]`，base 用于跨监听平衡。Q 大于 W 时轮转多队列，W 大于 Q 时多余进程不读此地址。既有组绝不为候选增删成员。下表以 Q=8、base=0 为例，列名是代内序号，实际槽位由 Master 另行选择。

| Worker 数 | 队列归属 |
| --- | --- |
| 4 | W0 接 0、4，W1 接 1、5，W2 接 2、6，W3 接 3、7 |
| 8 | W0 至 W7 各接同号队列 |
| 2 | W0 接 0、2、4、6，W1 接 1、3、5、7 |
| 4 | 回到初始分配，代次与进程身份均已变化 |

**Windows 方案三。** Master 独占绑定一个公共监听 socket，物理队列固定为 0。按目标 PID 向同一代的全部接收者复制。获准的各进程可同时直接收包。以完整会话键的稳定哈希对固定分片数 P 取模，得到归属分片 q，复用上表分配规则。P=8 时表中的数字代表逻辑归属，物理队列始终只有一个。W 超过 P 时所有指定进程仍可直收，业务并行度至多 P。Windows 的 `SIO_CPU_AFFINITY` 独立组仅保留为对照，不能代替方案三的实测。

**后文记号。** q 表示分配和交接的最小单元，Linux 对应固定物理成员，Windows 对应固定归属分片。下文的“按队列”授权、登记、快照和水位均按 q 计算。会话表为并发访问划分的 S 个锁分片另行计算，与 q 无需一一对应。哈希种子及版本在 Master 生命周期内固定。物理接收权单独由接收组目录描述，不能从 q 推断 Windows 的收包进程。未启用托管的 Windows 无状态模块可显式选择公共监听直收，不需要会话分片转交。

### 3.3　数据路径上的权限检查

| 操作 | 每次执行前必须成立 | 不满足时 |
| --- | --- | --- |
| 从监听接收 | 匹配接收组、进程完整身份、当前代、`rx_epoch`、ReceiverGrant 及读取许可。取包前取得稳定目录样本。Linux 还须是对应队列的唯一读者 | 不调用接收接口，已取出的旧就绪通知失效 |
| 接纳及业务回调 | 校验取包路由样本、q、OwnerGrant、`owner_epoch`、模块版本及会话期限。Datagram 按独立数据报检查。Request 另由模块区分新请求、续片和响应 | Windows 非 Owner 仅可在同代转交一次。过期授权、重复的内部转交或版本不符不得执行 |
| 上游读写与监听回包 | 同时核验会话和 socket 编号、槽代次、本地 token、有效 Owner、业务阶段和截止。待发重试也重查 | 停用陈旧事件，不向新会话投递，不从共享 socket 试读 |
| 到期、关闭或异步完成 | 核验完整身份、会话状态和截止，Request 另核请求键、操作代次与状态。会话 revision 变化按第 4.6 节复核，当前阶段允许此次变更 | 丢弃陈旧操作。旧进程仅可释放自己的引用 |

出现暂停请求后，旧代在事件循环安全点停止获取新数据，只在封尾范围内完成已取出的工作。候选在提交前只能恢复私有索引，不得执行表中业务操作。

## 04　Session Table 与归属

### 4.1　键、编号和共享布局

所有精确查找使用 `(listener_id, client_family, client_ip, client_port, client_scope, local_family, local_dst_ip, local_port, local_scope)`。地址用独立族标志与 16 字节规范编码，端口统一字节序，IPv6 作用域按需带接口索引。IPv4 和映射 IPv6 不自动合并。用途与模块由 listener_id 隔离。**队列、上游、代次不进入查找键**，避免换代、路由更新或同流错投时出现第二条会话。NAT 变更客户端地址或端口视为新会话，普通 UDP 不提供 CID 迁移。

具体绑定可从监听取得本地地址。通配绑定使用 `recv_from_local` 和 `send_from_to` 的思路，实际目的 IP 来自包信息，端口取已绑定端口。[src/net/packet_info.rs:212–239](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/packet_info.rs#L212) 目前只读首条辅助消息并返回 IP，[src/net/packet_info_windows.rs:85–102](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/packet_info_windows.rs#L85) 同样没有向上交付接口索引。新增完整元数据接收，遍历并验证所有辅助消息，收发都保留必要的 IPv6 scope 和 ifindex。目的信息缺失、辅助数据截断、报文截断时整包丢弃并分别计数，不能把 `0.0.0.0` 或 `::` 代入通配键。区分合法空数据报、正好填满及超长截断。大包用可复用的堆缓冲，按字节预算降低批量。

| 存储位置 | 核心字段 | 更新规则 |
| --- | --- | --- |
| 共享 Raw 会话分片 | 完整键、归属分片 `q`、`session_id`、`socket_id`、槽位代次、状态、创建时刻、最后活跃、固定 idle 与派生绝对截止、上游 IP/端口和实际上游本地 IP/端口、建会话时的选路版本、扩展版本/长度/字节、revision | 同一槽的关键状态与扩展成组发布。上游和 idle 在创建时固定。删除有 Tombstone。 |
| 共享归属目录 | 每个 q 保存含 `access_epoch` 的执行身份、`owner_epoch`、`grant_version`、阶段、能否投递和 `last_route_change`。接收组另存 `rx_epoch`、按身份区分的读者清单及读许可版本。每个监听独立的 `route_seq` | Master 唯一写者。以统一提交字公布一致快照。变更 q 归属无需逐会话改写。收包与执行分开授权。 |
| 共享 Atomic 区 | 分配序号、版本发布字、队列控制字及分片计数 | 独立对齐的原子布局，按队列隔开热写字段。会话 ID 可分块预领，删除序号逐次递增。 |
| 共享恢复与复用记录 | 端点租约、删除墓碑与 floor、状态位图、实例索引与终态证明、片段池、转交描述符与块 | 每类按独立上限预留，未启用能力不分配。所有偏移和长度受检，借用结束前不得覆盖。 |
| Master 私有 Registry | 逻辑 ID → 已拥有的 socket、所在队列、共享槽位置与代次、连接元组、登记序号、状态、在途投递引用 | 只追踪资源拓扑与移交，按队列组织可遍历的表和水位。从目录解析当前 owner，不逐条更新 owner。 |
| Worker 私有 | ID → FD 或 SOCKET、局部 token、槽位置、定时节点、待发整包、模块私有状态 | 随进程重建。未获权的副本只能准备。取消事件、删表、关闭按身份与版本校验。 |

ID 以 Master 实例标识为命名空间，Session 与 Socket 各有独立、检查溢出的 64 位递增序号，可按块预留。保留 0 为无效值。进程死后未用编号作废，禁止回绕。`session_id`、`socket_id`、共享槽代次、队列授权版本和本地事件 token 解决不同的复用问题。源端口、PID、RawFd、数组下标均无全局身份语义。共享数据不含地址指针、引用、Rust 容器、私有 FD、TimerId、回调或 Instant。

**进程身份与 UDP 访问期分开。** 在进程的 generation、slot、incarnation 之上，Master 为每个监听的每次安装分配单调 `access_epoch`，从安装开始到解除访问为止。同 PID 重装也必须更换。全文的「身份」「两端」「授权」「名册」和每条控制帧、注册帧、方向描述符、归还、异步操作、计数、定时器、预领批、引用回执均按适用范围包含该值。`recovery_id` 标识恢复尝试，`txn` 标识换代，均不替代访问期。`owner_epoch` 按 q 约束写权，`rx_epoch` 约束接收代，读者另带独立许可版本。恢复同一条 A 时不改变会话 ID、socket ID、端点及其 lease_epoch。

### 4.2　查表、更新和崩溃一致性

1. 复用 [src/module.rs:598–642](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/module.rs#L598) 的 Zone 计划，由 Core 根据 Managed 声明合成保留名称并检查冲突。按稳定身份排序，`ZoneSpec::raw`、`atomic`、`sharded`、`schema` 和 `key_schema` 分别描述数据及兼容性。`bytes` 为每片容量。全装配预算须包含 HTTP 既有区域、头、锁、对齐和索引。无会话声明时计划与当前完全相同。
2. 每监听用 `Region::hash` 在固定 S 个分片中定位，分片内按桶及完整键核对。**不按 Worker 切分容量。** 物理槽均匀分摊，余量按片号分配，逻辑上限之和为 max_sessions。热点片可能先满，单列 `shard_full`，压测按偏斜留余量。按创建者和队列维护可重建的在用记录索引，正常候选从 Registry 中的槽引用恢复，避免每个 Worker 各扫全表。
3. [src/containers/dict.rs:53–67](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/containers/dict.rs#L53) 的 Dict 基于 Slab，适合独立键值操作。[src/memory/zone.rs:244–291](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/memory/zone.rs#L244) 对中断写入保守隔离，两个独立容器没有原子提交。建议会话保存使用 Raw 分片定长槽、可重建的桶链和空闲链。复制扩展前检查长度，所有索引有界，槽偏移使用私有计划和受检算术。避免每个数据包发生 Slab 分配或复制整份 value。
4. 通过 [src/memory/shared/zone.rs:285–348](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/memory/shared/zone.rs#L285) 的 `try_lock` 取一把分片锁。`begin_update` 返回之前的 dirty。结构性变化写入非活动记录副本，完成校验后以独立 Atomic 区的发布字切换有效版本，整理派生索引后 `commit_update`。频繁更新的 last_active 可用独立原子毫秒字，在同一分片锁下按代次访问，取 max。以该值和固定 idle 算得唯一绝对截止，定时器堆中的副本只作提示。复用槽先发布空状态，再初始化时间与新记录，禁止新时间覆盖仍有效的旧记录。一次操作碰一个槽，不承诺跨片事务。
5. 遇到 `owner_died` 或残留 dirty 时先验证已发布副本、槽代次、键唯一性和边界，重建索引及计数，必要时 `make_consistent`，最后清 dirty。恢复再次被中断仍从发布字开始。限定单片大小使修复可控。不可信则 `quarantine` 并隔离受影响资源，禁止按空表重新创建。锁内不发包、不等 IPC、不做日志或业务回调。锁忙则有界重试或延后整包，单流队首阻塞时不越过它发送。
6. 首版不做无校验的会话命中缓存。私有索引只给位置，每次访问核对 key、slot version、两个 ID、有效归属和状态。删除立即撤本地 token，交接后丢弃整批旧缓存。Linux 碰到同键不同 q 的包，先确认原记录，禁止并发新建。首版丢弃错投并报警，记录 `queue_mismatch`，持续错投判定平台不符合分流假设。少量错投也要纳入丢包统计。Windows 收包 PID 与 Owner 不同属于正常情况，按第 06 节交付。

目录可用两组**全原子字段**及一个严格单调的发布版本。Master 填写非活动组后 Release 发布，读者 Acquire 读取前后同版才采用。R4 首版规定目录字段和提交字的读写均使用顺序一致原子，跨进程须验证目标平台支持。读取范围只含本次需要的字段。后续放宽内存序须另证读者跨两次翻页时不会混读。将全部 q、接收者集合和业务版本写入同一份候选目录，最后用唯一提交字发布目录版本和事务决议。读者用前后两次提交字确认快照一致，再核对本地授权。单靠共享标志检查无法阻止正在进行的系统调用，真正的互斥还依赖旧执行者主动停用并回执，或 OS 确认退出。

### 4.3　超时与扩展

以 Linux `CLOCK_MONOTONIC`、Windows QPC 的共同原点记录毫秒，算法可参考 [modules/http/src/clock.rs:55–111](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/modules/http/src/clock.rs#L55)，Core 不依赖 HTTP。有效期为 `last_active + idle_timeout_ms`，加法受检。建议接受的上下行业务数据推进 last_active，重试、候选预装、ACK、换代均不续期。旧会话关闭后，客户端报文通过第 4.5 节校验才可新建，在旧 socket 中积压的响应不得交给新 Session。标准接口没有足够时间戳证明积压包在过期前到达，首版按实际处理时刻判定并记录过期丢弃。

每 Worker 复用 `ctx.timers`，每组一个唤醒配合私有到期桶或带索引的堆，每条会话最多一个节点。候选分批建立下次检查时间，不执行过期动作。旧代活跃更新只会延后到期，所以候选保存的旧时间允许早醒，触发后重读正式记录，续期则重排。授权后按预算处理到期积压，每次 IO 也先查截止，不能靠定时器调度及时性维持语义。扩展 revision 变化在提交前追平并验证，首次使用重读只复核已通过的版本，不允许旧快照回写。需要精确提前截止或不可重放副作用的业务需另行定义契约。

### 4.4　按粒度保存和恢复状态

**Datagram · 保留双向映射。** 当前 Owner 在授权范围内把一个完整数据报交给模块处理。交接前已读出的有限批次由旧代处理完。内核中尚未读出的报文，成功提交后归新代，回滚后归旧代。上下行规则一致。接收进程完成一次系统调用、发送了一条内部通知，都不能代替业务处理记录。

对纯四层代理，上游发送成功即结束本方向的处理。没有通用的“等待一份响应”状态。Socket A 对应的会话记录给出客户端端点和实际监听目的地址。新代从 A 收到零个、一个或多个返回报文时，逐个按有效会话转发，不根据内容或先后顺序猜测请求。无需每请求分配槽、保存 V1 业务决策或修改载荷。

**Request · 保留请求上下文。** 模块定义请求起点、完成边界和关联键。识别到请求起点并成功预留记录后，固定接纳代与配置版本，凑齐完整请求后按该版本执行业务。已经接纳的请求即使跨越交接点，也不能拆成两个新请求。新请求由 Gen 2 按 V2 接纳。若一个报文内含多个请求，模块须逐项分界。

例如，第一个请求的首段在 Gen 1 到达，尾段在 Gen 2 到达。Datagram 下两个报文分别交给当时的执行者。Request 下，若模块已将首段识别并接纳为请求 1，就要一并移交重组进度、必要字节、原期限和 V1 上下文。Gen 2 续接同一请求，完整后只执行一次，下一独立请求才采用 V2。模块若直到重组完整才能确认请求，已保存的片段仍需移交，首次在 Gen 2 接纳时用 V2。一个报文若既含已接纳的 V1 请求尾段又含新请求起点，先按原关联完成前者，再按 V2 接纳后者。解析器及未接纳字节必须跨版本兼容。

**已发未回。** 发送前为每个在途请求保留独立关联项。成功发送后标记待回，并在冻结前发布。至少要能由原会话、上游 socket 和协议关联键找回客户端请求标识、接纳版本、必要决策、截止及完成状态。模块分别声明 `serial`（至多一个在途）或 `correlated`（独立关联、有界并发）。串行也要证明超时或重复的旧响应不能完成下一请求。没有可靠区分方式则拒绝 Request。只保存配置编号不足以恢复已被释放的业务规则。只有能从原始报文证明关联身份的协议才能申请跨端点复用期的响应隔离。

模块无法导出必需状态时，只允许在交接期限内完成有限的既有工作。若仍无法恢复，提交前中止此次切换，旧代继续服务。不得静默丢掉关联、降为 Datagram 或拖到整个会话自然结束。下表只描述 Request 模式下场景 C 的记录变化。

| 时刻 | 有效执行者和版本 | 对关联记录的动作 |
| --- | --- | --- |
| Request 1 接纳 | Gen 1 / V1 | 发送前预留独立记录，成功发送后标记已发，禁止再次发送。旧代在 Frozen 前发布最终状态 |
| 恢复与 Request 2 | Gen 2 / V2 | 第一次上下行处理前，按本地 A 映射核对两个 ID、槽代次、原截止与最新 revision。恢复未完成记录，另为新请求开槽，使用 V2 决策 |
| Response 2 先到 | Gen 2 / V2 | 按会话、socket 与上游键精确匹配，仅完成请求 2 |
| Response 1 晚到 | Gen 2 / V1 已保存决策 | 无需旧进程、旧回调或新客户端报文，恢复请求 1 自身标记并交付。未命中、超期、重复响应不交付，分别计数 |

Request Probe 示例按 `32 + 4 × 56 = 256 B` 预留单份扩展。头部保存格式版本、占用位图和不回绕的下个上游序号。每项含客户端请求号、随机标记、上游序号、接纳代、配置版本、绝对期限各 8 B，另用 8 B 存决策码与状态。上游只返回上游键和业务数据，不能从响应直接获得客户端标记。Probe 将 Master 域内唯一的会话实例号与单会话递增序号组合成上游键并要求完整回显。实例号来自已有会话记录，不重复占用扩展。测试数据内携带的上游键在整个试验中不复用。真实协议的回包若可能跨 socket 复用期到达，模块还需可验证的会话随机标识以抵御跨复用期的迟到响应。透明四层模式没有这张请求表。

**片段另计。** 此 Probe 的 256 B 无剩余重组空间。需要重组的模块必须声明每流片段数、单条字节、总池字节及片段绝对期限。定长记录只保存池内偏移、长度、代次和校验版本。写新内容、发布记录、待旧读者解除引用再回收，禁止跨进程指针。预留失败拒绝新的片段链，不挤占已接纳项。完成、取消、超期或会话结束时按同一代次释放，无法导入既有片段则拒绝提交。

记录依次经历预留、已发待回、已匹配待发送、完成或到期。容量满时保护已有项，拒绝新接纳并计数。到期唤醒按原绝对期限恢复，不能因换代续期。若模块要求请求到期时即执行动作，候选须能预装准确的最早期限并追平变化，否则拒绝启用该能力。当前 Probe 采用按包核验与有界清理。业务关联不用旧 `owner_epoch` 作匹配键，实际回调和 IO 必须校验当前授权。 新接纳项及未识别片段取 `min(模块绝对截止, 接纳或首次缓存时的会话截止)`。后续活跃不延长该项，切换时也不重算。到界先终止过期项，再判断会话回收，超时与迟到分别计数。

**Session · 仅对照传统排空。** 以是否命中仍有效的旧会话区分新旧流。同键旧会话的所有报文和在途响应仍由旧代完成，新建会话才由新代处理。该模式需要单独的旧流路由和排空期限，无法满足原图中 Request 2 已在 Gen 2 执行、旧进程退出后仍使用原 Socket A 的要求。下文的统一提交、旧代停读和退出条件适用于 Datagram 与 Request。

### 4.5　取包前的删除序号与首查保护

**保护两个独立窗口。** 上游 socket 已经绑定会话和资源 ID。客户端在监听收包时可能尚未知 q 或 K。即使会话从未删除，读取与首次查表之间也可能发生同代补拉。以下规则覆盖本地、跨进程、批读和延迟重试。

1. 每监听维护跨代共享的 64 位 `delete_seq`。接收前读稳定目录，验证读许可，采样删除序号 s 与路由序号 `route_sample`，再复核目录提交字，冲突只做有界重试。用顺序一致原子建立初始实现。一次系统调用批量取包可共用批首样本，连续多次独立调用各自重查。合法零长报文同样保留样本。重试或转交绝不重新贴上当前版本。
2. 关闭先禁止命中。在同一键的锁分片内最终移除旧记录时，逐次原子递增序号得到 d，发布 `last_delete[K] = d`，再允许同键重建。创建撤销同样执行。序号不分段预领、不回绕。提交中断留下 dirty 时先隔离，无法恢复精确 d 则锁内取得新的序号抬高本片下界后再开放。
3. 唯一 Owner 首查先在同一分片锁内要求 `s ≥ max(floor[shard,bucket(K)], last_delete[K])`，缺省为 0。精确删除拒绝与保守下界拒绝分别计数。通过后才命中或预占，立即绑定 K、两项 ID 和槽代次。后续只复核原身份，不能改查为新流。
4. 每个锁分片保留固定条数的精确墓碑，另用带固定种子的独立哈希位划分下界桶。任意淘汰、到期或覆盖旧明细之前，先提升**被淘汰键所属桶**的 floor，取原值与该项删除序号的最大值。若中断后无法定位受影响的桶，隔离修复并提升全片所有桶下界。不同桶不会因普通淘汰被连带拒绝。相同桶的保守拒绝仍可能出现，单列并在保护期阻止正常提交，绝不靠等待超时降低下界。

**路由版本的线性化点。** 对 q 关闭投递、换执行者、再次开放或替换整个 q 的投递目标时，在非活动目录生成严格递增的 route_seq，把受影响 q 的 last_route_change 设为该值，与新目录一起发布。不同 q 不共用一个失效标记。仅更换来源 r 的方向时，同一提交字只更新该来源的访问期、读许可与相关方向版本，先封存旧方向。未撤权读者对未改变的 q 继续有效。计数将回绕时拒绝发布。

- 接收后算 q，在首次分流、转交发布前和目标首次接纳前，均读取稳定目录。必须满足 `route_sample ≥ q.last_route_change`、路由开放、原读取授权有效且选定目标的 incarnation、access_epoch、owner_epoch 和通道版本仍匹配。本地直达也执行。已绑定的上游事件继续按原 token 与 Owner 授权核验。
- 若收包时 q 已禁用，处理前 q 又恢复，旧样本必低于新开放版本。按原缺员窗口或 `stale_route` 拒绝，不补发给新 Owner。无法证明属于已公布缺员窗口的损失按非预期处理。最终复核与实际发布之间仍可能被挂起，因此先关路由并等旧生产端封尾或退出，再退役旧区。刚发布的旧包由旧方向核销，不移入新环。

这条规则只隔离取样后经历本机删除的报文。取样前已积压在内核的旧包、客户端端口易主、NAT 映射变化或网络迟到无法从透明载荷中辨别。上游源端点复用另按第 5.1 节处理。 采样点到系统调用之间跨越变更时也可能保守拒绝，必须记录这一代价。

### 4.6　并发请求的异步操作

**字段分工。** 模块若声明异步并发，须额外预留每项操作的身份、预期状态、原截止、提交结果和所需版本，独立核算扩展空间。操作键包含完整会话实例、协议请求键、请求槽代次和单调操作序号。另带发起时的访问期、执行授权、请求版本和依赖字段版本。会话 revision 用于检测冲突，不单独判定某个请求已经失效。第 4.4 节的 256 B Probe 不包含额外异步槽。无空间或不具备下列能力时拒绝启用该模块的异步迁移。

1. 回调到达先验证当前 IO 权、实例、请求及操作、原期限和预期阶段。真实过期、已取消、重复完成、旧执行者回调各自记录并停止。不能把旧进程回调直接投到新代。
2. 例中 R1 在会话版本 10 发起，R2 先完成并写到 11。若 R1 的前置条件未变，在短锁内重读最新记录，只合并 R1 的改变，保留 R2，发布新 revision 纳入脏批。若锁外计算后又冲突，有界重试纯计算或延后。依赖真的改变则按模块声明的取消、冲突或待核规则处理，不覆盖其他请求，不重做已发生的 IO、计费或外部动作。
3. 接纳完成与产生待发任务在同一受检状态转换中指明唯一执行者，重复结果不能生成第二份待发。冻结前完成旧私有回调与待发，或导出可验证的待回事实和稳定操作键，由新代以新授权继续匹配。旧执行者停止回调且释放借用后才可 Frozen。外部结果未知又无法恢复时，撤销本次换代。协议响应关联沿用原请求键，不以旧授权作为新代的业务匹配条件。

## 05　上游资源生命周期

```mermaid
sequenceDiagram
    participant C as 客户端
    participant W as 活动 Owner
    participant S as 会话分片
    participant U as 上游
    participant M as Master Registry
    C->>W: 完整数据报 · 直收或同代一次转交
    W->>S: 查键与额度，预留 Creating 和版本
    W->>S: 选路并预占单项租约，发布租约身份
    W->>W: bind / connect 并核验端点
    W->>S: 发布待登记、关联与可能已发标志
    W->>U: 首包可立即发送
    W-->>M: 批量 Register 与 socket 副本
    U->>W: 回包可以早于注册 ACK
    W->>C: 按来包目的地址回复
    M->>M: 导入、验证、纳入 Registry 并分配变更序号
    M-->>W: 批量 ACK 或逐项 NACK
    W->>S: 核对身份与版本，登记成功后转 Active
```

- **Creating** 唯一 Owner 先核对路由、删除样本和存量。命中有效会话直接走原路径。未命中时只查询本地预领的空闲端点、登记额度、清理位和会话槽。正常稳态已知不足直接拒绝新建。候选锁定或设防冻结额度引起的不足执行第 5.3 节，先保包撤销。未取得额度时不能发布 Creating、消耗删除序号或生成墓碑。需在锁外选路或补额度时先退出锁，回来按原样本重新验键、身份和权限，再原子预占。已有创建只允许有界排队。同一时刻只有预占成功者能创建有效上游。真实预占后失败仍执行撤销与删除保护。连续 bind 冲突的端点进入退避，避免重复失败污染墓碑。
- **PendingRegistration** 允许先服务。Master 尚未取得并验证副本时，旧进程崩溃可能使上游端口不可恢复。即便内核已排队传递 FD，也仅在 Master 成功接收并核对后才算托管。此阶段单列计数和持续时间。
- **Registered / Active** Master 先接纳资源并记入按队列排序的事件流，再给出结果。ACK 丢失时 Registry 的已接纳事实仍然有效，Worker 查询确认后推进本地状态。禁止为同一会话创建备用上游以猜测恢复。登记最终被拒按第 6.7 节核实未产生 Add，锁存相关损失并停止该会话，清理全部传递引用。已产生 Add 的操作只能按序释放，不能事后改为拒绝。
- **Transferring** 由队列事务表达。旧代仍有效时，候选持有的引用处于只准备状态。提交前旧代暂停但保留引用供回滚。提交后旧代执行 detach 和逐批 close，不能发送逻辑 Release。
- **Closing → Closed** 到期或模块关闭时，在锁下先执行第 7.4 节的实例关闭步骤并发布不可逆 Closing，停用收发、定时器和就绪 token，撤销事件并提交批量 Release。Master 精确匹配旧身份、队列版本和两个 ID 后摘除引用，生成 Del，再确认。未确认 Register 先按第 6.7 节在原序号查证或请求终结，已成功时再按序释放。待 ACK 或对账确认并按需把终态写入独立证明格后回收会话槽位，候选确认只影响证明格的回收。超时不能直接当作已关闭。仅未分配 op_seq 且无任何已发传递的纯本地创建可以本地撤销。已分序号的未发项也必须在原序号留下终态。
- **释放与复用。** 候选若持有已删除 socket，在应用 Del 时显式取消并关闭。最后一个引用关闭前源端口仍可能被占用，临时滞留受增量窗口、批量回收期限和候选取消限制。逻辑上同一键处于 Closing 时不重建，避免延迟回包与 FD 复用混淆。

`Creating → PendingRegistration → Active → Closing → Closed` 是会话本身的状态。移交期间 `Active` 会话引用的分片进入准备、冻结、提交或恢复阶段。候选只安装副本，不能提前改变会话状态。客户端方向始终复用原监听 socket，不按会话再建下游 socket。

### 5.1　出站源端点租约与迟到响应

**受管清单只发空闲额度。** 同一 Master 下所有 Managed 监听共享按地址族、明确本地 IP、scope 和端口去重的端点清单。排除通配、双栈别名、监听、进程唤醒和系统保留端口，部署时与其他分配者及自动端口范围隔离。Master 分批发放有上限的空闲子项，每个预领批绑定进程 incarnation、监听使用权限、访问期和批版本。首包从本地额度取用，批量异步补给。批号只证明空闲分配权。

- **单项预占与首发。** 每个端点独立保存 `(pool,endpoint,lease_epoch,listener_id,q,session_id,socket_id)`。预领者对空闲项以受检状态转换独占预占，先发布租约，再显式 bind、connect 并核实端点。端点离开隔离并再次分配时严格提升 lease_epoch，跨代沿用同一在用子项则保持不变。首发前发布“可能已发送”状态，随后即使进程死亡也不能猜测未发。上游禁用复用，Windows 在绑定前独占。冲突仅在池内有限次重试。未证明从未发包时，按发送过处理。
- **单一写者。** Master 独占分配、撤销空闲额度和最终回收到池。已用子项的业务写权仅由当前 q 授权决定，旧端冻结后再转移。只有当前写者可提交带完整租约身份与 owner_epoch 的关闭请求，Master 验证后接管清理阶段的唯一写权。迟到请求不作用于新代。底层副本持有者可按独立引用凭证确认关闭自己的副本，不能退回在用租约。
- **连续伸缩。** 4→8 时旧 W0 同批中的 q0、q4 由两个新 Owner 分别承接，8→2 时可再汇合。原 A 的 lease_epoch 和源端点始终不变。ArmFence 后停止追加预领，尾部只用已留额度。封尾时按批核对预领总数、已用、未用和未决，候选获得可核验的独占待生效配额，未获权不得使用。提交按第 5.3 节切换已封子项，取消保持原代额度与顺序。写权不明时先停权或确认退出，按共享单项状态核对，禁止整批回收或因一条长流钉住整批。
- **先核清再隔离。** 停止全部可能发送者并结清在途 IO，按资源维护有界的独立引用凭证。逐项确认旧执行者、Master、候选、fork 副本、快照、日志和传输引用均已释放。仅在最后一项确认完成时由 Master 记录 `quarantine_entered_at`，从该单调时刻起算 `reuse_hold_ms`。期间保留定长租约和到期桶，无须持有闲 socket。首发后未托管就崩溃、候选取消、失联和关闭中断一并对账。能证明从未发包且无引用的预占可直接释放，无法证明引用已清则保持占用并告警。登记 ACK 或 Del 不能提前启动计时。
- **容量不足。** 无新建额度不得驱逐存量。分配预算取同一时刻的活跃、创建中、关闭未清、预领未用、已隔离与安全余量之和，状态互斥。隔离数按最近 `reuse_hold_ms` 内**实际进入隔离**的事件统计，计时器尚未回收的到期项仍占位。不能用业务关闭速率直接替代。未决、隔离和冲突端点均禁止抢占。

**保证边界。** [RFC 8085 第 3.3 节](https://www.rfc-editor.org/rfc/rfc8085.html#section-3.3)和[第 5 节](https://www.rfc-editor.org/rfc/rfc8085.html#section-5)说明延迟没有可依赖的固定上界，UDP 缺少 TIME-WAIT。同一源和同一上游在隔离后重用，旧响应可能进入新 socket，内部 ID 此时无法分辨。透明转发只保证约定窗口内不复用。若业务要求跨复用期严格隔离，须由协议验证对端回传的不可混淆实例标识和请求键，或在所要求的整个范围内禁止端点重用并承担耗尽、重启及外部映射约束。能力不足时拒绝该保证。

### 5.2　所有 UDP 使用者共用同一份排除清单

**生命周期约束。** Master 启动时将所有受管池规范成地址集合与端口区间索引，冻结版本，空闲、待发批次、在用、冲突退避、清理未决及隔离中的端点都算占用。只检查当前已绑定 socket 会漏掉隔离期。端点分配器可改变子项状态，不能把它从排除清单中临时移走。

1. 初次启动、普通 reload、延期重试、补拉和同 Master 的新增绑定都走相同入口。模块先列出完整监听计划，Core 合并活动、候选、排空和仍持有的 UDP 绑定及唤醒端点，覆盖 legacy UDP、Managed、QUIC 和 HTTP/3。受管上游仅允许凭本项独占租约使用自身端点。TCP 端口号不参与 UDP 冲突判定。
2. 在 [plan_generation](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L853) 检查，必须早于 [TerminateOldest 的第一次不可逆动作](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1719)。在 [begin_generation 新增 UDP bind](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L948) 和实际创建唤醒 socket 前复核同一索引与计划版本。延期后重算，版本或拓扑改变先重新规划。冲突时整次候选失败，返回监听、池、重叠地址区间及原因。不得先绑定、撤掉隔离、缩池或杀掉旧代再判冲突。
3. 按协议、地址族、规范 IP、scope、端口及实际 IPv6-only 策略判覆盖。IPv4 通配覆盖该端口所有 IPv4 地址，IPv6 双栈通配还须检查映射 IPv4。范围有歧义按冲突处理。精确地址不重叠、端口相同可保留。按族与端口区间检索后只比较可能重叠的地址，普通数据路径不做全表扫描。
4. 自动端口、临时唤醒和进程内 Signal 也不能借用池内端点。只允许已证明与池不相交的自动分配范围，或显式选择池外端点并核对绑定结果，无法证明时拒绝启用。外部进程和 NAT 仍需部署隔离。拒绝过早复用不依赖内核 bind 恰好失败。

### 5.3　逐池分账与设防尾部

**额度单位。** 端点按 `(pool_id, family, 本地地址及 scope)` 管理，按 Owner 访问期、监听和 q 记可用份额。相同池只登记一次，同一子项同一时刻只能计入一个可用份额。每 Worker 全部池的未用合计不得超过 `max_unused_leases_per_worker`。可用量只计已交付、已确认、可独占预占的空闲项，剔除冲突、在途未确认、已承诺、关闭未清及隔离项。用每池最小份额、峰值新建率和实测补给间隔设置低水位，保底后按缺口轮转补给，闲置批次核清后归还。A 池 64 个空闲项不能替代 B 池 1 个。份额无法同时满足时拒绝该负载计划。

| 阶段 | 核对与失败路径 |
| --- | --- |
| Track 后、设防前 | 每个来源按方向维护尚未首次接纳的计数，另记本地未绑定、已读未发布和批内尚未返回的元素。按唯一接收序号和保管方消重，取不漏项的上界。加上从采样至最后一次停读期间按峰值与突发预计的新建量。不能识别键或出站池时按最坏可达集合逐池留足，不能把一份额度承诺给两池。已知为有效存量者不重复扣减。 |
| ArmFence 至 RxStopped | 固定各池已证实空闲数。以独占预算令牌覆盖已知尾部，另设剩余接纳计数，首查确认存量则归还临时预算。新建才消耗实体租约。旧端暂停追加预领，已发未确认批次单列对账。每轮按新到、跨方向和已消耗重算。估计值只用于决定是否开始，运行中以真实剩余为硬限。 |
| 保护失败 | 设防前不足则继续补给并延后或取消。设防后遇无可用项、不可预期冲突、未绑定待办将超限，保留当前整包和原序号，阻止新增相关 IO，锁存失败并立即 Abort。先解冻原端补给和消费，再恢复读者，不能等待 Drained 才补给。若原期限内仍不能保住，计非预期损失，禁止按普通稳态缺额拒绝掩盖。 |
| 候选开放 | 设防前按候选所需每池下限锁定真实、互斥的待生效端点批，候选安装批清单并确认版本与数量，暂不准用。不得再计入原端可用额。Seal 和提交前复核两代清单及未决数。提交通过目录版本激活已备批次，旧端已封未用项另行核销归还，取消则撤销候选批。OwnerReady 前确认批次生效，缺额不开放相关 q。同代重装也先备妥。 |

**候选不得挤占旧端。** 锁定待生效批次前先在每池留足原端正常补给下限和尾部需求，剩余不足直接延后。自候选第一项锁定起，如真实消耗超过预估使原代补给受阻，沿用已读保管位、立即撤销候选，未授予使用权的批次在核清后释放。不要等到 ArmFence 才计损。

**实现界限。** 准备阶段分批维护计数、清单和版本，停读段核水位与尾差，不逐项扫池。首次 bind 仍可能被外部占用，独立记录此类冲突并按原期限处理。每秒 2 万新建、每 Worker 只有 64 个可用项，8 路均匀只能覆盖 25.6 ms，单热点只有 3.2 ms。若已知尾部占 16 个，分别降到 19.2 ms 和 2.4 ms。若已有 65 个可能新建的不同键等待同一 Owner，64 项时不得设防。尾部测算的时间是到停止取新包的窗口，不能拿总交接预算充当可支持的新建窗口。

## 06　IPC 与背压

### 6.1　分开传输

| 现有通道 | 可复用的部分 | 限制 |
| --- | --- | --- |
| 生命周期控制 | Ready、Activate、退出、日志与低频交接命令 | [src/ipc.rs:1–49](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/ipc.rs#L1) 的 v11 帧含 20 B 头，总长 256 KiB，集合最多 4096 项。仅 Linux 类型 14 日志重开允许 1 FD。[src/process/master.rs:144–148](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L144)、[src/process/master.rs:558–648](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L558) 每子进程发件箱最多 1024 帧、1 MiB，溢出可导致子进程被终止。 |
| Linux Channel | 非阻塞 seqpacket、头校验、CLOEXEC 和 RAII | [src/platform/linux.rs:13–15](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/platform/linux.rs#L13)、[src/platform/linux.rs:178–226](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/platform/linux.rs#L178) 中 `CONTROL_FDS=16` 用于接管并关闭多余 FD，接收逻辑拒绝多于 1 个。[src/platform/linux.rs:244–324](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/platform/linux.rs#L244) 的底层对齐及收集方法可提取。 |
| PeerTransport | 进程身份核验、直接消息经验 | [src/peer.rs:1–33](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/peer.rs#L1) 上限 16 KiB，[src/peer.rs:429–528](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/peer.rs#L429) 会拒绝和关闭收到的 rights。无可靠注册 ACK，也不能承载通用大报文。 |
| QUIC 专用转交 | 保留原样 | 承载协议路由及旧流，不用于动态托管。 |

**新增每个参与 Worker 一条专用、双向、非阻塞的 Registry Channel。** Linux 复用 Unix `SOCK_SEQPACKET` 传送 `SCM_RIGHTS`，Windows 用本地、带 PID 校验的消息管道。没有 Managed 分配的 Worker 不建此通道，但 Linux fork 后仍须关闭继承的无关 FD。控制协议拟升至 v12 添加少量协调消息并保留既有编号和 FD 规则。独立注册协议从 v1 开始。二进制升级协议单独协商，三套版本互不推导。

在 [src/process/master.rs:2430–2465](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L2430) 目前的 `token - 1` 分派前识别新类别。使用不会与信号、升级和 Worker slot 冲突的 token，连接对象带 incarnation，撤销后忽略旧事件。Worker 端避开 TCP 监听、`UDP_TOKEN`、`NETWORK_TAG`、peer 与 upgrade 的保留区，统一分类再分派。Windows 管道另设轮询预算，不能把 pipe 放进 Winsock 等待集合。控制、reap、硬期限优先，Registry 读写以 Worker 轮转、每轮条数和耗时限制推进。

### 6.2　拟议消息格式

使用固定宽小端字段，头含 magic、version、kind、总字节数、条目数、FD 或记录数、Master 实例标识、连接 incarnation、UDP access_epoch、generation、slot、txn、listener_id、q、owner_epoch 和 batch_id。业务资源操作批只有一个队列和发送身份。FilteredAck 是 fork 级独立消息，按第 9.7 节核对，无需虚构 q 或 UDP 访问期。条目带操作序号、两个 ID、共享槽定位与代次、必要的端点摘要或元组、逻辑操作摘要、attempt、单次 transfer_id。单独验证连接实际对端与预期角色，不能只信帧内身份。对术语作如下区分。

| 消息 | 顺序与含义 |
| --- | --- |
| `Register / Release / Cancel` | 当前 Owner 在授权范围内按 q 连续编号，已提交不改号。Cancel 是有序的后继清理操作，不裁决自己前面的 Register。只有 Register 携带上游引用。 |
| `Result / Query / Resolve / Credit` | 区分尝试结果和操作终态，结果含连续终态水位及剩余额度。Query 和原位裁决 Resolve 无需申请后续序号，保留独立通路。重放不重复产生资源变化。 |
| `SnapshotBegin / Install / SnapshotEnd` | 按队列标识基线 B、目标身份、总数和边界。Linux 已继承部分只传摘要，Windows 按目标进程传递记录。 |
| `Add / Del / Applied` | Master 只对成功的资源增删分配连续 `reg_seq`，与请求 op_seq 分开。候选只有成功注册或撤销对应事件、释放多余引用后才推进 applied。不等待对应状态批的验证。 |
| `Seal / Sealed` | 在有序注册流中封尾，明确最终登记操作序号 F 和 Master 资源变更 H。ACK、释放、取消均须收敛。事务标记不改变资源操作身份。 |
| `Track / Tracked / DirtyBatch / Validated / Terminal` | 先跟踪再取 B。按完整实例标识发布只读增量，删除证明在独立终态格产生，连续验证后推进状态水位。 |
| `ArmFence / Armed / Pause / RxStopped / Drained` | 首次设防命令携带统一绝对截止、决议截止、名册与基线。按方向核销 T 和收支账。 |
| `Prepare / Installed / Frozen / Prepared / Abort / Resume / ResumeReaders / Resumed` | Installed 只证明资源安装。Frozen 携带 F、D，Prepared 确认 H、D。Abort 取消本次预装与封尾，Resume 与 ResumeReaders 恢复原授权，Resumed 是 Master 汇总状态。 |
| `Commit / OwnerGrant / OwnerReady / ReceiverGrant / ReceiverReady / Covered / Serving` | 决议、执行授权、可投递路由和读许可依次分离。所有消息校验身份及单调授权版本。缺员单列 PartialServing。 |
| `Revoke / Stopped / Detach / DetachAck / PoolRetired / FilteredAck` | 分别证明读权及执行权撤销、各方向停止访问和源池可回收。每端带完整身份与版本，死亡替代条件见第 6.5 节，fork 筛选回执见第 9.7 节。 |

**幂等与重放。** 连接、owner_epoch 和 txn 分开校验。资源操作按 Master、监听、q、执行身份、owner_epoch 和 op_seq 去重。txn 单独约束交接命令。每队列保留连续处理水位、有限的未确认结果窗和墓碑。生产端也确认已消费的结果水位，之后可回收普通历史结果。状态终态格、租约引用证明和通道退役证明仍按各自条件保留。比已回收水位旧的请求只报 stale，不能重新执行。发现间隙先 Query 并按第 6.7 节从缺口查证，无法恢复则中止交接并对账。旧事务的 Resume、不同 incarnation 的 Release、旧 FD 事件、重复 ACK 均无权修改当前归属。多余 Linux FD 一律先接管后关闭。Windows 的一次性记录按专项 W3 查询后处理。

### 6.3　批量、安全容量与时限

- 每一端有条数、字节、持有 FD、在途 FD 和时间上限。满批、达到最早 flush 期限、准备暂停或关闭时发送。`WouldBlock` 保留原帧和有效的借用来源，注册可写或限时重试，不保留可能被复用的裸编号。FD 必须被发送对象持有到系统调用结束。`EINTR` 重试，消息太大拆批，`ETOOMANYREFS` 与资源不足减小窗口并退避。接收超载优先处理查证、原位终结、释放、ACK 与 Seal，保留独立的结果及清理额度，不能破坏同队列序号。
- Linux 单批上限为 `min(配置, 253, 实际帧容量, 接收端可用额度, 在途额度)`。辅助区按 `CMSG_SPACE(n × sizeof(int))` 对齐，读端遍历全部 cmsg，`MSG_CMSG_CLOEXEC`，在任何解析前接管所有已安装 FD。截断、辅助信息不合法、计数不符整批拒绝并关净，结构合法的单条坏记录逐项 NACK。核对 AF、UDP、已连接、非阻塞、本地和远端元组、用途，拒绝重复底层 socket 绑定不同 ID。依据见 [unix(7)](https://man7.org/linux/man-pages/man7/unix.7.html) 和 [getrlimit(2)](https://man7.org/linux/man-pages/man2/getrlimit.2.html)。
- 额度用尽先拒绝新建，已托管流量继续。登记超时先查状态，超过原期限按第 6.7 节处置该项，不用本地计时猜测 Master 的终态。清理工作和 Pending 的最大槽位均提前预留，不能扔掉最后一条释放记录。通道断开则冻结新建，通过仍有效的控制端协调重建或停止本端、确认退出后恢复。不得因为一个 NACK 让 Worker 或 Master 退出。
- [src/process/worker.rs:725–776](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/worker.rs#L725) 与 [src/process/master.rs:2429–2435](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L2429) 现有等待按毫秒取整，常规上限分别为 10、20 ms。首版使用 `flush_interval_ms` 和最早待发时限参与 wait。不能把 500 µs 配置直接当成已保证的调度精度。记录实际等待分布，与批量大小一起调优。

### 6.4　Windows 同代转交与容量

**Windows 只在同代转交一次。** 每个获准的 Worker 从同一公共监听直接接收。收包后用完整键的稳定哈希定位 q，按第 4.5 节核对取包前留存的读取许可与路由版本。选中本进程时沿用本地缓冲交给 Owner。选中其他进程时只传必要元数据与整包，不在接收端再查一次会话共享表。目标仍按第 4.5 节校验首查。禁止跨代转发、改投、超时重发和 Master 中转。Linux 正常路径不建这些环。

**每个来源 r 到每个远端 q 各一条 SPSC 环。** 下文的「方向」均指 `(r,q)`。同一目标进程的 q0、q4 共享安装过程和通知，独立持有描述符、FIFO、发布、归还、结清、缺口、信用和等待期限。执行者 o(q) 只消费指向自己 q 的环。每个来源仍独写一份分级载荷池，所有目标按授权只读借用。访问凭证包含 Master、监听、代际、两端完整身份、q、方向版本和池版本。热点游标分区对齐。共享缓冲须提供受检的不相交块、只读借期和发布顺序，不能跨进程保存指针或裸可变切片。

**固定寻址。** q 的归属进程序号 o 在代内名册中固定，含暂时缺员。来源 r=o 时走本地，不占环。其余按 `q × (Wmax−1) + r − [r>o]` 访问预留组内的环，方括号为 0 或 1。名册中的 r、o 从 0 起，不能直接使用 OS PID 或全局 slot。补拉沿用该序号，禁止按健康人数压缩。每个 q 的新方向只在旧版本解除访问后重用。改变进程数时使用另一组。

1. **取包。** 每次系统调用前预留足容纳最大报文的可复用私有缓冲（示例 65,536 B）、控制信息和待办记录，每个未结清的批次元素独占一份或有已完成的安全移交记录。采样 s 与 `route_sample` 后才接收。零长也登记，截断整包计损。无预留就暂停本轮新读，先消费、归还和处理控制。上下行均适用。
2. **发布。** 源按实际长度选最小适配档。先占描述符、该 q 及目标进程额度与空闲块，只复制有效字节。零长仅用描述符。写入本地接收序号、方向序号、身份、q、两端访问期与授权 epoch、s、`route_sample`、源和实际目的地址、scope、接口、接收时间、原长、块号与代次。维护本地借出账，Release 发布连续 `published`。目标 Acquire 后校验身份、范围、块版本及长度，再查完整键并消费。允许直接借读至同步调用返回，异步保留须另占有界私有空间。
3. **额度。** 每个外部 q 每档至少保留一个块和独立可发布位置，私有待办至少能容纳一个最大包。源独写分级空闲表，先用本方向保留块，再按独立限额和轮转借共享余量。共享余量不可侵占其他 q 的底额。按目标 PID 叠加上限且至少覆盖所辖 q 的底额之和。分别给本地 q、目标消费、异步待发与清理保留条目、字节及调度时间。任一层配不齐时拒绝该配置。一次内部发布至多消费一次，独立接收的相同载荷均须处理。不同来源和本地快路径间不保证网络线序。
4. **归还与完成。** 目标最后一次读块结束，或完整移入有界待办，Release 推进连续 `returned`，生产者 Acquire 后按借出账逐一归还块及描述符。`settled` 只在业务已完成、必要状态与可迁移证据齐备或已有明确终态后推进，另记结果类型。允许分批确认。各方向独立限制 `published − min(returned, settled)` 不超过预留跟踪窗口，乱序完成用有界位图补洞，不凭计数跳过缺口。跟踪窗口满时只阻塞该方向发布。正常通道未结清不得重置，源死亡按第 6.5 节单独废弃。

5. **唤醒。** 通过独立的本机回环 UDP 提示唤醒目标的 WSAPoll，按进程合并通知并保留每个 q 的数据和授信就绪位。任何新出现的可推进方向都能唤醒已休眠的进程，不用全进程队列为空作前提。通知只提示重查，无数据和授权。消费端清 pending 后重查尾、入睡前再次检查，失败时由有限复查间隔兜底。两个方向都必须覆盖。详见 Windows 专项 W2。内存和最长信用归还间隔见第 9.4 节。

### 6.5　两组空间的释放与复用

每个监听预留两组空间，分别供活动代、候选代使用。每组按最大接收者数与固定分片数联合计费。通道生命周期独立于进程存活和 TCP 排空。只允许 `Free → Reserved → Live → Retiring → Free`，候选取消可从 Reserved 进入 Retiring。Master 是唯一的分配和版本发布者。

| 资源 | 重新分配前的证明 |
| --- | --- |
| 有向描述符环 r→q | 先关闭生产，核清发布边界。两端撤掉兴趣、定时、通知、待办和可访问视图，不再读写旧区，各自发带身份和版本的 DetachAck。确认对应 OS 进程退出可替代该端回执 |
| 源 r 的载荷池 | 源存活时，生产者与所有获发借用权的端点已解除访问，逐项核清借出账。源已死亡时改用下方的整池作废证明。单个方向退出不足以释放池 |
| 整组或已取消候选 | 每个方向和池都满足条件，候选预装过的访问者也逐一核销。未曾下发访问权的端点可由 Master 的分配记录直接证明。未收齐则保留原空间，在影响活动代前返回 busy，不临时开第三组 |

**目标死亡、源存活。** 先关闭相关方向并等活源确认不再发布，OS 证实目标退出后由源按其借出账逐项核销。涉及未决业务的记录只记未知，不自动重发。健康方向保持原池及归还游标。目标补拉只分配新方向版本和新的借用权，不得重置共享源池。

**源死亡、私有账消失。** Master 在下放访问权前登记全部生产与借用端的身份、池版本和方向。源退出后按下表处理，同时死亡的端点独立取证。仅关闭一个目标时禁止走整池捷径。

| 步骤 | 必须具备的证据 |
| --- | --- |
| 1 · 封存 | Master 关闭该源的发布权和相关方向。只关闭由死者执行的 q，不撤其他来源对健康 q 的权利。OS 确认源进程已退出后，不再有发布者。Acquire 取得旧版本每方向最终 published，不访问未发布块 |
| 2 · 解除访问 | 对所有曾获权者逐一撤销借用。活端完成或安全终止已取工作，解除视图、事件、待办引用后给出 DetachAck。死亡端必须有对应 incarnation 的退出证明。未知访问者、丢回执且无法查证时维持隔离 |
| 3 · 分开计损 | returned 证明共享借用已结束，settled 及逐项结果证明业务终态。未发布私有批次无法精确还原时记录未知区间，不能用游标差认定实际丢包，也不按猜测重放 |
| 4 · 整池作废 | `源已退出 ∧ 全部曾获权者已解除或退出 ∧ 方向终值已归档` 即为 PoolRetired。允许废弃所有旧块、空闲链及已丢失的私有账，重新初始化，不等待不存在的账本归零。先提升池、方向和块版本再下发新权 |

**复用防护。** 新版本拒绝所有过期归还、通知和回执。任何计数临近回绕则封存并停止复用。Detach 可按原版本查询和重复确认。回执丢失时，存活旧进程须能用私有退役记录重复答复，直到 Master 确认已归档。丢失证据只能 busy。

**连续三代。** G1、G2 分占两组。G2 提交后，G1 先拆除 UDP 访问并确认，再继续排空 TCP。即使 `drain_timeout_ms = 0`，G3 也能在 G1 仍活着时复用第一组，前提是前述证明齐全且已有排空代数策略允许。避免与无限排空的 TCP 进程共享长期可写引用。

### 6.6　慢 Owner 与公共监听的过载隔离

**稳态。** 每个接收者独立保留一个最大报文探测位和至少一个受保护尾位。互相独立的待办按 `(来源 r,目标 q)` 限条数、有效字节与等待时间，外加每进程总上限。该方向已积压时，同方向新包排原队尾，不能绕过旧包。常规额度满时只整包拒绝该方向新入项，记录原因和字节。释放探测位后继续有预算地读取其他包。借出、待发和消费也分类限额。单个停滞目标不能占用探测位、清理额度或别的方向的保留份额。

**退让与恢复。** 每轮先处理控制、可推进的归还及反向消费，再按 q 和来源分两级轮转本地、外部与上游。每级同时限制条数、字节和耗时，超额续跑排到下一轮队尾。某方向达到高水位后限制对它的新增借用，保留原队列出队所需的独立额度，仍推进已有待办，降至低水位才恢复。不得因一条方向无额度而反复零等待。对超出最长等待时间的受压方向计损，记录 `slow_owner_drop`。无进展且控制探测失败才进入停权流程，过载本身不允许换主或重哈希。

**换代保护。** 从 Track 到 ArmFence 仍走正常收包和损失计量，出现非预期损失或持续过载即撤候选，不停健康端。进入设防后，每个在途接收元素先保有最大整包空间。常规配额不足时把已读包留在原缓冲或独立尾位，停止该读者新读，继续反向归还和控制，立即请求 Abort。尾位不循环挪用，不清空尚未确认的项。回滚以原序和原期限继续，过期按真实原因计损。公共监听在 recv 前不知道目标，若全体读者均持有尾包，确实可能短暂停读。以内核丢包、实际停读和回滚时间单列这一边界。

**准入。** Windows 稳态对照须给出健康 q 的直收 PID 分布、有效吞吐、时延、最大连续缺口和每方向拒绝数。特意挂起一个目标消费但保留控制应答，健康方向应继续推进，慢方向只在本身额度内积压。再在设防时重复，必须观察到保留尾包并及时撤销，不能把过载拒绝当作干净交接。

**同进程的反例。** W0 承担 q0、q4。q4 第一项已经 returned 却未 settled 时，只填满 r→q4 的窗口。r→q0 独立推进，不等 q4 的首洞，已借出的块不重复回收。目标进程卡死、公共内核队列溢出、所有共享预算以外的负载或设防失败仍可影响多个 q。单流 FIFO 和分片配额不能承诺任意负载都无损。

### 6.7　登记重试与业务结清

**三种编号。** 逻辑键 k 为 `(Master, listener, q, 执行身份及访问期, owner_epoch, op_seq)`。固定操作类型、两项 ID、槽代次、租约和端点，重复时逐字段验证，摘要只加速定位。`attempt` 是同一 k 的尝试号。`transfer_id` 是绑定本次尝试、传递方向及收发双方身份的一次句柄交付凭证。三者都受检递增，不因 Abort 重新编号。下表由 Master 单写，Worker 只凭结果推进。

| 情况 | 操作规则与唯一结果 |
| --- | --- |
| 第一次 Register | 限额内建立 Open(k)，单次至多一个进行中的 attempt。Worker 按既有批量登记授信分配 op_seq 和预留凭证，发起时即固定原始绝对截止及尝试预算，Master 核验后沿用。先验额度再生成传递记录。传输层 WouldBlock 仍是同一帧，不能生成第二份记录。 |
| 明确暂拒 | Retryable 只终结该 attempt，不推进 processed。同一尝试的查询返回同一结果。只有 Master 已封禁旧尝试、证明无 Add 且传递引用已核清（包括已导入又确认关闭的副本），才以同 k 的下一 attempt 重试，采用退避并限制总次数和原始期限。 |
| 写完未知、消息丢失 | 先 Query(k,attempt,transfer_id)。单次 NotFound 不证明未生效。利用原通道栅栏或 Master 原位封禁旧尝试，核对迟到记录。旧尝试不得再产生 Add。Linux 接管并关闭多余 FD，Windows 查导入事实，禁止重放一次性记录。引用仍未知则隔离，禁止新尝试和正常交接。 |
| 成功 | Master 在同一不可交错步骤内接纳唯一引用、写 Registry、分配一次 Add 和 Accepted(k)。ACK 遗失时查询同一事实。Accepted 不可改判，随后取消须在新序号执行 Release，旧身份不得删除新实例。 |
| 取消、次数用尽、到达原截止 | 通过独立保留的 Resolve(k) 在原位裁决。与成功竞争时以 Master 顺序为准。若尚无 Add，封禁所有尝试并记录 Rejected 或 Cancelled，后到交付只做清理。已有 Add 则返回 Accepted。已发有序 Cancel 的后继项也须得到唯一结果，不得顺带改写 k 的历史。 |
| 推进与回收 | processed 只跨过连续逻辑终态，不能以尝试结束代替。未决引用按 transfer_id 独立留账，逻辑终态不能提前释放端点。结果双方确认后才压缩水位以下历史，旧请求返回 stale，未知交付继续隔离并计入硬上限。 |

**Resolve 先到。** 若 Register 尚在发送队列或已分号但未发，Master 可能还没有 Open(k)。Resolve 必须带可核验的登记预留凭证、完整身份、原期限和操作内容。仅允许在该访问期的有效授权与有界序号窗内原位创建终态墓碑，封禁 k 的全部尝试，后到同 k 只能查结果并清理额外引用。无凭证、超窗或身份冲突须隔离对账，不能填造缺口。访问期结束后只允许清算者核销已证明的旧范围。

**防止相互等待。** Query、Resolve、结果和清理保留独立帧位、字节、读写与时间预算，普通数据不能把它们堵在不可发送的队首。尚未发送的普通帧从独立队列调度，已进内核的帧仍须有界接收并有保留处置位。即使 Release(k+1) 才能腾出资源，也能在 k 处判终拒再按序前进。通道本身失效走故障恢复，不能猜测成功。Master 在准备和 Drained 之前持续处理登记与原位裁决，不能等 Seal 才处理。交接决议只剩 380 ms 而原登记期限为 2,000 ms 时，先撤交接，原端继续同一 k，不能人为缩短登记期限清空队列。

**首发与待回责任。** 允许先向上游发一次。已发未确认的会话在共享 Pending 表中按实例持有独立登记责任，Track 包含期初存量。Request 的待回项只有在已证实托管、关联已发布、规则及资源可恢复时才可按迁移结清。可先归还载荷，不能仅凭 returned 或已发布关联推进该项的 settled。已完整完成或按原策略自然结束者另记原因。Datagram 的发送完成即结清本方向，仍须核清会话登记，不建请求表。

**提交前再次检查。** 正常 Drained 不能遗漏任何待回责任，Sealed 和 Frozen 再核对所有活跃实例的登记终态及引用。保护期内永久拒绝使活跃 A 或未完成请求失去恢复条件时，同步锁存异常损失，撤销交接并报告该会话，不以无 Del 证明、删除或历史 settled 抵消。若已报 Drained 才发现不一致，使证明失效。已 Accepted 的迟到暂拒不能反向覆盖结果。已发成功的业务永不重发，未托管窗口仍不保证崩溃恢复。

### 6.8　Windows 共享监听的错误边界

[WSARecvMsg](https://learn.microsoft.com/en-us/windows/win32/api/mswsock/nc-mswsock-lpfn_wsarecvmsg) 的 UDP `WSAECONNRESET` 可能来自先前发送产生的 ICMP 端口不可达。公共监听跨发送者、跨流甚至跨代共享。按监听、上游 A、独立唤醒端口分别记账，保留错误码、观察 PID、访问期、调用类型和时间。无具体会话证据不得按观察者或上一客户端关会话。已连接 A 也必须验证本地 token、实例和执行权限，只能归到 A，不能推断某条请求已失败。

未取到数据的错误只撤接收预留。截断、缺必要元数据及已消耗的超大报文计已取损失，保护期锁存失败。发送调用自身失败另结待发责任，只在明确未交内核且可重试时保留原整包至原截止。禁止追扣已经成功的 send。轮询与错误退避见 Windows 专项 W2。

## 07　配置重载事务

### 7.1　从快照到可验证的增量

**全量边界由 Master 私有 Registry 产生。** 每个队列有单调递增的 reg_seq。op_seq 则只在特定 owner_epoch 下递增，切换授权后从新序列开始。旧执行者先在安全点确认 Track，再由 Master 对每个 q 在同一次不可交错的状态推进中记录以逻辑 ID 排序的成员边界、固定 `B[q]` 并开启有界变更日志。各 q 的基线时间允许不同。旧 Worker 可以继续收发，新建未托管会话尚不属于快照，正常切换必须收齐仍活跃会话的登记 ACK 或等价的同一终态查询证明，不能为了完成切换主动销毁它们。正常到期或业务关闭的会话须完成释放对账。候选使用只读会话视图和私有资源，不能用共享表的逐片扫描冒充同一时刻的完整快照。

- **Linux。** 当前 `begin_generation` 在同一监督线程的循环里逐个 spawn。保留该路径时，Master 在这段循环中不处理注册流，因此可共享同一基线，代价是控制和 ACK 停顿。建议有托管时将启动拆成有预算的状态推进，每次 fork 前为该子所接管的队列固定实际 `B[q]`。需要给 Pending 添加 Spawning 状态和预留 slot 表，防止补拉占用预定槽。[现有成员数检查](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1822) 需区分尚未启动与意外退出，全部启动结束才能推进全员 Ready，全程保留总截止。一个 q 只有一个候选 owner。所有基线构成分队列一致切面，跨队列不允许移动会话。每次 fork 同时建立第 9.7 节的继承切点。子进程只从自己的 fork 视图提取对应记录，没有额外全量 SCM 投递。接收通道内已发但尚未入表的 FD 由 Master 后续接收并记为增量。
- **Windows。** 在基线时冻结每队列已登记成员的逻辑视图，采用有序 ID 游标、出生序号及删除前镜像。批量读取出生序号 ≤ B 的存量。游标之前的变化走增量，游标之后被删的基线项以保留的元数据和引用补足。新增项永远走 Add。每队列按目标 PID 投递。快照保留引用与日志同样受容量限制，耗尽时回滚候选。不能长时间钉住已关闭的端口。
- **两平台。** 旧 owner 的 Release 确认只要求 Master 已摘表、记录 Del 并把仍需保留的引用交给有界日志，不等待候选。若该身份仍有未核销的封批，另保留指向该批终态格的关联，不能随着资源日志回收一起丢弃。候选的 Applied(Del) 则必须等候选撤销事件并清除对应旧引用。若 Add 后很快 Del，日志在候选确认 Add 前保留必要的 socket 引用。若共享槽已关闭或复用，候选只能将旧条目标为待删除，不能拿新槽内容套用到旧 FD。立即关闭多余的旧引用，用有界的旧 ID 占位记录推进已消费序号，让后续 Del 能进入窗口并消除占位。占位项不计入可接管集合，最终仍有占位则拒绝提交。基线计数和逐条身份匹配、按序应用、最终集合计数和滚动校验值共同对账，校验值只作诊断，不能代替逐条确认。
- **频繁更新。** 只有续期的 last_active 走独立原子字及保守早醒。业务状态按下列流程验证。不会影响重建的遥测字段与可恢复字段分开，模块不得把决策状态伪装成遥测。
- **防止旧消息越权的例子。** 假设 q3 基线为 80，其中 A 位于槽 7、代次 9。旧端删 A 得到 Del(81)，复用槽 7、代次 10 建 B 得到 Add(82)。候选看到槽 7 已经是 B 时只登记 A 的失效占位，应用 81 后移除 A，82 才安装 B。迟到的 A 的 Release 即使复用了相同的进程内 FD，也因 ID 或归属版本不同而无效。最终只有 B 有权收发。

**D 单独证明最后一版状态可恢复。** F 只计旧端登记操作，H 只计 Master 资源变更。在同一个 A 上新接纳 V1 请求，两者都可能不变。下列机制跟踪需要恢复的业务记录。默认纯 Datagram 无此类记录，D 固定为 0，不分配脏批和请求池，仍逐个验证会话映射及资源。

1. **先跟踪，后固定 B。** 旧 Owner 在安全点处理 `Track(txn,q,owner_epoch)`，纳入已发未确认的登记、当前接纳及后续可迁移写入，回复 Tracked。Master 收齐对应确认后才能固定 B 或 fork。候选对基线和每个 Add 检查两项 ID、槽代次、映射与最新记录。已发未确认的登记可能已进入基线，按同一身份合并。
2. **按实例跟踪。** 在旧端发布可恢复状态的同一串行步骤内记录身份和 revision。未接纳字节、已接纳片段、关联增删、首发成功、决定及期限全部覆盖。每个 q 轮流使用两组位图及独立实例记录，同时最多一组可写、一组只读。首次封批可等到候选开始消费，启动阶段同一活跃实例反复变化只占一个位置。预留容量与回收条件见第 7.4 节。索引、字节、借用或终态容量不足时锁存事务失败，保持原代写入和服务。
3. **验证与保留。** 候选 Acquire 读封批，按同一实例取得一致副本，要求 `revision ≥ 批内目标`。锁内固定必要引用，锁外验证片段范围、解码能力、规则依赖、原截止和容量。只在相同实例与版本上复用结果。早于 Add 的项进有界待核对表，已消失的旧项凭第 7.4 节终态格核销。实例存续时的后续写入进另一批。每一项有结论才确认连续 Validated。
4. **跨多代。** 保留可自足的决策或按实际依赖版本引用不可变规则，V3 仍能完成 V1 已接纳请求。规则按版本存在同一 Master 管理的不可变资源目录，候选在 Prepared 前取得独立引用，旧进程退出不得释放仍被引用的版本。限制保留版本数和总字节，完成、超期、Del 或取消后按引用回收。B、Add 及脏批全部调用同一校验器，预留必需内存和可重建对象名额。数据不兼容或无法预留则在提交前中止。正常路径不把业务载荷或逐包变更发给 Master。
5. **冻结尾部。** 旧端在最后一笔业务和登记结果写入后在前一批已解除借用后封最后一批，发布各 q 的 `D = last_d_seq` 并禁止再写。候选仅补完有界尾批，确认 `validated = D`、无未决依赖、无溢出和版本缺口后才可 Prepared。发 ArmFence 前按剩余条数、字节与最慢验证速率估算尾部，无法在剩余时间内收敛则继续准备或取消。严禁在暂停中补扫全表。获权后仅按预留计划物化并复核身份，异常失配隔离该项并报告已提交故障，不切回旧代。
- **追不上时。** 候选每批确认 `applied[q]`，Master 对资源日志只保留未确认后缀，状态终态格独立回收。旧代在服务期间的增删速率若持续高于恢复能力，优先保障释放，若需超出原策略限制新增，先撤销候选。超出快照预算、日志即将覆盖、出现无法补齐的缺口或剩余时间不足，直接撤销候选，旧代保持服务。禁止用暂停旧代来掩盖大规模积压。

### 7.2　切换时序

分成准备、导入、追赶、冻结、提交和恢复服务六段。图中的旧 Worker 代表全部活动的旧接收者和 Owner，Parked 替代证明另见第 8.1 节。成功路径先发布 Commit 决议，再逐角色授权，协议帧 `Resume` 只用于提交前回滚。

```mermaid
sequenceDiagram
    participant O as 旧 Worker
    participant M as Master
    participant N as 候选 Worker
    participant K as 上下行内核队列
    M->>M: 预检并记录各端损失基线
    M->>O: Track · 启动状态跟踪
    O-->>M: Tracked · 可固定基线 B
    M->>N: 启动并交付各队列基线 B
    N-->>M: Linux 各子 FilteredAck，证明已筛选
    par 旧代继续业务
        O->>M: Register / Release，持续增删
        M-->>O: 批量确认
        O-->>N: 发布只读状态批次
        N-->>O: Validated · 连续确认
    and 候选预装
        N->>N: 批量恢复 socket、私有事件表和到期提示
        M->>N: B 之后的 Add / Del
        N-->>M: Applied 连续水位
    end
    N-->>M: Installed · 通道预装，无 IO
    N-->>M: Ready · 资源与状态尾部可控
    M->>N: Activate，沿用 TCP 激活语义
    N-->>M: Activated，Managed IO 仍关闭
    M->>M: 核对各池尾部与候选实有配额
    M->>M: 启动总预算，留出复读时间
    M->>O: ArmFence · 保护已取与后续报文
    O-->>M: Armed · 尾包额度已就绪
    M->>O: Pause · 只挡新读，保留尾部许可
    O->>M: RxStopped · 冻结每条方向的 T
    O->>O: 消费至最终水位，完成已取工作
    O->>M: Drained · 待回已托管，无损失
    Note over O,K: 后续来包和未读响应留在原内核队列
    O->>M: Seal 最终登记操作序号 F
    M-->>O: Sealed，确认 F 和 H
    O-->>M: Frozen · F 与最终状态 D
    M->>N: 核对资源 H 和状态 D
    N-->>M: Prepared · H 与 D 均已验证
    alt 全部检查通过
        M->>M: 提交 active，路由仍关闭
        par 新代服务
            M->>N: Commit · 仅确认决议
            M->>N: OwnerGrant · 启用上游
            N-->>M: OwnerReady · 分片已就绪
            M->>M: 发布可投递分片与缺员集合
            M->>N: ReceiverGrant · 启用新接收组
            N->>K: 主动检查积压和可写，按预算继续
            N-->>M: ReceiverReady · 实际恢复监听
            N-->>M: Covered · 逐 q 首轮覆盖
            M->>M: 汇总 Serving 或降级
        and 旧代退出
            M->>O: Detach · 停止旧区访问
            O-->>M: DetachAck · 分端解除引用
            M->>O: Quit · 原策略排空其他协议
        end
    else 提交前失败
        M->>N: Abort · 取消并回收候选引用
        M->>O: Abort · 取消本次封尾
        M->>O: Resume · 先恢复原 Owner
        O-->>M: OwnerReady · 原执行者可消费
        M->>O: ResumeReaders · 原读许可开门
        O-->>M: ReceiverReady · 原读者复读
        O-->>M: Covered · 核清首轮
        M->>M: 汇总 Resumed
    end
```

1. **准备。** 先完成旧版所有预检，包括 `TerminateOldest` 前的计划检查。候选 start 后就能推进专用通道、控制与恢复，不能阻塞等 Ready。基线准备完毕、增量低于阈值后才报 Ready。旧代仍处理数据。Master 保留现有 `awaiting_removed_relay` 和全员 Ready、Activated 检查。TCP 在 Activate 后可接收，故应尽量推迟 Activate 到准备完成。暂停与最后确认应严格限时，不可借用二进制升级的全局 accept 锁阻塞同一共享区内的旧 TCP 服务。候选先前已接收的 TCP 请求与模块外部副作用无法通过 UDP 回滚撤销。
2. **暂停。** 在 [src/process/master.rs:1844–1873](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1844) 进入实际提交前插入 Managed 状态推进。先按第 8.2 节启动统一时限并预留复读时间，按第 7.3 节收齐 Armed，再向全部旧接收者和受影响的 Owner 并行发送 Pause，按队列收集确认，不串行停一条等一条。仅切换第 7.5 节的本地 IO 门。每个 Worker 在事件循环安全点屏蔽监听新读和上游新读，按下述水位核清已取数据和转交、完成有界回调，停止新增定时任务，只允许原执行者完成已取工作的有限收尾写入。未能在限时内清空待发、登记、释放或模块内部队列时，优先中止此次切换，保留原队列和待发顺序。上游发送成功的报文已经离开待发队列，禁止重放。Datagram 无需等待上游响应。Request 还须确认未完成请求的关联状态可由新代恢复，无需等回包才能切换。
3. **封尾。** 更新共享状态并完成该队列全部结构变更，发送 Seal(F)。Master 对所有操作序号 ≤F 的登记与释放操作给出终态结果，再回 Sealed(F,H)。旧代收到结果，核对无 `PendingRegistration`、`Closing` 和本地未发布更新，停用全部读写、定时和回调，封完最后状态批并发布 Frozen(F,D)。此后仅处理协调消息，保留可恢复的句柄。若需新操作才能完成，封尾无效，必须重新追平或回滚。
4. **最后校验。** 全部旧输入已停且第 7.3 节的本地与转交对账通过。每个 q 还须同时满足 `Frozen(F,D) ∧ processed=F ∧ Sealed(F,H) ∧ applied=H ∧ validated=D ∧ Prepared(H,D)`，且所有基线成员都已核对、无未处理删除、登记责任、未知交付或错误，第 5.3 节候选实有配额及第 9.7 节本轮筛选证明齐全、身份一致、候选存活、控制和注册通道正常、没有更高优先级 stop，当前时刻严格早于决议截止，已预留复读时间。无旧执行者时仅可使用第 8.1 节的 Parked 证明。预建候选的授权记录、投递空间和本地事件集合，禁止在暂停段重新扫描 N 条会话。
5. **提交。** 所有 Managed 队列达标后，Master 在同一事件循环动作中提交配置、日志、指纹、active 和归属决议，发布新 rx_epoch、owner_epoch、各池生效批次及配置版本。旧组保持冻结，初始新路由关闭。Commit 是不可回滚点，单凭决议不得 IO。新代凭 Installed、Prepared、目录及定向 OwnerGrant 启用上游和转交消费，确认 OwnerReady 后由 Master 发布可投递集合，再下发 ReceiverGrant。旧端未撤权或身份不符时不发冲突授权。分别记录 Commit、各 q 实际复读、Serving 或 PartialServing 与旧进程回收。last_reload 仍只记录配置决议。
6. **退出。** 旧代在决议后即可接收 Detach 和原有 Quit，按第 6.5 节逐端确认 DetachAck，释放旧局部事件表、计时节点、缓存和引用，无须等到 Master 汇总 Serving。托管副本为新执行者失败时保留向前恢复的基础。按预算批量回收，并在旧 Worker 的退出条件中仅等待有限的本地清理。即使 TCP 或 QUIC 仍在排空，尽快移除托管上游引用。旧模块 `is_drained` 不得再计算已交出的会话。保留现有 TCP、QUIC 和普通无状态 UDP 的 retire、grant、relay 顺序。`UdpOwnership(true/false)`、`UdpGrant`、`UdpRelease`、`QuitAwaitUdp` 的操作集和旧计数均须排除 Managed，保持原物理索引映射。混合场景全量判断应比较 legacy 索引集合，不能比较含 Managed 的总长度。Windows 的 binary_handoff 标志不能再只根据索引长度推断。

### 7.3　转交屏障与数据连续性边界

**保护从接收前开始。** 监听和上游的每次接收必须先有足够的记录和缓冲。成功返回立刻记入带本地序号的待办，早于解析、查表、分流或发布。零长记一项，无数据返回只撤预留。截断、缺少必需元数据、完成结果遗失和已取后资源不足分别记损，绝不能因没有发布序号而漏记。

**避免设防时差。** 每个接收身份持续维护成功、结清、非预期损失累计值及未结明细。Master 在发 Track 前先取全员损失基线。准备阶段按原额服务，禁止为本事务提前限读。发出首条 ArmFence 之前就启动第 8.2 节的连续性计时。每个旧端在安全点纳入遗留项并留好尾部空间。任何一端因保护需要提前停读时，立即记录实际起点并请求 Abort，已设防者不必等齐 Armed。若意外早于授权计时起点，按更早时刻计，否决正常提交。不得在等待协调消息期间自行恢复冻结 IO 或丢弃已读项。损失增量由原基线计算，禁止在 Pause 时重置。

| 屏障 | 必须确认的证据 | 尚未满足时 |
| --- | --- | --- |
| 设防 `Armed` | 核对旧端名册、身份、损失与时间预算，核实逐池新建预算和候选批次，保留私有尾包、清理、回写和控制额度。接收者和 Owner 双角色均确认才能发 Pause | 未收齐也受同一决议截止约束。任何需提前停读、未隔离的缺员、损失增长、无回滚余量或超时均立即撤销 |
| 停读 `RxStopped` | 停止发起监听及上游新读，核清所有返回。旧接收者 r 的已读包须全部归入本地处理、合法拒绝或成功转交，未发布待办为 0。逐方向冻结 `T[r,q] = published`，包括空方向，核对事务、rx_epoch 和两端 incarnation | 即使等待空位也要消费和归还反向环、处理控制与待发。按最早待办截止和决议截止提前回滚，不能吃掉复读预留。Linux 仅核本地 |
| 排空 `Drained` | 每个 q 的目标对全部外部 r 确认 `returned = settled = T[r,q]`。本地与转交逐项都有终态，待发、未派发、未决 IO、未核待回责任、未释放借用和缺口均为 0。旧代只按 V1 完成停读前已取的工作或发布可恢复状态 | 不因超时清空队列。保护期间任一非预期损失均否决正常提交，业务拒绝和真实到期单列 |
| 封尾 `Seal → Frozen` | 全部方向及本地对账通过，封 F、H 和 D，并冻结到最后一次检查。没有新回调或待确认变更 | 任一缺口、实例变化或不可恢复状态均中止正常提交 |

**对账不重复计数。** 对同一执行身份从启用开始累计，以访问期固定，或使用有明确期初存量的等价差分。每一项有唯一接收序号，转交后建立到方向序号的对应。转交发布只结清发送端的保管责任。目标端另按方向记录实际结果。重启时禁止拼接两个身份的计数。

- 来源端取包总数 = 本地已结清 + 本地未结清 + 已发布转交 + 尚未发布待办。上游读取只走本地。每个接收序号只能归入一类。
- 每方向发布数 = 目标已结清 + 仍在环中或目标私有待办。已结清再分正常执行、已发布可迁移状态、明确策略拒绝、业务原截止到期和非预期损失。一个包产生多个动作须全部有归宿才可结清。
- 正常提交还须满足 `未结清 = 未发布 = 未知结果 = 0`、`非预期损失增量 = 0`。造成损失的满环、借用失败、待发过限、额度冻结、保护期活跃会话登记终拒、交接造成的超时或无法证明属于原策略的丢弃均属非预期。拒绝与自然到期需有规则或原期限证据。故障造成的不确定结果按异常恢复处理，不能报正常无损交接。

T 按外部来源与 q 表示已发布转交，本地路径单独对账，F 表示旧端登记操作，H 表示 Registry 资源变化，D 表示可恢复状态批次。四者独立。正常暂停只检查预分配矩阵、计数和有界尾部。取包数还须与各方向的原始接收序号核对。稳态只保留未结项、连续序号与有界缺口，已结清历史用单调累计值表示，测试阶段另采完整轨迹。内核丢包不在用户态收支等式内，须另测外部序号及队列溢出。

| 切换时数据位置 | 处置 |
| --- | --- |
| 客户端监听 socket 内尚未读 | 原组不动，停读后由内核排队。授权或回滚后主动调度收包，读到 WouldBlock 或预算耗尽后及时续跑。 |
| 旧 Worker 已读取的单包或批次 | 完成该批数据报的处理才允许 Frozen。Request 模式可把已接纳的未完整请求作为可恢复状态移交，不能遗留仅在旧进程中的重组数据。处理前来不及保存的包会随进程崩溃丢失。 |
| 旧接收者与 Owner 间的整包 | 仅由旧代目标处理到 T。提交前失败则在相同通道上继续，不重置游标。提交成功后无跨代转交残留。 |
| Datagram 已向上游发送成功 | 保留 A 和双向会话映射，发送即完成。若 A 随后可读，新代逐报文转发，既不等待也不重放。 |
| Request 已向上游发送、等待响应 | 移交 A 及已发布的请求关联项。候选提交前已验证并预留，新代在首次回调前完成私有恢复，按协议键匹配迟到响应并使用原决策。未匹配或过期时按模块约定处理，不得错投。 |
| 已进入上游内核队列的响应 | 旧代停读，候选持有相同 socket。授权后主动调度上游就绪检查，核对错误和原截止时间，不能依赖新报文触发。过期不误投。 |
| 旧 Worker 用户态待发 | 每会话 FIFO 并限制单流、Worker 总字节和等待时长。可写后重试整个数据报，切换前清空。若超时未清空则回滚，故障或强制停止时按原因计损。 |
| 暂停期间新增流和新报文 | 暂留在原内核队列。以首个实际处理它的活动配置创建新 Session。收到旧流报文时先查已有键。Request 模块继续区分旧请求续片和新请求。 |

UDP 不保证无损、去重或网络顺序。进程若在发送成功与发布业务状态之间退出，无法提供跨进程恰好一次语义。模块不能假设丢失的事务可由 Core 推断。暂停前后的本地 FIFO 只约束本机执行顺序，禁止发生两个执行者各自重发。
### 7.4　实例合并与跨通道删除证明

**唯一比较单位。** 批头包含 Master 实例、txn、listener、q、owner_epoch、生产者 incarnation、页代次和 d_seq。单项带物理槽、slot_version、session_id、socket_id 和 revision。批头归属与单项身份均相同才允许在可写组内取最大 revision。查找键 K、槽号和 FD 都不能单独用于合并。各 q 可复用同一物理槽的不同代次，因此各有独立位图。相邻 q 不得写同一页。

**高频更新。** 每次写入只改可写组。位图定位，稠密数组记录实例，私有活跃索引保存本批位置。重复修改原位更新。新增项仅追加一次。删除未封项可交换末项并同步修正反查。封批时分配连续 d_seq，Release 发布后禁止改写，后续变更只进另一组。确认与清位按完整身份和页代次匹配，旧 ACK 不能清掉新页。用非空字索引或稠密记录清理已触及项，切换不扫容量。默认 Datagram 不建立这套结构。

| 关闭时的状态 | 原端与候选各自的动作 |
| --- | --- |
| 仅在可写组 | 旧端先禁止后续可恢复写入，在同一串行步骤精确移除该实例，再进入不可逆 Closing。未发布的状态无需让下一批承担撤销。基线或 Add 已暴露的资源仍须 Del |
| 仍在封批 d | 每条封批项预留独立终态格。若 d 尚未确认，先把对应格标 Pending 并固定页版本，再发 Release / Cancel。可写组若也含该身份一并移除。封批原内容保持只读 |
| 资源确认先到 | Master 将 Del 序号和实例绑定，回执携带对应页与项。旧端把终态发布到独立格，候选撤销原资源后即可 Applied。无需等下一批或等待 Validated。延迟到达的脏项可用同一格验证注销 |
| 状态确认先到 | 已按活实例验证即可 Validated。若关闭已占用终态格，仍须保留格及页，直到对应资源证据完成。若关闭启动时本批已确认且没有待写格，后续删除只走资源流 |
| 不存在可用的 Del | 未发登记有明确 NeverSent 标记。已发未确认须查询 Master 的终拒或撤销结果。无 Del 仅核销资源侧，不解除第 6.7 节的待回责任或损失。删除发生在 B 之前须同时有精确基线缺席和资源终态证明。单凭未命中或槽复用不可销账 |

**回收判据。** 对已关闭实例，必须同时满足 `资源侧完成 ∧ validated[q] ≥ d ∧ 无 Pending 写者 ∧ 借用数为 0`。资源侧完成指该实例 `applied[q] ≥ del_seq` 并核过删除身份，或已核实的无 Del 终态。正常存活项仅需验证和解除借用。只有最后一个相关格满足条件，页才能提升代次并重用。资源 ACK 与状态 ACK 互不等待，只有回收等两者。未决格使用独立清理额度，不能依赖未封新批提供空间。确认丢失按原页原身份查询，超限中止候选。取消时先停发布，再取得所有映射访问者解除证明或退出证明。进程死亡走第 8.2 节，不冒充正常双确认。

**例子。** A 和 B 先后使用 K。A 的 revision 为 100，B 从 1 改到 2。A 尚未封批时先精确移除，已封批时由原批的终态格核销。B 的 revision 2 必须独立验证。即使先收到 Del(A)，确认旧页也绝不能清除 B 的变更。G3 接手时仍要从基线或状态批证明未完成 V1 请求及其规则可用，不能继承 G2 的历史成功标记。

### 7.5　暂停不撤回原取包凭证

**普通换代的两个入口。** 本地 `read_gate` 控制能否开始一次新接收，`tail_gate` 控制原来已经取出的有限工作。Pause 在事件循环安全点关监听和上游的 read_gate，冻结点前仅允许 tail_gate 处理名册内的原序号、有限收尾写、反向消费及登记。收齐各方向 T 后禁止再扩展该范围。Frozen 后两门均关。候选在提交前始终无业务权。

- **不改归属。** ArmFence、Pause、Frozen 和无故障 Abort 不发布 q 关闭或重开，不提升路由样本所依赖的 last_route_change、rx_epoch、owner_epoch、读许可、访问期、通道或池版本。第 4.5 节原凭证只证明发生过合法取包，不能越过关闭的 read_gate 再 recv。
- **原路恢复。** Abort 作废事务屏障，Resume 恢复原 Owner 的补给、原 FIFO、转交消费和上游。Master 核对原目标就绪，再以 ResumeReaders(txn) 重开已停的原读门。未停端幂等确认。已取未发布项使用原 s、`route_sample` 和本地序号，已发布未接纳项按原方向序号继续。均重验期限、删除与权限，不能为躲避检查改写版本。目标未结清就保留原条目，禁止从源重投。
- **真正失效。** Commit、Revoke、停止、访问期更换或真实删除优先于迟到 Resume。关闭相应入口，按旧方向终值核销，拒绝真实过期项或报告未知，不向新身份补发。只有匹配的当前撤销决议能开门。回滚期间真实故障转第 8.3 节。

## 08　异常、回滚与停止

```mermaid
stateDiagram-v2
    state "旧代服务" as Live
    state "候选预装与增量同步" as Stage
    state "设防、停读并清尾" as Freeze
    state "旧代冻结，候选无权" as Barrier
    state "取消候选并恢复旧代" as Abort
    state "归属决议已提交" as Commit
    state "新代服务，旧代清理" as Serving
    state "证明停权并核清 UDP" as Recover
    state "部分服务" as Partial
    state "停止 UDP 业务" as Stop
    [*] --> Live
    Live --> Stage
    Stage --> Freeze
    Freeze --> Barrier
    Stage --> Abort: 启动或同步失败
    Freeze --> Abort: 清尾超时
    Barrier --> Abort: 提交前检查失败
    Abort --> Live: 原端确认恢复
    Barrier --> Commit: 全部队列通过
    Commit --> Serving: 全员就绪
    Commit --> Partial: 缺员已隔离
    Partial --> Serving: 重装或补拉成功
    Partial --> Stage: 缺片已对账
    Live --> Recover: 执行者退出或撤权
    Freeze --> Recover: 未封尾即退出
    Commit --> Recover: 新执行者故障
    Recover --> Partial: 仅 UDP 进入 Parked
    Recover --> Serving: 重装或补拉获权
    Recover --> Live: 回滚后的旧代补拉
    Stage --> Stop: stop
    Barrier --> Stop: stop
    Serving --> Stop: stop
    Stop --> [*]
```

**可回滚的暂停。** 扩展 [src/process/master.rs:2051–2084](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L2051) 的 abort_pending。Master 记录 Abort 决议，取消候选任务和投递引用，对所有已跟踪的原身份发 Abort，对发过 ArmFence 或 Pause 的原身份发 Resume，包括尚未收到 Frozen 的队列。缺员维护者仅恢复维护。相同控制 FIFO 内用 txn 识别迟到的 Pause 或 Resume，旧身份从未换手时保留原 owner_epoch，已结束的 txn 不再生效。按第 7.5 节先恢复原执行者的补给、待发、上游、转交消费及定时检查。OwnerReady 后复核路由并发 ResumeReaders，沿用原许可，主动检查积压。Resume 对应 OwnerReady，ResumeReaders 对应 ReceiverReady，均带原 txn。Covered 单报，Master 汇总 Resumed。原本未停读者按相同版本确认，不重复启用。候选从未获得有效 Commit，可异步回收。未能确认原端恢复时报告降级，不能让第二人越权顶替。

Windows 回滚先恢复原 Owner 的消费、待办及上游事件，再允许已停读的原接收组恢复投递。原通道保留发布和消费进度，撤销只清除该事务的封尾标记。部分接收者尚未停读时，不得遗失其尾包。若某一端死亡，按第 6.5 节区分源、目标并归档不确定结果，再按第 8.1 节恢复。其他来源不能把旧身份的报文改投给补拉进程。

**跨通道回滚。** Seal(F) 在途时先收到 Abort 与 Resume，旧端恢复后在正常窗口内可以继续发 F+1，终态水位仍不能跨过未决 k。Master 继续按原 owner_epoch、op_seq 处理 F 及后续操作，保留去重表、结果与引用。仅废止该 txn 的封尾、冻结及校验权限。迟到的 Seal、Sealed、Frozen、Prepared 均不能重新封住 F+1。取消只读脏批须等候选解除引用，下一事务重新取基线。之前已发成功的业务数据禁止重发。

### 8.1　缺员、部分服务与无执行者的下一次换代

**同一套授权顺序。** 初次启动、整代提交、原进程重装与同代补拉都经历下列阶段。补拉沿用现有代际决议，创建独立 recovery_id，无须等待下一次 generation Commit。[现有子进程 Ready 分支](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1514) 只驱动通用 Activate。后续 Managed 必须独立确认安装、执行和接收。授权按 Master、监听、代、txn 或 recovery_id、slot、incarnation、access_epoch、角色、作用范围和单调 grant_version 绑定。撤权版本优先于迟到的授权、重复 Commit 和旧 Resume。

| 阶段 | 进入条件与动作 | 许可边界 |
| --- | --- | --- |
| Installed | 恢复资源与私有索引。受影响的两端各自安装一次通道、借用权限和唤醒目标。核对共同版本。整代换代另等 Prepared 和提交决议 | 仅准备，禁止业务 IO。不得等待 OwnerReady 才安装 |
| OwnerGrant | Master 先发布执行身份和新的 owner_epoch，保持目标 q 的客户端路由关闭。已完成安装和恢复证明的目标收到指向该版本的执行许可 | 可启用该 q 上游、原监听回包和转交消费。主动检查 A 的缓存响应，按原期限处理。尚无公共监听新读权 |
| OwnerReady | 确认执行许可和端点批次已生效，核对原会话与目录，实际启用兴趣、恢复消费并启动首轮检查。回执带精确 q 集合 | 不等待读许可、全表扫描或新客户端包。上游 A 可在此时处理已到的 Response 1 |
| 路由开放 | Master 一次发布已就绪集合、禁用集合和版本。恢复单 q 只动对应方向。未查明身份保持 Isolating，不向它发包 | 已排除旧代读权且同代故障 q 已封住时，允许其他已证实安全的方向按第 8.3 节先服务。不能把未知者视作已停权 |
| ReceiverGrant → ReceiverReady | 仅对已安装、获准的读者发送，读者核对目录、打开监听并实际进行首次非阻塞检查后单独回执。无 q 的纯读者同样执行 | 允许首次检查返回 WouldBlock。不能用某次恰好没有报文认定失联。实际成功收包另作多进程验收 |
| Covered → Serving | Owner 按 q 单报 Covered，与读者回执无先后依赖。Master 收齐所需角色就绪、首轮覆盖和原期限核验后汇总 Serving。回滚另汇总 Resumed | Windows 每项纳入本轮检查或有合法删除证明。Linux 按第 9.1 节激活每个子入口并主动首轮取就绪，追踪预算未尽的续跑和已知积压，无需遍历空闲 FD。缺员报 PartialServing，零有效读者或零可用 q 明确不可用 |

**隔离和维护的三个阶段。**

| 状态 | 可以做的事情 | 禁止动作与退出条件 |
| --- | --- | --- |
| Isolating · 原身份不确定 | 关闭相关 q 的路由，发布递增撤权版本，按身份发 Revoke。读权、执行权分别核实安全点和 Stopped，或取得 OS 退出证明。活源封尾并核销迟到发布，独立健康方向继续 | 未确认撤权不重派。新 PID 占用同槽须原进程已回收。活进程执行第 8.3 节。未证明停读的旧代不能与新接收代重叠。超时不会自动变成不可用证明 |
| PartialServing · 缺员已隔离 | 发布就绪 q 位图、明确不可用 q、健康接收 PID 与版本。仍获权的健康读者继续直收，命中不可用 q 整包拒绝，记 `unavailable_q_drop`，健康 q 正常处理 | 不重哈希、不建第二个上游、不跨代回送。若健康读者或可用 q 为零，标记该监听不可用。降级期不计为正常换代或多进程直收通过 |
| Parked · 无业务执行者 | Master 确认无在途授权、旧引用与残余方向已核清，指定唯一维护身份。已托管的未到期 A 仍保留。维护者按预算只做过期、关闭和对账 | 不收发、不回调、不能冒充旧 Worker 回复 Frozen。重装、补拉、维护和候选不得同时变更同一分片 |

**从降级状态发起换代。** 只有在准备前已明确发布不可用并已对账的 q，才允许按原禁用清单记录拒绝。其损失在全监听统计中保留，不能计为正常无损切换。健康集合的损失门槛保持为 0，若新增不可用 q、清单变化或出现未核销尾包，立即中止本次准备。恢复报告分别给出原健康集合的连续性、原缺员集合的缺口与重新服务时间。

**按进程恢复，逐 q 开放。** 例如 P=8、W=4，同一 slot 承担 q0 与 q4。补拉前锁定该 slot 负责的全部 q，停止并核销维护动作，对账原连接与租约。按新访问期为每个进程对一次安装通知和方向表，按 q 独立初始化各自的环。新源使用清算后的新池版本。健康源只更新指向新目标的方向及借用权，其他借用、源池版本与游标保持不变。各 q 可分批获权，恢复 q4 时不能重置已承载 q0 的环、结清窗口和保底。新增读者另发 ReceiverGrant，健康读者不重复初始化。分流前曾被挂起的包仍按第 4.5 节检查原样本。

**缺员状态再 reload。** 已隔离且稳定的 Parked 分片允许进入准备。先阻止并发补拉，暂停维护写入，结清清理批次和 Del，锁定维护 epoch 与集合。准备阶段完整核对 Registry、会话、原期限、租约、引用及可恢复扩展，保留原截止，禁止延长有效期。未完成清理或缺少证据则拒绝开始。维护冻结有独立字节和时间上限，逾期取消并恢复维护。

Master 为该 q 出具 `ParkedSeal(txn,q,maintenance_epoch,F,H,D)`，F 是已对账的终态登记边界，H 是最终集合边界，D 是经完整核对的只读基线之后的空增量 0。无未决业务端点时此证明替代旧 Frozen 和 Sealed，候选仍需逐条验证、Applied(H) 和 Prepared(H,D)。只把真正可读写的身份列入停读名册，维护者不伪造 T。恢复前再次检查原截止，过期的先关闭。确认已停维护并撤回维护权后才发 OwnerGrant，取消只复原维护，不唤醒已死 Owner。交接期间身份新近死亡须中止原正常交接，重新对账并重建基线。

### 8.2　退出证明、回收与超时

**死亡证明与对账。** [src/module.rs:61–67](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/module.rs#L61)、[src/process/master.rs:2085–2138](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L2085) 已给出退出证据。只接受 OS 确认退出或对应 `reaped[slot] ≥ incarnation`，不能用 PID、未见 peer、管道 EOF、超时或发出 kill 当作执行已结束。确认后冻结该身份的输入，按旧身份有界接收通道残留并关闭通道，完成已交付注册或明确放弃未确认项。由被授权的恢复任务独占修复该队列的元数据，此时仍无业务 IO。缺少 Frozen 时必须做完整对账，必要时按片扫描共享槽，不能沿用正常快速路径的 H。已确认 Frozen 后原端死亡仍须核验该事务的 Seal、通道残留与退出身份，不能使用旧事务回执。

| 事件 | 行为与可恢复边界 |
| --- | --- |
| 旧代死在创建或最后增量之前 | 以已发布的共享记录和 Master 实有 socket 的交集为恢复起点。已入表但 ACK 未达可补为已登记。未入表且无法从残留通道导入的 Pending、Creating 释放并计损。Closing 或已删除的记录优先完成关闭，孤立 FD 关净。缺失托管副本的活动记录隔离并计损，禁止悄悄重新 bind。 |
| reload 中旧执行者死亡 | 取消受影响的正常切换，按未提交故障处理。涉及队列进入 Recovering，禁止原代补拉与候选同时获权。确认停权及退出后独占对账，按现有 active 的补拉策略恢复或转 Parked。后续交接重新建立边界。 |
| 新 Worker 启动失败、恢复失败、增量缺口 | 尚未提交则关闭候选视图并让原端继续。单会话操作错误独立 NACK，已承诺连续的存量 socket 无法恢复时可以拒绝该次 reload，不终止健康旧代。 |
| 提交后授权丢失、执行者故障 | 同版本查证或重发，不续期。受影响身份先撤权并在第 8.3 节核清访问。无法确认时不得重派，无权重新激活冻结旧代。 |
| 重试耗尽或禁用补拉 | 活进程凭完整解除证明、死亡进程凭退出证明，均须对账后进入 Parked。已核实的部分服务、暂时隔离和未解除引用分别记录。保留未到期 A，允许下一次兼容 reload 恢复。 |
| 持锁进程死亡、分片损坏 | 依第 04 节恢复。隔离片上的 IO 一并停止，确认不再有执行者后释放关联资源并报告。进程退出通知本身不强行解锁。 |
| 登记拥塞、FD 或端口耗尽、容量不足 | 预占前仅拒绝新建，预留控制和清理额度。独立测量真实创建失败所致同桶误拒和内核丢包。候选恢复预算不足则拒绝或回滚，不占用原代已有资源。 |
| 连续 reload、配置不变 | 保留 `reload-if-changed` 的跳过条件。只允许一个在途事务。新一轮须已汇总 Serving 或回滚完成的 Resumed，或健康集合已全部就绪且所有缺片均稳定 Parked。授权及计时器未收口、首轮未覆盖、尚在重装或清理、缺少第 6.5 节复用证明时均 busy。仅余 TCP / QUIC 排空可按排空代数策略换代。 |
| reload 中 stop | stop 优先。提交前取消候选，旧代进入停止流程，不再开新会话。提交后由已提交身份停止，禁止旧代复活。优雅停止只处理有界在途和待发，之后批量关闭。快速停止沿用 terminate 和 OS 回收，不承诺保留会话。 |

**时限不得混用。** `startup_timeout_ms` 继续约束整代启动，分批 spawn、恢复、Activated 和提交前交接必须共用剩余时间，补拉需保留独立启动计时直到真正准备完毕。发 ArmFence 之前还要通过下述预算检查。`drain_timeout_ms` 从 retire 开始，0 保留无限优雅排空语义，UDP 不依赖该期限释放会话。`kill_timeout_ms` 按平台实现处理终止升级，Linux TERM 后 KILL，Windows 现有路径直接终止。`max_draining_generations` 和 `draining_overflow` 继续执行拒绝或终止最老代，等 reap 才释放名额。已被 TerminateOldest 终止的旧排空代无法回滚。依据见 [src/config.rs:49–90](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/config.rs#L49)、[src/process/master.rs:1713–1747](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1713)、[src/process/master.rs:1995–2010](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1995) 和 [src/process/master.rs:2195–2218](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L2195)。

`drain_timeout_ms` 的[当前默认值](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/config.rs#L80) 为 0，[示例](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/examples/maia.toml#L63) 为 5000 ms。[退役路径](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L2003) 使用退役代配置。会话 idle、请求截止和进程排空互相独立，换代不重算。

**同一个停读预算。** 交接前预检尾部条数、最慢方向、预计授权和回滚路径。正常服务阶段不因候选提前暂停。用统一单调时钟，Master 在发第一条 ArmFence 之前取 t0，若发现更早的交接限读则回溯计量并中止。任一监听超限即否决整代提交。

- `end = min(startup_deadline, t0 + timeout_ms)`。从 t0 起覆盖设防、停读、T/F/H/D、决议以及成功或回滚后的实际复读。Pause、重复消息和 Commit 不重新起算。
- `reserve = max(resume_reserve_ms, 经验证的原代复读预算, 经验证的新代授权及首轮检查预算)`，两条路径互斥。`decide_by = end − reserve`。若初始余量不足或无法在最早尾包期限前处理，禁止设防。正式承诺需有验证数据，原型可记录试验预算。
- 任一时刻预计清尾无法在决定点之前完成，立即 Abort。到 decide_by 仍未提交也必须 Abort，无须等全员 Armed。发生无法保护的尾包、待办可能过期或需提前退出时，旧端同步锁存失败，并在 Frozen 中拒绝确认。决议前复核全部失败标志及撤销请求，不能依赖跨通道通知及时抵达。交接消耗不得覆盖复读预留。
- 例如总额 500 ms、预留 120 ms，启动余额充足时至多用 380 ms 做提交前工作。若 t0 后第 20 ms 旧读者因尾位紧张停读，立即请求撤销。即使另一端始终未 Armed，最迟在第 380 ms 进入撤销，目标在第 500 ms 前确认实际复读。
- 到 end 尚未恢复，记录 `handoff_deadline_miss`、受影响 q、监听、起止时间和实测内核损失。提交前继续恢复旧代，提交后只向前恢复。超限的事务不得记为连续性验收通过。系统调度、进程失联及内核溢出都可能让实际停读超过预算。

**独立恢复计时。** [目前 Activated 处理](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L1525) 会撤销子进程启动计时，[启动超时分支](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L2230) 也只处理未激活身份。因此还需要独立的故障恢复计时器。它不延长上面的连续性预算。

| 时间限制 | 启动与处置 |
| --- | --- |
| 整体恢复 `serving_timeout_ms` | 从 Commit、同代新进程 Activated、原 PID 重装尝试建立或首次 Resume 起算，各自只设一次。到期锁存本次未恢复的角色和分片并报告降级。不能重置连续性上限或把整体迟到推定为个人失联 |
| 单角色 `role_ack_timeout_ms` | 在 [send_control 成功](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L603) 的统一出口记录首次送达通道的时间 t，独立截止为 `t + role_ack_timeout_ms`。入队、WouldBlock、同版本重发均不启动或延长窗口。超时先查证同一命令是否执行，未核实不改派 |
| 等待依赖 | 依赖未满足、尚未发命令的角色不启动角色计时。发送前阻塞记控制通道问题。OwnerReady、ReceiverReady 分别停止角色计时。Covered 由覆盖预算和整体时限衡量。健康者无需代替他人承担超时 |
| 查证与处置上限 | 首次角色到期后最多一次同版查证，查证截止固定为首次角色截止加一个 role_ack_timeout_ms。查证不能续原角色期限，成功仍保留原有超限记录。未核实转隔离和撤权，处置耗尽维持隔离并告警，缺安全证据不回收 |

**排队与迟到。** Outbox 保留身份、访问期、命令、版本、作用域、事务或恢复编号及首次发送事实。包括 [入队触发的内部 flush](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L585) 在内，每次真正发送前复核有效性。仅从未交给传输层且可证明不会再发的失效命令可撤出队列并退费。结果不明一律视为可能已执行。整体超时时取消尚未送出的过期授权，先前已送出的命令继续查证。禁止旧帧跨新尝试激活。真实撤权、清理与停止消息不得随旧授权一起丢弃。定时器参照 [现有重启校验](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L2278)，同时匹配 timer ID、作用域、访问期及命令版本。

**临界时刻。** 若 t=1,999 ms 才送出 ReceiverGrant，整体 2,000 ms 时只报超限。2,001 ms 的有效回执仍被接纳，已发生的超限不撤销。未收到回执则到 2,079 ms 才触发独立查证，最晚 2,159 ms 进入隔离。若到 2,000 ms 依然仅在队列中，先证实未发并失效，对尚未生效的新授权才可另用 recovery_id 重试。尚未发出的普通回滚开门命令仍须完成，可更换查证编号重排，保持原 Abort 决议、原 txn 和原取包凭证。不得把原端遗留在停读状态。已经确认的健康角色继续工作。原授权不明时不得启动相冲突的尝试。覆盖慢单独报告，不得把聚合 Serving 缺失当作所有读者失联。

### 8.3　进程存活时独立撤销和重装 UDP

**入口与范围。** 以「监听、进程、访问期」为一次完整的访问范围。只有回执丢失先查证。若已决定撤权，则封闭该进程在本监听的全部生产、借用、读者及执行角色，包括同槽 q0、q4。其他监听和 TCP 继续运行。不得使用 [会触发全局 quiesce 的 Quit](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/worker.rs#L530) 模拟局部撤权。

```mermaid
flowchart TD
    X["命令状态未知"] --> Y{"同版查证"}
    Y -->|有效且未撤权| OK["继续当前访问期"]
    Y -->|无法确认| I["Isolating · 封路并撤权"]
    I -->|活体双角色 Stopped| L["仅核旧账 · 解除借用和副本"]
    I -->|确认 OS 退出| D["核查残留 · 死源整池证明"]
    L --> C{"访问与引用已核清"}
    D --> C
    C -->|否| B["保持隔离 · busy · 有界查证"]
    B -->|补齐证明| C
    C -->|是| P["Parked · 保留未到期 A"]
    P -->|原 PID 可用| A["新访问期 · 原进程重装"]
    P -->|已回收且允许补拉| F["新进程及新访问期"]
    P -->|停用恢复| G["维护或下一次兼容换代"]
    A --> T["Installed 后分角色授权"]
    F --> T
```

1. **隔离。** Master 提升撤权版本，关闭受影响 q 与来源的方向并清除其读许可，通知所有相关来源封尾。最后一次检查后仍可能发生一次迟到发布。由各生产者停发后报告方向终值，死亡源按第 6.5 节取终值，不能只看路由已关闭。
2. **停止业务。** 读者与 Owner 在安全点分别确认 Stopped，包含本地最后取包序号、每个 q 的 `(q, owner_epoch, Fq)` 操作水位（含零项）及未决 IO 清单。未持有的角色凭从未授予或已解除的记录证明。停止新 IO、业务写、回调、续期和重试。停权只留下核销原责任、查询、清理旧引用的有限权限。已发成功不重放，未结业务有明确终态或记未知损失。不得为仍活跃的 A 发逻辑 Release。
3. **解除访问。** 对每个相关方向核终值，取两端 DetachAck 或相应退出证明。源存活逐项核实全部借用，包括其他进程仍持有的块。源已死亡才可用整池作废。先向 Master 移交未核登记、传递 ID 与旧引用账。对 Stopped 的旧访问期由清算者在 Fq 范围内按第 6.7 节原位裁决，不能等旧端再发起业务重试。注销私有事件、定时、待办、旧批次与回调，关闭 Worker 的业务副本，保留 Master 托管引用。移除旧读兴趣并确认监听副本已关闭或仅由 Core 封存、不可 IO。控制通道及私有退役回执可留存。未核实的句柄不能按已关闭处理。
4. **独占清算。** 旧权确定消失后，唯一恢复任务核实 Registry、共享会话、待核登记、租约与实际副本。按第 8.2 节处置 Pending、Closing、未决交付和缺失资源，核实未到期 A 的可恢复集合。签发 `AccessRetired(listener,slot,incarnation,access_epoch,终值及证明摘要)` 前必须具备上述逐项证据。摘要不替代证明。仅 Stopped、仅 DetachAck、仅 kill 或超时均不够。原进程仍存活也可凭完整证明把 UDP 交给唯一维护者并进入 Parked。
5. **恢复出口。** 若原 PID 健康且允许恢复，锁定全部相关 q，停止维护并清算，用新 recovery_id 和 access_epoch 重装，导入同一 A，重建私有事件、方向、池与通知版本。原 PID 不变也不得重放一次性导入记录。逐 q 执行 Installed、OwnerGrant、OwnerReady，再开放已就绪 q 并独立授读。补回 q4 不能重建 q0。若换 PID，则须 [原进程已回收](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L2133) 且[槽可复用](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L2289)。禁止伪造退出或替换仍在提供 TCP 服务的进程。
6. **重装失败与上限。** 原 PID 每次故障最多一次自动重装，服从全局重试禁用和次数余量，失败已部分授权时先撤权，未授权也要撤销预装引用。完整核清后保持 Parked 并报告，不循环自启。新进程补拉沿用现有退避与上限。禁自动恢复时不区分活体与已死，核清后均能进入下一次兼容换代。撤权或 Detach 超限先按第 8.2 节查证，无法证明保持隔离和 busy，只有明确选择进程故障处置才终止整个进程并报告 TCP 影响。

**健康读者的提前恢复。** 已证明前代所有接收者 Frozen、Stopped 或退出，新代某 q 仍在 Isolating 时，Master 可以先公布暂时禁止投递的 q 及原因，仅给已安装、目标已就绪且方向安全的同代健康读者发读许可。命中禁用 q 按故障窗口计损，不改投、不重建。未查明的角色仍可能执行旧调用，不重授该 q，不复用其方向，不签 ParkedSeal。若连前代读权也未证实解除，则不得开始新代读取。只有确定隔离后才汇总稳定 PartialServing，未知期间单列受阻范围、实际可用路径和全监听空窗，均不能计正常成功。

## 09　事件恢复与规模成本

### 9.1　Linux 事件设计

| 选择 | 准备与切换成本 | 主要风险 |
| --- | --- | --- |
| 候选一次性向主 epoll 加入全部上游 | 每个 Worker O(Nᵢ) 注册。若先禁读再逐条 MOD，暂停段仍 O(Nᵢ) | 影响 Ready、控制和硬时限，预先启用读兴趣会使候选反复空醒 |
| 向主 epoll 分批注册 | 每批有界，总量仍为 N。激活若仍逐条改兴趣，问题依旧 | 与 TCP/TLS 共用事件预算，旧事件和 ET 边沿处理复杂 |
| **每 Worker 私有、按队列划分的 UDP 子 epoll，分批预装** | 准备期 N 次 ADD，父 poller 仅管理队列入口，切换只改 O(Q) 个入口 | 多一层等待与额外 Q 个 FD，需要公平轮转和嵌套支持验证 |
| 跨代保留专用 epoll | 理想情况下减少 ADD，但仍需拿到每个上游 FD | epoll 注册键含原 FD 数字与打开文件描述，异进程副本不保证同编号。遗留事件、旧进程已取走的 ready 批和未读尽的边沿都可能破坏交接 |

**首选第三项。** 仍在同一个 Worker 线程。每队列一个私有子 epoll，用水平触发监控已连接上游。预装时在子 epoll 注册读兴趣，父 epoll 对子 epoll FD 预注册但关闭入口，不调用子 epoll_wait，不读数据、不查会清除的 socket 错误、不改共享选项。预检嵌套、watch 额度及父入口可用性。父入口 token 与普通网络事件隔离。授权后开启入口，主动以零超时轮询子表和监听，处理 pending write 及已到期提示。无需遍历全部空闲 FD。按队列轮转，读到 WouldBlock 或消费完单轮预算，未耗尽就绪保留 continuation。只有写阻塞才订阅可写，队列清空后撤销。

暂停时先停父入口和监听兴趣，丢弃尚未执行的旧 readiness 提示，已读出的整包仍须清尾。可写清尾使用受控的本地待发清单或仅写等待，不恢复业务读。恢复时主动检查，防止没有新边沿。就绪数据只存不复用的局部 u64 token，查表再次匹配逻辑 ID、epoch 和槽代次。已取事件与授权消息同轮时控制先行。单条取消先 `EPOLL_CTL_DEL` 再关 FD，整体移交可先移除父入口并销毁私有子 epoll，再分批关闭旧副本。仅 close 一个副本可能因 Master 仍有引用而保留旧 watch。依据见 [epoll(7)](https://man7.org/linux/man-pages/man7/epoll.7.html) 与 [src/net/datagram.rs:139–155](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/net/datagram.rs#L139)。

候选待机时，内核仍可能把曾经就绪但已被旧代读空的条目放进子 epoll 的就绪列表。**O(Q) 只描述授权入口的调用数量**，第一次等待的内核重新检查、热点积压和超时堆积可能随 N 增长。单列“授予至首次有效收发”和“首次子表扫描”分布。若嵌套不受支持，可在准备阶段验证过的独立轮询方案上另作评审，不能上线后默默回退到无界轮询。

### 9.2　Master 与 fork 的成本模型

记 N 为已托管会话数，W 为本次创建的 Worker 数，Nᵢ 为各自接管数，Q 为总队列数，D 为 Master 活跃 FD 的编号跨度，Δ 为准备期内的增删数。下列是**资源模型，没有实测耗时**。

- **稳态。** 只有 N 个上游内核 socket，通常为 Master 和活动 Worker 各 N 个引用。Master 无上游 poll watch，也无每包 IPC。新建速率 λ、释放速率 μ 时，业务带来的 Master 工作量与 λ+μ 相关。批量降低消息数，无法消除每 FD 的安装、校验、索引与 close。用 `ρ ≈ λ·c_add + μ·c_del + batches/s·c_frame + c_supervisor` 估算单核利用率，各项 c 使用测得的 CPU 秒。接近饱和时 ACK 尾延迟和 Pending 会先暴涨。必须同时测高新建率、定时集中到期和慢候选。
- **fork。** [Linux v6.12 的 dup_fd](https://github.com/torvalds/linux/blob/v6.12/fs/file.c#L280-L359) 按有效表跨度复制位图和指针，对非空项获取引用。另有 [fork](https://man7.org/linux/man-pages/man2/fork.2.html) 的页表复制、进程构建和后续写时复制成本。W 个候选约有 O(W·D) 表遍历和 O(W·N) 引用获取，清理约 (W−1)N 个无关上游引用。`FD_CLOEXEC` 无法帮无 exec 的 fork 清理。仅把传递方案改为 SCM_RIGHTS 不能消除继承成本。
- **引用峰值。** 忽略增量、额外传输和其他协议，候选未清理的上界约 `(W+2)N`，完成筛选但旧代未退出约 3N，回收后约 2N。它们是跨进程 FD 引用合计，不能据此把内核 socket 缓冲或用户态 RSS 乘同样的倍数。预装期间上游 watch 约 2N，另需按 UID 预留 `max_user_watches`，以及 listener、TCP 和子 epoll。
- **实现取舍。** Master 维护按队列可遍历的紧凑私有 FD 目录，避免给每个候选在父进程额外 try_clone 全集、重复排序或深拷贝。child 在降权、启动日志线程及模块前把所分配 FD 的所有权一次性移入本地结构，关其余注册通道、旧快照与日志中的额外引用。不得对同一 FD 既手动关闭又 RAII 析构。候选不写入继承的全量 Master 哈希表，尽量把大目录放在可整体释放的私有分配中，避免长期钉住旧 COW 页。[src/process/master.rs:47–56](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/master.rs#L47) 的排序去重适用于小清单，不宜未经评估扩到百万项。
- **优化候选。** 对连续且明确全属待关集合的区间测试 [close_range](https://man7.org/linux/man-pages/man2/close_range.2.html)，不支持则逐个关闭。稀疏 FD 可能没有收益，禁止覆盖控制端、日志或选中 socket。按每轮一个或少量 fork 控制并发峰值，记录单次 fork 无法被事件循环抢占的停顿。任何路径都需检查 [src/process/policy.rs:82–105](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/policy.rs#L82) 的 Worker 限额以及子进程继承的虚拟地址空间。
- **恢复与扫描。** 正常恢复由 Master 目录直达 N 个共享槽和 N 次注册，分片散列及到期桶预期线性，若改用逐条堆插入则 O(N log N)，宜批量建堆。尽量避免 W 次全表扫描。异常接管才允许按容量分批扫表。持续编辑引起的 Δ、删除引用、日志字节要显式限额。Windows 不承担 fork 成本，每次重载均有 O(N) 定向导入，完整 WSAPoll 等待还可能随 Nᵢ 线性增加。

### 9.3　四档规模的算术示例

假设 W=8，每会话一个上游，所有会话在准备时一直存活。假设每物理槽含双副本等共 512 B，仅用于估算。实际结构宽度由扩展长度、对齐、桶、原子区和锁决定，需以最终布局校验为准。第 10 节并发 Probe 的两份 256 B 扩展本身已占 512 B，不能直接沿用这张表估计完整槽宽。实际单槽预算至少另加两份固定记录、发布字和对齐，按锁分片另计桶、锁与索引。

| 会话 N | Master 额外 FD | 8 次 fork 继承引用合计 | 无关引用待关 | 新增上游 ADD | 512 B/槽净容量 | 每侧至少需源 IP 数¹ |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 10,000 | 80,000 | 70,000 | 10,000 | 4.88 MiB | 1 |
| 100,000 | 100,000 | 800,000 | 700,000 | 100,000 | 48.83 MiB | 4 |
| 300,000 | 300,000 | 2,400,000 | 2,100,000 | 300,000 | 146.48 MiB | 11 |
| 500,000 | 500,000 | 4,000,000 | 3,500,000 | 500,000 | 244.14 MiB | 18 |

¹ 仅举例。对单一目的端点、每条流独立本地端口，假定每个显式绑定的源地址实际有 28,232 个可用端口，则为 `ceil(N / 28232)`。预留端口、已占用端口、双栈、通配绑定、NAT 和路由会进一步压缩容量。需分别准备发压机客户端和 Maia 出站的可路由源地址池，固定每流实际绑定的源 IP，不能只增加客户端数量。计算依据见 [Linux IP 参数](https://www.kernel.org/doc/html/latest/networking/ip-sysctl.html#ip-variables) 和 [udp(7)](https://man7.org/linux/man-pages/man7/udp.7.html)。Windows 按实际动态端口段重新算。50 万条会话在两 Worker 缩容时平均每人约 25 万条，还要检查实际偏斜。

**快照对 Master 的影响。** 即使稳态 CPU 很低，连续 fork 也可能让注册流短时无人接收。设某 Worker 每秒新增 λᵢ 个会话，Master 最长无法处理注册的间隔为 T 秒，则仅这段间隔就可能新增约 λᵢT 个未确认项，另加初始积压和突发量。必须用实测最长间隔、超时和内存预算校验窗口。若单次 fork 已超出控制响应预算，分轮启动只能缩短连续停顿，不能解决单次停顿。此时应下调认证容量，另行评审注册资源的进程布局，不能给生产环境承诺 50 万会话。

**预检分层。** Master 需要现有监听和控制开销、目标 N、两代控制和注册通道、重开日志、预 fork 临时引用、接收一批 FD 及故障余量。已计入当前打开数的托管 FD 不重复加。Worker 以实际分配的各 q 存量及允许新增额度为准，加 TCP、监听、事件、通道和临时接收额。检查 NOFILE 可分配编号空间、在途限制、可用内存、地址空间、内核 socket 缓冲与系统文件表。将高代价的 `/proc/self/fd` 全量统计限制到预检和低频诊断，稳态按事件记账。在停止旧排空代前做一次，spawn 前及最后提交前核对变化。资源不足时只拒绝新建或候选。

### 9.4　Windows 转交的成本与容量选择

**先算实际环数。** Wmax 为计划接收者上限，W 为本代名册宽度，Q 为 Windows 逻辑归属分片数（即 P）。已分配的方向上限为 `Q × (Wmax−1)`，本代使用 `Q × (W−1)`。Wmax=Q=8 时活跃方向在 4→8→2→4 间为 24→56→8→24，内存映射按 56 固定。实际 slot 缺员不压缩方向。Wmax=1 的单读者基线不用转交空间，不能作为 Windows 并行验收。

以两组空间、每方向 L 个 192 B 描述符、256 B 游标、每块 16 B 标签估算。每源三档块数依次为 S、M、G，大小 2、8、64 KiB。这里的 S 仅在本节指小块数。两组转交净字节为

`2 × [Wmax × (2064S + 8208M + 65552G) + Q × (Wmax−1) × (192L + 256)]`

- **每个来源的下界。** 均匀轮转时最多有 `E = Q − floor(Q/Wmax)` 个外部 q。计划使用其他映射时按所有允许布局逐源求最大值。S、M、G 分别至少 E，私有转交待办至少 `E × 65,536 B`，每方向至少一个条目和一个最大包字节额度。总进程上限覆盖所有本地消费、发送、控制、接收及外部保底。多监听不能重复承诺同一缓冲。保底是一个可占位置，不能保证持续满速。
- **额外计费。** 共享头、对齐、借出账、唤醒位、完成位图、逐项结果、回收证明和异步副本另算。L=160、窗口同深时仅每方向 3 个 64 位缺口字，两组 56 个方向共 2,688 B。计数和身份检查在任一版本用尽前停止复用。
- **降低稳态成本。** 代内固定方向偏移，空闲 q 无业务扫描任务。来源只查待归还位和到期目录，目标批量消费后一次发布连续水位，首包、授信转换和短批截止及时通知。等待前仍复核共享游标，不能依赖通知一定到达。预留和实占分账，冷页可分批初始化，恢复所必需的页须在准备期预触及并核实预算，不能把首次缺页成本留给提交后。

**用最长归还间隔选深度。** 每方向 L 至少覆盖从发布到额度可再次使用期间的峰值到达量加突发，按返回和完成两个窗口中更慢者核对。每源每档的块数至少覆盖所有目标同时未归还的该档峰值，还需检查单目标借用上限与保底。实测接收 PID × Owner PID × q × 包长矩阵，分别取分位数、最差连续窗口和突发。不能拿平均唤醒延迟替代最长持有时间。

以总入站 100 万包/秒、W=Q=8、间隔 1 ms 推算。独立均匀时需转交 87.5%，每外部方向平均 15.625 包，每源总转交约 109.4 包。单热点 Owner 且接收均匀时，任一外部来源约 125 包，旧版 4 槽只覆盖约 32 µs。若一个来源包揽所有接收且都发给另一进程，可达 1,000 包。160 个描述符仅是前两种小包负荷的试验起点，不能覆盖所有偏斜。持续到达超过消费能力时，任何有限池最终都会满。

**每包工作量。** 1,200 B、上述均匀流量下，仅转交有效载荷写入就约 1,001 MiB/s，尚未算读侧及内核复制。私有接收缓冲复用，本地命中不进环，远端只拷贝有效长度一次，消费端同步借读。不得逐包清零 64 KiB、创建管道或逐包 ACK。记录直接处理、一次复制、异步另存各自的包数和字节。对热点源测试分档单目标配额、慢端隔离和反向授信保留量。

**选择档位。** 下表均取 Wmax=Q=8，比较相同头部假设。每个进程另有 8 个 64 KiB 接收位。R4 私有未发布池为每源 448 KiB，双代满编时接收位及待办合计 15 MiB。R3 对照的私有待办只有 256 KiB，无法为 7 个外部 q 同时保底。净额均不含上面列出的附加项。

| 档位 | L | 每源小 / 中 / 大 | 两组共享 | 加两代私有 | 使用条件 |
| --- | ---: | ---: | ---: | ---: | --- |
| R3 对照 | 160 | 256 / 16 / 4 | 17.38 MiB | 29.38 MiB | 仅作历史对照，达不到逐 q 保底 |
| R4 短等待 | 80 | 160 / 16 / 7 | 15.71 MiB | 30.71 MiB | 单方向 125,000 包/秒时描述符仅覆盖 640 µs，尚未留突发 |
| **R4 均衡试验组** | 160 | 160 / 16 / 7 | **17.35 MiB** | **32.35 MiB** | 第 10 节示例，换取每方向一个大包位置，小包峰值须复测 |
| 小包突发 | 160 | 256 / 16 / 7 | 20.38 MiB | 35.38 MiB | 恢复 256 个小包位置 |
| 中包突发 | 160 | 256 / 128 / 7 | 34.40 MiB | 49.40 MiB | 检查 8 KiB 包集中到达与载荷复制预算 |
| 同大包数 | 160 | 256 / 16 / 28 | 41.38 MiB | 56.38 MiB | 与旧整包设计每源 28 个大包对齐，再核方向限额 |

**与旧布局对照。** 旧整包槽仅载荷和原头部的下界为 `2 × Wmax × (Wmax−1) × 4 × 65,664 B`。Wmax=8 时为 28.05 MiB。R4 均衡组的共享净额近似 R3，但两代私有池多 3 MiB，且小块数减少，不能宣称同负载下一定节省。Wmax=8、Q=16 时有 112 个方向、E=14。若取 L=160、256/16/14 和每源 896 KiB 待办，两组共享约 30.69 MiB。把 Q 提高到 16 却仍用 7 个大块应在预检时拒绝。

**按最慢窗口验算。** 每个方向至少覆盖其归还与业务结清中更慢一段的实际峰值及突发。每源每档按同时借出量加其他方向不可挪用的底额验算，其他 q 未用的保底不能算成热点余量。例中单热方向最多取得 154 个小块，L=160，若高水位按 75% 停止新增共享借用，先碰到的阈值可能更低。最慢归还、额度回升、等待唤醒及真实突发都须纳入实测。

每源平均转交 109,375 包/秒且全部为 8 KiB 时，均衡组 16 个中块与各方向最多 8 个私有待办合计至多 72 包，约 0.658 ms。此为均匀分布、无归还、仅按本档、私有空间全空时的理想上限，未计内核及临时收包位。R3 对照只有 48 包，约 0.439 ms。1 ms 复查和 2 ms 待办期限都不能替代突发容量。冷端检查也会占用事件循环，达不到时调整池、复查与认证负载，不能覆盖未归还的块。

### 9.5　共享布局、换代峰值和准入

**每条会话的成本分开核算。** Datagram 默认没有请求扩展。Request Probe 两个 256 B 副本在 16,384 槽时另需 8 MiB，在 50 万槽时另需 244.14 MiB。若实测整槽为 1 KiB，则 50 万槽净额为 488.28 MiB，已经包含扩展。按实际物理槽数计算一次。共享区另计哈希桶、锁、发布字、删除墓碑、租约、双批索引、片段、归属、每监听两组转交区、其他模块和对齐。私有内存按活动、候选及仍存活的排空代逐进程计索引、事件、定时器、恢复预留、借用、待发和临时批次，再加 Master 目录与日志。已完成 UDP 退役的旧代仍要核实私有容量已释放，不能因 TCP 长连接保留大块空闲缓冲。映射只计一次物理占用，进程地址空间分别检查，内核缓冲和句柄另列。

**分片余量的代价。** 用 Python 的 `random.Random(20261231)`，两档分别重置种子，每档连续 1,000 轮，每轮清空 64 片，以 `randrange(64)` 逐条选片，直到首次满片拒绝或接纳 16,384 条。每片 256 槽时成功数中位数 14,171.5，未有一轮到目标。每片 320 槽时 998 轮到目标，最差 16,314。后者需要把物理总数和示例 `max_sessions` 同步调到 20,480，并重新核算端口与 FD。若整槽 1 KiB，净增加 4 MiB。此模拟只展示均匀入片的首次拒绝，不能推断真实热点容量。首版仍保持固定片，无跨片挪用及全局热锁。

**共享访问。** [Windows 零等待互斥](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/memory/shared/windows.rs#L188) 和 [Raw 读复制](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/memory/zone.rs#L152) 都要进入成本对照。只让 Owner 查表。私有索引定位后仍核验完整身份，合并同一次锁内的必要读取和原子续期，回调与 IO 在锁外，写回重验版本。无状态变化时不写请求副本。每秒完整更新 100 万次 256 B 扩展已是约 244 MiB/s。测每包锁次数、忙锁率、持锁时间、实际写字节、空读和分配次数。冷字段、统计与热游标分开，DirtyBatch 仅传身份与版本。Windows 优先复用预分配数组、更新变化的兴趣项并按冷端复查期限轮转，要求与全量扫描进行等负载对照，具体算法见专项 W2。

**端点与隔离。** 50 万活跃、每秒 2 万个租约实际进入隔离、隔离 120 秒的均速示例，需 290 万个端点和至少 103 个每 IP 含 28,232 个可用端口的出站地址。若每租约 64 B，净记录约 177.0 MiB，另计创建、未清、索引、引用、突发和预领。该负载意味着平均存活 25 秒，需要主动关闭等条件。若仅按示例 60 秒 idle 到期，要稳定每秒释放 2 万条，则至少 120 万活跃、240 万隔离，共 360 万端点，按同一假设至少 128 个 IP。仅作算术示例，Windows 端口清单按环境独立核验。

**集中释放的反例。** 第一批 t=0 关闭，旧副本在 t=130 秒才释放。第二批 t=125 秒关闭并立即释放。隔离为 120 秒时，t=130 秒两批同时占用隔离位。预检以实际进入隔离的滚动峰值及尚未释放的项为准，每个端点只计一次。

| 切换阶段 | 进入下一阶段前的预算检查 |
| --- | --- |
| 准备与导入 | 50 万会话、W=8 的 Linux 筛选前可达 500 万个 FD 引用、约 100 万 watch。Windows 在 30 秒全部用于导入时也要至少 16,667 组/秒，扣除启动及核对后要求更高。缩到 2 进程还须核对最忙者的实际扫描和工作集 |
| 追赶 | 若每秒净积压 2 万条，8,192 条空窗口约 410 ms 用尽，字节可能先满。该例只计算资源日志。资源和状态通道分别检查可用条数、字节、追赶能力、最慢 q 和剩余时间，预留关闭、ACK 与清理空间。无收敛余量则不发 ArmFence |
| 设防前 | 按物理监听队列与上游 socket 分别核对。准备期分批构建容量和积压统计，热端按实测峰值，冷端取已验证的保守界，设防前只读聚合与有限异常集。以包和字节分别检查 `当前积压 + 峰值到达率 × 预计最长停读 + 突发 ≤ 可用容量`。停读上界涵盖清尾、最后验证、授权、首次调度和失败恢复。阈值未知时只允许原型测量，不声明连续性容量 |
| 恢复 | 验证实际消费率高于继续到达率，测至积压消退。若 100 万包/秒、1,200 B 实际停读 500 ms，到达量约 50 万包、572.2 MiB，未含网络栈开销。交接超时是撤销条件，不能用作可承受暂停或内核缓冲保证 |

**准入顺序。** 先核全部静态区域、端点、每进程资源与双代峰值，再按实时积压决定能否停读，最后复核所有证明才提交。预检失败只拒绝候选或限新建。提交后超出预算进入显式降级。以上均为算术、模拟和拟议判据，未获得原生 PPS、停读、内存峰值或容量上限。

### 9.6　状态跟踪、私有缓冲与总内存

**Request 按活跃实例估算。** 旧版 4,096 条在每秒 100 万次不同实例首次写入、尚无确认时约 4.096 ms 用尽。在 Track 前预留两组索引、每个封批项一格终态证明和独立清理额度。只要同批内仍是同一实例，反复更新不再增长。尚未发布就撤销的实例直接从可写组移除。快速关闭仍消耗资源日志，不能让索引合并掩盖登记拥塞。

设 N 是物理会话槽数，Q 是归属分片数，K 是**每组**各 q 实例记录额度之和。示例每条 40 B（槽位置、标志、槽代次、两项 ID、revision），终态格按 32 B 估算，复用封批身份。每 q 一次最多持有一个封批的终态格。两组位图、两组记录和一组证明格按下式估算。

`2 × Q × ceil(N / 64) × 8 + K × (2 × 40 + 32) B`

- N=16,384、Q=8、K=20,480 时净额为 2,326,528 B，约 2.22 MiB。另计批头、对齐、反查、活跃字索引、规则与片段。N=500,000、Q=8、K=600,000 时约 65.04 MiB。Datagram 没有这笔状态跟踪开销。
- 每组 K 至少覆盖 N，按实时 q 存量及预计增长分配，留出共享页余量。固定大小页按批借用，禁止逐包找 Master。q 的页耗尽先申请剩余额度，不能挟用另一组的终态空间。极端倾斜、快速换槽或核对过慢仍可能超限，此时取消候选，已有会话继续。两组复用页号时由组号与页代次隔离。
- K 是容量上限，不等于暂停时间。准备阶段持续消费封批。设防须确认前批已收敛，或能在决定点前解除全部借用并验证最后一批。按未核条目、字节、待决删除证明、每 q 低分位处理速率及预计新增量估算。无法证明剩余时间足够则保持服务并拒绝本次交接。对同键热写、全表快速更新及慢候选分别测取消率。

**私有与共享分账。** 每 Worker 8 个最大包接收位，含探测位与尾位，两代各 8 个进程共 8 MiB。未发布池 448 KiB × 16 = 7 MiB。方向限额从这个池扣，不再把全部限额加一次。仅计算两代实际参与的进程时按各代 W 和已承诺空间计。旧进程仍服务 TCP 须单独确认 UDP 私有页是否退回。移动缓冲所有权计一次，另复制才再计。

**R4 共享区域样例。** 一个监听、8 个最大接收者、Q=8、均衡组。假设整槽 1 KiB 已含双扩展，16,384 槽 16 MiB、共享转交 17.35 MiB、跟踪 2.22 MiB、20,000 个租约按 64 B 约 1.22 MiB、64 片各 64 个下界桶约 32 KiB。按未舍入量约 **36.82 MiB**。再加两代私有接收和未发布池为 51.82 MiB 的局部小计。另计墓碑、原子区、锁、索引、映射日志及全部模块。不得从小计推断 128 MiB 配置已通过装配。

若按 50 万活跃、每秒 2 万项实际进入 120 秒隔离的示例，1 KiB 整槽、K=60 万、290 万端点及均衡组四项合计约 **747.68 MiB**。其中隔离期、活跃数和端点数相关，按 60 秒 idle 的另一种负载须重算。此值未计提前关闭滞留、批次、额外端点、规则、异步操作、私有索引、内核资源等，不能作为生产内存上限。

**准入证据。** 每个宣称支持的档位先固定最低有效 PPS、健康流 P99.9、最大连续缺口、最长无成功直收、控制响应、冷端复查、内存和停读预算，再比较同包长、同突发与同负载下的稳态及连续 reload。不能只按平均吞吐选池。没有满足约束的档位就降低认证规模或拒绝本次资源计划。

### 9.7　Linux 逐次 fork 的继承证明

[Linux fork](https://man7.org/linux/man-pages/man2/fork.2.html) 会继承打开的文件描述符。`B[q]` 是候选所负责队列的 Registry 基线，只能回答它应保留什么。对所有实际发生的 Worker fork，包括同代补拉、其他模块和最终没有 Managed 任务的子进程，都要回答当时还继承了什么。

1. **每个父引用有独立编号。** Master 在 FD 纳入和移除继承范围时维护单调目录序号，保存每份引用的 `[born, removed)` 区间及资源身份。含 Registry、已摘表但快照、日志、导入暂存及传输仍持有的可继承 FD。禁止未登记的临时 FD 跨过 fork 安全点。内核中尚未被 Master 接收的 SCM_RIGHTS 另走交付账，不虚构继承。
2. **固定切点。** 单线程 Master 在 fork 前记录 `fork_id`、子角色和 incarnation、目录序号 c、分配清单及各 q 的 B。父引用满足 `born ≤ c < removed` 才可能由该子继承。实际创建失败即撤该切点。每次切点独立，后续父 FD 编号复用不改变旧引用区间。
3. **筛选并移交责任。** 子进程在模块启动前完成筛选，保留项转成本地独立凭证，其他项关闭。通过受身份验证的控制或注册通道分批发送 fork 级 FilteredAck。外层只绑定 Master、fork 和子进程身份，内层保留项按监听与 q 分组，未分配 Managed 时允许空集合。回执携带 fork_id、切点、清单版本、保留范围、例外及最终水位。无 Registry 通道的子也须回执。Master 利用不可变清单核对完整性，将保留项原子转为逐引用责任，例外继续占用。只有已证实关闭的集合才可解除继承责任。禁止凭数量或摘要直接批量放行。
4. **延迟与回收。** C0 已 Applied(Del) 仍不能解除 C1 对同一个 A 的继承。C1 回执丢失可同版查询，取消候选也须等回执或该子 OS 退出。逐资源核销前检查是否还有未确认切点落在引用存续区间内，再执行第 5.1 节的隔离起算。未完成筛选、例外或引用未知阻止其所在事务正常提交。
5. **控制成本。** 按未完成切点和引用变更保存索引，用有序切点查区间，历史仅在无相关子和例外后回收。清理分批执行，超出预留先停止新 fork 或撤候选。50 万会话、8 个候选的 350 万无关引用若逐条另存 16 B 凭证会多约 53.41 MiB。批量证明避免按 N×W 展开这份账，不能消除内核复制、子进程关闭及 COW 成本。

## 10　配置兼容与二进制升级

推荐由模块在 `[modules.<name>]` 下解析统一的 UDP 策略，再由 Core 校验并建立资源计划。[src/config.rs:24–31](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/config.rs#L24) 顶层禁止未知字段，[src/lib.rs:78–92](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/lib.rs#L78) 会预先编码完整 Init。使用已有模块 TOML 入口可避免给所有模块加全局默认资源。建议在 Managed 监听的 `handoff` 下新增 `granularity`。省略时默认为 `"datagram"`。模块具备第 4.4 节的能力并显式指定 `"request"` 时，才启用请求级交接。Session 是独立的传统排空语义，不在本次 Managed 接管路径中启用。未声明 Managed 的原模块保留原有行为。

以下为**拟议的 Request Probe 配置**。当前 Core 可读取模块表，尚无实现新策略的 Probe。参数仅为评审示例。

```toml
[process]
workers = 4
startup_timeout_ms = 30000

[memory]
region_bytes = 134217728

[modules.udp_probe]
listen = "127.0.0.1:9000"
upstream = "127.0.0.1:9001"
stats_group = "V1"
decision_code = 1
[modules.udp_probe.udp]
mode = "managed"
receive_mode = "reuseport"
receive_queues = 8
owner_partitions = 8
max_sessions = 16384
shards = 64
idle_timeout_ms = 60000
extension_bytes = 256
tombstones_per_shard = 64
delete_floor_buckets_per_shard = 64
max_unused_leases_per_worker = 64
source_ips = ["127.0.0.1"]
source_port_first = 10000
source_port_last = 29999
reuse_hold_ms = 120000

[modules.udp_probe.udp.socket_registry]
batch_size = 64
flush_interval_ms = 1
max_pending = 1024
max_pending_bytes = 2097152
registration_timeout_ms = 2000
registration_max_attempts = 3

[modules.udp_probe.udp.handoff]
granularity = "request"
batch_size = 128
timeout_ms = 500
resume_reserve_ms = 120
role_ack_timeout_ms = 80
serving_timeout_ms = 2000
max_delta_entries = 8192
max_delta_bytes = 8388608
max_dirty_entries = 20480
max_dirty_bytes = 3145728
```

**Datagram 示例。** 在上例中删除 `granularity`、`decision_code`、`extension_bytes`、`max_dirty_entries` 和 `max_dirty_bytes` 即使用默认的透明四层模式。也可显式写 `granularity = "datagram"`。仅为转发保留会话和 socket 映射，不分配 Probe 的请求表。两个模式分别验证，运行中不切换粒度。

**Windows 的替换字段。** 保留 8 个 `owner_partitions`。在同一个 `[modules.udp_probe.udp]` 表中用以下各项替换 Linux 的 receive_mode 和 receive_queues 两行。使用第 9.4 节均衡试验组，其他档位单独启动比较。原拟议的 per_pair 字段改为 per_lane，表示来源到单一 q，不允许按 PID 合并解释。

```toml
receive_mode = "shared_concurrent"
receive_queues = 1
max_receivers = 8
forward_descriptors_per_lane = 160
small_blocks_per_receiver = 160
medium_blocks_per_receiver = 16
large_blocks_per_receiver = 7
receive_buffers_per_worker = 8
pending_bytes_per_receiver = 458752
pending_packets_per_lane = 8
pending_bytes_per_lane = 65536
pending_wait_ms = 2
credit_recheck_ms = 1
cold_scan_interval_ms = 2
```

8 个接收位中，探测和保护尾位各保留 1 个，普通同时在途最多 6 个。单轮累计包数可高于同时持有数。私有未发布池预留 7 个 64 KiB 方向区，按实际占用扣账，零长也扣条目。每方向最多 8 项且字节总数不超过 65,536。高低水位按可用额的 75% 与 50% 取整并至少相差 1，按每档及方向独立启停新增共享借用。为旧队出队、唯一保底和控制保留进展通道。例中 160 个描述符的高水位为 120，125 包的热点不能只凭名义深度放行。等待、轮询和最长归还均按实际测量。

**重载配置。** 两平台 V2 均把 `stats_group` 改为 `"V2"`，`upstream` 改为 `"127.0.0.1:9002"`，仅 Request Probe 另改 `decision_code = 2`。原后端保持可达。统计分组由真实规则分支决定，不写入透明报文。

上述端口清单为隔离实验示例，含首尾共 20,000 个候选端点，须先校验保留段、系统自动分配范围、其他使用者及实际可绑定性。只计 16,384 活跃时尚余 3,616 个，120 秒内实际进入隔离量、未清和预留合计超过余量就会限制新建。不同平台按实际可隔离的清单替换。共用池声明须完全一致或可证明互不重叠，由 Master 汇总核算，不能按监听重复分配。 理想均速上界约 30.13 次进入隔离/秒。若两代各 8 个 Worker 都为未来空闲项预留 64 个预算，则再扣 1,024，约为 21.6 次/秒。该例按两代预算同时占用的保守口径核算，候选只锁定额外真实空闲子项，绝不重复分配在用租约。按每个 Worker 的新建峰值与最长补给间隔设置补给低水位，提前归还多余额度，试验中同时报告拒绝原因与健康流质量。

**验证边界。** R3 对旧字段做过基线 Core 解析。R4 新增登记尝试上限并修改 Windows 方向参数，检查结果见第 12.5 节。基线 [Config::load](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/config.rs#L222) 只解析 Core 并保留模块表。新模块语义、完整装配、原生进程与性能均待实现后验证。

| 变更时点 | 允许的内容 | 验证与失败语义 |
| --- | --- | --- |
| 装配期 | 独立的 Probe、模块请求语义及扩展编解码版本 | 默认装配保持不变。未注册模块不能靠增加配置启用 |
| Master 启动期 | 监听身份与用途、接收模式、交接粒度、物理组宽、归属分片数、锁分片与扩展布局、接收者上限、转交缓冲容量、端点池、隔离期、重试上限、每方向容量与保底、墓碑、下界桶、私有接收和状态追踪上限 | Linux 组模式要求分片数等于物理宽度。Windows 共享模式要求宽度为 1。省略与显式 datagram 等价，拒绝 session、未知值和粒度变更，含误删 request。拒绝跨平台选项、预算不足、超出预留或不兼容的布局变更 |
| 兼容 reload | 预留范围内的 Worker 数、新请求规则、选路权重和新会话超时 | Datagram 逐包采用生效规则。Request 对新请求采用新规则，已接纳的请求保留原决策。旧会话固定已连接后端，在线删除监听或重建布局须拒绝 |
| 强制收回或迁移 | 仅拒绝后续请求可按 V2 生效。立即撤销现有会话权限、强制切换其后端或不允许旧请求完成时 | 拒绝以连续模式提交，返回受影响监听及原因。终止旧会话需另行明确停服或维护流程，不隐式释放重连 |

所有提议字段须进入模块解析、未知字段拒绝、上限校验、计划序列化和 Worker 启动协商。工作进程确认接收模式、交接粒度、分片映射及所需的扩展 schema、控制和登记协议版本，任一不一致时阻止 Ready。模块没有声明请求恢复能力时，显式 Request 在预检报错并保留原代。原模块缺省不申请这些资源。

- 省略策略保持原行为。`plain_group` 只申请平台接收能力，`managed` 强制异步托管，避免 `enabled=false` 与连续性承诺冲突。max_sessions 为每个监听跨代总槽位，Master 以全部监听上限之和核算。shards 和 extension_bytes 定义固定布局，纯四层示例的业务扩展默认 0 B。registration_max_attempts 含首试，须为正数，以首次登记的绝对超时为硬界。max_pending 和对应字节数按每个参与 Worker 的配置实例合并核算。max_delta 按监听跨候选合计。max_dirty_entries 是单监听每组记录总额 K，max_dirty_bytes 是该监听两组、证明格和跟踪辅助的共享总上限。预检必须覆盖第 9.6 节公式及实际开销，任一超限即拒绝配置或取消候选。只在 Request 分配。还要对每流和每 Worker 的待发整包、状态扩展、回收列表分别设硬上限。
- 运行中可改 Worker 数、选路、超时策略和有界处理预算。新 idle 只对新会话生效，旧代正在进行的请求保留原期限和额度。变更时按两端能力下限协商批大小。正值、有限范围、乘加溢出、单条可容纳性、共享区余量与实际组宽都在 check 或 live preflight 核实。保留当前 `memory.region_bytes`、旧别名和平台校验。例中 128 MiB 还要核对装配总量，不能直接套给几十万会话。
- `resume_reserve_ms` 必须小于总交接预算，实际取值还受实测恢复时间约束。`role_ack_timeout_ms` 必须为可兑现的独立响应时间，不能在整体截止处截短，重试不续期。预检拒绝没有复读余量、目标等待上限小于平台可兑现精度、受压时无法容纳一个最大合法报文或方向上限超过总池的配置。并行处理的每批都要保留独立尾部额度。
- 同一接收组的通知按进程合并，方向按来源和 q 分开，载荷池按源分配。对所有允许的 W、Q 计算最大外部方向数、逐档下界和总额，拒绝只满足当前代的配置。每监听计算独有容量，共用端点池和 Worker 的预领总额去重，各池最低份额仍须单独满足。跨模块监听冲突在每次候选计划重验。
- 同一 Master 的 reload 可以沿用同一映射、监听和 Registry。**二进制 upgrade 另建 Master、映射与 ID 空间**。[src/process/upgrade.rs:124–142](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/upgrade.rs#L124) 现有 v1 的 10 为单队列、12 为多队列、11 为路由，[src/process/upgrade.rs:487–548](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/upgrade.rs#L487) 对多队列校验 QUIC 用途，[src/process/upgrade/udp.rs:127–189](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/upgrade/udp.rs#L127) 按原接收者捕获路由。没有上游托管、共享布局迁移和跨 Master 事务协议。
- 建议首版对启用新 Managed、普通多队列或 Windows 共享直收模式的二进制升级明确拒绝。在旧端导出 Snapshot 前和新端接受/请求监听前双向校验，含单队列 Managed、残留交接和旧版本无法表达的用途。旧端不得先撤权。现有单队列 UDP、QUIC、TCP 的升级格式与行为保持。未来若支持跨 Master，需新能力协商、受控复制资源与状态、独立的双 Master 提交和回滚评审。

## 11　实施顺序与改动范围

| 阶段 | 拟涉及文件 | 独立验收和停止条件 |
| --- | --- | --- |
| P0　平台与容量原型 | 拟新增 `tools/udp-load/` 和独立 Windows、Linux 探针 | 先记录原版实际读者和无法接管上游的基线。Windows 先过 W0–W2 独立原型，W3、W4 随 P3、P4 验证。Linux 比较 fork / 关闭 / 注册，验证嵌套 epoll 和继承。若 Windows 无法满足直接并行接收则列为阻塞，禁止用其他方式替代验收。 |
| P1　通用队列 | `src/module.rs`、`src/net.rs`、`src/net/{datagram,packet_info,packet_info_windows}.rs`、`src/process/{master,worker,windows}.rs`、`src/net/quic/relay.rs` | 普通单队列兼容、无状态多队列、Linux 每物理队列唯一读者、Windows 同代并发直收、固定接收资源伸缩、双协议混合。完成 upgrade 拒绝检查后再允许开启新模式。 |
| P2　会话表与模块契约 | `src/lib.rs`、`src/module.rs`、`src/net/connector.rs`，拟新增 `src/net/udp/{session,owner,clock,forward}.rs` | 复用 `src/memory.rs`、`src/memory/{zone,shared/zone}.rs`、`src/timer.rs` 能力。验证默认数据报行为、请求模块能力协商、忙锁、持锁死亡、布局、首包竞争、一次转交、删除与路由双样本、子桶下界、完整实例追踪及双水位终态回收、请求关联的并发恢复与到期。无须改变 Dict 或全局计时器语义。 |
| P3　异步托管 | `src/platform/{linux,windows}.rs`、`src/process/{master,worker,windows,policy}.rs`，拟新增 `src/process/udp_registry/` | 登记操作、尝试和交付三层去重、按原序号裁决、逐池补给、绑定前排除全表、fork 筛选回执与句柄回收。只完成 P3 尚不能宣布会话换代连续。 |
| P4　事务与恢复 | `src/ipc.rs`、`src/process/{protocol,master,worker,status,upgrade}.rs`、`src/process/upgrade/udp.rs`、`src/net/{reactor,reactor_windows}.rs`，拟新增 `src/process/udp_handoff.rs` | 候选、补拉、回滚与停止贯通同一真实事件循环。逐来源验证收支、T、F、H、D，覆盖缺员、恢复确认超时、按角色授权、活体重装、按 q 结清、独立查证及源死亡清算和连续三代复用。新代仅凭 A 上的可读事件即可恢复并回送跨代响应。所有控制帧、状态输出上限和启用前预检同时更新。 |
| P5　集成和发布评估 | `Cargo.toml`、拟新增 `tests/udp_sessions.rs`、`tools/udp-load/`、`docs/udp-sessions.md`，更新 README、模块契约与 CI | 先跑 Datagram 的 A、B，再跑 Request 的 A、B、C。两组均含 B 的两次复测。固定基线和候选二进制，Linux 和 Windows 原生结果分报，归档原始数据与复测命令。通过后才建议生产参数。 |

独立 Probe 由装配工具按测试清单加入测试二进制，默认装配不变。透明路径只由外部收发端构造和核验测试载荷。请求感知 Probe 负责请求识别、保存关联和校验业务版本。Core 不认识代理报文格式。对无状态路径做零配置回归，确认未新增大块映射、管道、事件表或热路径分支开销。

## 12　验收、压测与可观测性

### 12.1　真实多进程与真实 socket

沿用 [tests/udp_upgrade.rs:1–27](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/tests/udp_upgrade.rs#L1) 的无测试框架入口和 [Cargo.toml:15–37](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/Cargo.toml#L15) 的独立目标模式。Linux 从单线程进程启动，Windows 子进程重入同一程序。独立 Probe、上游 A/B 与多客户端记录同一 run_id，流号、发送序号、单调时间、原始负载长度及校验。Probe 记录 session_id、socket_id、listener、物理队列、q、接收组、Owner、交接粒度、处理时使用的配置版本和实际收包、回调和上游 IO 的 PID。仅 Request 另记请求接纳时刻、配置版本、决策码和执行次数。上游独立记录实际观察到的源 IP/端口并可延迟或暂扣响应。事件轨迹与可观测数据独立于业务转发，压测时避免逐包同步日志。

| 用例 | 刺激与断言 |
| --- | --- |
| 核心 A · 原图顺序 | 按文首场景 A 运行，保留 Gen 1 存活期间 Gen 2 完成第 2 轮的证据。等旧进程回收后，由 Gen 2 用同一 A 完成第 3 轮。 |
| 核心 B · 跨代响应 | 上游分别在新代 Serving 后、冻结窗口内、旧进程退出后发回 Response 1。每次使用独立会话，只有 Gen 2 可读取。Datagram 核对原样转发，Request 额外核对恢复的客户端标记。比对四个操作的真实执行者及 A 的引用传递记录。 |
| 核心 C · 多请求乱序 | 并发 Request Probe 必测。V1 固定后端 A，V2 改决策码和新流首选后端。保持心跳，强制 Response 2 早于 Response 1。检查两份标记和决策，另测导入失败与提交后 ACK 丢失。覆盖请求表满、分片跨界、重复及过期响应。 |
| Datagram 透明性 | 两次独立发送相同字节，核对两次转发。上游对一包不回、对另一包返回多个数据报，并故意改变回包顺序。分别核对上下行的实际载荷和次数，不假定一问一答，不启动请求计时器。冻结后分别向监听和 A 入队，成功后必须命中 V2 上下行统计桶，回滚后命中 V1。比较省略与显式 datagram。 |
| 跨报文请求 | 用可重组的测试模块使请求 1 的首段由 Gen 1 接纳，尾段在 Gen 2 到达。Request 应恢复原上下文，只完成一次 V1 请求，新请求用 V2。Datagram 对照组仅验证两段分属两代、原样转发。另测同一报文包含多个请求，分别验证 V1 尾段和 V2 起点。未接纳片段仅在 Gen 2 首次接纳时用 V2。 |
| 能力与回退 | 未声明边界、缺失关联解码器或状态版本不兼容时，显式 Request 预检失败。旧代继续服务，不能静默降级。显式 session、误删 request 和在线改粒度均拒绝，保留原关联。仅有新会话进入新代的 Session 排空不得记作 A、B 或 C 通过。 |
| 并行接收与归属 | 两平台分别测 1、2、4、8 个 Worker，同址多源并发。Linux 8 个固定成员，每队列无重叠读者且固定流稳定。Windows 1 个公共监听，多 PID 同时接收，单流始终只有一个业务 Owner。按 PID 统计内核成功返回、回调、转交及上游 IO，不能从回复推断收包者。 |
| 连续性与选路 | 稳态递增序号，部分回包跨过暂停，修改上游 A→B 并 reload。旧流不跨 idle 截止，记录 A 观察到的源端点、两个 ID、创建次数和扩展计数。旧流恰好创建一次，切换后新流用 B。继续发长流直到旧 Worker 全部被 OS 回收。 |
| 伸缩与删除 | 4→8→2→4，按第 12.4 节至少 12 次成功换代，逐代核对回收和资源趋势。跨快照新增、到期、先 Add 后 Del、快速同键重建、强制 FD 编号复用。Linux 比较监听 inode 集合和每个 q 的成员身份，参照 [tests/https_runtime/quic_workers.rs:76–103](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/tests/https_runtime/quic_workers.rs#L76)。Windows 用 W2、W3 验证共享接收、一次转交及原 socket 的复制链。不能复活已删除项。 |
| 回滚与崩溃 | 在 start、恢复一半、Ready、Activated、Pause、Frozen、最后一次 Seal、提交后未 Serving 逐点失败，旧代在登记前、已登记未 ACK、删除中、持锁中退出。检查恢复集合、补拉 incarnation 和从未双写。延迟旧 Release、重复 Commit、丢失 ACK，验证幂等。 |
| 压力与边界 | 填满 IPC、缩小 FD 额度、注册表满、辅助区截断、端口耗尽、单流发不出、增量日志满、候选不追赶。验证健康会话仍可服务，资源回落，控制无饥饿。反复执行 reload，混入 stop、deadline、两种 overflow 策略和禁用补拉。 |
| 报文与平台 | IPv4、IPv6、通配目的地址、作用域、同源多目的、多监听同端口不同 IP、零长度、常规 MTU、16 KiB 前后各 1 B 和恰好 16 KiB、32 KiB、IPv4 回环 65,507 B 或平台实测上限、超长截断。验证回复来源、无跨模块混淆和截断计数。区分路径 MTU 失败和应用丢弃。 |
| 其他协议 | legacy UDP 单地址、TCP/TLS、QUIC/HTTP/3、同端口混合、二进制 upgrade 成功与拒绝、重载中删除 QUIC、旧 HTTP 长连接并存。复用 [tests/windows_runtime/quic_upgrade.rs:80–174](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/tests/windows_runtime/quic_upgrade.rs#L80)、[tests/runtime/worker_policy.rs:25–64](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/tests/runtime/worker_policy.rs#L25)、[tests/shared_memory.rs:86–123](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/tests/shared_memory.rs#L86) 的故障测试思路。 |

**Datagram 必过 A、B 以及 B 的两次复测。Request 复测适用时序与关联，并发 Probe 必过 C。串行模块在无并发的 A、B 及两次复测之外，必须证明第一项超时、第二项发出后旧响应无法完成第二项。** 单流交接和多 Worker 直接收包分别验收。要求同一 ID 无双执行区间，未过期且已登记的兼容会话在成功 reload 后 ID、上游地址和源端点全量相符，无重复创建或旧消息误删，已移交 UDP 不阻塞旧进程退出。受控低负荷回环不得新增丢包、重复转发或错投。成功提交后不允许旧代再处理所移交会话的任何新数据报。拥塞、崩溃或容量不足情形单列，保留失败样本。性能阈值在基线实测后评审，不以成功 reload 代替低暂停结论。

### 12.2　规模和计量

1. 预检 OS、CPU、架构、NUMA、内核和 provider、网卡 RSS、构建 SHA、编译参数、进程掩码、FD 和内存限制、端口范围、收发缓冲、上游与发压端能力。先测单队列无状态基线，再测平台并行接收的无状态模式、启用托管的稳态和 reload。在同一个构建下对比关闭和开启恢复机制。
2. 依次执行 1 万、10 万、30 万、50 万。每档划分建连、保活、定速负荷、边增删边 reload、停止新建、到期回收。轮流测试空闲多数、全活跃、集中超时及高新建率。建议至少 5 次重复，记录中位、范围及最差轮。环境不足时写明达到的真实活跃数与瓶颈，不以配置数充当实测规模。
3. Linux 独立微基准先测无托管进程基线，再用真实已连接 UDP socket 比较 1/4/8 次 fork、紧凑与稀疏 FD、逐个 close 与按范围 close、一次注册与 64/256/1024 规模的分批注册。分别测父进程 fork 返回、子进程筛选、首次事件、恢复到 Ready、最终回收和 Master 控制等待。记录进程私有脏页、PSS、内核 socket 内存与 epoll watch 变化，排除把共享页重复加总为实际物理内存。
4. 低速和饱和负载各做相同条件下有、无 reload 对照，独立改变 PPS、会话数、创建销毁速率和重载间隔。固定发送计划，分别计计划到实际发送的排队延迟、实际发送到首个有效响应的 RTT、计划到响应的总延迟。连续伸缩期间保持客户端 socket 及四元组不变，防止发压程序重建客户端掩盖服务端问题。

| 指标组 | 采集口径 |
| --- | --- |
| 吞吐和成本 | 实发、监听实收、上游实收、客户端有效回包 PPS，成功创建数、已登记数、完成释放数每秒。按 PID 分列内核实收、空读、业务接纳、上游 IO、转交比例和 CPU 时间每包成本。Master 和每个 Worker 的 user/system CPU 秒除以观测秒，100% 表示一个核。 |
| 资源 | Linux 每进程 FD、最高编号、RSS、PSS、私有脏页和 socket 内存。Windows 记录句柄、Working Set 和 Private Bytes，不等价换算 PSS。标记重载前、候选峰值、旧代 reap 后、全部 idle 后四个点。 |
| 换代 | 从 Master 接受请求到 Commit、全部 Serving、最后一个旧代 reap 三段时长。另报首次 ArmFence、首个受限读、决议、原代 Resumed 或新代复读，标出持续时间与超限数。分别统计各 q 和接收组的停读至恢复间隔，Windows 另报首个旧读者停读至最后一个新读者恢复，以及完全无人读的时间，另计最后一次旧成功 IO 到首次新成功 IO 的负载相关空窗。报告最大值和分布。 |
| 质量 | 统计端按独立发送事件计数。对带序号回显负载，过观察宽限后以未回的实际发送序号除以实发数计丢包率。按每流最大连续缺口、重复数量、首次到达但小于历史最大序号的乱序数量统计。报告 P50、P99、P99.9、超时数和样本数，丢包不算作零延迟。 |
| 归因 | 分队列收发、截断、缺少目的地址、错投、忙锁、未托管丢失、待发耗尽、FD/端口/分片拒绝、增量滞后、注册与确认延迟、重发和陈旧拒绝、恢复和隔离、回滚原因。Linux 可选 [SO_RXQ_OVFL](https://man7.org/linux/man-pages/man7/socket.7.html) 需扩辅助区、处理累计值回绕和跨代基线。未观测到的内核或链路损失应标未知。 |

复用 [src/process/status.rs:97–118](https://github.com/followarbitrary/AEG-Maia/blob/f571a1a06cca9c266790e6ce359d608313ef483e/src/process/status.rs#L97) 的本机只读 status。按 Master、代、接收组和归属分片聚合并限制返回大小，提供当前代、交接粒度、阶段、各 q 的归属与 epoch、最长停读、各 PID 实收/转交/业务量、环溢出、逐方向发布、归还与结清差，损失基线和各类拒绝，D 与 Validated 差，借用峰值、Detach 未决端、缺员位图、原健康集合与缺员集合的分项损失、隔离租约与可用端点、重复与过期拒绝、旧代退出时间、正在交接的 q 数、最慢队列、Pending / Registered / Closing、最老未确认年龄、连续水位差、回滚和不可恢复数。Request 单列在途项、恢复失败和响应未匹配数。使用 Worker 私有累积加有界周期汇总。Master 不逐包收统计消息，不在 status 请求里遍历所有会话。 另列各方向慢端拒绝及峰值字节、q 路由变化丢弃、同桶保守拒绝、最老终态格、控制命令已送出与仍等待依赖的角色、源池退役证据、预领未用与实际进入隔离计数。高基数细节只进入有界采样轨迹。

**R4 增量。** 按监听汇总最新访问期、撤权到退役时间、首个与最后一个 Covered、未发与已发命令数、整体超限与角色查证结果、逐池可用与待生效数、最早未决 k、终拒损失、未核交付、fork 切点与例外、异步合并与真实过期、错误类型及异常退避。方向按来源、q 和档位统计窗口缺口与最大阻塞时间，status 仅展示总数和有限个最差项，完整矩阵走试验导出。

### 12.3　复测入口与当前证据

以下命令是仓库已有的回归入口，不能验证尚未实现的会话托管。第一项仅在 Linux 编译，真实进程用例须在目标平台运行。HTTP/3 回归需先准备对应装配和 `AEG_MAIA_TLS_TEST_BIN`。

```sh
cargo test --locked --lib process::master::tests::udp_
cargo test --locked --lib net::quic::relay::tests
cargo test --locked --test udp_upgrade
cargo test --locked --features runtime-tests,quic-client --test https_runtime http3_same_address_
```

以下仅为下一阶段**拟新增的工具命令契约**，未生成可执行文件。实现时连同源地址清单格式、上游及客户端分机启动参数、平台采样器、清理验证和原始结果导出一起交付。

```sh
cargo test --locked --test udp_sessions
tools/udp-load/run --case resize --receive-mode reuseport --queues 8 --workers 4,8,2,4 --flows 10000 --reloads 12
tools/udp-load/run --case late-response --granularity datagram
tools/udp-load/run --case reorder --granularity request --hold-response 1 --release-after-response 2 --drain-ms 5000,0
tools/udp-load/run --case scale --flows 10000,100000,300000,500000 --queues 8 --workers 8 --source-plan lab.toml --repeat 5
tools/udp-load/run --case fork-cost --workers 1,4,8 --batches 64,256,1024 --source-plan lab.toml
tools/udp-load/run --case winsock-direct --receive-mode shared_concurrent --queues 1 --owner-partitions 8 --workers 1,2,4,8 --source-plan lab.toml
```

### 12.4　按复审反例验收

测试钩子按真实状态或序号设置暂停点，观察到目标状态后再释放，禁止以固定睡眠代替因果关系。每项都保留运行编号、实际 PID、身份版本、上游观察、客户端收发与预期终态。表中“应”均为将来的验收条件。

| 编号 | 故障或时序 | 应观察到的结果 |
| --- | --- | --- |
| P1-1 | Ready 后只改存量 A 的请求状态，保持 F、H 不变。插入未识别首段、已接纳片段、同键跨批重写、早于 Add 的状态。分别令旧规则缺失、脏批满、预留失败 | D 必须覆盖最后一次有效变更。无法恢复则提交前中止，旧进程仍能完成请求。正常时仅释放 Response 1 也能回包。连续换两代再释放，V3 仍按 V1 决策。短 idle 不续期 |
| P1-1a | 同一 K 的 A 写至 100，删除后同槽 B 从 1 改为 2。分别在封批前后复用，再令不同 q 复用同槽。交换 Del、DirtyBatch、Validated 顺序 | 只能凭 B 自己的 revision 2 放行。终态格在任一确认未到、仍有 Pending 或借用时均不可复用。重复旧 ACK 不得清掉 B 的位 |
| P1-1b | 候选未启动即高频写入，连续 10 万次创建取消，同一活实例热写和不同实例各跑一轮。注入终态页、资源日志和规则保留耗尽 | 热写只占当前组一个记录。未暴露创建不按次数积累。遇真实上限显式取消，旧代服务、引用和额度可回收，下一次可重试 |
| P1-2 | 两端同时满环，最后一包停在 recv 返回后、发布前。再分别丢通知、耗尽大块、阻塞待发、伪造已结清损失及延迟一端 Armed | 仍消费反向并归还额度。成功时逐项对账无损失，超时保留原待办先回滚。即使 settled 等于 T，只要损失增长也不得提交 |
| P1-2a | 用受控时钟固定 500 ms 总额、120 ms 预留，启动余额充分。一个读者第 20 ms 用尾位，另一端永不返回 Armed。分别阻塞 Resume、OwnerGrant 和首次复读 | 读者立即请求取消，最迟第 380 ms 作出撤销决议。第 500 ms 仍未复读必须报告超限。即使没有发出 Pause 或用户态损失为 0，也不得报正常通过 |
| P1-3 | 8 个 q，禁补拉。分别在提交前、决议后许可前、许可后终止一个双角色 Worker，再挂起一个尚未确认停权的身份 | 提交前回滚。提交后若已排除旧代读权且故障方向已封，则先验证健康 q 可恢复。确认隔离后才报稳定 PartialServing，失联者不被抢权。后续由 Parked 再 reload，已到期不复活，其余沿用 A。没有健康读者则明确不可用 |
| P1-3a | 8 个进程中 7 个已 OwnerReady，最后一个不响应。另测许可仍在发送队列、命令到达但回执丢失、读者只收无 q | 只隔离确已超时的身份。等待 Master 的健康者不被误杀。满足第 8.3 节安全条件先放行健康者，只对未核实的范围继续禁投。相同许可重发无双执行 |
| P1-3b | 4 Worker、8 个 q。补拉同槽 W0，分开恢复 q0、q4。令其他读者在 recv 后、发布前、目标消费前依次挂起，变更 q4 并重新开放 | 进程对通知只安装一次，每个 q 的窗口独立。q0 不重置。旧 q4 样本不按新路由执行，挂起发布者未封尾前不能回收方向。恢复后新包可用原 A |
| P1-4 | G1 长 TCP 无限排空，G2 服务时启动 G3。迟到通知、延迟归还、仅一端确认、共享池还有第三方借用、源或目标死亡、候选取消、计数临近回绕 | 缺证明则 busy，活动代未受影响。全部访问解除后 G1 仍活着也能换代。旧版本无写入和回收权限，不增加第三组空间 |
| P1-4a | 源分别死在发布前、发布后、归还已出但未读取时。再测源与目标同死、存活消费者仍借用、DetachAck 丢失 | 已死亡源不依赖私有账。借用未解除时 busy，最后持权者核销后可整池重建。未知结果不重放且计损。迟到通知不触及 G3 |
| P1-5a | 本地与转交分别在首次查表前、已入环、已绑定待发时暂停。关闭重建同键、强制逐出墓碑，并加入同片其他键 | 旧包在首查按 s 或在待办按完整身份被拒，不能误入新会话。正常新包恢复，单列下界误拒及取样前积压边界 |
| P1-5b | 两客户端同上游，关闭旧流后尝试复用出站端点。覆盖未托管崩溃、引用延迟释放、池满、隔离到期后强制复用并释放旧响应 | 隔离内不复用，池满仅拒新建。期满后记录透明模式无法识别的风险，具备回传实例标识的协议须拒绝旧响应。分别做无 reload 与有 reload 对照 |
| P1-5c | q0 与 q4 使用同批端点，4→8→2 后分别关闭，延迟 G1 的归还并压缩两批引用释放时刻 | 每项仅一个有效写者，未用子项可归还。在用端点不随块释放，按实际进入隔离的时间计容量，失联不偷授 |
| P2-1 | 端点额度为零，暂停同片存量 K 的首次查表，送入 65 个不同键。再分别强制真实创建后失败，覆盖同桶和异桶 | 已知无额度不进入 Creating，删除序号不变。真实撤销只提升受影响桶下界。同桶误拒须计量，保护期触发撤销，不允许误投 |
| P2-2 | 一名 Owner 保留控制应答但停止消费，持续发热点和健康流。重复设防、双向满环、丢反向授信通知 | 稳态健康方向持续有实际收包及交付，探测位可用，单目标不越额。设防后保留已读包并及时回滚。内核损失另列 |
| P2-3 | 三组池容量和大包对照，注入 8→2 缩容、最末冷 socket 只返回一次 Response 1、持续监听与 TCP 高负载 | 最冷端按期限检查，无需新客户端包唤醒。实测达不到设定等待、CPU 或内存上限则拒绝该档位。按相同大包突发量比较 |
| 回滚与补拉 | 让 Abort 和 Resume 先于 Seal 或 Sealed 到达，旧端继续登记 F+1。分别在 Activated 后、Resume 后挂起 | 原操作只生效一次，新事务无缺口，旧事务不能重新封尾。整体恢复超限单列，角色独立查证失败才隔离，未确认停权时不得补授 IO |

**性能对照。** 同机同构建依次比较本地直收、逐对整包槽、分级池，固定 CPU、负载、包长和发送计划。各做相同内存、相同小包等待目标、相同大包突发目标三组。对照 64 B、1,200 B、8 KiB、平台最大报文及混合比例。分别注入单热流、热目标、慢消费者、最后一次唤醒丢失和持续建删。记录达标 PPS、P99.9、CPU/包、拷贝字节、最慢归还、首次拒绝、最大停读、内核与用户态损失、峰值和排空后残留。未通过的档位不能外推。

**连续换代单独判定。** 在相同发送计划下各做无换代、正常轮换、故障三组。正常组固定客户端与旧 A，至少 12 次完成决议且实际恢复 Serving 的正常换代，按 4→8→2→4 循环。V1 请求跨两代才回，分别在 G1 仍排空和已回收时释放。每次记录 ID、源端点、上游对象、实际执行 PID、停读、恢复和剩余引用。保留旧 TCP 的用例须预留允许的排空代数，单测满额时拒绝及终止最老代。不能把 busy、跳过、撤销、超限、异常损失或部分服务计入成功次数。每轮结束核对两组空间和状态页是否归还，报告拒绝与失败的分母及原因，不允许仅筛选成功轮。

### 12.5　本轮核对与证据边界

下表前三行沿用 R3 的独立小模型。本轮重跑并确认相同计数，R4 新增核对另列。枚举只按本文的因果约束排列事件，未接入 Worker、真实 IPC 或操作系统调度。它可验证这些小模型内的判断条件，不能证明实现已符合协议。

| 模型 | 输入与检查方法 | 核对结果 |
| --- | --- | --- |
| 封批退役 | 旧 A 已封批并进入关闭。排列终态发布、Applied、Validated、解除借用、同槽 B 创建、B 更新、旧 ACK 七步，只固定终态发布早于 B 创建且创建早于更新。允许验证回执对应关闭前已完成的验证 | 840 种顺序中，页均待四个条件齐备才可回收。按实例处理时 B 保留 revision 2 |
| 路由跨界 | 取样、分流、发布、消费依次发生。目标 q 先关后开，无关 q 再独立变化一次。检查每个阶段的取样版本及开放状态 | 105 种交错中，14 种接收和消费都在目标变更同侧且可放行，91 种拒绝。无关 q 的变化不单独造成拒绝 |
| 源死亡 | 三个借用端各取未解引用、已解除、已退出之一，另取源退出证据与终值归档各两种状态 | 108 种组合中仅 8 种可整池作废。任一借用端仍可能访问时均不可复用 |
| R3 旧配置 | 两平台 × V1/V2 × 省略粒度、显式 Datagram、显式 Request | R3 在当时的基线 Core 上读取了 12 组旧字段。该结果不覆盖 R4 新参数 |

**R4 文档核对。** 在 macOS 用当前提交离线构建的基线 Core 读取 12 组 R4 示例。两平台各取 V1、V2，分别省略粒度、显式 datagram、显式 request。按第 10 节组合 TOML，核对平台字段是否存在、8 个归属分片、登记尝试上限、Windows 的 160 个方向描述符、7 个大块、448 KiB 待办及扩展是否与粒度对应。12 组均通过 Core 表读取和上述字段检查。Windows 字段在此仅作为模块数据读取。

| R4 独立检查 | 输入与约束 | 核对结果及限制 |
| --- | --- | --- |
| P1-A 退役条件 | 读停、执行停、本端解除、对端及借用解除、终值、资源账、未决工作、退出证据各取两值。退出只可替代本端的前两种停权和本端解除 | 256 种布尔组合中，活体仅 1 种可退役，已退出者 8 种。不能推导 OS 证据必然按时送达 |
| P1-B 同一 k | 排列首次暂拒、尝试 1 成功、尝试 2 成功、取消、查询、尝试 1 重放、超时。初始只有尝试 1 有效，暂拒后将其封禁并允许尝试 2，越序事件忽略，首个终态固定 | 5,040 种排列中 2,296 种接纳、2,744 种关闭，最多一次 Add。仅测单键逻辑，未模拟丢失的 OS 传递引用 |
| P2-A 临界窗口 | 整体 2,000 ms，角色 80 ms，逐毫秒取 0 至 1,999 的实发时刻 | 旧算法有 79 个时点会截短角色窗口。新算法每次均给足 80 ms，不代表每次都能在整体时限内完成 |
| P2-B 紧凑方向 | Q 取 1、4、8、16、32、256。Wmax 取 2、4、8、16、32，W 取 1 到上限，穷举每个轮转起点 | 4,278 个布局、3,950,454 个外部方向，索引未碰撞或越界，外部 q 上界成立。未检验多进程内存序 |
| P2-G 父引用区间 | 出生序号取 1 至 11，移除序号至多 12，两个不同 fork 切点从 0 至 12 递增选取，先执行同序号的引用变更 | 5,148 组中区间判断与逐步更新的父表一致，仅验证切点包含关系 |
| 净额复算 | 主稿第 9.4 节全部试验组及 Q=16 对照，双批索引、共享样例与高新建率估计 | 以字节计算后统一舍入。实际结构尺寸、提交开销、私有页与内核缓冲尚未测量 |

**发布条件。** W0–W5、A/B/C、连续伸缩、故障注入和实际负载须在对应平台分别给出原始记录。没有原生证据的项目保持未验证。一个监听的成功与一个包长档位的容量均不能外推到其他组合。

### 12.6　R4 十项故障注入清单

每项并行保存入口条件、原始轨迹、拒绝原因、资源峰值与最终状态。下表是未来验收标准，不代表平台实测通过。对每个成功切换的会话保留原 A 的引用链，源端口相同只能作为辅助证据。

| 编号 | 构造故障 | 必须观察到 |
| --- | --- | --- |
| P1-A | W0 的 OwnerReady 丢失，随后完成双角色 Stopped，保留 TCP，延迟最后一个借用方的 DetachAck。分别启用重装、禁用恢复、实际进程退出 | 核清前不重派，核清后原 PID 新访问期或稳定 Parked 可供 G3。换 PID 必须已回收。旧命令和借用回执无效，健康流持续推进，活体分支原 TCP 不断开 |
| P1-B | Resolve 先于首个 Register，再测 k 暂拒，k+1 释放才有额度。交换成功、重试、ACK 遗失、Resolve、Abort 与 F+1。分别让 R1 发出后的终拒在 Drained 前到达和在已声称 Drained 后暴露 | 早到 Resolve 留下终态，迟到登记只清引用。k 在原位收敛，无重复 Add 和业务重发。未核实 A 不算可迁移，真实终拒锁存损失，错误的 Drained 失效。已成功的 k 不因旧暂拒或取消被改判 |
| P1-C | E 在空闲、预领、隔离或冲突退避时，增加精确、通配、跨族覆盖的 UDP 或 QUIC 监听。配合 TerminateOldest 和延期重试，再测不重叠地址 | 冲突在终止、bind 前报告，旧进程、端点和隔离截止不变，迟包不能进入新监听。不重叠对照能通过 |
| P2-A | 1,999 ms 发命令，2,001 ms 回执。另测 WouldBlock、重复送出、整体到期仍未发、已发却始终无回应和已复读但 Covered 慢 | 聚合超限与角色结论分开。未发过期授权不得穿越新尝试。只有查证未果者进入隔离，角色时钟不被重复消息延长 |
| P2-B | 相同目标 W0 上卡住 q4 首项 settled，维持 returned，q0 连续投递超过两个窗口。再阻塞某档归还、丢最后一次通知、挂起整个 PID | q4 的首洞不阻止 q0 推进。其余方向保底可用。分别给出 q0 和其他 PID 的最大缺口、拒绝及时延。整个进程挂起单列故障 |
| P2-C | 64 项可用时压入 65 个不同新键，再用 A 满 B 空的双池、候选提前锁项挤占原补给、设防中冲突和候选交付未确认复测 | 设防前发现不足则延后。设防后保包并立即撤销，先恢复补给、后复读。冻结造成的丢失必记损，候选无实额不得开放 |
| P2-D | 取包后未发布、已发布未接纳、已发成功三处分别 Pause 后 Abort，再插入真实撤权和旧 Resume | 无故障时原版本、队列和截止不变，前两项各处理一次，第三项不重发。真撤权后绝不复活 |
| P2-E | 关闭客户端端口触发 ICMP，同时混入健康流、上游错误、POLLERR 与可读共现、截断和失效唤醒 | 不按观察 PID 误关其他 A，截断完整计损，错误有限退避，控制与健康数据仍推进。输出 CPU 与最长无成功接收间隔 |
| P2-F | R1 在版本 10 启动，R2 独立提交版本 11，R1 回调迟到。混入操作重复、请求槽复用、真实依赖改变与冻结 | R1 可合并则保留两项结果且仅执行一次。陈旧结果无副作用，无法核实的在途操作阻止正常交接 |
| P2-G | C0 和 C1 都继承 A，C0 完成 Del，延迟 C1 筛选。再插入父 FD 复用、候选取消、无关模块补拉和子进程死亡 | 最后一个实际引用解除后才起算隔离。丢失筛选证明时保持占用。逐项与批量证据给出相同结论，并报告峰值及回收时间 |

**交叉场景。** G1 已 Frozen 后才让 Response 1 进入 A。在 G2 目标执行 OwnerGrant 之前挂起该身份，保证没有提前读走响应，核验已确认安全的其他读者可直收。让该进程撤权后保留 TCP，并把最后一个借用压到 G3 请求之后。第一次 G3 必须明确 busy。核清后分两轮独立测试，分别让同 PID 重装或在禁自动恢复时直接由 G3 接管 Parked。保持 R1 未过期、客户端不发 R2，只有恢复后的唯一 Owner 可从原 A 读回。故障期的缺口单报，不计入正常十二轮。再用不停流的 C 验证新请求由有效新代接纳而旧响应仍按原决策完成。

## 13　建议审查的决策

1. **交接粒度。** 四层托管代理默认选 Datagram，按完整数据报接管上下行。Request 由业务模块显式声明并保留跨代请求关联。Session 只作传统排空对照。按第 12 节分别验收，不把请求级承诺套给透明四层。
2. **平台准入。** Linux 固定组每物理队列单读者。Windows 首选一个独占绑定的公共 socket、同代多进程并发直收、每会话唯一 Owner。仅允许同代一次有界转交。独立组留作对照。原生数据不支持时报告失败，不以单读者替代。
3. **首版兼容范围。** 建议把 Managed 监听集合、接收模型、交接粒度、分片数与布局设为 Master 生命周期内固定，原有单队列 UDP、TCP、TLS、QUIC 与 HTTP/3 保持原行为。新模式不兼容的跨 Master upgrade 明确拒绝。
4. **失败策略。** 允许先服务的未登记窗口单列风险。正常 reload 不放弃仍有效的已托管会话，转交水位、最终增量或用户态待发无法收敛时回滚候选。服务恢复与性能上限必须由实机证据确认。
5. **内存与复用。** 以两组逐 q 方向环、按源分级池和独立退役证明作为原型。第 10 节均衡试验组用于复测，不预设生产默认。端点清单贯穿所有 UDP 绑定，透明代理不承诺隔离期外的迟包可辨识。

**实施后的交付记录。** 按平台和用例列出通过、失败、未验证三类，附提交号、代码位置、实际命令、原始收发与进程证据、负载和复现步骤。单项验证只支持该项结论。当前未运行 A、B、C 或 W0–W5。

本次止于设计评审。没有实现新 API、修改仓库代码、执行新功能测试或给出未经验证的性能数据。
