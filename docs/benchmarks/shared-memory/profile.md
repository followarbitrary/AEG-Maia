# HTTP/1.1 代理尾延迟、火焰图与堆分配

**同机隔离复测中，两项历史回退都转为改善。** 加长均匀键相对 `f15046e` 的 P99.9 从 2,335.0 降到 2,243.8 µs（−3.9%），吞吐提高 8.5%。长窗口热点键相对 `84dc6e2` 从 2,278.8 降到 2,171.0 µs（−4.7%），吞吐提高 9.3%。热点键只有 5/12 轮更低，配对变化中位数为 +2.7%，证据弱于均匀键。前两批合并时热点键仍高 5.1%。[各批次的完整对照](profile-control.md)保留方向相反的结果。

**直接前版 `176df06` 已包含上轮时间读取优化。** 隔离复测中，8 组代理吞吐提高 1.2%–6.0%，两项目标依次提高 3.2%、4.5%。相应 P99.9 一项高 1.9%，一项低 6.5%。10 组每请求 CPU 和 PSS 中位数均下降。部分场景的吞吐或尾延迟仍有回退，不能据此保证所有场景均无损失。

把两批排除并行构建的默认程序对照合并，保留两批各自的所有有效轮次，不含临时时间片实验。相对 `176df06`，加长均匀键的 12 轮中位数从 2,201.9 降到 2,170.3 µs（−1.4%），长窗口热点键的 18 轮中位数从 2,236.3 降到 2,171.0 µs（−2.9%）。吞吐分别提高 3.6% 和 1.7%。同轮分别有 6/12、12/18 次 P99.9 更低。均匀键的配对变化为 +1.5%，仍有不确定性。

[隔离复测逐轮数据](profile-quiet.csv) · [四组火焰图](#火焰图和系统调用) · [堆分配](#堆分配和请求头复用) · [逐 Worker 时间线](#逐个-worker-核对最长空档) · [复测](#复测)

## 15.71 ms 共同停顿

历史记录能定位停顿前后各个 Worker 的进度。**无法从这份旧记录唯一还原宿主或来宾的调度原因。** [原事件](pause.md#1571-ms-当时发生了什么)出自 `50e340c` 插桩构建。第 18–20 段横跨 39.459 ms，中间只有 8 个标记。第 20 段的 64 个未决请求中，19 个还没到准入点，40 个已写完上游请求、尚未标记响应头，3 个处于响应头到下行 flush 之间，另有 2 个等待客户端收齐。同一轮 42 段共同空档覆盖 829 / 1,049 个尾部请求，占尾部总耗时 54.3%。保留这些请求的完整耗时。

### 逐个 Worker 核对最长空档

[逐 Worker 明细](pause-history-workers.csv)对应[原始空档](pause-history-events.csv)。对每个 Worker，合并其 16 条连接的服务端标记，取不晚于空档左端的最后一个标记和不早于右端的第一个标记。只有在端口和请求序号都相同、两侧标记均唯一时，才把这两个标记归到同一请求。复算全部 16 个窗口、16,777,216 个计时请求，共得到 45 段大于 1 ms 的空档，每段 4 条 Worker 记录。

`50e340c` 第 4 轮热点的 42 段中，有 31 段符合以下条件。至少一个 Worker 两侧的标记分别是同一请求的上游响应头解析完成（`head`）与下行刷新完成（`flush`）。其中 9 段有这样的请求在空档开始时已被客户端收齐。第 18、20、37、40 段中，四个 Worker 各自都在处理一个处于 `head → flush` 阶段的请求。下表给出最长的第 20 段，各时间相对空档起点，单位为毫秒。

| Worker | 上游头已解析 | 下行 flush 标记 | 客户端收齐 | 同连接下一次开始 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | −24.041258 | 17.713276 | 18.313445 | 18.313904 |
| 2 | −24.086008 | 17.245149 | 17.983777 | 17.984361 |
| 3 | −10.132955 | 28.914069 | 28.922819 | 28.923361 |
| 4 | −0.080750 | 15.713602 | −0.000791 | 0.000000 |

第 4 个 Worker 对应的客户端在空档前 791 ns 已收齐上一响应，空档起点正好开始下一请求。上一响应的服务端 flush 标记直到空档右端才出现。这解释了按未决请求划分时只有 3 条位于 `head → flush`，按 Worker 相邻标记统计却有 4 条。上游迟迟未返回响应头或下行字节迟迟未送达，均不足以单独解释这次共同停顿。标记之间还可能包含响应处理、非阻塞写入、其他连接工作和线程调度。这里无法单独测出 `flush()` 的调用时长，也无法据此判断宿主或来宾在何时停止调度。

[同步观测](pause-observe.md)提供了另一条证据。相同机器上复现的 16.001 ms 空档内，两个上游也没有写入标记，4 个 vCPU 心跳同时迟到 15.490 ms，宿主 16.550 ms 内只给虚拟机进程记了 0.7345 ms CPU。这类事件与虚拟机整体缺少执行时间吻合。另一次 15.368 ms 空档期间虚拟机仍使用约 2.57 核。空闲复测的尾部请求有 88.3% 与客户端线程或服务 Worker 的可运行等待重叠。要区分原事件的宿主抢占、虚拟化阻塞和来宾内部排队，需要当时同步采集的调度轨迹。下面的 CPU 样本只能解释线程运行时的工作量。

## 火焰图和系统调用

在带帧指针的 release 副本上，使用 perf 7.3.11 按 997 Hz 采集四个 Worker 进程的 `task-clock:u`。每版两种键各 1,048,576 次请求，共 17,163 条栈。分析对象是运行中的用户态指令，包含系统调用返回点附近的样本。采样过程中宿主还有其他任务，样本总数、栈宽都不能解释线程离开 CPU 的时间。图中宽度是同一图内的样本占比，悬停可看完整名称和数量。

[逐项计数](profile-stacks.csv)中的时钟叶帧是 `__clock_gettime`。后三处业务调用点按该叶帧往上两层归类，编译器内联会影响归属。vDSO 和搜索器分别按栈内出现 `__kernel_clock_gettime`、`FinderBuilder::build_forward` 计数。

| 键 | 栈数 | 时钟叶帧 | Dial::resolve | Pool::checkout | ConnectionReactor::service | vDSO 栈 | 搜索器构造栈 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 均匀 | 3,838 → 3,986 | 284 → 186 | 43 → 0 | 33 → 0 | 10 → 0 | 55 → 128 | 18 → 0 |
| 热点 | 4,794 → 4,545 | 324 → 257 | 36 → 0 | 43 → 0 | 11 → 0 | 64 → 124 | 25 → 0 |

**时钟读取有一部分转到了 vDSO。** 新版 `[unknown]` 叶帧中，均匀 127、热点 120 个的上一层是 `__kernel_clock_gettime`。未把它们算作消失的开销。`Scheduler::network_ready` 和 `Pool::retain` 仍有较多读钟样本，分别要建立本轮处理时间和新的空闲期限，保留精确时刻。零样本仅表示此轮未采中。

| 键 | 前版 | 本次 |
|---|---|---|
| 均匀 | [176df06](profile-before-uniform.svg) | [优化后](profile-after-uniform.svg) |
| 热点 | [176df06](profile-before-hot.svg) | [优化后](profile-after-hot.svg) |

[独立系统调用计数](profile-clocks.csv)在预热后用 `perf_event_open` 跟踪四个 Worker 主线程的 `syscalls:sys_enter_clock_gettime`，直到客户端结束。两种键各两轮，每轮 131,072 请求。每请求平均 **7.64 → 5.12 次（−33.0%）**。包括事件循环在内，不能把全部差额都归到一个函数。火焰图、内核计数与堆采样分开运行，均不参加吞吐或延迟统计。

1. [连接建立](../../../modules/http/src/reverse_proxy/dial.rs)前和[取空闲连接](../../../modules/http/src/reverse_proxy/pool.rs)后需要判断绝对截止时间。Linux musl 上 [deadline_reached](../../../modules/http/src/clock.rs) 先取得 `CLOCK_MONOTONIC` 原点 R，再取得同一单调时钟的 `Instant` 原点 A。当前原始值为 r 时，A + (r − R) 是采样时刻的上界。初次抢占只会扩大余量。实现用时长比较避免加法溢出。严格早于截止点才跳过第二次读钟。相等、超出、时间差为负或无法转换时再读 `Instant::now()`。其他目标保持原判断。截止时间创建、定时器、到期处理和跨进程时钟都未使用这个估计。
2. [主动健康检查](../../../modules/http/src/reverse_proxy/health.rs)的待执行和执行中队列都为空，或 [Reactor](../../../src/net/reactor.rs) 没有待握手连接时，各自略过一次无消费者的时间读取。检查队列仍在同一把锁内访问。未改事件预算、重试、超时、调度优先级、共享内存结构、发布顺序和持锁进程死亡接管。
3. [HTTP/1 解析器](../../../modules/http/src/v1/parser.rs)对至少 64 字节的待查片段复用 `memmem::Finder`，避免逐请求为分隔符初始化搜索器。短片段继续走短输入分支。扫描起点、跨块匹配、431 优先级和头部限制保持不变。

## 堆分配和请求头复用

[按申请大小汇总](profile-heap.csv)使用[独立分配器探针](../../../tools/shared-memory-bench/heap.rs)转发给 System。Worker HTTP 启动后开始，进入 stop 时结束，统计所有线程。每组 524,288 次计时请求，另有 64 次预热和少量生命周期分配。重分配按新大小归类，4,097 表示大于 4,096 字节。记录调用次数，不据此推算存活内存或泄漏。

| 键 | alloc | alloc_zeroed | realloc | 9–11 B alloc | 312 B alloc | 688 B alloc |
|---|---:|---:|---:|---:|---:|---:|
| 均匀 | 1,230,818 → 1,050,599 | 28 → 28 | 127 → 126 | 179,960 → 16 | 524,407 → 524,379 | 524,352 → 524,352 |
| 热点 | 1,050,832 → 1,051,435 | 28 → 28 | 65 → 74 | 8 → 8 | 524,352 → 524,352 | 524,352 → 524,352 |

均匀键的 `X-Forwarded-For` 在 9、10、11 字节之间切换。前版 `__libc_malloc_impl` 的直接调用者里有 5 个样本来自 `fill_text`，新版为 0。结合按大小计数和指针复用测试，均匀键总 alloc 减少 14.6%。热点键输入等长，原本就没有这批分配，alloc 总数多 603 次（0.06%）。**不能用这个改动解释热点键的尾延迟变化。**

两版诊断副本用编译期大小断言核对了 `UpstreamBody` 的 312 字节和 `Relay` 的 688 字节。[代理](../../../modules/http/src/reverse_proxy.rs)的 `prepare_relay` 与 [StreamResponse::new](../../../modules/http/src/types.rs) 仍出现在分配调用栈上。这两类对象持有连接、许可、解码进度和回池状态，保留独立所有权和析构时机。大小计数不能区分同尺寸的其他分配。

同一字段槽的旧容量和新值长度不同且都在 1–32 字节时，HTTP/1 请求和上游响应解析器共用一组短值槽。解析器把已清空的原缓冲放入线程本地的四个槽，按长度取模索引。先取再放，同槽的两种长度也能交替使用。容量必须精确匹配，避免改变请求的内存计费。等长路径跳过新槽。每线程额外保留至多 128 字节堆容量，另有四个 String 描述符，在本机共 96 字节。活动请求仍独占其字符串。

## 资源和 I/O 检查

[资源采样](profile-resources.csv)另用无插桩新版，每种键 1,048,576 次计时请求。预热后至客户端退出，四个 Worker 主线程分别进入 `connect` 30 次，两组各 120 次。预热后每个 Worker 有 25 个 FD，负载中最多 55 个，客户端全部退出后回到 39 个。热点组再等 32 s，约 30 s 时每个 Worker 降到 7 个，与 32 条上游空闲连接到期一致。四个进程的 PSS 合计峰值不到 5.7 MiB。采样期间未见 FD 单调增长。两个测试进程组均优雅退出，已检查原 Worker 的 `/proc` 目录消失。

| 检查项 | 检查结果和边界 |
|---|---|
| 冗余拷贝与分配 | 见上方采样。复用经清理的短头值。保留请求持有的字符串和跨异步边界的响应状态，避免借用已归还的输入缓冲。 |
| 缓存和池 | 本负载关闭[响应缓存](../../../modules/http/src/cache/store.rs)。开启时默认每个缓存 1,024 项、8 MiB、TTL 60 s，另有单对象上限。每个 Worker 的上游空闲池默认至多 128 个，30 s 过期。小请求头保留一个短 URI 和容量为 4 的头列表，每段至多 128 字节。上游响应头另有同样容量的字段列表。[方法和 ID](../../../modules/http/src/wire.rs)各至多 16 个 32 字节字符串。请求、预读、响应共至多 6 个 2 KiB 空缓冲。固定线程本地槽随线程释放，无按键增长或独立 TTL。 |
| 引用与句柄 | 池的空闲回调使用 `Weak` 和代次 ID。取出后再校验过期和 EOF，失败路径释放连接和许可。`Dial::cancel` 清理解析等待、连接尝试及描述符。有限观测无法排除所有长期泄漏。 |
| 连接和超时 | 下行 64 个持久 TCP 连接，客户端读写超时 5 s。上游复用前仍检查意外数据。连接超时最多 5 s，受健康节点分摊预算约束。默认代理响应、下行空闲、请求头、正文和写超时依次为 15、15、5、30、30 s。 |
| 逐条查询与扫描 | 两个固定 IP 上游，无 DNS、数据库或 Redis 操作。准入按 IP 分桶，清理分批限 128。空闲池小表至多 64 项，更大时使用索引。未覆盖大规模后端列表。 |
| 编解码 | [请求](../../../modules/http/src/reverse_proxy/request.rs)直接编码到线格式缓冲。[代理响应](../../../modules/http/src/reverse_proxy/response.rs)增量解码，至多 8 字节的预读正文内联保存。负载没有 JSON、Tensor 或大正文。 |
| 日志 I/O | 正式测量关闭访问日志。[有界日志队列](../../../src/logging/writer.rs)用 `try_send`，队满记录丢弃数，返回 `WouldBlock`。启动和退出日志在计时区间外，未评估高频开启访问日志或慢磁盘。 |

## 同机对照

同一台 Apple M3 Pro 上的 Podman Linux ARM64 虚拟机，4 vCPU、4 GiB，4 KiB 页，Fedora CoreOS 44，内核 `7.1.3-200.fc44.aarch64`。Rust 1.95.0 交叉编译 `aarch64-unknown-linux-musl`，HTTP-only release。前版和本次的装配 Cargo.lock 相同。两份历史基线沿用存档二进制，其锁文件没有前版已引入的 rustix 及相关依赖。

同一个[客户端](../../../tools/shared-memory-bench/bench.rs)走回环 HTTP/1.1，64 线程对应 64 条连接，每条预热一次，逐请求等待 `200` 和 `ok`，无流水线。每个 Worker 预热连接数相等。两台本地 Go 上游各用 `GOMAXPROCS=1`。总连接上限 256，单 IP 上限 128，信任回环代理。`X-Forwarded-For` 均匀遍历 256 个地址，热点只用一个。长和加长分别为每连接 8,192 和 16,384 次，其他组 2,048 次。除单 Worker 外使用 4 Worker，不绑核。静态请求直接返回同一正文。

[二进制校验值](profile-binaries.csv)列出全部正式服务、压测客户端和上游。首批与复核批次完成后，增加了字段容量边界的单元测试。重新构建的 ELF 与原版仅在 `.strtab` 的 85 个 LLVM 符号后缀上不同。所有可加载段逐字节相同，`llvm-objcopy --strip-all` 后两者 SHA-256 均为 `acdbcb147d4f9f04165b4a3df085b3e8d67ad6611fb7fdf5f0790dbdb5c49963`。隔离复测和静态同版对照均使用最终重建的未剥离文件。

[前两批和静态同版对照](profile-control.md)单列宿主负载、慢轮和时间片试验。下表只用[隔离批次](profile-quiet.csv)中 `host_busy_samples = 0` 的完整轮次，监控判定和重跑办法见[复测](#复测)。受干扰的尝试以相同轮号和不同 `attempt` 保留。没有按测量结果排除样本，也没有扣除请求内的停顿。

- 长窗口 12 轮，加长 6 轮，均包含历史版本 `reference`、直接前版 `before` 与本次 `after`，每六轮覆盖全部执行顺序。短代理 6 轮、静态 12 轮、单 Worker 6 轮，前后两版每轮反转。每轮先均匀键再热点键。共 88,080,384 次计时请求。
- 先用每轮全部连接的耗时按最近秩取 P99 和 P99.9，再按版本取跨轮中位数。变化为中位数之比减一，配对列先算同轮变化再取中位数。更低或更高轮数只算严格改善。CPU 和排队汇总所有 Worker 线程的 `/proc/<pid>/task/*/schedstat` 增量，再除以请求数，PSS 为计时开始约 100 ms 后各 Worker 合计。超过 2 ms 的次数跨轮求和。
- 第一张表对照此前出现 +3.7% 和 +10.6% 的历史版本，后两表统一用 `176df06` 为直接前版。百分比按 CSV 数值计算，表格另做舍入，吞吐列 `ops_s` 逐轮取整。

| 场景 | 基线 | 请求/s | P99.9 µs | 配对变化 | 更低轮数 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 加长 · 均匀 | f15046e | 235,715 → 255,692 (+8.5%) | 2,335.0 → 2,243.8 (-3.9%) | -2.4% | 5/6 |
| 长 · 热点 | 84dc6e2 | 223,811 → 244,578 (+9.3%) | 2,278.8 → 2,171.0 (-4.7%) | +2.7% | 5/12 |

### 直接前版与本次默认启动

| 场景 | 请求/s | P99 µs | P99.9 µs | 配对 P99.9 | 吞吐更高 / P99.9 更低 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 加长 · 均匀 | 247,868 → 255,692 (+3.2%) | 778.5 → 789.0 (+1.4%) | 2,201.9 → 2,243.8 (+1.9%) | +1.9% | 5/6 · 3/6 |
| 加长 · 热点 | 252,384 → 258,976 (+2.6%) | 762.5 → 784.1 (+2.8%) | 2,289.1 → 2,144.3 (-6.3%) | -5.5% | 6/6 · 5/6 |
| 长 · 均匀 | 229,166 → 242,910 (+6.0%) | 863.8 → 923.5 (+6.9%) | 2,229.6 → 2,355.8 (+5.7%) | -3.4% | 9/12 · 7/12 |
| 长 · 热点 | 233,991 → 244,578 (+4.5%) | 815.2 → 828.5 (+1.6%) | 2,321.6 → 2,171.0 (-6.5%) | -4.4% | 7/12 · 7/12 |
| 短 · 均匀 | 222,778 → 233,433 (+4.8%) | 873.8 → 803.2 (-8.1%) | 2,311.3 → 1,829.2 (-20.9%) | -20.6% | 4/6 · 4/6 |
| 短 · 热点 | 232,544 → 235,240 (+1.2%) | 833.7 → 818.2 (-1.9%) | 2,118.0 → 1,958.0 (-7.6%) | -6.1% | 5/6 · 3/6 |
| 静态 · 均匀 | 581,400 → 543,479 (-6.5%) | 220.0 → 218.9 (-0.5%) | 392.5 → 486.5 (+24.0%) | -0.7% | 4/12 · 6/12 |
| 静态 · 热点 | 560,710 → 599,308 (+6.9%) | 189.0 → 161.2 (-14.7%) | 989.6 → 294.8 (-70.2%) | -34.5% | 8/12 · 9/12 |
| 单 Worker · 均匀 | 73,894 → 77,030 (+4.2%) | 1,009.4 → 962.7 (-4.6%) | 1,759.3 → 1,967.6 (+11.8%) | +10.5% | 5/6 · 2/6 |
| 单 Worker · 热点 | 74,642 → 76,931 (+3.1%) | 972.2 → 943.1 (-3.0%) | 1,761.5 → 1,689.6 (-4.1%) | -8.8% | 6/6 · 4/6 |

### 每请求开销和慢请求

| 场景 | CPU ns/次 | 排队 ns/次 | PSS KiB | >2 ms 次数 |
| --- | ---: | ---: | ---: | ---: |
| 加长 · 均匀 | 7,475 → 7,083 | 5,767 → 5,818 | 5,969 → 5,807 | 8,261 → 9,345 |
| 加长 · 热点 | 7,396 → 7,013 | 5,710 → 5,857 | 5,954 → 5,793 | 8,792 → 7,559 |
| 长 · 均匀 | 7,568 → 7,222 | 6,045 → 6,056 | 5,962 → 5,807 | 11,385 → 15,168 |
| 长 · 热点 | 7,463 → 7,113 | 5,863 → 5,955 | 5,950 → 5,792 | 11,285 → 10,584 |
| 短 · 均匀 | 7,651 → 7,209 | 5,928 → 5,740 | 5,970 → 5,808 | 1,342 → 693 |
| 短 · 热点 | 7,472 → 7,168 | 5,806 → 6,285 | 5,960 → 5,794 | 919 → 868 |
| 静态 · 均匀 | 3,155 → 3,000 | 2,464 → 2,335 | 5,320 → 5,169 | 713 → 921 |
| 静态 · 热点 | 3,054 → 2,959 | 2,290 → 2,282 | 5,302 → 5,154 | 983 → 533 |
| 单 Worker · 均匀 | 7,763 → 7,311 | 8 → 9 | 3,884 → 3,827 | 687 → 853 |
| 单 Worker · 热点 | 7,661 → 7,379 | 9 → 8 | 3,882 → 3,824 | 724 → 676 |

### 哪些差异还不能排除

- [隔离批次](profile-quiet.csv)共 42 个有效轮次。长窗口有 2 个受干扰的尝试，连同重跑共 14 次，其他窗口均一次完成。热点键长窗口的 P99.9 及 >2 ms 请求总数都低于直接前版。均匀键加长和长窗口的 CPU 虽降低，P99.9 和 >2 ms 请求却都有增加。单 Worker 均匀键吞吐提高 4.2%，P99.9 高 11.8%。
- 静态均匀键在主表中吞吐低 6.5%，P99.9 高 24.0%。[双标签复核](profile-control.md#静态路由同版交错)使用同一批二进制，短窗口均匀键反而吞吐高 5.4%、P99.9 低 41.1%。短、长静态热点键吞吐分别提高 0.6% 和 1.0%，P99.9 却高 56.3%、72.4%。短窗口新版的同一文件仅改变执行位置，均匀键吞吐中位数就相差 11.7%。同版差异说明可重复性有限，不能据此消除观察到的回退。
- [另一批每组六轮的受控比较](profile-control.md#排除并行构建后的启动参数对照)中，默认新版相对同轮 `176df06` 的加长均匀键、长窗口热点键 P99.9 分别降低 6.0% 和 4.2%，吞吐提高 3.8% 和 0.4%。另给新版设置 350 µs 普通调度时间片后，两组 P99.9 相对前版分别下降 31.1% 和 32.6%，但其他组有吞吐损失。该选项仅用于诊断，未改默认启动行为。
- [单 Worker 追加复核](profile-control.md#单-worker-两版复核)中，均匀键每连接 2,048、8,192 次的 P99.9 分别高 2.0%、0.1%，吞吐分别提高 4.7%、3.6%。两个窗口的热点键 P99.9 分别低 1.7% 和 2.4%。

## 正确性和崩溃恢复

- macOS 上 Core 484、Echo 8、HTTP 1,051 项通过。Linux ARM64 调试版 Core 611、Echo 8、HTTP 1,119 项通过。新增用例覆盖截止点相等和估计误差、字段槽同索引冲突、并发持有、空值、UTF-8 和容量边界。连接池原有的过期复核、旧定时器与迟到唤醒用例一并运行。
- Linux 装配通过 runtime 43、HTTP 137、HTTPS 33、CLI 8 项，以及真实 Worker 间通信、两套定时器后端的退出、重载和重新拉起。显式运行默认忽略的代理并发 1 项、HTTP/3 WebSocket 与多路代理 4 项。没有执行其余全部忽略项。
- Linux 发布版 Core 611 项通过。[共享内存多进程测试](../../../tests/shared_memory.rs)调试版 21 轮、发布版 20 轮通过。覆盖四进程各十万次累加、唯一插入、MPMC、独立分片、持锁进程死亡、恢复期间再次死亡及损坏隔离。
- Core、Echo、HTTP 通过格式检查，macOS、Linux ARM64 musl、Windows GNU 目标的全目标 Clippy 均以警告为错误。解析器基准完成编译。Windows 未做原生运行。采样及分析工具 12 项测试通过。旧时间戳的阶段、空档、事件、轮次和独立生成的逐 Worker 明细共五张表均逐字节匹配。

另在 Linux 以 350 µs 时间片启动装配服务。用 `sched_getattr` 核对父进程与 fork 子进程的策略均为 0，时间片均为 350,000 ns。runtime 43、HTTP 137、HTTPS 33、显式代理并发 1 和 HTTP/3 WebSocket 与多路代理 4 项再次通过。最终重建的服务与隔离批次实际使用文件逐字节匹配。

## 复测

使用已缓存依赖的 Linux ARM64 环境，Python 3.10+。从[上一轮脚本](steady.md#复测)执行到 `assemble` 函数定义结束。实测在 macOS [交叉编译](README.md#复测)，构建加 `--target aarch64-unknown-linux-musl`，复制产物时在 `release` 前加对应目标目录。在 Linux 来宾中运行下列测量，保持二进制在来宾中可按原路径读取。以下命令描述负载，正式测试须另外监视宿主活动。

```sh
checkout_copy B f15046e
checkout_copy C 84dc6e2
checkout_copy D 176df06
checkout_copy E HEAD
for v in B C D E; do assemble "$v"; done
go build -C tools/http-load -mod=readonly -o "$base/origin" .
python3 "$tool/build.py" "$base/src-C" "$base/probes-C" --tails
client=$base/probes-C/bench
measure() {
    name=$1
    n=$2
    rounds=$3
    workers=$4
    shift 4
    MAIA_BENCH_REQUESTS=$n python3 -B "$tool/run.py" "$base/$name.csv" \
        "$base/D" "$base/E" --only http --plain --tails --client "$client" \
        --workers "$workers" --rounds "$rounds" "$@"
}
matrix() {
    tag=$1
    long_rounds=$2
    extended_rounds=$3
    short_rounds=$4
    shift 4
    measure "$tag-long" 8192 "$long_rounds" 4 --proxy-origin "$base/origin" --reference "$base/C" "$@"
    measure "$tag-extended" 16384 "$extended_rounds" 4 --proxy-origin "$base/origin" --reference "$base/B" "$@"
    measure "$tag-short" 2048 "$short_rounds" 4 --proxy-origin "$base/origin" "$@"
    measure "$tag-static" 2048 12 4 "$@"
    measure "$tag-one" 2048 6 1 --proxy-origin "$base/origin" "$@"
}
matrix test1 12 12 12
mkdir "$base/slice"
cat >"$base/slice/server" <<EOF
#!/bin/sh
exec chrt -o -T 350000 0 "$base/E/server" "\$@"
EOF
chmod +x "$base/slice/server"
matrix confirm 8 8 12 --variant "$base/slice"
matrix quiet 12 6 6
for n in 2048 8192; do
    measure "pairs-$n" "$n" 12 4 --reference "$base/D" --variant "$base/E"
done
measure slice-long 8192 6 4 --proxy-origin "$base/origin" --variant "$base/slice"
measure slice-extended 16384 6 4 --proxy-origin "$base/origin" --variant "$base/slice"
measure slice-short 2048 6 4 --proxy-origin "$base/origin" --variant "$base/slice"
measure slice-static 2048 6 4 --variant "$base/slice"
measure slice-one 2048 6 1 --proxy-origin "$base/origin" --variant "$base/slice"
measure slice-static8192 8192 6 4 --variant "$base/slice"
measure single-2048 2048 12 1 --proxy-origin "$base/origin"
measure single-8192 8192 4 1 --proxy-origin "$base/origin"
python3 -B -m unittest discover -s "$tool" -p 'test_*.py'
```

复核批次要求来宾支持普通调度策略下的 `chrt -T`。隔离批次、追加的时间片和单 Worker 对照中，宿主用 `ps -Aco comm=` 每约 0.5 s 检查 `cargo`、`rustc` 及虚拟机进程数，若有构建、多于一台虚拟机或采样间隔超过 2 s 则递增计数。通过共享目录原子替换状态文件。来宾在每轮开始前等计数稳定约 2 s，结束 0.55 s 后再次检查。计数变化时，保留全部原始行，在相同顺序下重做整轮。此监控针对本次宿主环境，上面的通用命令没有自动启动监控。

**单独采样**。Linux 来宾中需有 perf，允许对本用户的 Worker 记录 `task-clock:u`，并保留符号和帧指针。实际来宾原先没有 perf，临时解包经 RPM 签名验证的 Fedora perf 及依赖。下方 `FG` 指向 [FlameGraph](https://github.com/brendangregg/FlameGraph/tree/41fee1f99f9276008b7cd112fca19dc3ea84ac32) 工具目录。只在独立源码副本里启用计数分配器。不要将采样二进制用于正式对照。

```sh
checkout_copy PD 176df06
checkout_copy PE HEAD
checkout_copy HD 176df06
checkout_copy HE HEAD
for v in HD HE; do python3 -B "$tool/timing.py" heap "$base/src-$v"; done
for v in PD PE HD HE; do
    (export RUSTFLAGS="-Cforce-frame-pointers=yes"; assemble "$v")
done
sample_workers() {
    kind=$1
    count=$2
    prefix=$3
    MAIA_BENCH_REQUESTS=$count python3 -B "$tool/run.py" "$base/$kind.csv" \
        "$base/$prefix"D "$base/$prefix"E --only http --plain --tails \
        --workers 4 --rounds 1 --proxy-origin "$base/origin" --client "$client" \
        "--$kind-dir" "$base/$kind"
}
sample_workers perf 16384 P
sample_workers heap 8192 H
for f in "$base"/perf/*/perf.data; do
    perf script -i "$f" > "$f.stacks"
    "$FG/stackcollapse-perf.pl" "$f.stacks" > "$f.folded"
    "$FG/flamegraph.pl" --hash --minwidth '0.35%' "$f.folded" > "$f.svg"
done
```

上面生成完整调用链。文中静态图在 `worker::run` 闭包截断外层启动栈，省略两个 crate 前缀、符号偏移与交互脚本。每个 `allocs-PID` 文件只写非零行，按 `bytes,alloc,alloc_zeroed,realloc,dealloc` 顺序汇总同一负载的四个文件。取时和连接计数另开无插桩服务，在客户端开始屏障前为四个主线程分别创建 `syscalls:sys_enter_clock_gettime` 或 `syscalls:sys_enter_connect` 事件，客户端退出后读取，不跟踪压测客户端和 Go 上游。

重放历史空档时沿用 [50e340c 的分段采集方法](pause.md#复测)。使用同一批二进制追踪和串行清单。原始文件没有入库，新采集的空档数量与位置会不同。

```sh
python3 -B "$tool/timing.py" report "$base/traces" "$base/diag.csv" \
    --gaps "$base/gaps.csv" --gap-details "$base/details" > "$base/stages.csv"
```

[分析脚本](../../../tools/shared-memory-bench/timing.py)校验请求数、时间顺序、阈值和分位数，`gap-workers.csv` 按 `round,version,case,workers,keys,event` 关联事件表。`worker` 按窗口内的文件名排序，从 1 开始。两侧最近的标记并列记 `tie`，缺失留空。仅两侧唯一、端口和序号相同的请求记录 `client_end_ns` 和 `next_start_ns`，最后一次请求无下一次开始。除长度 `gap_ns` 外，时间列均相对空档左端，单位为 ns。
