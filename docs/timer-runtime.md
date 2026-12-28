# 定时器运行时与性能对照

[返回文档目录](README.md) · [配置与接口](#1-配置与公共接口) · [后端与预算](#4-后端复杂度与合作式预算) · [验证](#7-验证方法与结果边界) · [队列实验](#timer-queues) · [热点续期](#timer-hot-reset)

Master 与各 worker 分别拥有私有定时器。生产可选时间轮和侵入式红黑树。读历史基准时，请区分参考树与生产树，后者的实测见 [Linux 组件基准](linux-performance.md#linux-components)。

公共 API 速查见 [README](<../README.md#定时器进程私有双后端与公共接口>)；实现入口是 [timer](<../src/timer.rs>)、[生产 RB](<../src/timer/rbtree.rs>)、[Master](<../src/process/master.rs>) 和 [Worker](<../src/process/worker.rs>)。

## 1. 配置与公共接口

```toml
[timer]
backend = "wheel" # 缺省值；也可为 "rbtree"
```

顶层 `Config.timer.backend` 使用 `TimerBackend::{Wheel, RbTree}`；serde 名称分别是小写 `wheel` / `rbtree`。省略 `[timer]` 或 `backend` 都选 Wheel；未知名称、错误类型和未知字段应由严格配置解析拒绝。这不是 `[modules.timer]`，也不是 Cargo feature；不需要编入某个业务模块才能使用 RB。默认和校验见[配置实现](<../src/config.rs>)。

```rust
use aeg_maia::timer::{DispatchBudget, TimerBackend, TimerService};
use std::time::Duration;

fn main() -> Result<(), aeg_maia::timer::TimerError> {
    let timers = TimerService::with_backend(TimerBackend::RbTree);
    assert_eq!(timers.backend(), TimerBackend::RbTree);
    let id = timers.schedule_once(Duration::from_millis(20), |_| {})?;
    timers.reset(id, Duration::from_millis(40))?;
    // 仅独立事件循环自行派发；模块的 ctx.timers 已由 Worker core 驱动。
    let _stats = timers.dispatch_with_budget(DispatchBudget::default());
    timers.cancel(id);
    timers.shutdown();
    Ok(())
}
```

`TimerService::new()` / `default()` 等价于选择 Wheel。后端在构造时固定，没有在线切换接口；`backend()` 只读查询。`schedule_once` / `schedule_at`、`schedule_interval`、`cancel`、`reset` / `reset_at`、`contains` / `len` / `is_empty`、派发、超时查询及关闭接口在两种后端共享同一语义。业务不直接接触队列链接。

## 2. Master 与 Worker 的职责边界

| 角色 | 队列建立与所有权 | 定时工作 | 驱动位置 |
| --- | --- | --- | --- |
| Master | 按启动配置建立唯一的本进程私有服务 | 建代 startup、补生 startup、drain、kill、restart backoff | Master 主循环 |
| 每个 Worker | 启动后按收到的配置快照建立全新私有服务 | 本进程模块的单次 / 周期业务任务 | 本 Worker 主循环 |

没有跨进程的 timer 服务，也没有 Master 替 Worker 派发业务回调。Linux 上 fork 的地址空间复制不等于共享队列：子进程不使用或驱动继承的监督器状态，而是创建自己的 `TimerService`。WorkerContext、TimerId、TimerEvent、链接、回调及监督 action inbox 都是私有 Rust 对象，**不进入共享内存或 IPC**。不同 Worker、新旧代及 Master 的计时原点、任务与取消操作互不影响。

配置快照经过既有 Master–Worker 控制通道传后端选择；Ready / Activate / QUIT / peer 身份更新等仍是既有进程管理 IPC，Linux 使用 TERM / KILL 信号，Windows 在有限排空期限耗尽时通过进程句柄终止 worker，然后等待系统确认退出。没有新增 timer IPC、timer FD 传递或共享内存队列，也没有定时线程、异步运行时或墙钟依赖。Master 必须保持单线程，并在 timer 派发结束、所有相关锁释放后才允许 fork。业务构造器 / 声明阶段不创建活动资源，见[生命周期契约](<module-assembly.md#必须遵守的-fork--生命周期契约>)。

### Master 监督事件

| 事件 | 注册 / 终止条件 | 到期动作 |
| --- | --- | --- |
| Pending 代 startup | 每个候选代一个总握手截止时间；成功 promotion 或 abort 时取消 | 握手未完成则清理候选代，保留原活跃代 |
| 活跃代补生 startup | 补生 worker 启动后计时，退役时保留，收到 Activated、Quiesced 或确认退出时取消 | 核对身份后终止超时进程，确认退出后仅活跃代按策略补拉 |
| drain | 退役且 `drain_timeout_ms > 0` 时注册；提前退出 / 升级终止时取消 | 仍在排空则请求终止，开始 kill 倒计时 |
| kill | 从请求终止起计算 `kill_timeout_ms`；退出时取消 | 身份仍匹配且尚未退出则强制终止 |
| restart backoff | 确认意外退出后，沿用每 slot 失败窗口与退避预算 | 仍属活跃代、未停止且 slot 空闲时重新启动 worker |

`drain_timeout_ms = 0` 保留**无限排空**契约：正常优雅退役不建立 drain timer，不自动 TERM，也不因此开始 kill timer。显式快速停止、通道失败等已有强制策略仍独立生效；timer 重构不把它们变成无限等待。退役代不补生，停止阶段取消待补生，不因遗留事件重新创建 Worker。

监督回调只向本地 `SupervisorInbox` 投递 action，**不在回调内发信号、fork 或修改进程表**。`dispatch_with_budget` 返回后，主循环取出 inbox 的一批事件并释放 inbox 锁，再执行动作；此时也不持 timer 队列锁。子进程相关事件携带完整 `slot + generation + incarnation + pid` 身份和触发的 `TimerId`；Pending 事件携带 generation 与 `TimerId`。消费时同时核对现存状态、身份和当前 timer，不能只看 slot 或 deadline。

取消 timer 不能撤回已经进入 inbox 的事件，因此消费侧核验不可省略：旧代退出 / 回滚、slot 补生、重装同类 timer、停止等都可能使已投递 action 陈旧。Linux 通过 waitpid、Windows 通过进程句柄确认退出，控制通道 EOF 不能代替退出确认。

Pending 还保留 `startup_deadline`，仅作提交前 O(1) 硬边界 guard，防止超时 timer 因派发预算暂未处理而错误 promotion。若到期 timer 仍有积压，先暂缓提交并续跑派发；实际超时处理仍由 TimerService 投递监督事件驱动。这不是恢复 child / restart 截止时间全表扫描，也不意味着完全没有 deadline 比较。

### 各自主循环等待

- Worker 先处理控制 / 网络事件，再有界推进业务 timer，随后运行模块 tick；`next_timeout(10ms)` 保留正常 10ms 等待上限。业务只注册 / 取消 / 重置，不自行派发 `ctx.timers`。
- Master 处理信号、控制消息和回收，推进监督 timer 并在派发后处理 action；使用 `next_timeout(20ms)`，即既有 20ms 上限与下一个 timer 边界的较小值，并向上取整到毫秒，不逐轮全表扫描 child / restart 超时。
- 两者有到期维护或 READY 积压时下一轮零等待。Wheel 可能为粗层级联边界提前唤醒，这不等于提前执行回调。跨线程注册不会主动唤醒 poller，额外延迟仍受宿主循环正常最大等待和负载影响。

## 3. Intrusive 在这里的准确含义

`TimerEvent` 是事件 / 任务的同一份存储，直接包含截止时间、回调 / 周期及队列链接：

- Wheel 与 READY 使用事件内的 previous / next 链接、桶位置，桶只持 head / tail 等索引。
- RB 使用事件内的 parent / left / right、颜色及链接状态，服务持 root 和缓存的 minimum。
- `entries: HashMap<u64, TimerEvent>` 是事件存储及 ID 索引，不是“外部 timer 对象 + 另一个为每次入树分配的 Box 节点”。
- 所有链接以稳定 u64 事件 ID 寻址；HashMap 扩容移动条目也不会使链接失效。不依赖固定地址、Pin、悬空裸指针或 `unsafe` 链表操作。
- reset 摘下链接、修改同一事件的截止时间后重新挂入，复用原 ID、回调和嵌入节点；取消直接摘链 / 摘树，没有取消墓碑。RB 旋转 / 移植修改链接，不交换不同事件的身份或业务载荷。

这是**安全 Rust 索引式 intrusive 队列**，不是要求业务自行维护红黑树链接。模块连接 / 请求对象仍保存 `TimerId`，在 quiesce / stop / 对象生命周期结束时取消。丢弃 ID 本身不取消任务。回调可用本地 action 或 ID 关联业务状态，但 timer 服务并不自动拥有 / 管理整个业务对象。

“无单独 Box 树节点”不等于零分配：HashMap、Arc 回调、服务本身和存储增长仍可能分配；没有在本文测量分配字节、峰值内存或 RSS。生产 RB 是有旋转、颜色和黑高约束的红黑树，**不是 BTreeMap，也不是旧基准的 Box LLRB**。

## 4. 后端复杂度与合作式预算

| 项目 | Wheel（默认） | RbTree |
| --- | --- | --- |
| 截止索引 | 8 层 × 256 槽 + 占用位图 | `(deadline_tick, stable_id)` 有序红黑树 |
| 注册 / 取消 / 重置 | HashMap + intrusive 桶链，期望 O(1) | ID 定位期望 O(1)，树更新 O(log N) |
| 最早维护边界 / 截止查询 | 固定层数的位图探测；可能是早于截止的级联边界 | 缓存最小节点，O(1) 查询 |
| 每个维护单位 | 一次降层或进入 READY，同一节点可多次计数 | 一个 due 节点从树摘下并入 READY，删除 / 修复含在此单位内 |
| 集中粗层边界尚未到期 | 有级联工作，可跨轮续跑 | 无对应级联工作 |
| 集中真正到期 | 逐节点维护及 READY 回调，受双预算限制 | 同样受双预算限制，不一次性摘完全部 due 节点 |

Worker 默认每轮 `DispatchBudget { max_maintenance: 256, max_callbacks: 64, max_duration: 1ms }`；Master 使用同一默认有界派发策略。维护和回调计数独立，任一计数为零不禁止另一种工作；软耗时为零不执行维护 / 回调。兼容 `dispatch(n)` 沿用默认维护 / 耗时预算并将回调上限设为 n；n = 0 完全不工作。

Wheel 部分桶保留可取消 / 重置的链接，处理游标不越过未完成维护，位图跳过空桶，不按停顿时长逐毫秒空转。RB 每次仅处理预算允许的 due 节点，剩余节点继续在树内；READY 积压也继续保持可定位。`DispatchStats` 给出 maintenance / callbacks / has_pending / busy / elapsed，其中积压是快照，不保证返回后没有新工作。

软 1ms 在每个维护单位 / 回调前检查，不能抢占一次树修复、回调、捕获对象析构、锁等待或 OS 调度；不承诺单次派发硬小于 1ms。预算减少连续占用，但可能增加总处理轮数和到期延迟。Wheel 迁移数与 RB 摘树数不是同等 CPU 工作，不能把 maintenance 比值当加速比；复杂度也不能替代注册 / 更新分布、长停顿与真实 TCP/HTTP 尾延迟测量。

## 5. 两种后端共享的语义

- **时间**：使用单调 `Instant`，绝对截止时间 ceil 到 1ms，不提前执行。零延迟也只在后续派发触发，不在注册中内联；已过去且达到量化 tick 的任务可立即执行。亚毫秒周期 ceil 到 1ms；零周期报错。超范围 / 非法 reset 不破坏原任务。
- **ID 与 reset**：ID 只对创建它的服务有效，不复用；reset 保留回调 / ID。周期任务 reset 以新截止时间重启相位，周期不变。已触发单次任务的 ID 失效。
- **周期合并**：固定频率；自动错过多个周期合并成一次，下一次安装在已观察时间截点 `observed` 之后，而非滞后的 Wheel 处理游标之后。下一次在回调之前安装，回调可用自身 ID cancel / reset；显式 reset 到过去或新建立即任务可在同轮再次执行，仍受预算限制。
- **排序**：RB 的待到期索引有序不等于对全部维护 / READY / 重入回调提供全局截止顺序承诺。同截止时间顺序不保证。
- **锁与重入**：回调在各自派发线程同步、队列锁外执行；回调和捕获对象析构可重入注册 / 取消。cancel / shutdown 不能保证阻止已选中的回调；递归或并发派发不并发执行回调，返回零工作 / busy。panic 向调用者传播，派发门被释放，不毒化队列锁；周期的下一次仍已安排。
- **关闭**：shutdown 永久关闭全部 clone，丢弃待执行任务，不等待已选中回调；幂等。丢弃一个 clone 不关闭其他 clone；捕获 service 强 clone 的引用环需 cancel / shutdown 解除。
- **Worker 生命周期**：QUIT 期间继续派发，模块在 quiesce 停止周期性新工作，在 stop 取消任务。timer 本身不延长 `is_drained`；需要等待的业务状态应纳入模块排空判定。正常退出、启动失败、运行失败均由 core 在模块 stop 之后 shutdown，并有析构兜底。

## 6. Reload 与控制协议

同 backend 的配置更新沿用正常建代、Ready / Activate、promotion / 回滚流程。新旧 Worker 各自保留配置快照和定时器队列，同时访问同一块[跨代共享区](<../README.md#跨代共享区>)。**不同 `timer.backend` 的 reload 在生效前明确拒绝，保留当前服务与活跃代，需要启动新 Master**。符合条件的服务可用 [二进制热升级](../README.md#二进制热升级) 接管 TCP、UDP 和 QUIC 监听。不迁移 live timers，不在旧 Worker 中改树，也不允许 Master 监督队列悄悄使用另一后端。省略 backend 等于 Wheel，故当前运行 RbTree 时删除该配置也属于后端变更。

[控制帧](<../src/ipc.rs>)和[进程协议](<../src/process/protocol.rs>)使用 **v6**，拒绝 v1 到 v5 控制帧及旧 JSON 帧。配置快照在 `workers` 后编码 `network_event_batch`、绑核策略、可选的 worker 身份和资源限额。内存参数依次为 `shared_bytes`、`region_bytes`，定时器后端仍使用 v3 引入的标记。后端标记按枚举校验，定时器对象和回调保留在各进程中。原有帧头、长度、FD、保留位及配置边界检查继续生效。[peer 业务数据帧](<../src/peer.rs>)使用独立协议，格式保持不变。

## 7. 验证方法与结果边界

下列命令按层验证。第 8 节记录 2026-12-13 当时版本的结果。

1. **配置 / IPC**：缺省与 Wheel / RbTree 解析、序列化 / 配置快照往返；非法 backend / tag 和未知字段拒绝；拒绝旧版本控制头；peer 数据协议不变。
2. **公共服务语义**：两后端运行相同的 no-early、ceil 1ms、cancel、reset、周期合并、READY 积压、独立 / 零预算、重入 / panic、shutdown / 捕获析构回归，核对每个 ID 而非仅总数。
3. **结构不变量**：[后端回归](<../src/timer/backend_tests.rs>)对 RB 核对根黑、无相邻红、左右黑高相等、BST 顺序、parent / child / minimum 与 entries / READY 一致；混合插入 / 删除 / 重置 / 派发与独立模型比较。Wheel 核对占用位图、分层 / 桶链接、部分维护续跑与时间跳跃。
4. **真实进程**：[timer_runtime](<../tests/timer_runtime.rs>)在 Linux 和 Windows 上对两个 backend 分别验证 Worker 主线程派发、启动失败清理、新旧代隔离、stop 后 shutdown、维护 / 回调积压期间 tick 进度，以及 Master startup、排空超时与终止、restart backoff、后端切换 reload 拒绝和同 backend 换代。陈旧监督事件需另由确定性回归核对身份 / TimerId 拦截；不把进程测试的超时容差说成硬实时保证。

```sh
# core / 配置 / 控制协议 / 结构回归
cargo test --locked --lib
cargo test --locked --doc
# Linux 和 Windows 真实 Master / Worker：自带 Probe，无需业务装配产物
cargo test --locked --test timer_runtime
# 其余进程、业务装配与跨平台边界见项目验证说明
```

真实进程测试需在各自的目标系统运行。交叉检查或构建仅验证编译。完整装配 / HTTP / Echo 的准备和 `runtime-tests` 方法见 [README 验证](<../README.md#验证>)，各独立 crate 仍要单独测试。

### 微基准必须区分生产 RB 与历史 LLRB

当前[队列基准](<../src/timer/benchmarks.rs>)包含 `wheel_unbounded_maintenance`、`wheel_budgeted`、`intrusive_rbtree`、`llrb_budgeted`；[单热点基准](<../src/timer/benchmarks/hot_reset.rs>)包含后三种。`intrusive_rbtree` 使用公共生产服务的 RbTree；`llrb_budgeted` 是保留的[Box LLRB 参考实现](<../src/timer/benchmarks/rbtree.rs>)，不可混为同一后端。无维护预算 Wheel 仍保留 64 次回调上限，不是无限执行全部工作。

```sh
AEG_TIMER_BENCH_WARMUP=1 AEG_TIMER_BENCH_REPEATS=5 \
  cargo test --locked --release --lib timer::benchmarks::compare_timer_queues \
  -- --ignored --nocapture --test-threads=1
AEG_TIMER_HOT_WARMUP=1 AEG_TIMER_HOT_REPEATS=5 AEG_TIMER_HOT_UPDATES=1000000 \
  cargo test --locked --release --lib timer::benchmarks::hot_reset::compare_hot_timer_resets \
  -- --ignored --nocapture --test-threads=1
```

这是显式 ignored 微基准，不含真实网络请求。结果应记录版本 / 后端模式、OS / 目标 / CPU、优化模式、规模、种子、预热 / 重复数、各阶段和原始输出；单次派发 P99 不能代称 HTTP P99。线程 CPU / 批平均热点成本也不是整机 CPU 占比。新结果应单独保存，**不要覆盖历史 CSV**。

## 8. 历史集成验证（2026-12-13）

Rust 1.97.1；Windows原生测试与交叉构建；Linux实际执行环境为WSL2 docker-desktop、内核6.18.33.2-microsoft-standard-WSL2，目标x86_64-unknown-linux-musl，交叉链接使用LLVM ld.lld。以下Linux结果不是只做编译检查。

| 检查 | 实际结果 |
| --- | --- |
| Windows `cargo test --locked --all-targets` | 216 passed，2个性能目标按设计ignored |
| Linux/musl debug库测试，`--test-threads=16` | 280 passed，2个性能目标按设计ignored |
| 文档测试 | 5 passed |
| 配置 / IPC定向回归（计入库测试） | 15 / 20 passed，含非法backend表形式和v3精确帧容量 |
| timer定向回归（计入库测试） | 67 passed，2 ignored，含新增11项生产RB/双后端契约测试 |
| Master监督单测（计入Linux库测试） | 11项均覆盖Wheel/RbTree，子进程测试使用exec隔离 |
| Linux真实timer_runtime | 两后端全部业务生命周期、启动失败、32,768任务积压及监督场景通过 |
| Linux真实peer_runtime | 直连载荷、16KiB边界、respawn旧身份失效、新旧代通信通过 |
| Windows / Linux musl Clippy | `--all-targets --all-features -- -D warnings`通过 |
| 独立HTTP / Echo / 装配工具测试 | HTTP 95、Echo 4及装配工具各目标通过 |
| 格式 / 空白 | `cargo fmt -- --check`、`git diff --check`通过 |

真实监督确认：模块start被门控阻塞、业务timer未派发时，Master仍按startup超时清理；backend-changing reload拒绝且原代心跳持续，同backend换代成功；旧worker被SIGSTOP后观察到TERM pending，之后KILL并回收，新代继续存活；4个slot各3轮崩溃/补拉（含堵在start后再次被杀）后，新身份跨旧startup截止窗口继续心跳，未受陈旧事件影响。

两项ignored基准另以Linux release小规模smoke显式执行通过：队列N=1024/repeat=1/四模式；热点N=1024/updates=10000/repeat=1/三模式。只核对生产RB路由、操作结果及逐ID回调正确性，**不作为稳定性能结论，不覆盖历史CSV**。本轮未完整重跑百万更新性能矩阵或TCP/HTTP压力测试。

<a id="timer-queues"></a>

## 9. 队列维护与集中到期

以下两组实验均在 2026-12-13 改造前执行，对照的是旧时间轮与 Box LLRB。基准机器为 Ryzen 7 9700X，Windows 上构建 x86_64 musl Release 后在 WSL2 实际执行，16 个逻辑处理器，未绑核。每档预热一次，再轮换顺序测五次。

[队列原始数据](benchmarks/timer/timer-queues-linux.csv)保留 1 万和 10 万任务的全部阶段。下表为 10 万任务的三个阶段。除最大值汇总五轮全部样本外，各列分别取五轮中位数。无维护上限组仍限制每轮最多 64 个回调。

| 场景 | 实现 | 单次 P99 中位数 (µs) | 五轮观测最大值 (µs) | 阶段总耗时中位数 (ms) | 派发轮数中位数 |
| --- | --- | ---: | ---: | ---: | ---: |
| 100k 同粗层边界，尚未到期 | 时间轮：无限维护 / 64 回调 | 9210.53 | 10414.57 | 9.211 | 1 |
| 100k 同粗层边界，尚未到期 | 时间轮：双预算 | 45.37 | 133.44 | 9.409 | 391 |
| 100k 同粗层边界，尚未到期 | 红黑树：双预算参考 | 0.82 | 1.00 | 0.001 | 1 |
| 100k 集中到期 | 时间轮：无限维护 / 64 回调 | 9.00 | 11745.64 | 19.921 | 1563 |
| 100k 集中到期 | 时间轮：双预算 | 35.60 | 173.29 | 17.565 | 1563 |
| 100k 集中到期 | 红黑树：双预算参考 | 27.68 | 115.90 | 24.002 | 1563 |
| 100k，停顿 7 天后恢复 | 时间轮：无限维护 / 64 回调 | 15.12 | 41057.88 | 45.011 | 1563 |
| 100k，停顿 7 天后恢复 | 时间轮：双预算 | 55.41 | 188.37 | 48.266 | 1589 |
| 100k，停顿 7 天后恢复 | 红黑树：双预算参考 | 29.90 | 172.86 | 27.170 | 1563 |

双预算把尚未到期的降层工作分摊到 391 轮，单轮最大占用从 10.41 ms 降至 133.44 μs，总耗时略增。参考树只需检查最小值。集中到期时只看 P99 会漏掉无维护上限组的 11.75 ms 尖峰。

在同一矩阵中，时间轮和参考树分别用 15.12 和 26.25 ms 入队 10 万项，用 20.32 和 85.93 ms 完成 20 万次混合取消与重置。更新频率、到期分布与停顿时长都会改变比较结果。

<a id="timer-hot-reset"></a>

## 10. 同一 ID 高频续期

[热点原始数据](benchmarks/timer/timer-hot-reset-linux.csv)包含 1 万、5 万和 10 万任务。每轮只重置其中一个任务 100 万次，更新段没有派发。下表为 5 万任务时每轮平均线程 CPU 成本的中位数。固定目标与每次读钟的相对续期分列。

| 场景（总计 50,000 个任务） | 时间轮 CPU ns/次 | 红黑树 CPU ns/次 | 红黑树 / 时间轮 |
| --- | ---: | ---: | ---: |
| 同一个截止 tick（仍执行完整重置） | 64.50 | 122.44 | 1.90× |
| 改变截止时间，但仍在同一桶 | 65.02 | 140.96 | 2.17× |
| 同层跨桶 | 71.77 | 153.74 | 2.14× |
| 四个目标期限跨层轮换 | 57.78 | 121.57 | 2.10× |
| 实际 reset(id, 30s)，包含读取时钟 | 82.62 | 144.04 | 1.74× |

包含读钟的 30 秒续期，在 1 万、5 万、10 万任务下，旧时间轮依次为 82.29、82.62、82.46 ns/次，参考树为 134.28、144.04、150.09 ns/次。热点具有很强的缓存局部性。跨层轮换只有四个目标位置，不能推断一般跨层操作更快。重跑时使用第 7 节的两个命令，保留各模式的名称和运行环境。
