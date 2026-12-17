# 定时器运行时：进程私有、intrusive 双后端

本文描述当前设计契约与验证方法；本轮实际结果见第8节，**没有给新生产后端套用旧参考树的性能数字**。公共 API 速查见 [README](<../README.md#定时器进程私有双后端与公共接口>)；实现入口是 [timer](<../src/timer.rs>)、[生产 RB](<../src/timer/rbtree.rs>)、[Master](<../src/process/master.rs>) 和 [Worker](<../src/process/worker.rs>)。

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

同 backend 的配置更新沿用正常建代、Ready / Activate、promotion / 回滚流程。新旧 Worker 各自保留配置快照和定时器队列，同时访问同一块[跨代共享区](<../README.md#跨代共享区>)。**不同 `timer.backend` 的 reload 在生效前明确拒绝，保留当前服务与活跃代，必须完整重启 Master**。不迁移 live timers，不在旧 Worker 中改树，也不允许 Master 监督队列悄悄使用另一后端。省略 backend 等于 Wheel，故当前运行 RbTree 时删除该配置也属于后端变更。

[控制帧](<../src/ipc.rs>)和[进程协议](<../src/process/protocol.rs>)使用 **v4**，拒绝 v1 到 v3 控制帧及旧 JSON 帧。配置快照保留 v3 引入的定时器后端标记，并依次编码 `shared_bytes` 和 `region_bytes`。后端标记按枚举校验，定时器对象和回调保留在各进程中。原有帧头、长度、FD、保留位及配置边界检查继续生效。[peer 业务数据帧](<../src/peer.rs>)使用独立协议，格式保持不变。

## 7. 验证方法与结果边界

以下是验证层级与复现方法；实际已执行范围和结果以第8节记录为准。

1. **配置 / IPC**：缺省与 Wheel / RbTree 解析、序列化 / 配置快照往返；非法 backend / tag 和未知字段拒绝；v1 / v2 控制头拒绝；peer 数据协议不变。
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

[旧队列报告](<timer-queues.md>)及其 [raw CSV](<benchmarks/timer-queues-linux.csv>)、[旧热点报告](<timer-hot-reset.md>)及其 [raw CSV](<benchmarks/timer-hot-reset-linux.csv>)仅保留先前 Wheel / Box LLRB 的参考实测。旧表的比例、验证通过数与环境不能直接作为本轮 intrusive Wheel / 生产 RB 的结论。本文不预告胜负，也不编造本轮性能或通过数。

## 8. 本轮集成验证（2026-12-13）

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
