# 跨代共享内存

[模块接入](#模块接入) · [迁移与回滚](#迁移与回滚) · [改动清单与验收记录](benchmarks/shared-memory/validation.md) · [性能实测和复测脚本](benchmarks/shared-memory/README.md) · [尾延迟专项](benchmarks/shared-memory/tail.md) · [跨连接停顿与尾延迟](benchmarks/shared-memory/pause.md) · [火焰图与堆分配复测](benchmarks/shared-memory/profile.md)

## 生命周期

要在新模块中共享数据，可从[共享内存通用接口](core-shared-api.md)选择布局和挂接方式。常用数据结构见[共享内存容器](core-shared-containers.md)，自定义变长记录见 [Slab 与动态分配接口](core-shared-slab.md)。

| 时机 | 所有权和动作 |
| --- | --- |
| 配置检查 | `Module::shared_zones` 纯声明。Registry 按注册和声明顺序加上 `module::` 前缀，拒绝重复名字。计划还保留模块名的字节长度，`ZoneSpec::owner()` 可取回所属模块。Linux 和 Windows 计算原生对齐、锁和容量。macOS 可检查模块声明，原生映射 API 返回 Unsupported。 |
| 首次启动 | Master 在创建 Worker 前完成整块映射、锁、零值根、随机种子和 Slab 目录的初始化。最后以 Release 发布所有区域头的 ready 标志。任何可失败步骤出错都释放这次创建的资源。只有创建成功后才启动 Worker。 |
| Worker 启动或补拉 | Linux 单线程 Master 在无本进程持锁者时 fork，Worker 继承 memfd 的 MAP_SHARED 视图，关闭用于交接的描述符。Windows 同一可执行程序的 Worker 使用 Init 快照重算计划，按命名空间重开分页文件映射和内核互斥量。挂接时用 Acquire 检查头，不重建锁。 |
| 平滑 reload | Master 比较预算、完整的有序计划和区头。模块或名称、容量、类型、版本、分片数、关键参数、根长度或键语义变化均拒绝。预检通过后启动候选代，待其就绪再接流量，新旧 Worker 同步读写同一映射。失败回收候选，原代继续服务。 |
| 二进制热升级 | Linux 经 SCM_RIGHTS 传递已封定长度的 memfd，Windows 传递原映射和互斥量的命名空间。新 Master 用本地声明计算物理布局，核对预算、原生 ABI、布局摘要及区域头，直接挂接。校验失败则取消交接。旧 Worker 排空期间仍计入连接和缓冲总量。 |
| 退出 | Master 在确认子进程退出后更新共享退出目录，并向本地 Worker 发 RemovePeer。HTTP 只归还已退出实例的租约和负载。进程退出通知不操作共享锁。每进程最后一个句柄或守卫释放本进程视图，进程退出由 OS 兜底。Master 保留句柄直到子进程回收完毕。最后一个使用者退出后由内核释放资源。 |

reload 和带映射交接的 upgrade 都拒绝不兼容的计划，不复制或就地改写旧布局。候选 Worker 已经执行的业务写入不会由 Core 做全局回滚。模块必须保证启动操作可重复，先检查空间再发布，按实例归还临时资源。HTTP 为有效配置不同的上游组分配独立记录。保留组、活跃连接、IP 限额、缓冲占用、健康状态、调度权重和最少连接计数沿用现有规则。运行中调限额不会重置已有租约。进程内的连接、回调、定时器、Rust 所有权和本地 LRU 不进入映射。

[HTTP 缓存失效计数器](../modules/http/src/cache/shared.rs)放在原子区 `http::cache_epochs`。目标摘要包含明文或 TLS、Host 和 URI，同一目标的响应变体共用版本。独立路由按监听端点和目标摘要选槽，TCP 与 UDP 分别计数。默认路由覆盖所有继承端点，另保留模块级槽，以便全部换址后仍能跨代失效。写请求先递增相关计数器，再按目标摘要发布变更通知。其他 Worker 在查找和填充时核对计数器之和。涉及多个计数器时，Worker 在发布前先读取变更通知，再校验完整版本。未过期的内存副本在通知值未变时可跳过逐端点检查。缓存未命中、过期和回填仍需核对完整版本。其他独立监听对同一目标的写入会触发复查，只有相关计数器变化才会使该副本失效。这样，reload 前后同一端点在不同路由表间切换时，旧 Worker 完成的写请求仍能撤销新缓存。同槽的其他目标也可能失效。槽数为 `clamp(floor(region_bytes / 256), 1, 65536)`，每槽 8 字节，默认 4096 槽。计数器在 reload 与补拉时保留。只要沿用共享映射，兼容配置下的磁盘和共享响应仍可复用。

[HTTP 共享缓存区](../modules/http/src/cache/hot.rs) `http::cache_hot` 使用定长目录和有界环形区，保存回源登记和完整响应记录。只有本地未命中才查目录。读者检查完整键、逻辑偏移、过期时间和记录校验和，再通过本地缓存准入和写入版本校验。持锁进程死亡时清空可重建的目录，保留令牌序号。回源期间不持锁，持有者退出或租期届满后可接手。参见 [HTTP 容量规划](../modules/http/README.md#http-容量规划)。

## 布局与偏移

```text
Master mapping
├─ Accept Mutex
├─ Zone[0..N)  普通声明区、Core 退出目录和统计槽
│  ├─ Header (96 B)
│  │  ready | MAIAZN01 | identity | version | bytes/shard | root_offset
│  │  stride | shards | compatibility | parameter | layout | seed
│  └─ shard[0..S)  等步长
│     ├─ native lock + poison + hint | PID + dirty | alignment
│     └─ payload
│        ├─ Raw     模块字节
│        ├─ Atomic  对齐的 AtomicU64 数组
│        └─ Slab    root | pad8 | allocator (32 B) | pages × 16 B | pages × 4096 B
└─ AtomicU64[0..]  原公共槽，0 是 Echo shared
```

三种 payload 互斥。头部使用本机固定宽度整数，升级双方必须兼容平台、锁 ABI 和区域格式。identity 是种子、业务键标识、所属模块名长度和完整名称的摘要前 64 位，用于发现意外不匹配。Master 还逐项比较私有计划。偏移以私有计划为准，不能从待验证的数据计算裸指针。第 i 个分片根相对 Zone 头为 `root_offset + i × stride`。分片内的偏移从该根算起。单次检查覆盖下标、加乘溢出、区间和对齐。Header 的 layout 区分原始、原子和带根长度的 Slab。容量预算包含实际锁开销和填充。模块预算按 `minimum_zone_bytes(声明计划) - minimum_zone_bytes([])` 计算，须落在 `region_bytes` 内。运行时总长为 `shared_bytes + minimum_zone_bytes(物理计划) - minimum_zone_bytes([])`。

[Core](../src/process/ownership.rs) 另预留约 2 MiB，包含 132096 个进程槽、Master 序号、退出版本和 16 个独立统计槽。前 16 个没有额外键语义的标准 `Counter` 按模块名和区域名绑定统计槽，允许不同装配增减 Echo 等统计模块。模块看到的区域名称和顺序与声明一致，无法通过区域名访问 Core 的私有槽。新名称在升级提交后才永久绑定。正常回滚在候选 Worker 退出后清空并归还新槽。如果候选 Master 在清理前被强制终止，预留槽可能保留至映射销毁。可用槽耗尽时拒绝新增绑定。其余区域仍须按相同顺序声明并保持布局兼容。

各 Master 分配互不重叠的进程序号范围。持有共享租约的模块使用 `ctx.peers.shared_slot(ctx.slot)` 和 `ctx.incarnation` 标识进程，使用 `ctx.peers.shared_reaped()` 核对已退出实例。目录只在监督进程确认退出后释放槽位。若原 Master 被强制杀死，其他 Master 按批检查跨进程租约的持有者。Linux 通过 pidfd 检查退出，内核不支持时退回进程存在性检查。Windows 使用零等待的进程句柄。每次归还前再次核对实例序号。PID 已被复用或无法确认退出时会推迟回收。跨 Master 发布数据时用 `ctx.shared.generation_id(ctx.generation)` 区分同号代。控制消息、peer 路由和状态查询仍使用原本的本地代号与槽位。

原始字节只在 `RegionGuard::with_bytes` 的高阶生命周期闭包中有效。`read` 返回副本，`write` 复制输入，支持 1、2、4、8 字节对齐。Raw 模块自己制定记录发布、恢复和过期规则。只允许定长编码、整数、偏移和经过检查的句柄。禁止在共享布局存放普通指针、默认分配的 String、Vec、HashMap、Arc 和进程私有 Mutex。Atomic 区没有可变字节入口，`Region::atomic` 仅返回由映射生命周期约束的原子引用。原生指针和同步集中在 [memory.rs](../src/memory.rs) 和 [shared](../src/memory/shared/) 中。

### 分配和释放

[Slab](../src/memory/slab.rs) 为每个分片建立独立的逻辑页目录。页数为 `floor((bytes - align8(root_bytes) - 32) / 4112)`，至少一页。小对象使用 16 至 1024 字节的 7 个二次幂级别，每个槽有 16 字节前缀。优先使用同级有空位的页，最后一个槽释放后整页可换级。大对象首次适配连续页，目录首项保存长度和代次，其余标记为同代尾页。两类分配在搜索空页时都核对经过的大对象尾页和代次，遇到断链或孤立尾页返回 Corrupt。释放时检查槽起点、精确长度、页边界、代次和连续范围。每次分配返回清零的内容，不保留未初始化数据。

`Handle { offset, generation }` 是分片内的相对句柄。每分片采用随机非零初值，单调递增，耗尽时拒绝分配。同一分片旧句柄、重复释放返回 Stale。跨分片随机初值只能降低误用概率，调用者必须保留原 Region 和分片号。句柄不授予访问权限。目录和槽扫描最坏随分片容量增长。碎片、分片容量不足或代次耗尽返回 Full，分配零字节返回 Invalid，不借用其他分片或淘汰对象。

## 锁顺序与恢复

```text
key → salted FNV-1a + final mix → hash % shards
    → try_lock(shard)                   Busy → 交回事件循环
      → 检查 owner death 和 dirty
      → 同一把锁覆盖根、容器、页目录、槽和内容
      → 写入前置 dirty → 完成后清 dirty → 原线程解锁
```

每个容器操作只取一把锁。Dict 的桶号为 `(hash / shards) % buckets`，碰撞后比较完整键。固定种子存于 Zone 头，各代复用，属于非密码散列。没有全局分配锁。自定义多锁操作按完整名称、分片号升序去重获取，任一忙立即逆序释放。不得再次申请已持有的锁。多锁之间没有自动事务或回滚。跨分片的 Dict 校验逐片执行，不代表同一时刻的全局快照。

- Linux 用 PTHREAD_PROCESS_SHARED 和 PTHREAD_MUTEX_ROBUST。trylock 返回 EOWNERDEAD 时调用线程已拥有锁，修复或确认一致后才可 make_consistent。Windows 用 WAIT_ABANDONED，额外的共享 held 位阻止递归获取。守卫绑定线程并持有映射。忘记守卫会有意保留本进程视图，避免 robust list 指向已解除映射的锁。
- 分片 PID 用于诊断和提供竞争提示。PID 字段使用 Relaxed 原子读写，设置与清除均在原生互斥锁内执行。Linux 原始区的默认取锁入口遇到非零 PID 会先执行两次 CPU 自旋提示，随后仍做一次原生 trylock。不会循环等 PID 变零。容器事务和 Slab 仍直接探测原生锁。已隔离区域按原有规则直接返回错误。PID 不发布业务数据，也不参与接管。Linux 在创建时注册 fork 子回调清除私有 PID 缓存，注册失败时直接读当前 PID。死亡、迟到通知及 PID 复用都不触发强行解锁。接管者再次死亡仍由内核仲裁。Accept Mutex 不保护业务数据，可以直接恢复。
- 动态区接管时检查页目录、槽计数、连续页、代次唯一性及业务不变量。只读者死亡且检查通过时可继续。公共容器对中断写入保守隔离，即使局部结构仍可解析。panic 展开会正常解锁，dirty 标志仍能暴露中断。Raw 模块可用 `begin_update` 检测前一次中断，验证或修复后再 `make_consistent` 和 `commit_update`。HTTP 只重建可由已提交记录推导的索引和总量。
- 无法证明一致时调用 `quarantine`，或在 owner death 后不声明一致就释放。终态标记和 ENOTRECOVERABLE 阻止再次服务。容器首次发现损坏返回 Corrupt，以后返回 Quarantined。Master 约每秒检查一次并按分片记录一次错误。不会自动清空或重建。一个分片内共用该分配器的所有对象一起隔离。
- 原始锁忙返回 `Ok(None)`，容器返回 Busy。Worker 可留待后续 tick 重试。HTTP 准入和运行期上游调度用单次探测接口 `Region::try_lock_immediate`，避免与各自的退避叠加。两种入口共用锁、守卫和恢复逻辑。
- Linux HTTP 准入保留每批至多 64 次探测、每轮额外 2 ms 重试预算及延迟退款。失败后依次用 2、4、8 次 CPU 提示拉开探测，之后封顶 8 次，第 16、32、48 次失败后改为让出一次 CPU。最后一次失败直接返回，单次退款探测也不再附加等待。可信代理传入的请求 IP 在锁外转换并用继承的散列状态和固定物理容量计算桶地址。完整键比较、计费、限额判断与恢复都在锁内。Windows 仍在锁内读取共享盐。
- 上游运行期最多探测 8 次。Linux 首次立即尝试，竞争时在相邻尝试间执行 2、4、8 次自旋提示，第四次失败后让出一次 CPU，随后每次间隔 8 次提示。只重试尚未拿到锁的操作。业务临界区只执行可控的同步内存操作，禁止网络、文件、日志 I/O、跨 await 或不可控回调。全量恢复验证和大对象复制会占用当前线程，应按单次工作的上界选择容量。独立的 Accept Mutex 仍仅覆盖原有非阻塞 accept 批次，在分派业务前释放。
- 用量提示不授予访问权。`Region::hint()` 和 `SharedMemory::region_hint` 只用于单分片区，多分片请选择 `Region::shard_hint(i)`。Linux 和 Windows 在锁内发现提示为零时跳过交换，非零值在操作前失效。守卫正常释放才发布提示，接管已退出进程留下的锁时丢弃旧提示。准入和预留必须在锁内重新核验。
- HTTP 准入恢复拒绝指向未初始化或重复 Worker 身份的租约。上游池绑定先准备成员位和计费行，最后发布 Worker 记录。恢复时校验组链和每个活跃配置的有序键集。还会核验已发布 Worker 的身份、组目录位置、节点链、总计行和本 Worker 计费行位置的摘要，全部通过后才重建总量。摘要使用 Worker 块中原先预留的 32 字节，不包含可变的健康快照和计数。校验失败隔离上游池。未发布的登记没有可供请求使用的私有偏移，可按原有规则回收相应孤立行。

## 模块接入

模块在 `shared_zones` 中声明局部名，Worker 在 `start` 挂接一次，保留返回的私有句柄。可参考 [Echo](../modules/echo/src/lib.rs) 的原子计数和 [HTTP](../modules/http/src/admission/shared.rs) 的原始区。下面是自定义键语义的字典用法。

```rust
use aeg_maia::containers::Dict;
use aeg_maia::memory::{Error, ZoneSpec};
use aeg_maia::module::WorkerContext;

fn declare() -> Result<Vec<ZoneSpec>, String> {
    let ids = Dict::zone("ids", 64 * 1024, 4, 128).map_err(|e| e.to_string())?;
    Ok(vec![ids.key_schema(2)])
}

fn attach(ctx: &WorkerContext) -> Result<Dict, String> {
    let region = ctx.shared.region("catalog::ids").map_err(|e| e.to_string())?;
    Dict::attach(region).map_err(|e| e.to_string())
}

fn reserve(ids: &Dict, key: &[u8]) -> Result<bool, Error> {
    ids.insert_if_absent(key, b"reserved")
}
```

`catalog` 的 `shared_zones` 返回 `declare()`。4 个分片各占 64 KiB，每片 128 个桶。键规范化变化时更新 `key_schema`。Busy、Full、重试、过期、淘汰和故障响应由模块决定。自定义动态结构可使用 `ZoneSpec::slab` 与 `Region::with_slab`，传入一次只读的恢复校验和一次受限的更新。应在发布前完成所有可失败的分配，普通错误不会撤销先前写入。若业务状态不再可信，返回 Corrupt。纯读用 `read_slab`。

| 接口 | 原子性和边界 |
| --- | --- |
| Counter | 顺序一致的 load、add、sub，按 2⁶⁴ 回绕，更新返回旧值。 |
| Bitmap | test、set、clear、test_and_set 按位原子，后者返回旧位，越界报 Invalid。多个字不构成快照。 |
| Dict | get、set、remove、insert_if_absent 按键串行。返回副本。等长原位替换，变长先分配再换链，失败保留旧值。 |
| Queue | 单锁多生产者多消费者，节点动态分配，允许零长消息，空返回 None，满返回 Full。 |
| RingBuffer | 单锁多生产者多消费者，预分配固定宽度，长度不符报 Invalid，环绕复用，满时拒绝写入，空返回 None。 |
| RBTree | 单锁左倾红黑树，u64 键值。insert 覆盖返回旧值，get、remove 和 lower_bound 返回副本。校验有序性、根黑、无红红或右红、黑高及全部节点可达。 |

## 迁移与回滚

1. 旧 `RegionSpec { name, bytes }`、`Module::shared_regions` 和单分片原始区 `try_region` 继续有效。新宿主使用 `Registry::zone_plan` 和 `SharedMemory::create_with_zones`。旧 `shared_plan` 与 `region_specs` 只展示名称和每片容量，不能从中重建类型和分片。无需变更 IPC 或新增配置节。
2. 使用新装配执行 `aeg-maia check -c <配置路径>`。每个 Zone 多出 96 字节头，每片多 8 字节状态及可能的填充。紧预算配置须先增大 `memory.region_bytes` 并重新检查。HTTP 的容量也随预算变化。Echo 的 `module_shared` 现在每次回复都原子累加，原来的可选统计遇到锁忙会跳过。原 `shared` 计数槽保留，两次加法不构成事务。
3. 保留旧二进制与匹配的配置。符合 [二进制热升级](../README.md#二进制热升级) 条件时，可用目标版本执行 `-s upgrade` 升级或回滚。否则需先排空并完整停止当前 Master，再启动目标版本。首次从无法传递映射的旧版升级时会记录警告并重新初始化共享区，后续兼容升级保留计数与健康状态。不支持新交接帧的旧版无法直接接手新程序。若同一 Master 拒绝了布局不兼容的 reload，恢复原配置即可，旧 Worker 继续服务。

## 验证

在 Linux 仓库根目录执行。独立多进程测试使用无测试线程池的入口，`runtime-tests` 启用测试专用同步点。完整装配回归还需要 OpenSSL 和 curl。

```sh
cargo test --locked --lib
cargo test --locked --features runtime-tests --test shared_memory
cargo test --locked --manifest-path modules/echo/Cargo.toml
cargo test --locked --manifest-path modules/http/Cargo.toml
cargo test --locked --manifest-path modules/stream/Cargo.toml
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/https.toml --output-dir target/assembled/https
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/stream.toml --output-dir target/assembled/stream
export AEG_MAIA_STREAM_TEST_BIN="$PWD/target/assembled/stream/target/debug/aeg-maia"
export AEG_MAIA_TEST_BIN="$PWD/target/assembled/default/target/debug/aeg-maia"
export AEG_MAIA_TLS_TEST_BIN="$PWD/target/assembled/https/target/debug/aeg-maia"
cargo test --locked --features runtime-tests --all-targets
```

[真实进程测试](../tests/shared_memory.rs) 用 SIGSTOP 和 waitpid 对齐故障点，再 SIGKILL 持有者。每次等待上限 5 秒。[装配测试](../tests/runtime.rs) 保持旧代持续写入，检查拒绝、回滚、换代及最终文件描述符和共享映射。有限次数的测量无法排除长期增长。
