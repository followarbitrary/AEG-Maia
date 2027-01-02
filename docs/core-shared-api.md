# 共享内存通用接口

在 Worker 内借用临时缓冲或回收连接表容量，见[进程私有内存](core-worker-api.md#按需借用缓冲)。多个 Worker 要共同维护一份状态时，在 [`Module::shared_zones`](core-module-api.md#moduleshared_zones) 声明区域，在 `start` 用 `ctx.shared.region("实例名::区域名")` 取得句柄。把句柄留在本进程，后续回调复用它。只有数据和同步状态进入共享映射。完整重启会创建新映射，重载和兼容热升级沿用原映射。

| 要保存的数据 | 推荐入口 | 访问方式 |
| --- | --- | --- |
| 计数器、位图、字典、队列或有序索引 | [共享内存容器](core-shared-containers.md) | 用容器的 `zone` 声明布局，`attach` 后调用类型化方法 |
| 每个分片若干独立的 64 位整数 | [Atomic 区](#原子区与公共槽) | `Region::atomic` 取原子引用，按字节偏移定位 |
| 固定长度的记录，多个字段需要一起读写 | [Raw 区](#原始区的加锁与读写) | 非阻塞取锁，在守卫作用域内读写 |
| 自定义索引和变长对象 | [Slab 与动态分配接口](core-shared-slab.md) | 在锁内通过根区、相对句柄和分配器操作对象 |

这些类型从 `aeg_maia::memory` 导入，标准容器从 `aeg_maia::containers` 导入。表中使用 `类型::方法` 方便搜索，字段用 `类型.字段` 标记。`Self` 表示当前类型。构造函数通过类型调用，实例方法通过句柄调用，`&mut self` 要求可变访问。`io::Result` 来自 `std::io`，容器与 Slab 使用 [`memory::Result`](#错误与处理方式)。

## 声明区域与分片

[`ZoneSpec`](../src/memory/zone.rs) 描述一个命名区域。先选择布局，再用构造方法设置分片、版本和业务参数。构造方法只生成声明，Core 在配置检查和映射准备阶段核对参数和容量。

| 布局 | 载荷 | 访问方式 |
| --- | --- | --- |
| `LayoutKind::Raw` | 固定长度字节区 | 获取分片锁后，通过 `RegionGuard` 读取或修改内容。 |
| `LayoutKind::Atomic` | 对齐的 64 位原子字 | 通过 `Region::atomic` 逐字操作，多字更新由模块保证一致性。 |
| `LayoutKind::Slab` | `root_bytes: usize` 指定固定根区字节数，剩余空间存放分配器和记录 | 通过 `read_slab`、`with_slab` 在闭包内访问。 |

### 构造区域声明

| 接口 | 返回类型 | 参数与约束 |
| --- | --- | --- |
| `ZoneSpec::raw(name: impl Into<String>, bytes: usize)` | `Self` | 声明可加锁的原始字节区。容量须为正，字段位置和恢复规则由模块定义。 |
| `ZoneSpec::atomic(name: impl Into<String>, bytes: usize)` | `Self` | 每片容量须为正且是 8 的倍数。16 字节容纳两个 `AtomicU64`。 |
| `ZoneSpec::slab(name: impl Into<String>, bytes: usize, root_bytes: usize)` | `Self` | `root_bytes` 指定每片固定根区长度。每片还要容纳对齐、分配器、页目录和至少一个数据页。 |
| `ZoneSpec::sharded(mut self, shards: usize)` | `Self` | 设置正整数分片数。4 个 64 KiB 分片合计 256 KiB 有效载荷，另需头、锁和填充。 |
| `ZoneSpec::schema(mut self, version: u32, compatibility: u64)` | `Self` | 设置非零版本号和布局兼容标识。记录编码改变时更新声明。标准容器保留其自身的布局标识。 |
| `ZoneSpec::key_schema(mut self, id: u64)` | `Self` | 标记业务键的编码和等价规则。例如键从区分大小写改为统一小写时应更换标识。可用于标准容器。 |
| `ZoneSpec::parameter(mut self, parameter: u64)` | `Self` | 记录影响解释方式的布局参数，例如位图的有效位数。标准容器自行设置，调用者应保留原值。 |
| `ZoneSpec::owner(&self)` | `Option<&str>` | 返回注册表添加的实例前缀。单独构造的声明没有所属实例，手写包含分隔符的名称也不会自动设置归属。 |

`sharded`、`schema`、`key_schema` 和 `parameter` 消耗原声明，返回修改后的值，可以链式调用。

### 声明字段与默认值

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `ZoneSpec.name` | `String` | 实例内的局部名，须非空、唯一且不含 `::`。注册表在生成计划时加上实例前缀。 |
| `ZoneSpec.bytes` | `usize` | 每个分片的载荷字节数，必须为正。Slab 的根和分配器也占用此容量。 |
| `ZoneSpec.kind` | `LayoutKind` | 由所选构造方法确定，决定可用的访问接口。 |
| `ZoneSpec.shards` | `usize` | 分片数，默认为 1。更改后需要重新核算整体容量。 |
| `ZoneSpec.version` | `u32` | 非零的布局版本，默认为 1。 |
| `ZoneSpec.compatibility` | `u64` | 标识同一版本下需要匹配的布局约定，默认为 0。 |
| `ZoneSpec.key_schema` | `u64` | 业务键的编码与等价规则标识，默认为 0。 |
| `ZoneSpec.parameter` | `u64` | 随布局检查的附加参数，默认为 0。 |

以上默认值适用于直接调用 `ZoneSpec` 构造方法。标准容器的 `zone` 方法会写入自己的布局参数。查找所属实例请调用 `owner()`。

### `ZoneSpec::from`

旧式 `RegionSpec` 通过 `From<RegionSpec>` 转换为单分片 Raw 区。`ZoneSpec::from(spec)` 保留以下两个字段，其余参数取 `ZoneSpec::raw` 的默认值。

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `RegionSpec.name` | `String` | 区域名称，模块声明时使用局部名。 |
| `RegionSpec.bytes` | `usize` | 原始字节区的容量。兼容视图中仅表示每片容量，无法还原分片数。 |

`Module::shared_zones` 默认转换 `shared_regions` 的结果。自行实现 `shared_zones` 时，应在返回值中包含所有需要的区域。

### 模块内接入

下面给 `metrics` 实例声明四个分片，每片一个命中计数。`shared_zones` 返回 `Ok(zones())`，`start` 用 `attach(ctx).map_err(|e| e.to_string())?` 得到 `Region`，将它存入模块的 Worker 私有状态。处理请求时调用 `record_hit`，传入规范化后的业务键。相同键在各 Worker 中选中相同分片，多个键可能共用同一计数。

```rust
use aeg_maia::memory::{Region, ZoneSpec};
use aeg_maia::module::WorkerContext;
use std::io;
use std::sync::atomic::Ordering;

fn zones() -> Vec<ZoneSpec> {
    vec![ZoneSpec::atomic("hits", 8).sharded(4).key_schema(1)]
}

fn attach(ctx: &WorkerContext) -> io::Result<Region> {
    ctx.shared.region("metrics::hits")
}

fn record_hit(hits: &Region, key: &[u8]) -> io::Result<u64> {
    let word = hits.atomic(hits.shard(key), 0)?;
    let previous = word.fetch_add(1, Ordering::Relaxed);
    Ok(previous.wrapping_add(1))
}
```

这里只统计命中次数，`Relaxed` 足以保证单个计数的原子递增。若还要通过一个字段发布其他数据，需另行定义同步协议。直接累加四个分片的读数只能得到近似同一时刻的总数。需要每个键独立保存值时，可使用 [`Dict`](core-shared-containers.md#dict)。

## 创建与校验映射

正常运行时，Core 负责创建和交接 [`SharedMemory`](../src/memory.rs)。模块使用 `WorkerContext::shared` 中已有的 `Arc<SharedMemory>`。下列创建入口适用于宿主和独立测试。若每个 Worker 自行创建映射，各自的更新将彼此不可见。

| 接口 | 返回类型 | 参数与约束 |
| --- | --- | --- |
| `SharedMemory::minimum_zone_bytes(zones: &[ZoneSpec])` | `io::Result<usize>` | 在当前平台计算给定计划的最小映射总字节数，含接入锁、区域头、分片锁、状态、对齐、载荷和至少一个公共原子槽。 |
| `SharedMemory::validate_zones(bytes: usize, zones: &[ZoneSpec])` | `io::Result<()>` | 检查容量、名称、分片、布局、对齐和溢出。`bytes` 是映射总长，范围为 `1..=isize::MAX`，还须达到最小长度。仅做计算。 |
| `SharedMemory::create_with_zones(bytes: usize, zones: &[ZoneSpec])` | `io::Result<Self>` | 根据有序计划创建并初始化独立映射。创建成功后可用 `Arc::new` 包装并取得区域句柄。 |
| `SharedMemory::create(bytes: usize)` | `io::Result<Self>` | 创建没有命名区域的映射，仍会预留接入锁和公共原子槽。 |
| `SharedMemory::minimum_bytes(regions: &[RegionSpec])` | `io::Result<usize>` | 为旧式单分片 Raw 区计划计算最小总字节数。 |
| `SharedMemory::validate_layout(bytes: usize, regions: &[RegionSpec])` | `io::Result<()>` | 无需分配映射即可验证旧式计划和总容量。 |
| `SharedMemory::create_with_regions(bytes: usize, regions: &[RegionSpec])` | `io::Result<Self>` | 先将旧式计划转换为 Raw 区，再创建映射。 |

原生映射需要支持 64 位原子操作的 Linux 或 Windows。macOS 可以编译模块和检查声明，原生映射的创建及容量计算返回 `Unsupported`。在目标平台运行装配程序的 `check -c`，确认完整计划能放入预算。

### 计算模块预算

[Core 的容量检查](../src/lib.rs)用 `minimum_zone_bytes(完整声明) - minimum_zone_bytes(&[])` 计算命名区增量。该增量必须落在 `memory.region_bytes` 内。`memory.shared_bytes` 提供基础容量，Core 还会为[进程目录与统计槽](../src/process/ownership.rs)安排空间。评估多个模块时要使用 [`Registry::zone_plan`](core-module-api.md#registryzone_plan) 得到的完整计划，避免遗漏托管 UDP 等额外声明。

## 挂接区域与查看状态

| 接口 | 返回类型 | 参数与约束 |
| --- | --- | --- |
| `SharedMemory::zones(&self)` | `&[ZoneSpec]` | 按声明顺序查看完整计划，包括限定名、布局和分片数。 |
| `SharedMemory::region_specs(&self)` | `&[RegionSpec]` | 兼容视图，仅保留名称和每片字节数。需要重建完整声明时请用 `zones()`。 |
| `SharedMemory::check_zones(&self, zones: &[ZoneSpec])` | `io::Result<()>` | 逐项比对有序声明并检查映射区头。任一不兼容都会返回错误，不会修改布局。 |
| `SharedMemory::region(self: &Arc<Self>, name: &str)` | `io::Result<Region>` | 接收者为 `&Arc<SharedMemory>`。按完整名称查找并检查区头。未知名返回 `InvalidInput`。句柄可克隆，每个句柄都保持映射有效。 |
| `SharedMemory::generation_id(&self, generation: u64)` | `u64` | 将 `ctx.generation` 转为同一映射内跨 Master 可区分的代号，适合共享记录。控制消息和状态查询继续使用本地代号。 |
| `SharedMemory::quarantined(&self)` | `Vec<(&str, usize)>` | 返回已隔离的物理区域名称与分片号，供诊断。读取时不持业务锁。 |
| `Region::spec(&self)` | `&ZoneSpec` | 读取本进程保存的逻辑声明，适合核对类型和分片数。 |
| `Region::header(&self)` | `io::Result<RegionHeader>` | 校验已发布的映射头并返回快照。校验失败应中止挂接，不能用不可信偏移访问数据。 |
| `Region::hash(&self, key: &[u8])` | `u64` | 按区域种子计算稳定的键散列。同一映射的各 Worker 结果相同，重建映射可能改变结果。 |
| `Region::shard(&self, key: &[u8])` | `usize` | 按 `hash(key) % shards` 选分片，范围为 `0..shards`。模块负责统一键的字节编码。 |

### 区头快照

[区头检查](../src/memory/shared/zone.rs)成功后才能读取 `RegionHeader`。如果区头尚未发布或与物理计划不匹配，`region`、`header` 和 `check_zones` 检查到该区头时返回 `io::ErrorKind::InvalidData`。调用方不会拿到 `ready = false` 的快照。声明列表不兼容或名称未知等参数问题则返回 `InvalidInput`。

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `RegionHeader.format` | `u64` | Core 的物理区头格式标识，与业务布局版本分开。 |
| `RegionHeader.ready` | `bool` | 已完成初始化和发布，成功取得的快照中恒为 `true`。 |
| `RegionHeader.version` | `u32` | 模块或容器声明的布局版本。 |
| `RegionHeader.bytes` | `usize` | 每片载荷字节数。 |
| `RegionHeader.shards` | `usize` | 当前区域中的分片数量。 |
| `RegionHeader.root_offset` | `usize` | 首个分片根相对于当前区头的字节偏移。 |
| `RegionHeader.stride` | `usize` | 相邻分片根的字节间距，包含锁、状态和对齐开销。 |
| `RegionHeader.compatibility` | `u64` | 声明中的布局兼容标识。 |
| `RegionHeader.key_schema` | `u64` | 与该区域绑定的业务键语义标识。 |
| `RegionHeader.parameter` | `u64` | 区域的附加布局参数。 |
| `RegionHeader.seed` | `u64` | 该映射中各 Worker 共同使用的区域散列种子。 |

排查映射兼容问题时可对照[布局与偏移](shared-memory.md#布局与偏移)。读写业务数据请使用 `Region` 的受检接口。

## 原子区与公共槽

命名的 Atomic 区按分片和**字节偏移**访问。映射末尾的公共槽按**槽下标**访问，供同一映射的使用者共享。新增业务计数时建议声明独立的 `Counter` 或 Atomic 区，避免与其他模块占用相同槽位。

| 接口 | 返回类型 | 参数与约束 |
| --- | --- | --- |
| `Region::atomic(&self, shard: usize, offset: usize)` | `io::Result<&AtomicU64>` | 仅用于 Atomic 区。偏移从所在分片起算，必须按 8 字节对齐且能完整容纳一个原子字。引用受句柄生命周期约束，调用方指定内存顺序。 |
| `SharedMemory::len(&self)` | `usize` | 返回公共原子槽的数量，含槽 0。命名区和内部状态不计入。 |
| `SharedMemory::is_empty(&self)` | `bool` | 判定公共槽数量是否为零。成功创建的映射至少保留一个槽。 |
| `SharedMemory::load(&self, index: usize)` | `io::Result<u64>` | 读取公共槽。下标必须小于 `len()`，以下两种写入接口也遵守此限制。 |
| `SharedMemory::store(&self, index: usize, value: u64)` | `io::Result<()>` | 覆盖一个公共槽的值。需要并发累加时直接使用 `fetch_add`。 |
| `SharedMemory::fetch_add(&self, index: usize, delta: u64)` | `io::Result<u64>` | 加上 `delta`，返回**更新前**的值。 |
| `SharedMemory::counter(&self)` | `u64` | 读取公共槽 0，Echo 示例用它显示共享计数。 |
| `SharedMemory::increment_counter(&self)` | `u64` | 递增公共槽 0，返回**更新后**的值。 |

公共槽的读写采用顺序一致的原子操作，加法按 2⁶⁴ 回绕。多次独立调用之间可能穿插其他 Worker 的更新。

## 原始区的加锁与读写

Raw 区的取锁操作只尝试一次。`Ok(Some(guard))` 表示已在当前线程独占该分片，`Ok(None)` 表示暂时无法取得锁，`Err` 表示参数、映射或锁出现问题。不要在 Worker 里循环等待，也不要在临界区执行网络、文件、日志 I/O 或等待其他线程。

| 接口 | 返回类型 | 参数与约束 |
| --- | --- | --- |
| `SharedMemory::try_region(&self, name: &str)` | `io::Result<Option<RegionGuard<'_>>>` | 按名称获取单分片 Raw 区的守卫。其他布局或多分片声明返回 `InvalidInput`。 |
| `Region::try_lock(&self, shard: usize)` | `io::Result<Option<RegionGuard<'_>>>` | 获取指定 Raw 分片的守卫。Linux 发现已有持有者的 PID 提示时，先做两次 CPU 暂停提示再探测。 |
| `Region::try_lock_immediate(&self, shard: usize)` | `io::Result<Option<RegionGuard<'_>>>` | 跳过暂停提示，适合已自行安排重试间隔的调用者。恢复约定与 `try_lock` 相同。 |
| `RegionGuard::with_bytes<R>(&mut self, operation: impl for<'a> FnOnce(&'a mut [u8]) -> R)` | `R` | 在闭包中直接读写整个分片，避免复制。仅在闭包内使用切片，返回值不能借用该切片。 |
| `RegionGuard::read(&mut self, offset: usize, len: usize, align: usize)` | `io::Result<Vec<u8>>` | 从分片内的字节偏移读取 `len` 字节并复制到进程私有内存。 |
| `RegionGuard::write(&mut self, offset: usize, src: &[u8], align: usize)` | `io::Result<()>` | 从指定偏移写入 `src` 的全部内容。读写都要求 `align` 为 1、2、4 或 8，偏移按该值对齐，整个范围在分片内。 |

`RegionGuard` 不可跨线程传递。`read`、`write` 和 `with_bytes` 需要可变守卫。守卫离开作用域或显式 `drop` 才解锁。需要跨回调保存的数据应先复制出来，任何普通指针、`String`、`Vec` 和 `Arc` 都只能保留在进程内。

### 识别中断写入与恢复

| 接口 | 返回类型 | 参数与约束 |
| --- | --- | --- |
| `RegionGuard::owner_died(&self)` | `bool` | 本次是否接管了未正常释放的锁。修复后仍返回本次取得锁时的结果。正常展开的 panic 可能已经解锁，不能仅靠此值判断写入完整性。 |
| `RegionGuard::begin_update(&mut self)` | `bool` | 置写入标记并返回之前的标记。返回 `true` 表示上一次更新未提交，需要先恢复。 |
| `RegionGuard::make_consistent(&mut self)` | `io::Result<()>` | 完成校验或修复后确认锁保护的数据一致。不会替业务修复数据或清除写入标记。普通锁或已经确认的锁上重复调用无副作用。 |
| `RegionGuard::commit_update(&mut self)` | `()` | 全部写入成功后清除写入标记。不会解锁，也不保存回滚副本。 |
| `RegionGuard::quarantine(&mut self)` | `()` | 将当前分片永久隔离，阻止后续取锁。原数据保留，当前守卫仍需释放。 |

取得锁后分别检查 `owner_died()` 和前一次写入标记。用 `begin_update()` 标记写入时，务必执行该调用，避免被布尔表达式短路。需要恢复时先验证或重建记录，确认一致后再调用 `make_consistent()`。正常完成后调用 `commit_update()`。接管异常退出的持有者后，未经一致性确认就释放守卫会导致隔离。没有可靠恢复路径时，显式调用 `quarantine()` 并终止本次操作。

**读取 Raw 区也要检查记录。** `read` 只核对范围和对齐，不检查上次写入是否完成。即使 `owner_died()` 为假，之前的写入者也可能在 panic 展开时释放了锁。模块不能直接查询 Core 内部的写入标记。需要识别中断的只读路径应在锁内校验业务版本、完整性标记或校验值，异常时按模块协议恢复或隔离。

### 独立验证一次完整写入

下面的程序在 Linux 或 Windows 创建一个独立映射。`snapshot` 保存两项可以从外部完整重建的统计值。即使前一次写入中断，当前调用也能用权威输入替换整条记录。程序还会验证同线程重复取锁、守卫释放和公共槽计数。实际模块从 `ctx.shared` 取得句柄即可。

将代码保存到依赖 `aeg-maia` 的独立 Rust 工程的 `src/main.rs`，在工程目录运行 `cargo run`。也可放入[模块教程](core-new-module.md)创建的 `modules/pulse/examples/snapshot.rs`，从仓库根目录运行 `cargo run --manifest-path modules/pulse/Cargo.toml --example snapshot`。

```rust
use aeg_maia::memory::{Region, SharedMemory, ZoneSpec};
use std::{io, sync::Arc};

fn publish(region: &Region, sent: u64, dropped: u64) -> io::Result<bool> {
    let mut data = [0_u8; 16];
    data[..8].copy_from_slice(&sent.to_le_bytes());
    data[8..].copy_from_slice(&dropped.to_le_bytes());

    let Some(mut guard) = region.try_lock(0)? else {
        return Ok(false);
    };
    let abandoned = guard.owner_died();
    let interrupted = guard.begin_update();
    if let Err(error) = guard.write(0, &data, 8) {
        guard.quarantine();
        return Err(error);
    }
    if abandoned || interrupted {
        guard.make_consistent()?;
    }
    guard.commit_update();
    Ok(true)
}

fn main() -> io::Result<()> {
    let plan = [ZoneSpec::raw("snapshot", 16)];
    let bytes = SharedMemory::minimum_zone_bytes(&plan)?;
    SharedMemory::validate_zones(bytes, &plan)?;
    let shared = Arc::new(SharedMemory::create_with_zones(bytes, &plan)?);
    let region = shared.region("snapshot")?;

    let first = region.try_lock(0)?.unwrap();
    assert!(!publish(&region, 12, 2)?);
    drop(first);
    assert!(publish(&region, 12, 2)?);

    let mut guard = shared.try_region("snapshot")?.unwrap();
    assert_eq!(guard.read(0, 8, 8)?, 12_u64.to_le_bytes());
    assert_eq!(guard.read(8, 8, 8)?, 2_u64.to_le_bytes());
    drop(guard);
    assert_eq!(shared.fetch_add(0, 3)?, 0);
    assert_eq!(shared.increment_counter(), 4);
    Ok(())
}
```

运行成功时没有输出。该测试的读取发生在同一线程刚刚提交之后。多进程读取若可能遇到中断写入，必须在使用记录前检查一致性。需要保留旧数据的增量更新应设计校验和恢复步骤，不能直接套用完整覆盖的做法。

## 用量提示与接入锁

用量提示只供估算，可能立即过期。提示接口和 `accept_owner_pid` 在 Windows 与 64 位 Linux 上可用。决定是否分配配额或准入时，必须在取得锁后重新核对业务状态。

| 接口 | 返回类型 | 参数与约束 |
| --- | --- | --- |
| `RegionGuard::set_hint(&mut self, value: u32)` | `()` | 在最后一次字节访问后设置，正常释放时发布。传 0 或再次执行 `with_bytes`、`read`、`write` 都会取消待发布的提示。 |
| `SharedMemory::region_hint(&self, name: &str)` | `Option<u32>` | 按名称读取单分片的非零提示。未知名称、多分片或没有可用提示时返回 `None`。 |
| `Region::hint(&self)` | `Option<u32>` | 通过已挂接的单分片句柄读取提示。多分片返回 `None`。 |
| `Region::shard_hint(&self, shard: usize)` | `Option<u32>` | 读取指定分片的提示。下标无效、提示不可用或分片已隔离时返回 `None`。 |
| `Region::owner_pid(&self, shard: usize)` | `io::Result<Option<u32>>` | 读取分片持有者的诊断 PID。没有记录时返回 `Ok(None)`，分片越界返回错误。 |
| `SharedMemory::try_accept_lock(&self)` | `io::Result<Option<AcceptGuard<'_>>>` | Core 在多代 Worker 间协调接收新连接。忙时返回 `Ok(None)`，异常持有者的锁由 Core 自动恢复。守卫绑定线程，释放时解锁。 |
| `SharedMemory::accept_owner_pid(&self)` | `Option<u32>` | 读取接入锁的诊断 PID，可能已经过期。 |

接入锁由 Core 管理，与业务区的锁相互独立。模块通过 [`on_connection`](core-module-api.md#moduleon_connection) 接收连接。不要根据 PID、超时或退出通知强制解除任何锁。

## 错误与处理方式

映射、原子槽和 Raw 区接口使用 `io::Result`。名称错误、布局不符、越界和错位通常返回 `InvalidInput`。取锁操作返回 `Ok(None)` 表示竞争，可以把任务留给后续 `tick`。容器及 Slab 将竞争表示为 `Err(Error::Busy)`。字典查找或队列弹出返回的 `Ok(None)` 表示缺少对应数据。

| `memory::Error` | 含义 | 建议处理 |
| --- | --- | --- |
| `Error::Invalid` | 类型、布局、长度或参数不满足接口约束 | 检查声明、分片、索引和记录大小 |
| `Error::Busy` | 当前无法取得所需分片锁 | 释放已持有的资源，按预算稍后重试 |
| `Error::Full` | 容量、连续空间或可用代次耗尽 | 执行业务限流或释放可回收记录，调整布局时安排完整重启 |
| `Error::Stale` | 对象已释放或句柄代次不符 | 丢弃失效句柄，从原分片内有效的索引重新查找 |
| `Error::Corrupt` | 结构或业务校验发现损坏 | 终止操作，检查恢复逻辑和隔离范围 |
| `Error::Quarantined` | 分片已隔离，或底层锁、恢复操作失败 | 停止访问并查看 `quarantined()`。该列表仅包含已置隔离标记的分片，未列出时还需核对平台错误和日志。详见[锁顺序与恢复](shared-memory.md#锁顺序与恢复) |

进一步查阅[容器方法](core-shared-containers.md)、[动态分配与释放](core-shared-slab.md)和[跨代共享内存的生命周期](shared-memory.md#生命周期)。
