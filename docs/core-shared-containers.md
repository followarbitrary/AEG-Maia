# 共享内存容器

`aeg_maia::containers` 提供六种可跨 Worker 使用的容器。若只需累计次数、判断标志或共享键值，可以直接使用下表中的类型，由 Core 负责共享区域的布局和同步。

| 需要完成的操作 | 容器 | 底层布局 | 选择依据 |
| --- | --- | --- | --- |
| 累加请求数 | [`Counter`](#counter) | Atomic | 单个 `u64`，加减返回旧值 |
| 标记已处理的编号 | [`Bitmap`](#bitmap) | Atomic | 编号范围固定，每个编号占一位 |
| 按完整字节键查值、去重 | [`Dict`](#dict) | Slab | 可分片，支持一次操作完成查重与插入 |
| 查找不小于某个编号的第一项 | [`RBTree`](#rbtree) | Slab | `u64` 键和值，按键排序 |
| 按先后顺序传递变长消息 | [`Queue`](#queue) | Slab | 允许空消息，能容纳的条数取决于消息长度和分配开销 |
| 按先后顺序传递定长记录 | [`RingBuffer`](#ringbuffer) | Raw | 预分配固定数量的槽，满时保留旧记录 |

## 在模块中使用

1. 在 [`Module::shared_zones`](core-module-api.md#moduleshared_zones) 中调用容器的 `zone` 构造声明。例如，`jobs` 实例可返回包含 `Queue::zone("pending", 64 * 1024)` 的向量。局部名须非空、在实例内唯一且不含 `::`。多个实例分别拥有自己的区域。
2. 在 [`Module::start`](core-module-api.md#modulestart) 中通过 `ctx.shared.region("jobs::pending")` 取得 [`Region`](core-shared-api.md)，调用 `Queue::attach(region)`。挂接会检查布局，保留已有数据。将返回的容器保存在本 Worker 的私有状态中。克隆容器句柄仍访问同一片数据。
3. 在业务回调中通过句柄操作数据。例如，`pending.push(payload)` 复制消息，`pending.pop()` 取走最早的一条。传入的切片只需在调用期间有效。读出的 `Vec<u8>` 归当前进程所有，可在容器释放锁后继续使用。

各表中的 `&self` 表示通过已挂接的容器调用，例如 `counter.load()`。`Result<T>` 指 `aeg_maia::memory::Result<T>`，错误类型为 `memory::Error`。各类型的 `attach` 在布局不匹配时返回 `Invalid`。查询区域的 `ctx.shared.region(...)` 则返回 `std::io::Result<Region>`。在返回 `Result<_, String>` 的模块回调中，可分别使用 `.map_err(|e| e.to_string())?` 转换这两类错误。

建议保留 `zone` 生成的布局参数。业务键编码、大小写规则等发生变化时，更新声明上的 `key_schema(id)`。换代时，Core 会检查计划是否兼容。详见[迁移与回滚](shared-memory.md#迁移与回滚)。

## `Counter`

[共享计数器](../src/containers.rs)使用一个按顺序一致性读写的 `AtomicU64`。新建时值为 0。加减按 2⁶⁴ 回绕，例如在 0 上调用 `sub(1)` 返回 0，随后读到 `u64::MAX`。跨 Worker 做精确限额时，分开的 `load` 和 `add` 无法保证检查和扣减同时发生。

| 接口 | 返回类型 | 行为 |
| --- | --- | --- |
| `Counter::zone(name: &str)` | `ZoneSpec` | 声明单分片、8 字节的原子区。 |
| `Counter::attach(r: Region)` | `Result<Self>` | 挂接指定的计数器。 |
| `Counter::load(&self)` | `u64` | 读取当前值。 |
| `Counter::add(&self, by: u64)` | `u64` | 原子加上 `by`，返回加法前的值。 |
| `Counter::sub(&self, by: u64)` | `u64` | 原子减去 `by`，返回减法前的值。 |

## `Bitmap`

[位图](../src/containers.rs)中合法的位编号是 `0..bits`。当 `bits = 65` 时，最后一个可用编号是 64。所有位操作都检查下标，越界返回 `Invalid`。单个位操作具有顺序一致性，多次读取之间可能有其他 Worker 写入。

| 接口 | 返回类型 | 行为 |
| --- | --- | --- |
| `Bitmap::zone(name: &str, bits: usize)` | `Result<ZoneSpec>` | 声明 `bits` 位，按 64 位向上取整后每组占 8 字节。`bits = 0` 返回 `Invalid`。 |
| `Bitmap::attach(r: Region)` | `Result<Self>` | 检查原子区布局及位数，挂接位图。 |
| `Bitmap::test(&self, i: usize)` | `Result<bool>` | 返回第 `i` 位是否为 1。 |
| `Bitmap::set(&self, i: usize)` | `Result<()>` | 将第 `i` 位置为 1。 |
| `Bitmap::test_and_set(&self, i: usize)` | `Result<bool>` | 将第 `i` 位置为 1，同时返回**原来的位**。`Ok(false)` 表示这次操作把 0 改成了 1。 |
| `Bitmap::clear(&self, i: usize)` | `Result<()>` | 将第 `i` 位清零。 |

## `Dict`

[字典](../src/containers/dict.rs)接受任意字节串，包括空键和空值。相同键总是进入同一分片和桶，发生碰撞时仍比较完整键。单次读写只锁该键所在的分片。需要保证多个 Worker 中只有一个能插入同一新键时，使用 `insert_if_absent`。

| 接口 | 返回类型 | 行为 |
| --- | --- | --- |
| `Dict::zone(name: &str, bytes: usize, shards: usize, buckets: usize)` | `Result<ZoneSpec>` | `bytes` 和 `buckets` 分别是**每片**字节数和桶数。分片数与桶数都须大于 0。桶目录溢出或空间不足以建立 Slab 时返回 `Invalid`。 |
| `Dict::attach(r: Region)` | `Result<Self>` | 按区域记录的容量、分片数和桶数检查布局。 |
| `Dict::get(&self, key: &[u8])` | `Result<Option<Vec<u8>>>` | 返回值的副本，键不存在时返回 `Ok(None)`。 |
| `Dict::set(&self, key: &[u8], value: &[u8])` | `Result<Option<Vec<u8>>>` | 首次插入返回 `Ok(None)`，覆盖返回旧值副本。等长时原位替换，变长时先分配新节点，遇到 `Full` 保留旧值。 |
| `Dict::insert_if_absent(&self, key: &[u8], value: &[u8])` | `Result<bool>` | 在同一临界区内查找并插入。新插入返回 `Ok(true)`，已有键返回 `Ok(false)` 且保持原值。 |
| `Dict::remove(&self, key: &[u8])` | `Result<Option<Vec<u8>>>` | 删除并返回原值副本，键不存在时返回 `Ok(None)`。 |
| `Dict::validate(&self)` | `Result<()>` | 逐片检查分配器、键的位置、唯一性与可达节点数。各片检查时刻不同。 |

每片的桶目录占 `16 × buckets` 字节，另需分配器及至少一页空间。每条记录的申请长度为 `24 + key.len() + value.len()` 字节，实际占用还包括分配开销。单片满时无法借用其他分片的空闲空间。示例见[自定义键语义的字典](shared-memory.md#模块接入)。

## `RBTree`

[左倾红黑树](../src/containers/tree.rs)在一个分片内维护唯一的 `u64` 键和对应的 `u64` 值。有序查询可用 `lower_bound`。例如已有键 5 和 9 时，`lower_bound(6)` 选中 9，`get(6)` 返回 `Ok(None)`。

| 接口 | 返回类型 | 行为 |
| --- | --- | --- |
| `RBTree::zone(name: &str, bytes: usize)` | `ZoneSpec` | 声明单分片 Slab，根占 16 字节。`bytes` 包括根及分配器开销，容量在原生布局检查时验证。 |
| `RBTree::attach(r: Region)` | `Result<Self>` | 挂接红黑树，检查根大小与类型等布局信息。 |
| `RBTree::insert(&self, key: u64, value: u64)` | `Result<Option<u64>>` | 新插入返回 `Ok(None)`，覆盖返回旧值。新节点空间不足时返回 `Full`。 |
| `RBTree::get(&self, key: u64)` | `Result<Option<u64>>` | 精确查找，键不存在时返回 `Ok(None)`。 |
| `RBTree::remove(&self, key: u64)` | `Result<Option<u64>>` | 删除并返回原值，键不存在时返回 `Ok(None)`。 |
| `RBTree::lower_bound(&self, key: u64)` | `Result<Option<(u64, u64)>>` | 返回第一个键大于或等于 `key` 的键值对，找不到时返回 `Ok(None)`。 |
| `RBTree::validate(&self)` | `Result<()>` | 检查分配器、键序、颜色约束、黑高及所有节点的可达性。 |

同一个键只保留最后写入的值。如果用时间戳作键，多个记录可能有相同时间戳，需先设计区分这些记录的键编码。

## `Queue`

[变长队列](../src/containers/fifo.rs)采用先进先出顺序。多个生产者和消费者共享同一把分片锁。单条消息额外申请 16 字节存放下一个节点的句柄，还需计入 [Slab 分配开销](core-shared-slab.md)。

| 接口 | 返回类型 | 行为 |
| --- | --- | --- |
| `Queue::zone(name: &str, bytes: usize)` | `ZoneSpec` | 声明单分片 Slab，`bytes` 包括 32 字节的队首、队尾根及分配器开销。容量在原生布局检查时验证。 |
| `Queue::attach(region: Region)` | `Result<Self>` | 挂接变长队列，要求单分片且布局匹配。 |
| `Queue::push(&self, item: &[u8])` | `Result<()>` | 复制到队尾，允许空消息。无法分配时返回 `Full`，已有消息保留。 |
| `Queue::pop(&self)` | `Result<Option<Vec<u8>>>` | 复制并移除队首。空队列返回 `Ok(None)`，一条空消息返回 `Ok(Some(vec![]))`。 |
| `Queue::validate(&self)` | `Result<()>` | 检查分配器、首尾句柄、链路和节点数量。 |

## `RingBuffer`

[定长环形队列](../src/containers/fifo.rs)将每条记录放在预先分配的槽中，同一分片内的生产者和消费者共用一把锁。容量由记录条数和每条记录的字节数决定。成功出队后，写入者可以循环复用空槽。

| 接口 | 返回类型 | 行为 |
| --- | --- | --- |
| `RingBuffer::zone(name: &str, capacity: usize, item_bytes: usize)` | `Result<ZoneSpec>` | 声明 `capacity` 个宽度为 `item_bytes` 的槽。两者须大于 0。Raw 区占 `16 + capacity × item_bytes` 字节，算术溢出或超过 `isize::MAX` 返回 `Invalid`。 |
| `RingBuffer::attach(region: Region)` | `Result<Self>` | 从区域读出槽宽并推算容量，校验布局。 |
| `RingBuffer::push(&self, item: &[u8])` | `Result<()>` | 长度与槽宽不等时返回 `Invalid`。队满时返回 `Full`，保留全部旧记录。 |
| `RingBuffer::pop(&self)` | `Result<Option<Vec<u8>>>` | 复制并移除最早入队的记录，空队列返回 `Ok(None)`。 |
| `RingBuffer::validate(&self)` | `Result<()>` | 检查队首下标小于容量且记录数不超过容量。记录内容需由业务校验。 |

## 用测试验证消息顺序和队满行为

在模块库的测试文件中加入以下用例。测试直接创建一块独立的映射，以两个句柄模拟生产者和消费者。运行中的 Worker 使用 Core 已创建的映射，按[模块接入步骤](#在模块中使用)获取句柄即可。

```rust
#[test]
fn shared_fifo() -> Result<(), Box<dyn std::error::Error>> {
    use aeg_maia::containers::{Queue, RingBuffer};
    use aeg_maia::memory::{Error, SharedMemory};
    use std::sync::Arc;

    let zones = [
        Queue::zone("messages", 16 * 1024),
        RingBuffer::zone("ids", 2, 8)?,
    ];
    let bytes = SharedMemory::minimum_zone_bytes(&zones)?;
    let memory = Arc::new(SharedMemory::create_with_zones(bytes, &zones)?);

    let sender = Queue::attach(memory.region("messages")?)?;
    let receiver = Queue::attach(memory.region("messages")?)?;
    sender.push(b"ready")?;
    sender.push(b"")?;
    assert_eq!(receiver.pop()?, Some(b"ready".to_vec()));
    assert_eq!(receiver.pop()?, Some(Vec::new()));
    assert_eq!(receiver.pop()?, None);

    let ids = RingBuffer::attach(memory.region("ids")?)?;
    ids.push(&10_u64.to_le_bytes())?;
    ids.push(&11_u64.to_le_bytes())?;
    assert_eq!(ids.push(&12_u64.to_le_bytes()), Err(Error::Full));
    assert_eq!(ids.pop()?, Some(10_u64.to_le_bytes().to_vec()));
    ids.push(&12_u64.to_le_bytes())?;
    assert_eq!(ids.pop()?, Some(11_u64.to_le_bytes().to_vec()));
    assert_eq!(ids.pop()?, Some(12_u64.to_le_bytes().to_vec()));
    ids.validate()?;
    Ok(())
}
```

在支持 64 位原子操作的 Linux 或 Windows 上，从模块库目录运行 `cargo test shared_fifo`。测试成功表示变长队列能区分空消息和空队列，定长队列在满时保留旧记录，腾出空间后仍按顺序出队。两个队列都在 `pop` 成功时移除记录。如果消费者随后退出，Core 不会自动重新投递。

## 竞争和错误处理

一次容器调用完成一次独立操作。连续调用之间其他 Worker 可读写同一数据。需要一次性更新多个字段时，可使用[共享内存通用接口](core-shared-api.md)设计自己的区域和一致性规则。

| 结果 | 调用方处理 |
| --- | --- |
| `Ok(None)` | 根据接口区分未命中、队列为空或首次写入成功。 |
| `Err(Error::Busy)` | 本次没有取得分片锁。保留输入，交回事件循环，稍后有界重试。 |
| `Err(Error::Full)` | 检查分片容量、记录长度和分配情况。队满时等消费者释放空间，或按业务规则拒绝新任务。 |
| `Err(Error::Invalid)` | 核对容器类型、布局参数、位下标或定长消息宽度，修正后再调用。 |
| `Err(Error::Corrupt)` | 检测到结构损坏或写入中断，相关分片已隔离。停止对该分片的业务操作并记录故障。 |
| `Err(Error::Quarantined)` | 分片已隔离或底层锁无法正常使用，停止重试并按[锁顺序与恢复](shared-memory.md#锁顺序与恢复)排查。 |

`validate` 用于检查内部结构，执行期间持有相应分片的锁。字典、树和变长队列的完整校验可能遍历大量记录，宜用于测试和诊断。
