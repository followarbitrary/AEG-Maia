# Slab 与动态分配接口

当模块要在共享内存里保存长度可变的记录，并且需要自己组织索引时，可以使用 Slab。每个分片有一段固定长度的根区，用来保存入口句柄或计数，记录则按需分配和释放。如果只需要字典、有序树或队列，可直接使用[共享内存容器](core-shared-containers.md)。

## 声明区域与选择分片

1. 在 `Module::shared_zones` 返回的计划中加入 `ZoneSpec::slab("latest", 16 * 1024, 16)`。这个声明为单个分片预留 16 KiB，其中前 16 字节是业务根区。剩余空间还要容纳分配器和页目录，容量计算见[分配和释放](shared-memory.md#分配和释放)。
2. 假设实例名为 `catalog`，在 Worker 的 `start` 中调用 `ctx.shared.region("catalog::latest")` 获取 `Region`，后续操作复用该句柄。区域命名、布局兼容和容量检查见[共享内存通用接口](core-shared-api.md)。
3. 单分片填写 `shard = 0`。如在声明中追加 `.sharded(4)`，每个分片各有 16 KiB。按键操作时，用 `region.shard(key)` 选择分片，之后要在同一分片解析和释放该记录。

## Region 读写入口

本文使用 `aeg_maia::memory` 中的类型。`Result<T>` 默认使用 [`memory::Error`](core-shared-api.md#错误与处理方式)。两个入口都尝试取得一个分片的独占锁，读操作之间也会竞争。只有 `LayoutKind::Slab` 可以使用这两个入口。

| 调用 | 返回类型 | 语义与约束 |
| --- | --- | --- |
| `Region::read_slab<T>(&self, shard: usize, validate: impl FnOnce(&Slab<'_>) -> Result<()>, read: impl FnOnce(&Slab<'_>) -> Result<T>)` | `Result<T>` | 传入只读视图，返回 `read` 的结果。读取期间不会设置写入标记。 |
| `Region::with_slab<T>(&self, shard: usize, validate: impl FnOnce(&Slab<'_>) -> Result<()>, operation: impl FnOnce(&mut Slab<'_>) -> Result<T>)` | `Result<T>` | 传入可写视图，返回 `operation` 的结果。Core 在执行前标记正在写入，结束时按结果提交标记或隔离分片。 |

[两个方法的闭包参数](../src/memory/zone.rs)都按值传入，每个闭包最多执行一次。

| 参数 | 类型 | 何时调用 |
| --- | --- | --- |
| `validate` | `impl FnOnce(&Slab<'_>) -> Result<()>` | 上一位持锁者异常退出，且 Core 的分配器检查通过时。只读检查业务结构，例如根句柄、链表长度和记录数是否一致。 |
| `read` | `impl FnOnce(&Slab<'_>) -> Result<T>` | 取得锁并确认分片可读后，访问根区和记录。 |
| `operation` | `impl FnOnce(&mut Slab<'_>) -> Result<T>` | 取得锁并确认分片可写后，可修改根区、申请新记录或释放旧记录。 |

**正常读写不会自动执行业务校验闭包。** 需要每次检查的条件应在 `read` 或 `operation` 内核对。闭包持锁期间只做有界的同步内存操作，避免 I/O、等待、重入、获取其他锁或执行外部回调。返回值可以是数字、句柄或复制出的数据。借用的 `Slab` 和切片只在闭包内有效。

## Slab 分配与访问

[Slab](../src/memory/slab.rs) 由 Core 在分片锁内打开。根区与动态记录独立，申请和释放记录都不会自动修改根区。方法表保留了接收者类型，标有 `&mut self` 的方法只能在 `with_slab` 的写入闭包中使用。

| 调用 | 返回类型 | 语义与约束 |
| --- | --- | --- |
| `Slab::root(&self)` | `&[u8]` | 读取长度为 `root_bytes` 的业务根区。首次创建时全部为零，不包含对齐填充和分配器元数据。 |
| `Slab::root_mut(&mut self)` | `&mut [u8]` | 原地更新根区。根长度由区域声明确定，不能在运行中扩展。 |
| `Slab::live(&self)` | `Result<usize>` | 读取本分片当前已分配且尚未释放的记录数。一个多页对象也只计一条。计数越过理论上限返回 `Corrupt`。 |
| `Slab::alloc(&mut self, len: usize)` | `Result<Handle>` | 分配恰好 `len` 个可用字节，初始内容为零。零长度返回 `Invalid`。空间不足、碎片导致连续页不足或代次耗尽返回 `Full`。 |
| `Slab::get(&self, handle: Handle)` | `Result<&[u8]>` | 核对位置和代次，借用记录的精确有效范围。失效句柄返回 `Stale`。 |
| `Slab::get_mut(&mut self, handle: Handle)` | `Result<&mut [u8]>` | 原地修改已有记录。若长度变化，先分配新记录，写好内容后替换入口并释放旧记录。 |
| `Slab::free(&mut self, handle: Handle)` | `Result<()>` | 释放整条记录，旧句柄随即失效。重复释放返回 `Stale`。调用者负责更新所有引用该记录的索引。释放时不保证立即清零，`alloc` 返回的新记录才保证内容全零。 |
| `Slab::validate(&self)` | `Result<()>` | 扫描分片的页目录、槽、连续页、代次和存活数，损坏返回 `Corrupt`。此检查只覆盖分配器，业务结构需单独校验。 |

### Handle 的两个字段

| 字段 | 类型 | 保存要求 |
| --- | --- | --- |
| `Handle.offset` | `u64` | 记录起点相对当前分片的字节偏移。应交给 `get`、`get_mut` 或 `free` 解析。 |
| `Handle.generation` | `u64` | 这次分配的代次，用来识别同一位置复用后的旧句柄。与 Worker 的配置代号相互独立。 |

在同一把分片锁内成对保存这两个整数。句柄可复制，复制不会延长记录寿命。跨调用保留句柄时同时记住所属区域和分片，跨分片误用并不保证能被检出。编码到根区时明确指定字节序，避免把 Rust 结构体布局或进程指针写入共享内存。

## 竞争、恢复与错误处理

- **锁忙**时返回 `Busy`，两个闭包均未执行。让出事件循环，在后续调度中重试。类型或分片下标错误返回 `Invalid`。
- **容量不足**时，单次 `alloc` 返回 `Full` 并保留已有记录。若一次更新需要多次分配，后续分配失败时由模块释放已经取得的临时记录。普通错误不会撤销前面的写入。
- **句柄过期**时，访问外部保存的旧句柄会返回 `Stale`，可重新查找索引。若锁内的业务根指向了本应有效却已失效的记录，应返回 `Corrupt`，阻止其他进程继续使用损坏的索引。
- **持锁者异常退出**后，Core 先校验分配器，再执行传入的业务校验。两项都通过且没有未完成的写入时才恢复。校验失败或上次写入中断会隔离该分片，即使部分数据仍能读取。
- 读写闭包返回 `Corrupt` 也会触发**分片隔离**。后续访问返回 `Quarantined`，同一分片内的记录均停止使用。其他分片仍可继续工作。详见[锁顺序与恢复](shared-memory.md#锁顺序与恢复)。

## 替换一条变长记录

下面的独立程序在 16 字节根区保存最新一条记录的句柄。全零表示没有记录。业务约束是空根对应零条记录，有效根对应唯一一条记录。更新时先分配和填充新记录，再发布新句柄并释放旧记录，因此临时需要同时容纳新旧记录。

将代码保存为依赖 `aeg-maia` 的 Rust 二进制工程的 `src/main.rs`，在 Linux 或 Windows 上执行 `cargo run`。程序直接创建独立映射以验证接口。接入模块时沿用上文的声明和挂接流程，保留 `replace`、`latest` 及校验函数即可。

```rust
use aeg_maia::memory::{Error, Handle, Region, Result, SharedMemory, Slab, ZoneSpec};
use std::sync::Arc;

fn current<'a>(s: &'a Slab<'_>) -> Result<Option<(Handle, &'a [u8])>> {
    let root = s.root();
    if root.len() != 16 {
        return Err(Error::Corrupt);
    }
    let offset = u64::from_le_bytes(root[..8].try_into().map_err(|_| Error::Corrupt)?);
    let generation = u64::from_le_bytes(root[8..].try_into().map_err(|_| Error::Corrupt)?);
    match (s.live()?, offset, generation) {
        (0, 0, 0) => Ok(None),
        (1, _, _) => {
            let h = Handle { offset, generation };
            let bytes = s.get(h).map_err(|_| Error::Corrupt)?;
            Ok(Some((h, bytes)))
        }
        _ => Err(Error::Corrupt),
    }
}

fn check(s: &Slab<'_>) -> Result<()> {
    current(s).map(|_| ())
}

fn replace(region: &Region, bytes: &[u8]) -> Result<()> {
    region.with_slab(0, check, |s| {
        let old = current(s)?.map(|(h, _)| h);
        let new = s.alloc(bytes.len())?;
        let dst = s.get_mut(new).map_err(|_| Error::Corrupt)?;
        dst.copy_from_slice(bytes);
        let root = s.root_mut();
        root[..8].copy_from_slice(&new.offset.to_le_bytes());
        root[8..].copy_from_slice(&new.generation.to_le_bytes());
        if let Some(h) = old {
            s.free(h).map_err(|_| Error::Corrupt)?;
        }
        Ok(())
    })
}

fn latest(region: &Region) -> Result<Option<Vec<u8>>> {
    region.read_slab(0, check, |s| {
        Ok(current(s)?.map(|(_, bytes)| bytes.to_vec()))
    })
}

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let zones = [ZoneSpec::slab("latest", 16 * 1024, 16)];
    let size = SharedMemory::minimum_zone_bytes(&zones)?;
    let memory = Arc::new(SharedMemory::create_with_zones(size, &zones)?);
    let region = memory.region("latest")?;
    assert_eq!(latest(&region)?, None);
    replace(&region, b"first")?;
    replace(&region, b"next")?;
    assert_eq!(replace(&region, &[]), Err(Error::Invalid));
    assert_eq!(replace(&region, &[0; 16 * 1024]), Err(Error::Full));
    assert_eq!(latest(&region)?.as_deref(), Some(b"next".as_slice()));
    region.read_slab(0, check, |s| s.validate())?;
    Ok(())
}
```

正常结束时没有输出。断言依次验证首次读取为空、两次替换后不会遗留旧记录、零长度和超容量请求失败后仍能读取 `next`，最后显式检查分配器。如果需要维护多条记录，可参考 [Queue 的链表检查](../src/containers/fifo.rs)和 [Dict 的分片索引](../src/containers/dict.rs)。
