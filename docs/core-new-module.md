# 从零创建业务模块

本例从创建新模块 `pulse` 开始，用 Core 的定时器和日志服务让每个 Worker 按配置的间隔写一条心跳。修改间隔并重载后，用日志确认各 Worker 读取的配置，用 `status` 确认换代结果。整个过程只需在本地运行，无需监听端口或准备证书。

## 1. 创建独立的 Rust 库

在仓库根目录开始，建议使用稳定版 Rust 和 Cargo。Core 声明的最低 Rust 版本为 1.85，新工程首次解析的依赖也要支持所选工具链。Linux、Windows 可以完成全部步骤，macOS 可以编译和检查配置。以下示例假定 `modules/pulse` 尚不存在。

```sh
cargo new --lib --vcs none --edition 2024 modules/pulse
```

将生成的清单和 `src/lib.rs` 替换为下文内容，另外创建模块清单、构建计划和运行配置。五个文件的分工如下。

| 文件 | 用途 |
| --- | --- |
| `modules/pulse/Cargo.toml` | 声明独立工作区、库名称和依赖 |
| `modules/pulse/module.toml` | 指定注册函数和实例名 |
| `modules/pulse/src/lib.rs` | 实现配置校验与 Worker 生命周期 |
| `builds/pulse.toml` | 选择要编入应用的模块 |
| `examples/pulse.toml` | 给已注册实例传入运行参数 |

### 库清单

`modules/pulse/Cargo.toml` 中的 `../..` 指向本仓库的 Core。库自行声明所使用的依赖。根清单无需新增业务依赖。

```toml modules/pulse/Cargo.toml
[package]
name = "maia-module-pulse"
version = "0.1.0"
edition = "2024"
rust-version = "1.85"

[workspace]

[dependencies]
aeg-maia = { path = "../.." }
serde = { version = "1", features = ["derive"] }
toml = "0.8"
```

### 注册清单

创建 `modules/pulse/module.toml`。装配工具通过 Cargo 清单识别库，通过 `entry` 找到库根部的公开注册函数。一个函数可以注册多个实例，实际新增的实例名和顺序必须与 `instances` 一致。

```toml modules/pulse/module.toml
schema_version = 1
id = "pulse"

[registration]
entry = "register"
instances = ["pulse"]
```

本例用 `pulse` 同时作为模块 ID 和实例名。运行配置按实例名查找，所以 `instances`、`Module::name()` 和 `[modules.pulse]` 三处必须一致，大小写也要相同。`logging` 和 `include` 是保留实例名。

## 2. 实现注册、校验和生命周期

将以下代码完整保存为 `modules/pulse/src/lib.rs`。缺少配置节时模块保持空闲。配置节存在时，要求 `interval_ms` 是 100 至 60000 的整数，单位为毫秒。这两个边界由本例定义。

```rust modules/pulse/src/lib.rs
use aeg_maia::module::{Module, Registry, WorkerContext};
use aeg_maia::timer::TimerId;
use serde::Deserialize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    interval_ms: u64,
}

fn interval(section: Option<&toml::Value>) -> Result<Option<Duration>, String> {
    let Some(value) = section else {
        return Ok(None);
    };
    let settings: Settings = value
        .clone()
        .try_into()
        .map_err(|e| format!("pulse: {e}"))?;
    if !(100..=60_000).contains(&settings.interval_ms) {
        return Err("interval_ms must be between 100 and 60000".into());
    }
    Ok(Some(Duration::from_millis(settings.interval_ms)))
}

#[derive(Default)]
struct Pulse {
    timer: Mutex<Option<TimerId>>,
}

impl Module for Pulse {
    fn name(&self) -> &str {
        "pulse"
    }

    fn validate(&self, section: Option<&toml::Value>) -> Result<(), String> {
        interval(section).map(|_| ())
    }

    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        let Some(period) = interval(ctx.config.modules.get(self.name()))? else {
            return Ok(());
        };
        let logger = ctx.logger.clone();
        let message = format!(
            "pulse generation={} slot={} interval_ms={}",
            ctx.generation,
            ctx.slot,
            period.as_millis()
        );
        let id = ctx
            .timers
            .schedule_interval(period, move |_| {
                // A dropped heartbeat must not stall the event loop.
                let _ = logger.info("pulse", &message);
            })
            .map_err(|e| e.to_string())?;
        *self.timer.lock().unwrap() = Some(id);
        Ok(())
    }

    fn quiesce(&self, ctx: &WorkerContext) {
        let timer = self.timer.lock().unwrap().take();
        if let Some(id) = timer {
            ctx.timers.cancel(id);
        }
    }

    fn stop(&self, ctx: &WorkerContext) {
        self.quiesce(ctx);
    }
}

pub fn register(registry: &mut Registry) -> Result<(), String> {
    registry.register(Arc::new(Pulse::default()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_contract() {
        assert_eq!(interval(None).unwrap(), None);
        for ms in [100, 60_000] {
            let value = format!("interval_ms = {ms}")
                .parse::<toml::Value>()
                .unwrap();
            assert_eq!(
                interval(Some(&value)).unwrap(),
                Some(Duration::from_millis(ms))
            );
        }
        for text in ["interval_ms = 0", "interval_ms = 60001", "period_ms = 500"] {
            let value = text.parse::<toml::Value>().unwrap();
            assert!(interval(Some(&value)).is_err());
        }
    }

    #[test]
    fn registration_contract() {
        let mut registry = Registry::new();
        register(&mut registry).unwrap();
        assert_eq!(registry.modules()[0].name(), "pulse");
        assert!(register(&mut registry).is_err());
    }
}
```

### 回调如何配合

- `register` 只构造空状态。Linux 的 Master 会直接派生 Worker，Windows 的 Worker 要重建等价注册表。在注册和校验阶段不要启动线程或创建定时任务。
- `validate` 和 `start` 复用同一解析函数。前者检查模块配置，后者在 Worker 内从已展开的快照读取配置。未配置的已注册模块仍会收到生命周期回调。
- `start` 只把日志句柄和不可变消息交给定时器。第一次回调在一个周期后执行。心跳允许丢弃，日志队列满时不在事件循环中重试。
- 候选 Worker 在激活前就可能触发定时器。需要等换代提交后才发布的共享状态，可在 Master 的 [`on_generation_committed`](core-module-api.md#moduleon_generation_committed) 中执行有界的非阻塞更新。
- `quiesce` 取走 ID 再取消定时器，`stop` 再次调用它也安全。本例没有需要等待的在途任务，可沿用默认的 `is_drained() = true`。管理连接的模块应在存量连接处理完后才返回 `true`。

## 3. 选择模块并配置实例

### 构建计划

创建 `builds/pulse.toml`。`manifest` 从计划所在目录解析。此计划只装配 Pulse。若要和 HTTP 一起运行，可在同一计划中再为 HTTP 添加一条 `[[modules]]`，同时补齐运行配置和静态资源。

```toml builds/pulse.toml
schema_version = 1
name = "pulse"

[[modules]]
manifest = "../modules/pulse/module.toml"
```

### 运行配置

创建 `examples/pulse.toml`。先使用一个 Worker，便于区分不同代的输出。PID 文件相对于启动工作目录，第二个实例应选择不同路径。

```toml examples/pulse.toml
[process]
workers = 1
pid_file = "maia-pulse.pid"
drain_timeout_ms = 5000

[logging.outputs]
info = ["console"]

[modules.pulse]
interval_ms = 1000
```

## 4. 测试、装配与预检

每条命令从仓库根目录执行。首次构建需要依赖可用。先运行库的两个单元测试，再由 `maia-build` 生成并编译应用。

```sh
cargo test --manifest-path modules/pulse/Cargo.toml
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/pulse.toml --output-dir target/assembled/pulse
```

在 `target/assembled/pulse/assembly.toml` 核对实际清单和注册顺序。默认调试产物位于下方路径，若使用 `--release` 则把 `debug` 换成 `release`。不要手改生成的 `src/main.rs`，下次装配会重新生成入口。

Linux 或 macOS 执行以下配置检查。

```sh
target/assembled/pulse/target/debug/aeg-maia check -c examples/pulse.toml
```

Windows PowerShell 执行以下命令。

```powershell
.\target\assembled\pulse\target\debug\aeg-maia.exe check -c examples\pulse.toml
```

预期输出 `ok`。把 `interval_ms` 临时改成 `0` 再检查，应看到 `interval_ms must be between 100 and 60000` 并返回非零退出码。恢复为 `1000` 后继续。装配工具的 `check` 检查生成工程能否编译，应用的 `check -c` 才能检查注册结果和运行配置。

## 5. 启动并确认心跳

接下来的步骤需要 Linux 或 Windows。两个终端都从仓库根目录运行，使用同一个用户和同一份程序。若指定了 Cargo 目标平台，请以构建输出的 `artifact:` 路径为准。

在第一个终端前台启动程序。Linux 执行以下命令。

```sh
target/assembled/pulse/target/debug/aeg-maia run -c examples/pulse.toml
```

Windows 在 PowerShell 中执行以下命令。

```powershell
.\target\assembled\pulse\target\debug\aeg-maia.exe run -c examples\pulse.toml
```

看到 `active generation=1` 后，等一个心跳周期。下面摘取了单 Worker 在 Linux 上的一次实测输出，省略了时间戳和日志前缀。

```text
pulse generation=1 slot=0 interval_ms=1000
```

在第二个终端定义程序路径并查看进程状态。后续命令沿用这个终端。Linux 使用以下命令。

```sh
maia=./target/assembled/pulse/target/debug/aeg-maia
"$maia" status -p maia-pulse.pid
```

Windows 使用同一登录会话中的 PowerShell。

```powershell
$maia = ".\target\assembled\pulse\target\debug\aeg-maia.exe"
& $maia status -p maia-pulse.pid
```

核对 `Active generation` 为 1，进程表中有一个 `active` 的 Worker。Linux 容器内的 Master 和查询进程都需要 PID 大于 1，且处于相同的 PID 和网络命名空间。若用容器测试，可使用容器引擎的 `--init` 选项启动。

## 6. 验证重载、拒绝错误配置和停服

只把 `examples/pulse.toml` 的 `interval_ms` 从 `1000` 改为 `250` 并保存。先预检，成功后再请求重载。Linux 执行以下命令。

```sh
"$maia" check -c examples/pulse.toml &&
  "$maia" -s reload-if-changed -p maia-pulse.pid
```

Windows PowerShell 使用退出码判断预检是否成功。

```powershell
& $maia check -c examples\pulse.toml
if ($LASTEXITCODE -eq 0) {
    & $maia -s reload-if-changed -p maia-pulse.pid
}
```

重载是异步的。等第一个终端显示新一代激活，再用上一步的 `status` 查看结果。本例实测的新心跳如下。

```text
pulse generation=2 slot=1 interval_ms=250
```

日志中的 `generation` 标识产生日志的 Worker 所属代，`interval_ms` 表明它读取的配置。以 `status` 的 `Active generation`、`Last reload` 确认新代已提交，再从进程表确认旧代已退出。新旧 Worker 可以短暂共存，即使只配置一个 Worker，`slot` 也可能变化。

| 要验证的路径 | 在第二个终端执行 | 预期结果 |
| --- | --- | --- |
| 正常换代 | 完成上面的修改和重载后查询状态 | `Last reload` 为 `success`，活跃代变成 2 |
| 配置未变 | 不改文件，重复上面的预检与重载命令 | `Last reload` 为 `skipped`，活跃代仍为 2 |
| 预检失败 | 改成 `0`，重复上面的命令 | 预检返回非零，不会向 Master 发送重载请求 |
| Master 拒绝非法配置 | 仅在本地示例中保留 `0`，主动执行下方的 `reload` 命令 | `Last reload` 为 `rejected`，第 2 代仍每隔约 250 毫秒输出一次 |

最后一项在 Linux 使用 `"$maia" -s reload -p maia-pulse.pid`，在 PowerShell 使用 `& $maia -s reload -p maia-pulse.pid`。确认结果后，把磁盘上的值恢复为 `250`，以免下一次启动失败。详见[重载时序](../README.md#重载时序)。

结束测试时，Linux 执行 `"$maia" -s stop -p maia-pulse.pid`，PowerShell 执行 `& $maia -s stop -p maia-pulse.pid`。等待第一个终端的前台进程退出。Core 会释放锁，保留 PID 文件。请勿根据文件是否存在判断服务是否还在运行。

## 7. 接入实际应用并交付

将 `[[modules]]` 条目放入实际使用的构建计划，按计划所在目录调整清单路径。在该应用的入口配置中加入 `[modules.pulse]`。保留其他模块的配置与资源。修改 Rust 代码、依赖、注册清单或模块顺序后，需要重新装配并部署新程序。仅调整本例的心跳间隔时，执行预检和配置重载即可。

发布前，用目标计划构建 Release。下面继续使用独立的 Pulse 计划。

```sh
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/pulse.toml --output-dir target/assembled/pulse-release --release
```

保留生成应用的锁文件、`assembly.toml` 与对应配置。用构建输出的程序在目标系统执行 `check -c`，再复验启动、换代和停服。若实际计划包含 HTTP 默认站点，还须按部署工作目录放置 `html/`。更多细节见[验证与交付](module-assembly.md#验证与交付)。

如果将新模块纳入本仓库，记得为构建计划、示例和模块文档添加手册入口，按[生成说明](../tools/handbook/README.md#更新页面)重新生成并检查 `html/`。新增模块或构建计划会改变程序输入摘要，更新后的性能报告需使用该版本的实测结果。

### 常见问题

| 现象 | 检查位置 |
| --- | --- |
| 装配找不到库或入口 | 核对计划到 `module.toml` 的相对路径、同目录的 `Cargo.toml` 和库根部的 `pub fn register` |
| 注册结果不匹配或名称冲突 | 将 `instances` 与注册函数实际添加的实例逐个对齐。检查保留名和跨模块重名 |
| 配置检查报告未知模块 | 核对 `assembly.toml` 是否包含 Pulse，确认执行的是该计划生成的程序，并核对配置中的实例名 |
| 进程启动但没有心跳 | 核对 `[modules.pulse]` 是否存在、`info` 是否发往控制台、Worker 是否已经激活。每个 Worker 各自注册一个定时器 |
| 重载后结果不符合预期 | 确认修改的是启动时指定的配置、控制命令指向同一个 PID 文件。查询 `Last reload` 和 `Reason`，再检查 Master 日志 |

### 扩展到实际业务

- [Module 与 Registry 接口](core-module-api.md)列出注册、配置校验、资源声明、启动、换代和排空的调用时机与返回值。
- [WorkerContext 与运行时服务](core-worker-api.md)说明如何读取配置和变量、记录日志、注册定时器、发送消息以及使用缓冲池和共享内存。
- [共享内存通用接口](core-shared-api.md)说明怎样让多个 Worker 共享状态。例如用 [`Counter`](core-shared-containers.md#counter) 汇总各 Worker 的心跳次数，重载后继续累加。
- [Core 网络接口](core-network-api.md)说明如何声明监听、接收连接、订阅就绪事件以及驱动 TCP、UDP、TLS 和 QUIC。监听地址由业务模块声明，Core 负责绑定和交接。可以对照 [Echo 模块源码](../modules/echo/src/lib.rs)完成[连接换代实验](../README.md#用-echo-观察换代)。
