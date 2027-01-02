# AEG Maia

<img src="assets/maia.svg" alt="AEG Maia" width="80" height="80" align="right">

AEG Maia 是面向 Linux 和 Windows 的 Rust 多进程运行时。单线程 master 管理配置、监听和进程换代，worker 在各自的事件循环中处理连接。可以直接装配 [HTTP 服务](modules/http/README.md) 或 [Stream TCP/UDP 四层代理](modules/stream/README.md)，也可以参考 [Echo](modules/echo/src/lib.rs) 接入自己的协议。

本项目采用 [MITNC-1.0（MIT + NO CLAUDE）](LICENSE) 许可证。第 2 条明确排除 Anthropic 及该条定义的相关方。其他用户可在遵守许可条款的前提下使用、修改、分发和商用本项目。

[构建与运行](#构建与运行) · [Core 架构](#core-架构) · [模块生命周期](#模块生命周期) · [配置与换代](#配置与换代) · [HTTP 模块](modules/http/README.md) · [验证](#验证) · [文档目录](docs/README.md)

| 想做什么 | 从这里开始 |
| --- | --- |
| 自动申请和续期 HTTPS 证书 | [ACME 模块](modules/acme/README.md) · [可选构建计划](builds/acme.toml) · [HTTP/1–3 配置](examples/acme.toml) |
| 跑通第一个请求 | [默认构建计划](builds/default.toml) 和 [带注释的运行配置](examples/maia.toml) |
| 查询运行状态 | [查看 worker、活跃代、排空进度和最近重载结果](#运行状态查询) |
| 在线更换程序 | [二进制热升级](#二进制热升级) · [配置重载](#重载时序) |
| 看懂一个请求经过哪些组件 | [Core 事件循环](#worker-事件循环) → [HTTP 协议入口](modules/http/README.md#模块架构) → [请求处理流程](modules/http/README.md#请求处理流程) |
| 编写模块 | [装配工具](tools/maia-build/) · [模块契约](src/module.rs) · [新建模块示例](docs/module-assembly.md#4-新建业务模块) |
| 配置运行时 | [配置示例](docs/config-examples.md) · [用 include 拆分配置](#用-include-拆分配置) · [监听](#监听资源归属) · [TLS](docs/tls.md) · [定时器](docs/timer-runtime.md) · [日志](#日志系统) · [IPC 与内存](#ipc-与内存) |
| 检查行为和性能 | [进程测试](tests/) · [HTTP 压测工具](tools/http-load/README.md) · [Windows 测试工具](tools/windows-bench/) · [按问题查性能报告](docs/README.md#按问题查性能报告) |

## 构建与运行

使用 Rust 2024，默认构建要求 Rust 1.85+，可选 ACME 构建和 Core、HTTP 的测试证书依赖要求 Rust 1.88+。下面的命令都在仓库根目录执行。根包 `aeg-maia` 只提供库 `aeg_maia`，`cargo build` 只编译 Core。要得到可执行程序，用 `maia-build` 选择业务模块并生成独立应用。

为减小 `target` 占用，[Cargo 配置](.cargo/config.toml) 默认关闭开发构建和测试的增量编译与调试信息，保留调试断言和溢出检查。`release` 构建不受影响。修改代码后重新编译可能更慢，可临时设置环境变量 `CARGO_INCREMENTAL=1` 恢复增量编译。需要源码级调试时，运行 `cargo --config profile.dev.debug=2 test`。

Linux 和 Windows 都用 [examples/maia.toml](examples/maia.toml) 作为主配置，默认在 `127.0.0.1:8080` 提供明文 HTTP/1。主配置声明运行时选项和监听地址，每个监听通过 [`include`](#用-include-拆分配置) 加载自己的路由。默认启用 [HTTP 路由](examples/listeners/http.toml)，按 [TLS 说明](docs/tls.md#装配与运行)启用 8443 后，还可访问 [HTTPS 站点](examples/listeners/https.toml)。

启动后打开 [AEG Maia 使用手册](http://127.0.0.1:8080/)，从[文档目录](http://127.0.0.1:8080/docs/)进入各章节。`/health` 仍返回 `ok`。示例从启动工作目录读取 [html](html/)，随应用部署时请保留该目录和 `examples/` 的相对位置。页面已经生成，运行时无需 Node.js 或外网。手册更新和独立打包见[生成说明](tools/handbook/README.md)。

### Linux 快速开始

第一个终端中装配、检查配置并启动前台服务。首次构建时，`--` 前的 `--locked` 使用工具的锁文件，生成的应用另有自己的[锁文件](docs/module-assembly.md#锁文件和离线构建)。若指定了 Cargo 目标平台，以工具输出的 `artifact:` 路径为准。

```sh
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
maia=./target/assembled/default/target/release/aeg-maia
"$maia" check -c examples/maia.toml
"$maia" run -c examples/maia.toml
```

`check` 成功会打印 `ok`。等 master 输出 `active generation=1` 后，在另一个终端请求示例路由。预期为 `HTTP/1.1 200 OK`，正文为 `ok`。

```sh
maia=./target/assembled/default/target/release/aeg-maia
curl -i http://127.0.0.1:8080/health
"$maia" status
"$maia" -s reload
```

看到新的 `active generation` 日志后可再次请求 `/health`。结束试用时执行 `"$maia" -s stop`。如需重启，请在旧 master 仍运行时按[完整重启与恢复](#完整重启与恢复)操作。`-s restart` 会先停服再校验新配置，启动失败时须手动恢复。

### Windows 快速开始

在 PowerShell 中使用相同的构建计划和配置。构建命令中 `--` 后的 `--release` 选择组装应用的构建模式。

```powershell
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
$maia = ".\target\assembled\default\target\release\aeg-maia.exe"
& $maia check -c examples/maia.toml
& $maia run -c examples/maia.toml
```

另开同一工作目录下的 PowerShell 终端。

```powershell
$maia = ".\target\assembled\default\target\release\aeg-maia.exe"
Invoke-RestMethod http://127.0.0.1:8080/health
& $maia status
& $maia -s reload
# 等待新的 active generation 日志后，结束试用
& $maia -s stop
```

Windows 下的控制命令须与 master 处于同一登录会话，能访问 PID 文件和命名事件。若要[完整重启](#完整重启与恢复)，请跳过最后的 `-s stop`，先用目标程序检查新配置。`-s restart` 会中断服务，启动失败时须手动恢复。

### 选择构建计划

| 构建计划 | 有序业务注册组 |
| --- | --- |
| [default](<builds/default.toml>) | HTTP，然后 Echo（含 `echo` / `echo_secondary` 两实例） |
| [stream](<builds/stream.toml>) | 仅 [Stream 四层代理](modules/stream/README.md)，使用 [TCP/UDP 示例](examples/stream.toml) |
| [acme](<builds/acme.toml>) | HTTP 和 [ACME 自动签发与续期](modules/acme/README.md)，使用 [HTTP/1–3 示例](examples/acme.toml) |
| [http-only](<builds/http-only.toml>) | 仅 HTTP |
| [https](<builds/https.toml>) | 仅 HTTP，与 http-only 注册相同模块。启用 HTTPS 还需配置 [TLS](docs/tls.md#装配与运行) |
| [core-only](<builds/core-only.toml>) | `modules = []`，仅 core / 内置 Logging |

必须显式给出计划或按顺序重复 `--module`。工具保留注册组顺序，不自动补选模块。Echo 两个实例属于同一注册组。默认示例只开启 HTTP，`core-only` 需去掉所有业务配置和业务日志变量。详见[模块开发与编译装配](docs/module-assembly.md)。

### 进程控制与 PID 文件

程序在前台运行，可由 systemd 或容器管理。默认读取 `maia.toml`，使用 `aeg-maia.pid`。相对 PID 路径以**启动时工作目录**为基准。多个实例必须使用不同 PID 文件和监听地址。

| 命令 | 配置和进程行为 |
| --- | --- |
| `-h` / `--help` | 显示应用帮助并退出。直接执行 `aeg-maia` 且不带任何参数也显示帮助。 |
| `check -c PATH` / `run -c PATH` | 读取指定配置。`run` 使用其中的 `process.pid_file`。 |
| `status [-p PIDFILE] [--json]` | 查询 [运行状态](#运行状态查询)，默认显示表格，加 `--json` 输出 JSON。 |
| `-s reload-if-changed` | [按配置变化重载](#按配置变化重载)。配置文件和通配符匹配列表均未变化时，保留当前 worker。 |
| `-s reload` | 强制重载。即使配置未变，也会尝试换代。适用于在原路径替换 TLS 证书等情况。 |
| `-s reopen` | [重新打开日志文件](#日志轮转与-reopen)，保留配置、worker 和连接。 |
| `-s stop` | 请求目标 master 及其管理的所有代优雅退出。 |
| `-s restart` | [完整重启](#完整重启与恢复)会中断服务。`-p` 指向旧 master，`-c` 指定新服务的配置。若旧进程已经退出，使用 `run`。 |
| `-s upgrade` | 在 Linux 和 Windows 上用新二进制执行。新 master 接管 TCP、UDP/QUIC 监听和 PID 文件，旧进程排空已接纳的请求。 |

两种重载、`reopen` 和 `stop` 都通过 `-p PIDFILE` 选择目标。控制端不读取 `-c` 指定的配置。重载时，master 异步读取启动时的配置路径。

Linux 用 `flock` 独占 PID 文件，子进程关闭继承的锁 fd。Windows 用 [`LockFileEx`](https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-lockfileex) 在 PID 正文外为 master 预留两个锁位，平时只锁一个。热升级时新 master 先锁另一个位置，旧 master 再释放原锁，worker 不继承锁。另一个字节锁保护控制命令从读取 PID 到发送事件的全过程。若 PID 正在切换，控制端最多等待 1 秒。**请保留 PID 文件**，控制端通过锁判断 master 是否仍在运行，避免向陈旧 PID 发送信号。Linux master 在发布 PID 前已接管控制信号。可用 [`status`](#运行状态查询) 或[重载日志](#重载时序)确认 worker 已就绪。

#### 完整重启与恢复

**完整重启会先停服，启动失败不会自动回滚。** [控制程序](src/cli.rs)先请求旧 master 停止，等所有旧 worker 退出、PID 文件解锁，才在当前终端用新配置启动前台 master。若只调整可重载的配置，优先使用 [`-s reload-if-changed` 或 `-s reload`](#按配置变化重载)，再用 [`status`](#运行状态查询) 确认结果。

确需重启时，预留停服时间，保留可用的程序、配置及依赖文件。以下命令沿用[快速开始](#构建与运行)中的 `maia` 变量。让它指向准备启动的程序，在新服务的工作目录预检。预检失败就修正配置，保留旧服务。即使预检通过，实际绑定端口、打开日志等操作仍可能失败。

Linux 在同一条命令中用 `&&` 判断预检结果。

```sh
"$maia" check -c examples/maia.toml &&
  "$maia" -s restart -p aeg-maia.pid -c examples/maia.toml
```

Windows PowerShell 使用退出码判断。

```powershell
& $maia check -c examples/maia.toml
if ($LASTEXITCODE -eq 0) {
    & $maia -s restart -p aeg-maia.pid -c examples/maia.toml
}
```

另开终端，按新配置中的 `process.pid_file` 查询 `status`，确认有活跃 worker，并检查业务端点（默认示例为 `/health`）。如果启动失败，查看启动错误，核对新旧 PID 路径，确认服务已退出。恢复留存的程序和配置后，在原工作目录执行 `aeg-maia check -c examples/maia.toml`，成功后用 `aeg-maia run -c examples/maia.toml` 启动，再查状态和端点。

### 运行状态查询

在启动服务的工作目录执行 `aeg-maia status`，默认查询 `aeg-maia.pid`。使用自定义 PID 文件时，执行 `aeg-maia status -p /run/maia.pid`。相对路径按查询端当前目录解析。查询直接读取 master 的进程表，忽略 `-c`，因此磁盘上的配置写坏后也能查看上次重载结果。

默认按表格显示 master 和 worker 的状态。`-` 表示暂无对应值，重载完成时间使用 UTC。下例中，master 拒绝了最近一次重载，两个 worker 仍在第 1 代提供服务。

```text
Master PID            1811
State                 running
Active generation     1
Pending generation    -
Draining generations  -
Configured workers    2
Restarting slots      -
Reload in progress    -
Last reload           rejected (#2, reload)
Completed at          2026-12-30T10:33:26.722Z
Reason                configuration load failed

SLOT   PID  GENERATION  INCARNATION  STATE   QUIESCED
----  ----  ----------  -----------  ------  --------
   0  1814           1            1  active  no
   1  1816           1            2  active  no
```

**脚本使用 `aeg-maia status --json`**，也可组合 `-p` 指定 PID 文件。可用 `aeg-maia status --json | jq '.workers[] | select(.state == "draining")'` 筛选正在排空的 worker，或在 PowerShell 中执行 `(& $maia status --json | ConvertFrom-Json).last_reload` 查看重载结果。JSON 字段如下。

| 字段 | 含义 |
| --- | --- |
| `master_pid`、`state` | 当前 master 及其阶段，分别为启动中 `starting`、运行中 `running`、停止中 `stopping`。 |
| `active_generation`、`pending_generation` | 最近提交的活跃代和正在启动的候选代。尚无对应代时为 `null`。 |
| `draining_generations` | 正在排空且仍有 worker 尚未回收的代号。优雅停止时也包含正在退出的活跃代。 |
| `configured_workers`、`restarting_slots` | 当前配置的目标 worker 数和等待补拉的 slot 列表。 |
| `workers` | 每个尚未回收的进程都有 `pid`、`slot`、`generation`、`incarnation`、`state`、`quiesced`。同一 slot 补拉后，`incarnation` 会改变。 |
| `managed_udp` | 仅启用[托管 UDP](docs/udp-sessions.md)时出现。包含交接阶段 `phase`、已确认服务和已停用的 Worker 数 `serving_readers`、`parked_readers`，以及已登记会话数 `registered_sessions` 和待释放数 `pending_releases`。新增分区覆盖、原 PID 重装、停用回收、损失和超时计数，详见[观测字段](docs/udp-sessions.md#观察交接)。 |
| `reload_in_progress` | 正在执行或等待排空名额的重载命令，无重载时为 `null`。 |
| `last_reload` | 最近一次已完成的重载，初始为 `null`。包含完成序号 `sequence`、时间 `completed_at_unix_ms`、命令 `command`、结果 `result`、候选代 `generation` 和原因摘要 `reason`。 |

worker 从 `starting` 进入 `ready`。候选 worker 已确认激活但整代尚未提交时显示 `activated`，提交并确认服务后显示 `active`。托管 UDP 暂停、恢复或已独立停用期间也可能显示 `activated`，此时结合 `managed_udp` 判断。进入 `draining` 后，表格中的 `QUIESCED` 为 `yes`（JSON 中为 `true`）表示已确认停止接收新连接，已有连接仍可继续。终止中、等待退出和控制通道故障分别显示 `terminating`、`exiting`、`failed`。

**确认重载结果**　重载命令是异步的。可在发送前记下 `master_pid` 和 `last_reload.sequence`，再查询同一 master 的新完成记录。`success` 表示已提交新代且托管 UDP 读者已确认服务，`degraded` 表示已提交但有托管 UDP 读者被停用，`skipped` 表示配置未变，`rejected` 表示拒绝，`rolled_back` 表示候选代回滚，`cancelled` 表示停止时取消。没有分配候选代时 `generation` 为 `null`。重复信号可能合并，并发请求也可能被拒绝，序号仅按完成顺序递增。具体错误见 master 日志。

查询使用本机专用通道。Linux 上，查询端和 master 须使用相同的有效 UID，位于相同的 PID 命名空间和网络命名空间，双方 PID 均大于 1。Windows 要求同一登录会话。PID 文件未加锁、master 版本不支持查询、响应超时或查询中发生 PID 切换时，命令以非零状态退出，错误写入标准错误。热升级后只显示新 master 管理的 worker，重载记录从头开始。Rust 调用方可使用 [`aeg_maia::process::status`](src/process/status.rs)。

### 二进制热升级

**使用新程序执行升级命令，保持它在前台运行。** Linux 和 Windows 均支持。新旧版本都需要支持本平台的 [Maia 升级协议](src/process/upgrade.rs) v1。UDP 服务要求两端都支持 UDP 监听和 QUIC 路由交接。从缺少相应能力的旧版本迁移时，先完整重启一次。

Windows 上请同步更新运维脚本和监控使用的 CLI 或 Rust 客户端（`process::control`、`process::is_master_running`）。旧版只检查第一个锁位，切换后可能误判服务已停止。

请将 Windows 新程序放在独立路径，例如 `.\aeg-maia.next.exe`。在同一登录会话中另开 PowerShell，进入原服务的工作目录。以下示例假设旧服务使用示例配置。

```powershell
.\aeg-maia.next.exe check -c examples/maia.toml
if ($LASTEXITCODE -eq 0) {
    .\aeg-maia.next.exe -s upgrade -p aeg-maia.pid -c examples/maia.toml
}
```

Linux 上的对应命令如下。

```sh
./aeg-maia.next check -c examples/maia.toml
./aeg-maia.next -s upgrade -p aeg-maia.pid -c examples/maia.toml
```

`check` 校验新配置，实际监听和 PID 文件的兼容性由 `-s upgrade` 核对。启动前无需给旧 master 发信号。请让进程管理器同时保留两个前台进程，避免旧进程退出后被自动拉起或连带终止新进程。

请使用独立的可信服务账号。相对路径按各自启动目录解析。`-p` 默认指向 `aeg-maia.pid`，它和新配置的 `process.pid_file` 必须指向同一个已加锁文件。

- [Windows](src/process/upgrade/windows.rs) 要求两端有相同的登录标识和 Windows 会话，能查询对端进程并复制句柄。请使用相同位数的程序。双方通过本机命名管道核对进程身份，使用 [`WSADuplicateSocketW`](https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-wsaduplicatesocketw) 传递监听。新旧 master 各自管理独立的 Job Object。
- Linux 要求相同的有效 UID、PID 命名空间和网络命名空间。两端 PID 都须大于 1，在容器中可由 init 进程启动服务。双方通过抽象 Unix 套接字核对身份，并使用 `SCM_RIGHTS` 传递监听和同一份 `flock`。

1. 新 master 校验配置、日志和 TLS，核对原监听，无需重新绑定端口。**TCP、UDP 地址集合须分别相同，每个 UDP 地址的模块名和协议用途（普通 UDP 或 QUIC）也须保持一致**。可以调整监听声明顺序、worker 数量和定时器后端。共享内存预算、原生 ABI 和[区域布局](docs/shared-memory.md#布局与偏移)必须兼容。只开 UDP 或同端口同时开 TCP 和 UDP 均可。若要增删监听，可在升级前或完成后单独执行 `-s reload`。
2. 新 worker 完成初始化、注册监听并确认已准备好接管。旧 master 等待原 UDP 接收方确认停读，双方确认 PID 锁交接后更新 PID，新 worker 开始接收。以旧日志的 `binary upgrade committed`、新日志的 `active generation=1` 和 PID 变化确认成功，再检查业务健康。后续控制命令和再次升级指向新 master。
3. 旧 worker 执行各模块的 `quiesce`，继续处理在途请求。TCP 交接瞬间两边可能短暂同时 accept。旧配置的 `drain_timeout_ms` 和 `kill_timeout_ms` 仍生效，排空期限为 0 时旧进程可能长期存在。各 master 单独计算排空代数。

**普通 UDP 多 Worker 和会话连续性**　模块可选择 Linux 多队列、Windows 同代并发接收，或由 Core 托管会话。分组和托管监听都支持兼容的 reload 和 upgrade。两端须保留监听名、策略和队列数。托管策略还需保持整个会话计划一致，升级时交接原上游 socket、源端口和后端，后续数据报和迟到响应由新进程处理。详见[接入与运维](docs/udp-sessions.md)、[R4 设计与复审](docs/udp/maia-udp-review.md#实现复审)、[Linux 十万会话压测](docs/udp/linux-performance.md)和[Windows 直收验收](docs/udp/windows-udp-feasibility.md)。

**UDP 与 HTTP/3**　交接间隙由原套接字的内核队列暂存数据报，提交前失败会恢复旧接收方。默认策略 `PlainSingle` 每个地址只有一个接收方，后续数据报交给新 worker，模块私有会话状态不会迁移。自定义模块仍可用旧句柄发送最后的响应，完整重启前需等待持有该端口的旧 worker 退出。

HTTP/3 可由[多个 worker 同址接收](docs/quic-workers.md#二进制热升级)。Linux 按地址和队列编号接管整组 UDP 套接字。单队列沿用原升级帧，多队列要求接管程序支持扩展帧，旧程序会拒绝接管。Windows 沿用一个共享队列。升级时可调整 worker 数量，多个 worker 可以共享同一队列。升级和配置重载都不改变已绑定的队列数。如果 `http3_receive_queues` 高于已有队列数，需完整重启。

QUIC 新连接由新 worker 接纳。已接纳的 HTTP/3 流保留在旧 worker，新 worker 根据服务端连接 ID 将旧连接的 1-RTT 数据和 ACK 直接转给原 worker，密钥和连接状态留在原进程。Linux 使用专用 Unix 套接字，Windows 使用[独立的本机消息管道](src/platform/windows/relay.rs)。连续升级和重载也只转交一次，无需 eBPF 或额外守护进程。每个 UDP 接收队列最多交接 256 条旧路由，超过上限时拒绝升级。请为套接字和转发通道预留足够的句柄或文件描述符。队列满时仍可能丢包，QUIC 按协议恢复。尚未完成的握手可能需要重试，收到 GOAWAY 后请用新连接发起请求。详见[HTTP/3 旧流如何完成](docs/http-phase-engine.md#http3-旧流如何完成)。

Windows 在激活 worker 时尝试为每个 UDP 监听套接字申请 2 MiB 的内核接收缓冲，QUIC 接管后尝试申请 8 MiB。已有的较大缓冲会保留。二进制升级时，若能按服务端连接 ID 定位到原 worker，原连接最多可再等 200 毫秒接纳首个请求流。详见 [Windows 连续升级压测](docs/windows-upgrade.md)。

**超时与回滚**　旧 master 从接受升级连接起按自己的 `startup_timeout_ms` 限制整个交接，默认 UDP、分组 UDP 和 QUIC 从请求停读到提交另设 1 秒上限。托管 UDP 的停读期限取各监听最短的 `handoff_timeout_ms`。新 master 用新配置的 `startup_timeout_ms` 分别限制监听接收和 worker 启动，最后的提交确认最多等待 1 秒，且不超过启动期限。升级期间拒绝并发升级和重载。配置不兼容、启动失败或提交前超时，原服务继续运行。若候选进程被外部暂停，需恢复或终止它才能释放其持有的监听副本。提交后如需回退，用支持同一协议的旧二进制及其匹配配置再次执行 `-s upgrade`。

**取消与停服**　`-s stop` 按 PID 文件选择要停止的 master。交接前执行会停止原服务，交接后执行会停止新服务。若只想取消升级，请在候选进程等待监听或启动 worker 时，在 Windows 的候选进程独立控制台按 Ctrl+C，或在 Linux 上直接向候选 master 发送 `SIGTERM`。提交前成功取消时，候选进程以非零状态退出，原服务继续运行。若交接已成功，该操作会停止新服务。

**状态边界**　兼容的二进制升级会继承[共享映射](#跨代共享区)。排空中的连接、IP 和缓冲占用继续计入总量，配置相同的上游组沿用健康状态、调度进度和在途负载。每个 master 保留自己的 peer 目录和本地代号。布局校验失败时取消交接，原服务继续运行。

**首次迁移**　双方都支持共享映射交接时才能延续状态。旧版 master 无法导出原映射，首次从这类旧版升级时，新程序记录 `legacy upgrade peer` 警告并创建新映射。旧版不支持的 UDP 策略、回退到不识别新交接帧的版本或更改不兼容布局时，请排空后完整重启。

### 用 Echo 观察换代

使用默认装配，在 [examples/maia.toml](examples/maia.toml) 中启用 `OPTIONAL ECHO` 段，预检后启动或重载配置。用 `nc 127.0.0.1 8081` 连接主 [Echo 实例](modules/echo/src/lib.rs)，输入 `ping` 后回车。Echo 收到换行符 LF 才回显整行，断开时末尾没有 LF 的内容不会回显。下面是一条示例响应。

```text
generation=1 slot=0 pid=1234 shared=5 peers=1 module=echo listener=tcp-0 module_shared=3 request=ping
```

| 字段 | 如何解读 |
| --- | --- |
| `generation`、`slot`、`pid` | 处理本行的 worker 所属代、进程槽和进程 ID。 |
| `peers` | 当前 worker 的 peer 目录中可见的其他 worker 数，换代期间可能包含多代进程。 |
| `module`、`listener` | 实例名和监听名。每个实例从 `tcp-0` 开始按 `listen` 数组顺序编号。 |
| `shared`、`module_shared` | 每收到一条完整输入行，公共计数和当前实例的 `stats` 计数各加一。两个实例共用前者，各自维护后者。 |
| `request` | 本次输入的原始行，包含末尾的 LF。 |

重载后另开连接，可看到代号变化而共享计数延续。再连接 `127.0.0.1:8082`，可观察 `echo_secondary` 实例的独立计数。旧连接在排空期间仍可处理请求，`drain_timeout_ms = 0` 时需由客户端关闭长连接才能完成排空。

## Core 架构

第一次开发模块，可以跟着[从零创建业务模块](docs/core-new-module.md)实现一个可重载的定时任务。查接口时，先看 [Module 与 Registry](docs/core-module-api.md) 的生命周期回调，再按需查阅 [WorkerContext 与运行时服务](docs/core-worker-api.md)和 [Core 网络接口](docs/core-network-api.md)。

多个 Worker 需要共享状态时，从[共享内存通用接口](docs/core-shared-api.md)了解区域声明和读写方式，按需选择[共享容器](docs/core-shared-containers.md)或 [Slab 动态分配](docs/core-shared-slab.md)。

Core 提供 [CLI](src/cli.rs)、[模块注册表](src/module.rs)、进程监督和通用 I/O，不依赖具体业务 crate，也不使用 Tokio。下图把一个 worker 展开。即使 `workers = 1`，master 与 worker 仍是两个进程。

```mermaid
flowchart TB
    Clients["客户端"] --> Listeners["TCP / UDP 监听"]
    Config["运行配置和控制命令"] --> Master["master · 单线程<br/>管理监听和进程换代"]
    Master -->|"绑定或复用"| Listeners
    Master <-->|"控制通道"| Loop["worker 事件循环<br/>控制消息 · 定时器"]
    Listeners --> IO
    Loop --> IO["Acceptor / Connector<br/>TCP · Unix · TLS · UDP · QUIC"]
    Loop --> Local["worker 私有服务<br/>事件总线 · 内存池 · 日志"]
    IO --> Mods["业务模块<br/>HTTP · Stream · Echo · 自定义模块"]
    Local --> Mods
    Mods <-->|"ctx.shared"| Shared["master 创建的共享映射<br/>Accept Mutex · 模块区域"]
    Mods <-->|"peer 直连"| Other["其他 worker"]
    classDef runtime fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
    classDef service fill:#dcfce7,stroke:#15803d,color:#14532d
    class Master,Loop,Other runtime
    class Mods service
```

- **控制消息**沿 master 与各 worker 的独立通道传递。master 保留进程表和启动快照，业务连接由 worker 接收或主动建立。
- **业务消息**可在同一 worker 内用 [EventBus](src/event.rs) 同步发布，跨 worker 用 [peer 邮箱](src/peer.rs) 直接投递。master 不转发业务数据。
- **状态共享**由模块显式声明。连接、定时器和回调留在各自进程，只有[共享映射](#跨代共享区)里的计数器、锁和模块数据由各代共同访问。Logging 是 Core 内置服务。

### 从装配到启动

[构建计划](builds/)决定应用包含哪些模块。[运行配置](examples/)决定这些模块在本代如何工作。`check` 和 `run` 复用同一套配置校验。

```mermaid
flowchart TB
    Plan["构建计划 + 模块清单"] --> Tool["maia-build 生成独立工程<br/>Cargo 编译 aeg-maia"]
    Tool --> Reg["check 或 run<br/>按计划注册模块"]
    Toml["运行 TOML"] --> Check
    Reg --> Check["展开配置 · 预编码 Init<br/>校验模块声明和变量"]
    Check -->|"check 成功"| OK["打印 ok 并退出"]
    Check -->|"run 通过"| Resources["master 准备运行资源<br/>绑定监听并启动 worker"]
    Check -->|"校验失败"| Err["报告错误并退出"]
    Resources --> Init["worker 接收 Init<br/>创建上下文并调用 start"]
    Init --> Ready["全员 Ready 后下发 Activate<br/>全员 Activated 后提交本代"]
    classDef runtime fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
    classDef success fill:#dcfce7,stroke:#15803d,color:#14532d
    class Reg,Check,Resources,Init runtime
    class OK,Ready success
```

[生成入口](tools/maia-build/src/generate.rs)将 `registry_factory` 交给 `cli::main`。`maia-build check` 检查生成工程能否编译，`aeg-maia check -c PATH` 则调用 [Core 配置检查](src/lib.rs)。后者会读取配置引用的文件，但不会占用监听端口、创建 PID 文件或启动 worker。端口占用和 `start` 失败仍可能在运行时出现。

Linux 和 Windows 支持 `run` 和进程控制，也会在 `check` 时验证原生共享内存布局。macOS 可以构建并检查配置，运行测试需在目标平台进行。首次启动和重载共用[建代握手](#重载时序)，首次启动失败时没有旧代可继续服务。

## 边界与结构

| 子系统 | 代码入口和职责 |
| --- | --- |
| 启动与装配 | [工具](tools/maia-build/Cargo.toml)生成应用入口，[CLI](src/cli.rs) 解析参数，[库入口](src/lib.rs)调用配置检查或启动进程后端 |
| 模块契约 | [配置](src/config.rs)校验 TOML，[Module 与 Registry](src/module.rs) 定义注册、生命周期、`WorkerContext` 和 peer 目录。业务依赖留在 [HTTP](modules/http/Cargo.toml)、[Stream](modules/stream/Cargo.toml) 和 [Echo](modules/echo/Cargo.toml) 各自的 Cargo 清单中 |
| 进程监督 | [master](src/process/master.rs) 管理代、进程表和补拉，[worker](src/process/worker.rs) 驱动模块，[控制协议](src/process/protocol.rs)使用[二进制帧](src/ipc.rs)传递配置和状态 |
| 进程内调度 | [事件总线](src/event.rs)按快照同步发布，锁外回调可重入。[定时器](src/timer.rs)分别驱动 master 监督和 worker 业务任务 |
| 资源管理 | [内存](src/memory.rs)提供私有池、共享区、原子槽和进程共享锁。[变量](src/variables.rs)由不可变注册表按上下文求值，[日志](src/logging.rs)按等级分发 |
| 网络 | [公共接口](src/net.rs)提供 [TCP 接收](src/process/acceptor.rs)、[主动连接](src/net/connector.rs)、[解析器](src/net/resolver.rs)、[UDP](src/net/datagram.rs)、[TLS](src/net/tls.rs) 和 [QUIC](src/net/quic/mod.rs) |
| 系统适配 | [Linux](src/platform/linux.rs) 使用 socketpair、epoll 和 signalfd，[Windows](src/platform/windows.rs) 使用 Job Object、命名管道和套接字复制 |

Linux master 从单线程直接 `fork` 进入 worker Rust 逻辑，不执行 `exec`。每次 fork 前检查 `/proc/self/task`，需要 Linux procfs。Windows 由 master 启动同一程序的独立 worker 进程。两个平台共用监督和换代策略。

### 模块生命周期

| 时机 | Core 与模块的约定 |
| --- | --- |
| 读取配置 | [Core](src/config.rs) 递归展开 [`include`](#用-include-拆分配置)，[加载入口](src/lib.rs)再对已有模块配置节调用 `expand_config`。[Registry](src/module.rs) 校验模块、入站与出站 TLS 策略、TCP 和 UDP 监听以及共享区声明，注册内置和业务变量，冻结后再检查日志和模块对变量的引用。 |
| 启动 worker | `start` 按注册顺序执行，在这里创建业务状态、订阅和必要线程。若某模块启动失败，先对它调用 `stop`，再逆序停止已启动的模块。 |
| 接收业务 | `Activate` 启用 TCP 接收。UDP 接收权由 master 单独授予。业务代码通过 `WorkerContext` 使用网络、定时器和共享区。 |
| 优雅退出 | `Quit` 撤下 TCP 监听，按注册逆序调用 `quiesce`。模块保留在途请求所需资源，排空后由 Core 逆序调用 `stop`。模块应在返回前回收自己的线程。 |

`Module` 要求 `Send + Sync`。注册和配置回调可能在单线程 master 中多次运行，不能启动后台线程、创建业务 socket 或带着已持有的锁跨 fork。Linux worker 继承注册表和变量计划。Windows worker 从同一可执行程序重建注册表，按 `Init` 快照重新校验并构建变量表。两端 worker 都不重新读取运行 TOML。完整约定见[模块开发指南](docs/module-assembly.md#必须遵守的-fork--生命周期契约)。

### Worker 事件循环

[worker::run](src/process/worker.rs) 在等待返回后先处理控制消息。下图按一轮的执行顺序展开，无就绪事件的步骤可以跳过。进入排空后，只有无需继续等待 UDP 交接，且所有模块的 `is_drained` 都返回 `true`，worker 才会正常退出。

```mermaid
flowchart TB
    Wait["epoll / WSAPoll 等待<br/>有待续工作时零等待"] --> Control["控制消息 → peer 邮箱<br/>分发已有连接就绪事件"]
    Control --> Accept{"允许接收且<br/>TCP 监听就绪？"}
    Accept -->|"是"| Take["加锁 → accept → 解锁<br/>调用 on_connection"]
    Accept -->|"否"| Work
    Take --> Work["派发定时器 → 模块 tick<br/>维护 Connector"]
    Work --> Done{"排空完成？"}
    Done -->|"否"| Wait
    Done -->|"是"| Stop["逆序 stop<br/>关闭定时器并退出"]
    classDef runtime fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
    classDef service fill:#dcfce7,stroke:#15803d,color:#14532d
    class Wait,Control runtime
    class Take,Work service
```

Linux 的 [reactor](src/net/reactor.rs) 可用 `on_network_ready` 直接派发网络事件。Windows 由 [WSAPoll 后端](src/net/reactor_windows.rs) 通知就绪。HTTP 在 `tick` 中处理待续任务、维护连接并驱动 QUIC。回调须有界、非阻塞，慢回调会推迟同一 worker 的控制消息和其他请求。

### 监听资源归属

**Core 提供底层监听能力，不提供全局 `listen` 指令。** HTTP、Stream 和两个 Echo 实例都默认不监听端口。[主配置](examples/maia.toml)只在 `[[modules.http.listeners]]` 中声明了 `127.0.0.1:8080`。

**旧配置迁移**　新版本会拒绝 `process.listen`，即使它是空数组。请删除 `[process]` 下的 `listen`，用新程序执行 `check -c PATH`。

- 若主 Echo 实例使用了原来的地址列表，请将它移到 `[modules.echo]` 下。若依赖原来的默认地址，请在该表中显式写出 `listen = ["127.0.0.1:8080"]`。
- HTTP 和 `[modules.echo_secondary]` 的监听配置保持不变。
- 如果只提供 HTTP 服务，且新旧程序共用配置、都编入了 Echo，请在 `[modules.echo]` 中显式设置 `listen = []`。否则旧版默认装配可能额外占用 TCP 8080，导致热升级时监听地址不一致。模块组合不同的程序可用 `-c` 分别指定配置文件。

模块通过 [`Module::listeners` 和 `Module::udp_listeners`](src/module.rs) 分别申报 TCP 和 UDP 监听。两者都返回 `Result<Vec<ListenerSpec>, String>`。`check` 按协议分别检查地址，同协议下重复绑定或同端口、同 IP 族的通配地址重叠会被拒绝。TCP 和 UDP 可以使用相同的 IP 与端口号。[master](src/process/master.rs) 统一创建、配置和绑定套接字，为 TCP 调用 `listen`，为 IPv6 设置 `v6only`。换代时按协议和地址复用已有套接字，关闭各代都不再需要的监听。

worker 获得 TCP 监听套接字，在 Activate 后开始接收连接。QUIT 先移除监听事件，再调用 `quiesce`。Accept Mutex 跨 worker 和代共享，仅覆盖每批最多 16 次 accept，**业务回调前释放**，锁内不做日志 I/O。遇到 fd 或内存压力时，当前 worker 对相应监听暂停 100 ms 再重试。模块通过 `on_connection(listener_name, AcceptedConnection, &WorkerContext)` 接管非阻塞连接，通过 `ctx.connector` 主动连接。业务层无法提取底层 socket。单连接回调拒绝只记录日志并关闭连接。

Linux 和 Windows 上多个 worker 共享 TCP 监听时，每个 worker 从每批接收 1 条连接开始，连续 4 次接满后将批量翻倍，最多 16 条。监听空闲或未接满时重置，单 worker 始终每批最多接收 16 条。连接分配、CPU 和吞吐量对照见 [Linux 绑核上传复测](docs/linux-performance.md#linux-pinned-upload)。

模块通过 Maia 接口使用 socket。这个约束由模块开发者遵守，Core 不提供 OS 级的插件隔离。所有注册模块默认参与生命周期，分别决定自己的业务是否已排空。

默认策略将普通 UDP 监听按地址轮流分配给本代 worker，每个地址同时只有一个接收方。显式选择并发接收或托管会话时，多个 worker 可以直接收包。HTTP/3 使用[多 Worker 分流](docs/quic-workers.md)。Linux 首次绑定时为每个 worker 建立独立接收队列，单地址且资源允许时会为热扩容预留队列。可用 `modules.http.http3_receive_queues` 指定初始队列数下限。扩容超出已有队列数时，多个 worker 可共享同一队列。Windows 使用共享接收和进程间转交。新连接按路径分配，已建立的连接按服务端连接 ID 返回原 worker。HTTP/3 支持[连接迁移、NAT 重绑定与可选的 0-RTT](modules/http/README.md#连接迁移nat-重绑定与-0-rtt)。模块接入方式见[生命周期契约](docs/module-assembly.md#必须遵守的-fork--生命周期契约)。

HTTP 可以按监听配置协议、TLS 和路由。

- [独立路由](modules/http/README.md#按监听配置独立路由)使用 `[[modules.http.listeners]]` 分别导入[明文](examples/listeners/http.toml)和 [HTTPS](examples/listeners/https.toml) 监听的路由文件。只要监听声明了 `routes` 或 `sites`，就只使用自己的路由和站点。启用 `OPTIONAL TLS` 后，`localhost` 的 `/health` 在 8080 返回 `ok`，在 8443 返回 `admin`，只有 8443 提供 `/admin`。
- [共用路由](modules/http/README.md#按监听配置协议和-tls)时，各监听都省略 `routes` 和 `sites`，继承模块顶层的路由和站点。也可以使用 `[modules.http]` 下的 `listen` 数组。

### Worker 的主动连接与域名解析

模块在 worker 的 `start`、连接回调或 `tick` 中发起请求，保存 `Connecting` 并在后续 `tick` 中调用 `poll`。`Connector` 封装非阻塞建连和错误检查。外连描述符由 worker 创建和持有，在取消、失败、超时或 `Drop` 时就地释放。

```rust
use aeg_maia::net::{ConnectOptions, ConnectRequest, Connecting, RemoteEndpoint};
use aeg_maia::module::WorkerContext;
use std::net::SocketAddr;

fn begin(ctx: &WorkerContext, address: SocketAddr) -> std::io::Result<Connecting> {
    let request = ConnectRequest::new(RemoteEndpoint::new(address)?, ConnectOptions::default());
    ctx.connector.connect(request)
}
// 后续tick：pending.poll()? 返回None仍在连接，Some(connection)表示成功一次。
// 失败后或成功交付后不可重新poll；pending.cancel()或Drop取消尚未完成的连接。
```

- `RemoteEndpoint` 只接受具体的数字 IP 和非零端口。使用域名时，先调用 [`Resolver::lookup(host, port)`](<src/net/resolver.rs>)，再将返回的候选地址交给 `Connector`。调用方负责安排后续轮询和超时。返回 `Ok(None)` 表示查询正在排队或执行，`Ok(Some(peers))` 包含至多 8 个去重后的 IPv4 或 IPv6 地址。
- Unix 平台可用 `let peer: aeg_maia::net::UnixEndpoint = "unix:/run/app.sock".parse()?;` 描述本机流式套接字，调用 `ctx.connector.connect_unix(&peer, ConnectOptions::default())?` 得到同样的 `Connecting`。路径必须是绝对路径，配置检查不访问文件系统。套接字文件由上游服务创建和清理。非 Unix 平台会返回 `Unsupported`。
- `Connector` 在连接前将 socket 设为非阻塞。如果系统调用已同步成功，`poll` 会跳过重复探测。异步连接会以零等待探测就绪状态，结合 `SO_ERROR` 和对端地址确认连接。默认超时 5 秒，使用单调时钟。回调不应循环忙等。
- `Connection` 统一提供 `Read` 和 `Write`。Unix 连接的 IP 地址查询和 TCP 专属选项返回 `Unsupported`。`AcceptedConnection` 和 `ConnectedConnection` 是兼容别名，`ConnectionOrigin` 区分来源。模块不能提取或克隆底层 socket。
- 模块在后续 tick 中调用 `Connecting::poll`。成功建立的连接随即注册到 worker 的网络事件循环，可以通过 `Connection::watch_io` 等待读写就绪。应用层协议、候选地址回退和连接池由各模块管理，HTTP 的实现见[反向代理](modules/http/README.md#反向代理)。

反向代理使用 `Resolver::lookup_watched` 等待解析结果，持有 `ResolveWatch` 直到再次查询或取消。在 Linux 和 Windows 上，解析完成后都会唤醒 worker。建连期间若 `Connecting::poll` 返回 `Ok(None)`，可调用 `Connecting::watch_io` 注册一次性通知，并用返回的截止时间安排超时检查。在通知或期限到达时再次检查连接，仍处于等待状态时重新订阅。

同一 HTTP worker 内的请求共享一个 `Resolver`。构造时不启动线程，首次查询域名时才启动两个后台线程，通过 `ToSocketAddrs` 调用系统解析器。只在 worker 内发起查询，配置检查不执行 DNS 查询。停止时丢弃尚未开始的任务，等待正在执行的系统查询结束后回收线程。系统查询无法中途取消，可能延迟 worker 退出。

同一主机名的并发查询会合并，忽略 ASCII 大小写，不同端口共享解析结果。每个解析器最多排队 64 个查询，队列满时新名称返回 `WouldBlock`。缓存最多 256 项，包括正在解析的主机名。成功结果缓存 60 秒，失败缓存 5 秒。

## 配置与换代

[主配置](examples/maia.toml)显式设置 `drain_timeout_ms = 5000`，默认配置则允许无限排空。下表列出 `[process]` 的代码默认值，时间单位为毫秒。

| 参数 | 默认值 | 控制范围 |
| --- | ---: | --- |
| `workers` | 2 | 每代 worker 数 |
| `worker_cpu_affinity` | `[]` | 继承 CPU 掩码，可设为 `"auto"`、Linux 的 [`"auto_avoid_rx"`](docs/worker-process.md#绑核) 或按本代顺序指定 CPU 列表 |
| `worker_identity` | 继承 | Linux 子进程的非 root UID 和 GID，变更需要新 master |
| `worker_limits` | 继承 | Linux 子进程的软硬限额，重载时应用到新代 |
| `network_event_batch` | 512 | Linux 每轮 epoll 返回的事件上限 |
| `startup_timeout_ms` | 5000 | 模块启动及激活握手 |
| `drain_timeout_ms` | 0 | 旧 worker 优雅排空期限，0 表示不限时 |
| `kill_timeout_ms` | 5000 | 强制退出的兜底等待时间 |
| `max_draining_generations` | 2 | 同时排空的代数上限 |
| `draining_overflow` | `reject` | 达到上限时拒绝重载 |

[Worker 进程配置与验证](docs/worker-process.md)给出绑核、降权和资源上限的配置示例。Linux 的特权进程由 master 担任，负责绑定监听、加载 TLS 材料、打开日志、换代和补拉。worker 在创建线程和进入模块 `start` 前应用进程配置。配置未启用时沿用原有行为。二进制热升级前应核对新配置中的 `worker_identity`，确保降权后的 worker 仍有权读取静态文件和连接 FastCGI 等上游的 Unix 套接字。

### 用 include 拆分配置

在运行配置的任意表中写 `include`，Core 会把子文件的根表合入**写下这行的表**。可用于文件顶层、普通表、内联表和表数组中的单个元素。每个文件都要能独立解析为 TOML。子文件中只写当前位置需要的字段，省去外层表名。

以[主配置](examples/maia.toml)中的 `/health` 为例，8080 监听导入 [listeners/http.toml](examples/listeners/http.toml)。下面只列出相关设置。

```toml
# examples/maia.toml
[[modules.http.listeners]]
address = "127.0.0.1:8080"
versions = ["v1"]
tls = false
include = "listeners/http.toml"
```

```toml
# examples/listeners/http.toml
[[routes]]
path = "/health"
body = "ok\n"
headers = { "Content-Type" = "text/plain; charset=utf-8" }
```

展开后，`/health` 属于 `[[modules.http.listeners.routes]]`，只对 8080 生效。启用 `OPTIONAL TLS` 后，8443 监听导入 [listeners/https.toml](examples/listeners/https.toml)。其中的 `[[sites.routes]]` 属于这个监听下的 [`localhost` 站点](modules/http/README.md#按监听配置独立路由)。

#### 展开顺序与合并规则

- `include` 是保留键。同一文件的同一张表只写一次。模块实例不能命名为 `include`。可用单个路径或非空路径数组，例如 `include = ["base.toml", "routes/*.toml"]`。Core 按列表顺序逐项展开，先处理完当前文件的所有嵌套引用。
- **同名表递归合并，同名数组按书写顺序拼接**，包括表数组。上例若在主配置的 `include = "listeners/http.toml"` 后再写 `[[modules.http.listeners.routes]]`，本地路由排在导入的路由之后。标量重复或类型冲突会报错，不允许用后一个文件覆盖前一个文件的值。

#### 路径与通配符

- 支持绝对路径。相对路径从**写下该条 `include` 的文件所在目录**解析。PID、证书和静态目录等资源路径仍按各自原有规则处理。
- 通配符只用于文件名，`*` 匹配零个或多个字符，`?` 匹配单个字符。匹配区分大小写，不递归扫描子目录。每个模式的结果按文件名排序。没有匹配项或匹配到无法用 UTF-8 表示的文件名时，整次加载失败。

#### 加载限制

一次加载最多引入 1024 个文件，最多嵌套 32 层，两项均不含入口。入口和子文件总计不超过 8 MiB。重复引用按次数计入文件数和字节数。展开后的 TOML 嵌套深度最多 64 层。[控制协议](src/ipc.rs)另限制模块配置值的深度为 32 层，完整 `Init` 帧不超过 256 KiB。

#### 检查与重载

`check`、启动和两种重载都会读取整套配置。主文件和子文件都必须是普通文件，不能用作 PID 文件或日志输出。`check` 不打开这些输出文件。master 在启动时检查 PID 文件和日志的实际文件身份，准备新代时检查候选日志输出。worker 只接收展开后的快照。修改子文件后，先对**入口文件**执行 `check -c`，再发送 `-s reload-if-changed`。文件缺失、循环引用或校验失败会拒绝重载，原有进程继续服务。

每次加载只解析一次入口所在目录。每个导入路径也会在读取文件或列出匹配项之前解析所在目录。若文件本身是软链接，其相对引用从链接所在目录解析。需要整套配置同时切换时，将文件放在同一版本目录，使用相对引用，原子切换入口目录软链接后执行 `reload`。逐个修改文件时，不保证所有文件来自同一版本。

### 按配置变化重载

升级时先用新版本重启 master，使它能识别新指令。使用 Rust API 的程序如对 `process::Control` 做穷举匹配，需补上 `Control::ReloadIfChanged` 分支。

整套配置写好后，执行 `aeg-maia -s reload-if-changed -p aeg-maia.pid`。master 收到命令后，将磁盘上的配置与**当前活跃代**比较。

- 比较主文件和通过 `include` 递归导入的所有文件的原始字节。改动注释或空白也算变化。仅修改时间戳或在原路径替换为相同内容会跳过换代。
- 比较每个通配符的匹配列表。匹配文件的名称、数量或顺序变化都会触发重载，即使内容相同。

没有变化时，master 保留当前代，并以 `info` 级别记录 `master: reload skipped: configuration unchanged`。这次请求会跳过模块校验，不会重新打开日志文件或终止正在排空的旧代。只有新代成功激活后才更新比较基准，强制重载也一样。候选配置被拒绝或新代回滚时，仍以原活跃代为准。

比较范围只包括上述 TOML 配置输入。若仅替换了静态证书、私钥等外部资源，请执行 `-s reload`。两种重载都遵守[重载限制](#重载限制与退出策略)。如果主文件或子文件与当前打开的日志文件指向同一文件，即使内容未变，master 也会拒绝本次重载，并将冲突报告写到标准错误输出。

### 重载时序

Linux 上，`-s reload` 发送 `SIGHUP`，`-s reload-if-changed` 发送 `SIGUSR1`。Windows 上两条命令分别触发对应的命名事件。下图展示 [master](src/process/master.rs) 异步执行换代的过程，以新旧两代共用同一个 TCP 和 UDP 地址为例。

```mermaid
sequenceDiagram
    participant Old as 旧代 worker
    participant M as master
    participant New as 候选 worker
    Note over M: 校验配置及排空代数
    M->>New: 准备监听，启动并发送 Init
    alt 启动和激活成功
        New-->>M: 各模块 start 完成，报告 Ready
        M->>New: 全员就绪后发送 Activate
        New-->>M: 开始接收 TCP，报告 Activated
        Note over M: 全员按时激活，提交新代
        M->>Old: 收回 UDP 接收权，发送 Quit
        Old-->>M: 停止接收新连接，报告 Quiesced
        M->>New: 可用 UdpGrant 先授予已交接队列
        M->>New: 全部就绪后授予 UdpOwnership
        Note over Old: 排空请求，停止模块
        Note over Old,M: master 确认旧进程退出后回收资源
    else 提交前启动失败或超时
        M->>New: 终止并清理候选代
        Note over Old,M: 原活跃代继续服务
    end
```

**如何确认换代结果**　重载命令成功只表示已发送请求。可查看 [`status` 表格的 `Last reload` 行](#运行状态查询)，也可检查 master 配置的日志输出。`active generation=N` 表示新代已提交，`reload rejected` 表示拒绝重载，`rollback generation=N` 表示候选代回滚。`Quiesced` 只确认旧 worker 已停止接收新连接，进程可能仍在排空。

同一协议的不变地址复用监听 socket。TCP 允许两代短暂同时 accept，旧代收到 QUIT 前仍可能接到少量连接。启动、就绪或激活失败时清理新代并保留旧代，无法撤销新代已处理的请求。UDP 按接收队列交接，同一队列的所有原接收方确认撤权或退出后，新代才能读取该队列。QUIC 连接和密钥留在旧进程，已交接地址上的旧流通过 worker 间的直接通道接收数据报。

### 重载限制与退出策略

- 标准 Unix 信号和 Windows 自动重置事件都可能合并重复请求。多个控制请求同时待处理时，停止优先于重载，强制重载优先于按需重载。Linux 对同一批信号只执行优先级最高的操作。正在启动或已有延迟重载时，master 拒绝后续重载请求并记日志。
- reload 只更换运行配置，未注册的 `[modules.<name>]` 会被拒绝。更换业务模块组合需重新装配、构建并启动新 master，可在满足条件时用 [二进制热升级](#二进制热升级)。
- `timer.backend` 在 master 启动时选择。同值可正常 reload，切换后端需要新 master，已有定时器留在原进程中。
- `process.network_event_batch` 指定 Linux worker 每次 epoll 等待最多返回的事件总数，取值 1 到 65536，默认 512。控制和网络事件共用上限。已有事件就立即返回，无需等满批次。上一轮耗时不改变下一次等待的上限，未返回的就绪事件留在内核，已取出的事件全部分发。调大此值会增加每个 worker 的事件缓冲区占用，reload 后由新一代 worker 使用新值。详见 [Linux worker 限批与截止积压复测](docs/http-proxy-linux.md#http-proxy-recovery-linux)。
- startup_timeout_ms 限制模块启动及 Ready/Activated 握手。即使 drain_timeout_ms 为 0，退役时仍在启动的补拉进程也受原启动期限约束，直到确认激活或停止接收。
- QUIT 入发送队列时标记主动退役，之后不补拉，即使发送或排空中异常退出。
- drain_timeout_ms=0：无限排空，不自动 terminate，也不触发 kill 倒计时。
- Linux 排空超时后发送 SIGTERM，等待 `kill_timeout_ms` 后仍未退出再发送 SIGKILL。退役 worker 关闭控制通道时，若仍有未读的成员变更通知，master 可能先遇到连接重置或写入失败。master 会读取已排队的确认消息，只有收到 `Quiesced` 后才等待 waitpid 的退出状态，并保留 `kill_timeout_ms` 兜底。活跃 worker 或未确认退役的 worker 异常断开仍按故障处理。
- 需要换代且达到排空代数上限时，`reject` 拒绝重载。`terminate_oldest` 从最老的排空代开始强制终止，**确认退出后**才继续建立新代。强制策略可能丢连接。
- 监听地址可增删。旧 worker 在 QUIT 时移除 TCP 监听，master 收到 Quiesced 确认后可释放不再使用的 TCP 监听。旧 worker 保留 UDP 句柄以继续发送数据报，未交接的 QUIC 地址还可接收在途请求数据和 ACK。每代保留独立的监听归属计划，路由变更不改变旧连接所属模块。
- 更改 `pid_file` 需完整重启。新增、更改或删除 `worker_identity` 需要新 master。更改 `memory.shared_bytes`、`memory.region_bytes` 或[跨代共享区](#跨代共享区)的名称、大小、顺序通常需要完整重启。HTTP 在预留容量内增删监听、调整限额或更换上游配置可直接 reload。
- Linux 上 Stop 发送 SIGQUIT，所有代优雅排空；SIGTERM/SIGINT 对 master 表示快速停止，按 kill_timeout_ms 兜底。停止阶段不 reload、不补拉。
- master 正常结束回收所有直属 worker；Linux 使用 PDEATHSIG，Windows 使用 Job Object 清理 master 异常退出时遗留的 worker。

### 进程表与补拉

表项身份为 `slot + generation + incarnation + pid`。活跃代 worker 意外退出时：

1. 通过 Linux waitpid 或 Windows 进程句柄确认退出，通知其他 worker 删除旧 incarnation 的 peer 身份元数据；控制通道 EOF 不能单独作为退出依据。
2. slot 的滑动时间窗口记录失败次数，指数退避：默认100ms起、上限5000ms、60秒窗口最多5次补拉。
3. 创建控制通道并启动新 worker，复用原 slot、保持原 generation，提升 incarnation。
4. 向其他 worker 发送不带 FD 的 AddPeer 更新身份元数据；补拉进程也完成 Ready/Activate。

超过上限后 slot 停用并记日志，不无上限重试；人工 reload 可新建完整一代。max_retries=0 禁用补拉；启动失败同样消耗预算；主动排空代不补拉。

## Windows 运行方式

[Windows 性能报告](docs/windows-performance.md)汇总 [1 到 1,024 并发与重载](docs/windows-performance.md#windows-load)、[内存回收与小缓冲预算](docs/windows-performance.md#windows-memory)和[突发建连与反代池](docs/windows-performance.md#windows-performance-comparison)的逐轮结果和复现方法。

- [TCP 接收](src/process/acceptor.rs)使用 Winsock 的 `SOMAXCONN_HINT(4096)` 请求监听队列容量，提供程序不支持时回退到原来的 1024 参数。实际队列容量由系统决定。
- [Windows 进程入口](src/process/windows.rs)为每次启动创建独立的本机消息管道，双方检查内核报告的对端 PID。master 把 worker 加入带 `KILL_ON_JOB_CLOSE` 的 Job Object 后才发送启动数据，master 异常退出时由系统清理已加入的进程。宿主需要允许创建子进程并加入该作业。
- Windows worker 以相同参数重新进入程序，按传入的 v11 Init 快照构建模块变量表、打开共享映射。配置文件日志时，worker 通过 `DuplicateHandle` 复制 master 已打开的日志句柄并核对文件身份。外部改名后，补拉进程仍沿用 master 当前持有的文件。执行 `-s reopen` 可切换到原路径下的新文件。worker 不读取配置 TOML。自定义宿主需要让同一命令行再次进入 `aeg_maia::run` 或 `aeg_maia::process::upgrade` 并构造等价的注册表。环境变量 `AEG_MAIA_WORKER_BOOTSTRAP` 由核心保留。
- [Windows 平台层](src/platform/windows.rs)在 Init 前传送该 worker 的监听声明、peer 目录、已确认退出记录及日志句柄信息。启动元数据最多 256 KiB，另有至多 4096 个目标进程专用 Winsock 记录。TCP 和 UDP 监听由 master 绑定，通过 `WSADuplicateSocketW` 交给指定 worker。TCP 共享接收，默认策略 `PlainSingle` 每个地址只有一个接收方，HTTP/3 支持同地址多 worker。
- [网络循环](src/net/reactor_windows.rs)通过 WSAPoll 等待监听、连接和后台线程唤醒。每轮最多派发 64 条连接。全量轮询发现至少 128 条连接就绪时，最多保留后续 3 个完整批次的连接编号。随后每轮按当前订阅的读写事件复查一批，超时设为 0，同时检查监听、UDP 和后台唤醒。网络等待上限为 10 ms。
- [worker](src/process/worker.rs) 每轮优先处理控制管道。正常接收业务时，若首次检查 [peer 邮箱](src/peer/windows.rs)未读到消息，100 微秒内可跳过重复检查，该轮网络等待上限降到 1 ms。一次用完 16 次接收机会时，下一轮零等待。启动和排空期间每轮均检查邮箱。master 通过命名事件接收控制命令，每轮检查各 worker 管道，等待上限 20 ms。这些是等待参数，实际响应时间还受系统调度和回调影响。
- [共享区](src/memory/shared/windows.rs)由分页文件支持，master 在换代期间保留映射与互斥量。Windows 用 `WAIT_ABANDONED` 识别持锁线程异常终止，业务区仍需修复后调用 `make_consistent`。每个 worker 的直连邮箱有 8 个本机管道实例，忙时发送方收到 `WouldBlock`。
- `-s stop`、前台 Ctrl+C 和 Ctrl+Break 都由 master 协调优雅排空。Windows 在有限排空期限耗尽后调用 `TerminateProcess`，`kill_timeout_ms` 仍用于确认退出的兜底。正常重载由旧代继续处理在途 TCP 请求和已接纳的 HTTP/3 流。GOAWAY 后的新请求使用新连接。

## 定时器：进程私有双后端与公共接口

core 公开 `aeg_maia::timer::{TimerBackend, TimerService, TimerId, TimerError, DispatchBudget, DispatchStats}`。`TimerBackend::{Wheel, RbTree}` 是两种**生产后端**：`TimerService::new()` / `default()` 选择 Wheel，`TimerService::with_backend(backend)` 显式选择，`backend()` 查询构造时的选择。模块直接使用 `ctx.timers`，不需注册定时器模块或创建线程。Linux 和 Windows 的 master 及各 worker 均独立驱动所选队列。

```toml
[timer]
backend = "wheel" # 默认；改为 "rbtree" 选择生产红黑树
```

该顶层配置对应 `Config.timer.backend`，只接受小写 `wheel` / `rbtree`。Master 创建私有服务，仅监督 Pending 代 startup、活跃代补生 worker startup、非零 drain 超时、终止后的强制退出超时及 restart backoff。每个 Worker 在启动后按配置快照创建全新服务，仅处理本进程业务定时器。新旧代、不同 worker 与 Master 互不驱动对方队列。**TimerId、节点、回调与 action inbox 不通过 IPC 或共享内存传递**。配置快照只传后端选择，进程管理仍用既有控制 IPC / 信号。切换后端需要新 Master，可通过完整重启或 [二进制热升级](#二进制热升级) 完成。不同 backend 的 reload 会被拒绝，原活跃代和定时器继续运行。同 backend 正常 reload。完整职责与测试方法见[定时器运行时设计](<docs/timer-runtime.md>)。

```rust
use aeg_maia::module::WorkerContext;
use aeg_maia::timer::{TimerError, TimerId};
use std::time::Duration;

// 在模块start/连接回调/tick中调用，模块状态保存ID供quiesce/stop取消。
fn arm(ctx: &WorkerContext) -> Result<TimerId, TimerError> {
    let logger = ctx.logger.clone();
    ctx.timers.schedule_once(Duration::from_millis(250), move |id| {
        let _ = logger.info("my_module", format!("timer fired: {id:?}"));
    })
}
// ctx.timers.reset(id, Duration::from_secs(1))?; // 保留ID，重置截止时间
// ctx.timers.cancel(id);                         // 取消并释放捕获对象
```

| 接口 | 语义 |
| --- | --- |
| `new()` / `default()` / `with_backend(TimerBackend)` / `backend()` | 创建 Wheel 默认或指定后端的私有服务，查询其固定选择；无运行中切换接口 |
| `schedule_once(delay, callback)` / `schedule_at(Instant, callback)` | 单次；截止时间向上取整，零延迟也不在注册时内联调用，已过去且达到量化tick的任务立即可执行 |
| `schedule_interval(interval, callback)` | 首次在一个周期后执行；固定频率、ID不变；零周期报错 |
| `cancel(id) -> bool` | 取消尚未选中执行的回调；已选中的可能仍执行 |
| `reset(id, delay)` / `reset_at(id, Instant)` | 保留回调/ID；周期定时器以新截止时间重启相位，周期不变；非法时间不破坏原任务 |
| `contains(id)` / `len()` / `is_empty()` | 查询尚待执行的任务；已触发的单次ID失效，不复用，其他服务的ID无效 |
| `dispatch(max_callbacks)` | 兼容入口，采用默认维护/耗时预算，返回实际回调数；传0不做工作 |
| `dispatch_with_budget(DispatchBudget)` | 独立设置维护节点数、回调数及软耗时，返回`DispatchStats`计数/积压/忙状态/耗时 |
| `next_timeout(max_wait)` | 返回poll等待时间；到期维护/回调积压时返回0；`ctx.timers`已由core驱动，模块不得自行派发 |
| `shutdown()` | 永久关闭全部clone，丢弃待执行任务并拒绝新增/重置；幂等，不等待已选中回调 |

- **共同精度与 intrusive 存储**：两种后端统一按单调时钟将绝对截止时间向上量化到 1ms，不提前触发；亚毫秒周期向上取整至 1ms，超出 u64 毫秒或 `Instant` 可表示范围返回 `OutOfRange`。`TimerEvent` 直接内嵌 wheel 双链 / RB 链接，`entries` 保存同一事件；链接以稳定 u64 ID 索引，不是裸指针，没有另外 Box 分配的树包装节点。reset 复用同一节点，cancel 无墓碑残留。业务对象仍保存 `TimerId` 负责取消与生命周期，不暴露内部链接供业务修改。
- **算法取舍**：Wheel 是 8 层 × 256 槽、底层 1ms 的时间轮；HashMap 索引配合 intrusive 桶链使插入 / 取消 / 重置为期望 O(1)。位图按占用桶跳跃，不逐毫秒扫描空时间；粗层边界可能产生级联工作。RbTree 是带旋转、颜色与黑高约束的真实红黑树，键为 `(deadline_tick, stable_id)`，缓存最小节点；注册 / 取消 / 重置为 O(log N) 树操作（ID 查找期望 O(1)），最早截止查询 O(1)，没有级联。它不是旧基准里的 Box LLRB，也不是 BTreeMap。复杂度不能代替实际负载与内存测量。
- **双预算与续跑**：Worker core 先处理控制/连接，再以每轮最多 **256 个节点维护单位 + 64 次回调**、**1ms 软总耗时**推进服务，随后运行模块 tick。Wheel 每次降层或到期入 READY 计 1 次维护，同一节点可多次计数；RB 每个 due 节点摘树并入 READY 计 1 次维护，其 O(log N) 删除 / 修复是这个单位内部的工作，不按每次旋转计数。因此二者维护数不能直接当 CPU 加速比。未完成节点保留链接 / 索引，可在轮间取消 / 重置；Wheel 游标不越过未完成维护。两种后端都用已观察时间截点合并周期，避免滞后处理造成追赶。维护与回调预算独立，允许任一计数为 0；`max_duration = Duration::ZERO` 不执行维护 / 回调。
- **派发与延迟**：到期维护、回调或模块可立即继续的工作使下一次 poll 零等待，让业务tick与定时器分轮推进。正常等待保留既有10ms上限，并向上取整到毫秒。软耗时在每次迁移/回调前检查，无法抢占正在执行的回调、析构、锁等待或OS调度；既不保证整次派发硬性小于1ms，也不保证HTTP尾延迟。预算降低连续占用，但会增加定时器过载时的触发延迟和总处理轮数。
- **周期和重入**：自动错过的多个周期合并为一次，下一次排到本轮时间截点之后，避免追赶风暴。下次任务在回调前安装，因此回调可用自身ID取消/重置。显式reset到已到期时间或新增立即任务可在本轮再次执行，但总数仍受budget限制。同截止时间顺序不保证。
- **并发与异常**：可clone到模块线程注册/取消，但不会主动唤醒事件循环，跨线程新任务最多另受 Worker 正常10ms等待影响。回调在派发线程同步执行，不持队列锁；回调和捕获对象析构可重入注册/取消等接口。递归/并发dispatch返回0，不并发运行回调。panic向调用者传播，不毒化队列锁，周期的下次任务仍已安排。
- **生命周期**：QUIT期间继续派发以帮助在途业务排空，定时器本身不延长`is_drained`判定；模块应在quiesce停止周期性新工作，在stop取消自己的定时器。启动失败、运行失败及正常退出均在stop后shutdown；析构也有关闭兜底。丢弃ID不取消任务，丢弃一个service clone不关闭其他clone；回调捕获service强clone形成的引用环需cancel/shutdown解除。

Master 同样使用有界派发，但回调只投递本地 action inbox；dispatch 返回、队列锁与 inbox 锁释放后，主循环才执行启动或终止 worker 等生命周期动作。子进程事件核对完整 slot / generation / incarnation（及 pid）与 `TimerId`，Pending 事件核对 generation 与 `TimerId`，防止陈旧事件作用于新身份。Master 的 poll 等待为 `timers.next_timeout(20ms)`，即既有 20ms 上限与下一定时边界取较小值，并向上取整到毫秒；有到期积压则零等待，不再逐轮全表扫描 child / restart 超时。Pending 提交前仍保留 O(1) `startup_deadline` 硬边界核对，到期 timer 积压未完成时暂缓提交，避免预算使超时建代被误提交。`drain_timeout_ms = 0` 仍表示无限排空，正常优雅退役不建立自动 TERM / KILL 倒计时。

独立事件循环可以显式选择预算；worker业务只使用注册/取消等接口，不自行调用派发：

```rust
use aeg_maia::timer::{DispatchBudget, TimerBackend, TimerService};
use std::time::Duration;
let timers = TimerService::with_backend(TimerBackend::RbTree);
assert_eq!(timers.backend(), TimerBackend::RbTree);
let stats = timers.dispatch_with_budget(DispatchBudget {
    max_maintenance: 256,
    max_callbacks: 64,
    max_duration: Duration::from_millis(1),
});
// stats.maintenance / stats.callbacks / stats.has_pending / stats.busy / stats.elapsed
```

详见[定时器运行时](docs/timer-runtime.md)。旧版时间轮与 Box LLRB 的[维护预算](docs/timer-runtime.md#timer-queues)和[单热点续期](docs/timer-runtime.md#timer-hot-reset)实验单列，生产双后端实测见 [Linux 组件基准](docs/linux-performance.md#linux-components)。

## 核心 TLS 与 HTTP 内部 HTTPS 适配

TCP `Connection` 通过 rustls 支持 TLS 1.2 和 TLS 1.3，握手与密文收发由核心 reactor 驱动。启用 TLS 后，TCP 上的 HTTP/1 和 HTTP/2 分别使用 ALPN `http/1.1` 和 `h2`。HTTP/3 仅通过 UDP 上的 QUIC 使用 TLS 1.3 和 ALPN `h3`。同一监听上的协议共用一套证书配置。在 `[[modules.http.listeners]]` 或 `listen` 内联表中设置 `tls = true` 即可使用 `[modules.http.tls]`。省略 `tls` 时，前者继承模块的 TLS 设置，后者保持明文。含 HTTP 的构建都可以启用 TLS，无需额外模块。证书准备和启动步骤见 [TLS 说明](docs/tls.md#装配与运行)。

master 在配置阶段通过 Core 创建[入站服务端上下文](docs/tls.md#入站上下文的生命周期)和[出站代理客户端上下文](docs/tls.md#出站-tls)。HTTP 声明证书、信任策略和协议。Linux worker 继承本代模板，Windows worker 按快照重建并核对证书和信任根摘要。worker 只在新建 TLS 连接时创建握手实例。上游 Keepalive 命中时沿用同一条 TLS 连接。

核心提供有容量和 TTL 限制的 Session 缓存，HTTP 通过 `[modules.http.tls.session]` 配置，默认按 worker 和代隔离。HTTP 支持[入站 mTLS 和 SNI 通配符](docs/inbound-tls.md)。`client_auth` 支持 `off`、`optional` 和 `required`，启用时需指定 `client_ca_file`。证书选择优先精确名称，其次匹配单层 `*.example.com`。未知或缺失 SNI 可分别配置 fallback 或 reject。`Request.tls` 与 `AccessLog.tls` 共享握手快照，包含 SNI、ALPN、版本、cipher、恢复状态和已验证客户端的证书指纹。

## HTTP 模块

[HTTP 模块 README](modules/http/README.md) 包含[独立构建与最小配置](modules/http/README.md#快速开始)、[架构图](modules/http/README.md#模块架构)、[请求流程图](modules/http/README.md#请求处理流程)和 [HTTP/3 换代时序](modules/http/README.md#换代与排空)。同一个 HTTP 实例可[同时提供明文和 HTTPS](modules/http/README.md#按监听配置独立路由)，也可在同一端口上通过 TCP 提供 HTTP/1 和 HTTP/2，通过 UDP 提供 HTTP/3。默认装配已包含 HTTP，监听由 `[modules.http]` 声明。

| 场景 | 配置与实现 |
| --- | --- |
| <a name="多协议共存与-alpn"></a><a name="http1-传输与限制"></a><a name="启用-http2"></a><a name="启用-http3"></a>协议 | [多协议共存与 ALPN](modules/http/README.md#多协议共存与-alpn) · [HTTP/1 传输与限制](modules/http/README.md#http1-传输与限制) · [启用 HTTP/2](modules/http/README.md#启用-http2) · [启用 HTTP/3](modules/http/README.md#启用-http3) |
| <a name="虚拟主机与独立站点"></a><a name="路由与运行限制"></a><a name="可信入口代理与共享-nat-出口"></a>接入 | [虚拟主机与独立站点](modules/http/README.md#虚拟主机与独立站点) · [路由与运行限制](modules/http/README.md#路由与运行限制) · [可信入口代理与共享 NAT 出口](modules/http/README.md#可信入口代理与共享-nat-出口) |
| <a name="http-资源限额与超时"></a><a name="http2-入站速率限制"></a><a name="http3-入站速率限制"></a>容量 | [HTTP 资源限额与超时](modules/http/README.md#http-资源限额与超时) · [HTTP/2 入站速率限制](modules/http/README.md#http2-入站速率限制) · [HTTP/3 入站速率限制](modules/http/README.md#http3-入站速率限制) |
| <a name="自定义-handler-和流式传输"></a><a name="路由响应缓存"></a><a name="静态文件服务"></a>内容 | [自定义 Handler 和流式传输](modules/http/README.md#自定义-handler-和流式传输) · [动态压缩与预压缩文件](modules/http/README.md#动态压缩与预压缩文件) · [路由响应缓存](modules/http/README.md#路由响应缓存) · [静态文件服务](modules/http/README.md#静态文件服务) |
| <a name="反向代理"></a><a name="请求与响应转发"></a><a name="上游-tls"></a><a name="上游响应超时"></a>代理 | [FastCGI 与 PHP-FPM](modules/http/README.md#fastcgi-与-php-fpm) · [反向代理](modules/http/README.md#反向代理) · [路由级代理配置](modules/http/README.md#路由级代理配置) · [全双工与 trailers](modules/http/README.md#请求与响应转发) · [gRPC](modules/http/README.md#grpc-反向代理) · [上游 TLS](modules/http/README.md#上游-tls) · [上游响应超时](modules/http/README.md#上游响应超时) |
| <a name="命名上游组"></a><a name="负载均衡和健康检查"></a><a name="上游并发与文件描述符"></a><a name="上游连接池"></a>调度 | [命名上游组](modules/http/README.md#命名上游组) · [负载均衡和健康检查](modules/http/README.md#负载均衡和健康检查) · [上游并发与文件描述符](modules/http/README.md#上游并发与文件描述符) · [上游连接池](modules/http/README.md#上游连接池) |
| <a name="websocket-服务端"></a><a name="websocket-反向代理"></a><a name="访问日志与请求-id"></a>会话与日志 | [WebSocket 服务端](modules/http/README.md#websocket-服务端) · [WebSocket 反向代理](modules/http/README.md#websocket-反向代理) · [访问日志与请求 ID](modules/http/README.md#访问日志与请求-id) |

## 日志系统

模块通过 `WorkerContext.logger` 写入日志。master 同步写入，worker 通过进程私有的有界队列批量写入。默认丢弃 `trace` 和 `debug`，将 `info`、`warn`、`error` 输出到 `console`（标准错误）。下面的配置将部分等级同时写入文件。

```toml
[logging]
format = "{timestamp} [{level:<5}] pid={pid} {role} gen={generation} slot={slot} [{target}] {message}"
# 默认目录为系统临时目录下的 maia，取消注释可覆盖。
# directory = "logs"

[logging.outputs]
trace = ["null"]
debug = ["/dev/null"]
info = ["console", "file:maia.log"]
warn = ["file:warn.log"]
error = ["console", "file:error.log"]
```

每个等级是**精确路由**，不隐含继承到其他等级的输出；数组支持同时输出到多处。空数组也会静音，null、/dev/null、dev/null均表示直接丢弃（不真正打开设备文件，Windows也适用）。缺省字段保留默认值。file:PATH以追加方式打开，不截断已有文件；file只能指向普通文件，不能与PID或当前配置文件指向同一个文件。

Windows 的 PID 和日志路径使用普通相对路径或完整绝对路径，拒绝盘符相对路径、无盘符根路径、设备命名空间、命名管道、保留设备名（如 `NUL.log`）和备用数据流。

文件日志的默认目录为std::env::temp_dir()/maia（例如Linux通常为/tmp/maia，Windows通常为%TEMP%\maia）。logging.directory可显式覆盖此目录；相对directory以**启动工作目录**为基准，directory="."可保留原先按工作目录解析文件名的行为。file:后的相对路径以directory为基准，绝对路径直接使用、不受directory影响。比如file:nested/app.log默认写入系统临时目录下maia/nested/app.log，directory="logs"时则写入启动工作目录下logs/nested/app.log。master打开文件前会**自动递归创建父目录**；仅console/null或空路由不会创建日志目录。Unix上新目录使用0700再受umask约束，不改变既有目录权限；目录创建/文件打开失败会报错，不会悄悄改写到另一个目录。

format支持{timestamp}（UTC ISO 8601毫秒）、{unix_ms}、{level}、{pid}、{role}、{generation}、{slot}、{target}、{message}。PID在记录时获取，不误用fork前的master PID；无generation/slot时显示“-”。用{{和}}输出花括号，用:<N、:>N、:^N控制左/右/居中对齐（宽度1..128），例如{level:<5}。格式保持单行，禁止字面控制字符；动态字段中的控制字符转义。模板上限4096字节，单条记录（含换行）也限制4096字节，超长内容按UTF-8边界截断。

### 统一变量系统与内置 Logging

Logging 是 core 内置服务，不是可选业务 crate，无需在计划、模块元数据或 Registry 中显式注册，也不依赖 HTTP/Echo。所有字段（包括timestamp、level、pid等日志元数据）都在同一个variables::Registry中登记并由同一个resolve接口求值，不再使用任意占位符或日志私有的变量定义/求值旁路；绑定值仅是运行期上下文数据。

配置阶段先注册 core 内置变量，再按业务顺序调用全部 `register_variables` 注册名字/动态 getter；**冻结同一份变量快照之后**，统一验证 Logging 模板和各业务模块的 `validate_variables` 消费者。业务 provider 可以晚于 consumer 注册，不需为了日志调整装配顺序。check 和 reload 校验均拒绝未知变量、重名或非法名字，但**不调用getter、不创建日志目录或文件**。check_with_variables保留这次校验得到的同一份不可变快照，master用它准备logger；Linux worker 继承选中代的注册表和句柄。Windows worker 根据配置快照重新注册变量，复制 master 的日志句柄并核对文件身份。两者均不通过 IPC 传函数或请求数据。

业务模块变量机制示意（这里只展示声明，不是HTTP协议实现；实际HTTP服务由 `maia_module_http::register` 注册，不要再同时注册下面的同名示例模块）：

```rust
use aeg_maia::{config::Config, module::{Module, WorkerContext}, variables::{RegistryBuilder, Scope}};
use std::borrow::Cow;

struct RequestFields { host: String, id: String, path: String }
struct HttpModule;
impl Module for HttpModule {
    fn name(&self) -> &str { "http" }
    fn register_variables(&self, _: &Config, variables: &mut RegistryBuilder) -> Result<(), String> {
        for (name, field) in [("http_host", 0), ("request_id", 1), ("path", 2)] {
            variables.register(name, move |context| {
                let Some(request) = context.get::<RequestFields>() else { return Ok(None); };
                let value = match field {
                    0 => &request.host, 1 => &request.id, _ => &request.path,
                };
                Ok(Some(Cow::Borrowed(value.as_str())))
            })?;
        }
        Ok(())
    }
}

fn request_finished(ctx: &WorkerContext, request: &RequestFields) -> std::io::Result<()> {
    let scope = Scope::new().with_data(request);
    ctx.logger.info_with_context("http", "request completed", &scope)
}
```

业务 crate 的注册入口只注册业务模块，Logging 自动可用。前置工具负责生成调用这些入口的应用；手动调用 core API 时，同样不注册日志服务：

```rust
let mut modules = aeg_maia::module::Registry::new();
modules.register(std::sync::Arc::new(HttpModule))?;
```

上述HTTP模块注册后，可直接配置：

```toml
[logging]
format = "{timestamp} [{level:<5}] [{target}] {message} id={request_id} host={http_host} path={path}"
```

- names区分大小写、ASCII [A-Za-z_][A-Za-z0-9_]*、长度1..64字节。全局重名直接报错；冻结后的Registry没有注册API。
- 未注册变量是配置错误；已注册但当前运行上下文无数据时才显示“-”，显式空字符串保留为空。对齐、单行转义和4096字节上限保持不变。
- getter只在运行阶段、且模板实际引用时调用；禁用等级不求值。同一条记录重复出现的变量只求值一次，新记录重新取值。provider Err/panic导致本条渲染失败，不把错误当成空值；module可处理io::Error，core的report仍使用非递归stderr紧急诊断。
- Scope借用业务对象或普通名字/值；Context/getter通用，不引用Logging，其他消费者也可用ctx.variables.resolve。getter应快速、无日志递归、无阻塞IO，不捕获活跃请求/持锁状态，不能在配置注册阶段执行。
- register_readonly用于只读变量。Logging注册的元数据都是只读；字段便利接口with_fields、*_with_fields保留，但只是统一变量上下文适配器：名字必须已注册，不能覆盖只读变量；最多64绑定/64单条值，同数组内不允许重复。优先级为显式记录值 > 绑定值 > 动态getter > 已注册缺省“-”。
- Registry、getter、Scope、请求对象与logger上下文全部为进程私有。换代成功后新worker/master使用新快照，旧worker继续旧快照；失败回滚不修改活跃代。共享区仍只有业务bytes/原子/锁，不存普通Rust容器。
- 独立 `Logger::open` 仅提供 Logging 内置变量；自定义 provider 需由调用方构建完整变量 Registry，再用 `open_with_variables`。应用 `run` / `check` 自动准备内置日志服务。配置沿用顶层 `[logging]`，不使用 `[modules.logging]`；保留名 `logging` 不能用于业务模块。

### 业务模块提供的变量

变量由编入应用的 [HTTP](modules/http/src/lib.rs) 和 [Echo](modules/echo/src/lib.rs) 注册。未注册的名字会导致 `check` 失败。已注册但缺少当前上下文时显示 `-`，例如 Echo 日志中的 HTTP 请求字段。

| 上下文 | 日志模板可引用的名字 |
| --- | --- |
| HTTP 请求 | `http_method`、`http_host`、`http_status`、`request_id`、`path`、`uri`、`request_url` |
| HTTP 耗时（秒，三位小数） | `request_time`、`upstream_response_time` |
| 客户端与连接地址 | `client_ip`、`remote_addr`、`peer_addr`、`remote_port`、`server_addr`、`server_port` |
| HTTP 的 TLS 握手 | `tls_server_name`、`tls_alpn`、`tls_version`、`tls_cipher_suite`、`tls_resumed`、`tls_client_cert_sha256` |
| Echo 监听 | `listener` |

`{client_ip}` 是本次请求用于限额的 IP。`{peer_addr}` 记录连接来源地址和端口，`{server_addr}`、`{server_port}` 记录 TCP 目的 IP 和端口。启用 [PROXY protocol](docs/proxy-protocol.md) 后先按协议头替换连接地址，再处理 HTTP 转发头。代理转发头的生效条件、路径改写和查询串策略见 [HTTP 访问日志](modules/http/README.md#访问日志与请求-id)。


### 普通日志调用

```rust
// 在Module生命周期/连接回调内，target使用模块名。
let _ = ctx.logger.info(self.name(), format_args!("started generation={}", ctx.generation));
let _ = ctx.logger.warn(self.name(), "connection limit reached");
// 方法返回io::Result<()>，模块可自行处理输出错误，不必忽略。
```

Logger 可克隆并跨模块线程使用。`enabled(Level)` 可避免为禁用的等级构造消息。配置和句柄由进程私有，master 在创建 worker 前打开文件，Linux worker 继承对应代的句柄，Windows worker 复制对应代的句柄。master 和独立创建的 Logger 同步写入，尝试全部目标并返回首个写入错误。慢设备仍会阻塞这些同步调用。

启用输出的 worker 在 fork 后启动一个写入线程。调用线程在锁外求值变量并渲染单条记录，队列只接收已渲染的文本。每个 worker 的队列容量由 `[logging]` 下的 `worker_queue_records` 控制，范围为 1–65536，默认 1024 条。写入线程按 FIFO 合并连续同等级记录，不等待凑满，不拆分单条记录。该等级只写普通文件时，每批最多 64 KiB 或 1024 条。含控制台输出的等级和紧急输出仍限制在每批 4096 字节或 64 条。

可按单个 worker 的峰值日志条数每秒乘以要吸收的写入停顿秒数估算队列容量，再为负载不均留出余量。例如每秒 5 万条、停顿 0.5 秒需要至少 25000 条。设置 `worker_queue_records = 32768` 时，每个 worker 满队列最多容纳 128 MiB 日志正文，另计字符串分配、队列槽位及写入批次的内存。换代时新旧 worker 的队列各自占用内存。增大队列只能吸收短时波动，长期吞吐仍受存储写入速度限制。

默认队列满时立即丢弃新记录并返回 `WouldBlock`。若允许请求在日志积压时变慢，可在 `[logging]` 下设置 `worker_queue_wait_ms`（0–1000，默认 0）。非零时，提交普通日志的线程在队满时等待写入线程取走一批，最长等待指定毫秒数。超时后仍然丢弃并计数，直至写入线程再次取走记录前，后续满队列提交直接失败。紧急诊断永不等待。**等待会暂停调用线程处理请求和控制消息**，一次请求可能写多条日志，请按延迟预算选择。

入队成功不代表写入成功。`Logger::dropped_records()` 统计满队列丢弃条数，`failed_batches()` 统计至少一个目标写入失败的批次数。worker 正常退出时最多等待 1 秒排空。若发生过队列溢出，写入线程排空后尝试向标准错误输出一次丢弃总数。超时或强制退出可能丢失未写完的记录和汇总。不保证跨进程或跨文件顺序、网络文件系统上的记录原子性或 fsync 持久性。

手动 reload 同时更新日志配置：候选代先验证模板并预打开新输出，失败保留活跃代及原日志；成功promotion后master切换，新的worker使用新配置，旧代排空仍保留旧日志快照。Linux 新 worker 会关闭不属于自身日志快照的继承 fd，避免多次换代积累无用日志句柄。check校验语法/模板及变量注册关系，不求值getter、不创建日志文件或目录，因此不保证输出路径在运行时可打开。失败换代可能留下已创建的日志目录/空文件，不会删除它们以免误删其他进程的数据。

### 日志轮转与 reopen

省略轮转配置时，日志持续追加，自动轮转和压缩均关闭。[主配置](examples/maia.toml)默认每天午夜轮转并分批压缩。要改成每天凌晨 02:30 轮转，可使用以下设置。

```toml
[logging.rotation]
daily_at = "02:30"
compress = true
# keep = 7
```

`daily_at` 使用带引号的 24 小时制 `HH:MM` 或 `HH:MM:SS`，设置后即可启用每日轮转。`daily = true` 单独使用时仍在午夜轮转，同时配置 `daily_at` 时以指定时刻为准。

需要更灵活的计划时，可在同一张表中设置 `cron`。只按 cron 轮转时，省略 `daily` 和 `daily_at`。以下示例每 6 小时轮转一次。

```toml
[logging.rotation]
cron = "0 */6 * * *"
compress = true
```

| cron 表达式 | 本地触发时间 |
| --- | --- |
| `*/15 * * * *` | 每小时的 00、15、30、45 分 |
| `30 2 * * MON-FRI` | 周一至周五 02:30 |
| `0 1,13 1 * *` | 每月 1 日的 01:00 和 13:00 |

表达式依次为分（0–59）、时（0–23）、日（1–31）、月（1–12）、星期（0–7，0 和 7 都代表周日）。每个字段可用 `*`、单值、逗号列表、递增闭区间、`*/n` 或 `a-b/n` 步长。月份和星期可用不区分大小写的英文三字母缩写。日和星期都指定且都不以 `*` 开头时，任一匹配即可，否则两项都要匹配。cron 按分钟触发，限五个字段、256 字节。`check` 和 reload 会拒绝非法时间及无法命中任何日期的表达式。

- 每日计划和 cron 可组合，任一时刻到达即轮转，重叠时只切一次。master 使用进程本地时区，容器中请确认该时区。`{timestamp}` 仍输出 UTC。发生时钟前跳或停顿时，错过的多个时刻合并补转一次。运行期间时钟回拨不会重复处理同一时刻。空文件到期只更新下次轮转时间。
- 首次接管非空文件时，master 在启动 worker 前读取修改时间。若从该时间到成功激活期间已跨过计划时刻，补转一次。启动期间的记录可能写入旧文件。时间检查和多进程切换均有延迟，触发时刻附近的记录可能出现在相邻的文件中。
- 对同一文件执行 reopen 或保留原计划的 reload 会保留下一次轮转时间。reload 更换时间计划时，新计划从准备时开始计算。旧计划已到期但仍在等待句柄切换的非空文件，只要继续使用时间计划，就会补转一次。
- 热升级时，旧 master 在交接前检查已到期的轮转，随后暂停切换。启用每日或 cron 轮转时，旧 master 会在监听交接前按文件身份发送下一次轮转时间（升级扩展帧 13）。新 master 对同一文件、同一计划沿用该时间，激活后处理交接期间到期的轮转。请保持两端本地时区一致。旧版本未发送该帧时，新 master 依靠交接前采样的修改时间，无法还原旧进程在时钟回拨前已执行的轮转。若接管程序不支持该帧，则会在激活前拒绝交接。
- 还可设置正整数 `interval_secs` 或 `max_bytes`。前者从本代激活、成功 reopen 或该文件最近一次轮转开始计算经过的秒数。多个条件并用时任一满足即轮转，一天可以轮转多次。启用 `compress` 或设置正整数 `keep` 时至少需要一个触发条件。省略 `keep` 会保留全部归档。多个等级共享同一文件时只轮转一次。
- master 只轮转非空文件。仅按时间轮转时约每秒检查一次。启用大小轮转时，master 根据文件最近的增长速度在 4–20 ms 之间安排下一次检查。检查间隔、系统调度、磁盘延迟和 worker 确认耗时都会影响实际文件大小。`max_bytes` 是轮转触发值，不保证文件大小上限。独立创建的 `Logger` 不运行调度器。
- 归档位于原目录，命名为 `原文件名.maia-20位Unix纳秒-10位PID`，启用压缩时追加 `.gz`。请为归档和临时文件保留该命名空间，避免其他进程改写或截断它们。使用可信、支持硬链接和同目录原子替换的本地文件系统，直接配置普通文件路径。
- Linux 为运行中的日志持有共享 `flock`，跳过多硬链接文件。自动轮转使用 `renameat2(RENAME_EXCHANGE)` 原子交换文件名。文件系统不支持交换时，master 报警并继续写原文件。新建的轮转文件和压缩文件在 Linux 上使用 `0600` 并受 umask 约束。
- master 先切换文件，再通知共享该路径的 worker，包括本 master 下正在排空的旧代。未写出的队列记录可能进入新文件。worker 无法接收新句柄时保留原句柄，master 报警并每秒重试。本批文件全部确认或相应进程退出后才开始归档处理和下一轮切换。
- 热升级提交后，新 master 按计划轮转。旧 master 和它的 worker 可以继续向原文件写入直到排空。仍有写入者的原文不会被压缩或删除，排队的压缩任务每秒重试，其他文件可先压缩。Linux 压缩或删除原文前还会短暂申请并立即释放只读文件租约，检查没有持共享锁的旧版写入者。若文件系统不支持租约或权限不足，保留原文。Windows 通过共享模式排除写句柄。
- master 一次只压缩一个文件，每批最多读取 64 KiB，批次之间至少间隔 4 ms，慢批次结束后再等待该批耗时的 5 倍。每写出约 4 MiB 和发布前同步压缩数据，完整发布 gzip 后才移除原文。压缩失败或停机中断时保留原文。
- 后续轮转无需等待 gzip 完成。每个 master 最多跟踪 32 个压缩任务（含正在处理的一份），仅当前任务打开文件。队列满时新归档保留原文，不自动补压，master 每分钟至多告警一次。
- `keep` 在切换确认后生效。master 分批扫描目录，按文件名顺序清理超出 `keep` 的归档。原文与对应的 gzip 合计一份。过期时取消相关压缩任务并清理临时文件，仍有写入者的文件留待后续清理。时钟回拨后，时间戳晚于本轮扫描起点的归档暂不计入份数，避免新文件被当成旧文件删除。

高并发时请按未压缩的写入量规划空间和保留时长。若持续写入 300 MiB/s，每天会产生约 24.7 TiB 原文。按当前限速，单个 master 每秒最多处理约 15.6 MiB 压缩输入，长期持续高速写入会产生积压。若同时设置 100 MiB 触发值和 `keep = 7`，7 份归档约覆盖 2.3 秒，归档可能在完成压缩前就已过期。请按保留需求配置份数，并为活跃文件、压缩临时文件和延迟清理预留空间。省略 `keep` 时磁盘用量会持续增长。参见 [Linux 日志实测](docs/benchmarks/linux/logging.md)。

使用外部工具轮转时，先将日志改名，再执行以下命令。建议同一文件只选一种轮转方式。

```sh
aeg-maia -s reopen -p aeg-maia.pid
```

Linux 发送 `SIGUSR2`，Windows 触发独立命名事件。命令异步返回。master 按已加载的路径预打开全部文件并校验文件身份，缺少的文件会新建。打开或校验失败时保留原句柄并向标准错误报告。成功后，master 将新句柄交给各代 worker，收到全部确认或相应进程退出后记录 `master: reopened N log files`（info）。相邻请求可能合并。热升级时，新 master 还会等待直接前任退出。请在看到完成记录且所有旧 master 都退出后再压缩或删除外部改名的文件。若命令送达时旧 master 已开始停机，请向新 master 重发。该命令不解析 TOML、不执行换代，也不压缩外部归档。修改模板或轮转策略请使用 `-s reload`。

## IPC 与内存

调试 Core 时，可查阅[控制消息与 Linux 平台接口](docs/core-ipc-api.md)中的消息编号、描述符约定和本地收发示例。编写业务模块时，使用 [Worker 之间的消息接口](docs/core-worker-api.md#跨-worker-消息与控制-ipc)。

### 通信 fd

本节介绍 Linux 的描述符和信号机制。Windows 的对应机制见 [Windows 运行方式](#windows-运行方式)。两端都使用 v11 控制帧和独立的 peer 数据协议。每个 master 和它启动的 worker 须使用同一版本。新旧 master 之间使用独立的[二进制热升级协议](#二进制热升级)，各自与本代 worker 通信。Rust 调用方需删除 `ProcessConfig` 字面量里的 `listen` 字段。直接用结构体字面量构造 `LogConfig`、`LogRotation`、`AccessLog`、`TlsContextSpec`、`HttpTlsConfig` 或 `TlsHandshakeInfo` 的调用方需补齐新增字段或沿用默认值。

worker 在 epoll 报告控制通道就绪后才接收消息，每轮优先处理最多 64 帧，剩余帧由水平触发事件继续唤醒。Linux 的 `Channel::recv` 每个接收线程复用一组 256 KiB 帧缓冲和辅助数据缓冲，同一线程上的多个通道共用这组缓冲。

master 与 worker 使用非阻塞 Unix SOCK_SEQPACKET socketpair 和 epoll。外部配置仍为 TOML。[控制协议 v11](src/ipc.rs) 使用 20 字节小端头（magic、version、kind、payload_len、fd_count、保留位），头与 payload 合计最多 256 KiB。Init 配置快照在 `workers` 之后用一个小端 u64 编码 `network_event_batch`，随后编码 CPU 亲和性、可选身份和六项可选进程限额。限额之后紧接 `pid_file`，监听地址随各模块配置传递。快照保留定时器后端标记，并按顺序用两个小端 u64 编码 `shared_bytes` 和 `region_bytes`。`UdpOwnership(bool)` 控制帧使用类型 10，载荷为一个字节，0 收回、1 授予全部 UDP 接收权。`UdpRelease(indices)` 使用类型 11，传递严格递增的监听索引，worker 释放对应队列的接收权后原样回执。若优雅停机与接收权交接重叠，类型 12 的 `QuitAwaitUdp` 要求已提交的新接收方先停止接纳请求，等旧代释放监听后只为旧 QUIC 流转交数据。类型 13 的 `UdpGrant(indices)` 可提前授予部分已完成交接的队列。以上消息均不携带 FD。Init 在日志输出列表后依次编码大小阈值、时间间隔、单字节的 `daily` 开关、可选字符串 `daily_at` 和 `cron`、保留份数和压缩开关。两项可选字符串各以 0 或 1 标记是否存在，存在时紧跟小端 u32 字节数及 UTF-8 内容。随后用小端 u32 编码 `logging.worker_queue_records`，再用小端 u64 编码 `logging.worker_queue_wait_ms`。Linux 的 `ReopenLog`（类型 14）按文件首次出现的顺序传递索引和一个 `SCM_RIGHTS` 描述符。Windows 的 `ReopenHandle`（类型 15）携带索引、master PID、句柄值和文件身份。worker 使用 `LogReopened`（类型 16）确认结果。二进制升级使用 `PrepareUpgrade`（类型 22）准备监听，提交后再用 `Activate` 开始接收。共享映射由 fork 继承。控制帧不传递映射内容、定时器对象、TimerId、节点或回调。

协议分别编码固定宽度整数、布尔和枚举标记、带长度前缀的 UTF-8 字符串、路径及有界递归 TOML 值。模块配置保留整数、浮点和日期时间等类型，拒绝 nan 和 inf，编码不依赖 Rust 结构体布局、指针或主机字长。单集合最多 4096 项，整帧 TOML 最多 8192 个节点，嵌套深度最多 32 层，超限直接报错。

InitFrame/WorkerIdentity、RemovePeerFrame/PeerKey、FailureFrame 和 FrameHeader 封装相关字段。解码拒绝错误的 magic、版本或类型、非零保留位、异常长度、尾随字节、无效 UTF-8、过深嵌套、重复键和错误的 FD 声明。Linux 上类型 14、19 和 21 各携带一个 FD，其余控制消息（包括 AddPeer 和 PrepareUpgrade）必须携带 0 个 FD。Channel 核验实际收到的 FD 数，遇到解码、截断或数量错误就释放 OwnedFd。Linux worker 因描述符耗尽未收到新日志 FD 时保留原文件并请求重试。旧版控制帧及旧 JSON 帧都会被拒绝。

worker 在 fork 后从 master 继承 peer 身份快照和各槽位最近一次确认退出的启动序号，运行中通过不带 FD 的 AddPeer/RemovePeer 更新目录。`WorkerContext::incarnation` 标识本次启动，`PeerDirectory::reaped()` 只记录 master 确认的退出。单凭 peer 目录中没有某个身份，无法判断它已退出。每个worker仅保留自己的master-worker控制端，不建立两两socketpair网格，也不借用其他worker的channel。退出/补拉通知带incarnation，避免slot复用后的旧通知误删新身份；peer目录仍覆盖活跃代与排空代。核心管理控制fd与跨worker共享监听fd；连接fd由worker侧Acceptor接受或Connector主动创建，再交给模块安全I/O包装。业务不直接调用raw socket接口，master不是所有网络FD的创建者。

PeerDirectory 只提供身份元数据，直接业务消息由 `WorkerContext::peer_transport` 提供。每个 worker 独占一个非阻塞 Unix datagram 抽象地址邮箱，地址包含每个 master 的随机命名空间及 slot/incarnation。master 在 fork 前创建本次邮箱，fork 后关闭自己的副本。发送方直接投递目标 worker 的邮箱，master 不转发、不接收业务 payload。worker 将邮箱接入自己的 epoll，每个 worker 只额外持有一个数据邮箱 FD。控制帧出站遇到 WouldBlock 时排队重试。peer 身份更新使用控制协议 v11，不携带 FD。**peer 业务数据帧的独立协议保持不变**。底层 Channel 保留通过 sendmsg 辅助数据 SCM_RIGHTS 传递 FD 的能力。
master 对每个 worker 的待发控制队列同时限制为 1024 帧及 1MiB 编码字节（含帧头）。正常背压保留队首和 FIFO；触限前先尝试发送并重检预算，避免把批量拓扑更新误判为拥塞。真实背压下仍超过任一上限则记录原因、清理该队列并 SIGKILL 不可达 worker，等待 waitpid 后按原补拉/退役策略处理，不静默跳过生命周期消息，也不停止其他 worker。该限制不改变 worker 间直连业务消息的独立数据通道。

模块调用`ctx.peer_transport.try_send(&target, module_name, payload)`，由目标模块的`Module::on_peer_message(PeerMessage, &WorkerContext)`处理；`PeerMessage.sender`给出经检查的源身份。应从当前`ctx.peers.peers()`选择完整目标，不要只保存slot：补拉或跨代后，陈旧身份不能静默投递给新进程。数据帧独立于控制帧，携带完整源/目标身份和模块名；Linux接收端核对内核SCM_CREDENTIALS中的发送PID、当前peer目录及目标身份。未知/失效源、错误目标、畸形或截断帧及意外传入FD会被拒绝；意外FD被关闭。

单条payload最多`peer::MAX_PEER_PAYLOAD`（16KiB），模块名最多256个UTF-8字节。发送是原子、非阻塞的，不建立隐式用户态队列：WouldBlock时由模块保存有界待发送状态并在后续tick重试，不要让它作为tick错误退出整个worker。成功仅表示本地内核接收该数据报，不保证对方已执行回调或业务成功；接收方退出、peer拓扑与数据到达顺序等可能导致消息无法处理。业务需要ACK、超时、幂等或重试时自行定义，不提供持久化、恰好一次或自动RPC。每轮最多处理16条数据消息，先处理控制消息，避免业务邮箱持续繁忙饿死生命周期。

peer回调在排空期间仍可执行，模块应停止发起不必要的新请求，但保留在途回复所需资源；通过`is_drained`计入未完成peer任务，并在stop中终止自己的线程/重试队列。默认回调拒绝消息；回调返回错误仅记录该消息失败，不直接终止worker。事件总线仍只在单个worker内同步发布，不是此跨worker数据通道的替代品。

每次建代在fork前保守预检RLIMIT_NOFILE，低限额时拒绝候选代并保留活跃代。上限256 worker是配置校验边界，不承诺任意nofile下均可并存多代；master的峰值还包括各worker的控制端和fork前临时复制的listener fd，但不再有peer fd复制。部署时应随worker数量、监听数及draining上限提高nofile。

这些是同一应用内的可信worker，不是互不信任插件间的安全边界。数据邮箱检查内核PID和worker身份以排除陈旧/无关来源，但不声称隔离同进程内的恶意Rust模块；也没有加密或业务授权。控制通道本身不提供模块级消息鉴权。

### 私有内存池

BufferPool 在 worker 启动后创建，不在 master 建带锁缓存。2次幂分桶，RAII 归还时清零整个桶，限制**空闲缓存字节**并周期清理过期项。默认8MiB缓存、30秒 idle；缓存不是内存预算，不限制业务分配及正在使用的缓冲。回收将内存归还分配器，但分配器可能保留页，**不保证 RSS 立即下降**。

### 跨代共享区

Linux master 在首次 fork 前创建禁止调整大小的 memfd，以 `MAP_SHARED` 映射并在升级时传递文件描述符。Windows master 创建命名文件映射，交接时传递映射和互斥量的原命名空间。**补拉、reload 和兼容二进制升级的所有 worker 共用同一块映射**，包括正在排空的旧代。完整重启会创建新映射。

模块通过 `Module::shared_zones` 声明 `ZoneSpec`，Registry 为名称添加 `module::` 前缀。原 `Module::shared_regions` 和 `RegionSpec { name, bytes }` 仍可声明单分片原始区。Worker 通过 `ctx.shared.region("module::name")` 挂接。名称、顺序、容量、版本、分片参数和键语义在 Master 生命周期内固定。详见[布局、恢复、模块示例与迁移说明](docs/shared-memory.md)。

```toml
[memory]
shared_bytes = 1048576
region_bytes = 1048576
```

| 参数 | 默认值 | 用途 |
| --- | --- | --- |
| `shared_bytes` | 1 MiB | 映射的基础空间，至少 4096 字节，包括 Accept Mutex 和原子计数槽。 |
| `region_bytes` | 1 MiB | 所有模块的具名区域共用的额外预算，包括区域头、分片锁、状态和对齐开销。只在没有具名区域时才可设为 0。 |

映射大小包含 `shared_bytes`、具名区域所需的额外空间和 Core 单独预留的[进程退出目录及统计槽](docs/shared-memory.md#布局与偏移)（约 2 MiB）。Linux 和 Windows 的 `check`、启动和 reload 都会检查布局。任一参数变更都需要完整重启。旧配置中的 `generation_shared_bytes` 仍可作为 `region_bytes` 的别名，两者请只写一个。升级时请按下述容量要求核对旧值。

#### HTTP 容量规划

HTTP 在首次启动时预留准入表 `http::admission`、上游池 `http::upstream_pool`、缓存失效计数器 `http::cache_epochs` 和共享缓存区 `http::cache_hot`。即使最初没有监听或未启用缓存，这四个区域也会占用 `region_bytes`。新共享缓存区为并发回源和兼容 reload 保留响应，默认上游池容量从 384 KiB 调整为 256 KiB。布局变更需要完整重启，升级前请按[容量公式和跨代占用](modules/http/README.md#http-容量规划)重新核对预算。

### 共享区访问与恢复

[共享内存接口](docs/core-shared-api.md) 支持原始字节、固定原子区和按分片分配的 [Slab](docs/core-shared-slab.md)。[可选容器](docs/core-shared-containers.md) 包括 Counter、Bitmap、Dict、Queue、RingBuffer 和 RBTree。Core 不决定过期、淘汰或覆盖策略。原子槽仍支持顺序一致的 `load`、`store` 和 `fetch_add`。Echo 使用原子计数器，HTTP 准入表和上游池保留自定义布局。

Linux 使用进程共享 robust mutex，Windows 使用内核互斥量。获取锁不会阻塞等待，原始守卫只通过有界复制或 `with_bytes` 闭包提供字节访问。自定义布局在持有者死亡后须验证或修复，再调用 `make_consistent`。未恢复就释放会永久隔离对应分片。Master 不根据退出通知、PID 或超时强制清锁。业务可用 `begin_update` 和 `commit_update` 标记中断写入。提示值 `region_hint` 只供估算，增额必须在锁内复核。持有守卫的进程不得 fork，其他进程持锁不妨碍 Master 创建新代。

**从不支持热升级的版本迁移时，需完整重启并重新检查容量。** 每个 Zone 需要额外的 96 字节头和每片 8 字节状态，另计锁和填充。保留旧程序和配置供回滚。详见[升级步骤](docs/shared-memory.md#迁移与回滚)和[Linux 分片微基准与 HTTP 对照](docs/benchmarks/shared-memory/README.md)。

## 验证

### 独立工程测试

根 Cargo 清单只面向 core。`cargo test` 不会自动测试独立业务 crate 或构建应用。默认目标包括 Linux 和 Windows 的 `peer_runtime`、`timer_runtime` 和 [`udp_upgrade`](tests/udp_upgrade.rs)。这些测试自带 Probe，在真实进程中运行。需要装配产物的回归由 `runtime-tests` 测试 feature 启用。

```sh
cargo test --locked --all-targets
cargo test --locked --doc
cargo test --locked --manifest-path modules/http/Cargo.toml
cargo test --locked --manifest-path modules/echo/Cargo.toml
cargo test --locked --manifest-path modules/stream/Cargo.toml
cargo test --locked --manifest-path modules/acme/Cargo.toml
cargo test --locked --manifest-path tools/maia-build/Cargo.toml
```

需要验证证书签发和续期时，再按 [ACME 本地验证](modules/acme/README.md#本地验证)装配程序并运行回环 CA 测试。

### Linux 运行期测试

Linux 上的完整运行期测试需要默认装配、HTTPS 装配、Stream 装配、`openssl` 和 `curl`。常规测试包含 HTTP/2 明文、ALPN、代理和二进制热升级回归。启用 `quic-client` 后还覆盖 [HTTP/3 多 worker 分流与换代](tests/https_runtime/quic_workers.rs)和[HTTP/3 入站 mTLS](tests/https_runtime/inbound_tls.rs)。[HTTP/3 热升级测试](tests/https_runtime/upgrade.rs) 使用 Maia 的 HTTP/3 上游客户端验证在途上传和下载。另有独立的 curl 互操作测试，需要 curl 支持 HTTP/3。

```sh
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/https.toml --output-dir target/assembled/http-tls --release
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/stream.toml --output-dir target/assembled/stream --release
export AEG_MAIA_STREAM_TEST_BIN="$PWD/target/assembled/stream/target/release/aeg-maia"
export AEG_MAIA_TEST_BIN="$PWD/target/assembled/default/target/release/aeg-maia"
export AEG_MAIA_TLS_TEST_BIN="$PWD/target/assembled/http-tls/target/release/aeg-maia"
cargo test --locked --all-features --all-targets
```

#### 热升级专项回归

沿用上述环境变量，分别运行 UDP 交接、二进制升级和[日志轮转升级](tests/runtime/log_upgrade.rs)。`binary_upgrade` 过滤器会漏掉日志测试，最后一条命令单独验证长时间没有写入的日志不会误轮转，以及连续两次升级时仍能追踪最早的写入者。

```sh
cargo test --locked --test udp_upgrade
cargo test --locked --features runtime-tests --test runtime --test https_runtime binary_upgrade
cargo test --locked --features runtime-tests --test runtime log_upgrade::
```

#### Linux 降权与受限文件

以下两项默认标记为 `#[ignore]`。在隔离的 Linux 测试容器中以 root 运行，确保允许设置附加组、UID 和 GID，并能读取 `/proc`。先在容器中按[运行期测试](#linux-运行期测试)准备默认与 HTTPS 装配，设置两者的绝对路径 `AEG_MAIA_TEST_BIN`、`AEG_MAIA_TLS_TEST_BIN`。

```sh
cargo test --locked --features runtime-tests --test runtime -- --ignored --exact worker_policy::privileged_master_keeps_control_after_credential_drop_and_worker_restart
cargo test --locked --features runtime-tests --test https_runtime -- --ignored --exact inbound_tls::unprivileged_worker_uses_root_only_mtls_files_and_logs
```

每条命令应分别显示 `1 passed`。[第一项](tests/runtime/worker_policy.rs)检查 master 保留控制权限，worker 降权后和崩溃补拉后都遵守身份与资源限制。[第二项](tests/https_runtime/inbound_tls.rs)检查降权 worker 使用 master 准备的 mTLS 证书与日志文件，并验证信任根重载和日志重开。

#### 其他协议回归

```sh
# curl --version 显示 HTTP3 时，单独运行 HTTP/3 证书验证、重载、大文件下载和上游提前响应测试
cargo test --features runtime-tests --test https_runtime http3_verified_reload -- --ignored

# 可选，当前 Python 环境需安装 grpcio，openssl req 需支持 -addext
# 验证 gRPC 明文与双端 TLS 的四种调用模式、取消和 Trailers-Only
python3 tests/common/grpc_proxy.py

# 可选，用独立 Go 上游和客户端验证 HTTP/2 和 HTTP/3 反代、双向流、trailers 和并发复用
go build -C tools/http-load -mod=readonly -o ../../target/proxy-origin ../../tests/common/proxy_origin.go
cargo test --locked --features runtime-tests --test https_runtime multiplexed_proxy -- --include-ignored --nocapture

# 可选，用独立 Go 客户端和上游验证 HTTP/3 WebSocket 回显、跨版本反代、握手拒绝和双向数据
mkdir -p target/ws-run
go build -C tools/http-load -mod=readonly -o ../../target/ws-run/ws-connect ../../tests/common/websocket_connect.go
cargo test --locked --features runtime-tests --test https_runtime websocket_connect -- --ignored --nocapture

# 可选，单 worker 回环对照默认设置与关闭 TCP_NODELAY 时每批 1、2、16 个请求的延迟中位数
cargo test --release --features runtime-tests --test http_runtime small_response_pipeline_latency -- --ignored --nocapture
```

### Windows 原生测试

在 Windows 上运行 PowerShell，先构建默认和 Stream 装配，验证进程换代、IPC、崩溃恢复、共享限额、代理、静态文件、TLS、HTTP/2 和 [TCP](tests/windows_runtime/upgrade.rs)、[UDP](tests/udp_upgrade.rs)、[HTTP/3](tests/windows_runtime/quic_upgrade.rs) 热升级。若另行构建了 HTTPS 装配，可设置 `AEG_MAIA_TLS_TEST_BIN` 指向它，以验证不同模块组合间的接管。

```powershell
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/stream.toml --output-dir target/assembled/stream --release
$env:AEG_MAIA_STREAM_TEST_BIN = (Resolve-Path "target/assembled/stream/target/release/aeg-maia.exe").Path
$env:AEG_MAIA_TEST_BIN = (Resolve-Path "target/assembled/default/target/release/aeg-maia.exe").Path
cargo test --locked --features runtime-tests --all-targets
```

#### MsQuic 客户端验证

[独立客户端测试](tests/windows_runtime/tls.rs)带有 `#[ignore]`，常规运行会跳过。沿用上面的 `AEG_MAIA_TEST_BIN`，用 PowerShell 7.4 或更新版本的 `pwsh` 单独执行。[客户端](tests/windows_runtime/http3.ps1)强制使用 HTTP/3，禁止回退到 TCP。测试在首次启动、配置重载和二进制热升级后分别检查响应 `first`、`second`、`third`。

```powershell
if ($PSVersionTable.PSVersion -lt [version]"7.4" -or ![System.Net.Quic.QuicConnection]::IsSupported) {
    throw "PowerShell 7.4+ and MsQuic are required"
}
cargo test --locked --features runtime-tests --test windows_runtime -- --ignored --exact tls::verified_http3_get_over_msquic_before_and_after_reload
```

#### 如何核对 Windows CI

在 [CI 工作流](.github/workflows/ci.yml)的 `windows-latest` 作业中分两步核对，并分别记录结果。交叉编译只检查构建。

1. **原生运行期回归**。打开 `Build assemblies and run application regressions`，确认执行了 Windows 的 `windows_runtime` 测试，摘要中有通过的用例且失败数为零。CI 使用 Debug 装配，执行 `cargo test --locked --all-features --all-targets`。
2. **MsQuic**。打开 `Verify native Windows HTTP/3 with MsQuic`。若 PowerShell 版本不足或 `QuicConnection.IsSupported` 为假，CI 会打印 `Skipping the HTTP/3 client test` 并以状态码 0 退出，须记为**跳过**。只有看到 `tls::verified_http3_get_over_msquic_before_and_after_reload ... ok` 以及 `1 passed`、`0 failed`，才能确认该用例通过。

`--locked` / `--offline` 的可复现构建、各 crate 格式与 Clippy 检查说明见[开发指引](<docs/module-assembly.md#验证与交付>)。对应的自动化检查见 [CI 工作流](.github/workflows/ci.yml)。

<details>
<summary>历史验证记录（仅适用于当时的版本）</summary>

此前六项审查修复实测：Windows core 143 项、HTTP 95 项、Echo 4 项、装配 CLI 4 项及 core 文档 4 项通过；装配工具 3 项输出解析、10 项清单/锁、4 项路径防误写回归及 1 项真实离线 Cargo 外部依赖集成通过。WSL2 Linux / musl 实际执行 core 196 项（8 线程重复 5 轮）、HTTP 95 项、Echo 4 项、装配 CLI 4 项、35 项进程集成、13 项 HTTP 集成及独立 peer 场景通过；装配工具另实跑 3 项输出解析、10 项清单/锁和 5 项 Unix 路径回归。HTTP 无新字节探针的重复解析分配从每 tick 134 次降为 0，HEAD 417 错误响应实测不再发送 body。默认装配 Windows/Linux debug 构建、各工程格式和 Clippy 检查通过；GNU 仅交叉检查，未执行 glibc 产物，Linux 的 Cargo 离线外部依赖集成未执行。

模块装配阶段的历史实测（不代表本次修复重跑）：Windows core 143 项、HTTP 87 项、Echo 4 项、装配 CLI 4 项及 core 文档 4 项通过；装配工具 3 项输出解析单测、10 项清单/锁回归和 1 项真实离线 Cargo 外部依赖集成通过。在 WSL2 Linux / musl 中实际执行 core 190 项、HTTP 87 项、Echo 4 项、装配 CLI 4 项、33 项进程集成、11 项 HTTP 集成及独立 peer 场景通过。默认组合 Windows release、HTTP-only/core-only 构建与配置 check、锁定离线重建，以及环境/配置隐式目标的实际产物路径验证通过。各工程格式与 Clippy 检查通过；这些 Linux 结果不是 GNU/glibc 运行结果，Windows 也未执行 Linux 专有后端。

此前 HTTP 版本记录了 Windows 单元/命令/文档测试、Windows 与 Linux musl release 构建及配置 check；并曾在 WSL2 Linux 6.18.33.2 中实际执行 musl 库测试、多进程/HTTP 集成和 worker 直连消息回归。它不是 GNU/glibc 运行结果，也不是当前独立 crate / 装配工具改造的验证。当前轮次的测试命令、平台和结果应以最终交付报告及 CI 为准。

</details>

## 尚未扩展

当前未提供动态库模块、通用可靠共享内存消息队列、模块依赖排序和监控导出。
