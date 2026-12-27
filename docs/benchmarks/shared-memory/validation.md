# 共享内存改动与验收记录

[布局、同步及接入](../../shared-memory.md) · [同机性能对照](README.md) · [逐轮采样](runs.csv) · [尾延迟专项](tail.md)

## 改动范围

路径相对仓库根目录。花括号内各项表示不同文件。

| 范围 | 文件 |
| --- | --- |
| 声明、装配与进程生命周期 | `src/{lib,module}.rs`、`src/process/{master,worker,windows}.rs` |
| 映射、锁和分配器 | `src/memory.rs`、`src/memory/{zone,slab}.rs`、`src/memory/shared/{zone,windows,zones_test}.rs` |
| 可选容器 | `src/containers.rs`、`src/containers/{dict,fifo,tree,tests}.rs` |
| Echo 和 HTTP | `modules/echo/src/lib.rs`、`modules/http/src/lib.rs`、`modules/http/src/admission/{shared,table}.rs`、`modules/http/src/reverse_proxy/balance/{shared,shared/pool}.rs` |
| 进程验收 | `Cargo.toml`、`tests/{runtime,shared_memory}.rs` |
| 基准 | `tools/shared-memory-bench/{backend,bench,legacy}.rs`、`tools/shared-memory-bench/{build,contention,run,upstream}.py` |
| 说明和数据 | `README.md`、`modules/http/README.md`、`docs/{README,module-assembly,shared-memory}.md`、`docs/benchmarks/shared-memory/{README.md,validation.md,initial.csv,runs.csv,upstream.csv,proxy.csv,extended.csv,extended-proxy.csv,tail.md,tail-latency.svg,tail-*.csv,review-*.csv}` |

原实现按模块注册 `RegionSpec`，用一把锁保护各命名字节区，共享槽另用原子访问。Master 已支持跨代复用，Linux 已有 robust 锁。HTTP 依赖准入表的用量提示、按实例归还的租约、有效配置相同的上游组共享调度和健康状态。两张表各自保留单锁，以便同时提交多个关联字段。Echo 的公共槽保留，另一个允许跳过的统计迁到原子计数器。详细的兼容入口、首次升级和回滚见[迁移说明](../../shared-memory.md#迁移与回滚)。

## 实测

Linux 在 4 vCPU、4 GiB 的 ARM64 Podman 虚拟机执行，Rust 1.95.0，musl。下表为库测试主进程报告的通过数，忽略数单列。HTTP 以 `c388c32` 上的调用方为基线。最终 Core 开启 `runtime-tests` 以配合独立装配。

| Linux 库测试 | 改造前通过 | 改造后通过 | 改造后默认忽略 |
| --- | ---: | ---: | ---: |
| Core | 582 | 611 | 2 |
| HTTP | 1093 | 1104 | 1 |
| Echo | 8 | 8 | 0 |

- 独立多进程测试在 debug 下运行 21 次、release 下运行 20 次，均通过。Core 的 611 项通过和 2 项忽略也在 release 下复核。每轮 4 个进程各加 100,000 次得到 400,000，只有一个进程插入新键。Queue 和 RingBuffer 各交付 256 条消息，无重号。分片 A 停在锁内时 B 可写入。
- 每轮注入 8 次初始化失败，存量数据和映射未变。获得锁后、只读中和接管时终止进程可以恢复。分配器或容器写入中断后，等待进程在 5 秒限时内收到 Corrupt，再访问得到 Quarantined。另一分片可写入并逐一回读 96 个值，通过分配器校验。迟到退出通知由 Worker 单测覆盖。
- Linux 装配测试通过 runtime 43、HTTP 137、HTTPS 33、CLI 8 项，peer 和 timer 两个独立进程程序完成。持续写入期间拒绝预算变更，回滚超时的候选代，随后成功换代 8 次。旧连接关闭后，Master 的文件描述符数和可写共享映射恢复到基线。
- HTTP 和 HTTPS 默认分别忽略 4 和 7 项。另行执行 release 服务的代理竞争测试 1 项，以及 Go 对端的 HTTP/3 WebSocket 和多路复用测试 4 项，均通过。默认忽略数未扣掉单独运行的项目。
- macOS ARM64 执行库测试，Core 484 项通过、2 项忽略，HTTP 1037 项通过，Echo 8 项通过。模块接入示例通过 rustdoc 测试。三个 crate 格式检查通过，在 macOS、本次 Linux 目标及 Windows GNU x86_64 目标分别通过 Clippy，警告按错误处理。

### 提交前审查

- 复现了 `a` 模块的 `:state` 与 `a:` 模块的 `state` 都拼成 `a:::state`。现在即使完整名称相同，reload 也会比较模块边界。现有名字仍能使用。
- 复现了大对象尾页标记丢失后，Slab 将该页重新分配的情况。覆盖小槽和整页两条路径，要求返回 Corrupt 并逐字节保留原数据。Slab 最后将同一条元数据记录的两个字段合并检查边界，验证了修改前后的吞吐和 P99。
- HTTP 准入恢复拒绝未初始化和重复的租约所有者。上游恢复拒绝重定向至空块的节点链、互换的计费行和错配的 Worker 身份。不可变绑定摘要只在登记和恢复时计算。升级与回滚均须完整重启 Master。
- Windows 采用与 Linux 相同的提示发布流程，在守卫正常释放前只保留私有值。已将异常展开、接管及未修复释放的测试纳入 Windows 编译检查。Windows 未实机运行。Linux 测试使用 musl，未在 glibc 上复测。
- `maia-build` 在 macOS 上的 20 项测试、格式与 Clippy 检查通过。压测构建脚本改为拒绝复用输出目录，已验证已有的同名文件保持原样。诊断文件也只允许新建。运行器遇到预热失败或用户中断时会清理测试子进程。
- 下面的尾延迟专项记录保留审查前的独立样本。提交前使用修复后的程序另做[同机复测](tail.md#提交前复测)。

### 尾延迟专项

- 本轮相对上轮 C 的运行时代码改动限于 `src/memory.rs`、`src/memory/{zone,shared/zone}.rs`、`modules/http/src/admission/{shared,table}.rs`、`modules/http/src/reverse_proxy/balance/shared.rs`。只增加可选的 `Region::try_lock_immediate` 接口。共享布局、锁协议、配置、限额、调度权重、过期与淘汰规则不变。旧调用方继续使用 `try_lock`。回滚到上轮代码需按原流程切换程序，跨完整重启无持久化保证。
- `src/memory/shared/zones_test.rs` 校验立即探测的越界、原子区、Slab、重入及提示行为。`tests/shared_memory.rs` 在两条路径上核对 Busy、SIGKILL 后的过期 PID、EOWNERDEAD、原数据、显式修复以及隔离后返回的 ENOTRECOVERABLE。Linux HTTP 测试新增请求头 IP 桶预计算与锁内计算的逐字节对照，覆盖 IPv4、映射 IPv6、原生 IPv6、不同容量、重建索引、限额和退款。
- `tools/shared-memory-bench/{bench.rs,build.py,run.py,contention.py}` 增加客户端尾部统计、按进程记录的退避事件、Worker 调度采样、可选绑核和独立重试诊断。本页所在目录的 `tail.md`、`tail-*.csv` 及 `tail-latency.svg` 记录对照与逐轮样本，另更新了本页、[历史报告入口](README.md)及[共享内存说明](../../shared-memory.md)。

### 优化与审查专项

- 发现环形队列只读校验走了写事务，读者退出会触发不必要的永久隔离。切换到只读入口，在测试同步点杀死校验进程后，先前写入的消息可且仅可取出一次。
- 发现上游恢复仅校验目录链时，丢失的成员位可能让仍在使用的节点被当成无主节点。另有缺失或错指的最少连接计费行可能导致在途总量少算。新增测试先复现失败，再验证按活跃 Worker 的有序键集摘要和计费行逐项核对，损坏时不修改原记录。登记在所有成员和计费行齐备后才发布 Worker。测试在发布前中断登记，恢复后旧代的活跃负载和节点偏移保持不变。
- 原先多分片提示默认取第 0 片。现在单片入口对多片返回 None，显式的 `shard_hint` 只访问指定分片。验证独立发布、持锁失效、越界和旧接口。Linux 还覆盖持有者死亡、未修复释放、重入、panic 和映射守卫生命周期。
- Linux 上游调度库测试默认忽略，本次对三个版本各执行 12 轮，全部通过。原生 Linux 单次执行 `cargo test --locked --release --manifest-path modules/http/Cargo.toml --lib -- --ignored upstream_contention_benchmark --nocapture`。具体优化、历史 27% 回退、全部对照数据和复测方式见[性能报告](README.md)。

## 执行方式

常规 Linux 命令见[验证](../../shared-memory.md#验证)。本次在 macOS 主机编译，Linux 环境变量和压测命令见[复测](README.md#复测)。以下为主要构建命令，分别对根目录、Echo、HTTP 的 Cargo.toml 执行格式、静态检查和宿主测试。仅根目录的 Clippy 加 `--features runtime-tests`。交叉目标检查另带 `--target`。

```sh
cargo fmt --manifest-path "$manifest" -- --check
cargo clippy --offline --locked --manifest-path "$manifest" --all-targets -- -D warnings
cargo test --offline --locked --manifest-path "$manifest"
cargo build --offline --locked --lib
rustdoc --edition 2024 --test docs/shared-memory.md --extern aeg_maia=target/debug/libaeg_maia.rlib -L dependency=target/debug/deps

target=aarch64-unknown-linux-musl
for plan in default https
do
  cargo run --offline --locked --manifest-path tools/maia-build/Cargo.toml -- generate --plan builds/$plan.toml --output-dir "$d/assembly/$plan"
  CARGO_TARGET_DIR="$PWD/target" cargo build --offline --manifest-path "$d/assembly/$plan/Cargo.toml" --target "$target"
  cp "target/$target/debug/aeg-maia" "$d/$plan"
done
cargo test --offline --locked --target "$target" --no-run --features runtime-tests --test shared_memory
cargo test --offline --locked --target "$target" --release --no-run --lib --features runtime-tests --test shared_memory
cargo test --offline --locked --target "$target" --no-run --lib --features runtime-tests --test https_runtime --test runtime --test http_runtime --test peer_runtime --test timer_runtime --test assembled_cli
cargo test --offline --locked --target "$target" --no-run --lib --manifest-path modules/echo/Cargo.toml
cargo test --offline --locked --target "$target" --no-run --lib --manifest-path modules/http/Cargo.toml
```

`d` 为临时输出目录。用 Cargo 的 `--message-format=json` 找到测试程序，复制到虚拟机，用 `podman machine ssh` 在仓库目录运行。设置 `AEG_MAIA_TEST_BIN` 和 `AEG_MAIA_TLS_TEST_BIN` 指向上述两份装配。库和装配测试参数为 `--test-threads=3`，独立共享内存测试用 `timeout 30` 包裹。附加压力测试使用以下过滤条件。

```sh
http_runtime --ignored proxy_contention::
https_runtime --ignored websocket_connect:: multiplexed_proxy:: --test-threads=1
```

第一条需要 release 默认装配。第二条设置 `WS_CONNECT_BIN`、`PROXY_ORIGIN_BIN` 指向用 `go build -C tools/http-load -mod=readonly -o <输出文件> ../../tests/common/<文件名>.go` 分别构建的 websocket_connect 和 proxy_origin，交叉环境为 `CGO_ENABLED=0 GOARCH=arm64 GOOS=linux`。

## 未覆盖范围

- 宿主为 macOS，未执行 Windows 原生进程测试。可在 Windows 指定两份原生装配后执行 `cargo test --locked --features runtime-tests --test windows_runtime`。Linux 使用 musl，glibc 可按[验证](../../shared-memory.md#验证)在原生主机复测。
- 虚拟机 curl 不支持 HTTP/3。在带 HTTP/3 的 curl 环境可执行 `cargo test --locked --features runtime-tests --test https_runtime -- --ignored --exact http3_verified_reload_and_udp_only_listener`。
- 本次未跑默认忽略的定时器微基准和独立 HTTP 延迟、传输性能项目。可在空闲 Linux 上使用 release 装配执行 `cargo test --release --locked --lib -- --ignored timer::benchmarks` 和 `cargo test --release --locked --features runtime-tests --test http_runtime --test https_runtime -- --ignored --test-threads=1`。后者还依赖上述 Go 程序、HTTP/3 curl 及测试指定的网络延迟条件。短时测试无法排除长期资源增长。
