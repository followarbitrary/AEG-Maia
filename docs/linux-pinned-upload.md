# Linux 反代上传绑核复测

2026-12-21，Windows 11 Pro x64，Ryzen 7 9700X，8 核 16 线程。Linux 实测环境为 WSL2，目标为 `x86_64-unknown-linux-musl`。使用相同依赖锁、Rust 1.97.1、`builds/default.toml` 和 Release 构建。

**直接对比上次出现回退的版本，双 worker 绑核上传吞吐量提高 24.1%，单请求 CPU 时间下降 19.4%，P99 下降 20.8%。** 修复版也超过了最初的 `9651e36`。上次的 7.2% 差距包含多少调度波动已无法从旧数据还原。

## 绑核对照

`before` 为原始基线 `9651e36`，`isolated` 为[上次 Windows 优化](windows-memory.md)后保留的 Linux 可执行文件，`fixed` 为本次修复版。使用 64 条 HTTP/1.1 长连接并发反代 64 KiB 定长上传。每行在同一组测试内比较，箭头左侧是 A，右侧是 B。数值为各轮指标的中位数，变化率按舍入前的中位数计算。B 胜场按同一对中 B 的吞吐量严格高于 A 计算。

| 组别 | A → B | B 胜场 | 成功请求/秒 | 变化 | 代理 CPU 微秒/请求 | P99 毫秒 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 双 worker，修复前后 `repair` | isolated → fixed | 10/10 | 15,035 → 18,657 | +24.1% | 133.02 → 107.19 | 6.765 → 5.360 |
| 双 worker，原始基线 `recheck` | before → fixed | 9/10 | 14,705 → 20,157 | +37.1% | 135.68 → 99.14 | 7.534 → 5.086 |
| 单 worker，修复前后 `control` | isolated → fixed | 6/6 | 5,632 → 6,101 | +8.3% | 177.56 → 164.19 | 14.116 → 12.697 |

`repair` 两版都占用约 2 个 CPU 核，10 对的逐对吞吐变化为 +4.6% 至 +87.4%。在相同的 30 秒累计计时窗口内，成功请求数从 447,001 增至 589,321。吞吐量上涨时，代理更高效地使用了已经饱和的 CPU。单 worker 消除了两端的接入竞争，单请求 CPU 时间仍下降 7.5%，说明减少上传中转能独立带来收益。

## 下降原因和验证

1. **历史差距对分组敏感。** [原来的 bound 组](benchmarks/windows-memory-linux.csv)为 17,828 → 16,544 请求/秒（−7.2%）。对 10 对结果逐对交换版本标签，在 1,024 种分配中有 324 种得到同样大或更大的中位数绝对差。这一检验假设组内标签可交换，不能单凭原记录认定是某处代码引起了全部下降。新加采样的 `diagnostic` 组复现了下降（17,041 → 15,515，−9.0%，10 对）。同一份 `isolated` 二进制做 A/A 的 `same` 组中，两侧中位数为 16,695 和 17,155，单对差距仍在 −12.0% 至 +18.5% 之间。
2. **64 条长连接有时集中在一个 worker。** Linux 原来一次持有接入锁最多接收 16 条，长连接一旦建立就留在该 worker。`diagnostic` 第 8 对 B 的 64 条连接全在一个 worker，另一 worker 在计时内没有消耗 CPU，吞吐量只有 5,973 请求/秒。这种极端情况可以解释部分波动。旧测试没有逐 worker 连接数据，上游的连接分布和宿主调度也会影响结果。
3. **固定长度请求体在代理中经过额外中转。** 旧 Linux 路径按最多 8 KiB 读取，先复制到连接输入缓冲，再复制进上游待写缓冲。先单独试验直接递交和扩大后续读取（`pilot24`，isolated → b24，5 对），吞吐量从 17,608 升至 23,095 请求/秒，单请求 CPU 从 113.59 降至 86.60 微秒。随后加入自适应接收（`pilot_accept`，b24 → b24accept，7 对），两个代理 worker 的连接数之差的绝对值中位数从 28 降至 6，吞吐从 20,162 升至 21,055 请求/秒。试验版本用于定位，组间负载分布不同，两项收益不能相加。

## 改动和成本

- [HTTP/1 连接驱动](../modules/http/src/v1/connection.rs)和[解析器](../modules/http/src/v1/parser.rs)在请求头已验证、上一批正文已消费且处理器明确允许继续接收时，把后续定长正文直接借给处理器。只递交剩余正文，流水线中下一请求的字节留给正常解析。与头同批到达的正文仍由解析器处理。转发器保留待写数据，以处理背压和短写。
- [内置反代](../modules/http/src/reverse_proxy.rs)仅在 Linux、前后端均为明文、待写缓冲为空时启用较大读取。首批仍最多 8 KiB，后续最多 24 KiB，受正文边界、可用缓冲和每轮 32 KiB I/O 总额限制。较大的空输出缓冲按需精确申请，避免按倍数扩容。Linux 的接收临时块从每个读线程 8 KiB 增为 24 KiB，额外 16 KiB 由该线程的连接复用。背压时单条连接可能持有更大的待写批次，仍按容量记账。Windows、分块编码和 TLS 的批量上限不变。
- [接入策略](../src/process/acceptor.rs)覆盖 **Linux 所有多 worker TCP 监听**。复用 Windows 已有的自适应批量，从 1 条开始，每连续接满 4 批翻倍，最多 16 条，空闲或未接满时重置。单 worker 保持最多 16 条。接入暂存数组跨轮复用，仍在释放跨进程锁后交给模块。该策略改善分配机会，不保证均分。`repair` 中最偏的一次由 56/8 缓和到 40/24。

## Linux 代理内存

另做 [6 对绑核采样](benchmarks/linux-pinned-upload-memory.csv)，保持 `repair` 配置。计时期间每 16 次等待循环读取两个代理 worker 的 `/proc/PID/smaps_rollup`，每轮采样 28 至 29 次，共 347 次。先按采样点合计两个 worker，取各轮的采样峰值，再取中位数。私有内存为 `Private_Clean + Private_Dirty`，RSS 会重复统计共享页，PSS 按共享比例分摊。此处只统计代理 worker，口径与 Windows 的进程私有提交量不同。

| 采样峰值 | isolated | fixed | 变化 |
| --- | ---: | ---: | ---: |
| 私有驻留内存 | 2,644 KiB | 2,742 KiB | +98 KiB（+3.7%） |
| RSS | 10,364 KiB | 10,438 KiB | +74 KiB（+0.7%） |
| PSS | 5,434 KiB | 5,551 KiB | +117 KiB（+2.2%） |

此组吞吐为 15,092 → 22,159 请求/秒，6 对都更快，658,015 次成功，零错误。采样可能漏掉短时峰值，且两版满载时处理的请求数量不同。实测内存增量包含临时块、待写批次和运行时分配，不能全部归到临时块。性能结论使用前面未读取 `smaps_rollup` 的主对照。

## Linux 默认调度

[原始结果](benchmarks/linux-upload-default.csv)中，`isolated` → `fixed` 共 64 次，计时窗口内成功 13,689,760 次，零错误。2 个 worker，64 并发，客户端 `GOMAXPROCS=4`，预热 600 毫秒，每轮计时 2 秒。代理和上游均不绑核，下载使用 Go origin，上传使用同一份 `9651e36`。先对每种负载交替测 4 对，初测反代下载为 −3.9%，HTTPS 为 −1.3%，对这两项各补测 6 对。表内计入全部轮次。

| 场景 | 对数 | 成功请求/秒 | 变化 | P99 毫秒 |
| --- | ---: | ---: | ---: | ---: |
| HTTP 2 B | 4 | 232,063 → 244,296 | +5.3% | 0.824 → 0.686 |
| 反代下载 6 KiB | 10 | 60,398 → 59,623 | -1.3% | 2.339 → 2.207 |
| 反代上传 64 KiB | 4 | 14,694 → 21,044 | +43.2% | 8.338 → 5.012 |
| 静态 64 KiB | 4 | 85,643 → 89,365 | +4.3% | 1.948 → 1.770 |
| HTTPS 2 B | 10 | 147,287 → 145,396 | -1.3% | 1.012 → 1.039 |

上传 4 对都更快，吞吐中位数提高 43.2%。补测后，反代下载和 HTTPS 的吞吐中位数都比修复前低 1.3%，分别有 6 对和 7 对较慢。下载 P99 降低 5.6%，HTTPS P99 增加 2.6%。这两项未测到与绑核上传同等幅度的差距，仍不能排除小幅回退。

## Windows 回归检查

比较上次 Windows 优化版和本次重新构建的 Windows Release。两份程序的 `.text` 代码段均为 4,930,048 字节，逐字节相同，SHA-256 为 `7ce6fd424b7d0a3806f7fd8a5bd7e0f68443299d45d11e6c378eca9003531ad7`。逐项检查了两个 PE 文件的 83 个差异字节，均来自构建时间戳、CodeView 调试标识和 Rust 源码位置的行号。两版分别用 16 KiB、32 KiB 缓冲预算执行[并发探针](../tools/windows-bench/probe.py)，每个版本的每个预算均为 40/40 成功，无 503。

[Windows 原始记录](benchmarks/linux-pinned-upload-windows.csv)共 50 次，计时内成功 4,865,709 次，零错误。2 个 worker，预热 1 秒，每轮计时 3 秒，轮换先后顺序。HTTP 和 HTTPS 为 128 并发，8 MiB 静态文件为 8 并发，其他为 64 并发。每 50 毫秒采样 master 与 worker 的工作集和私有内存，CPU 与内存均不含客户端和独立上游。两侧使用相同的上游程序。

### 上次 Windows 优化版 → 本次修复版

CSV 的 `compare` 组在六种场景各运行 2 对。上传前两对的吞吐中位数降低 2.0%，又做了 `extra` 组 4 对。下表上传采用合并后的 6 对，其余采用 2 对。两组的上游均为上次 Windows 优化版。

| 场景 | 对数 | 成功请求/秒 | 变化 | CPU 微秒/请求 | 峰值私有内存 MiB | 峰值工作集 MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| HTTP 2 B | 2 | 111,004 → 112,856 | +1.7% | 17.36 → 16.91 | 4.990 → 5.150 | 26.030 → 26.110 |
| 反代下载 6 KiB | 2 | 50,248 → 50,131 | -0.2% | 38.24 → 37.46 | 5.255 → 5.230 | 27.010 → 26.595 |
| 反代上传 64 KiB | 6 | 12,843 → 12,706 | -1.1% | 150.00 → 151.72 | 6.390 → 6.460 | 28.170 → 27.675 |
| 静态 64 KiB | 2 | 18,178 → 18,083 | -0.5% | 187.41 → 182.68 | 8.830 → 8.760 | 29.715 → 29.715 |
| 静态 8 MiB | 2 | 275.0 → 274.8 | -0.1% | 10,387.97 → 10,822.58 | 5.570 → 5.590 | 26.730 → 26.735 |
| HTTPS 2 B | 2 | 101,127 → 100,908 | -0.2% | 19.26 → 19.07 | 6.620 → 6.555 | 29.865 → 29.855 |

上传的单对吞吐差距在 −5.2% 和 +1.6% 之间。合并后吞吐中位数低 1.1%，单请求 CPU 高 1.1%，P99 从 7.399 升至 8.047 毫秒。8 MiB 静态文件的单请求 CPU 高 4.2%。相同的机器码也出现了这些短时差异，不能承诺各轮数值完全相同。

### 原始 Windows 基线 → 本次修复版

为核对上次的主要收益，CSV 的 `base` 组另用 `9651e36` 作基线和反代上游，每场景 3 对。吞吐按有效载荷统计，上传按请求体计，下载和静态文件按响应体计。

| 场景 | MiB/秒 | 变化 | CPU 微秒/请求 | 峰值私有内存 MiB |
| --- | ---: | ---: | ---: | ---: |
| 反代上传 64 KiB | 790.9 → 800.0 | +1.1% | 154.18 → 149.72 | 7.11 → 6.46 |
| 反代下载 6 KiB | 223.1 → 295.7 | +32.5% | 50.30 → 38.55 | 5.20 → 5.18 |
| 静态 8 MiB | 981.4 → 2,221.4 | +126.4% | 19,213.23 → 9,924.84 | 5.82 → 5.67 |

三个场景的 9 对吞吐均高于原始基线。上传的峰值私有内存减少 0.65 MiB（−9.1%）。下载、8 MiB 静态文件的单请求 CPU 时间分别减少 23.4% 和 48.3%。与基线相比，大文件满载时平均 CPU 用量从 2.37 核增至 2.78 核。

## 功能检查

- Linux 实际运行了 HTTP 单测 676 项、核心单测 488 项、组装 CLI 6 项、HTTP 集成 101 项、HTTPS 集成 15 项和运行时 35 项，全部通过。另有 10 项按测试设置忽略。
- Windows 通过 HTTP 单测 684 项、核心单测 431 项、组装 CLI 6 项和运行时 14 项，运行时包含单独执行的 MsQuic 重载。核心另有 2 项忽略。
- 两端的 peer 和两种定时器后端测试通过。核心与 HTTP 模块的 Clippy 在 `-D warnings` 下通过。[上传用例](../modules/http/src/v1/connection/tests/streaming.rs)覆盖 64 KiB 正文、暂停后恢复、单轮限额、小缓冲、拒收和流水线。[Linux 真实代理集成测试](../tests/http_runtime.rs)对定长与分块传输按块核对正文。

## 复现与统计口径

[绑核原始记录](benchmarks/linux-pinned-upload.csv)共 116 次，计时窗口内完成 5,274,026 个成功请求，零错误。独立的内存采样、默认调度和 Windows 结果另列。[二进制 SHA-256](benchmarks/linux-pinned-upload-binaries.csv)用于识别版本。Windows 原始基线另见[初次构建记录](benchmarks/windows-memory-binaries.csv)。

- 本机回环，明文 HTTP/1.1，64 条长连接，固定长度 64 KiB POST，检查 200 和两字节响应 `ok`。压测端不回读上传正文。预热 600 毫秒后，压测端在计时屏障处暂停。正式组每版每轮 3 秒，两个试验组 2 秒。按 AB、BA 交替，每次重启代理，同一对共用一个上游，下一对重启上游。绑核上传的上游始终用 `9651e36`。
- 根据 WSL2 报告的处理器拓扑，代理 worker 分别固定到逻辑 CPU 2、4，上游分别固定到 6、8，Go 客户端使用 10、12、14 和 `GOMAXPROCS=3`。单 worker 对照分别使用 2、6。运行环境要允许读取本用户进程的 `/proc`、设置 CPU 亲和性，并留出本机端口 9843 和 9844。其他机器需按拓扑调整脚本。实测指定 `TMPDIR=/dev/shm`，该目录需允许执行，脚本也可在可执行的 `/tmp` 下运行。
- [脚本](../tools/http-load/pinned-upload.sh)在预热后关联各进程的文件描述符和 `/proc/net/tcp`，用客户端连接数和代理到上游的 2×2 连接矩阵检查分配。每条记录均为 64 条前端、64 条上游连接。每个进程的 CPU tick 为计时屏障前后 `/proc/PID/stat` 的用户态和内核态之和的差值。本机 `CLK_TCK=100`，代理单请求 CPU 微秒为两个代理 worker 的 tick 增量之和乘 10,000 再除以 `within`。采样包含屏障和收尾的少量时间，吞吐只计窗口内成功的请求，P99 取客户端每轮报告值。
- Linux 使用[压测客户端的构建说明](../tools/http-load/README.md)。在仓库根目录执行以下命令，先将相应版本的 Linux Release 可执行文件放在 `$out` 下并命名为 `before`、`isolated`、`fixed`。复现只需一份可解析的测试证书，客户端在明文模式也会加载它。结果目录内同名 CSV 需不存在。

```sh
out="$PWD/target/upload-ab"
mkdir -p "$out"
(cd tools/http-load && CGO_ENABLED=0 go build -mod=readonly -o "$out/load" .)
openssl req -new -x509 -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -subj '/CN=localhost' -days 1 -keyout /dev/null -out "$out/cert.pem"
sh tools/http-load/pinned-upload.sh "$out" diagnostic 10 3 before before isolated
sh tools/http-load/pinned-upload.sh "$out" same 10 3 before isolated isolated
sh tools/http-load/pinned-upload.sh "$out" recheck 10 3 before before fixed
sh tools/http-load/pinned-upload.sh "$out" repair 10 3 before isolated fixed
WORKERS=1 sh tools/http-load/pinned-upload.sh "$out" control 6 3 before isolated fixed
SAMPLE_MEMORY=1 sh tools/http-load/pinned-upload.sh "$out" sampled 6 3 before isolated fixed
```

Windows 使用[之前的构建和依赖](windows-memory.md#复现-windows-对比)。这里的 `before.exe` 指原始基线，`isolated.exe` 指上次完成 Windows 优化时的程序，`upload-fixed.exe` 为本次重新构建的程序。

```powershell
python -B tools/windows-bench/paired.py isolated.exe upload-fixed.exe --out target/win-upload --rounds 2 --seconds 3 --cases http download upload static file8m tls
python -B tools/windows-bench/paired.py isolated.exe upload-fixed.exe --out target/win-upload-extra --rounds 4 --seconds 3 --cases upload
python -B tools/windows-bench/paired.py before.exe upload-fixed.exe --out target/win-upload-base --rounds 3 --seconds 3 --cases upload download file8m
```

测试为单机短时回环，WSL2 的虚拟 CPU、Windows 宿主调度和上游进程会共同影响结果。静态文件可能命中文件缓存。不同组的绝对吞吐不宜直接相减，也不能推算生产环境容量或长期内存变化。
