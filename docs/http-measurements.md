# HTTP/1 与 HTTP/2 性能实测

[返回文档目录](README.md) · [请求解析](#http-parser-performance) · [预算与短响应](#http-performance) · [流控与选路](#http-optimization) · [拷贝与文件](#http-copy-sendfile) · [客户端开销](#http-h1-client) · [调度](#http-h1-scheduling) · [复测](#reproduce) · [阶段重构后的尾延迟与上传](http-phase-tail.md)

**先确定测量边界。** 解析微基准可以解释长头分片开销。比较服务端版本时，要固定同一个客户端和校验策略。判断积压时，还要固定请求到达率，分别统计到期后尚未发起和已发起未完成的请求。后两项在[分机反代](http-proxy-linux.md)和[静态小文件](http-static.md)中单列。[HTTP/3 实测](http3-performance.md)单独讨论 QPACK、短响应合并与传输尾延迟。

以下为 2026 年 12 月各批次的历史记录。表中箭头表示同一批内的对照，除另有说明外，各列独立取逐轮中位数。不同批次的基线、测量工具和负载可能不同，不能将各段提速相乘。吞吐仅计窗口内完成的请求，Go 端实际延迟含校验及已发起请求的收尾，计划延迟还包括等待发起的时间。各分位数独立计算，不能相减得到分段耗时。

<a id="http-parser-performance"></a>
## 请求头的三次独立优化

2026-12-14，Windows x86-64、Ryzen 7 9700X、rustc 1.97.1。每次修改前保存基准二进制，使用相同依赖与优化等级，不启用 `target-cpu=native`。每项至少 100 ms，旧、新顺序执行三轮。下表为每请求耗时。

| 改动与参照 | 输入 | 修改前 | 修改后 |
|---|---|---:|---:|
| 增量扫描，相对 `0079f43` | 完整 35 B GET | 301.0 ns | 311.4 ns |
| 同上 | 完整 16 KiB 头 | 14.28 µs | 8.81 µs |
| 同上 | 16 KiB 头，逐字节追加 | 77.02 ms | 210.63 µs |
| 同上 | 16 KiB 头，每次 64 B | 1.222 ms | 18.44 µs |
| 同上 | 64 KiB 头，逐字节追加 | 1.219 s | 940.33 µs |
| [SSSE3 字符分类](benchmarks/http/http-parser-arch-benchmark.csv)，相对增量扫描加标量分类 | 完整 16 KiB 头 | 8,169.9 ns | 4,805.0 ns |
| [直接查找分隔符](benchmarks/http/http-parser-direct-benchmark.csv)，相对已有 SIMD 分类 | 完整 35 B GET | 327.5 ns | 286.2 ns |
| 同上 | 8 KiB URI | 3,656.4 ns | 1,514.0 ns |
| 同上 | 完整 16 KiB 头 | 4,896.6 ns | 1,564.0 ns |
| 同上 | 完整 64 KiB 头 | 18,270.2 ns | 9,200.3 ns |

- **增量扫描。** [解析器](../modules/http/src/v1/parser.rs)保留游标，只检查新增内容、跨读取的 CR 和最多 3 字节的分隔符重叠。逐字节输入的累计扫描从二次增长降为线性。请求行错误上下文先建立，完整头部仍检查换行和 UTF-8，并保留 400、431、505 优先级、HEAD 语义与正文边界。初版短 GET 耗时增加约 3.5%。
- **字符分类。** [字节分类器](../modules/http/src/byteclass.rs)按 CPU 选择 SSSE3、NEON 或标量。Token、URI、字段值和 HTTP/2、HTTP/3 小写字段名使用各自规则。历史对照从 32 B 启用 SIMD，后来的实现对 8–15 B 用首尾各 8 B，长输入从切片末尾覆盖不足一组的部分。独立 1 KiB token 校验从 310.76 降至 24.46 ns，该结果不包括 UTF-8 校验和字段构造。
- **结构扫描。** [首匹配查找](../modules/http/src/byteclass/search.rs)处理请求行空格、行尾 CR 和字段的首个冒号。x86-64 使用 SSE2，满足长度和硬件条件时用 AVX2，AArch64 使用 NEON。分片边界判定仍由 `memchr` 完成。
- **解码一致性。** 30,000 组变异输入共 242,065 个增量步骤与旧版一致。覆盖全部字节、向量偏移、错误优先级和流水线重置。HPACK、QPACK 共用的 Huffman 短码路径每 5 B 成功解出 8 个字符才推进，否则从该组起点回到半字节转移表。逐位解码对照覆盖双字节输入、填充错误与限额。
- **外推限制。** 每请求新建解析器，分片时提交累计切片。基准含 `cfg(test)` 计数，逐字节追加反映整头累计代价。此批 AArch64 只做交叉编译和汇编检查，未测 NEON 实机耗时。

<a id="http-performance"></a>
## 小预算和单连接短响应

2026-12-17，Linux ARM64 回环，Podman 虚拟机 4 vCPU、4 GiB，Rust 1.95.0 musl Release。一个 worker，关闭访问日志，默认正文 2 B。HTTP/1 复用上下游连接，预热 100 次。HTTP/2 明文连接预热 200 次，计时 3,000 次。基线为 `b6813d6`，复审后的版本为 `41dab17`。

| 验证问题 | 改动前 | 改动后 |
|---|---|---|
| HTTP/2，128 KiB 预算、18 流，先收全部响应头再逐流开放窗口 | 13 个 200、5 个 503 | 18 个 200 |
| HTTP/2，同样负载，256 KiB | 18 个 200 | 18 个 200 |
| HTTP/1 分块反代，4、8、12 KiB 预算 | 503、503、200 | 全部 200 |
| HTTP/2 单次内联 POST 的路由检查 | 3 次 | 1 次 |
| HTTP/2 窗口充足时的短响应写调用 | 2 次 | 1 次 |

缓冲预算按保留容量计，不能据此推算进程 RSS。HTTP/1 长分块元数据扩容前仍需申请额度，已经发出响应头后额度不足会关闭连接。控制组改用 Content-Length 后，三个预算下两版均返回 200。

<a id="http-tail-performance"></a>
### 定长反代吞吐为什么曾经回退

[第一批 5 轮](benchmarks/http/http-round-trips.csv)定长反代吞吐提高 5.1%，[独立 12 轮](benchmarks/http/http1-proxy-repeat.csv)下降 0.9%。[复审后再测 12 轮](benchmarks/http/http-review-round-trips.csv)，每轮 1,000 次 HTTP/1 请求，定长从 12,964 降到 12,610 RPS，分块从 11,608 升到 12,410 RPS。同期 HTTP/2 内联 GET 和正则 POST 分别提高 3.9% 和 1.2%。[关闭定长合并写](benchmarks/http/http1-coalescing.csv)未能恢复吞吐。

[下一批三版对照](benchmarks/http/http1-followup.csv)中，`main` 轮换六种次序共 18 轮，每项 5,000 次。CPU 仅计 worker 主线程。

| 负载与指标 | 最初基线 | 复审后 | 改进版 |
|---|---:|---:|---:|
| 定长 RPS | 13,060.5 | 12,737.5 | 13,864 |
| 定长 P99 µs | 93.90 | 96.11 | 88.63 |
| 定长 CPU µs/请求 | 31.41 | 31.62 | 24.04 |
| 分块 RPS | 11,769.5 | 12,616 | 13,425 |
| 分块 P99 µs | 103.71 | 97.48 | 90.29 |

`faults` 组每轮 4,000 次，7 个版本各 7 轮。仅分离节点计数器时轻微缺页中位数仍为 8,000 次，改用共享上游配置、保留按值复制时降至 19 次，全部改动后为 9 次。轻微缺页反映页面首次访问等开销，不等同于分配或磁盘读取次数。配置布局能解释部分差异，无法精确分解原先 2.7% 的回退。

该阶段共享上游配置，合并无健康检查单节点组的在途限额，等待上游响应头时保留读监听，并借用已验证的请求 ID。最终 `review` 组独立测 10 轮，每项 4,000 次，较复审后定长提升 9.3%（10 轮均更快），分块提升 7.7%（7 轮更快）。

<a id="http-optimization"></a>
## 流控、分块转发和共享上游

后续以 `c202dd2` 为基线，Go 1.22.1 预热 400 ms。[满载](benchmarks/http/http-optimization-load.csv) 6 对，每轮 1.5 秒，共 19,488,574 次成功、零错误。单 worker、客户端和上游分别使用 1、2、1 核。HTTP/1 通常为 32 条固定连接，热文件使用 8 条。HTTP/2 和 HTTP/3 各用 4 条连接，每条 8 流。双上游场景改用 64 条连接并共享 4 核。

| 负载 | RPS | P99 ms | P99.9 ms |
|---|---:|---:|---:|
| HTTP/1 内联短头 | 213,894 → 228,477 | 0.299 → 0.282 | 0.645 → 0.921 |
| HTTP/1 定长反代 2 B | 100,112 → 98,979 | 0.456 → 0.463 | 0.489 → 0.504 |
| HTTP/1 反代 8 KiB，256 个 32 B 块 | 2,025 → 27,313 | 17.587 → 1.718 | 17.835 → 1.803 |
| HTTP/1 热文件 1 MiB | 1,016 → 1,995 | 8.872 → 4.477 | 8.996 → 5.918 |
| HTTP/2 TLS 短 GET | 190,192 → 195,838 | 0.559 → 0.553 | 2.622 → 2.484 |
| 双上游，4 worker | 173,323 → 182,186 | 2.406 → 1.228 | 4.256 → 2.207 |

[macOS ARM64 微基准](benchmarks/http/http-optimization-micro.csv)中，合并已到达的分块载荷后，8 KiB 每块 32 B 的写调用从 259 次减至 8 次，驱动从 9 轮减至 1 轮。文件池按余量和名额选 64 KiB 块，1 MiB 文件的正文等待从 128 次降至 16 次。8,192 个 Host 的末项命中从 13,110.5 降至 107 ns，首项由 74.5 增至 106 ns。HPACK、QPACK 四个伪头的解码分配从 9 降至 5 次。

[定速测试](benchmarks/http/http-optimization-fixed.csv)每轮 1.6 秒。双上游在 8 万 RPS 下计划 P99 从 0.551 降至 0.317 ms，但每请求主线程 CPU 从 12.57 增至 13.65 µs。13 万 RPS 短头的计划 P99 在 4 对中从 0.164 升到 0.225 ms，[独立加测 8 对](benchmarks/http/http-optimization-inline-check.csv)从 0.165 降到 0.152 ms，方向不稳定。

**HTTP/2 反馈窗口。** [h2c 上传 5 对](benchmarks/http/http-optimization-upload.csv)先协商窗口，再轮流发 DATA，计时从 HEADERS 到全部收到 200 和 END_STREAM。充足预算下连接与单流窗口从各 65,535 B 提至 512 和 128 KiB。延迟仅施加在客户端处理反馈帧时，覆盖 WINDOW_UPDATE 和响应，未模拟链路丢包。300 次 POST 全部成功。表中为全部流完成的耗时，单位为毫秒。

| 上传量 | 反馈延迟 0 ms | 反馈延迟 10 ms | 反馈延迟 50 ms |
|---|---:|---:|---:|
| 单流 64 KiB | 0.29 → 0.37 | 25.43 → 10.83 | 102.11 → 52.99 |
| 4 流各 64 KiB | 0.82 → 0.70 | 64.50 → 11.48 | 282.83 → 51.92 |
| 单流 1 MiB 加 1 B | 4.02 → 3.03 | 224.79 → 117.83 | 923.13 → 477.94 |
| 4 流各 1 MiB 加 1 B | 4.67 → 5.10 | 835.63 → 120.06 | 3,519.51 → 471.80 |

**共享上游。** [共享区微基准](benchmarks/http/http-upstream-contention.csv)每线程 5 万次选取并报告，4 线程、16 节点跳过无状态变化的写回后，周期 P99 从 5,625 降到 4,500 ns，选取锁忙率仍约 58%。[另一次选路对照](benchmarks/http/http-optimization-selection.csv)仅在锁忙时最多尝试 8 次，4 worker 选择双上游，满载 P99 从 2.353 降至 1.349 ms，P50 从 0.259 增至 0.290 ms。一次选路调用可包含多次锁尝试，Busy 比例不能换算为 HTTP 失败率。

<a id="http-copy-sendfile"></a>
## 大文件、上传和用户态复制

2026-12-20 至 21 日，`265a281` 与 `53bda95` 阶段。Apple M3 Pro 上的 4 vCPU Linux ARM64 来宾，单 worker 及其线程用 CPU 0，客户端用 1、2，模拟上游用 3。每轮重启，预热 400 ms，3–4 对交替，常规满载 1.3–1.45 秒，8 MiB 文件 4.6 秒。[218 轮测量](benchmarks/http/http-copy-sendfile.csv)校验成功 13,182,923 次，窗内完成 13,173,036 次，应用错误为零。本表 CPU 含 worker 的**全部线程**，峰值 RSS 取 VmHWM，含启动和预热，不含内核页缓存和套接字队列。

| 场景 | 并发 | RPS | CPU µs/请求 | 峰值 RSS MiB | P99 ms |
|---|---:|---:|---:|---:|---:|
| 明文 HTTP/1 文件 8 MiB | 8 | 250 → 2,642 | 3,149.82 → 304.56 | 5.61 → 5.20 | 33.200 → 6.674 |
| 明文 HTTP/1 文件 1 MiB | 8 | 1,890 → 20,544 | 419.19 → 43.62 | 5.73 → 5.20 | 4.652 → 0.718 |
| 明文 HTTP/1 文件 64 KiB | 32 | 17,688 → 72,123 | 46.28 → 12.12 | 7.43 → 5.28 | 2.611 → 0.693 |
| TLS HTTP/1 文件 1 MiB | 8 | 1,238 → 1,258 | 713.31 → 698.61 | 6.09 → 6.36 | 7.526 → 7.385 |
| HTTP/1 反代 4 KiB | 32 | 74,682 → 95,763 | 10.31 → 8.34 | 5.23 → 5.04 | 0.503 → 0.398 |
| HTTP/1 反代 2 B、1 KiB 请求头 | 32 | 91,964 → 89,813 | 8.60 → 8.71 | 5.28 → 5.07 | 0.427 → 0.456 |
| HTTP/1 内联 64 KiB | 32 | 33,402 → 81,505 | 25.17 → 10.08 | 7.43 → 5.26 | 1.033 → 0.486 |
| HTTP/1 上传 64 KiB | 32 | 70,292 → 89,847 | 12.99 → 9.71 | 5.55 → 5.28 | 0.857 → 0.407 |
| HTTP/2 上传 64 KiB | 32 | 13,054 → 20,049 | 69.48 → 43.67 | 5.46 → 5.39 | 2.738 → 2.002 |
| HTTP/2 内联 64 KiB | 32 | 19,128 → 20,998 | 47.32 → 43.23 | 5.71 → 5.73 | 2.328 → 2.230 |

[另做的 46 轮计数](benchmarks/http/http-copy-counters.csv)以链接器包装 libc，内联、手写循环、内核及分配器内部复制可能未计入。分配字节为 malloc、calloc、realloc 的请求量。各项均按单请求统计。

- **大文件。** 该版 Linux、macOS 上明文 HTTP/1 对至少 64 KiB 的文件由文件线程使用 [sendfile](../modules/http/src/static_files/sendfile.rs)，每批至多 256 KiB，必要时从同一描述符的剩余范围回退。8 MiB 文件的 memcpy 从 16,780,607 降到 685 B，sendfile 成功传输 8,388,608 B。正文吞吐从 1.96 升到 20.64 GiB/s。TLS、HTTP/2、HTTP/3 未走此路径。后续 Linux [小文件直发](http-static.md)单独测试。
- **转发与流水线。** 允许合并已收齐的至多 4 KiB 定长正文，较大预读正文用向量写，短写按实发偏移继续。64 KiB 反代的 memcpy 从 83,292 降至 9,440 B。按游标消费完整请求后，流水线深度 204 的 memmove 从 4,060 降至 0 B，4 条连接吞吐从 232,246 升到 251,705 RPS。此项延迟按整批统计。
- **上传。** 确认丢弃正文后仍校验分帧、长度和流控。HTTP/2 上传 64 KiB 的分配从 313,045 降至 67,675 B。9,000 RPS 下实际 P99 从 0.393 增至 0.854 ms，发起滞后 P99 从 0.076 增至 1.289 ms。独立计时线程补测的实际 P99 从 0.542 降到 0.336 ms。两种发压方式均降低服务端 CPU，尾延迟方向却不同。另一个 HTTP/2 内联下载场景的 P99.9 从 3.121 增至 3.761 ms。

<a id="http-h1-client"></a>
## 从端到端长尾中分辨客户端开销

短头与长头分别为 40 B、1,024 B，32 条预热长连接各一笔在途，明文直连 `/bench` 并校验 `200 ok`。CPU 0 为 worker，1、2 为客户端。每项 6 轮，Go 1.22.1 预热 400 ms、满载 1.5 秒，定速 1.6 秒。wrk 4.1.0 双线程测 2 秒，Lua 回调前记录延迟，使用补偿直方图。两种工具仅在各自组内比较。

**先固定客户端。** [三版同测](benchmarks/http/http-followup-load.csv)的 `base`、`prior`、`final` 分别为 `c202dd2`、分阶段优化及后续日期缓存与反代改进。短头吞吐 209,296 → 226,657 → 237,716 RPS，Go 全程 P99.9 却为 0.758 → 1.603 → 1.959 ms。[定速 13 万 RPS](benchmarks/http/http-followup-fixed.csv)下后两版短头 P99.9 从 0.275 降至 0.269 ms，长头从 0.311 增至 0.339 ms。[反代正文对照](benchmarks/http/http-followup-large.csv)的 1、4 KiB 吞吐分别提高 1.8%、1.6%。单上游 2 B 的吞吐也提高 2.0%，但 P99.9 从 0.550 升至 0.609 ms。

**对齐同一笔请求。** [TCP 回环计时](benchmarks/http/http-followup-kernel.csv)按端口与双向序号匹配 10,885,906 次请求。最终构建 Go 全程至少 1 ms 的有 8,171 次，回环包间隔达到该阈值的仅 26 次。回环包含 TCP、排队和服务端成本，不含发包前与回包后的客户端调度。发生时间戳倒序的组整组重测，定速采样反复倒序未采用。[单线程 epoll 客户端](benchmarks/http/http-followup-epoll.csv)测得三版短头 P99.9 为 0.317 → 0.282 → 0.271 ms。[Go 并行度改为 1](benchmarks/http/http-followup-procs1.csv)后两版短头为 0.349 → 0.368 ms。

**再固定服务端。** [客户端三方对照](benchmarks/http/http-h1-client.csv)按六种顺序运行。旧客户端、新客户端强制标准库、自动校验的结果如下。

| 头部 | 吞吐 RPS | 实际 P99.9 ms | 客户端 CPU µs/请求 |
|---|---:|---:|---:|
| 40 B | 232,956 → 236,457 → 240,645 | 1.496 → 1.332 → 0.280 | 4.84 → 4.83 → 3.71 |
| 1,024 B | 214,264 → 211,333 → 217,651 | 1.267 → 0.970 → 0.316 | 5.21 → 5.11 → 3.78 |

[Go 跟踪](benchmarks/http/http-h1-trace.csv)另匹配 4,597,888 次请求。并行度 2 时，旧客户端至少 1 ms 的 6,337 次请求平均耗时 2.297 ms，其中等待 goroutine 从就绪到运行为 1.592 ms，占 69.3%。自动校验将慢请求比例从 0.741% 降至 0.245%，仍有一次无跟踪短头测量的 P99.9 达到 1.561 ms。

[快速校验](../tools/http-load/h1.go)仅接受完整缓冲且字段布局匹配的定长响应，逐字节验证内容，其他布局或分片交给标准库。[166 B 完整输入微基准](benchmarks/http/http-h1-parser.csv)中，Linux 解析从 724 降到 56 ns，每请求从分配 12 次共 824 B 降到零。固定自动校验客户端更换服务端 `c202dd2` → `59ce374`，长头 P99.9 从 0.417 降到 0.313 ms。[wrk 独立对照](benchmarks/http/http-h1-wrk.csv)从 0.413 降到 0.345 ms，但 P95 从 0.220 增至 0.277 ms。

<a id="http-h1-scheduling"></a>
### 区分客户端亲和性与服务端调度

[Go 调度复测](benchmarks/http/http-h1-scheduling-go.csv)固定 `GOMAXPROCS=1` 和自动校验。以 `27bbdbd` 为参照，单独将客户端从两个逻辑 CPU 限到一个，长头吞吐从 223,909 提高到 242,634 RPS。仅换服务端为 227,487 RPS，两项均改为 252,453 RPS，仍比历史标准库客户端的 263,142 低 4.06%。独立 `parser` 组单核改用标准库使长头吞吐提高 5.94%，P99.9 从 194 增至 358 µs。

当时在 HTTP 已选批次内优先处理更久未获服务的连接，并复用独立的 8 KiB 读缓冲。固定两个客户端 CPU、并行度 2 时，短头 P99.9 从 285 降至 207 µs，长头从 310 降至 204 µs，P50 分别增加 4、2 µs。后续 Linux 直接派发的变化见[分机复测](http-proxy-linux.md)。

[wrk 三版对照](benchmarks/http/http-h1-scheduling-wrk.csv)的长头 P95 依次为 203、262、157.5 µs，吞吐为 178,898、207,085、223,993 RPS。相对 `27bbdbd`，6 对长头 P95 均降低，P99.9 有一轮达到 2,253 µs。最初 72 秒计划的宿主文件时间跨度超过 15 分钟，三版均有百毫秒尖峰，整组另存后按原条件重跑。正式 144 轮 Go 与 wrk 合计 57,175,406 次请求，无错误或 TCP 重传。

<a id="reproduce"></a>
## 如何复测

在仓库根目录执行。Linux 进程测试需同时装配 default 和 https。跨版本比较时分别装配，每轮更换同一套测试程序指向的可执行文件。旧版本可能不接受新增配置，先核对兼容性。功能回归与计时测试分开运行。

```sh
cargo bench --manifest-path modules/http/Cargo.toml --bench parser
cargo bench --manifest-path modules/http/Cargo.toml --bench byteclass
for plan in default https; do
    cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build \
        --plan "builds/$plan.toml" --output-dir "target/assembled/$plan" --release
done
export AEG_MAIA_TEST_BIN="$PWD/target/assembled/default/target/release/aeg-maia"
export AEG_MAIA_TLS_TEST_BIN="$PWD/target/assembled/https/target/release/aeg-maia"
cargo test --locked --manifest-path modules/http/Cargo.toml --lib
cargo test --locked --release --features runtime-tests --test http_runtime --test https_runtime
AEG_MAIA_BENCH_PROXY_REQUESTS=5000 cargo test --locked --release --features runtime-tests \
    --test http_runtime -- --ignored --nocapture --test-threads=1 small_proxy_round_trips
cargo test --locked --release --manifest-path modules/http/Cargo.toml --lib \
    upstream_contention_benchmark -- --ignored --nocapture
```

按[压测工具说明](../tools/http-load/README.md)准备隔离 Linux 容器，在含 `run.py` 和已装配程序的目录运行。示例每次测一个版本，交换先后顺序。单核对照将 `--client-procs` 和 `--client-cpus` 设为 1，标准库对照加 `--h1-parser stdlib`。

```sh
python3 run.py --no-shaping --workers 1 --pool 128 --isolate-cpus --client-cpus 2 \
    --client-procs 2 --modes inline --static-bytes 8388608 --concurrency 8 --duration 4600 --rounds 1
python3 run.py --no-shaping --workers 1 --isolate-cpus --client-cpus 2 --client-procs 2 \
    --modes inline --h1-head-bytes 1024 --concurrency 32 --duration 1500 --rounds 1
python3 run.py --no-shaping --workers 1 --pool 128 --isolate-cpus --client-cpus 2 \
    --client-procs 2 --origin-cpus 1 --origin-procs 1 --streams 8 --modes h2 \
    --upload-bytes 65536 --concurrency 32 --duration 1450 --rounds 1
```
