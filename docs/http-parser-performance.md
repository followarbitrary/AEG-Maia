# HTTP/1 请求头 SIMD / 增量扫描

## 实现边界

- 请求行 CRLF、头部终止标记 CRLFCRLF 使用 `memchr::memmem` 搜索；换行校验使用 `memchr2_iter` 跳过普通字节。分隔符搜索由依赖选择 SIMD 实现，不要求 nightly 或全局 AVX2 编译选项；字符分类另有下述显式架构后端，unsafe 仅封装在有边界检查的向量加载/调用中。
- worker 连接保留扫描游标，只扫描追加数据及最多 3 字节的分隔符重叠；跨读取的尾 CR 会再检查其新到达的后继。细分片头部累计扫描由 O(H²) 降为 O(H)，完整头部仅做一次字段解码。
- 请求行错误上下文首次找到 CRLF 时建立，但协议错误仍等待完整头部的换行和 UTF-8 检查，不提前改变错误优先级。请求行在上下文识别和完整头部解码时各验证一次，不随分片数重复解析。
- 保持原有头部字节上限、400/431/505 优先级、HEAD 错误响应、TE+CL 等严格校验、正文与 pipeline 边界。chunked 解码逻辑未改。

## 运行基准

```sh
cargo bench --manifest-path modules/http/Cargo.toml --bench parser
```

基准直接编译生产解析器源码以访问内部 `RequestParser`，不扩大其公共 API。每请求新建解析器；增量模式向预分配缓冲追加数据后，把累计切片交给同一个解析器。每项至少测量 100ms（慢项至少一个完整批次），不将重复提交的累计切片大小算入有效吞吐。Cargo 的 harness=false bench 带 `cfg(test)`，因此包含测试计数器开销；这些是纯解析诊断数据，不是完整服务吞吐或延迟。

## 本机前后对照

2026-12-14，Windows x86_64，AMD Ryzen 7 9700X，rustc 1.97.1。旧解析器来自 `0079f433bf726228d30af54dd0a15a1e3332ca29`；保存旧源码后，以相同基准程序、类型和依赖链接、Edition 2024、opt-level=3、cfg(test)、无 target-cpu=native 编译对照。旧/新依次运行三轮，以下取每项每请求耗时的中位数。

| 场景 | 优化前 | 优化后 | 前/后耗时比 |
| --- | ---: | ---: | ---: |
| 35B GET，完整输入 | 301.0ns | 311.4ns | 0.97× |
| 16KiB 头，完整输入 | 14.28µs | 8.81µs | 1.62× |
| 16KiB 头，1B 分片 | 77.02ms | 210.63µs | 366× |
| 16KiB 头，64B 分片 | 1.222ms | 18.44µs | 66× |
| 16KiB 头，1024B 分片 | 85.39µs | 10.89µs | 7.84× |
| 64KiB 头，完整输入 | 64.12µs | 38.94µs | 1.65× |
| 64KiB 头，1B 分片 | 1.219s | 940.33µs | 1296× |
| 64KiB 头，64B 分片 | 19.15ms | 104.41µs | 183× |
| 64KiB 头，1024B 分片 | 1.265ms | 64.47µs | 19.6× |

主要收益来自消除重复扫描，完整长头另有 SIMD 搜索收益。短 GET 未见收益，本次中位数约慢 3.5%；不能据长头结果宣称所有请求都更快。1B 分片是解析器最坏输入测试，不模拟真实 TCP 分段/合并或 worker 每 tick 的 I/O 预算；累计耗时不是单 tick 停顿。

## 正确性验证

- HTTP 模块 181 个单元测试通过（新增 18 项扫描回归），含真实 loopback / TLS 的模块内测试；Clippy all-targets（-D warnings）、rustfmt 通过。
- 回归覆盖 SIMD 邻界、所有短头切分与终止标记分片、128/16384/65536 字节边界、畸形 CRLF、错误优先级、HEAD 上下文、二进制正文及 pipeline/reset。测试计数器保证单字节输入的头部扫描总工作不超过 10H+128，且完整头部只解码一次。
- 临时新旧实现差分程序对 30,000 组确定性变异输入进行 242,065 次增量步骤比较，解析结果、错误状态/文本和错误上下文均一致；这不是穷尽证明。
- 未执行 Linux master/worker 进程级集成测试；不将 Windows 编译或模块测试视为该部分的运行验证。

## 显式 x86_64 / AArch64 字符分类后端

`modules/http/src/byteclass.rs` 用于 token、请求 URI 和 header value 的逐字节合法性检查（调用方仍分别负责 token 非空、URI 以 `/` 开始、头部 UTF-8 等限制）。CRLF 查找和上一节的增量扫描逻辑不变。

- x86_64：运行时检测 SSSE3，通过 `_mm_shuffle_epi8` 做高/低 nibble 双表查找，`_mm_and_si128` 相交，`_mm_cmpeq_epi8` + `_mm_movemask_epi8` 检查非法 lane。高 nibble 使用 16bit shift 后再 mask，避免相邻字节污染。
- AArch64 运行时检测 NEON。通用路径通过 `vqtbl1q_u8` 查表、`vandq_u8` 相交、逐字节 `vshrq_n_u8` 提取高 nibble，最后用 `vminvq_u8` 归约。字段值达到 16 字节时，先比较 DEL，再用 `vqtbx2q_u8` 查表判定 0 到 31 范围内的控制字节。每满 32 字节就合并两个向量的非法字节标记，只做一次水平归约。
- 长度小于 8 字节时使用标量。8 到 15 字节时，分别读取首尾各 8 字节并拼成一个向量。长度达到 16 字节时，最后不足一个向量的部分从切片末尾向前取 16 字节。重复检查重叠区域不影响布尔结果。所有加载都在切片内，不支持相应指令的 CPU 自动回退到标量。
- HTTP/2 和 HTTP/3 的普通字段名使用 `LowerToken`，一次查表同时检查 token 语法和小写约束。伪字段仍按名称和顺序单独校验。
- HPACK 和 QPACK 的 Huffman 解码先尝试按 5 字节一组读取连续五位码，可表示 `012aceiost` 中的任意字符。每组完整解出 8 个字符才推进输入。首次遇到更长的码，或剩余不足 5 字节时，从该组起点切回共享的 12 KiB 只读转移表，每步处理 4 位。合法结束状态包括根节点和全 1 的 1 到 7 位 EOS 前缀。测试以逐位解码器为参照，覆盖全部双字节输入、短码与长码切换、错误填充，以及超限后继续校验和立即停止两种模式。
- HeaderValue 仍允许 TAB 和所有非 ASCII 字节，拒绝其他 ASCII 控制字符和 DEL；URI/token 仍拒绝非 ASCII，未改变旧协议规则。

### 早期增量扫描与 SIMD 分类基准（32 字节起启用 SIMD）

同一台 Ryzen 7 9700X / Windows x86_64 / rustc 1.97.1，未启用 target-cpu=native，原生后端检测为 `ssse3`。本轮先为**上一版增量扫描 + memchr、字符分类仍为标量**编译保存基准二进制，再加入显式 SIMD 分类器；每轮顺序运行旧/新解析和标量/原生分类基准，共三轮，每项至少 100ms。以下为各项中位数，不应与前节另一批测量直接混算。原始逐轮耗时见 [CSV](<http-parser-arch-benchmark.csv>)。

| 完整请求解析场景 | 上一版 | 显式 SIMD | 前/后耗时比 |
| --- | ---: | ---: | ---: |
| 35B GET | 321.5ns | 318.1ns | 1.01× |
| 1024B URI | 1170.6ns | 757.1ns | 1.55× |
| 8192B URI | 6576.8ns | 3554.6ns | 1.85× |
| 60 个字段，5915B 请求头 | 8437.9ns | 7851.3ns | 1.07× |
| 16KiB 头 | 8169.9ns | 4805.0ns | 1.70× |
| 64KiB 头 | 31698.5ns | 23737.7ns | 1.34× |

分类器纯校验微基准使用合法字节、非对齐切片，包含运行时分派开销；不包含内存分配、UTF-8 校验或请求字段构建。

| 1024B 字节分类 | 标量 | SSSE3 | 前/后耗时比 |
| --- | ---: | ---: | ---: |
| Token | 310.76ns | 24.46ns | 12.70× |
| Header value | 284.98ns | 24.72ns | 11.53× |
| URI | 305.90ns | 26.18ns | 11.68× |

该批历史测试的短输入仍是标量路径，不能将分类器的 11–13× 解读为完整 HTTP 服务吞吐提升。64KiB 场景存在较明显轮次波动；所有数字仅表示本机微基准，不含网络、调度、日志或 TLS 成本。逐字节分片仍主要受调用/增量状态开销支配，本轮额外收益很小。

```sh
# 完整解析与独立标量/原生分类器对照
cargo bench --manifest-path modules/http/Cargo.toml --bench parser
cargo bench --manifest-path modules/http/Cargo.toml --bench byteclass

# 独立分类器也可直接在真实 ARM Linux 上编译运行（无需整个 runtime 依赖）
rustc --edition=2024 -O modules/http/benches/byteclass.rs -o /tmp/http-byteclass-bench
/tmp/http-byteclass-bench

# 没有 ARM 硬件时，只做代码生成验证，不是 benchmark
rustup target add aarch64-unknown-linux-gnu
rustc --edition=2024 -O --target aarch64-unknown-linux-gnu --emit=asm modules/http/benches/byteclass.rs -o target/byteclass-aarch64.s
```

### 架构正确性与验证边界

- x86_64：186 个模块测试通过，Clippy all-targets `-D warnings` / rustfmt 通过。新增 5 个分类测试以独立规范穷举 256 种字节、每个 SIMD lane、32 种非对齐起点、0..80 长度及尾部边界；同时比较标量、分派入口和直接原生后端。
- 实际 x86 汇编确认包含 `pshufb` / `pand`；AArch64 standalone 分类器、基准及测试 metadata 已交叉编译，汇编确认包含 `tbl` / `and v*.16b` / `uminv`。
- 当前主机和 WSL 均为 x86_64，没有 ARM 实机或可用模拟器。**未执行 NEON 后端或 ARM benchmark，不能据 x86 数字推断 ARM 性能。** ARM 测试运行与性能验证仍需真实 ARM runner；即使以后有 QEMU，其计时也不能作为 ARM 实机性能。

## Parser 直接结构扫描集成

在字符分类后端之外，`byteclass/search.rs` 提供返回首次匹配位置的安全入口 `byteclass::find`，由生产 `parser.rs` 直接调用：

1. `parse_request_line` 以 SIMD 搜索两处空格，并拒绝版本字段内额外空格，保持原先精确三段和 400/505 语义。
2. `HeadLines` 以 SIMD 查找 CR，拆分已验证头部中的 CRLF 行。
3. `parse_head` 以 SIMD 查找每个字段的首个冒号；字段值中的后续冒号保持原样。

x86_64 小于 16B 使用标量，其他使用基线 SSE2 compare/movemask/trailing_zeros，长度至少 64B 且检测到 AVX2 时改为 32B compare/movemask；尾部只扫描尚未处理的 suffix。AArch64 使用 NEON vceqq/vmaxvq/vbslq/vminvq 返回首个匹配，其他架构标量回退。所有完整向量加载均受切片边界限制。

这些操作在有界增量 framing、CRLF 和整头 UTF-8 校验之后执行；扫描位置都为 ASCII 分隔符，因此字符串切片不会落入 UTF-8 continuation byte。未替换前面的 memchr 增量 framing，也不将正文或 pipeline 当作头部。

### 本轮前后对照

环境同前，三轮顺序对照的每请求中位数；本轮的“集成前”**已经包含上一轮 SSSE3/NEON 字符分类**，仅结构解码尚使用 str split。原始数据见 [CSV](<http-parser-direct-benchmark.csv>)。

| 完整请求解析 | 直接集成前 | 直接集成后 | 前/后耗时比 |
| --- | ---: | ---: | ---: |
| 35B GET | 327.5ns | 286.2ns | 1.14× |
| 1024B URI | 778.8ns | 457.2ns | 1.70× |
| 8192B URI | 3656.4ns | 1514.0ns | 2.42× |
| 60 个字段 | 7726.1ns | 6072.9ns | 1.27× |
| 16KiB 头 | 4896.6ns | 1564.0ns | 3.13× |
| 64KiB 头 | 18270.2ns | 9200.3ns | 1.99× |

以上仍是本机纯解析微基准，不是服务吞吐；同前一节的跨批次数字不可直接混算。

本轮验证：193 个 HTTP 模块测试通过，新增 4 个搜索后端测试和 3 个 parser 结构解码回归；Clippy all-targets -D warnings / rustfmt 通过。搜索测试覆盖 256 种 needle、0..80 长度与全部匹配位置、非对齐切片、首匹配优先、多块/尾部和 8192 组随机差分。parser 使用旧 tokenizer 作为参考锁定错误语义；完整解析的 242,065 次新旧增量步骤比较一致。AArch64 搜索代码和测试 metadata 交叉编译通过，但仍未实机运行。
