# HTTP/1 反代压测基线与积压排查

[返回文档目录](README.md) · [指标口径](#measure) · [准入与连接池](#http-proxy-retest) · [低并发和长尾](#http-proxy-c32) · [20 万 RPS 回环](#http-proxy-200k-linux) · [三机对照](#http-proxy-split-linux) · [复现](#reproduce)

2026-12-17 至 22 日的 Linux 压测从同机回环逐步转到三台虚拟机。**同机最常见的放大机制是固定连接等待前一请求。** 明显偏载、多个进程同步降速、空闲上游反复淘汰都能触发或延长等待。分机后又定位到网络处理集中和静态运行库读钟的额外开销。即使闭环吞吐超过 20 万 RPS，仍未证明能在每个 15 秒窗口内稳定完成 300 万次请求。

本文记录当时实测的版本和参数，按问题归纳各次试验。后续的单层 epoll、worker 限批、全链路追踪和 Nginx 对照见 [Linux 分机反代复测](http-proxy-linux.md)。

<a id="measure"></a>
## 如何读这些数字

- **场景**。单个上游、明文 HTTP/1.1 长连接、`GET /bench`，检查状态 200 和完整的两字节 `ok`。关闭访问日志。每条连接最多一个在途请求，下游不重试、不重拨。闭环在完成后立即发下一笔，定速按原计划补发，迟到请求仍收尾。另标协议或正文大小的试验单列。
- **时间**。实际耗时从发起到客户端校验完成。计划耗时还包括发起前等待。固定派发时，512 条连接在 13 万和 20 万 RPS 下的同路计划间隔分别约为 3.938 和 2.56 ms。某一请求发起晚了，且完成时已经越过下一计划，就会拖慢下一笔。要拆分尾部，应取同一批慢请求的各阶段耗时，不能相减两列 P99。
- **积压**。以下无失败定速轮中，截止积压等于计划量减窗内完成量，也等于未发加在途。在途上限 512 笔，超过部分必然未发。平均积压是全窗积压曲线面积除以时长，旧诊断曾用每毫秒末采样近似，后来的客户端逐请求计算与窗口的重叠时间。窗口 RPS 只计按时完成，延迟分位数包含收尾。恰好截止时发起计未发，恰好截止时完成计成功。
- **比较**。箭头只比较同一行的基线与改动版。通常交替先后次序，每轮独立启动，逐列取各轮中位数，分项中位数可能无法相加。平均积压的轮中位数与所有轮次的算术平均值含义不同。逐对差先在同组内相减再取中位数，和两列中位数之差可能方向相反。不同批次、探针版、干预轮不混算。
- **环境**。回环主组在 M3 Pro 上的 Podman Linux ARM64 虚拟机内运行，4 vCPU、4 GiB，只有回环接口，无网络整形。Rust 1.95.0、musl Release，Go 1.22.1 客户端和模拟上游各用 `GOMAXPROCS=2`。早期以 `39a5f2c` 加工作区改动为基础，逐连接预热至少 500 ms。后续常用 400 ms。轮次对应的二进制摘要优先于提交号。

<a id="http-proxy-retest"></a>
## 先排除连接失败和上游重建

最初的 453 次 EOF 都发生在等待上游期间。共享准入表的锁重试耗尽，跨轮保留缓冲无法登记增额，其中 452 次从 40 B 增至 286 B。另一次集中建连时，单 IP 和全局上限均为 1,024，只有 512 个客户端，首个请求仍得到 503。客户端端口和 worker 日志对齐后，确认该次在更新准入表前已锁忙。更早仅保留客户端响应的一次 503 仍无法归因。

[共享准入](../modules/http/src/admission/shared.rs)将锁忙、超限和共享区故障分开处理。该轮对额度申请加入每 worker 每次刷新间共享的 2 ms 额外重试软预算。预算除以连接上限至少为 32 KiB 时，反代可复用已登记的至多 512 B 的 HTTP/1 额度，关闭时退还。持续锁忙仍可能拒绝连接。排查时分别检查 `admission_busy` 和 `buffer_limit`。

| 复测 | 观察 | 解释 |
|---|---|---|
| 2 或 4 worker，128 或 512 并发，池 256 | 原 24 轮均失败，修复后 24/24 通过，核对 10,846,851 笔响应。另 40 轮集中接入未复现 503 | 原版没有完整的吞吐基线 |
| 1 worker，128 并发，池 32 → 128 | 闭环 63,118 → 78,138 RPS，每千笔新建 TCP 188.01 → 0，收尾 RSS 5.18 → 5.31 MiB | 空闲上游按需保留，池按 worker 独立计数 |
| 同上，7.2 万 RPS × 4 秒 | 计划 P99 663.860 → 0.690 ms，截止积压 32,566 → 12 | 减少拨号可以改善临界负载的积压 |
| 9 万 RPS × 4 秒，池 128，1 / 2 / 4 worker | 截止积压 45,835 / 20 / 10，计划 P99 576.754 / 48.759 / 0.667 ms | 两个 worker 能追上进度，窗口内仍有明显等待 |

同批还把完整定长短响应的合并上限提高到 2 KiB，不等待未到的分片。1,025 和 2,048 B 的吞吐增加 7.0% 和 16.9%，1,024 和 2,049 B 对照点变化均小于 1%。两个版本也包含准入和定时器差异。修复版 186 轮共校验 52,671,132 笔响应，窗口内完成 52,312,895 笔。[按条件汇总](benchmarks/proxy/loopback/http-proxy-retest.csv)中的 `p0` 为断连复测，`accept` 为集中接入，`size` 为正文边界，`rate` 为定速。

<a id="http-proxy-c32"></a>
<a id="http-proxy-p99"></a>
## 为什么吞吐增长而 32 并发 P99 上升

单 worker、32 并发已足以区分监听开销和重建开销。池 32 与 128 的首次 6 对中，后者的吞吐中位数低 5.77%，但两边均无重建。168 笔至少 20 ms 的响应集中在两个慢轮。用同一二进制轮换显式 32、显式 128、默认 128 和重复显式 32，共 32 轮，RPS 中位数分别为 80,217、81,388、80,530 和 79,900，未复现稳定的容量影响。

| 同批改动 | 组合 | 窗内 RPS | 实际 P99 ms | worker CPU µs/请求 |
|---|---|---:|---:|---:|
| 保留一次性读监听并加池压力保护 | 池 128，闭环 2.2 秒，8 对 | 79,840 → 83,671 | 0.543 → 0.677 | 10.26 → 9.44 |
| 同上，改为定速 | 8 万 RPS × 2.4 秒，4 对 | 79,725 → 79,995 | 0.551 → 0.380 | — |
| 复用只读监听，缓存当秒 HTTP 日期 | 闭环 2.2 秒，10 对 | 83,809 → 86,116 | 0.661 → 0.651 | 9.40 → 9.12 |
| 同上，延长时间 | 闭环 7 秒，8 对 | 84,159 → 85,057 | 0.663 → 0.657 | 9.39 → 9.21 |

等待上游头时，符合条件的明文连接保留一次性读通知。32 并发下，每次上游归还对应的下游注册和删除次数从 1.997 降至 0.0022。512 并发下无保护候选每千次归还淘汰从 5.21 增至 59.32，增加池压力保护后回到 5.96。上述计数包含预热与退出，仅用于验证机制。定速 8 万时，计划 P99 从 30.139 降至 0.479 ms，截止积压从 659.5 降至 12。闭环历史值 0.543 ms 只适合作为同条件参照。

[监听复测](benchmarks/proxy/loopback/http-proxy-c32.csv) · [P99 配对与新建连接](benchmarks/proxy/loopback/http-proxy-p99.csv)

<a id="http-proxy-isolation"></a>
<a id="http-proxy-four-cpu"></a>
<a id="http-proxy-four-cpu-followup"></a>
## 分核和压测端并行度的影响

同一基线在 8 vCPU 虚拟机里，三方共享前 4 核、自由使用 8 核、建连前分开绑定时，32 并发的 P99 分别为 0.635、0.542、0.527 ms。绑定改变调度和缓存局部性，若发生在预热前还会改变连接分布。恢复原 4 vCPU 后，默认调度下 P99 为 0.637 → 0.631 ms，同机分核下为 0.485 → 0.468 ms。两种条件各 10 对。

后续改动减少写完短响应后的无效读，复用经校验的 Host 字节，并复核 HTTP/2 单连接的变化。短响应计数版中 131,072 次紧随写入的读操作有 130,949 次返回 WouldBlock。以下为 12 月 18 日单独重建交付物后的 38 轮验证，见 [verify 各组](benchmarks/proxy/loopback/http-proxy-followup.csv)。协议对照中的 HTTP/2 为内联响应。

| 自由调度场景 | 对数 | RPS | 实际 P99 ms |
|---|---:|---:|---:|
| 1 worker、32 连接，压测端和上游各 2 | 4 | 93,628 → 95,673 | 0.588 → 0.568 |
| 同上，仅压测端并行度降至 1 | 3 | 98,265 → 99,881 | 0.482 → 0.480 |
| HTTP/2 单连接、32 流 | 4 | 162,408 → 178,458 | 0.758 → 0.543 |
| 4 worker、512 连接闭环 | 4 | 204,459 → 206,588 | 6.651 → 6.490 |
| 4 worker、512 连接、13 万 RPS × 6.5 秒 | 4 | 129,993 → 129,993 | 4.216 → 2.827 |

最后一行计划 P99 从 36.950 降至 3.787 ms，但最差轮按 25 ms 采样的最低等效核数分别为 1.51 和 2.66，不能把整段差异归给代理。另一组满载对照中，同一程序把池从 128 调到 256，预热后新建 TCP 中位数从 10,913 降至 0，吞吐增加 6.93%。同样改池的早期 10 对定速诊断中计划 P99 却从 2.740 升到 4.235 ms。

[隔离配对](benchmarks/proxy/loopback/http-proxy-isolation.csv) · [各池容量](benchmarks/proxy/loopback/http-proxy-pool.csv) · [4 vCPU 对照](benchmarks/proxy/loopback/http-proxy-four-cpu.csv) · [追加满载](benchmarks/proxy/loopback/http-proxy-expanded.csv) · [协议路径](benchmarks/proxy/loopback/http-proxy-protocols.csv) · [协议吞吐复核](benchmarks/proxy/loopback/http-proxy-protocol-check.csv)

<a id="http-proxy-stallprobe"></a>
## 从首次停顿到串行积压

以每毫秒末累计应发减已发得到未发数。首次达到 512 时，向前回溯到连续至少 64 笔未发的起点，用于定位而非判定成功。再对照同一时段的在途、各 worker 完成数、上游收包和宿主采样跨度。

- **首次降速和后续放大**。13 万 RPS 的一个共享 4 核样本中，四个 worker 分到 121、129、127、135 条连接。第 725 ms 的 130 笔计划中有 38 笔在等上一请求，另有 83 笔已可发却迟到至少 1 ms。到第 739 ms，130 笔中已有 129 笔在等上一请求。[首次积压数据](benchmarks/proxy/loopback/http-proxy-stalls.csv)
- **短暂停顿无法解释全部积压**。历史计划 P99 为 217.005 ms 的一轮，实际最长仅 46.242 ms。同构建复现 208.783 ms 时，四核唤醒探针共同迟到 5.391 ms，最多新增约 701 笔计划。前后 376 ms 内到期 48,880 笔，只完成 33,726 笔，未发数最高 15,660。最慢 1% 的平均计划耗时中有 98.14% 在等前序。[历史摘录](benchmarks/proxy/loopback/http-proxy-stallprobe-history.csv) · [探针逐轮](benchmarks/proxy/loopback/http-proxy-stallprobe.csv)
- **先后顺序**。另一构建同组的计划 P99 为 607.183 ms，最长四核共同迟到前已有 51,661 笔未发，截止剩 41,967 笔。单看共同迟到无法定位最初原因。宿主采样间隙可达 34.178 ms，不能推断精确抢占顺序。[探针窗口](benchmarks/proxy/loopback/http-proxy-stallprobe-windows.csv) · [宿主窗口](benchmarks/proxy/loopback/http-proxy-host-windows.csv) · [无服务端探针复核](benchmarks/proxy/loopback/http-proxy-host-check.csv)

受控对照只暂停隔离容器内的测试进程，分别暂停上游、压测端或 worker。比较恢复速度时，从恢复信号起，找到该波未发峰值后连续五个毫秒桶未发都不超过 64 的起点。历史自然尖峰缺少完整同步时序，不能仅靠相近的计划 P99 推断是哪一端先停。[恢复对照](benchmarks/proxy/loopback/http-proxy-recovery.csv) · [受控暂停](benchmarks/proxy/loopback/http-proxy-followup-pauses.csv) · [自然停顿窗口](benchmarks/proxy/loopback/http-proxy-followup-windows.csv)

<a id="http-proxy-200k-linux"></a>
<a id="http-proxy-tail-linux"></a>
## 20 万 RPS 回环的第一轮定位

以下各行均为 4 worker、512 条连接、单 worker 空闲池 128。首轮从 `9651e36` 出发，高压借不到上游时允许先让出、至多复查三轮，同时减少下游读监听切换。第二轮用上一版作同批基线，加入接入偏载提示、唤醒器和小缓冲复用。统计来自合入后续自适应接入批次前的版本。

| 改动 | 时间 × 配对数 | 计划 P99 ms | 截止积压 | 截止改善对数 |
|---|---|---:|---:|---:|
| 复查与监听 | 4 秒 × 12 | 170.304 → 30.707 | 14,691.5 → 1,052.5 | 9 |
| 同上 | 15 秒 × 4 | 93.43 → 45.10 | 445.5 → 307 | 2 |
| 接入偏载与复用 | 4 秒 × 24 | 8.169 → 7.007 | 286 → 353.5 | 9 |
| 同上 | 15 秒 × 8 | 428.584 → 46.768 | 45,149 → 576 | 6 |

首轮 4 秒组窗口完成率从 97.221% 升到 99.443%，实际 P99 只从 6.192 降到 5.630 ms。原版最坏一轮截止 100,348 笔，其中 99,836 笔尚未发起。独立计数版每千次归还的满池淘汰从 23.91 降至 4.50，下游监听变更从 610.33 降至 34.44。首轮单 worker、32 并发吞吐回退 1.38%，第二轮的连续 8 组比上轮提高 3.0%，比首次优化前提高 1.4%。[首轮逐次数据](benchmarks/proxy/200k/proxy-200k-runs.csv) · [worker 分配](benchmarks/proxy/200k/proxy-200k-workers.csv)

第二轮 15 秒组仍有一轮计划 P99 达 1,626.34 ms，实际最长仅 49.12 ms，截止 238,891 笔。正式版没记单连接归属，不能认定该轮由偏载触发。另做的[逐 worker 诊断](benchmarks/proxy/tail/proxy-tail-workers.csv)揭示了两种可重复区分的现象。

- **局部过载**。一个 worker 接入 296 条连接，按比例需完成 115,625 RPS。4 秒内它只完成 377,355 / 462,506 笔，独占 85,151 / 85,167 笔截止积压。限制每批接入量能减少长期偏载机会，无法把已接入连接迁给其他 worker。
- **同步降速**。分配为 126 / 130 / 125 / 131 的另一轮，第 11.0 至 11.2 秒仅完成 31,361 / 40,000 笔，积压从 126 增至 8,765，至 11.8 秒追回到 445。该段只有约 19 次主动打开。均分不能排除同步降速。[第二轮全部样本](benchmarks/proxy/tail/proxy-tail-runs.csv)

<a id="http-proxy-clock-sched-linux"></a>
## 排除时钟异常，验证宿主竞争

早期低并发的首批测试出现数百秒的宿主与客体计时差，历史电源记录也有休眠事件。保留首批并整批重做，不能单独删掉慢轮。随后在 M3 Pro 上用 `caffeinate -dimsu` 防休眠，事后核对 `pmset -g log`，来宾独立采样 REALTIME、MONOTONIC、MONOTONIC_RAW 和 BOOTTIME。防休眠后 `1b0a25c` 的 4 秒组仍有 8/24 轮、15 秒组仍有 4/8 轮计划 P99 超过 100 ms。[时钟记录](benchmarks/proxy/clock/proxy-clock-clocks.csv) · [电源事件](benchmarks/proxy/clock/proxy-clock-power.json) · [基线轮次](benchmarks/proxy/clock/proxy-clock-runs.csv)

每 200 ms 按连接分配给四个 worker 分摊 40,000 笔计划。四者完成率都低于 95% 时记为一次同步降速。只在干预轮同步启动一次宿主 Clippy 检查，4 秒诊断得到以下结果。

| 配对 | 计划 P99 ms，对照 → 干预 | 截止积压 | 同步降速窗口数 |
|---|---:|---:|---:|
| 1 | 9.200 → 1,339.725 | 270 → 213,886 | 0 → 15 |
| 2 | 38.559 → 400.545 | 401 → 43,636 | 0 → 3 |
| 3 | 213.925 → 543.064 | 31,263 → 66,681 | 2 → 4 |

宿主计算负载能触发同类现象，无法据此指定自然尖峰的触发进程。限制来宾 CPU 亲和性的独立 6 对里，计划 P99 中位数从 26.547 降至 5.926 ms，最坏轮却从 69.498 升至 308.436 ms。还需对照[调度区间](benchmarks/proxy/clock/proxy-clock-offcpu.csv)、[各 worker](benchmarks/proxy/clock/proxy-clock-workers.csv)和[短窗完成量](benchmarks/proxy/clock/proxy-clock-windows.csv)。宿主虚拟机进程的性能核时间占比无法直接反映某个线程运行在哪个核上。

<a id="http-proxy-remediation-linux"></a>
<a id="http-proxy-depth-linux"></a>
<a id="http-proxy-cause-linux"></a>
## 分辨接入偏载、上游池不足和低并发抖动

**空闲池限制可保留的连接数，在用连接受其他上限约束。** 双 worker、512 条下游连接即使均分，每个 worker 也要接 256 条。历史计数构建的 6 对闭环实验里，每个池上限 128 时，537,780 次初次未命中有 472,106 次复查成功。其余 65,674 次与满池淘汰、成功拨号和内核主动建连的总数分别相等。上限 512 时四项均为零，吞吐从 182,586 升至 194,605 RPS。另批 128 → 320 虽消除重建，吞吐却从 171,839 降至 154,806 RPS。不能按单轮结果提高默认值。[历史计数差分](benchmarks/proxy/clock/proxy-clock-pool.csv) · [容量复核](benchmarks/proxy/fix/proxy-fix-pool.csv)

三轮改动均另测基线。表中每轮新建 TCP 取双 worker、512 连接、3 秒闭环，计划 P99 和截止积压取四 worker、512 连接、20 万 RPS × 15 秒。各阶段使用同批旧客户端，不计入后来改进样本预留的收益。

| 阶段 | 双 worker 配对数 | 每轮新建 TCP 中位数 | 15 秒配对数 | 计划 P99 ms | 截止积压 |
|---|---:|---:|---:|---:|---:|
| [只读预算提示与按归还进展复查](benchmarks/proxy/fix/proxy-fix-summary.csv) | 4 | 14,054 → 9,593 | 4 | 50.125 → 46.692 | 522 → 286.5 |
| [按剩余份额接入与事件缓冲复用](benchmarks/proxy/depth/proxy-depth-summary.csv) | 8 | 6,048.5 → 6,821 | 4 | 22.740 → 33.094 | 221 → 366.5 |
| [分批复查与归还序号边界修正](benchmarks/proxy/cause/proxy-cause-summary.csv) | 8 | 6,743 → 4,865 | 4 | 36.030 → 21.981 | 376.5 → 537.5 |

1. Linux 64 位共享提示只能估算可用预算，真正增额仍要取得共享区并登记。上游连续归还且空池时允许超过基础三次复查，总让出上限十次，保持原截止时间。把所有请求直接改为固定十次复查的试验反而降低吞吐。[逐轮及 CPU](benchmarks/proxy/fix/proxy-fix-runs.csv)
2. 接入让行减少四 worker 局部超额，4 秒和 15 秒的新建 TCP 总数分别降 71.74% 和 66.59%。15 秒组四对截止积压却全部变大，双 worker 也有七对增加建连。两个 worker 即使平分连接，也填不平合计仅 256 条空闲容量的缺口。[各进程归还与淘汰](benchmarks/proxy/depth/proxy-depth-pool.csv) · [正式与追加批](benchmarks/proxy/depth/proxy-depth-runs.csv)
3. 分批复查根据历史归还进度和空闲上限，给热池更多调度机会。上限 128 的实测路径可从三次扩到七次，之后要有新进展，总上限十次。仍校验上游匹配、DNS、有效期和探活。双 worker 八对均减少建连，总数 57,553 → 39,980。慢上游可能多等几轮，混合上游未做等量压测。[配对差](benchmarks/proxy/cause/proxy-cause-pairs.csv) · [池计数](benchmarks/proxy/cause/proxy-cause-pool.csv)

**保留的回退与校正**。上述三阶段各自的单 worker、32 并发闭环 P99.9 分别为 527 → 548、577.918 → 594.688、527.543 → 531.586 µs。最后一轮正式结果取 `released`，不能合并早期 `post` 和 `final` 候选。第二阶段至少 1 ms 的慢请求中，按完成时刻落在宿主性能核时间占比低于 80% 区间的数量已从 530/783 校正为 647/783。旧脚本覆写了跨时钟插值锚点，原始耗时和正式指标不变。[校正样本](benchmarks/proxy/depth/proxy-depth-slow.csv) · [后续复核](benchmarks/proxy/cause/proxy-cause-slow.csv)

客户端还有独立的分配成本。每路 15 秒至多 5,860 个计划，旧预留只有 2,048 个，多个数组容易同时扩容。新客户端按计划预留，每组最多 4,194,304 个元素，三组合计最多 96 MiB，超过后继续记录。复测须锁定客户端版本。

<a id="http-proxy-backlog-linux"></a>
<a id="http-proxy-deadline-linux"></a>
## 为什么平均积压和截止积压会反向变化

下表均为 20 万 RPS × 15 秒，4 worker、512 条连接、池 128，按轮取中位数。前两行改动相同，客户端和批次不同。第三行在同机另测，第四行在 bj-02 的 2 vCPU x86-64 Linux 内运行三个角色。

| 实验 | 配对数 | 全窗平均积压 | 截止积压 | 截止改善对数 |
|---|---:|---:|---:|---:|
| 时间轮避免同桶反复摘挂，毫秒采样 | 16 | 1,053 → 692 | 397.5 → 465.5 | 10 |
| 同一改动，逐请求积分驱动 | 4 | 1,409.1 → 6,673.6 | 646 → 2,736.5 | 2 |
| 按批获取请求 ID 随机输入，ARM64 | 18 | 66,136.6 → 17,755.3 | 109,080.5 → 66,585 | 11 |
| 同一改动，bj-02 | 2 | 无可用时间线 | 2,756,429 → 2,750,353 | 2 |

**时间轮**。首批八对平均积压 1,654.1 → 611.3，反转顺序追加的八对为 890.7 → 1,199.6。十六对每请求代理 CPU 全部降低，中位数 8.411 → 8.259 µs。截止合计 71,511 → 9,432，但原版单轮就贡献 64,091，去掉整对后其余合计变为 7,420 → 8,921。主表保留全部轮次。节省约 0.03 核不足以抵消大幅降速。[轮次](benchmarks/proxy/queue/proxy-queue-runs.csv) · [配对](benchmarks/proxy/queue/proxy-queue-pairs.csv) · [短窗](benchmarks/proxy/queue/proxy-queue-segments.csv) · [微基准](benchmarks/proxy/queue/proxy-queue-micro.csv)

**请求 ID**。同一 HTTP/1 就绪批次按需填充一至八份独立输入，未用部分不跨批。独立计数轮每 300 万请求的 `getrandom` 调用从 3,000,000 降到 626,883。正式组每请求代理 CPU 中位数 8.721 → 8.455 µs，15/18 对降低。截止配对差中位数为 −22,606.5，95% 重采样区间为 −142,597 至 +23,726.5。宿主性能核时间份额不同，不能把截止降幅全部归因于改动。[配对](benchmarks/proxy/deadline/proxy-deadline-pairs.csv) · [末段干预](benchmarks/proxy/deadline/proxy-deadline-control.csv) · [干预前后曲线](benchmarks/proxy/deadline/proxy-deadline-pulse.svg)

**bj-02 的过载界限**。窗口内 16,238 → 16,643 RPS，排空 165.14 → 163.74 秒。四轮最终成功 1,200 万次，但收尾超过旧客户端 120 秒时间线限制，不能推算全程平均积压。修复版截止仍有 91.68% 的计划未完成。另测 1.4 万 RPS，截止中位数 51.5 → 44.5，实际 P99 却从 57.55 升至 60.62 ms。独立预热曾有一次 503，未进入计时且具体原因未定。这组是明文反代，不能与同机静态文件比较。[远端逐轮](benchmarks/proxy/deadline/proxy-deadline-bj-runs.csv) · [CPU 采样](benchmarks/proxy/deadline/proxy-deadline-usage.csv)

<a id="http-proxy-split-linux"></a>
## 三台 Linux 虚拟机分开运行

三端各自使用独立的 Linux ARM64 内核，仍共享一台 M3 Pro 的物理资源。代理两侧为独立的 virtio 私网。下游 512 条连接预热 400 ms 后按固定顺序派发，20 万 RPS × 15 秒。代理 4 worker，连接和在途上限均为 2,048。下面各批的字母代号只在批次内有效。

| 节点 | vCPU | 内存 | 地址 |
|---|---:|---:|---|
| Go 压测端 | 2 | 1 GiB | 10.77.1.1 |
| Maia | 4 | 768 MiB | 10.77.1.2:8080 接入，10.77.2.1 出站 |
| Go 上游 | 2 | 768 MiB | 10.77.2.2:8443，明文 HTTP |

### 先分散收包，再核对空闲池

`deploy` 四对按 AE、EA、EA、AE 轮换，同一程序摘要前缀为 `94bb7ea5eef8`。A 保持默认中断设置，禁用接收包分流，池 128。E 将两张网卡的 IRQ 14 和 15 分别放在 CPU 0 和 1，两张网卡的接收队列掩码均设为十六进制 `c`，让 CPU 2 和 3 处理后续网络工作，池 256。八轮最终完成 2,400 万笔，无错误、丢包和重传。

| 指标中位数 | 默认 A | 分流并扩池 E |
|---|---:|---:|
| 窗口 RPS | 185,263.1 | 192,907.0 |
| 平均积压 | 78,017.5 | 41,588.7 |
| 截止积压 | 221,053.5 | 106,395.5 |
| 实际 P99 / P99.9 ms | 16.94 / 59.95 | 7.36 / 10.42 |
| 计划 P99 ms | 1,292.8 | 1,080.8 |
| 预热后新建 TCP | 5,761.5 | 0 |

截止中位数下降 51.87%，四对中三对减少。另做的交叉诊断中，保持池容量仅分流，四个 vCPU 的软中断占用从 56% / 1% / 1% / 1% 变为 20% / 19% / 21% / 22%。低并发 32 的吞吐仍有约 1.7% 回退。另一个复用空闲唤醒器、跳过无关探活读钟的候选在相同分流和池 256 下，三对截止积压为 74,603 → 87,782、140,915 → 171,095、103,450 → 134,953，已撤回。

[分机汇总](benchmarks/proxy/split/proxy-split-summary.csv) · [逐轮参数](benchmarks/proxy/split/proxy-split-runs.csv) · [配对](benchmarks/proxy/split/proxy-split-pairs.csv) · [连接池计数](benchmarks/proxy/split/proxy-split-pool.csv) · [短窗](benchmarks/proxy/split/proxy-split-200ms.csv)

<a id="http-proxy-capacity-linux"></a>
### 读钟开销与静态构建

保持 E 的部署，固定 Rust 源码，比较原 Release 和改用带维护补丁的 musl 1.2.6、启用 fat LTO 和单个代码生成单元的可选静态构建。四对窗口 RPS 中位数为 195,778.4 → 199,898.9。平均积压 37,114.8 → 3,475.3，截止积压 63,324.5 → 1,517，四对全部减少，改善 97.60%，最坏仍有 5,639 笔。排空时间 411.5 → 8.9 ms，计划 P99 为 722.3 → 69.5 ms。实际 P99 从 7.16 降至 6.04 ms，P50 从 1.92 升至 2.01 ms。

- **读钟路径**。该 Linux 使用 `arch_sys_counter`，vDSO 仅提供 `DT_GNU_HASH`，原静态库只识别 `DT_HASH`。单独更换 `vdso.lo` 后不再回退到内核。三轮微测中位数 `Instant::now` 从 144.93 降至 15.84 ns，`SystemTime::now` 从 139.12 降至 15.72 ns。代理每笔成功请求的 `clock_gettime` 系统调用从 9.59 降至 0。完整构建的 worker CPU 从 10.26 降至 8.87 µs/笔，尚无法单独分摊读钟和编译选项的贡献。
- **容量与反例**。另测 512 连接闭环 5 秒各四轮，吞吐中位数 202,626.5 → 215,423.3 RPS。较早的 `main` 和 `final` 两个批次中，截止反向变化为 383,040 → 573,143.5 和 859,672 → 917,572.5。来宾负载和内核 CPU 占用有差异，不能把静态构建测出的容量当作稳定承载保证。

[构建脚本](../tools/maia-build/musl_release.py) · [逐轮](benchmarks/proxy/capacity/proxy-capacity-runs.csv) · [汇总](benchmarks/proxy/capacity/proxy-capacity-summary.csv) · [配对](benchmarks/proxy/capacity/proxy-capacity-pairs.csv) · [读钟诊断](benchmarks/proxy/capacity/proxy-capacity-diagnostics.csv) · [系统调用](benchmarks/proxy/capacity/proxy-capacity-syscalls.csv)

<a id="http-proxy-stages-linux"></a>
### worker 唤醒次序与压测端派发

完整的明文 HTTP/1 请求首次等上游头且监听读事件时，仅为首次唤醒保留上一轮次序。按 FIFO 取至多 64 个就绪项，在批内稳定排序。TLS、流水线、重试和排空路径不参与。下表每行四轮，旧客户端按 GA、AG、AG、GA 配对，新客户端按 DVHS、VSDH、SHVD、HDSV 轮换。共 24 轮，排空后 7,200 万次全部成功，无 TCP 重传。

| 客户端 | 代理 | 派发 | 平均积压 | 截止积压 | 实际 P50 ms | 计划 P99 ms |
|---|---|---|---:|---:|---:|---:|
| 旧 G | 原版 | 固定 | 8,456.5 | 7,569 | 2.076 | 187.25 |
| 旧 A | 改后 | 固定 | 3,114.5 | 7,710 | 1.978 | 86.41 |
| 新 D | 原版 | 固定 | 12,366.2 | 46,958.5 | 2.093 | 372.72 |
| 新 V | 改后 | 固定 | 2,932.7 | 1,885 | 1.961 | 94.33 |
| 新 S | 原版 | 共享 | 17,161.3 | 27,595.5 | 2.148 | 215.52 |
| 新 H | 改后 | 共享 | 868.6 | 2,126.5 | 1.946 | 23.30 |

**代理内部有等待转移**。G → A 的平均积压和实际 P50 每对都改善，截止只有两对改善，中位数反增 1.86%。另开探针 14 轮记录 1,218,750 个样本。两对日志中抽取的中间 10% 样本里，响应侧唤醒至执行由 156.29 降至 94.40 µs，请求侧从 132.46 升至 161.13 µs，合计少 33.22 µs。在最慢 1% 样本中，响应排队平均减少 271 µs，请求排队反而增加 349 µs。两次收包至唤醒合计减少约 563 µs，受系统负载影响。抽样使用同一虚拟机内部的时间差。用写完时刻分段曾出现[负余项](benchmarks/proxy/stage/proxy-stage-overlap.csv)，改用开始回写为边界。

**派发方式决定等待位置**。同一条连接的序号 267905、268417、268929、269441 每隔 2.56 ms 到期，实际耗时 5.364、7.781、3.796、1.408 ms，对应等前序的时间为 0、2.808、8.030、9.266 ms。共享派发允许空闲连接领取下一笔，只适用于可独立执行的 GET。V → H 平均积压更低，截止中位数却更高。H 最坏轮截止仍有 17,695 笔，其中 17,183 笔等待领取，512 笔在途。对会话有序或每连接固定速率的业务仍应看固定派发结果。

**截止回退要单看最后一秒**。第一对固定派发 G → A 的截止积压由 4,643 增至 14,142。A 最后五个 200 ms 窗口分别完成 39,589、38,961、38,113、38,815、37,801 笔，合计少完成 6,721 笔。截止时有 13,630 笔在等前序，512 笔在途。[各时间窗](benchmarks/proxy/stage/proxy-stage-200ms.csv)和[宿主采样](benchmarks/proxy/stage/proxy-stage-dip.csv)能识别多端同步降速，尚不能判定哪一端先降速。

[汇总](benchmarks/proxy/stage/proxy-stage-summary.csv) · [配对](benchmarks/proxy/stage/proxy-stage-pairs.csv) · [截止拆分](benchmarks/proxy/stage/proxy-stage-end.csv) · [串行样本](benchmarks/proxy/stage/proxy-stage-chains.csv) · [阶段采样](benchmarks/proxy/stage/proxy-stage-phases.csv) · [收包](benchmarks/proxy/stage/proxy-stage-rx.csv)

<a id="reproduce"></a>
## 复现与验收

当时的静态构建在 Linux ARM64 Release 上通过 693 项 HTTP 单元测试、495 项核心测试、101 项 HTTP 和 15 项 HTTPS 运行时测试，分别忽略 1、2、4、3 项。启用连接池统计时通过 694 项 HTTP 单元测试。Linux Go 和 32 项 Python 压测工具测试通过。分机组只在 ARM64 实测，x86_64 仅做编译检查。

按[压测工具说明](../tools/http-load/README.md)准备同版本的客户端、上游、代理和配置。在隔离的 Linux 环境中从工具运行目录执行。以下示例各跑一轮，版本比较时按对应批次的顺序和轮数重复。历史临时计数构建仅用于解释机制，可直接查阅上文链接的数据。

同机回环使用池 128，三个角色共用 4 vCPU。

```sh
python3 -B run.py --no-shaping --modes h1 --workers 4 --pool 128 \
    --concurrency 512 --rate 200000 --duration 15000 --rounds 1 \
    --client-procs 2 --origin-procs 2
```

三机分别启动，先等上游输出 `ready`，再等代理四个 worker 就绪，最后启动压测端。复现分流组时将 `load.toml` 的 `proxy_pool_max_idle` 设为 256。先核对专用代理虚拟机两张单队列 virtio 网卡的接口、IRQ 与 CPU，替换示例值，第一条分流命令仅预览。默认组用池 128，直接运行 `./load-default run -c load.toml`。

```sh
# 上游
GOMAXPROCS=2 ./client -proto origin -origin-listen 10.77.2.2:8443

# 代理
python3 split_rx.py eth0 14 eth1 15
python3 split_rx.py eth0 14 eth1 15 -- ./load-default run -c load.toml

# 压测端
GOMAXPROCS=2 ./client -proto h1 -target 10.77.1.2:8080 -c 512 \
    -rate 200000 -duration 15s -stall-probe -window-only -h1-dispatch=fixed
```

1. 压测端预热后输出 `ready`，采集三端 CPU、TCP 和网络计数初值及各 worker 连接分配，再输入 `go`。收到 `done` 后先采集终值，再输入 `quit` 保存末行 JSON。停止临时服务并确认分流设置已恢复。
2. 核对收尾后 `scheduled = ok = 3000000`，`errors = unsent = 0`。另查截止积压、全窗平均积压、排空时间和 `timeline_ms`。若积压突升，先看应发与已发的差距，再对照在途、每 200 ms 的各 worker 完成量、TCP 主动打开增量和宿主调度记录。
3. 同一对锁定硬件、二进制、网络分流、池大小及派发方式，仅改变待检变量。单列预热失败、时钟异常和有干预的轮次，并同时报告全部正式轮的中位数、配对方向和最坏值。后续固定连接的分机复核见 [Linux 分机反代复测](http-proxy-linux.md)。
