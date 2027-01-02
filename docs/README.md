# AEG Maia 文档

[项目首页](../README.md) · [Core 架构](../README.md#core-架构) · [HTTP 模块](../modules/http/README.md) · [配置示例](config-examples.md) · [压测工具](../tools/http-load/README.md) · [实验数据](benchmarks/)

配置与运行约束见开发指南。性能报告按场景归档，保留当时的版本、测试环境、指标定义和回退记录。复测时先对齐拓扑、协议与到达方式，再比较同批数据。

## 开发与运行

| 文档 | 从这里开始 |
|---|---|
| [Core 运行时](../README.md#core-架构) | [装配与启动](../README.md#从装配到启动) · [事件循环](../README.md#worker-事件循环) · [用 include 拆分配置](../README.md#用-include-拆分配置) · [重载时序](../README.md#重载时序) · [IPC 与内存](../README.md#ipc-与内存) |
| [从零创建业务模块](core-new-module.md) | [Module 与 Registry 接口](core-module-api.md) · [WorkerContext 与运行时服务](core-worker-api.md) · [Core 网络接口](core-network-api.md) · [QUIC 应用与客户端接口](core-quic-api.md) |
| [进程状态与配置类型](core-status-api.md) | [控制命令与重载边界](core-module-api.md#控制命令与重载边界) · [控制消息与 Linux 平台接口](core-ipc-api.md) · [独立校验和初始化日志](core-worker-api.md#独立校验和初始化日志) |
| [模块开发与编译装配](module-assembly.md) | [选择模块](module-assembly.md#2-显式选择业务与顺序) · [离线构建](module-assembly.md#锁文件和离线构建) · [生命周期](module-assembly.md#必须遵守的-fork--生命周期契约) · [验证与交付](module-assembly.md#验证与交付) |
| [HTTP 模块](../modules/http/README.md) | [协议入口](../modules/http/README.md#模块架构) · [请求流程](../modules/http/README.md#请求处理流程) · [换代与排空](../modules/http/README.md#换代与排空) · [缓存和上游](../modules/http/README.md#缓存和上游请求时序) |
| [HTTP Rust 接口速查](http-rust-api.md) | [处理器与流式传输](../modules/http/README.md#自定义-handler-和流式传输) · [自定义 WebSocket 会话](../modules/http/README.md#自定义-websocket-会话) · [自定义 HTTP-01 接入](../modules/acme/README.md#自定义-http-01-接入) |
| [HTTP 配置](../modules/http/README.md#最小配置) | [多协议共存与 ALPN](../modules/http/README.md#多协议共存与-alpn) · [虚拟主机与独立站点](../modules/http/README.md#虚拟主机与独立站点) · [分监听配置示例](config-examples.md) · [重载限制与退出策略](../README.md#重载限制与退出策略) |
| [PROXY protocol](proxy-protocol.md) | TCP 入站自动识别 v1 和 v2 · 地址替换与 HTTP 授信 · 上游版本与连接复用 |
| [HTTP 九阶段执行引擎](http-phase-engine.md) | [启用和换代](http-phase-engine.md#启用和换代) · [模块初始化](http-phase-engine.md#初始化和资源所有权) · [阶段与结果](http-phase-engine.md#阶段与结果) · [HTTP/3 原流排空](http-phase-engine.md#http3-旧流如何完成) · [运行功能回归](http-phase-engine.md#运行功能回归) |
| [Stream 四层代理](../modules/stream/README.md) | TCP/UDP 共享调度与健康检查、SNI 分流、PROXY、TLS 和限速 · [配置示例](../examples/stream.toml) |
| [普通 UDP 会话交接](udp-sessions.md) | 接收策略、请求关联、预发租约和故障恢复 · [计算预留配额](udp-sessions.md#配置预检时的预留配额) · [R4 设计与复审](udp/maia-udp-review.md#实现复审) · [Windows 直收验收](udp/windows-udp-feasibility.md) |
| [Worker 进程配置](worker-process.md) | CPU 亲和性、Linux 降权和资源硬限制 · [HTTP/3 多 Worker 分流](quic-workers.md) |
| [TLS 与协议适配](tls.md) | [生成测试证书](tls.md#装配与运行) · [出站 TLS](tls.md#出站-tls) · [入站 mTLS 与 SNI](inbound-tls.md) · [HTTP/3 入站](tls.md#http3-入站-tls) |
| [WebSocket 服务端](../modules/http/README.md#websocket-服务端) | [反向代理与连接复用](../modules/http/README.md#websocket-反向代理) · [出站 TLS](tls.md#出站-tls) · [并发流与容量](../modules/http/README.md#http-容量规划) |
| [跨代共享内存](shared-memory.md) | [布局和分配](shared-memory.md#布局与偏移) · [恢复](shared-memory.md#锁顺序与恢复) · [模块示例](shared-memory.md#模块接入) · [迁移与回滚](shared-memory.md#迁移与回滚) |
| [共享内存通用接口](core-shared-api.md) | [声明区域与分片](core-shared-api.md#声明区域与分片) · [原子槽](core-shared-api.md#原子区与公共槽) · [原始区读写](core-shared-api.md#原始区的加锁与读写) · [共享容器](core-shared-containers.md) · [Slab 动态分配](core-shared-slab.md) |
| [定时器运行时与性能](timer-runtime.md) | [公共接口](timer-runtime.md#1-配置与公共接口) · [换代约束](timer-runtime.md#6-reload-与控制协议) · [队列维护](timer-runtime.md#timer-queues) · [热点续期](timer-runtime.md#timer-hot-reset) |

## 按问题查性能报告

| 想查什么 | 报告与定位 | 数据 |
|---|---|---|
| Stream TCP 与 UDP 转发 | [单 worker 回环转发与直连对照](../tools/handbook/report/README.md#stream-转发实测) | [逐轮记录](../tools/handbook/report/measurements/stream.jsonl) · [负载工具](../tools/stream-load/) |
| 普通 UDP 十万会话连续重载 | [Linux 容量、尾延迟与调度采样](udp/linux-performance.md) | [分档记录和逐代数据](udp/linux-evidence.txt) |
| 共享内存、分片和 HTTP 锁等待 | [Linux ARM64 微基准和真实请求](benchmarks/shared-memory/README.md) | [六轮进程对照](benchmarks/shared-memory/runs.csv) · [十二轮上游调度](benchmarks/shared-memory/upstream.csv) |
| bj-02 上的小文件、503 和截止波动 | [静态文件](http-static.md) · [选择速率](http-static.md#http-static-bj-parameters) · [准入与 EOF](http-static.md#http-static-bj-optimized) · [sendfile](http-static.md#http-static-bj-sendfile) | [静态文件各批次](benchmarks/static/) |
| 20 万 RPS 持续 15 秒时请求在哪里等待 | [Linux 分机反代](http-proxy-linux.md) · [逐请求链路](http-proxy-linux.md#http-proxy-chain-linux) · [worker 限批](http-proxy-linux.md#http-proxy-recovery-linux) · [Nginx](http-proxy-linux.md#http-proxy-nginx-linux) | [分段记录](benchmarks/proxy/chain/) · [配对复测](benchmarks/proxy/recovery/) |
| PROXY v1/v2 收发与专属连接池 | [空闲容量、吞吐和内存](proxy-protocol-performance.md) | [逐轮测量](benchmarks/proxy/proxy-protocol/) |
| 低并发长尾、连接复用与容量边界 | [反代基线](http-proxy-baselines.md) · [4 vCPU](http-proxy-baselines.md#http-proxy-four-cpu) · [连接池](http-proxy-baselines.md#http-proxy-clock-sched-linux) · [分机容量](http-proxy-baselines.md#http-proxy-capacity-linux) | [回环与分机实验](benchmarks/proxy/) |
| 解析、复制、流控与发压端成本 | [HTTP/1 与 HTTP/2](http-measurements.md) · [头部扫描](http-measurements.md#http-parser-performance) · [大文件传输](http-measurements.md#http-copy-sendfile) · [客户端](http-measurements.md#http-h1-client) | [HTTP 数据](benchmarks/http/) |
| HTTP 阶段重构、上传与 CPU 竞争 | [初次重构](http-phase-engine.md#初次重构性能对比) · [跨协议复测](http-phase-tail.md) · [HTTP/3 短响应](http3-phase-tail.md) · [同核竞争](http3-competition.md) | [阶段实验数据](benchmarks/phases/) |
| HTTP/3 回环 UDP 与 epoll 自旋锁 | [跨核等待与短响应合包](http3-epoll.md) | [逐轮压测](benchmarks/http3/http3-epoll.csv) · [共同慢发送](benchmarks/http3/http3-epoll-holds.csv) |
| HTTP/3 双 worker 与 Linux 唤醒 | [四进程、单进程与三版轮换](http3-wakeup.md) | [逐轮压测](benchmarks/http3/http3-wake.csv) · [多核收发诊断](benchmarks/http3/http3-wake-diagnosis.csv) |
| HTTP/3 小核数尾延迟与跨核收包空档 | [短响应发送与调度诊断](http3-steady.md) | [配对数据](benchmarks/http3/http3-steady.csv) · [宿主与来宾对时](benchmarks/http3/http3-steady-alignment.csv) |
| HTTP/3 单进程 512 并发与定速 30 万 | [短响应合包与 P99.9](http3-tail.md) · [闭环与双核实测](http3-closed.md) · [固定源端口和 CPU 分解](http3-fixed-rate.md) · [共享准入](http3-admission.md) | [逐轮复测](benchmarks/http3/http3-tail.csv) · [分核](benchmarks/http3/http3-closed-arm.csv) · [双核共用](benchmarks/http3/http3-closed-2cpu.csv) |
| HTTP/3 同地址分流 | [1、2、4 个 worker 与热扩容复测](http3-scale.md) · [早期共享队列基线](http3-workers.md) | [逐轮压测](benchmarks/http3/http3-scale.csv) · [进程采样](benchmarks/http3/http3-scale-memory.csv) |
| QUIC、合并短响应与上传尾延迟 | [HTTP/3](http3-performance.md) · [接收窗口](http3-performance.md#h3-window) · [小响应](http3-performance.md#h3-small) · [P99.9](http3-performance.md#http3-p999-investigation) | [HTTP/3 数据](benchmarks/http3/) |
| Linux 多协议容量与 CPU 亲和性 | [Linux 负载](linux-performance.md) · [混合流量](linux-performance.md#linux-mix) · [绑核上传](linux-performance.md#linux-pinned-upload) · [生产定时器基准](linux-performance.md#linux-components) | [Linux 数据](benchmarks/linux/) · [历史定时器数据](benchmarks/timer/) |
| Windows 短连接、私有内存与重载 | [Windows 负载](windows-performance.md) · [并发与重载](windows-performance.md#windows-load) · [内存与小预算](windows-performance.md#windows-memory) · [突发建连](windows-performance.md#windows-performance-comparison) | [Windows 数据](benchmarks/windows/) |
| Windows 二进制热升级 | [连续升级期间的 TCP、UDP 和 HTTP/3](windows-upgrade.md) · [HTTP/3 集中上传和首次切流](http3-upload-cutover.md) | [上传与切流复测](benchmarks/windows/http3-upload-cutover.csv) · [共享队列复测](benchmarks/windows/http3-shared-upgrade.csv) · [逐轮结果](benchmarks/windows/windows-upgrade.csv) · [逐代资源](benchmarks/windows/windows-upgrade-resources.csv) |
| Windows HTTP/3 旧端直连升级 | [握手与集中上传](http3-direct-upgrade.md) · [旧端兼容补丁](../tools/http-load/upgrade/legacy/README.md) | [逐轮结果](benchmarks/windows/http3-direct-upgrade.csv) · [重发样本](benchmarks/windows/http3-direct-repeats.csv) |

### 看懂积压

- **平均积压**描述整个窗口中平均有多少笔到期计划尚未完成。**截止积压**只看最后一个时刻，可能遗漏中途已恢复的尖峰。指标的计时边界和错误处理以各批报告为准。
- 固定派发时，一条连接的前序请求会阻塞后续计划。共享派发把一部分等待转到领取计划之前。比较两者时同时看未发、在途和总积压。
- [按秒查看不同 CPU 和速率](benchmarks/static/tuning/static-tuning.html) 与 [逐毫秒查看截止前 50 ms](benchmarks/static/deadline/static-deadline.html) 是两份独立的离线页面。代码托管平台若仅显示源码，下载后用浏览器打开。

### 追溯原始数据

CSV、JSON 和图表按实验分组，文件名沿用各批次的标识。反代实验中，[同连接排队](benchmarks/proxy/serial/)、[内核与负载](benchmarks/proxy/kernel/)、[epoll](benchmarks/proxy/epoll/)、[NAPI](benchmarks/proxy/napi/) 和 [worker](benchmarks/proxy/worker/) 分开保存。带相同组号的记录只在同一实验内配对。报告中引用的独立复测包和临时插桩程序不随源码分发。
