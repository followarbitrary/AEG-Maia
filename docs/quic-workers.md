# HTTP/3 多 worker 分流

在已有的 [HTTP/3 配置](../modules/http/README.md#启用-http3)中设置 `process.workers` 即可。HTTP 模块自动为每个 UDP 监听启用核心的 QUIC 分流。普通 UDP 模块仍按地址分配给单个 worker。需要接入 QUIC 的其他模块可按[模块契约](module-assembly.md#必须遵守的-fork--生命周期契约)声明监听。

```toml
[process]
workers = 4
```

**分配单位为固定网络路径。** 客户端使用不同源端口新建连接时，同一服务地址的流量可以分散到多个 worker。同一条连接内的所有流由一个 worker 处理。多条连接共用相同的源地址、源端口、目的地址和目的端口时也可能集中到同一进程。分布取决于流量，单连接吞吐不会因增加 worker 自动提高。当前 QUIC 服务端不支持连接迁移或 NAT 端口变化。

## 预留热扩容队列

Linux 首次绑定时，每个 HTTP/3 地址至少创建与当前 worker 数相同的队列。准备从 1 个 worker 热扩到 4 个时，可在现有配置对应的表中设置以下两项。

```toml
[process]
workers = 1

[modules.http]
http3_receive_queues = 4
```

启动时这个 worker 读取全部四个队列。将 `workers` 改成 2 后重载，每个 worker 读取两个队列。改成 4 后再次重载，每个 worker 直接读一个队列。整个过程保留相同的 socket 组和路径映射。旧连接排空时仍可能有跨代转交。

- 省略 `http3_receive_queues` 时，如果全局只有一个 QUIC 监听地址，Linux 会根据 master 的可用 CPU 数自动预留，以可用 CPU 数和 4 的较小值为上限，选择不超过上限的最大 worker 数整数倍，且队列数至少等于 worker 数。例如 4 核、2 个 worker 预留到 4 个队列，4 核、3 个 worker 只建 3 个。配置了 worker 的 `nofile` 或 `address_space_bytes`、继承了有限的地址空间、文件描述符余量不足或无法确认余量时，按当前 worker 数分配。
- 显式值是每个地址的队列数下限，范围为 1–256。首次绑定分配 `max(workers, http3_receive_queues)` 个队列。设为 1 可以关闭自动预留，适合无需热扩容或文件描述符紧张的部署。队列数越多，初次运行和缩容时每个 worker 可能持有的文件描述符越多。需要多个队列时，Linux 必须允许使用 `SO_REUSEPORT`。Windows 不支持显式设置。
- 保留原监听地址重载或热升级时，增减 worker 或降低下限都不会调整已绑定的组。若新下限超过当前组的队列数，重载或升级会被拒绝，原配置继续运行。为已有监听补建队列需要完整重启 master。

## 接收队列与换代

| 场景 | 接收和连接归属 |
| --- | --- |
| Linux 首次绑定 | master 根据初始 worker 数和预留策略创建 UDP 队列。首个 socket 独占绑定，随后用 `SO_REUSEPORT` 组成监听组。内核按网络路径分流，通常每个 worker 直接读取自己的队列。 |
| Linux 缩容 | 一个 worker 可接收多个原有队列。内核组保持不变，现有连接仍走原有队列。 |
| Linux 扩容超过原队列数 | 同一队列可以分配给多个 worker。若希望每个 worker 重新独占队列，按目标 worker 数完整重启 master。 |
| Windows | master 独占绑定一个 socket，向各 worker 复制句柄。多个 worker 共享该接收队列。 |

同一队列的多个接收方使用相同的路径哈希和 worker 顺序，握手及后续报文都会送到一致的进程。收到其他 worker 的数据报时，接收方通过有界、非阻塞的直接 peer 通道转交一次。接收方仍需验证 QUIC 数据包。peer 邮箱拥塞或进程已退出时可丢包，由 QUIC 的丢包恢复机制处理。共享队列会引入进程间通信开销。

Linux 为各个队列分别登记水平触发的可读事件。未能在本轮读取的就绪队列会保留标记直到下次访问。一个 worker 持有多个队列时，可以跳过空闲的独立队列，多个繁忙队列轮转分享收包预算。来自其他 worker 的报文有独立收件箱。

Linux 独占队列通常每轮共接收至多 64 个数据报。如果至少两个队列可读，上一轮有队列用完分片或用完接收预算，且上一轮调度取出 2–63 个连接信号，本轮接收上限可增至 128。前 8 包后的单连接反馈和每轮最多调度 64 个连接的限制保持不变。排空期间、配置了跨代转交或共享队列的端点不会增加接收上限。详见[双 worker 压测与收发诊断](http3-wakeup.md)。

发送端可将已经排队的连续短响应合并进同一 QUIC 数据报，最多四条流，逐流保留确认和取消记录。合包不引入等待。Linux 回环压测时，服务端可能在向客户端 socket 投递响应时竞争发压端共享的 epoll 锁。复测多核尾延迟时建议同时比较单进程和多进程发压，记录各自的 CPU 占用。详见[回环 UDP 与 epoll 锁诊断](http3-epoll.md)。

同代共享队列每轮最多读取 16 个新数据报，按目标 worker 合并转交，单条 peer 消息最多 16 KiB。接收方为每个共享队列最多暂存 32 个转交数据报，轮转处理多个繁忙地址。跨代报文仍单独转交。最后一个 QUIC 端点释放时清空对应收件箱。

### 配置重载

监听存续期间，master 复用原有的 socket 组。候选代提交前无法读取它，准备失败也不会改变旧代的分流。交接按队列进行。共享队列的所有旧接收方都确认释放或退出后，新代才能读取该队列。若新 worker 获配多个队列，master 可先用 `UdpGrant(indices)` 授予已交接队列的读取权。该 worker 的所有队列都就绪时，master 发送 `UdpOwnership(true)`。索引对应各 worker 自己的监听列表。

新接收方按服务端 CID 中的路由标签将旧连接的短头报文送回原 worker。原 worker 保有连接、密钥和流状态，直接向客户端回复。详见[旧流排空](http-phase-engine.md#http3-旧流如何完成)。

如果连续重载在交接完成前删除了该地址，且旧代连接还需要转交，Master 会等到至少有一个接收方接管对应队列，再提交删除地址的配置。超过启动时限按原有规则回滚。继续使用该地址的新代可以直接接管队列。

## 二进制热升级

[`-s upgrade`](../README.md#二进制热升级) 由新 master 接管原监听。每个 UDP 地址的模块名和用途（普通 UDP 或 QUIC）须保持一致。提交前，旧 master 要等原 UDP 接收方全部确认停读。交接失败时恢复原接收方。交接成功后，新 worker 接纳新连接，按服务端 CID 通过[专用通道](../src/process/upgrade/udp.rs)将旧连接的数据报直接交给原 worker。每个接收队列最多交接 256 条旧路由。新旧 master 的共享预算各自独立。

- Linux 按监听地址和队列编号接管组内的全部套接字。新配置可以改变 worker 数量，分配规则与重载相同。例如，接管原来的两个队列并启用四个 worker 时，每个队列由两个 worker 共享。
- 支持 UDP 交接的旧版本可以把原单队列交给新版本。单队列沿用原升级帧，Linux 多队列使用升级协议 v1 的扩展帧（类型 12）。不支持该扩展的接管程序会拒绝升级。回退前也要核对接管程序的多队列支持。
- Windows 保留原来的单个套接字，新 master 将其复制给多个 worker。

每个 master 与自己启动的 worker 使用独立的控制通道。当前控制协议 v6 的 `QuitAwaitUdp`（类型 12）只用于同一 master 内的优雅停机交接。

## 容量与故障

- Linux 每个队列占用一个 master 文件描述符和独立的内核接收缓冲。QUIC 在接管队列时尝试将缓冲调至 2 MiB，实际值受内核限制。核算 worker 的文件描述符限额时要考虑缩容后接管的队列。同一 master 内，HTTP 连接、IP 和内存配额继续跨进程、跨代共享。
- 每个 worker 的 UDP 队列数受控制帧索引集合上限约束，超过 4096 时拒绝启动候选代。Windows 还受启动元数据和 Winsock 记录数限制。把正在使用多个队列的 QUIC 地址直接改给普通 UDP 模块需要重启 master。
- worker 异常退出后，其在途连接会中断。同槽补拉继承相同队列和分配计划。补拉前，分配给该槽位的流量可能超时。如果禁用补拉或重试耗尽，故障槽位在本代内停用，需排除故障并执行 `-s reload` 恢复完整分流。

## 验证

[Linux ARM64 分流复测](http3-scale.md)对比了直接启动 1、2、4 个 worker 和预留队列后热扩容的表现。[早期基线](http3-workers.md)记录了共用一个内核队列的情况。[独立客户端换代测试](../tools/http-load/reload/h3_linux_test.go)覆盖了交接过程中删去 UDP 监听且旧流仍需接收 ACK 的场景。

按[构建与验证说明](module-assembly.md#验证与交付)准备 Linux HTTPS 装配和 `AEG_MAIA_TLS_TEST_BIN`，再运行以下回归。客户端直接使用 Rust 的 QUIC 实现，无需系统 curl 支持 HTTP/3。

```sh
cargo test --locked --features runtime-tests,quic-client --test https_runtime http3_same_address_
```

[回归测试](../tests/https_runtime/quic_workers.rs)覆盖了预留四个队列的 1 → 4 → 1 和只建两个队列的 2 → 4 → 1，核对 socket inode 保持不变以及新下限超过已有队列数时的重载回滚，根据成功 HTTP/3 访问日志核对各个 PID，复用同一连接发送多个请求，并验证 worker 故障补拉及跨代在途响应。若要核对实际部署，可在访问日志中记录 `{generation}`、`{pid}`、`{peer_addr}` 和 `{tls_alpn}`，使用多个独立客户端连接请求同一地址，按代统计 `h3` 请求的处理进程。
