# HTTP/3 多 worker 分流

在已有的 [HTTP/3 配置](../modules/http/README.md#启用-http3)中设置 `process.workers` 即可。HTTP 模块自动为每个 UDP 监听启用核心的 QUIC 分流。普通 UDP 模块仍按地址分配给单个 worker。需要接入 QUIC 的其他模块可按[模块契约](module-assembly.md#必须遵守的-fork--生命周期契约)声明监听。

```toml
[process]
workers = 4
```

**分配单位为固定网络路径。** 客户端使用不同源端口新建连接时，同一服务地址的流量可以分散到多个 worker。同一条连接内的所有流由一个 worker 处理。多条连接共用相同的源地址、源端口、目的地址和目的端口时也可能集中到同一进程。分布取决于流量，单连接吞吐不会因增加 worker 自动提高。当前 QUIC 服务端不支持连接迁移或 NAT 端口变化。

## 接收队列与换代

| 场景 | 接收和连接归属 |
| --- | --- |
| Linux 首次绑定 | master 为每个地址创建与本代 worker 数相同的 UDP 队列。首个 socket 独占绑定，随后用 `SO_REUSEPORT` 组成监听组。内核按网络路径分流，通常每个 worker 直接读取自己的队列。 |
| Linux 缩容 | 一个 worker 可接收多个原有队列。内核组保持不变，现有连接仍走原有队列。 |
| Linux 扩容超过原队列数 | 同一队列可以分配给多个 worker。若希望每个 worker 重新独占队列，按目标 worker 数完整重启 master。 |
| Windows | master 独占绑定一个 socket，向各 worker 复制句柄。多个 worker 共享该接收队列。 |

同一队列的多个接收方使用相同的路径哈希和 worker 顺序，握手及后续报文都会送到一致的进程。收到其他 worker 的数据报时，接收方通过有界、非阻塞的直接 peer 通道转交一次。接收方仍需验证 QUIC 数据包。peer 邮箱拥塞或进程已退出时可丢包，由 QUIC 的丢包恢复机制处理。共享队列会引入进程间通信开销。

同代共享队列每轮最多读取 16 个新数据报，按目标 worker 合并转交，单条 peer 消息最多 16 KiB。接收方为每个共享队列最多暂存 32 个转交数据报，轮转处理多个繁忙地址。跨代报文仍单独转交。最后一个 QUIC 端点释放时清空对应收件箱。

监听存续期间，master 复用原有的 socket 组。候选代提交前无法读取它，准备失败也不会改变旧代的分流。换代按队列交接，每个队列的旧接收方全部释放或退出后，新代才能读取该队列。其他已完成交接的队列可继续服务。新接收方按服务端 CID 中的路由标签将旧连接的短头报文送回原 worker，原 worker 保有连接、密钥及流状态，直接向客户端回复。详见[旧流排空](http-phase-engine.md#http3-旧流如何完成)。

如果连续重载在交接完成前删除了该地址，且旧代连接还需要转交，Master 会等到至少有一个接收方接管对应队列，再提交删除地址的配置。超过启动时限按原有规则回滚。继续使用该地址的新代可以直接接管队列。

## 容量与故障

- Linux 每个队列占用一个 master 文件描述符和独立的内核接收缓冲。QUIC 在接管队列时尝试将缓冲调至 2 MiB，实际值受内核限制。核算 worker 的文件描述符限额时要考虑缩容后接管的队列。HTTP 连接、IP 和内存配额继续跨进程、跨代共享。
- 每个 worker 的 UDP 队列数受控制帧索引集合上限约束，超过 4096 时拒绝启动候选代。Windows 还受启动元数据和 Winsock 记录数限制。把正在使用多个队列的 QUIC 地址直接改给普通 UDP 模块需要重启 master。
- worker 异常退出后，其在途连接会中断。同槽补拉继承相同队列和分配计划。补拉前，分配给该槽位的流量可能超时。如果禁用补拉或重试耗尽，故障槽位在本代内停用，需排除故障并执行 `-s reload` 恢复完整分流。

## 验证

[Linux ARM64 分流压测](http3-workers.md)对比了直接启动 1、2、4 个 worker 和从一个队列热扩容的表现。[独立客户端换代测试](../tools/http-load/reload/h3_linux_test.go)覆盖了交接过程中删去 UDP 监听且旧流仍需接收 ACK 的场景。

按[构建与验证说明](module-assembly.md#验证与交付)准备 Linux HTTPS 装配和 `AEG_MAIA_TLS_TEST_BIN`，再运行以下回归。客户端直接使用 Rust 的 QUIC 实现，无需系统 curl 支持 HTTP/3。

```sh
cargo test --locked --features runtime-tests,quic-client --test https_runtime http3_same_address_shares_workers
```

[回归测试](../tests/https_runtime/quic_workers.rs)在同一 UDP 地址依次使用 2、4、1 个 worker，根据成功 HTTP/3 访问日志核对各个 PID，复用同一连接发送多个请求，并验证 worker 故障补拉及跨代在途响应。若要核对实际部署，可在访问日志中记录 `{generation}`、`{pid}`、`{peer_addr}` 和 `{tls_alpn}`，使用多个独立客户端连接请求同一地址，按代统计 `h3` 请求的处理进程。
