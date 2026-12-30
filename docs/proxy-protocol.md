# PROXY protocol v1 与 v2

Maia 在 Core 中提供 TCP 连接的 [PROXY protocol](https://github.com/haproxy/haproxy/blob/master/doc/proxy-protocol.txt) 收发接口。HTTP 模块在连接建立时调用一次。接收和发送各自独立，默认均关闭，无需增加装配模块。

## 本地验证

在 [examples/maia.toml](../examples/maia.toml) 第 6 节取消 `BEGIN OPTIONAL PROXY PROTOCOL` 与 `END OPTIONAL PROXY PROTOCOL` 之间配置行的注释，保留首尾标记。使用默认装配的程序检查并启动。

```sh
aeg-maia check -c examples/maia.toml
aeg-maia run -c examples/maia.toml
```

在另一个终端执行以下命令。第一条请求带 v1 头，9080 将它转发到 9081。两条命令都应返回 `ok`。

```sh
curl --noproxy '*' --haproxy-protocol http://127.0.0.1:9080/forward/
curl --noproxy '*' http://127.0.0.1:8080/health
```

将 9080 路由的 `send_proxy_protocol` 改为 `"v2"` 后重载，第一条命令可验证 v1 转 v2。去掉第一条命令的 `--haproxy-protocol` 时，9080 会直接关闭连接。

## 入站和地址替换

在 `listen` 的内联表、`[[modules.http.listeners]]` 或站点表中设置布尔值 `proxy_protocol = true`。同一个 IP、端口和传输协议对应一个监听，多个虚拟主机用该监听下的 `sites` 配置。**任一站点开启后，该 TCP 监听上的全部站点和默认路由都要求 PROXY 头**。其他站点写 `false` 也不能豁免。需要兼容直连客户端时，为它们使用独立的 TCP 地址或端口。同端口的 UDP/QUIC 不受影响。仅有 HTTP/3 的监听不能单独开启此选项。

1. 接收 TCP 连接后先占用总连接数和临时缓冲预算。每条等待 PROXY 头的连接从 `max_buffer_bytes` 预留 4096 字节，解析结束或连接关闭时归还。启用时自动识别 v1 文本和 v2 二进制格式。必须在 3 秒内收齐，v1 含 CRLF 最多 107 字节，v2 含固定头最多 4096 字节。缺失、损坏、超限或超时均关闭连接。
2. 对 TCP4 和 TCP6 地址，HTTP 使用协议头中的源和目的 IP、端口替换连接地址。v1 `UNKNOWN`、v2 `LOCAL`、`UNSPEC` 或无法映射到 TCP 的地址保留套接字地址。然后执行 HTTP 的对端授信和 IP 限额检查，再进入 TLS 握手或明文 HTTP 处理。
3. HTTP 收齐请求头后，只有有效对端属于 `trusted_proxies` 才按原有规则解析 `X-Forwarded-For`。列表为空时依然接受所有合法 PROXY 头，忽略 `X-Forwarded-For`。同一连接内的不同请求可有不同的 `client_ip`。

PROXY 协议本身不认证发送方。应通过网络访问控制确保只有预期的负载均衡器能够连接该端口。任何能连接的发送方都可以声明来源和目的地址。

| 处理器和访问日志 | 取值 |
| --- | --- |
| `peer_addr`、`remote_port` | `peer_addr` 为有效来源 IP 和端口，`remote_port` 只取端口 |
| `Request::local_addr()`、`AccessLog.local_addr`、`server_addr`、`server_port` | 有效 TCP 目的地址，日志按 IP 和端口拆分 |
| `client_ip`、`remote_addr` | HTTP 授信处理后的请求 IP，用于客户端限额与生成上游转发头 |
| `Request::transport_peer_addr()`、`Request::transport_local_addr()` | 实际套接字地址，保留供诊断和本机访问检查 |

FastCGI 通过 [CGI 参数](../modules/http/README.md) 接收对应地址。Host、SNI、HTTPS 状态和客户端证书仍由实际 HTTP 与 TLS 处理决定。Core 校验 v2 TLV 边界和提供的 CRC32C，HTTP 不直接转发 TLV。

## 出站版本与复用

`proxy_pass` 和 `proxy_backends` 在路由上配置 `send_proxy_protocol`。使用 `proxy_upstream` 时，在全局或站点的命名组上配置，同组路由和探针共用策略。引用命名组的路由必须省略该字段，显式写 `"off"` 也会在配置检查时被拒绝。Rust 接口的 `RouteConfig.send_proxy_protocol` 用 `None` 表示省略，`Some(SendProxyProtocol::Off)` 表示显式关闭。

```toml
[modules.http.upstreams.app]
backends = [{ address = "127.0.0.1:9000" }]
send_proxy_protocol = "v2"

[[modules.http.routes]]
path = "/"
proxy_upstream = "app"
```

| 值 | 新建上游 TCP 连接时的行为 |
| --- | --- |
| `"off"` | 默认，不发送 |
| `"auto"` | 跟随入站 PROXY 版本，无入站头时发送 v2 |
| `"v1"`、`"v2"` | 强制使用指定版本，可双向转换 |

支持 TCP 上的 HTTP/1、HTTP/2 及 WebSocket，包括 TLS。先发送完整的 PROXY 头，再开始 TLS 或写入应用数据。写入计入连接超时，重试建立的新连接重新发送。HTTP/3 上游、Unix 套接字、FastCGI 上游不支持此选项。

- 有原始 TCP 地址时转发完整的源和目的地址，不把请求级 XFF 与连接级端口拼接。直连 TCP 使用入站套接字地址。对于 IPv4 映射的 IPv6 地址，v1 出站保持 TCP6 地址族，按[协议规定](https://github.com/haproxy/haproxy/blob/master/doc/proxy-protocol.txt#L201-L215)使用十六进制分组。无可转发的 TCP 地址时发送 v1 `UNKNOWN` 或 v2 `PROXY UNSPEC`。主动探针使用探测连接自身的地址（v1）或 `LOCAL`（v2 和 auto）。
- 发送 PROXY 的连接还按下游 TCP 连接、版本及地址隔离。HTTP/1 保活和 HTTP/2 并发流均遵守这一限制，即使两条下游连接声明相同的地址也不共用。下游关闭时回收相应的空闲连接。没有下游 TCP 连接标识时禁用复用。

### 连接池容量

`proxy_pool_max_idle` 限制单个 worker 的全部空闲上游，默认 128。启用发送后，即使多个下游给出同一地址，也各自占用上游连接。假设一个 worker 有 256 条下游长连接，每条都需要保留一条到同一后端的空闲连接，128 个空闲槽无法保留全部连接。应综合评估活跃下游数量、每个下游访问的后端、worker 数、源站容量与文件描述符预算。超过容量时仍按原规则淘汰最早的空闲连接。见[容量、吞吐与内存实测](proxy-protocol-performance.md)。

普通固定地址监听共享一份目的地址。启用接收或发送时，TCP 连接有独立的 `Request::proxy_transport()` 快照。通过 `HttpModule::with_handler`、`with_handler_factory` 或已启用的自定义 `PreContent`、`Content` 回调动态发起代理时，worker 同样会准备 TCP 快照，并在连接关闭时回收专属空闲上游。每条下游最多缓存两个已绑定的上游配置。切换更多后端时可以重新构建绑定，池中连接仍按完整键、协议和 DNS 结果检查。

## Core 接口

[`aeg_maia::net::proxy_protocol`](../src/net/proxy_protocol.rs) 提供纯编解码函数 `encode`、`decode` 和非阻塞的 `Receiver`、`Sender`。模块在已注册 I/O 监听的明文 TCP 连接上调用 `poll`，自行设置绝对超时。`Pending` 等待就绪或超时，`Yield` 安排下一轮继续，`Ready` 后进入 TLS 或应用协议。接收端只消费一个协议头，后续同包数据仍留给后续协议读取。`ProxyInfo::tlvs()` 可遍历已校验长度的 TLV。Core 不读取 HTTP 配置，也不执行授信决策。
