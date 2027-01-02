# HTTP Rust 接口速查

开发业务路由时，先从 [Handler 和流式传输](../modules/http/README.md#自定义-handler-和流式传输)接入，用 `HttpContext` 读取请求。以下按任务列出 [`maia_module_http` 的公开接口](../modules/http/src/lib.rs)。示例中的 `types`、`tls` 和 `v1` 均为该包下的模块。

## 从配置定位到 Rust 类型

`HttpConfig::parse` 校验模块表后，按监听和站点读取对应的路由。监听只要显式声明了 `routes` 或 `sites` 之一，就使用独立路由表，即便写的是空数组。详见[虚拟主机与独立站点](../modules/http/README.md#虚拟主机与独立站点)。

**嵌入配置时注意反序列化入口。** [`HttpConfig::deserialize`](../modules/http/src/config.rs) 是 Serde 生成的字段解码函数。把 `HttpConfig` 嵌入其他配置时，`Deserialize` 的 trait 实现还会检查 `version` 与 `versions` 互斥，并把 `listen` 中的内联监听合并到 `listeners` 前面。直接读取模块表时使用 `HttpConfig::parse`，它会继续执行 HTTP 业务校验。部署前再用装配程序执行 `check -c`，核对所选模块、证书和监听资源。

| 入口 | 类型或取值 | 使用要点 |
| --- | --- | --- |
| `HttpConfig.trusted_proxies` | `Vec<TrustedProxy>` | 在 Rust 中可用 `"192.0.2.0/24".parse::<TrustedProxy>()` 校验单个 IP 或网段。仅信任指定入口传来的客户端地址。 |
| `HttpConfig.phase_modules` | `Vec<PhaseConfig>` | `name` 标识实例，`kind` 选择实现，省略时用实例名。把实现专用参数放入 `options`，见[阶段引擎](http-phase-engine.md)。 |
| `ListenerTls::Enabled` | `bool` | `true` 要求模块提供默认 TLS 配置，`false` 使用明文。独立监听表省略 `tls` 时继承模块默认值，`listen` 数组中的内联表省略该项则使用明文。 |
| `ListenerTls::Inline` | `Box<HttpTlsConfig>` | 为监听提供整套独立 TLS 策略，包含客户端认证策略。 |
| `HttpTlsConfig.session` | `tls::HttpTlsSessionConfig` | 对应 Core 的 `SessionPolicy`，控制会话缓存、有效期和 TLS 1.3 票据。 |
| `HttpListenerConfig.sites` | `Option<Vec<SiteConfig>>` | 每个站点持有自己的域名、路由和上游组。传输限额仍由监听共享。 |
| `SiteConfig.tls` | `Option<SiteTlsConfig>` | 只为本站精确 DNS 别名指定证书和私钥。客户端认证等策略由监听决定。 |
| `RouteConfig.compression` | `Option<CompressionConfig>` | 动态编码和静态预压缩文件分别启用。只设 `min_length` 不会开启编码。 |
| `RouteConfig.cache` | `Option<CacheConfig>` | 对单条 GET 路由设置缓存，未配置时关闭。每个 Worker 有本地容量上限，跨 Worker 和跨代复用条件见[存储与回收](../modules/http/README.md#存储与回收)。 |

### 按路径与上游选择策略

`RouteConfig.match_type` 取 `MatchType`。路由器先查 `MatchType::Exact`，再选最长的 `MatchType::Prefix` 字面前缀，最后按声明顺序查找首个匹配完整路径的 `MatchType::Regex`。路径确定后再检查方法。

命名组用 `UpstreamConfig.balance`，路由内联组用 `RouteConfig.proxy_balance`。两者都采用 [`ProxyBalance`](../modules/http/README.md#负载均衡和健康检查)。

| 枚举值 | TOML 值 | 选择依据 |
| --- | --- | --- |
| `ProxyBalance::RoundRobin` | `"round_robin"` | 默认平滑加权轮询，按权重分配请求。 |
| `ProxyBalance::LeastConn` | `"least_conn"` | 选在途请求数与权重之比最小的节点。 |
| `ProxyBalance::ConsistentHash` | `"consistent_hash"` | 按 URI、路径、请求头或 Cookie 分配。指定的键缺失或为空时回退到加权轮询。 |
| `ProxyBalance::IpHash` | `"ip_hash"` | 按最终客户端 IP 分配。共享 NAT 的客户端可能落在同一节点。 |
| `ProxyBalance::Sticky` | `"sticky"` | 使用路由 Cookie，优先选择之前分配的节点。 |

## 读取连接和客户端地址

[PROXY 协议](proxy-protocol.md)在连接建立时生效，可信代理的 `X-Forwarded-For` 随请求解析。记录直接连接方时用 `transport_peer_addr()`，按用户 IP 做准入判断时看 `client_ip`。

| 入口 | 类型 | 地址来源 |
| --- | --- | --- |
| `Request.tcp` | `Option<Arc<TcpMetadata>>` | TCP 连接的只读快照。QUIC 请求和独立解析的请求没有该字段值。 |
| `TcpMetadata.proxy_transport` | `Option<Arc<ProxyTransport>>` | 连接级 PROXY 信息，也可通过 `request.proxy_transport()` 查询。 |
| `ProxyTransport.socket_endpoints` | `Option<ProxyEndpoints>` | 应用 PROXY 头之前的套接字源地址与目的地址。 |
| `ProxyTransport.endpoints` | `Option<ProxyEndpoints>` | 可转发给上游的端点。入站 PROXY 使用 UNKNOWN、LOCAL 或 UNSPEC 时没有这对地址。 |
| `Request.peer_addr` | `Option<SocketAddr>` | 处理 PROXY 头后、解析转发链之前的对端地址。 |
| `Request.client_ip` | `Option<IpAddr>` | 经过可信代理规则解析的最终客户端 IP。 |

`maia_module_http::VARIABLES` 列出注册给日志系统的 21 个 HTTP 变量名。需要把上述地址写进日志时，见[访问日志与请求 ID](../modules/http/README.md#访问日志与请求-id)。

## 校验请求头与容量

下面的 [`types` 工具函数](../modules/http/src/types.rs)只检查对应字段。处理 HTTP/2、HTTP/3 时还需要遵循协议自己的头字段规则。

| 函数 | 参数与返回值 | 适用范围 |
| --- | --- | --- |
| `types::parse_authority` | `(&str) -> Result<Authority, String>` | 解析 ASCII Host，不查询 DNS。返回的 `Authority.host` 为小写且去掉末尾点的域名，或不含方括号的规范 IP。IPv6 输入须带方括号。显式端口必须非零，省略时 `port` 为 `None`。 |
| `types::is_token` | `(&str) -> bool` | 检查字段名等是否为非空 HTTP token。方法的大小写和长度还需另行检查。 |
| `types::valid_header_value` | `(&str) -> bool` | 允许空值、UTF-8 和水平制表符，拒绝 CR 和 LF。HTTP/2 和 HTTP/3 还禁止值首尾出现空格或制表符。 |
| `types::forbidden_trailer` | `(&str) -> bool` | 忽略大小写，返回 `true` 表示该字段禁止出现在尾部，例如 `Host`、`Authorization` 和以 `Content-` 开头的字段。 |

| 常量 | 上限 | 对业务的影响 |
| --- | --- | --- |
| `types::MAX_METHOD_BYTES` | 32 字节 | 请求方法长度上限。 |
| `types::MAX_HEADERS` | 64 项 | 请求头、响应头或尾部字段各有数量限制。响应要给传输层生成的字段留出名额。 |
| `types::MAX_BUFFERED_BODY_BYTES` | 1 MiB | `BodyMode::Buffer` 的解码后正文上限，同时受 `max_body_bytes` 限制。更大的上传可使用流式接收。 |
| `types::MAX_RESPONSE_BODY_BYTES` | 64 KiB | 缓冲响应的正文上限。大文件或动态大响应可用 `StreamResponse`。 |

## 推进异步交换

`Exchange::poll` 的 `complete` 参数表示上传是否已通过完整校验。按下一步需要的资源返回 [`ExchangePoll`](../modules/http/src/exchange.rs)。

| 返回值 | 当前状态 | 下一步 |
| --- | --- | --- |
| `ExchangePoll::Receive` | 已排空待发送的上传数据 | 接收下一批客户端正文。正常请求在 `complete = true` 后再返回此值会得到 500。 |
| `ExchangePoll::Wait` | 等待 I/O 或定时器 | 先注册唤醒，或传入 `Some(Instant)` 指定继续处理的时间。 |
| `ExchangePoll::Yield` | 已有进展，本轮预算用尽 | 主动让出本轮执行机会，保留状态等待续跑。 |
| `ExchangePoll::Ready` | 最终响应可交付 | 设置 `response` 和保留的 `buffered_bytes`。非阻塞读取器返回 `WouldBlock` 前须安排唤醒。 |

## 独立解析和编码 HTTP/1

用 [`v1::parser`](../modules/http/src/v1/parser.rs) 和 [`v1::response`](../modules/http/src/v1/response.rs) 做报文测试时，解析器只处理一条请求，不生成请求 ID、不调用 Handler，也不接管 WebSocket 升级。下面的示例能放在已依赖 `maia-module-http` 的二进制工程中直接运行。

```rust
use maia_module_http::{Response, Version};
use maia_module_http::v1::{parser, response};

fn main() {
    let input = b"GET /one HTTP/1.1\r\nHost: localhost\r\n\r\nGET /two";
    let limits = parser::ParseLimits {
        max_header_bytes: 16 * 1024,
        max_body_bytes: 64 * 1024,
    };
    let first = parser::parse_request(input, limits).unwrap().unwrap();
    assert_eq!(first.request.version, Version::Http11);
    assert_eq!(first.request.path(), "/one");

    let tail = &input[first.consumed..];
    assert_eq!(tail, b"GET /two");
    assert!(parser::parse_request(tail, limits).unwrap().is_none());

    let wire = response::encode_response(
        &Response::empty(204),
        first.request.version,
        first.request.method == "HEAD",
        !first.keep_alive,
    ).unwrap();
    assert!(wire.starts_with(b"HTTP/1.1 204 "));
}
```

| 入口 | 输入或返回值 | 使用约定 |
| --- | --- | --- |
| `parser::parse_request` | `&[u8], ParseLimits` | `Ok(None)` 表示输入还不完整，保留当前字节并追加新数据后再解析。`Ok(Some(parsed))` 表示成功。失败的 `ParseError` 含状态码和静态错误消息。 |
| `ParsedRequest.consumed` | `usize` | 仅移除本次消耗的字节，余下的流水线数据留给下一次解析。 |
| `response::encode_response` | `&Response, Version, head, close` | 返回 `Result<Vec<u8>, String>`。仅接受 `Version::Http10` 和 `Version::Http11`。按请求是否为 HEAD 和是否关闭连接传入最后两个布尔值。 |
| `response::encode_response_with_framing` | 末尾追加 `chunked: bool` | 对已有缓冲正文选择分块编码。仅 HTTP/1.1 且允许正文时采用分块。HEAD 可声明分块，但不会写出数据块或结束块。 |
