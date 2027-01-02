## 5. HTTP 服务

模块级设置对所有监听生效。常用设置包括[允许的主机](#modules.http.allowed_hosts)、[连接上限](#modules.http.max_connections)、[请求体大小](#modules.http.max_body_bytes)、[超时](#modules.http.idle_timeout_ms)、[访问日志](#modules.http.access_log)和[上游连接池](#modules.http.proxy_pool_max_idle)。要改端口，请修改监听的 [`address`](#modules.http.listeners.address)。

### `modules.http` · 监听与默认路由

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `listen` | 用简写声明一个或多个监听。 | 地址字符串和内联表组成的数组，可混用。 | `[]` |
| `listeners` | 分别配置每个地址的协议、证书和路由。 | 监听表数组，可与 `listen` 并用。同一传输协议不能重复绑定同一地址。 | `[]` |
| `version` | 指定单一默认协议。 | `"v1"`、`"v2"` 或 `"v3"`，与 `versions` 互斥。 | `"v1"` |
| `versions` | 指定一个或多个默认协议。 | 从 `"v1"`、`"v2"`、`"v3"` 中选择，数组非空且不重复。 | 取 `version` |
| `tls` | 为需要加密的监听提供默认证书和握手策略。 | TLS 配置表，至少提供 `certificate` 和 `private_key`。 | 未配置 |
| `tcp_nodelay` | 控制入站 TCP 连接的小包发送。 | `true` 禁用 Nagle 算法，`false` 允许合并小包。对 QUIC 无效。 | `true` |
| `routes` | 设置默认主机的路由。 | 路由表数组，模块、所有监听和站点共最多 1024 条。 | `[]` |
| `sites` | 按请求主机选择虚拟站点。 | 站点表数组，模块和所有监听共最多 256 个。 | `[]` |
| `upstreams` | 定义可供多条路由引用的上游组。 | 用组名作键的表，与各站点的上游组合计最多 1024 组。 | `{}` |
| `phase_modules` | 在请求处理阶段执行改写、访问检查等操作。 | 实例表数组，最多 128 个。 | `[]` |

`"v1"` 用 TCP 提供 HTTP/1.0 和 HTTP/1.1。`"v2"` 用 TCP 提供 HTTP/2，明文客户端须直接发起 HTTP/2，TLS 客户端通过 ALPN 协商 `h2`。`"v3"` 用 UDP 提供 HTTP/3，必须启用 TLS 1.3 和 ALPN `h3`。只选 `"v3"` 时不绑定 TCP。

### `modules.http` · 主机与客户端准入

示例只允许 `localhost`、`127.0.0.1` 和 `[::1]`。添加域名时也要更新 `allowed_hosts`。直连客户端按 TCP 或 QUIC 连接计数，可信代理后的客户端按活跃请求或流计数。所有监听、Worker 和仍在排空的旧代共用额度。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `allowed_hosts` | 限制可访问的主机，未获允许返回 `403`。 | 域名、IPv4 或带方括号的 IPv6 字符串数组。省略端口可匹配任意端口。`"*"` 允许任意合法主机，`[]` 全部拒绝。 | `["*"]` |
| `max_connections` | 限制同时接入的 TCP 和 QUIC 连接总数。 | `1` 至 `65536`，还要满足共享区容量要求。 | `1024` |
| `max_connections_per_ip` | 限制单个来源 IP 的并发量。 | `0` 至 `65536`，`0` 关闭默认单 IP 限额。 | `64` |
| `max_connections_per_ip_overrides` | 覆盖指定 IP 的并发限额，不授予代理信任。 | 最多 256 个精确 IP，每项 `0` 至 `65536`，`0` 免除该 IP 的限制。IPv4 用原地址作键，如 `{ "203.0.113.8" = 256 }`，不能用映射地址 `::ffff:203.0.113.8`。同一 IPv6 地址的不同写法也算重复键。 | `{}` |
| `trusted_proxies` | 允许指定代理通过 `X-Forwarded-For` 提供客户端 IP。先解析 PROXY 头，再判断代理是否可信。 | 最多 256 个 IP 或网络地址对齐的 CIDR。前缀长度不能有前导零，IPv4 取 `1` 至 `32`，IPv6 取 `1` 至 `128`，IPv4 映射的 IPv6 地址仅接受 `97` 至 `128`。例如 `::ffff:192.0.2.0/120` 等价于 `192.0.2.0/24`。 | `[]` |

启用监听后，共享准入表有 `min(floor(memory.region_bytes / 128), 131072)` 个位置。除 `max_connections` 外，启用 HTTP/2 或 HTTP/3 的监听还需预留 `max_concurrent_streams` 个位置。若只监听 HTTP/1 但主动探测 HTTP/2 或 HTTP/3 上游，则多留 1 个位置。

### `modules.http` · 缓冲与请求大小

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `max_buffer_bytes` | 限制所有 Worker 保留的 HTTP 输入、解析和输出缓冲总量。 | 正整数字节。接收 PROXY 头至少需要 `4096` 字节。HTTP/2 至少需要 `107016 + max(max_header_bytes, 16384)` 字节。 | `67108864` |
| `max_header_bytes` | 限制请求头大小。HTTP/1 计入请求行，HTTP/2 和 HTTP/3 计入解码后的伪头及每字段 32 字节开销。 | 上限 `65536` 字节。HTTP/1 最低 `128`，明文 HTTP/2 最低 `166`，加密 HTTP/2 和 HTTP/3 最低 `167` 字节。 | `16384` |
| `max_body_bytes` | 限制解码后的请求体总量。WebSocket 升级后按单条消息计算。 | 非负整数字节，`0` 只允许空正文。缓冲整个请求体的处理器另有 1 MiB 上限。 | `65536` |

### `modules.http` · 多路复用与帧速率

并发流数适用于入站和上游 HTTP/2、HTTP/3 连接。其余速率按每条入站连接统计，超过限额会关闭连接。帧数和控制帧数限制也适用于 WebSocket。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `max_concurrent_streams` | 限制单条连接同时处理的请求流数。 | `1` 至 `1024` 个，上游可进一步限制。 | `128` |
| `max_frames_per_sec` | 限制所有入站帧，包括 DATA。 | `1` 至 `4294967295` 帧/秒。 | `262144` |
| `max_control_frames_per_sec` | 限制控制帧开销。SETTINGS 按条目计数，至少计一次。 | `1` 至 `4294967295` 次/秒。 | `16384` |
| `max_streams_per_sec` | 限制 HTTP/2 HEADERS 和 HTTP/3 对端新建流，含被拒绝的流。 | `1` 至 `4294967295` 次/秒。 | `16384` |
| `max_resets_per_sec` | 限制 RST_STREAM、RESET_STREAM 和 STOP_SENDING。 | `1` 至 `4294967295` 次/秒。 | `1024` |
| `max_hpack_bytes_per_sec` | 限制 HTTP/2 压缩头部片段的接收速度。 | `1` 至 `4294967295` 字节/秒。 | `16777216` |
| `max_qpack_bytes_per_sec` | 限制 HTTP/3 编码字段和 QPACK 指令的接收速度。 | `1` 至 `4294967295` 字节/秒。 | `16777216` |

### `modules.http` · HTTP/3 与 QUIC

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `http3_receive_queues` | 设定首次绑定每个 HTTP/3 地址时预留的最少 UDP 接收队列数。 | 仅 Linux，`1` 至 `256`。`1` 取消额外预留。提高到现有队列数以上需完整重启。 | 自动预留 |
| `http3_coalesce_small_responses` | 允许同步小响应的头部和正文在同一轮发送。 | `true` 或 `false`，适合先测量多路复用小响应的尾延迟再决定。 | `false` |
| `http3_zero_rtt` | 接受会话恢复时的早期数据，验证客户端 Finished 后才处理请求。 | `true` 或 `false`。启用时需有 `v3` 监听，且每个 `v3` 监听都开启会话并签发 TLS 1.3 票据。 | `false` |
| `http3_qpack_blocked_streams` | 限制等待 QPACK 动态表插入的请求流数。 | `0` 至 `16` 个。`0` 只允许引用已确认的动态表项。 | `0` |

### `modules.http` · 请求与响应超时

收到新数据会刷新空闲计时，收头和收完正文的绝对期限都从请求首字节算起。把最低速率设为 `0` 只会停用相应的速率检查，超时仍然生效。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `idle_timeout_ms` | 限制接收请求或发送响应期间没有读写进展的时间。 | `1` 至 `86400000` 毫秒。 | `15000` |
| `header_timeout_ms` | 限制收完请求头所用的总时间。 | `1` 至 `86400000` 毫秒。 | `5000` |
| `body_timeout_ms` | 限制收完整个请求的总时间，包含读取请求头。 | `1` 至 `86400000` 毫秒。 | `30000` |
| `min_read_bytes_per_sec` | 设置最低平均读取速度。HTTP/1 和 HTTP/2 分别检查头部和正文，HTTP/3 只检查正文。 | 非负整数，单位为字节/秒。`0` 关闭。 | `128` |
| `min_read_grace_ms` | 设置开始检查最低读取速度前的宽限期。 | `1` 至 `86400000` 毫秒。 | `2000` |
| `write_timeout_ms` | 限制单次响应的发送时间，含 TCP 上的 TLS 刷写。HTTP/3 按流计时。 | `1` 至 `86400000` 毫秒。 | `30000` |
| `min_write_bytes_per_sec` | 设置最低平均发送速度。等待磁盘或上游数据时暂停检查。 | 非负整数，单位为字节/秒。`0` 关闭。 | `128` |
| `min_write_grace_ms` | 设置开始检查最低发送速度前的宽限期。 | `1` 至 `86400000` 毫秒。 | `2000` |

### `modules.http` · 客户端连接与日志

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `keep_alive` | 允许客户端复用连接。 | `true` 允许复用，`false` 在一次响应后结束连接。 | `true` |
| `keep_alive_timeout_ms` | 响应发完后，等待下一次请求的最长时间。 | `1` 至 `86400000` 毫秒。示例固定为 `15000` 毫秒。 | 继承 `idle_timeout_ms` |
| `keep_alive_max_requests` | 限制单条连接累计接收的请求数。 | `0` 至 `1000000`，`0` 不限。达到上限时 HTTP/1 关闭连接，HTTP/2 和 HTTP/3 发送 GOAWAY 并排空。 | `0` |
| `chunked_response` | 对 HTTP/1.1 缓冲响应使用分块传输。 | `true` 分块，`false` 使用 Content-Length。启用 `v3` 且没有 `v1` 时只能设为 `false`。 | `false` |
| `access_log` | 以 info 级别记录处理结果，包括错误响应。 | `true` 或 `false`，输出目的地由 `logging.outputs.info` 决定。 | `true` |
| `access_log_include_query` | 在日志变量 `{uri}` 和 `{request_url}` 中保留查询串。 | `true` 或 `false`。开启后令牌等敏感值可能写入日志。`{path}` 始终不含查询串。 | `false` |

### `modules.http` · 上游连接池

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `proxy_max_in_flight` | 限制每个 Worker 同时处理的代理请求总数，含复用连接的请求。 | `1` 至 `65536` 个。路由、上游组和节点可另设更低限额。 | `1024` |
| `proxy_pool_max_idle` | 限制每个 Worker 保留的空闲上游连接总数。 | `0` 至 `1024` 个。`0` 禁止保留空闲连接，活跃连接仍可多路复用。 | `128` |
| `proxy_pool_idle_timeout_ms` | 决定空闲上游连接多久后从池中移除。 | `1` 至 `86400000` 毫秒，独立于客户端的长连接超时。 | `30000` |
| `proxy_response_timeout_ms` | 上传结束后限制等待完整最终响应头的时间，也限制随后每次等待正文的时间。 | `1` 至 `86400000` 毫秒。路由可单独覆盖。 | 继承 `idle_timeout_ms` |

### `modules.http.phase_modules` · 请求处理阶段

示例的可选规则把 `/ready` 改写为 `/health`，保留原查询串。实例先按[处理阶段](/docs/http/phases/)执行，再按阶段内的优先级排序。单个请求最多改写 8 次。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `name` | 唯一标识一个处理实例。 | 1 至 64 个 ASCII 字母、数字、下划线或连字符，不可重名。 | 必填 |
| `kind` | 选择实例使用的实现。 | `"server_rewrite"` 在首次选路前改写，`"rewrite"` 改写后重新选路，`"deny"` 拒绝访问，`"delay"` 延迟处理。也可指定已注册的扩展。 | 取 `name` |
| `priority` | 决定同一阶段内的先后顺序。 | 整数 `-32768` 至 `32767`，小值先执行，同值按声明顺序执行。 | 实现指定，内置为 `0` |
| `options` | 为当前实现提供参数。 | 参数表，只能包含该实现支持的键。 | `{}`，仍需满足必填项 |

### `modules.http.phase_modules.options` · 内置处理参数

路径须以 `/` 开头，最长 4096 字节，使用规范 ASCII 路径，不含查询串、片段、连续斜杠或点段。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `from` | 精确匹配要改写的原路径。 | 路径字符串，如 `"/ready"`。 | 两种改写均必填 |
| `to` | 指定改写后的站内目标。 | 路径字符串，如 `"/health"`，必须与 `from` 不同。 | 两种改写均必填 |
| `path` | 限定拒绝或延迟处理的路径。 | 路径字符串，精确匹配，仅用于 `deny` 和 `delay`。 | 所有路径 |
| `status` | 指定拒绝访问时返回的状态码。 | `400` 至 `599`，仅用于 `deny`。 | `403` |
| `ms` | 设置异步等待时间。 | `1` 至 `60000` 毫秒，仅用于 `delay`。 | `delay` 必填 |

## 6. 监听、路由与上游

先选择监听地址和协议，再根据主机名与请求路径分配路由。可直接查看[虚拟站点](#modules.http.listeners.sites.server_names)、[路径匹配](#modules.http.listeners.routes.match_type)、[静态目录](#modules.http.listeners.routes.static_root)、[压缩](#modules.http.listeners.routes.compression)、[缓存](#modules.http.listeners.routes.cache)、[反向代理](#modules.http.listeners.routes.proxy_pass)和[命名上游](#modules.http.upstreams.api.backends)。

### `modules.http.listeners` · 每个地址的设置

地址字符串如 `listen = ["127.0.0.1:8080"]` 和完整的 `[[modules.http.listeners]]` 表都继承模块的协议和 TLS 设置。**内联表的默认值不同**。例如 `listen = [{ address = "127.0.0.1:8080" }]` 默认使用 `versions = ["v1"]` 和 `tls = false`。内联表可写下列字段中的 `address`、`versions`、`proxy_protocol`、`routes`、`sites`，以及布尔型 `tls`。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `address` | 绑定本地 IP 和端口。 | 数字 IPv4 或加方括号的 IPv6，端口 `1` 至 `65535`。如 `"[::1]:8080"`。 | 必填 |
| `version` | 为此监听只选一种协议。 | `"v1"`、`"v2"` 或 `"v3"`，与同表的 `versions` 互斥。 | 继承模块协议 |
| `versions` | 覆盖此监听的协议列表。 | 非空、不重复的协议数组，如 `["v1", "v2"]`。 | 继承模块协议 |
| `tls` | 选择明文、模块证书或独立证书。 | `false` 使用明文，`true` 要求模块已配置 TLS，完整配置表会替换模块策略。 | 继承模块 TLS |
| `proxy_protocol` | 要求连接先发送 PROXY v1 或 v2 头，再开始 TLS 或 HTTP。 | `true` 或 `false`。仅用于有 TCP 的监听，启用时只允许受控代理接入。 | `false` |
| `include` | 将子文件的顶层字段并入当前监听。 | 非空路径字符串或非空路径数组。详见[配置层级与 include](/docs/config/include/)。 | 不导入 |
| `routes` | 指定此监听的默认主机路由。 | 路由表数组，`[]` 清空默认主机路由。 | 与 `sites` 一起继承 |
| `sites` | 指定此监听的虚拟站点。 | 站点表数组，`[]` 清空站点。 | 与 `routes` 一起继承 |

只有同时省略 `routes` 和 `sites` 才继承模块的两张表。只要写了其中一个，另一个就默认为空。通过 `include` 导入的路由和站点也按此规则处理。

### `modules.http.listeners.sites` · 虚拟站点

模块级 `[[modules.http.sites]]` 也使用这些字段。请求先经过 `allowed_hosts` 检查，再依次匹配带端口的名称、不带端口的名称和默认站点。配置了站点后，若请求未命中任何站点且没有默认路由，返回 `421`。命中站点后只查该站点的路由。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `server_names` | 按 Host 或 `:authority` 选中站点。 | 1 至 256 个域名、IP 或带端口的主机名，规范化后不可重复。`"*"` 设为默认站点，与同级非空 `routes` 互斥。 | 必填 |
| `routes` | 定义站内的请求路径和处理方式。 | 路由表数组，未匹配时不会回退到其他站点。 | `[]` |
| `upstreams` | 为站内路由定义命名上游。 | 按组名组织的表。优先查站内定义，找不到再查模块级同名组。 | `{}` |
| `proxy_protocol` | 对本站所在的整个 TCP 监听强制要求 PROXY 头。 | `true` 或 `false`。任一站点启用都会影响同一监听的其他站点和默认路由。 | `false` |
| `tls` | 将站点证书加入监听的 SNI 映射。 | 证书表，要求至少一个 TLS 监听使用本站。所有站点名称都须是精确 DNS 名，不能含端口、尾点、IP 或通配符。 | 沿用监听的 SNI 策略 |

### `modules.http.listeners.sites.tls` · 站点证书

站点只能替换证书和私钥，客户端认证等策略由监听统一设置。每个 TLS 上下文的站点证书与额外的 `tls.sni` 条目合计最多 128 项，同一名称不能重复配置。使用动态证书时，两项也可以填写同一个[证书提供方引用](#modules.http.tls.certificate)。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `certificate` | 指定站点的证书链。 | PEM 文件路径，叶证书在前，需覆盖站点名称。 | 配置站点 TLS 时必填 |
| `private_key` | 指定与叶证书匹配的私钥。 | 未加密的 PEM 私钥文件路径。 | 配置站点 TLS 时必填 |
