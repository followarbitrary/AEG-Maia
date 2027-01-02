### `modules.http.listeners.routes` · 路径与方法

示例把 8080 端口的 7 条路由写在 [listeners/http.toml](/docs/config/http/) 中。在这个文件里用 `[[routes]]` 新增路由，在主文件的监听表后则用 `[[modules.http.listeners.routes]]`。模块默认路由和站点路由也使用下列字段。整个 HTTP 模块最多配置 1024 条路由。

Maia 先匹配路径，再匹配方法。路径按精确匹配、最长前缀、首个命中的正则表达式依次选择。没找到路径返回 404，路径命中但方法不符返回 405。比如前缀 `"/api/"` 能匹配 `/api/items`，不会匹配 `/apix`。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `match_type` | 选择路径匹配方式。 | `"exact"` 精确匹配、`"prefix"` 字面前缀、`"regex"` 整条路径正则匹配 | `"exact"` |
| `path` | 指定要匹配的路径，不含查询串。 | 最多 4096 字节。精确和前缀模式用以 `/` 开头的规范 ASCII 路径。正则模式用不含空白的非空 ASCII 表达式，编译上限 256 KiB，嵌套最多 64 层。 | `"/"` |
| `method` | 限定请求方法。没有显式 HEAD 时由 GET 处理 HEAD。 | 1 至 32 字节的大写 ASCII HTTP token，如 `"GET"`、`"HEAD"`、`"POST"`。同一匹配方式和路径最多 32 种方法，不可重复。开启 [cache.purge](#modules.http.listeners.routes.cache.purge) 自动添加的 PURGE 占用其中一个名额 | `"GET"` |

### `modules.http.listeners.routes` · 固定响应与静态文件

默认站点用 `static_root = "html"` 提供手册。Maia 保留完整请求路径，`/` 对应 `html/index.html`，`/docs/` 对应 `html/docs/index.html`。静态目录须在启动时可访问，详见[静态文件服务](/docs/http/static/)。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `status` | 设置固定响应的状态码。 | `200` 至 `599`。使用文件、代理、FastCGI 或 WebSocket 时保留 `200` | `200` |
| `body` | 原样发送固定文本。 | UTF-8 字符串，最多 65536 字节。状态码为 `204`、`205` 或 `304` 时必须为空 | `""` |
| `headers` | 为固定响应或静态文件预设响应头。 | 字符串键值表。最多 59 项、15872 字节，启用压缩后最多 57 项、15808 字节 | `{}` |
| `static_root` | 从指定目录读取文件。目录请求读取 `index.html`。 | 非空目录路径，相对路径从启动工作目录解析。仅限 GET 或 HEAD，要求空正文，不可与其他处理方式共用 | 未设置 |
| `compression` | 为该路由选择压缩方式。 | 配置表，如 `{ gzip = true }`。WebSocket 路由须省略 | 不压缩 |
| `cache` | 缓存可向不同客户端共享的响应。 | 仅限非 WebSocket 的 GET 路由。设置 `{}` 即按下表默认值启用 | 不缓存 |

### `modules.http.listeners.routes` · 客户端响应头

以下规则在缓存查找和压缩之后生效。三项合计最多 64 条规则，字段名忽略大小写，每个名称只能配置一次。传输分帧、`X-Request-Id` 和静态文件的范围、校验字段由 Maia 管理。静态文件除 `Content-Type`、`X-Content-Type-Options` 外还能配置最多 54 个初始字段，启用压缩后为 52 个。详见[路由与响应头](/docs/http/routes/)。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `response_set_headers` | 替换同名响应头的所有值，缺失时新增。 | 字符串键值表，如 `{ X-Content-Type-Options = "nosniff" }` | `{}` |
| `response_add_headers` | 保留已有值，另加一个同名字段。 | 字符串键值表。单值字段 `Date`、`Age`、`Content-Type` 请用替换规则 | `{}` |
| `response_remove_headers` | 删除指定响应头的所有值。 | 字段名数组，如 `["Server", "X-Powered-By"]` | `[]` |

### `modules.http.listeners.routes.compression` · 压缩

[动态压缩和预压缩](/docs/http/compression/)可以独立开启。比如只为手册首页启用 gzip，可在 `listeners/http.toml` 的第一条路由中设置 `compression = { gzip = true }`。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `gzip` | 允许动态生成 gzip 响应。 | `true` 或 `false` | `false` |
| `brotli` | 允许动态生成 Brotli 响应。 | `true` 或 `false` | `false` |
| `precompressed` | 按客户端接受的编码读取同目录中的 `.br` 或 `.gz` 文件。 | `true` 或 `false`。仅配置了 `static_root` 才能开启 | `false` |
| `min_length` | 已知正文长度时，跳过小于此阈值的动态压缩。 | 非负整数字节数。设为 `0` 取消长度门槛 | `1024` |

### `modules.http.listeners.routes.cache` · 响应缓存

启用[路由响应缓存](/docs/http/cache/)后，内存限额按路由、按 Worker 分别计算。使用多行配置时写在 `[modules.http.listeners.routes.cache]` 下，不能再给这条路由写内联的 `cache = { ... }`。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `ttl_secs` | 限制缓存保持新鲜的时间，命中不续期。 | `1` 至 `604800` 秒 | `60` |
| `max_entries` | 限制缓存条目数，正在填充的条目也占名额。 | `1` 至 `65536` 条 | `1024` |
| `max_bytes` | 限制本路由的内存缓存总量。 | `1` 至 `isize::MAX` 字节 | `8388608` |
| `max_object_bytes` | 限制可缓存的单份正文大小。 | `1` 至 `16777216` 字节，不能超过 `max_bytes` | `65536` |
| `coalesce` | 多个 Worker 同时未命中同一缓存键时，等待首个请求填充。 | `true` 或 `false` | `false` |
| `coalesce_timeout_ms` | 限制等待填充的时间，超时后独立回源。 | `1` 至 `86400000` 毫秒 | `1000` |
| `stale_if_error_secs` | 回源失败时，允许在过期后继续使用旧副本。 | `0` 至 `604800` 秒，`0` 关闭 | `0` |
| `stale_while_revalidate_secs` | 允许在过期后先返回旧副本，同时后台更新。 | `0` 至 `604800` 秒，`0` 关闭 | `0` |
| `purge` | 增加本机[清除缓存](/docs/http/cache/)的 PURGE 方法。 | `true` 或 `false`。不能与相同匹配方式和路径的显式 PURGE 路由重复。传输层对端、解析 PROXY 头后的对端和最终客户端 IP 都须为回环地址，否则返回 403 | `false` |
| `disk_path` | 指定二级磁盘缓存目录。 | 非空路径，使用静态文件根目录以外的专用目录 | 仅内存 |
| `disk_max_bytes` | 限制磁盘缓存目录中已发布文件的总大小。 | 正整数字节数，设置 `disk_path` 后生效 | `268435456` |

### `modules.http.listeners.routes` · FastCGI 与 WebSocket

[FastCGI](/docs/http/fastcgi/) 路由独占处理方式，不可同时配置 HTTP 代理、静态目录、固定响应或 WebSocket。[WebSocket](/docs/http/websocket/) 路由没有代理目标时在本地回显，配置代理目标后则转发到上游。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `fastcgi_pass` | 把请求交给 FastCGI 应用。 | `"host:port"` 或 Unix 上的 `"unix:/绝对路径"`。明文连接，不支持 CONNECT | 未设置 |
| `fastcgi_script` | 把固定文件名传给应用的 `SCRIPT_FILENAME`。 | 须配合 `fastcgi_pass`。应用端的绝对文件名，最多 4096 字节。使用 PHP-FPM 时请指定入口脚本 | 未设置 |
| `websocket` | 接受 HTTP/1.1 Upgrade 或 HTTP/2、HTTP/3 扩展 CONNECT。 | `true` 或 `false`。开启时用 GET，省略缓存、压缩、静态目录和固定响应 | `false` |
| `websocket_upstream_version` | 选择与上游建立 WebSocket 的方式。 | 仅 WebSocket 代理可设。`"v1"` 用 Upgrade，`"v2"`、`"v3"` 需上游支持扩展 CONNECT，`"v3"` 还要求 TLS | `"v1"` |

### `modules.http.listeners.routes` · 代理目标与连接

[反向代理](/docs/http/proxy/)在 `proxy_pass`、`proxy_backends`、`proxy_upstream` 中选一个，省略固定响应和静态目录。网络地址只写主机和端口，可带协议，不含用户信息、路径或查询串。HTTP 和 HTTPS 默认端口分别为 80、443，IPv6 地址用方括号包围。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `proxy_pass` | 将请求转到一个地址。 | `"host:port"`、`"http://host[:port]"`、`"https://host[:port]"` 或 Unix 上的 `"unix:/绝对路径"`。WebSocket 路由还支持 `ws://` 和 `wss://` | 未设置 |
| `proxy_backends` | 为本路由单独定义上游组。 | 含 1 至 64 个不同地址的节点表数组，不可混用明文和 TLS | 未设置 |
| `proxy_upstream` | 引用已有命名组，优先查找本站，再查全局。 | 区分大小写的组名，如 `"api"`。引用时把调度、并发、健康、TLS 与 PROXY 协议策略配置在组内 | 未设置 |
| `proxy_http_version` | 指定普通上游请求的 HTTP 版本。引用同一命名组的已发布路由共享[主动探测](/docs/http/upstreams/)，整组取其中最高的 `proxy_http_version`，不受 `websocket_upstream_version` 影响。 | `"v1"` 用 HTTP/1.1，`"v2"` 用明文直连或 TLS 协商 h2，`"v3"` 要求所有节点支持 QUIC、TLS 和 h3 | `"v1"` |
| `proxy_connect_timeout_ms` | 限制 DNS、建连、PROXY 头、握手及重试的总时间。 | `1` 至 `86400000` 毫秒。显式设置后握手也计入该时限 | 5000 毫秒，TLS 另加组内最长握手时限 |
| `proxy_response_timeout_ms` | 分别限制请求收齐后等待最终响应头、每次等待后续正文的时间。 | `1` 至 `86400000` 毫秒 | 继承模块同名项，模块未设时用 `idle_timeout_ms` |
| `proxy_host` | 改写上游 Host 或 `:authority`，连接地址和 TLS 身份保持不变。 | ASCII 域名、IPv4 或带方括号的 IPv6，可带非零端口，最多 260 字节 | 节点主机与端口，Unix 套接字用 `localhost` |

### `modules.http.listeners.routes` · 上游请求头

三项合计最多 64 条规则。每条按字段名和值的字节数另加 32 字节计，总量不超过 64 KiB。字段名忽略大小写，不可重复。不允许修改传输分帧、代理管理的转发头或 WebSocket 握手字段。要改 Host，请用 `proxy_host`。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `proxy_set_headers` | 替换上游请求中同名字段的所有值，缺失时新增。 | 字符串键值表，如 `{ X-Service = "catalog" }` | `{}` |
| `proxy_add_headers` | 在原有请求头之后追加同名字段。 | 字符串键值表，如 `{ X-Tag = "edge" }` | `{}` |
| `proxy_remove_headers` | 转发前删除指定请求头的所有值。 | 字段名数组，如 `["X-Debug", "X-Internal-Token"]` | `[]` |

### `modules.http.listeners.routes` · 路由内的上游策略

以下设置仅供 `proxy_pass` 和 `proxy_backends` 使用。其中负载均衡策略、哈希键和路由 Cookie 三项仅供 `proxy_backends` 使用。引用命名组时请省略这些字段，即使关闭 PROXY 协议也应在组内设置。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `send_proxy_protocol` | 在新建上游 TCP 连接时，先于 TLS 或 HTTP 发送 PROXY 头。 | `"off"`、`"v1"`、`"v2"`、`"auto"`。自动模式沿用入站版本，未收到 PROXY 头时用 v2。Unix 套接字和 QUIC 仅可关闭 | `"off"` |
| `proxy_max_in_flight` | 限制每个 Worker 在本路由上的并发代理请求数。 | `1` 至 `65536`。使用 `proxy_pass` 时单节点也用这个上限 | `512` |
| `proxy_health` | 配置节点摘除、恢复和主动探测。 | 健康检查表。如 `{ path = "/ready" }` | 单节点关闭，多节点被动检查 |
| `proxy_tls` | 为本路由的上游设置默认 TLS 策略。 | 出站 TLS 表。可为裸地址开启 TLS，不能用于显式明文或 Unix 地址 | 按地址协议决定 |
| `proxy_balance` | 选择内联组的调度算法。 | `"round_robin"`、`"least_conn"`、`"consistent_hash"`、`"ip_hash"`、`"sticky"`，含义同下表 | `"round_robin"` |
| `proxy_hash_key` | 指定一致性哈希的输入。 | 仅 `"consistent_hash"` 可设。选 `"uri"`、`"path"`、`"header:NAME"` 或 `"cookie:NAME"`，名称限制同下表 | `"uri"` |
| `proxy_sticky_cookie` | 指定会话保持使用的 Cookie 名。 | 仅 `"sticky"` 可设。名称限制同下表 | `"MAIA_ROUTE"` |

### `modules.http.upstreams.api` · 命名上游组

示例中的 `api` 可替换为实际组名。名称长度为 1 至 64 字节，限 ASCII 字母、数字、点、下划线和连字符，含点时用引号包住组名。全局与站点的[命名上游组](/docs/http/upstreams/)合计最多 1024 个。同一 Worker 中引用同一个组的路由共享该组的并发额度。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `backends` | 声明组内节点。 | 含 1 至 64 个不同地址的节点表数组，全部使用明文或全部使用 TLS | 必填 |
| `max_in_flight` | 限制每个 Worker 在此组中的并发代理请求数。 | `1` 至 `65536` | `512` |
| `balance` | 决定请求如何分配给健康节点。 | `"round_robin"` 加权轮询、`"least_conn"` 按权重选在途请求最少的节点、`"consistent_hash"` 按指定键哈希、`"ip_hash"` 按客户端 IP 哈希、`"sticky"` 按 Cookie 保持会话 | `"round_robin"` |
| `hash_key` | 为 `"consistent_hash"` 选择输入。 | `"uri"` 含查询串、`"path"` 不含查询串、`"header:NAME"` 取请求头、`"cookie:NAME"` 取 Cookie。NAME 为 1 至 128 字节的 HTTP token | `"uri"` |
| `sticky_cookie` | 为 `"sticky"` 指定路由 Cookie 名。 | 1 至 128 字节的 HTTP token，不能以 `__Host-` 或 `__Secure-` 开头 | `"MAIA_ROUTE"` |
| `send_proxy_protocol` | 为本组的上游 TCP 连接统一设置 PROXY 头。 | `"off"`、`"auto"`、`"v1"` 或 `"v2"`，行为和传输限制同路由选项 | `"off"` |
| `health` | 指定整组的健康检查策略。 | 与 `proxy_health` 共用下方健康检查字段 | 单节点关闭，多节点被动检查 |
| `tls` | 指定组内节点的默认出站 TLS 策略。 | 与 `proxy_tls` 共用下方 TLS 字段。如示例的 `[modules.http.upstreams.secure.tls]` | 按地址协议决定 |

### `modules.http.listeners.routes.proxy_backends` · 单个上游节点

命名组的 `backends` 和路由的 `proxy_backends` 数组中，每个元素都使用下列字段。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `address` | 指定节点的连接目标。 | 同 `proxy_pass` 的地址格式。规范化后组内不可重复 | 必填 |
| `weight` | 设置调度时的相对权重。 | `1` 至 `65535` | `1` |
| `max_in_flight` | 限制每个 Worker 在组内此节点上的并发代理请求数。 | `1` 至 `65536`，同时受组和模块上限约束 | `256` |
| `tls` | 为这个节点单独配置出站 TLS。 | 出站 TLS 表，整表替换上级策略，未写的子项使用代码默认值 | 继承组或路由策略 |

### `modules.http.listeners.routes.proxy_health` · 健康检查

命名组的 `health` 使用同一组字段。比如 `health = { path = "/health", fall = 2 }` 会主动探测 `/health`，收到 2xx 响应头视为成功。省略整个健康表时，单节点不做健康管理，多节点仍会根据实际请求的失败情况摘除节点。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `path` | 开启主动 GET 探测并指定目标路径。 | 以 `/` 开头的规范路径，最多 4096 字节 | 不主动探测 |
| `interval_ms` | 设置探测间隔。没有主动探测时限制故障节点再次接受试探请求前的等待时间。 | `50` 至 `86400000` 毫秒 | `5000` |
| `timeout_ms` | 限制单次主动探测从解析到收到响应头的总时间。 | `1` 至 `300000` 毫秒 | `2000` |
| `fall` | 连续失败达到此次数后摘除节点。主动和被动失败分别计数。 | `1` 至 `65535` 次 | `1` |
| `rise` | 连续成功达到此次数后恢复节点。启用主动探测时按探测结果恢复。 | `1` 至 `65535` 次 | `1` |

### `modules.http.listeners.routes.proxy_tls` · 出站 TLS

命名组和节点的 `tls` 也使用下列[上游 TLS](/docs/http/upstream-tls/) 字段。文件路径不能为空或含 NUL，最长 4096 字节，相对路径从启动工作目录解析。客户端证书和私钥要成对提供。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `verify` | 验证上游证书链和服务端身份。 | `true` 或 `false`。关闭后无法确认上游身份 | `true` |
| `server_name` | 覆盖 TLS 的 SNI 和证书校验名称。 | 精确 ASCII DNS 名，不含通配符、IP 或端口 | 使用节点主机名。IP 目标校验 IP SAN 且不发送 SNI |
| `handshake_timeout_ms` | 限制单个节点完成 TLS 握手的时间。 | `1` 至 `300000` 毫秒 | `5000` |
| `ca_file` | 替换验证上游证书使用的信任根。 | CA 证书 PEM 文件路径 | 系统信任根 |
| `client_cert` | 双向 TLS 时向上游出示客户端证书链。 | PEM 证书链路径，须同时配置 `client_key` | 未设置 |
| `client_key` | 加载与客户端证书匹配的私钥。 | PEM 私钥路径，须同时配置 `client_cert` | 未设置 |
