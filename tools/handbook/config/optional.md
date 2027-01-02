## 7. Echo 回显服务

### `modules.echo` · TCP 按行回显

只有装配了 Echo 模块才能启用这一节。`[modules.echo_secondary]` 使用相同的四个键，两个实例独立配置。示例分别监听 `127.0.0.1:8081` 和 `127.0.0.1:8082`，可用来[观察 Worker 换代](/docs/ops/echo/)。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `listen` | 指定接收文本行的 TCP 监听地址。 | 数字地址字符串数组，使用 `IPv4:端口` 或 `[IPv6]:端口`。端口为 `1` 至 `65535`，不能与其他 TCP 监听重叠。 | `[]`，不监听 |
| `max_connections` | 限制每个 Worker 上该实例同时接入的连接数。 | `1` 至 `65536` | `1024` |
| `max_line_bytes` | 限制一行输入的长度，超长时关闭连接。 | `1` 至 `65536` 字节，不含末尾的换行符 LF。 | `16384` |
| `startup_delay_ms` | 延迟该实例启动，用于测试启动超时和回滚。 | `0` 至 `60000` 毫秒。两实例的延迟相加，计入 `process.startup_timeout_ms`。 | `0`，不延迟 |

## 8. 入站 TLS 与证书

[准备证书](/docs/tls/)后启用 `OPTIONAL TLS`，即可在 `8443` 增加 [HTTPS 站点](/docs/config/https/)。监听器设为 `tls = true` 时使用下表。若为该监听器单独配置 `tls = { ... }`，需在内联表中完整指定策略。访问上游使用独立的 [出站 TLS 配置](/docs/tls/outbound/)。

### `modules.http.tls` · 证书与客户端认证

证书链、私钥和 CA 文件使用 PEM 格式，单个文件最多 1 MiB。路径不能为空、不能含 NUL，最多 4096 字节。使用[自动签发](/docs/tls/acme/)时，证书和私钥两项可同时填写同一个已注册的引用，如 `"provider://acme/site"`。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `certificate` | 指定默认服务器证书链。 | 以站点证书开头的证书链文件路径，或 `provider://模块名/绑定名` 引用。 | 必填 |
| `private_key` | 指定与证书配对的私钥。 | 包含一把未加密私钥的文件路径，或与 `certificate` 相同的提供方引用。 | 必填 |
| `handshake_timeout_ms` | 限制客户端完成 TLS 握手的时间。 | `1` 至 `300000` 毫秒 | `10000` |
| `client_auth` | 决定是否要求客户端出示证书。 | `"off"` 不请求证书，`"optional"` 允许匿名但校验提交的证书，`"required"` 只接受证书验证通过的客户端。 | `"off"` |
| `client_ca_file` | 指定验证客户端证书所信任的 CA。 | CA 证书包文件路径。`client_auth` 为 `"optional"` 或 `"required"` 时必填，为 `"off"` 时必须省略。 | 未设置 |
| `server_names` | 将客户端发送的 SNI 名称关联到默认证书。 | ASCII 域名数组，支持精确名称和 `"*.example.org"` 这样的单层通配符。 | `[]` |
| `unknown_sni` | 处理客户端提交了名称但没有证书匹配的情况。 | `"fallback"` 选择默认证书，`"reject"` 拒绝握手。示例选用 `"reject"`。 | `"fallback"` |
| `missing_sni` | 处理客户端未发送 SNI 的情况。 | `"fallback"` 选择默认证书，`"reject"` 拒绝握手。示例选用 `"reject"`。 | `"fallback"` |

### `modules.http.tls.session` · 会话恢复

每个 Worker 按 TLS 配置分别缓存 TCP 和 QUIC 会话。重载后新一代 Worker 从空缓存开始。即使关闭恢复，程序也会检查其他字段的取值。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `enabled` | 控制会话缓存和新票据签发。 | `true` 启用，`false` 同时关闭两者。 | `true` |
| `capacity` | 限制每份缓存可保留的会话数。 | `1` 至 `65536` | `256` |
| `lifetime_secs` | 设置服务端缓存条目的有效期，不会延长客户端票据寿命。 | `1` 至 `604800` 秒 | `86400` |
| `tls13_tickets` | 指定每次 TLS 1.3 握手后签发的票据数。 | `0` 至 `8`。`0` 不影响 TLS 1.2 会话。启用 HTTP/3 的 0-RTT 时需大于零且 `enabled = true`。 | `2` |

### `modules.http.tls.sni` · 按域名选择证书

每个 `[[modules.http.tls.sni]]` 表增加一组证书，和站点单独配置的证书合计最多 128 组。精确域名优先于通配符。SNI 决定握手用哪张证书，HTTP 请求还需要通过 `allowed_hosts` 检查。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `server_names` | 指定选择这组证书的域名。 | 非空域名数组，规则同默认证书。忽略大小写后不能与同一监听的其他证书名称重复。 | 必填 |
| `certificate` | 指定这组域名的证书链。 | 证书链路径或提供方引用，证书需覆盖所列名称。 | 必填 |
| `private_key` | 为这组证书提供对应私钥。 | 匹配的私钥路径或与本组 `certificate` 相同的提供方引用。 | 必填 |

域名最长 253 字节，每个标签最长 63 字节。不接受 IP 地址、端口或末尾的点。`*.example.org` 匹配 `api.example.org`，不匹配 `example.org` 或 `a.b.example.org`。仅替换本地证书文件时，使用 `aeg-maia -s reload` 重新加载。
