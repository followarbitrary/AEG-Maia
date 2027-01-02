## 进程与共享区

### `process` · 服务实例

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `workers` | 设置提供 HTTP 服务并共享证书更新的 Worker 数量。 | 整数 `1` 至 `256`。示例的两个 Worker 使用同一份已发布证书。 | `2` |
| `pid_file` | 保存 Master 进程号，供状态查询和重载命令定位实例。 | 普通文件路径，父目录须存在。示例用 `"maia-acme.pid"`，控制命令也要指定 `-p maia-acme.pid`。 | `"aeg-maia.pid"` |

### `memory` · HTTP 与证书槽位

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `region_bytes` | 为 HTTP 共享区和 ACME 证书槽位提供总预算。 | `0` 至 `isize::MAX` 字节，需容纳全部区域。示例使用 `8388608`（8 MiB）。修改需完整重启。 | `1048576` |

## 验证入口与 HTTPS 监听

### `modules.http` · 接收验证请求

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `listen` | 声明接收 HTTP-01 验证请求和提供 HTTPS 服务的地址。 | 地址字符串或内联表组成的数组。示例使用下方的内联字段分别配置 80 和 443 端口。 | `[]`，不监听 |
| `allowed_hosts` | 限制 HTTP 请求可以访问的主机，需覆盖申请证书的域名。 | 主机名或 IP 字符串数组，可含端口。`"*"` 允许任意合法主机，`[]` 拒绝所有主机。建议明确列出域名。 | `["*"]` |

### `modules.http.listen` · 数组中的每个监听

以下三个字段写在 `listen = [{ ... }, { ... }]` 的每个内联表中。示例由 80 端口接收明文验证请求，443 端口为 HTTP/1、HTTP/2 绑定 TCP，为 HTTP/3 绑定 UDP。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `address` | 指定监听的 IP 和端口。 | 数字 `IPv4:端口` 或 `[IPv6]:端口`，端口为 `1` 至 `65535`。`0.0.0.0` 绑定全部 IPv4 接口。 | 必填 |
| `versions` | 为该端口选择 HTTP 协议。 | 非空数组，可选 `"v1"`、`"v2"`、`"v3"`，不能重复。HTTP-01 入口须支持明文 `"v1"`，`"v3"` 要求 TLS。 | `["v1"]` |
| `tls` | 决定是否使用模块的 TLS 策略。 | `false` 提供明文服务，`true` 使用 `[modules.http.tls]`。端口号本身不会开启 TLS。 | `false` |

## 证书绑定与请求路由

### `modules.http.tls` · 选用 ACME 证书

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `certificate` | 指定握手时提供的证书链。 | 托管证书使用 `"provider://acme/证书名"`，示例的 `site` 对应 [`name`](#modules.acme.certificates.name)。静态证书可改用 PEM 路径。 | 配置 TLS 时必填 |
| `private_key` | 指定证书配套的私钥。 | 使用托管证书时与 `certificate` 填写同一引用。使用静态证书时填写匹配的未加密 PEM 私钥路径。 | 配置 TLS 时必填 |
| `server_names` | 按 TLS 握手中的 SNI 选择此证书。 | 托管证书填写精确 DNS 名数组。所列名称必须由 [`domains`](#modules.acme.certificates.domains) 覆盖。 | `[]` |
| `unknown_sni` | 处理客户端发来的名称没有匹配证书的情况。 | `"fallback"` 选择默认证书，`"reject"` 拒绝握手。示例取 `"reject"`。 | `"fallback"` |
| `missing_sni` | 处理客户端没有发送 SNI 的情况。 | `"fallback"` 选择默认证书，`"reject"` 拒绝握手。示例取 `"reject"`。 | `"fallback"` |

### `modules.http.routes` · 业务响应

示例中的两个监听共用此路由。普通 GET 请求会收到 `ok`，ACME 验证请求由模块单独处理。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `path` | 指定业务路径。示例的 `"/"` 和前缀模式一起使用。 | 最多 4096 字节。精确和前缀模式用以 `/` 开头的规范路径，正则模式用完整路径表达式。 | `"/"` |
| `match_type` | 选择路径匹配方式。 | `"exact"` 精确匹配，`"prefix"` 匹配前缀，`"regex"` 匹配完整路径。示例取 `"prefix"`。 | `"exact"` |
| `body` | 设置普通请求命中后的固定响应文本。 | UTF-8 字符串，最多 65536 字节。无需在此填写验证令牌。 | `""` |

## ACME 签发设置

### `modules.acme` · CA 目录与账号

示例使用 Let's Encrypt 测试环境。先用测试目录验证 HTTP-01 流程，正式上线时再替换 `directory`。同一份配置只填写一个目录，Maia 按目录 URL 分开保存账号和证书。

- **测试目录**为 `https://acme-staging-v02.api.letsencrypt.org/directory`。普通客户端通常不信任它签发的证书。
- **生产目录**为 `https://acme-v02.api.letsencrypt.org/directory`。也可以填写其他支持 HTTP-01 且无需外部账号绑定的 ACME v2 目录。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `directory` | 指定 ACME 服务的目录入口，用于注册账号和申请证书。 | HTTPS URL，最多 4096 字节，不含用户信息或 `#` 片段。端口为 `1` 至 `65535`，省略时用 `443`。 | 必填 |
| `ca_file` | 指定 Maia 连接 ACME 服务端时使用的信任根，仅影响签发和续期所用的 HTTPS 连接。 | 只含证书的 PEM 文件，最多 1 MiB。路径非空，不含 NUL，最多 4096 字节。配置后替换系统信任根。 | 系统信任根 |
| `email` | 注册新账号时提交联系邮箱。修改此项不会更新已有账号。 | 最多 254 字节，如 `"ops@example.org"`。`@` 前至少一位，只允许 ASCII 字母、数字和 `.-_+`，后接有效 DNS 名。 | 不提交邮箱 |
| `accept_terms` | 确认接受所选 CA 的服务条款。 | 阅读并接受条款后显式填写 `true`。省略或填 `false` 均无法通过检查。 | 必填 |

精简 Linux 容器中，若 `check` 报 `client TLS: no usable system roots`，请在运行镜像安装系统根证书包，或将可信 PEM 包挂载到容器并用 `SSL_CERT_FILE` 指定包的路径。确保预检和实际服务使用相同的挂载与环境。若只想指定 ACME 服务端的信任根，可在 `[modules.acme]` 中设置 `ca_file = "certs/acme-server-ca.pem"`，再执行 `aeg-maia check -c examples/acme.toml`。

### `modules.acme` · 状态目录与证书容量

示例预留两个槽位，当前只用一个。每个证书槽位约占 64 KiB 共享内存，单版 PEM 证书链和私钥合计最多 32 KiB。增加槽位时要核对[共享内存预算](#memory.region_bytes)。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `state_dir` | 持久化账号凭据、证书链、私钥、锁和重试记录。 | 专用目录路径，如 `"certs/acme"`，非空、不含 NUL，最多 3800 字节。相对路径从服务工作目录解析。必须有末级目录名，不能填 `"."`、`".."`、文件系统根目录或以 `/..` 结尾的路径。 | 必填 |
| `certificate_slots` | 为当前和后续新增的证书预留共享内存槽位。 | 整数 `1` 至 `128`，至少等于证书表的数量。每张多域名证书只占一个槽位。 | `2` |
| `certificates` | 声明由 ACME 管理的证书。 | 表数组，每张证书写一个 `[[modules.acme.certificates]]`。至少 1 个，最多 `certificate_slots` 个，每张都要被 TLS 引用。 | 必填 |

把状态目录放在静态站点目录之外，确保 Worker 账号可读写。目录本身不能是符号链接。Linux 使用 `0700` 权限，Windows 应限制目录访问权限。更改 `state_dir` 或 `certificate_slots` 需重启 Master。在已预留的容量内调整证书、域名和对应的 TLS 引用可通过 `reload` 生效。

## 证书名称与域名验证

### `modules.acme.certificates` · 每张证书的标识与域名

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `name` | 为证书命名，供 TLS 配置引用。 | 1 至 64 个 ASCII 字母、数字、下划线或连字符。区分大小写，所有证书名称必须唯一。 | 必填 |
| `domains` | 列出同一张证书要覆盖的所有 DNS 名。 | 1 至 100 个精确域名，每个最多 253 字节。国际化域名填 ASCII A-label。不允许通配符、IP、端口或尾点。忽略大小写后，域名在所有证书中不得重复。 | 必填 |

示例把 `example.org` 和 `www.example.org` 放在名为 `site` 的同一张证书中。替换示例域名时同步检查以下两处。

1. **TLS 引用**。将 `certificate` 和 `private_key` 都设为 `"provider://acme/site"`。若修改 `name`，同时替换两个引用的末段。引用此证书的 `server_names` 中每个名称都必须列在 `domains` 里。
2. **HTTP-01 验证**。每个域名都要通过 `allowed_hosts` 和明文 HTTP/1 监听的站点检查。确保 CA 从公网 TCP 80 能访问 `/.well-known/acme-challenge/<token>`。使用端口转发时保留原始 Host 和路径。使用 `builds/acme.toml` 装配时，程序会自动处理验证请求，无需另写路由。

`aeg-maia check -c examples/acme.toml` 只做本地检查，不联系 CA，也无法确认公网可达性。首次签发完成前，使用该证书的 TLS 握手会失败。签发成功后，新连接自动使用新证书。详见[证书生效、续期与恢复](/docs/tls/renewal/)。
