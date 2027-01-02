# Maia HTTP 模块

[`maia-module-http`](Cargo.toml) 在同一个服务实例中支持 HTTP/1.0、HTTP/1.1、HTTP/2 和 HTTP/3。它按监听和请求主机选择站点，再把各协议的请求交给该站点的路由和处理器，可以直接返回内容、提供静态文件、连接 FastCGI 应用、反向代理或建立 WebSocket 会话。[Core](../../README.md#core-架构) 负责进程、监听和通用传输，HTTP 模块负责协议、站点与请求策略。

[快速开始](#快速开始) · [模块架构](#模块架构) · [请求处理流程](#请求处理流程) · [换代与排空](#换代与排空) · [验证与排查](#验证与排查) · [文档目录](../../docs/README.md)

| 配置任务 | 参考 |
| --- | --- |
| 选择传输和站点 | [按监听配置协议和 TLS](#按监听配置协议和-tls) · [按监听配置独立路由](#按监听配置独立路由) · [多协议与 ALPN](#多协议共存与-alpn) · [HTTP/1](#http1-传输与限制) · [HTTP/2](#启用-http2) · [HTTP/3](#启用-http3) · [双站点](#虚拟主机与独立站点) · [证书与 SNI](../../docs/tls.md) |
| 处理请求 | [路由规则](#路由与运行限制) · [客户端响应头](#客户端响应头) · [阶段扩展](../../docs/http-phase-engine.md) · [Handler 与流式传输](#自定义-handler-和流式传输) · [响应压缩](#动态压缩与预压缩文件) · [响应缓存](#路由响应缓存) · [静态文件](#静态文件服务) |
| 连接上游 | [FastCGI 与 PHP-FPM](#fastcgi-与-php-fpm) · [反向代理](#反向代理) · [路由级代理配置](#路由级代理配置) · [全双工与 trailers](#请求与响应转发) · [gRPC](#grpc-反向代理) · [命名组](#命名上游组) · [负载均衡和健康检查](#负载均衡和健康检查) · [上游 TLS](#上游-tls) · [连接池](#上游连接池) |
| 建立双向会话 | [WebSocket 服务端](#websocket-服务端) · [WebSocket 反向代理](#websocket-反向代理) |
| 部署与观测 | [资源限额与超时](#http-资源限额与超时) · [容量规划](#http-容量规划) · [可信代理和 NAT](#可信入口代理与共享-nat-出口) · [访问日志](#访问日志与请求-id) |

## 快速开始

以下 Linux 命令使用 [HTTP-only 计划](../../builds/http-only.toml)，从**仓库根目录**执行。Windows 可用[默认装配与 PowerShell 命令](../../README.md#windows-快速开始)。[主配置](../../examples/maia.toml)在 `127.0.0.1:8080` 提供明文 HTTP/1，无需证书或上游。

若已启动根 README 的默认示例，直接执行下面的 `curl` 请求即可。此时停止、重载和切换配置都使用原来的 `default` 程序，跳过 `http-only` 的构建和启动。

```sh
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/http-only.toml --output-dir target/assembled/http-only --release
maia=./target/assembled/http-only/target/release/aeg-maia
"$maia" check -c examples/maia.toml
"$maia" run -c examples/maia.toml
```

`check` 成功打印 `ok`，`run` 在前台运行。另开终端验证精确、前缀和正则路由。

```sh
curl -I http://127.0.0.1:8080/              # 200，手册首页，Content-Type 为 text/html
curl -i http://127.0.0.1:8080/health        # 200，正文 ok，带 X-Request-Id
curl -i http://127.0.0.1:8080/users/42      # 200，正文 matched users
curl -i http://127.0.0.1:8080/items/42      # 200，正文 matched a numeric item
curl -i -X POST http://127.0.0.1:8080/health # 405，带 Allow
```

使用本页装配时，执行 `./target/assembled/http-only/target/release/aeg-maia -s stop` 停止服务。使用默认装配时，按[根文档](../../README.md#构建与运行)停止服务。

推荐在主配置中集中声明监听，按监听拆分路由。修改子文件后，仍用 `-c examples/maia.toml` 检查整套配置。服务运行中可以用 [`-s reload-if-changed`](../../README.md#按配置变化重载) 加载修改。

| 文件 | 配置内容 |
| --- | --- |
| [maia.toml](../../examples/maia.toml) | 进程、定时器、日志和 HTTP 模块选项。每个 `[[modules.http.listeners]]` 指定地址、协议、TLS 和要导入的文件。 |
| [listeners/http.toml](../../examples/listeners/http.toml) | 8080 监听的七条 `[[routes]]`。精确路径 `/` 为手册首页，`/docs/` 前缀提供章节和静态资源，`/health` 返回 `ok`。 |
| [listeners/https.toml](../../examples/listeners/https.toml) | 启用 `OPTIONAL TLS` 后，8443 监听使用 `[[sites]]` 和 `[[sites.routes]]` 为 `localhost` 提供 `/health` 和 `/admin`。 |

手册使用[静态文件服务](#静态文件服务)，`static_root = "html"` 相对于启动工作目录解析。浏览器打开 [手册首页](http://127.0.0.1:8080/) 或 [HTTP 章节](http://127.0.0.1:8080/docs/http/)。目录链接保留末尾的斜杠，裸路径 `/docs` 不匹配。部署自己的站点时，替换首页路由并移除 `/docs/` 路由即可。模块不会向自定义监听或空路由表自动注入手册。

下文的独立示例常用 `[[modules.http.routes]]` 声明模块顶层路由。将这些路由添加到 8080 时，在 `listeners/http.toml` 中写 `[[routes]]`。添加到 8443 的 `localhost` 站点时，在该站点下写 `[[sites.routes]]`。更多用法见[配置示例](../../docs/config-examples.md)。

### 最小配置

[模块清单](module.toml)指定的[注册入口](src/lib.rs)加入一个 `http` 实例，[默认配置](src/config.rs)没有监听。将下面的内容保存为 `target/http-min.toml`，把 `check` 和 `run` 的 `-c` 参数改成这个路径。它只提供 `/health` 和 `/json` 两条路由。只需在 HTTP 模块中声明监听。即使同时编入 Echo，两个 Echo 实例默认也不会开启端口。

```toml
[modules.http]
listen = [{ address = "127.0.0.1:8080" }]
allowed_hosts = ["localhost", "127.0.0.1", "api.example.com"]

[[modules.http.routes]]
path = "/health"
method = "GET"
status = 200
body = "ok\n"
headers = { "Content-Type" = "text/plain; charset=utf-8" }

[[modules.http.routes]]
path = "/json"
body = '{"ok":true}'
headers = { "Content-Type" = "application/json" }
```

## 模块架构

[`HttpModule`](src/lib.rs) 通过 `listeners` 和 `udp_listeners` 向 master 申报地址。每个 worker 的 `start` 从 `Init` 快照编译路由和阶段表，创建调度器与 `ExchangeContext`。图中两条入口共用请求处理逻辑，HTTP/3 的传输层由 Core 的 QUIC 服务端驱动。

```mermaid
flowchart TB
    subgraph Core["Core · worker 网络层"]
        TCP["TCP Connection<br/>明文或 TLS"]
        UDP["UDP 多 worker 分流<br/>QUIC v1 · TLS 1.3"]
    end
    TCP --> Select["on_connection<br/>Scheduler · 协议选择"]
    UDP --> Quic["tick<br/>驱动 QUIC 服务端"]
    Select --> V1["HTTP/1<br/>请求行与消息体"]
    Select --> V2["HTTP/2<br/>帧 · HPACK · 流"]
    Quic --> V3["HTTP/3<br/>帧 · QPACK · 流"]
    V1 --> Ctx["HttpContext · 请求准入"]
    V2 --> Ctx
    V3 --> Ctx
    Ctx --> Match["Listener · VirtualHostMatcher<br/>按主机名选择虚拟主机"]
    Match --> Policy["VirtualHost · Router<br/>按路径和方法选路"]
    Policy --> Local["内联 · 静态文件<br/>自定义 Handler"]
    Policy --> Proxy["反向代理<br/>上游连接池"]
    Policy --> WS["WebSocket<br/>回显或代理"]
    Proxy --> Origin["上游服务"]
    WS -->|"代理模式"| Origin
    classDef runtime fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
    classDef service fill:#dcfce7,stroke:#15803d,color:#14532d
    class TCP,UDP runtime
    class Ctx,Match,Policy service
```

| 要跟踪的代码 | 入口与边界 |
| --- | --- |
| TCP 连接如何选版本 | [协商](src/negotiation.rs)和[调度器](src/scheduler.rs)处理混合监听。明文识别 HTTP/2 前言，TLS 使用 ALPN。随后进入 [HTTP/1 连接](src/v1/connection.rs)或 [HTTP/2 会话](src/v2/session.rs)。 |
| QUIC 数据报如何变成请求 | [Core QUIC](../../src/net/quic/mod.rs) 负责传输和重传。[HTTP/3](src/v3/mod.rs) 实现应用层回调，每个请求使用一条[双向流](src/v3/stream.rs)。 |
| 三个协议在哪里共用逻辑 | [请求准入](src/admission.rs)关联对端与客户端 IP。[阶段引擎](src/phase.rs)和[路由表](src/router.rs)选择处理逻辑。[Handler、Reply 和 Exchange](src/types.rs) 定义接口，[ExchangePoll::advance](src/exchange.rs) 处理异步任务的轮询结果。 |
| 响应如何返回 | [共享响应规则](src/response.rs)约束状态、头部和正文。连接或流负责各自的编码、流控与写出。[访问记录](src/access.rs)交给 Core 日志系统。 |

## 请求处理流程

下图以启用 `phase_modules` 的普通 HTTP 请求为例。默认列表为空，直接走已有的无正文选路或上传准备路径。协议校验、请求 ID、客户端准入与站点策略始终生效，协议层可能在进入阶段引擎前就拒绝请求。

```mermaid
flowchart TB
    Head["解析请求头 · 请求准入<br/>校验 Host、站点和路径"] --> Read["PostRead → ServerRewrite"]
    Read --> Route["选路径组与方法 → Routing"]
    Route --> Rewrite["Rewrite"]
    Rewrite -->|"改写后重选"| Route
    Rewrite -->|"路径确定"| Gate["PreAccess"]
    Gate --> Access["Access"]
    Access --> Pause["挂起 · 保存执行位置"]
    Pause -->|"唤醒后轮询"| Access
    Access -->|"放行"| Content["PreContent → Content"]
    Access -->|"拒绝"| Status["决定响应状态"]
    Content -->|"已认领"| Early["有上传时仍须校验正文"]
    Early --> Status
    Content -->|"未认领"| Handler["执行选定的处理器<br/>或路由回退响应"]
    Handler --> Status
    Status -.-> Log["Log · 观察最终决定"]
    Status --> Send["原连接或流编码并发送"]
    classDef service fill:#dcfce7,stroke:#15803d,color:#14532d
    class Route,Access,Status service
```

- **站点与路由**先检查 `allowed_hosts` 和站点，再按规范化路径找精确匹配、最长前缀或首个匹配的正则组，最后在组内选方法。HEAD 可复用 GET，`OPTIONS *` 单独返回 204。默认路由未命中路径时返回 404，方法不符时返回 405 和 `Allow`。处理器返回 404 时不会再尝试其他路由。
- **改写与挂起**只允许 `ServerRewrite` 和 `Rewrite` 改写站内路径，两者合计最多 8 次。`Rewrite` 改写后回到选路，保留原查询串。只有 `Access` 可以挂起。唤醒后重新轮询任务，可能继续等待、拒绝或从下一项恢复。放行前不会查缓存、启动内容处理或发送 `100 Continue`。
- **内容和日志**由 `PreContent` 或 `Content` 提前认领的响应会跳过路由处理器。`Log` 对已创建的观察记录至多通知一次，提交前取消时状态为 `None`。它独立于 `access_log` 开关，也不表示客户端已收完正文。

### 跟踪一次路径改写

把这两项加入上面最小配置的 `[modules.http]` 内，放在第一条 `[[modules.http.routes]]` 之前。保存后先 `check`，再启动或[重载](../../README.md#按配置变化重载)。

```toml
phase_modules = [
  { name = "rewrite", options = { from = "/ready", to = "/health" } },
  { name = "deny", options = { path = "/private" } },
]
```

| 请求 | 处理过程 | 预期 |
| --- | --- | --- |
| `GET /ready?from=probe` | `Rewrite` 将目标改为 `/health?from=probe`，重新匹配 `GET /health` | 200，正文 `ok` |
| `POST /ready` | 改写保留方法，`/health` 路径组不支持 POST | 405，带 `Allow` |
| `GET /private` | `Access` 拒绝，路由的 404 回退没有执行 | 403 |
| `GET /missing` | 未改写，路径组未命中且没有扩展认领响应 | 404 |

处理器从 `ctx.uri` 读取当前目标，用 `ctx.original_uri()` 取得最初的 URI。最小配置的默认日志模板没有路径。在 `[logging]` 的 `format` 模板中加入 `{path}`，即可看到改写后的 `/health`，不含查询串。

内置扩展还包括 `server_rewrite` 和 `delay`。新实现通过 `HttpModule::with_submodule` 注册。`phase_modules` 可以随重载调整已编入的实例和顺序，新 Rust 实现需要重新构建。详见[九阶段执行引擎](../../docs/http-phase-engine.md#阶段与结果)。

## 换代与排空

一次 [Core 换代](../../README.md#重载时序)会建立新 worker。每个请求继续使用所属连接或流的阶段表，已挂起的请求也在原位置恢复。`quiesce` 停止接纳新业务，旧 worker 在 `tick` 中继续处理在途工作。

| 作用域 | 保存的状态 | 换代时的行为 |
| --- | --- | --- |
| 共用映射的所有代 | [准入表](src/admission.rs)、[上游共享状态](src/reverse_proxy/balance/shared.rs)和[缓存失效计数器](src/cache/shared.rs) | 连接、IP、流记录和缓冲额度合并计费。配置匹配的上游组可延续调度和健康状态。 |
| 同一映射和兼容的路由配置 | [共享响应、请求合并和可选的磁盘缓存](#路由响应缓存) | 换代后可读尚未过期和淘汰的响应。启用合并时，跨 worker 的同键 GET 可以等待同一次回源。 |
| 每个 worker | 路由、阶段表、[本地 LRU](src/cache.rs)、后台刷新、DNS、TLS 会话、上游 socket 和代理并发额度 | 新 worker 独立初始化。缓存命中率、空闲连接数和局部并发上限按 worker 计算。 |
| 单条连接或请求流 | 协议状态、`HttpContext`、上传、异步任务与响应 | 留在旧 worker 继续处理。排空期限、客户端取消或故障仍可中断请求。 |

**同址 HTTP/3 换代**需要区分 UDP 接收权和 QUIC 连接归属。接收权交给新 worker 后，旧连接仍要接收客户端的后续数据和确认。

```mermaid
sequenceDiagram
    participant C as 客户端
    participant N as 新 worker
    participant O as 旧 worker
    Note over N,O: 同一 UDP 地址已交给新 worker
    C->>N: 旧连接的短头 1-RTT 包
    N->>O: 根据服务端 CID 直接转交
    O->>O: 原连接处理已接纳的流
    O-->>C: 通过保留的 UDP 句柄直接发送响应
    C->>N: 旧连接的 ACK
    N->>O: 转交确认，旧连接继续排空
    C->>N: 新连接上的新请求
    N-->>C: 用新代配置响应
```

同一 master 下的重载经 peer 通道转交。[二进制热升级](../../README.md#二进制热升级)通过专用通道把数据报交回原 worker，Linux 使用 Unix 套接字，Windows 使用本机消息管道。新旧 master 的 worker 共用准入表和上游池。

`GOAWAY` 后的新请求须使用新连接。以上过程不转移连接、密钥或阶段任务。转交实现见 [QUIC relay](../../src/net/quic/relay.rs)，适用范围与退出条件见 [HTTP/3 旧流如何完成](../../docs/http-phase-engine.md#http3-旧流如何完成)。

## 协议与站点

### 按监听配置协议和 TLS

[主配置](../../examples/maia.toml)为每个地址声明一个 `[[modules.http.listeners]]`，便于[按监听导入独立路由](#按监听配置独立路由)。原有的 `listen` 数组和模块顶层路由仍然可用。例如，下面的配置用 80 提供明文 HTTP/1，用 443 提供支持 HTTP/1.1、HTTP/2 和 HTTP/3 的 HTTPS。两个监听都省略了自己的 `routes` 和 `sites`，因此共用顶层的 `/health` 路由。

```toml
[modules.http]
listen = [
    { address = "0.0.0.0:80" },
    { address = "0.0.0.0:443", versions = ["v1", "v2", "v3"], tls = true }
]

[modules.http.tls]
certificate = "certs/localhost.pem"
private_key = "certs/localhost-key.pem"

[[modules.http.routes]]
path = "/health"
body = "ok\n"
```

| 内联表字段 | 默认值 | 说明 |
| --- | --- | --- |
| `address` | 必填 | 数字 IPv4 或方括号包裹的 IPv6 加非零端口，例如 `"127.0.0.1:8080"` 或 `"[::1]:8443"`。 |
| `versions` | `["v1"]` | 可多选，数组不能为空或包含重复项。`v1` 接受 HTTP/1.0 和 HTTP/1.1，`v2` 启用 HTTP/2，`v3` 启用 HTTP/3。 |
| `routes` | 省略 | [监听的默认路由](#按监听配置独立路由)，每个元素为一个路由表。 |
| `sites` | 省略 | 该监听的虚拟主机列表，每个元素包含 `server_names` 和自己的 `routes`。 |
| `proxy_protocol` | `false` | 本监听或任一站点开启时，整个 TCP 监听在 TLS 或 HTTP 前接收 [PROXY v1 或 v2](#proxy-protocol)。 |
| `tls` | `false` | 设为 `true` 时使用 `[modules.http.tls]` 的证书和策略。启用 `v3` 必须设为 `true`。 |

**内联表省略 `tls` 时始终使用明文。** 端口号和模块证书都不会自动开启 HTTPS，也不会触发重定向。同一地址的 TCP 和 UDP 监听各只能声明一次。只需要 HTTP/1.1 和 HTTP/2 的 HTTPS 时，将 443 的 `versions` 改为 `["v1", "v2"]`，此时只绑定 TCP。

要试用这份兼容配置，先按[证书说明](../../docs/tls.md#装配与运行)生成本地证书。将上面的 TOML 单独保存为 `target/shared.toml`，把[快速开始](#快速开始)中 `check` 和 `run` 的 `-c` 参数改为该路径。`0.0.0.0` 监听所有 IPv4 接口，仅本机测试时可改为 `127.0.0.1`。若进程无权绑定低端口，可改用 8080 和 8443，并相应调整请求端口。

```sh
curl -i http://127.0.0.1/health
curl -i --http2 --cacert certs/localhost.pem https://localhost/health
curl -i --http3-only --resolve localhost:443:127.0.0.1 --cacert certs/localhost.pem https://localhost/health
```

若某条路由要求[客户端证书](../../docs/inbound-tls.md)，请只在要求客户端认证的监听下配置它。重载时新连接按新配置处理，旧代连接按原配置排空。

**兼容旧配置和独立证书**

- 原有字符串地址仍使用模块的 `version` 或 `versions` 和 `[modules.http.tls]`。字符串和内联表可在同一个 `listen` 数组中混用。将字符串改写为内联表时，需显式写出所需的 `versions` 和 `tls = true` 才能保留原有 HTTPS 行为。
- 需要独立证书或客户端认证策略时，可追加 `[[modules.http.listeners]]`。这些监听排在 `listen` 之后，省略协议或 TLS 时继承模块默认值。`version` 和 `versions` 互斥。`tls = false` 强制明文，`tls = true` 要求模块证书。也可以在对应监听下写完整的 `[modules.http.listeners.tls]`，字段与模块 TLS 相同，须一并指定所需的客户端认证、SNI 和会话策略。

### 按监听配置独立路由

**推荐分文件配置**。在入口文件集中声明监听地址、协议和 TLS，每个监听用 `include` 导入自己的路由和站点文件。每个 `Listener` 持有自己的 `VirtualHostMatcher`，根据 Host 或 `:authority` 选择虚拟主机。每个 `VirtualHost` 持有独立的 `Router`，按路径和方法选择处理器。连接额度、缓冲预算、HTTP 超时和日志策略仍由模块统一配置。

[主配置](../../examples/maia.toml)默认只启用 8080。按 [TLS 说明](../../docs/tls.md#装配与运行)生成本地证书，取消 `BEGIN OPTIONAL TLS` 与 `END OPTIONAL TLS` 之间配置项的注释，就会额外启用 8443。下面是启用后的两张监听表。

```toml
[[modules.http.listeners]]
address = "127.0.0.1:8080"
versions = ["v1"]
tls = false
include = "listeners/http.toml"

[[modules.http.listeners]]
address = "127.0.0.1:8443"
versions = ["v1", "v2", "v3"]
tls = true
include = "listeners/https.toml"
```

[Core 的 `include`](../../README.md#用-include-拆分配置) 相对**当前文件所在目录**解析，证书和私钥路径仍相对启动工作目录解析。

- [listeners/http.toml](../../examples/listeners/http.toml) 用 `[[routes]]` 直接声明 8080 的路由。
- [listeners/https.toml](../../examples/listeners/https.toml) 用 `[[sites]]` 声明 `server_names = ["localhost"]`，再用 `[[sites.routes]]` 定义该站点的路由。8443 的 HTTP/1、HTTP/2 和 HTTP/3 都使用这个站点。

按[快速开始](#快速开始)检查并启动主配置。若服务已经运行，检查通过后执行 `"$maia" -s reload-if-changed`。在另一终端验证两个入口。即使在 Host 中写入 8443，连到 8080 的请求仍然无法访问 `/admin`。

```sh
curl -i http://localhost:8080/health                                 # 200 ok
curl -i -H 'Host: localhost:8443' http://127.0.0.1:8080/admin         # 404
curl -i --cacert certs/localhost.pem https://localhost:8443/health    # 200 admin
curl -i --cacert certs/localhost.pem https://localhost:8443/admin     # 200 TLS only
```

**继承和匹配规则**

| 监听下的声明 | 生效的路由和站点 |
| --- | --- |
| 同时省略 `routes` 和 `sites`，或使用字符串地址 | 继承模块顶层的 `routes` 和 `sites`。 |
| 声明 `routes` 或 `sites` 中的任一个 | 只使用监听自己的路由和站点。直属 `routes` 处理未匹配站点的请求。若有站点但没有默认站点或默认路由，未知主机返回 421。 |
| 显式设置 `routes = []` 或 `sites = []` | 同样停止继承。若该监听既无路由也无站点，请求返回 404。 |

没有监听继承时，顶层 `routes` 和 `sites` 仍参与配置校验及总数限制。运行时会在调用 worker 工厂前移除这些未发布的路由和站点，避免为它们创建处理器或启动探测。各监听仍可引用模块级 `upstreams`。

用 Rust 直接构造 `HttpListenerConfig` 时，新增的 `routes` 和 `sites` 字段均为 `Option`。原来逐项填写的结构体字面量可补上两个 `None`，或用 `..Default::default()` 保留继承行为。

全局 `allowed_hosts` 先于站点匹配生效。命中站点后，缺少路径返回 404，不再尝试默认路由。名称与默认站点的冲突在各监听内检查，详见[站点如何匹配](#虚拟主机与独立站点)。Host 或 `:authority` 中的端口只参与本监听内的名称匹配。路径改写、多路复用和 QUIC 连接迁移均保留原监听。

也可将路由直接写入 `[[modules.http.listeners.routes]]`，站点和站点路由分别写入 `[[modules.http.listeners.sites]]` 和 `[[modules.http.listeners.sites.routes]]`。路由较少时，可在 `listen` 内联表直接写 `routes` 或 `sites`。

```toml
[modules.http]
listen = [
    { address = "127.0.0.1:8080", routes = [{ path = "/health", body = "public\n" }] },
    { address = "127.0.0.1:8081", sites = [{ server_names = ["localhost"], routes = [{ path = "/health", body = "local\n" }] }] }
]
```

### 多协议共存与 ALPN

在同一个地址上启用多种协议时，把协议写入该地址的 `versions` 数组。例如，下面的 8443 端口同时监听 TCP 和 UDP。

```toml
[modules.http]
listen = [{ address = "127.0.0.1:8443", versions = ["v1", "v2", "v3"], tls = true }]

[modules.http.tls]
certificate = "certs/localhost.pem"
private_key = "certs/localhost-key.pem"

[[modules.http.routes]]
path = "/health"
body = "ok\n"
headers = { "Alt-Svc" = 'h3=":8443"' }
```

| 传输 | 选择规则 |
| --- | --- |
| TCP，启用 TLS 和 v1、v2 | ALPN 优先选择 `h2`，其次是 `http/1.1`，与列表顺序无关。未发送 ALPN 的客户端使用 HTTP/1。客户端提供的协议都不匹配时握手失败。 |
| TCP，明文 v1、v2 | 根据连接起始字节识别完整 HTTP/2 前言，支持分片。前言不匹配时将已读字节交给 HTTP/1。连接选定协议后保持不变。 |
| UDP，启用 v3 | 在同一 IP 和端口号上单独监听 QUIC，要求 TLS 1.3 和 ALPN `h3`。只启用 v3 时只绑定 UDP。 |

Linux 上，协商和选定协议后的请求处理共用同一个连接槽位。若一次网络通知同时带来部分 HTTP/2 前言和对端写入结束信号，worker 会安排[下一轮读取](#http-资源限额与超时)，及时关闭连接并归还准入额度。

仅启用 v2 的 HTTPS 要求协商出 `h2`。在同一个监听中，TCP 与 QUIC 共用证书，各有独立的 Session 缓存。客户端可通过示例中的 `Alt-Svc` 获知 HTTP/3 的对外端口，服务端不会自动添加该字段。验证时可按[证书与运行说明](../../docs/tls.md#装配与运行)依次使用 `--http1.1`、`--http2` 和 `--http3-only`。

### 虚拟主机与独立站点

推荐像 [listeners/https.toml](../../examples/listeners/https.toml) 一样，在监听导入的文件中用 `[[sites]]` 声明站点。要试用其中的第二个站点，请为 `api.example.test` 准备证书，在[主配置](../../examples/maia.toml)中将该域名加入 `allowed_hosts`，启用 `OPTIONAL TLS` 和 `OPTIONAL SNI`，再取消站点配置的注释。

需要多个监听共享全部站点时，可以沿用模块顶层的 `[[modules.http.sites]]`。例如，下面两个明文地址共用两个站点，同一路径按 Host 返回不同内容。

```toml
[modules.http]
listen = ["127.0.0.1:8080", "127.0.0.1:8081"]
versions = ["v1", "v2"]
allowed_hosts = ["localhost", "api.example.test"]

[[modules.http.sites]]
server_names = ["localhost"]

[[modules.http.sites.routes]]
path = "/health"
body = "main\n"

[[modules.http.sites]]
server_names = ["api.example.test"]

[[modules.http.sites.routes]]
path = "/health"
body = "api\n"
```

把这份兼容配置单独保存为 `target/shared-sites.toml`。先停止占用相同端口或 PID 文件的实例，再把[快速开始](#快速开始)中 `check` 和 `run` 的 `-c` 参数改为该路径。在另一终端指定 Host 即可验证，无需修改 DNS。最后一条命令需要支持 HTTP/2 的 curl。

```sh
curl -i -H 'Host: localhost' http://127.0.0.1:8080/health                              # main
curl -i -H 'Host: api.example.test' http://127.0.0.1:8080/health                       # api
curl -i --http2-prior-knowledge -H 'Host: api.example.test' http://127.0.0.1:8081/health # api
```

**从旧配置迁移**　已移除 `site_files`，保留该字段会导致配置校验失败。每个原有站点可用一张 `[[modules.http.sites]]` 表和一行 `include` 导入。子文件从 `server_names` 开始写。若在 `[modules.http]` 中用 `include = "sites.d/*.toml"` 批量导入，每个匹配文件都要用 `[[sites]]` 声明站点。请将单独的路由文件放到其他目录，以免同时匹配。

**站点如何匹配**

1. 每个请求先通过全局 `allowed_hosts` 检查，未获允许返回 403。HTTP/1 使用有效 Host，HTTP/2 和 HTTP/3 使用已校验的 `:authority` 或 Host。
2. 每个 `[[sites]]` 在模块或监听中声明一组 `server_names`。优先匹配带显式端口的名称，再匹配不带端口的名称。域名忽略大小写和末尾的点，支持 IPv4 和带方括号的 IPv6。同一监听可见的重复名称会导致配置检查失败。
3. 可用 `server_names = ["*"]` 指定默认站点，也可用与 `sites` 同级的 `routes` 处理未匹配的主机。两种默认方式在同一监听上互斥。配置了站点且没有默认站点时，未知主机返回 421。命中站点后，找不到路径或方法只在该站点内返回 404 或 405。
4. 启用虚拟主机且客户端发送 SNI 时，SNI 和请求主机须在该请求端口上指向同一站点，允许同站别名。跨站请求返回 421。每个请求或流都会重新检查，上传在接收正文前检查。缺少 SNI 时沿用 `missing_sni` 策略。

**哪些设置属于站点**

- 独立监听的站点使用 `[[modules.http.listeners.sites.routes]]`、`[modules.http.listeners.sites.upstreams.api]` 和可选的 `[modules.http.listeners.sites.tls]`。模块顶层站点沿用 `modules.http.sites` 前缀。若在某个站点内导入子文件，子文件中直接写 `[[routes]]`、`[upstreams.api]` 和 `[tls]`。若只拆出一条路由，在该路由的 `[[routes]]` 下写 `include`，子文件直接写 `path`、`body` 等字段。
- 各站点分别编译路由、方法表和缓存。同名上游优先使用站点内的定义，未定义时可以引用全局组。站点内的独立上游按 `server_names` 中的首个名称区分跨代状态。独立配置路由的监听还按接入地址和传输区分，调整监听声明顺序不会切换状态。仅更改域名大小写、尾点、等价的 IPv6 写法或端口前导零时，保留原有的健康状态和调度进度。更换首个名称或增删显式端口会切换到另一组状态。协议与 TLS 由监听决定。
- 站点证书用 `certificate` 和 `private_key` 配置，只加入提供该站点的 TLS 监听的 SNI 映射。指定证书时至少要有一个这样的监听。该站点所有名称都必须是精确 DNS 名，不能含端口、尾点、IP 或通配符，也不能与该监听生效的 TLS 配置的 `server_names` 或 `sni` 重复。省略站点证书时沿用当前监听的 SNI 规则。使用 `unknown_sni = "reject"` 时，监听的 `server_names` 或 `sni` 须能匹配这些域名。SNI 支持单标签通配符，精确名称优先。同一监听上的所有站点共用[入站 mTLS 策略](../../docs/inbound-tls.md)。
- 每层 `include` 路径相对当前引用文件所在目录解析，证书、静态目录等资源路径仍相对启动工作目录。修改站点配置后检查入口文件，再执行 [`-s reload-if-changed`](../../README.md#按配置变化重载)。文件缺失或校验失败时原配置继续生效。若只替换了证书或私钥，请用 `-s reload` 强制重载。
- 最多 256 个站点，每站最多 256 个名称。每个 TLS 上下文的站点独立证书和 `tls.sni` 合计最多 128 项，另有一份默认证书。模块顶层、各监听和各站点合计最多 1024 条路由、1024 个上游组。整套配置还受 [Core 的文件与快照限制](../../README.md#用-include-拆分配置)。

### HTTP/1 传输与限制

- 支持HTTP/1.0、HTTP/1.1、Content-Length请求体、keep-alive、TCP分片到达的请求和流水请求。HTTP/1.1 还支持唯一的 `Transfer-Encoding: chunked` 请求编码：解析十六进制 chunk 大小、合法 chunk extensions 和安全 trailers；代理单独转发通过校验的 trailers，保留重复项，不合并到请求头。chunk 大小行、extensions、trailers 等编码元数据均有界；`max_body_bytes` 限制**解码后的请求体字节数**，不能用编码元数据或超多小块绕过资源限制。
- 拒绝重复 Host 或 Content-Length、TE 与 CL 并存、obs-fold、非法头部以及超限的头部或正文。HTTP/1.0 携带 Transfer-Encoding 返回 400，未知 Transfer-Encoding 返回 501。
- HTTP/1.1 的 `Expect: 100-continue` 忽略大小写。请求通过帧边界、客户端限额、Host、路径和业务预检后，如果还需要读取正文，先发送一次 `100 Continue`。正文已完整到达、无正文或 HTTP/1.0 请求跳过中间响应。未知期望返回 417。中间响应不增加请求计数，不单独写访问日志，也不重置上传期限。
- HTTP/1 请求行前允许完整 CRLF 空行，仍计入头部字节限制。HTTP(S) absolute-form 使用目标 URI 的主机和端口执行白名单检查、路由和日志记录，HTTP/1.1 仍要求一个合法的 Host 头。`Request.uri` 保留路径和查询，空路径补为 `/`。仅 `OPTIONS` 可使用 `*` 目标，内置路由器返回 204，并在方法集合不超过 8 KiB 时附上 `Allow`。
- 全局 HTTP 配置（`[modules.http]`，不是路由字段）：`keep_alive` 默认 `true`；设为 `false` 时响应后关闭连接。`keep_alive_timeout_ms` 是可省略的毫秒值，范围 `1..=86400000`，省略时回退到 `idle_timeout_ms`；**仅用于响应完整发送后、空闲等待下一请求的阶段**，不替代请求处理期间无 I/O 的 `idle_timeout_ms`。`keep_alive_max_requests` 默认 `0`（无限），最大 `1000000`；达到上限时 HTTP/1 在响应中发送 `Connection: close`，不再处理该连接剩余的 pipeline 请求。
- `chunked_response` 默认 `false`。设为 `true` 时 HTTP/1.1 普通响应以每块最多8KiB编码已有静态 body，使用 `Transfer-Encoding: chunked` 而不发送 Content-Length；HTTP/1.0 回退 Content-Length。HEAD 不发送任何数据块，也不发送零长度终止块；204/304 不使用 chunked，205 使用 `Content-Length: 0`；错误响应仍可使用 Content-Length。HTTP/2 和 HTTP/3 使用 DATA 帧。启用 HTTP/3 且未启用 HTTP/1 时要求该选项为 `false`。两者均禁用 `Transfer-Encoding` 和 `Connection`。

### 启用 HTTP/2

将[最小配置](#最小配置)中的 `[modules.http]` 改为以下配置，保留普通 HTTP 路由。帧解析、HPACK 编解码和流控由 HTTP 模块自行实现。HTTP/2 支持 [WebSocket 扩展 CONNECT](#websocket-服务端)，暂不支持 `Upgrade: h2c`、通用 CONNECT 隧道和服务端推送。

```toml
[modules.http]
listen = [{ address = "127.0.0.1:8080", versions = ["v2"] }]
allowed_hosts = ["localhost", "127.0.0.1"]
max_concurrent_streams = 128
```

使用 `curl -V` 确认功能列表包含 `HTTP2`。按下表选择一种接入方式，重新检查并运行配置，在另一终端请求 `/health`，应看到 `HTTP/2 200` 和正文 `ok`。

| 接入方式 | 配置 | 验证命令 |
| --- | --- | --- |
| 明文 prior knowledge | 保留默认的 `tls = false`，客户端直接发送 HTTP/2 连接前言和 SETTINGS | `curl -i --http2-prior-knowledge http://localhost:8080/health` |
| HTTPS | 按[证书示例](../../docs/tls.md#装配与运行)配置证书，将监听地址改为 `127.0.0.1:8443` 并设置 `tls = true`，ALPN 必须协商出 `h2` | `curl -i --http2 --cacert certs/localhost.pem https://localhost:8443/health` |

- 每条连接的 HPACK 请求解码表和响应编码表相互独立，容量各为 4096 字节。响应表按对端的 `SETTINGS_HEADER_TABLE_SIZE` 缩小，设为 0 时清空并停用，调高后可恢复，最多 4096 字节。响应只索引日期、内容类型、长度、缓存策略等可复用字段。`Cookie`、`Set-Cookie`、`Authorization` 和 `Proxy-Authorization` 标记为禁止索引，`X-Request-Id` 不入表。
- 每条 TCP 连接最多同时处理 `max_concurrent_streams` 个流，默认 128，取值 1 到 1024。超过并发上限或[跨代共享准入表](#http-容量规划)的流记录耗尽时，用 `REFUSED_STREAM` 拒绝新流。`keep_alive = false` 只接收一个请求，达到 `keep_alive_max_requests` 或进入排空时发送 `GOAWAY`，已接收的流继续处理。
- `max_header_bytes` 按解压后的字段名和值的字节数加每字段 32 字节累计，包含伪头。HTTP/2 明文配置下限为 166 字节，使用 TLS 时为 167 字节。普通字段最多 64 个，拆分的 Cookie 分别计数，从 `:authority` 补出的 Host 也占一个名额。`:scheme` 须与明文或 TLS 一致。缺少 `:authority` 时使用 `host`，两者并存时主机和有效端口须一致。处理器通过 `Request.version` 读取 `Version::Http2`，通过 `Request.host()` 读取选定的主机和端口。
- 请求字段名须使用小写，伪头必须先于普通字段。响应字段名自动转为小写。`check` 拒绝路由配置中的 `HTTP2-Settings` 以及首尾含空格或制表符的响应字段值。
- 请求和响应使用 DATA 传输正文，以 `END_STREAM` 标记结束。`max_body_bytes` 限制正文总字节数，流控同时约束连接和单个流。支持 `Expect: 100-continue`，尾部字段单独校验，不合并到请求头。流级协议错误通过 `RST_STREAM` 处理，连接级协议错误可触发 `GOAWAY`。仅重置且未生成最终响应的流不写访问日志。

HTTP/2 的接收窗口按连接和流分别计量。握手时，从这条连接的可用缓冲额度中扣除最低配置预算，再取余量的一半作为连接窗口目标，最多 512 KiB。目标达到 128 KiB 时，单流窗口取目标的一半，最多 128 KiB。否则两者都沿用 65,535 字节。服务器先发送流窗口设置，再用 `WINDOW_UPDATE` 增加连接额度。窗口包含 DATA 填充，不预分配内存。实际排队的数据仍受共享预算限制。单流用尽自己的窗口后，其他流仍可使用剩余的连接额度。详见 [HTTP/1 与 HTTP/2 性能实测](../../docs/http-measurements.md)中的[流控与选路](../../docs/http-measurements.md#http-optimization)、[内存复制与文件传输](../../docs/http-measurements.md#http-copy-sendfile)。

#### HTTP/2 入站速率限制

以下字段配置在 `[modules.http]`，取值为 1 到 4294967295 的整数，不能用 0 关闭。每条连接独立计数，初始可用一秒额度，后续按时间连续恢复，最多积累一秒额度。同一帧可消耗多项额度。任一项超限时，服务端发送带 `ENHANCE_YOUR_CALM` 的 `GOAWAY` 并关闭连接。

| 字段 | 默认值 | 计量方式 |
| --- | ---: | --- |
| `max_frames_per_sec` | 262144 | 每个入站帧计 1 次，包含 DATA 和未知类型 |
| `max_control_frames_per_sec` | 16384 | PING、PRIORITY、GOAWAY、CONTINUATION、未知类型、无正文的 DATA 和增量小于 4096 的 WINDOW_UPDATE 各计 1 次。SETTINGS 每项计 1 次，每帧至少计 1 次 |
| `max_streams_per_sec` | 16384 | 每个 HEADERS 计 1 次，包括被拒绝的流和尾部字段块 |
| `max_resets_per_sec` | 1024 | 每个客户端发来的 RST_STREAM 计 1 次 |
| `max_hpack_bytes_per_sec` | 16777216 | HEADERS 和 CONTINUATION 中的压缩头部块字节数，扣除填充和优先级信息 |

### 启用 HTTP/3

1. 按[证书与运行说明](../../docs/tls.md#装配与运行)准备证书和私钥，在[主配置](../../examples/maia.toml)中取消 `BEGIN OPTIONAL TLS` 与 `END OPTIONAL TLS` 之间配置项的注释。8080 继续提供明文 HTTP，8443 通过 TCP 提供 HTTP/1 和 HTTP/2，通过 UDP 提供 HTTP/3。
2. 若 8443 只需 HTTP/3，把该监听的 `versions` 改为 `["v3"]`，保留 `tls = true` 和 `include = "listeners/https.toml"`。远程部署时须放行对应的 UDP 端口。
3. 使用[快速开始](#快速开始)中的 `check` 和 `run` 命令启动。在另一终端用支持 HTTP/3 的 curl 验证。`--http3-only` 禁止回退到 TCP，成功时可见 `HTTP/3 200` 和正文 `admin`。

```sh
curl -i --http3-only --resolve localhost:8443:127.0.0.1 --cacert certs/localhost.pem https://localhost:8443/health
```

同一 HTTP/3 监听地址可由多个 worker 分担连接。配置 `process.workers` 后自动启用。新连接按网络路径分配。已建立的连接按服务端连接 ID（CID）分流，客户端更换地址后各个请求流仍由原 worker 处理。Linux 首次绑定时至少为每个 worker 建立一个独立 UDP 接收队列。只有一个 QUIC 地址且资源允许时，默认按可用 CPU 数预留至多 4 个队列。

预计从 1 热扩到 4 个 worker 时，可在首次启动前于 `[modules.http]` 设置 `http3_receive_queues = 4`，确保每个地址至少有 4 个队列。Linux 支持 1–256，设为 1 可关闭自动预留。重载和二进制热升级都保留已有队列数。新下限超过已绑定数量时，两种操作都会失败，需要完整重启 master。Windows 上各 worker 共享每个地址的一个接收队列，正常运行时由一个 worker 顺序读取，再转交给连接所属的 worker。Windows 请省略此项。资源边界和共享接收方式见[HTTP/3 多 worker 分流](../../docs/quic-workers.md)。

核心的 [`aeg_maia::net::quic::Server`](../../src/net/quic/mod.rs) 实现 QUIC v1，负责 UDP 收发、连接建立、丢包恢复和[流调度](../../src/net/quic/flows.rs)。服务端握手和密码运算复用现有 rustls 与 ring。HTTP/3 上游使用[独立的 QUIC 客户端](../../src/net/quic/client.rs)，由核心的 `quic-client` 特性引入 `quinn-proto`。

[HTTP/3 模块](src/v3/mod.rs) 调用 `Server` 并实现 `Application` 接口，负责 ALPN `h3` 配置、请求配额、路由、[HTTP/3 帧与控制流](src/v3/frame.rs)和 [QPACK](src/v3/qpack.rs)。每个请求独占一条双向流，`Request.version` 为 `Version::Http3`。HTTP/3 沿用现有路由、静态文件、流式处理器、反向代理、请求 ID 和访问日志。路由可分别指定[普通 HTTP 上游协议](#上游-http-版本)和 [WebSocket 上游协议](#websocket-反向代理)。

- QPACK 支持静态表、动态表、字面量和 Huffman 解码。每条连接通过 SETTINGS 声明请求动态表容量上限 4096 字节。`[modules.http]` 下的 `http3_qpack_blocked_streams` 默认为 0，客户端只能引用已确认的动态表项。这样可避免插入指令迟迟未到时后续请求一直等待，代价是确认前可能多发送一些字面量。设为 1–16 可允许相应数量的流在原有超时内等待插入，16 为旧行为。响应压缩仍遵循客户端的设置。详见[QPACK 与连接复用复测](../../docs/http3-performance.md#http-followup)。
- 响应动态表容量由对端 SETTINGS 决定，上限为 4096 字节，索引字段策略与 HTTP/2 相同。未收到非零容量时只使用静态表和字面量。若对端不允许阻塞，只引用已确认的表项。每条连接最多跟踪 128 个待确认的响应字段块。达到上限或内存、流控额度不足时，可回退到静态表和字面量。响应依赖的编码器指令先于响应头排队，同一轮处理请求产生的解码确认和取消指令合并发送。
- 要求 `:scheme` 为 `https`，`:authority` 和 `Host` 至少提供一个，同时提供时必须相同。请求头和尾部分别受 `max_header_bytes` 限制，按解压后的字段名与值加每项 32 字节计算，包含伪头。配置下限为 167 字节，默认值为 16384 字节。
- 地址未验证的 QUIC 握手最多占用 `ceil(max_connections / 2)` 个名额。此上限跨 worker 和代共享，连接总数及直连 IP 限制仍生效。收到并验证 Handshake 包后归还握手名额，连接名额保留至关闭。握手子配额满时丢弃新连接的 Initial，客户端需稍后重试。
- 传输空闲计时器在成功接收数据包后以及此后第一次成功发出需要确认的数据包时重置。结合对端的非零上限后，空闲期限至少为当前基础探测超时（PTO）的三倍。握手、请求、写入和排空期限分别生效。长连接在握手确认、当前密钥阶段的发送已获确认后，可在接近加密包数上限时主动换钥。
- 支持 `100 Continue`。DATA 帧的正文分段交付，受 `max_body_bytes` 限制，有 `Content-Length` 时须与实际长度一致。代理在 FIN 前校验尾部字段，完整接收后单独转发。请求超时可返回 408，响应写入超时重置该流，帧序列或 QPACK 解码错误可关闭整条连接。
- 每条 QUIC 连接最多同时接收 `max_concurrent_streams` 条双向请求流（默认 128，取值 1 到 1024），另允许 8 条单向流。[跨代共享准入表](#http-容量规划)的流记录耗尽时，用 `H3_REQUEST_REJECTED` 拒绝新请求，其他流继续处理。`keep_alive = false` 只接纳一个请求。`keep_alive_max_requests` 默认 0，不限制每条连接的请求总数。设置正数后达到上限会发送 GOAWAY。
- `max_connections` 和 `max_buffer_bytes` 由共用映射的所有 worker 和代共享。缓冲预算包含 HTTP 数据、QPACK 动态表和待确认引用、阻塞的字段块、QUIC 重组与待确认帧、握手数据和首条 ClientHello。自定义处理器返回的 `Reply::Buffered` 正文在读完或取消前按流计入预算。若正文与必要的发送缓冲合计超限，该流可返回 503。配置中的固定响应由路由共享，只计各流实际发送时持有的缓冲。超过连接数或直连 IP 限额时丢弃新连接的 Initial 包。头部和正文期限按流计算，`body_timeout_ms` 包含读头时间。最低读写速率分别按接收的正文和生成的响应正文计。
- 接收数据、调度通知和流级期限按流唤醒，休眠的上游读取器无需随其他流一起轮询。其余可写流轮流使用连接的发送额度，单次最多排入 8 KiB 流数据。发送窗口随拥塞控制调整，同时受对端流量控制和共享缓冲预算限制。
- 接收的 UDP 载荷最多 1472 字节。支持客户端连接迁移、NAT 重绑定、可选的 0-RTT 和 [WebSocket 扩展 CONNECT](#websocket-服务端)。不支持服务端推送或通用 CONNECT 隧道。
- 正常退出或重载时，旧代停止接纳新连接和新请求，向已握手的连接发送 GOAWAY。已接纳的流继续使用原连接，旧 worker 负责处理正文、响应、重传和确认。同址换代时新接收方根据服务端 CID 将旧流的数据报转交原 worker。无接替者的旧 QUIC 地址保留接收权直至排空或再次交接。新请求应在新连接上发送。详见[换代边界与实测](../../docs/http-phase-engine.md#http3-旧流如何完成)。

QUIC 在接管 UDP 监听套接字时，尝试为每个监听套接字申请接收缓冲，Windows 独占队列为 8 MiB、共享队列为 32 MiB，其他平台为 2 MiB。保留已有的较大缓冲，实际值受内核限制。该内核队列不计入 HTTP 共享缓冲预算。每个持有监听器的 QUIC 服务端复用一组收包缓冲，Linux 为 16 个槽，其他平台为 1 个槽。每槽存放 1473 字节和地址等元数据，最后一个字节用来识别超长包。Linux 在有积压时使用 `recvmmsg`，内核不支持或过滤该调用时回退到单包读取。

每轮通常最多接收 64 个包。独占队列收到前 8 个包时，若只有一条连接就绪，先处理该连接的输入和 ACK。Linux 上多个繁忙的独占队列可将本轮上限增至 128 个包。同代共享队列每轮从内核通常最多读取 16 个新包。Windows 单个繁忙共享监听可分两批读取，最多 32 个新包。Windows 旧 worker 从二进制升级转发管道收包时，即使只有一条连接就绪也可继续接收到 64 个包。详见[接收队列与换代](../../docs/quic-workers.md#接收队列与换代)。

每条连接每轮最多发 16 个常规包，另可向候选路径、原路径和当前路径各发一个验证数据报。本轮发出的应用层数据报累计达到 8 KiB 时，检查一次发送队首。若下一个待发送帧来自已排入 FIN 且总长度不超过 8 KiB 的请求流，连接提前让出本轮并重新排队。队首是重传帧、控制帧或大响应尾部时仍沿用原发包上限。

请求已收完、响应正文已在内存中且流控、调度和缓冲额度都足够时，跨多个包的同步响应可一次排入头部与正文。STREAM 帧可各多带最多 64 字节以分摊短尾，单流每轮仍最多排入 8 KiB。该路径不提前读取异步正文，也不需要开启下方的小响应选项。详见[HTTP/3 P99.9 排查与分段实测](../../docs/http3-performance.md#http3-p999-investigation)。

HTTP/3 在 Windows 共享队列上为每条请求流提供 8 KiB 初始接收额度，以减少[并发上传时的重复发送](../../docs/http3-upload-cutover.md)。其他队列的请求流和所有单向流仍从 64 KiB 起步。连接从 512 KiB 起步。接收方持续快速消费、测到往返时延且有足够共享预算时，窗口可逐步增至单条请求流 1 MiB、连接 2 MiB。额度按需发放，不预分配这些字节。已公布的额度无法收回，预算骤减时仍可能因实际缓存超限而关闭连接。发送端仅在链路繁忙、有 RTT 样本时提高原 256 KiB 的拥塞窗口上限，最高 2 MiB，丢包仍触发退避。每个包号空间有 4096 个已跟踪的在途包时暂停普通数据发送，超时探测可以临时超过此门限。详见[文件传输与窗口复测](../../docs/http3-performance.md#h3-window)。

`[modules.http]` 下的 `http3_coalesce_small_responses` 默认 `false`。开启后，若有待发送的双向流额度更新，且流控、发送与内存额度允许，同步响应的头部、定长正文及分帧开销合计不超过 1 KiB 时可在同一轮入队。没有待发额度时，应用不会为此提前读取正文，传输层仍可在额度内取得已经缓冲的完整后缀。正常完成的双向流通常合并发送 `MAX_STREAMS`。从第一条流释放额度起，入队目标通常为 1 ms。关闭小响应合并、双向流窗口至少 64、剩余额度大于 3/4 且累计回收至少 4 条流时，入队目标放宽至 4 ms。剩余额度降至一半或更低时立即入队。实际发送仍受拥塞和 UDP 可写性限制。参见[固定源端口复测与 CPU 分解](../../docs/http3-fixed-rate.md)。详见[短响应回环复测](../../docs/http3-performance.md#h3-small)和[高并发、RTT 与丢包测试](../../docs/http3-performance.md#http-concurrency)。建议用目标客户端测量尾延迟后再开启。大文件窗口调整独立生效。

Linux 上默认关闭此选项时，若只有一条就绪请求流且接收偏移超过 1 KiB（含请求头），先发送响应前缀，普通写者由已有唤醒继续发送。单条上传完整接收且响应已全部确认时，若同轮没有其他流退休、没有待合并额度且未排空，立即入队一次 `MAX_STREAMS`，省去一次专门的定时唤醒。

Linux 同时有多条短请求就绪时，若同步响应的首段与完整内存后缀合计不超过 1 KiB，传输层可将两次写入合为一帧，再按顺序将最多四条响应装入同一包。两条独立响应仍保留两个包号。该路径不读取流式正文。

当队列中恰有四条流 ID 连续的完整短响应，且没有可用于反馈的前一包时，若该 Worker 的端点只接收一个队列、后三条能装入一包且发送额度充足，先发送第一条，再发送后三条。需要轮转接收队列时优先把更多响应放进首包。每次发送仍检查剩余预算和拥塞窗口，不等待新请求。详见[短响应与上传反馈复测](../../docs/http3-worker-steady.md)。

HTTP/3 自动生成的默认 `Content-Type` 使用 QPACK 静态表第 54 项的拼写 `text/plain;charset=utf-8`。应用或上游已给定的值保留原样。HTTP/1 和 HTTP/2 的默认拼写不变。

QUIC 发送队列不会为了合包等待后续响应或重排流。它可以用已有缓冲区的剩余容量，把一条双向流的 FIN 帧与下一条流的非 FIN 帧装入同一个包。当已验证路径上连续排着至少三条完整的双帧短响应，且拥塞窗口、在途上限和本轮预算都允许再发两个包时，前两条响应在扣除 ACK 后能装进一个包就一起发送。这时首帧缓冲区可能扩容。两条流共享包的确认与丢包事件，取消一条仍保留另一条的数据。参见[512 并发与固定源端口复测](../../docs/http3-tail.md)。

同样的路径和发送额度下，如果队列恰有两条这样的短响应，第一条可以把自己的两帧装入一包。只剩一条时，若包号最大的在途记录仍携带其他请求流的数据，也可以合并这条响应的两帧。没有其他响应可搭配时保留原有分包行为。合包不改变读取正文的时机，不等待更多数据，也不合并优先重传队列或超时探测。详见[小核数尾延迟与跨核收包空档](../../docs/http3-steady.md)。

#### 连接迁移、NAT 重绑定与 0-RTT

启用 v3 后自动支持客户端在同一服务端监听地址上改变源 IP 或端口。握手确认后，客户端可使用服务端提供的备用 CID 迁移。NAT 改写端口时也可以沿用原 CID。核心用 `PATH_CHALLENGE` 和 `PATH_RESPONSE` [验证路径](https://www.rfc-editor.org/rfc/rfc9000.html#section-8.2)，验证前向新地址发送的字节数最多为从该地址收到的三倍。仅收到探测帧不会切换路径。验证超时会放弃候选地址，保留原连接。

切换 IP 时，HTTP 先检查新地址的直连 IP 配额，禁止跨越可信代理与普通客户端的边界。通过后转移连接名额，重置路径往返时间和拥塞窗口。只变端口时保留这些估计值。已打开的请求流继续使用原地址快照，新流使用经验证的地址。

**0-RTT 默认关闭。** 已有监听启用 `v3` 时，在 `[modules.http]` 中添加以下开关即可。

```toml
[modules.http]
http3_zero_rtt = true
```

要求 `[modules.http.tls.session]` 的 `enabled = true` 且 `tls13_tickets` 大于 0，默认值满足要求。客户端首次连接取得票据后，可在恢复连接时随首个往返发送请求。服务端先接收早期数据，按 [RFC 8470 §3](https://www.rfc-editor.org/rfc/rfc8470.html#section-3) 等待客户端 Finished 验证成功，再交给 HTTP 处理器或上游。每条连接最多暂存 64 个包，计入共享缓冲预算。超出上限的包不予确认，由客户端重传。HTTP/3 上游连接和 TCP 入口不会启用早期数据。

票据仅在签发它的 worker 和配置代内有效，成功取用后失效。重连落到其他 worker、重载、接收额度变化或触发 [TLS HelloRetryRequest](https://www.rfc-editor.org/rfc/rfc9001.html#section-4.6.2) 时，客户端应准备按 1-RTT 重发未获接受的数据。`tls_resumed` 只表示会话恢复。验证早期请求和连接迁移可用 [quic-go 互通测试](../../tools/http-load/README.md#http3-迁移与-0-rtt-互通测试)。

#### HTTP/3 入站速率限制

每条连接独立计费，使用与 HTTP/2 相同的连续补充方式和一秒突发容量。达到任一上限后再次超额会触发 `H3_EXCESSIVE_LOAD`。已有配置中前四个选项现在也对 v3 生效。设置过低时，正常建连所需的控制流也可能被拒绝。

| 字段 | 默认值 | 计量方式 |
| --- | ---: | --- |
| `max_frames_per_sec` | 262144 | 每个 HTTP/3 帧计一次，包含跳过的未知帧。跨多个片段的帧只计一次 |
| `max_control_frames_per_sec` | 16384 | 控制帧、未知帧、空 DATA 和 QPACK 指令。SETTINGS 按项目数计，至少一次 |
| `max_streams_per_sec` | 16384 | 新观察到的客户端双向流与单向流，包含首次即复位或被拒绝的流 |
| `max_resets_per_sec` | 1024 | 收到的 RESET_STREAM 与 STOP_SENDING |
| `max_qpack_bytes_per_sec` | 16777216 | HEADERS 的压缩字段块与 QPACK 指令字节数。HTTP/2 仍用 `max_hpack_bytes_per_sec` |

### WebSocket 服务端

在任一 HTTP 实例中追加一条 GET 路由就能启用 [WebSocket](https://www.rfc-editor.org/rfc/rfc6455.html)。内置处理器逐条回显文本和二进制消息。启用 TLS 后，同一条路由使用 `wss://`。

```toml
[[modules.http.routes]]
path = "/ws"
websocket = true
```

同一份路由配置适用于三个版本。客户端按协商出的 HTTP 版本选择握手方式。

| HTTP 版本 | 客户端握手 | 成功响应 | 会话范围 |
| --- | --- | --- | --- |
| `"v1"` | HTTP/1.1 GET 和 `Upgrade: websocket` | 101 | 整条连接 |
| `"v2"` | HTTP/2 扩展 CONNECT（[RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html)） | 200 | 单条 HTTP/2 流 |
| `"v3"` | HTTP/3 扩展 CONNECT（[RFC 9220](https://www.rfc-editor.org/rfc/rfc9220.html)） | 200 | 单条 QUIC 双向流 |

当该监听发布的路由中包含 WebSocket 时，HTTP/2 和 HTTP/3 服务端会在 SETTINGS 中发送 `SETTINGS_ENABLE_CONNECT_PROTOCOL = 1`。这项能力按连接通告。每次握手仍会先根据请求的主机名和 TLS SNI 选择站点，再匹配该站点的 GET 路由。客户端收到后可用 `:method = CONNECT`、`:protocol = websocket`、`:scheme`、`:authority` 和 `:path` 发起握手，省略 `Connection`、`Upgrade`、`Sec-WebSocket-Key` 和 `Content-Length`。成功响应不含 `Sec-WebSocket-Accept`。握手后双方用 DATA 传送 WebSocket 帧，同一连接上的其他流仍可处理普通 HTTP 请求。

启动后可在同源页面的浏览器控制台运行以下代码。连接建立后会收到一条“你好”，随后正常关闭。

```js
const ws = new WebSocket("/ws")
ws.onopen = () => ws.send("你好")
ws.onmessage = event => {
  console.log(event.data)
  ws.close(1000)
}
```

- 握手要求 `Sec-WebSocket-Version: 13` 且无 HTTP 请求正文。访问日志按握手记录一次，日志与业务回调保留实际方法 `GET` 或 `CONNECT`。版本不支持时返回 426 和 `Sec-WebSocket-Version: 13`。普通 GET 访问内置回显路由返回 400。代理路由需要显式开启升级。
- 握手沿用 `allowed_hosts`、路径规范化和 IP 限额。提供 `Origin` 时，协议、主机和有效端口必须与当前 HTTP 或 HTTPS 请求同源。无 `Origin` 的客户端也可以连接。需要用户身份的业务应在握手回调中单独鉴权。
- 支持分片消息、UTF-8 校验、客户端掩码、Ping/Pong 和双向关闭握手。每条收发消息受 `max_body_bytes` 限制，默认 64 KiB，分片按合并后的大小计算。接收帧和控制帧分别受 `max_frames_per_sec` 和 `max_control_frames_per_sec` 限制。连接及可信代理转发的客户端 IP 一直占用名额，跨轮缓冲计入 `max_buffer_bytes`。
- 升级后使用 `idle_timeout_ms`（默认 15 秒）。需要长期空闲连接时可调大该值，或让应用定期通信。分片和未收完的帧受 `body_timeout_ms` 和最低读速率约束，写帧沿用 HTTP 的写期限和速率限制。空闲超时或 worker 排空时尝试发送 1001。HTTP/1.1 本地会话等待关闭确认最多 5 秒，其他更短的期限仍生效。HTTP/2 和 HTTP/3 本地会话在此时发送关闭帧并结束该流。HTTP/3 重载交接 UDP 监听时，由原 worker 处理已建立会话的关闭握手，仍受排空期限约束。
- `websocket = true` 不能与缓存、静态目录或自定义响应混用。可与[反向代理](#websocket-反向代理)组合。目前不协商压缩扩展，不支持通用 CONNECT 隧道。

#### 自定义 WebSocket 会话

通过 [`Router::with_handler_factory`](src/router.rs) 为目标路由绑定实现了 [`Handler::websocket`](src/types.rs) 的处理器。返回 `Err(Response::empty(403))` 可拒绝握手，返回 `Ok(Upgrade::new(session))` 则创建独立会话。可用 `Upgrade::with_protocol` 选择客户端已经提供的子协议。下面的处理器对每个会话独立计数，收到第二条完整消息时返回 `received 2`。

```rust
use maia_module_http::{Handler, HttpContext, Response};
use maia_module_http::websocket::{Action, Message, Session, Upgrade};

pub struct Counter;
struct Client(u64);

impl Handler for Counter {
    fn websocket(&self, _ctx: &HttpContext) -> Result<Upgrade, Response> {
        Ok(Upgrade::new(Client(0)))
    }
}

impl Session for Client {
    fn on_message(&mut self, _message: Message) -> Action {
        self.0 += 1;
        Action::Send(Message::Text(format!("received {}", self.0)))
    }
}
```

[`Session`](src/websocket.rs) 需要实现 `Send`。每个 WebSocket 会话都有独立状态，即使多个会话共用一条 HTTP/2 或 HTTP/3 连接。回调在 Worker 上运行，应快速返回。

| 接口 | 参数与返回值 | 调用时机和约定 |
| --- | --- | --- |
| `Session::on_message` | `(&mut self, Message) -> Action` | 必须实现。收到重组和校验完成的 `Message::Text(String)` 或 `Message::Binary(Vec<u8>)` 后调用一次。 |
| `Session::poll_outbound` | `(&mut self, &Waker) -> Action` | 可选的主动推送。队列为空时保存最新唤醒器的克隆并返回 `Action::None`，有新数据时唤醒。每次调用都重新检查队列，并限制队列容量。 |
| `Session::on_pong` | `(&mut self, &[u8])` | 收到 Pong 时读取载荷，可用于匹配之前发出的 Ping。默认不处理。 |
| `Session::on_close` | `(&mut self, Option<u16>, &str)` | 收到有效关闭帧时触发，包括对本端关闭的确认。参数为可选状态码和原因。传输异常时可能没有关闭帧，需要在所有退出路径释放的资源交给 `Drop` 管理。 |
| `Session::buffered_bytes` | `(&self) -> usize` | 返回会话持有的应用缓冲容量，计入 `max_buffer_bytes`。默认返回 0。 |

一次回调可返回一个动作。使用 `Action::None` 暂不发送，`Action::Send(message)` 发送完整消息，`Action::Ping(data)` 的载荷最多 125 字节，`Action::Close { code, reason }` 需要协议允许发送的关闭码和最多 123 字节的 UTF-8 原因。当前动作写完后才继续下一次消息或推送回调。

## 路由、限额与日志

### 路由与运行限制

在[最小配置](#最小配置)末尾可以添加以下前缀和正则路由。[默认监听的路由文件](../../examples/listeners/http.toml)已用 `[[routes]]` 声明这三条路由，无需重复追加。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/users/"
body = "matched users\n" # 静态文本，不会插入路径内容

[[modules.http.routes]]
match_type = "prefix"
path = "/assets/"
body = "matched assets\n" # 匹配 /assets/ 前缀的请求都返回这段文本

[[modules.http.routes]]
match_type = "regex"
path = '/items/[0-9]+' # 自动全路径匹配；无需手写锚点
body = "matched a numeric item\n"
```

- `listen[].address` 使用数字 IP 和端口。master 创建监听。worker 通过 `Connection` 处理 HTTP/1 和 HTTP/2，通过核心 QUIC 服务端处理 HTTP/3 的传输。HTTP 连接状态、缓冲和请求 ID 均为 worker 私有。
- Linux 多 worker 同时启用 HTTP/2 和 HTTP/3 时，单个 worker 每轮对每个监听地址最多接收 2 条新 TCP 连接，减少一批长连接集中在同一个 worker 的机会。该上限与 HTTP/3 监听地址数量无关。启用 HTTP/1 反代接入均衡的实例沿用原有策略。接入时尚未协商 ALPN，因此混合监听上的 HTTP/1.1 新连接也受影响。已建立的连接仍沿用原来的每轮处理预算。
- `[modules.http]` 下的 `tcp_nodelay` 默认 `true`，只对 HTTP/1 和 HTTP/2 有效。HTTP 在接纳连接后、TLS 握手前设置 `TCP_NODELAY`，减少流水线小响应等待 TCP 确认的延迟。设为 `false` 可重新启用 Nagle 算法。该选项覆盖本 HTTP 实例的明文和 HTTPS 连接，其他模块的 TCP 默认值保持不变。
- `allowed_hosts` 默认 `["*"]`。域名大小写不敏感，支持 IPv4、括号 IPv6 及可选端口。未配置端口时允许请求使用任意端口，配置端口后要求精确匹配。不做 DNS、IDNA 或子域通配。生产部署应显式限制域名。
- 三个版本允许的请求方法最长为 32 字节，超长方法返回 501。完成请求头解析和客户端限额检查后，HTTP 在读取后续正文或解码 chunk 前检查 Host 白名单和路径。Host 不在白名单时返回 403，已通过协议解析的请求若 Host 或路径非法则返回 400。HTTP/1 请求声明了非零 `Content-Length` 或使用 chunked 时，提前拒绝的响应携带 `Connection: close`，并丢弃剩余输入。HTTP/1 的无正文请求仍遵循 keep-alive 配置。HTTP/2 和 HTTP/3 只结束被拒绝的流。
- `RouteConfig.match_type` 只接受 `exact`（默认）、`prefix`、`regex`，旧值 `pattern` 明确拒绝。`exact` 对 `path` 按字面完整匹配；`prefix` 对规范化路径执行字面的 `starts_with`，不按路径段匹配：`/api` 包含 `/api/v1` 和 `/apix`，`/api/` 仅包含其自身及子路径，不含 `/api`。在 `exact` / `prefix` 中，`:name`、`{name}`、`*`、`**` 均为普通字符，没有参数或通配模式语义。每条 `path` 或正则表达式最多 4096 字节，默认区分大小写。
- 三种路由都使用去掉 query 后的规范化路径。合并连续斜杠，解码百分号转义的字母、数字和 `-._~`，其余合法转义的十六进制字母统一大写。例如 `/%61dmin` 和 `//admin` 都按 `/admin` 路由，保留有意义的末尾斜杠。独立的 `.` 或 `..` 路径段（含编码形式）、反斜杠、残缺或非法转义、百分号编码的控制字符以及 `%2F`、`%5C`、`%3F`、`%23`、`%25` 返回 400。exact 和 prefix 配置必须使用规范形式，否则 check 和 reload 会拒绝配置。正则表达式直接匹配规范化结果。
- `regex` 使用 Rust `regex` 语法，自动全路径匹配（不是子串搜索）；表达式须为非空 ASCII 文本，不能含原始空白或控制字符，可使用 `[0-9]+`、`(?i)` 等语法。不支持前后向断言或反向引用，使用无回溯引擎，单条编译大小上限 256KiB、嵌套深度上限 64。前缀路由预先建立有序区间索引。正则组达到 8 个时尝试合并为上限 1 MiB 的 `RegexSet`，合并失败时按原顺序逐条匹配。
- 路由器先选路径组，再按方法选择处理器。同一 `(match_type, path)` 的各个方法属于同一组。匹配优先级为 `exact > prefix > regex`。多个前缀匹配时选择**最长前缀**。多个正则匹配时，按各组在配置中首次出现的顺序选择第一组。
- 没有匹配的路径组时返回 404。选中的组不支持请求方法时返回 405 和 `Allow`。**每次请求只使用选定的处理器**，即使它返回 404，也不会继续尝试其他路由或目录。
- `method` 默认 GET，最多 32 个 ASCII token 字符，同组最多 32 种显式方法。HEAD 优先使用显式 HEAD 路由，否则使用 GET 处理器。HEAD 只发送响应头，使用 Content-Length 时保留表示长度。
- 内联响应处理器按原样发送 `body` 中的 UTF-8 文本，支持 JSON 字符串和自定义 Content-Type，不插入路径、正则捕获组或变量。要从磁盘读取文件，可在路由上配置 [`static_root`](#静态文件服务)。[反向代理](#反向代理)支持单个地址、路由内的节点列表和多条路由共用的命名上游组。
- 内联响应通过 `Arc<[u8]>` 共享正文。HEAD 和 GET 共用选定的表示，只有 GET 发送正文。HTTP/1 的 Content-Length 和 chunked 两种编码都预先计算完整长度并一次分配，预算仍按实际容量扣减。自定义 `Handler` 构造 `Response` 时可用 `body: bytes.into()` 将 `Vec<u8>` 转为共享正文。

### 客户端响应头

在路由上配置 `response_*` 字段，控制 HTTP/1、HTTP/2、HTTP/3 客户端收到的响应头。内联、静态文件、反向代理、FastCGI 和 WebSocket 握手都支持。以下示例隐藏上游软件信息，统一设置 `X-Content-Type-Options`，并保留上游已有的 `X-Tag`。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/api/"
proxy_pass = "127.0.0.1:9000"
response_set_headers = { X-Content-Type-Options = "nosniff" }
response_add_headers = { X-Tag = "edge" }
response_remove_headers = ["Server", "X-Powered-By"]
```

| 路由字段 | 客户端收到的结果 |
| --- | --- |
| `response_set_headers` | 同名字段全部替换为一个配置值，字段不存在时新增。 |
| `response_add_headers` | 保留原有值及顺序，另追加一条独立字段。适合允许重复的字段，例如 `Set-Cookie`。 |
| `response_remove_headers` | 删除所有同名字段。删除 `Date` 或 `Content-Type` 也会关闭对应的默认补值。 |

字段名忽略大小写，同一路由的三项规则合计最多 64 条，每个名称只能出现一次。值是固定字符串，空字符串会发送空值。非法名称、控制字符和首尾空格会导致配置检查失败。要修改发给上游的请求头，请使用[路由级代理配置](#路由级代理配置)中的 `proxy_*_headers`。

规则使用重写后最终命中的路由。内联和静态路由的 `headers` 提供初始字段。Maia 在压缩和缓存处理之后、协议编码之前应用一次规则，包含 HEAD、上游错误响应和缓存命中。修改 `Cache-Control` 只改变下游看到的值，Maia 仍按原始响应判断能否缓存。缓存命中时若无法为 `Age` 和改写后的字段预留空间，Maia 会跳过该响应的缓存写入。规则不处理未匹配路由、协议层兜底错误、`100 Continue` 和 trailers。

- `Content-Length`、逐跳头、`X-Request-Id` 和 `Sec-WebSocket-*` 由协议层管理。静态路由还保留 `Accept-Ranges`、`Content-Range`、`ETag` 和 `Last-Modified`。
- `Date`、`Age` 和 `Content-Type` 只允许设置或删除，避免与缓存或协议层生成的值重复。
- 启用压缩时，`Content-Encoding` 由压缩模块管理，`Vary` 只允许追加。不能写入 `ETag`、`Accept-Ranges` 或内容摘要字段。
- 使用 `sticky` 时不能替换或删除 `Set-Cookie` 和 `Cache-Control`，可以追加其他名称的应用 Cookie。
- 改写后仍受[响应头数量和大小限制](#http-资源限额与超时)。配置检查会为静态文件的范围错误和 WebSocket 握手预留字段。WebSocket 路由保留默认 `Date` 时，最多可写入 58 个字段。
- 如果改写后空间不足，Maia 会跳过本次 sticky Cookie 签发，动态压缩会按客户端偏好回退到原文或返回 406。最终响应头仍超限时，同步响应返回 500，异步响应返回 502。

### HTTP 资源限额与超时

- **共用映射的所有 HTTP 监听和 worker 共用 TCP 与 QUIC 连接总数、IP 配额和缓冲预算**，包括补拉进程和正在排空的旧代。默认 `max_connections = 1024`，配置 4 个 worker 也只接纳 1024 条连接。任何 worker 都可使用空闲名额。曾按 worker 数拆分限额的部署，请按整个实例的目标配置总连接数、单 IP 限额和缓冲预算。
- reload 可调整上述限额和 worker 数量。新 worker 按新配置检查所有代的实际占用，旧 worker 按原配置完成在途请求。下调限额本身不会强制断开在途连接。HTTP/3 的在途连接也继续计费。比如旧代还占用 80 条连接时将上限调到 64，新代要等总数降到 63 才能再接纳一条。提高 `max_connections` 或 `max_concurrent_streams` 前请核对[共享区容量](#http-容量规划)。
- `max_header_bytes` 默认 16384，最多 64 个普通头字段。`max_body_bytes` 默认 65536，`idle_timeout_ms` 默认 15000。单条配置路由的内联正文最多 64 KiB；自定义响应头最多 59 项、15872 字节，开启[响应压缩](#动态压缩与预压缩文件)后最多 57 项、15808 字节，[静态文件路由](#静态文件服务)还需给范围和校验字段留出位置。最终响应头总计最多 64 项、16 KiB；配置总大小仍受二进制控制快照256KiB上限约束。系统按协议生成正文长度、传输编码、连接控制和请求 ID 字段，配置不得覆写帧边界或逐跳头。
- `max_connections_per_ip` 默认 64，设为 0 关闭默认单 IP 限制。接收连接时超出总数或直连 IP 限制，只有单独启用明文 HTTP/1 的监听才尝试一次非阻塞 503 后关闭。明文混合监听、明文 HTTP/2 和尚未完成 TLS 握手的 TCP 连接直接关闭，HTTP/3 丢弃新连接的 Initial 包。同一映射下每秒最多写一条 HTTP 接入拒绝告警，后续拒绝计数合并到下一条告警。QUIC 按批累计本地连接上限与共享准入拒绝的尝试次数，重试会重复计数。详见[可信入口代理与共享 NAT 出口](#可信入口代理与共享-nat-出口)。
- `max_buffer_bytes` 默认 67108864（64 MiB），限制共用映射的所有 worker 跨轮保留的 HTTP 输入、解析和输出缓冲总容量。[HTTP/3](#启用-http3) 的 QUIC 缓冲和首条 ClientHello 也计入该预算。若旧代占用已超过新预算，新代可用额度为 0。预算不覆盖[路由响应缓存](#路由响应缓存)、内核套接字、QUIC 服务端固定收包槽、TLS 库的内部状态、日志、业务对象和单轮临时分配，进程 RSS 可能更高。
- 当 `max_buffer_bytes / max_connections` 至少为 32 KiB 时，允许按以下规则预扣或复用额度。预扣会占用真实共享额度，用量清零或连接关闭时归还。较小预算下按实际容量记账。
  - HTTP/1 可复用已登记的不超过 512 B 的额度。混合 TCP 监听在选定 HTTP/1 后才启用复用。仅启用 HTTP/1 的 TCP 监听接入可信代理时，可以在登记连接的同时预扣 512 B，前提是扣款后仍有至少一半预算可用。单代配置下这部分预留最多占总预算的 1/64。更大的缓冲缩小时，可信代理连接可在已有扣款内保留 512 B，直到用量清零。符合下述静态文件预扣条件时只扣一份。
  - 仅启用明文 HTTP/1 且任一路由配置了静态文件服务时，接入时可在同一把锁内为每个连接登记 2 KiB 可复用额度，前提是计费后仍有至少一半预算可用。默认路由和各虚拟主机的连接都适用，单代配置下这部分预留最多占总预算的 1/16。
  - HTTP/2 在分配流槽时可预扣 512 B，QUIC 连接在缓冲增长时可额外预扣 4 KiB。两者都要求预扣后至少留出 8 KiB 的共享写入空间。
  - HTTP/2 短请求可复用首次预扣。增额成功或缩容时无法确认共享余量至少为 8 KiB，就恢复按实际用量记账。QUIC 缩容时若检测到共享余量不足 8 KiB，按实际用量归还。否则，连接内闲置额度超过 8 KiB 时只保留 4 KiB。
- HTTP/1 超预算时尽力返回 503 并关闭。内置 HTTP/1 反代分块响应的解码缓冲起始为 1 KiB 或与响应头一同读入的剩余字节数，取较大值。较长的元数据行先申请额度再扩容，最多 8 KiB。已经发出响应头后若额度不足则终止传输。
- HTTP/1 每个工作线程最多保留四个上游请求缓冲、一个定长响应预读缓冲和一个下游响应缓冲，每个最多 2 KiB。只有容量与本次申请完全一致时才复用，在用缓冲仍按实际容量计费。短响应头最多复用四个字段，旧内容先清空，名称和值分别最多保留 128 字节的空间。
- FastCGI 共用上述小请求缓冲，每个工作线程还可保留一个 8 KiB 的响应读取缓冲和一个上限为 16 KiB 的上传缓冲。空闲时这两块缓冲不计入 `max_buffer_bytes`，在用时按实际容量计费。只有上传缓冲容量与本次申请完全一致时才会复用。
- Windows HTTP/1 反代可直接接管超过 4 KiB 的定长响应预读正文。较短的部分预读正文交给读取器消费，释放后即归还额度。HTTP、QUIC 连接表及轮询数组容量达到 64 且占用持续两秒不超过四分之一时，worker 会尝试缩容。进程将内存归还给系统的时机还取决于分配器。
- Linux 和 Windows 的 HTTP/1 定长上传在请求头解析完成、上游允许继续接收后，可以从接收块直接交给转发器。流水线请求仍由解析器处理。两端都是明文的内置反代在上一批写完后可将后续单批增至 24 KiB，受剩余正文长度、可用缓冲和每轮 32 KiB 读写总限额约束。首批、TLS 和分块编码仍按最多 8 KiB 读取。Windows 每个读线程复用 24 KiB 接收块，另可缓存一块已发完的 24 KiB 上传缓冲。短写时待发块仍归连接持有并计费。
- HTTP/2 每条连接固定预留 16 KiB，其中 8 KiB 用于 HPACK 收发两张动态表，8 KiB 用于可复用发送缓冲。输入缓冲、头部块分片、排队的 DATA 以及动态表和发送缓冲超出预留的部分按实际容量另计。自定义处理器的 `Reply::Buffered` 正文按每流保留的完整长度计入，内置路由共享的内联正文无需逐流重复计费。每流定长正文的读取空间按正文长度和 8 KiB 的较小值预留，未知长度按 8 KiB 预留。连接预留失败时关闭连接，单流缓冲不足时尽力向该流返回 503。
- HTTP/2 的 `check` 为一条连接、完整接收窗口、头部块、帧和小响应留出空间，要求 `max_buffer_bytes` 至少为 `107016 + max(max_header_bytes, 16384)` 字节。默认头部上限下最低为 123,400 字节。
- 每个请求从首字节开始计时。`header_timeout_ms` 默认 5000，`body_timeout_ms` 默认 30000，后者包含读头耗时。读写进展只刷新空闲计时，不推迟绝对期限。HTTP/1 和 HTTP/2 的头部和请求体分别经过 `min_read_grace_ms`（默认 2000）后检查平均速率。`min_read_bytes_per_sec` 默认 128，设为 0 仅停用速率检查。chunked 请求体只计实体字节。HTTP/3 只检查正文读取速率。HTTP/1 请求未收完就超时或速率过低时返回 408 并关闭。HTTP/2 每个流独立计时。流或连接的接收窗口耗尽时，暂停受影响流的正文最低读速率计时，窗口更新刷出或对端已使用新额度时恢复。与上游等待重叠的时间只扣除一次。空闲和绝对期限仍生效。上传超时可单独向该流返回 408，连接前言、帧或头部块接收超时会关闭连接。
- 每个响应从入队所在轮次开始计时，`write_timeout_ms`（默认 30000）涵盖错误响应和 TLS 刷写。经过 `min_write_grace_ms`（默认 2000）后，检查本次响应的平均发送速率。`min_write_bytes_per_sec` 默认 128，设为 0 只停用速率检查。两个时间配置均接受 1 到 86400000 毫秒。HTTP/3 按流检查生成的正文速率。HTTP/1 和 HTTP/2 按实际写入套接字的字节计数，HTTPS 包括 TLS 记录开销，接收数据和排队的明文不算发送进展。HTTP/2 还按流检查 DATA 发送进度，单流超时可重置该流。连接写入超时或速率过低时直接关闭连接。异步读取器在等待上游或磁盘数据时暂停最低写速率计时。客户端写阻塞、TLS 刷写和等待流控窗口期间已有数据可发送时仍检查写速率。详见[上游响应超时](#上游响应超时)。
- Linux worker 在同一个 epoll 上等待控制、监听、已连接 TCP 和后台唤醒事件。已连接 TCP 使用边沿触发（ET）。HTTP/1 和 HTTP/2 在 worker 私有的分页连接池内复用槽位，使用代数校验迟到事件。普通网络事件保持 epoll 返回顺序，直接交给 HTTP，不再进入就绪队列排序。同一批内的上下游事件命中同一连接时合并处理。每次等待的事件数上限由 `process.network_event_batch` 控制，默认 512。控制、监听和 UDP 保留各自的处理预算和触发方式。
- 定时器、异步完成、排空和预算耗尽后的续跑仍使用独立队列，每轮最多处理 64 项，达到 1 ms 后在两条连接之间让出。首项保证推进，单次回调耗时可能超过预算。自定义 TCP 模块应读写至 `WouldBlock`，提前让出时必须主动续跑。Windows 沿用原生等待机制。
- HTTP/1 和 HTTP/2 每条连接按 32 KiB 的 I/O 预算推进。文件线程上的原生发送单独按批次限制。每轮每连接 HTTP/1 最多处理 4 个请求。HTTP/2 最多解析 64 帧（其中 HEADERS 最多 4 帧），轮流推进最多 8 个就绪或超时的流。发送窗口恢复后，优先调度等待最久且有可用窗口的流。等待读写的明文连接只订阅所需事件，TLS 兴趣由核心维护。连接超时由 worker 定时器唤醒，支持 wheel 和 rbtree。预算耗尽或还有就绪连接时，下一轮网络轮询零等待，已缓冲的流水请求无需额外网络事件。
- QUIT 唤醒所有 HTTP 连接，关闭空闲 keep-alive，在途请求仍受原有期限约束。排空期间 HTTP/1 连接还受 `header_timeout_ms`、`body_timeout_ms`、`idle_timeout_ms` 三者最大值限制，HTTP/2 连接受 `body_timeout_ms` 和 `write_timeout_ms` 中较大值限制。HTTP/3 排空保护时间为头部和正文期限中的较大值，加上空闲、最长上游响应和写出期限。最长上游响应期限取模块默认值与各路由覆盖值中的最大值。新确认的响应流数据会刷新此保护时间，各阶段自身期限不变。进程级 `drain_timeout_ms` 可更早终止排空，0 保留原有的无进程级期限语义。重载成功后新 worker 使用新路由，旧 TCP 请求和已接纳的 QUIC 请求流按旧快照排空。
- Windows 上刚写完响应的 HTTP/1 长连接在排空时会短暂等待客户端紧接着发来的请求。定时器在最后一次活动后 50 毫秒唤醒连接，仍受更早的超时限制。唤醒后再检查一次套接字，仍无数据就关闭。旧 worker 最多再处理一个请求，回复时声明 `Connection: close`。从未处理过请求的空闲连接立即关闭。
- HTTP/1 未完成请求缓存解析进度：头部只扫描新增数据及最多3字节的分隔符重叠，完整头部仅解码一次，避免细分片输入造成二次复杂度；没有新输入时不重新解析或复制请求头。CRLF / 头结束标记搜索及换行校验使用 `memchr` 的 SIMD 加速（支持的 CPU 自动选择、其他平台回退），不需要 nightly 或 `target-cpu=native`。已缓存的 pipeline 仍按每tick预算继续推进。已可靠识别为 HEAD 的请求即使被协议检查拒绝，错误响应也不发送 body。
- HTTP 各版本共用 token、URI 和字段值的字节校验。HTTP/2、HTTP/3 在一次扫描中校验普通字段名的合法字符和小写约束。x86_64 使用 SSSE3，AArch64 使用 NEON。长度从 8 字节起启用向量查表，所有加载均在切片内完成。更短的输入和不支持相应指令的 CPU 走标量路径。
  HPACK 和 QPACK 遇到以连续五位短码开头的 Huffman 字符串时，每组 5 字节可解出 8 个字符。其余内容由共享状态表每步读取 4 位，并校验结束符和填充。可用 `cargo bench --manifest-path modules/http/Cargo.toml --bench huffman` 测量解码耗时。
  HTTP/1 解析器的请求行空格、完整头部的 CRLF 分行及字段冒号也直接调用架构搜索后端：x86_64 使用 SSE2，较长输入在检测到 AVX2 后使用32字节扫描；AArch64 使用 NEON。结构解码仅在有界头部已通过 CRLF / UTF-8 校验后进行，不扫描正文或 pipeline 后继。
  解析微基准：`cargo bench --manifest-path modules/http/Cargo.toml --bench parser`，覆盖完整头部、长 URI、多头字段和1/64/1024字节分片；分类器标量/原生 SIMD 对照使用 `--bench byteclass`。这是纯解析耗时，不代表 TCP/HTTP 端到端吞吐。实现边界与本机前后对照见[解析性能说明](../../docs/http-measurements.md#http-parser-performance)。

### HTTP 容量规划

Core 按 HTTP 模块申报的[共享区布局](../../README.md#跨代共享区)预留准入表、上游状态池、缓存失效计数器和共享缓存区。即使最初没有 HTTP 监听，也可以在 reload 时启用。四个区域与其他模块共用 `region_bytes`，实际 HTTP 请求和响应缓冲仍在 worker 进程内，单独受 `max_buffer_bytes` 限制。

四个 Zone 的布局版本均为 1。准入表用 `LEASEIP2` 标识租约和 IP 键的解释规则，上游池用 `UPGROUP1` 标识有效组配置的键规则，缓存用 `CACHEEP2` 标识按监听端点划分的失效计数器，用 `CACHEHT1` 标识回源登记和响应存储格式。Worker 在启动时挂接各自的 Region。准入表和上游池各用一把独立锁，前者需要同时扣减全局总量和 IP 配额，后者需要原子维护组目录、节点快照及负载计数。两把锁不嵌套。调低限额或增删后端沿用现有映射。兼容的二进制热升级沿用映射，变更区域布局需要完整重启。Zone 头、锁、状态和对齐空间也计入预算，升级时请先用新程序执行 `check`。

持锁者死亡或更新中断后，准入表先核对已提交租约的类型、归属、IP 引用和计费总量，上游池先核对目录、节点链、快照选择和负载行。校验通过后各自重建派生索引或计数。校验失败会隔离对应的 Zone，后续操作返回错误。上游池为候选代登记组之前先检查可用块数，空间不足时保留旧组快照供原代补拉使用。

- `http::cache_epochs` 预留 `clamp(floor(region_bytes / 256), 1, 65536)` 个 8 字节原子计数器，默认共 32 KiB。即使未启用缓存也预留。修改其布局需要完整重启。
- `http::admission` 的容量为 `C = min(floor(region_bytes / 128), 131072)` 条记录。两种平台上的表均占 `48 + 72 × C` 字节，另计锁和对齐开销。每条 TCP 或 QUIC 连接占一条记录，每个 HTTP/2 或 HTTP/3 在途请求流再占一条。所有代共用这张表，reload 后旧代的连接和流仍占用记录。
- 仅监听 HTTP/1 时，`check` 要求 `max_connections ≤ C`。如果启用了 HTTP/2 或 HTTP/3 上游的主动健康检查，还需要至少一条流记录，即 `max_connections + 1 ≤ C`。监听 HTTP/2 或 HTTP/3 时，要求 `max_connections + max_concurrent_streams ≤ C`。同时启用两者时共用流记录，按同一上限检查一次。无监听时仍预留共享区，跳过容量检查。
- 准入表为连接预留 `max_connections` 条记录，HTTP/2 和 HTTP/3 在途请求流合计最多使用 `C - max_connections` 条。默认 `C = 8192`，预留 1024 条连接记录后，可用流记录为 7168 条。每个 worker 的 HTTP/2 和 HTTP/3 上游连接合用一条流记录来统计缓冲。若无法分配这条记录，新连接由单个请求或 WebSocket 会话独占并计费。普通请求还为接收窗口、帧队列和头部解码预留 256 KiB，超出该连接预算会终止此次转发。流记录耗尽时，HTTP/2 用 `REFUSED_STREAM`、HTTP/3 用 `H3_REQUEST_REJECTED` 拒绝新流。提高 `max_concurrent_streams` 不会增加共享区的流记录总数。
- 64 位 Linux 的多 worker HTTP/3 服务可以暂存直连请求用过的流记录。仅复用由同一 worker 持有且从未收取流级 IP 或缓冲费用的记录。每个 worker 最多暂存 64 条，同代合计最多为流额度的 1/16，仍计入共享上限。空闲或排空时归还，检测到物理余量或流额度余量不超过 1024 条时也会归还。突发流量和换代期间，其他 worker 可能暂时无法使用这些记录。详见[复用条件和压力测试](../../docs/http3-admission.md)。
- `http::cache_hot` 为所有缓存路由预留 `H = clamp(floor(region_bytes / 8) - 256, 512, 33554432)` 字节。目录有 `N = clamp(floor(H / 1024), 1, 8192)` 个槽，响应区占 `H - 16 - 96 × N` 字节。默认 127 槽，响应和元数据共可用 118,608 字节。增加 `region_bytes` 可提高容量。
- `http::upstream_pool` 预留 `3 × floor(region_bytes / 8) - H - 256` 字节，默认 256 KiB。之前使用 384 KiB 默认池的部署升级前应执行配置检查，必要时增大 `region_bytes`。被路由引用的多节点组和显式开启健康检查的单节点组使用该池。每个使用该池的 worker、每个不同的组和组内每个节点各占一个 104 字节的块。多条路由引用同一[命名组](#命名上游组)只计一组，内联代理按路由分别计算。
- 对使用 `least_conn` 的多节点组，设节点数为 N，绑定该组的各代存活 worker 共 W 个。该组还需 `(W + 1) × ceil(N / 23)` 个块，分别存放节点总计数和各 worker 的占用。两个节点、四个 worker 的单组部署总计 `4 + 1 + 2 + 5 = 12` 块，即 1248 字节。其他策略不需要这些额外块。
- reload 时请为并存的 worker 和不同版本的上游配置留足空间。新旧代优先复用相同的组。仍由存活进程使用的组会保留，旧进程退出后才可回收其独占的空间。若候选代没有足够空间启动，master 保留原活跃代。

准入表记录连接和流的归属、IP 计数、保留的缓冲容量和拒绝告警计数。持锁进程异常退出后，其他 worker 从完整记录重建索引。master 确认退出后，存活或补拉的 worker 按槽位和启动序号分批归还配额，禁用自动补拉时也能回收。只有申请新额度时遇到锁竞争或尚有待归还的额度，才在快速尝试后继续让出 CPU 并重试。同一 worker 相邻两次刷新之间共用 2 ms 的额外重试软预算。查询可用缓冲、缩减占用、释放连接或流槽时，单次操作最多探测一次共享锁。未能立即完成的退款在本地排队，共享表仍保留原有扣款。真实超限直接拒绝，共享区故障交给 worker 错误处理。重试耗尽仍拒绝新增占用。重试只涉及准入表，不会重发上游请求。

HTTP/1 可信代理请求在申请客户端 IP 名额时，如果共享表暂忙且登记尚未执行，worker 可保留已解码的请求头、请求 ID 和未处理的输入，先处理其他连接。每次等待 1 ms 后再尝试，最多延后 4 次。保留的缓冲仍须足额记账，原有超时和排空期限仍生效。归还旧名额后才会登记新请求，准入成功后才进入业务处理。实际超限、无法给保留的输入记账或重试耗尽时仍尝试返回 503 并关闭连接。

HTTP/2 新流登记若因共享表繁忙而未执行，且该连接已登记的缓冲额度足以保留未读帧，worker 会先处理其他工作，再按原顺序重试。每个新流最多延后 4 个调度轮次，各轮仍共用该 worker 的 2 ms 软预算。延后期间不重复扣减帧、流或 HPACK 速率额度，不重置读超时。真实流配额耗尽时立即返回 `REFUSED_STREAM`。持续繁忙或无法在已有额度内保留帧时也会拒绝新流。

HTTP/3 新流同样只在共享登记尚未执行时延后，最多重试 4 轮。等待期间由 QUIC 对接收数据计费并保留首次到达时间，流量限制只统计一次。排空、配额耗尽或重试用尽时拒绝该流。同轮完整处理的 HTTP/3 请求头无需单独登记，异步响应和未收齐的请求仍须在跨轮前完成登记。

出现登记失败时，worker 每秒最多汇总一次 `HTTP reservations refused`。其中 `admission_busy` 统计繁忙导致的申请失败，`buffer_limit` 统计共享表拒绝的缓冲增额。两者均按申请次数计数。HTTP/1、HTTP/2、HTTP/3 的准入延后分别按秒汇总到 INFO 日志的 `h1_deferred`、`h2_deferred`、`h3_deferred`。同一请求可计多次，最终成功或未能保留输入的请求均可能触发此计数。连接和 IP 容量限制仍独立生效。多 worker 反代回归场景及测试结果见[反代与短响应复测](../../docs/http-proxy-baselines.md#http-proxy-retest)。

### PROXY protocol

在 TCP 监听或其中任一站点设置 `proxy_protocol = true`，该 IP 和端口上的所有 TCP 站点都会在 TLS 或 HTTP 前要求一个 v1 或 v2 头。版本自动识别。该入口接受所有能够连接的发送方声明的地址，部署时应限制网络来源。UDP 上的 HTTP/3 独立运行。

```toml
[modules.http]
listen = [{ address = "127.0.0.1:9080", proxy_protocol = true }]

[[modules.http.routes]]
path = "/"
proxy_pass = "127.0.0.1:9000"
send_proxy_protocol = "v2"
```

出站独立设置 `send_proxy_protocol`，支持 `"off"`（默认）、`"auto"`、`"v1"`、`"v2"`。`"auto"` 沿用入站版本，无入站头时发 v2。使用 `proxy_upstream` 时在命名组上设置，引用路由必须省略此字段，包括 `"off"`。上游每条 TCP 连接只在开头发送一次，连接复用限定在同一下游 TCP 连接内。见[地址语义、协议限制和双端示例](../../docs/proxy-protocol.md)。

### 可信入口代理与共享 NAT 出口

当其他代理位于 Maia 前方时，可在 `[modules.http]` 中指定可信来源并调整客户端限额。这些设置影响入站请求的地址识别。路由的 `proxy_pass`、`proxy_backends` 或 `proxy_upstream` 决定出站连接的目标。示例地址需替换为实际地址。

```toml
[modules.http]
max_connections_per_ip = 64
trusted_proxies = ["192.0.2.10", "2001:db8:100::/64"]
max_connections_per_ip_overrides = { "203.0.113.8" = 256 }
```

PROXY 头处理完成后，HTTP 用替换后的来源 IP 判断是否信任 `X-Forwarded-For`。默认 `trusted_proxies = []`，忽略该 HTTP 头，按连接的有效来源 IP 限额。此列表不限制 PROXY 头的接收。使用**反向代理**时，仅将受控代理的 IPv4、IPv6 地址或专用 CIDR 加入列表，最多 256 项。CIDR 必须使用网络地址且前缀长度大于 0。入口代理应使用实际看到的来源 IP 覆盖客户端传来的同名头，或将该 IP 追加到最右侧。不要把普通客户端所在的网段列为可信代理。

来自可信代理的 HTTP 和 HTTPS 请求会按出现顺序合并多行 `X-Forwarded-For`，从右向左跳过可信代理，使用遇到的第一个非可信 IP。如果所有地址均可信，取最左侧地址。缺少该头时按对端 IP 计数。只接受不带端口的纯 IP，IPv4 映射地址与对应 IPv4 共用名额。需要检查的部分有非法地址或超过 32 跳时返回 400，随后关闭 HTTP/1 连接或结束相应的 HTTP/2 或 HTTP/3 流。

共用映射的所有 worker 合并计算同一 IP 的直连 TCP 或 QUIC 连接和可信代理转发的在途请求。即使此前对该 IP 未设限，reload 启用或收紧限额时也会计入旧代的现有占用。直连连接从接入到关闭占用一个名额，HTTP/2 和 HTTP/3 多路复用不重复占用。可信代理的每个请求（包括流水请求、并发流和未携带 `X-Forwarded-For` 的请求）都在请求头校验通过后、处理请求体前重新取址并申请名额。超限时返回 503，HTTP/1 关闭连接，HTTP/2 和 HTTP/3 只结束该流。HTTP/2 流结束时先归还请求和正文缓冲预算。客户端 IP 名额在 HTTP/1 和 HTTP/2 上保留到响应刷写完成（包括 TLS），在 HTTP/3 上保留到该流的响应得到确认。取消流或断开连接也会释放相应名额。空闲的代理连接不占用客户端名额，仍受 `max_connections`、缓冲预算和超时约束。

在**纯 NAT** 环境中，服务端只能看到共享出口 IP。可用 `max_connections_per_ip_overrides` 为已知出口单独调整限额。上例允许 `203.0.113.8` 在所有代的 worker 上合计保持 256 条连接。此表按最终客户端 IP 精确匹配，最多 256 项，取值范围为 0 到 65536。设为 0 只关闭该 IP 的单独限额。配置例外不会赋予代理信任，也不会提高实例总连接上限。

启用 PROXY 的监听在读取协议头前即达到总连接或缓冲上限，或解析后达到直连来源 IP 上限时，直接关闭连接。进入 HTTP 请求处理后仍按上述规则返回 503。

在 Windows 上，为减少先于客户端首包关闭导致的 TCP 重置，未启用 PROXY 的明文 HTTP/1 对暂未收到数据的拒绝连接延迟发送固定 503。每个 worker 最多临时保留 16 个这样的套接字，收到首包或到达 25 毫秒期限后在事件循环中尝试发送并关闭。它们不进入业务处理，也不占用已准入名额。队列已满时立即尝试发送，无法保证对端一定收到。

### 访问日志与请求 ID

在顶层日志模板中加入耗时字段即可记录 HTTP/1、HTTP/2、HTTP/3 的请求和上游耗时。文件管理见[日志轮转与 reopen](../../README.md#日志轮转与-reopen)。

```toml
[logging]
format = "{timestamp} {http_status} id={request_id} rt={request_time} urt={upstream_response_time} {path} {message}"
```

两项耗时使用单调时钟，单位为秒，截取到毫秒并固定显示三位小数。例如 `rt=0.053 urt=0.050` 表示请求处理 53 毫秒，其中上游阶段用时 50 毫秒。

| 变量 | 开始时点 |
| --- | --- |
| `{request_time}` | HTTP/1 开始接收本次请求，或 HTTP/2、HTTP/3 对应请求流开始计时。连接复用时逐请求重置。 |
| `{upstream_response_time}` | 内置反向代理或 FastCGI 接受上游交换，包含之后的连接、上传和重试等待。没有发起上游交换的本地响应、缓存命中等显示 `-`。 |

两者都截至本次访问日志对应的最终响应头提交，包含提交前的失败等待。后续流式正文传输、客户端接收和 WebSocket 会话时长不计入。生命周期日志缺少请求上下文时两项都显示 `-`。独立构造的 `AccessLog::from_request` 没有运行时计时数据，两个 `Option<Duration>` 字段均为 `None`。

- `access_log` 默认 `true`。日志变量 `{path}` 只保留当前目标的编码路径，不含查询串。若阶段回调改写了路径，日志使用改写后的值。`{uri}` 和 `{request_url}` 默认也省略查询串，后者包含协议和请求 Host。仅当 `[modules.http]` 显式设置 `access_log_include_query = true` 时，这两个字段才包含查询串，可能将令牌等敏感信息写入所有 info 输出。三个字段各自最多 1024 字节，按 UTF-8 边界截断，URL 的协议和 Host 也计入上限。`{http_host}` 和 `{http_method}` 分别限为 512 和 32 字节，过长时末尾保留 `...` 标志。建议把状态码、请求 ID 和客户端来源放在可变长度字段之前。
- worker 启动时根据日志模板选择要保留的字段。模板引用其他模块定义的变量时，HTTP 会保留全部访问字段供自定义 getter 读取，仍按相同规则移除查询串和限制长度。独立调用 `AccessLog::from_request` 始终使用默认策略。业务处理器可以读取含查询串的 `Request.uri`。
- `Request.client_ip` 和 `AccessLog.client_ip` 为本次请求用于限额的 IP，对应日志变量 `client_ip` 和 `remote_addr`。`Request.peer_addr`、`AccessLog.peer_addr` 和日志变量 `peer_addr` 使用解析 PROXY 后的连接对端，`remote_port` 使用其端口。`Request::local_addr()` 和 `AccessLog.local_addr` 对应 TCP 目的地址，日志用 `server_addr` 和 `server_port` 分别输出 IP 和端口。HTTP 转发头不改变这些值。处理器可以用 `transport_peer_addr()` 和 `transport_local_addr()` 查询实际套接字地址。请求头无法解析或未收齐时，客户端 IP 回退为对端 IP。`http_host` 是请求 Host。无 HTTP 上下文的生命周期日志为 `-`。日志在 HTTP 状态锁外渲染入队，不记录请求体。handled 表示已处理请求或已排队响应，不承诺客户端已收到完整响应。
- 请求头解析成功后，即使准入、上传校验或正文读取失败，访问日志仍按模板采集请求方法、Host 和 URI，查询串遵循同一脱敏规则。请求头尚未解析成功或缓冲预算不足以保留请求头时，仍可记录请求 ID、状态码、请求耗时和已知的连接信息。
- `request_id` 由系统时间戳、32 字节系统安全随机数和有界样本做 SHA-256，截取 128 位编码为 32 位小写十六进制。每次从前 1 KiB 随机选取最多 256 字节，HTTP/1 采样请求行和头部，HTTP/2 采样不含查询串的路径，HTTP/3 采样解析出的 URI，解析失败时样本可为空。请求体不参与。响应头和访问日志使用同一个 ID。随机源失败时，HTTP/1 关闭连接，HTTP/2 重置当前流，HTTP/3 拒绝请求，均不分派业务。请求 ID 用于关联日志，不能用作鉴权凭据。

## 内容处理

### 自定义 Handler 和流式传输

每个 worker 启动时为每个站点编译一次[路由表](src/router/virtual_host.rs)，再把[主机匹配器](src/router.rs)绑定到各监听。路由器通过 [`RouteHandlers`](src/handlers.rs) 绑定内联响应处理器、[`StaticFileHandler`](src/static_files.rs) 或 [`ReverseProxyHandler`](src/reverse_proxy.rs)。同一 worker 内引用同一个[命名上游组](#命名上游组)的路由共享调度和健康状态，各自的代理选项独立生效。内置和自定义处理器都实现 [`Handler`](src/types.rs)，沿用模块的 Host 白名单、路径校验、请求 ID、连接限额和超时策略。

HTTP/1.0、HTTP/1.1、HTTP/2 和 HTTP/3 都通过 [`HttpContext`](src/types.rs) 向处理器传递请求。每个请求独享一个上下文，包含解析后的 `ctx.request`、服务端生成的 `ctx.request_id` 和上传期间选定的处理器。响应头 `X-Request-Id` 和访问日志使用同一个 ID。客户端传来的同名请求头只能通过 `ctx.header("x-request-id")` 等请求头接口读取。连接复用、帧解析、头压缩和流量控制由各协议实现管理。

**自定义处理器迁移**　将 `Handler` 的请求参数、`BodySink::finish` 和 `Router::select` 的调用参数从 `&Request` 改为 `&HttpContext`。原有的 `ctx.path()`、`ctx.version`、`ctx.body` 等只读访问可以继续使用。调用只处理 HTTP 消息的函数时可传入 `&ctx.request`。独立调用 `v1::parser::parse_request` 仍得到包含 `Request` 的 `ParsedRequest`，直接调用路由器时可以用 `HttpContext::new(parsed.request, request_id)` 构造上下文。

上传请求在 `prepare_upload` 和 `validate_head` 阶段已经可以读取请求 ID。完成准入和请求头校验后，`begin_body` 和后续回调可以读取对端地址、客户端 IP 和可选的 TLS 信息。`ExchangeContext` 仍由同一 worker 的请求共享。

自行装配应用时，一个应用只注册一个名为 `http` 的实例。可用 `HttpModule::with_handler(Arc::new(MyHandler))` 将整个 HTTP 实例交给可安全跨 fork 继承的处理器。需要在 worker 创建资源时，使用 `HttpModule::with_handler_factory`。工厂在每个 worker 启动时接收 `&WorkerContext` 和 `&HttpConfig`。

要替换个别路由，在模块工厂内调用一次 `config.route_handlers_with_tls(&ctx.tls)` 以复用本代已校验的代理凭据，让 `Router::with_handler_factory` 的闭包复用这个工厂。下面的注册函数让配置中的 `GET /health` 返回当前 worker 的运行秒数。其余路由交给 `handlers.build(route)`，包括引用命名上游组的路由。

```rust
use aeg_maia::module::Registry;
use maia_module_http::{Handler, HttpContext, HttpModule, MatchType, Response, RouteConfig, Router};
use std::{sync::Arc, time::Instant};

struct Health(Instant);

impl Handler for Health {
    fn handle(&self, _ctx: &HttpContext) -> Response {
        Response {
            status: 200,
            headers: vec![],
            body: format!("uptime={}s\n", self.0.elapsed().as_secs())
                .into_bytes()
                .into(),
        }
    }
}

pub fn register_http(registry: &mut Registry) -> Result<(), String> {
    let module = HttpModule::with_handler_factory(|ctx, config| {
        let mut handlers = config.route_handlers_with_tls(&ctx.tls);
        let bind = |route: &RouteConfig| -> Result<Arc<dyn Handler>, String> {
            if route.match_type == MatchType::Exact
                && route.path == "/health"
                && route.method == "GET"
            {
                return Ok(Arc::new(Health(Instant::now())));
            }
            handlers.build(route)
        };
        Ok(Arc::new(Router::with_handler_factory(config, bind)?))
    });
    registry.register(Arc::new(module))
}
```

上例返回的 `Router` 会在 worker 启动时绑定到实际接入的监听。如果用中间件包装 `Router`，请把原 `HttpContext` 传给内部路由器，保留接入监听和站点匹配信息。独立调用 `Router::new` 得到的默认匹配器只使用模块顶层的 `routes` 和 `sites`。独立构建时，`config.route_handlers()` 和 `Router::new` 使用各自的 Core 上下文管理器，首次绑定上游时需要能读取凭据文件。`route.build_handler()` 仍可单独构建内联响应、静态文件、`fastcgi_pass`、`proxy_pass` 和 `proxy_backends` 路由。遇到 `proxy_upstream` 时，它会因缺少组配置而报错。自定义工厂可用 `config.site_for_route(route)` 查看所属站点。站点代理和命名上游请将工厂收到的原始路由引用传给 `handlers.build(route)`，以便绑定站点的上游和健康状态。使用独立监听路由或站点后，此方法会拒绝克隆、自行构造或来自另一份配置的代理路由，避免误用同名全局上游。如果自定义处理器包装了其他处理器，请转发 `Handler::on_worker_start`，让内部代理绑定 Host 策略和共享状态、注册探测，并让静态文件处理器初始化线程池。未绑定 worker 策略的代理会省略 `X-Forwarded-Host`。`Router` 会为每个不同的处理器实例调用一次该方法。

#### 从 Rust 查询 HTTP 配置

在 Worker 工厂中可直接使用传入的 `&HttpConfig`。在其他模块的配置检查中，可通过 `HttpConfig::parse(config.modules.get("http"))?` 解析同一份配置。以下方法来自 [HTTP 配置](src/config.rs)、[监听配置](src/config/listeners.rs)和[路由器](src/router.rs)。

| 接口 | 参数与返回值 | 使用说明 |
| --- | --- | --- |
| `HttpConfig::parse` | `(Option<&toml::Value>) -> Result<Self, String>` | 解析并校验 HTTP 模块表，传 `None` 使用默认配置。此步骤不做文件 I/O。启动前仍需运行装配应用的 `check -c`。 |
| `HttpConfig::has_listeners` | `(&self) -> bool` | 检查是否声明了任何监听，包括字符串和表形式的监听。 |
| `HttpConfig::enabled_versions` | `(&self) -> &[String]` | 读取模块默认版本列表。监听可单独覆盖版本。 |
| `HttpConfig::supports` | `(&self, &str) -> bool` | 检查是否有监听支持指定版本，如 `"v2"`。没有监听时检查模块默认版本。 |
| `HttpConfig::validate_cleartext_hosts` | `(&self, &str, &[String]) -> Result<(), String>` | 按版本逐一确认主机能通过某个明文监听的 Host 和站点选择。此方法不检查具体业务路由及公网可达性。 |
| `HttpConfig::connection_limit_for` | `(&self, IpAddr) -> usize` | 把 IPv4 映射地址还原为 IPv4 后查询限额，未命中例外时取 `max_connections_per_ip`，0 表示不限制该 IP。 |
| `HttpConfig::effective_keep_alive_timeout_ms` | `(&self) -> u64` | 获取持久连接等待下一次请求的毫秒数。未设置时取 `idle_timeout_ms`。 |
| `HttpConfig::effective_proxy_response_timeout_ms` | `(&self) -> u64` | 获取模块级代理响应等待毫秒数。未设置时取 `idle_timeout_ms`。路由仍可单独覆盖。 |

#### 直接创建处理器

需要独立构建处理器时，可以使用下列公开入口。要复用配置中的命名组、站点和本代 TLS 上下文，请沿用上面的 `handlers.build(route)`。

| 接口 | 参数 | 构造结果与约束 |
| --- | --- | --- |
| `StaticFileHandler::open` | `&Path` | 在 Unix 或 Windows 上打开并持有[静态根目录](src/static_files.rs)的句柄。目录无法打开时返回错误。 |
| `FastCgiHandler::new` | `&str, Option<&str>` | 校验[上游地址与脚本](src/reverse_proxy/fastcgi.rs)，此时不连接上游。地址用 `host:port` 或 Unix 上的 `unix:/绝对路径`，脚本使用应用主机的绝对文件名。 |
| `ProxyBackend::new` | `impl Into<String>` | 创建[节点配置](src/reverse_proxy/balance.rs)，默认权重 1，节点并发上限 256，继承组的 TLS 策略。 |
| `ReverseProxyHandler::from_authority` | `&str` | 构建[单节点代理](src/reverse_proxy.rs)，如 `"https://api.example.org"`。HTTPS 默认使用系统信任根。 |
| `ReverseProxyHandler::from_upstream` | `&str, Option<&ProxyTlsConfig>` | 指定单节点 TLS 策略。裸 `host:port` 传入策略后也会启用 TLS。 |
| `ReverseProxyHandler::from_backends` | `&[ProxyBackend], Option<&ProxyTlsConfig>, Option<&ProxyHealthConfig>` | 为 1 至 64 个地址互异、传输方式一致的节点建立平滑加权轮询组。节点 TLS 配置可覆盖组策略。健康检查设置 `path` 后启用主动 GET 探测。每 Worker 的整组并发默认上限为 512。 |
| `ReverseProxyHandler::from_backends_with_limit` | 同上，末尾追加 `max_in_flight: usize` | 显式指定每 Worker 的整组并发上限，取值 1 至 65536。各节点上限仍分别生效。 |

除 `ProxyBackend::new` 直接返回节点配置外，表中的构造函数均返回 `Result<Self, String>`。下面的两台上游在每个 Worker 内合计最多处理 80 个并发请求，任一节点最多处理 50 个。

```rust
use maia_module_http::{ProxyBackend, ReverseProxyHandler};

pub fn make_proxy() -> Result<ReverseProxyHandler, String> {
    let mut nodes = [
        ProxyBackend::new("127.0.0.1:9001"),
        ProxyBackend::new("127.0.0.1:9002"),
    ];
    for node in &mut nodes {
        node.max_in_flight = 50;
    }
    ReverseProxyHandler::from_backends_with_limit(&nodes, None, None, 80)
}
```

#### 选择请求和响应的处理方式

| 业务场景 | 接口与行为 |
| --- | --- |
| 小请求 | 实现 `Handler::handle(&HttpContext) -> Response`。默认使用 `BodyMode::Buffer`，缓冲请求体最多 1 MiB，缓冲响应体最多 64 KiB。 |
| 流式上传 | 在 `begin_body` 返回 `BodyMode::Stream`。每个请求独享一个 `BodySink`，通过 `chunk` 接收解码后的字节。全部正文和 trailers 验证成功后只调用一次 `finish`，由它返回最终响应。取消、超时或格式错误时直接释放 sink，持久化操作应在 `finish` 中提交。 |
| 忽略正文 | `BodyMode::Discard` 逐段校验和计数，完成后将空正文传给 `respond`。内联响应和静态文件处理器使用此模式。无正文请求直接进入 `respond`，默认调用 `handle`。 |
| 流式下载 | 覆盖 `respond` 或通过 `BodySink::finish` 返回 `StreamResponse::new(status, headers, length, reader).into()`。给定长度时发送 Content-Length，未知长度时 HTTP/1.1 使用 chunked，HTTP/1.0 发送完关闭连接，HTTP/2 用 `END_STREAM` 结束该流，HTTP/3 用 QUIC FIN 标记结束。HEAD 只发送头部。 |
| 需要等待读写就绪的处理器 | 上传期间在 `begin_body` 返回 `BodyMode::Exchange`。无正文或已完成上传的请求可返回 `Reply::Pending`。在最后一段正文之后、`complete = true` 之前，处理器可通过 `Exchange::trailers` 接收已校验的尾部字段。worker 调用 `Exchange::poll`，根据网络事件、文件线程通知或定时器唤醒并继续处理。该方法接收 `worker: &ExchangeContext`，可通过 `worker.connector` 和 `worker.resolver` 访问共享的连接器和解析器。 |

`max_body_bytes` 默认 65536，限制解码后的总字节数。流式上传、反向代理和丢弃模式可显式调高到 1 MiB 以上。每次读写按连接预算推进，响应端每次按需读取最多 8 KiB，发送完上一块才读取下一块。

三个 HTTP 版本的上传请求均通过 `Handler::prepare_upload` 校验并选定处理器，默认实现调用 `validate_head`。路由器将匹配结果保留到本次请求完成，不在正文处理期间重新匹配。

- HTTP/1 的非零定长请求和 chunked 请求，以及 HTTP/2 和 HTTP/3 在请求头之后仍开放的上传流，都会在接收正文前调用一次 `begin_body`。即使后续只收到结束标记，处理器也可以在此拒绝上传。请求头已标记流结束时跳过上传回调。
- 上传期间 `Wait` 和 `Yield` 暂停最低读速率计时。`body_timeout_ms` 到期统一返回 408，不触发 `upstream_timeout`。暂停期间若空闲期限先到，返回 504。处理器主动 `Yield` 时不会因此报告上游故障。请求收齐后，等待异步响应头使用 `idle_timeout_ms`，代理使用 `proxy_response_timeout_ms`，超时返回 504。自定义 `Exchange` 包装器要同时转发 `uses_proxy_timeouts()` 和 `proxy_response_timeout_ms()`，以保留路由的响应超时。
- 处理器提供的响应头先检查 64 项上限，再移除全部自定义 `X-Request-Id`。系统补齐响应头后再次校验数量和大小。无效的同步响应头返回 500，通过 `ExchangePoll::Ready` 返回的无效响应头返回 502。

HTTP/2 和 HTTP/3 的未知长度响应在用完流量控制额度时允许有界预读，以便在恰好读完正文时及时结束流。HTTP/3 在定长读取器从上游等待中唤醒时也允许预读，最多在流内暂存一个字节。HTTP/2 发送较短的定长同步响应时，若流控允许且当前批次连同帧头和正文不超过预留的 8 KiB，会在排入响应头的同一轮读取一次正文。HTTP/3 通过 `http3_coalesce_small_responses` 单独控制此行为。这两个版本的异步读取器仍等待单独调度。HTTP/1 在上游响应头之后已经收齐不超过 4 KiB 的定长正文且预算允许时，会合并写出。Linux 和 macOS 上的明文 HTTP/1 可以直接接管超过 4 KiB 的定长预读数据，连同响应头分片写出，之后复用这块空间接收余下正文。对于上游分块响应，解码器每次最多合并 64 段已缓冲的有效载荷，且不超过 8 KiB 或调用方提供的空间。已有数据可交付时，不再等待读取下一块。

#### 异步响应体的超时与缓冲提示

包装 [`Exchange`](src/types.rs) 时，除了转发 `poll`，还需保留底层响应体的超时标记和 HTTP/1 缓冲提示。

| 接口 | 参数或类型 | 使用约定 |
| --- | --- | --- |
| `Exchange::take_body_timeout` | `(&mut self) -> Option<Arc<AtomicBool>>` | 传输层接收 `ExchangePoll::Ready` 后取一次标记，默认 `None`。需要识别超时时，与读取器共享初值为 `false` 的标记。仅在等待读取器期间响应期限到达时，传输层才在释放读取器前以 `Release` 写入 `true`。客户端写阻塞、取消和停机均保持 `false`。 |
| `Exchange::poll_http1` | 在 `poll` 的参数后增加 `&mut Option<Http1BodyHint>` | 默认转调 `poll`。包装器要把该参数一并传入底层的 `poll_http1`。只转发 `poll` 时，上游分块响应仍按固定的 8 KiB 预留解码缓冲。 |
| `Http1BodyHint::Complete` | 无附加值 | 定长正文已全部缓冲。传输层可以在发送响应头前一次读完正文，短读会被视为失败。 |
| `Http1BodyHint::Grow` | `Arc<AtomicUsize>` | 读取器先写入扩容后需要保留的总容量，再返回 `io::ErrorKind::Interrupted`。传输层预留成功后再次调用读取器，此时才可扩容。预算不足时释放读取器。 |

普通 `BodySink` 在上传完成后返回最终响应。回调和 `Read` 数据源在 worker 上同步执行，应尽快返回。普通流式响应遇到读取错误（含 `WouldBlock`）或定长响应提前结束时，HTTP/1 关闭连接，HTTP/2 和 HTTP/3 重置该流。只有通过 `ExchangePoll::Ready` 交付的非阻塞读取器可以在注册唤醒后返回 `WouldBlock`，等待下一次就绪事件。

[完整流式示例](demos/streaming.rs) 在 worker 工厂中向模块顶层的 `config.routes` 追加两条路由，用 `Router::with_handler_factory` 绑定上传和下载处理器。`POST /count` 返回收到的字节数，`GET /bytes` 生成 2 MiB 正文。下面使用独立配置，让监听继承这两条顶层路由，并将上传上限设为 8 MiB。请先停止占用 8080 的示例服务，再从 Linux 仓库根目录运行。

```sh
mkdir -p target
cat > target/streaming.toml <<'TOML'
[modules.http]
listen = [{ address = "127.0.0.1:8080" }]
max_body_bytes = 8388608
TOML
cargo run --manifest-path modules/http/Cargo.toml --example streaming -- run -c target/streaming.toml
# 在另一个终端运行
head -c 2097152 /dev/zero | curl --http1.1 -H 'Expect: 100-continue' --data-binary @- http://localhost:8080/count
curl -fsS http://localhost:8080/bytes | wc -c
```

### 动态压缩与预压缩文件

在需要压缩的路由上配置 `compression`。三个开关都默认关闭，顶层路由和站点路由使用相同写法。HTTP/1、HTTP/2 和 HTTP/3 共用[编码协商](src/compression.rs)。WebSocket 路由不接受此配置。对同时包含机密信息和用户可控文本的响应，请保持动态压缩关闭。

```toml
[[modules.http.routes]]
path = "/api/catalog"
proxy_pass = "127.0.0.1:9000"
compression = { gzip = true, brotli = true, min_length = 1024 }

[[modules.http.routes]]
match_type = "prefix"
path = "/assets/"
static_root = "public"
compression = { precompressed = true, gzip = true, brotli = true }
```

| 路由字段 | 默认值 | 行为 |
| --- | --- | --- |
| `compression.gzip` | `false` | 允许动态 gzip 压缩 |
| `compression.brotli` | `false` | 允许动态 Brotli 压缩，响应编码为 `br` |
| `compression.min_length` | `1024` | 动态压缩的最小原文长度，单位为字节。0 允许任意非空正文。长度未知时直接流式编码 |
| `compression.precompressed` | `false` | 仅用于 `static_root`。协商同目录的 `.br` 和 `.gz` 文件，可独立开启，不受动态压缩开关及长度门槛限制 |

例如，浏览器请求 `/assets/app.js`，发送 `Accept-Encoding: br, gzip;q=0.8`。启用上面的静态路由后，Maia 先打开 `public/assets/app.js`。优先使用 `app.js.br`，若不可用且原文符合条件，则动态生成 Brotli。若无法提供 Brotli，再按同样顺序尝试 gzip。只需要预压缩文件时，写 `compression = { precompressed = true }` 即可。

- **协商与缓存**　按 [Accept-Encoding 权重](https://www.rfc-editor.org/rfc/rfc9110.html#section-12.5.3)选择，权重相同时优先 Brotli。同一编码的显式设置优先于 `*`，`q=0` 表示禁用。省略请求头或值为空时使用原文。客户端明确拒绝原文且无法提供可接受的表示时返回 406。响应合并 `Vary: Accept-Encoding`，启用[路由缓存](#路由响应缓存)后按请求头区分各版本。
- **预压缩文件**　原文件必须可公开读取。压缩文件须通过相同的目录和文件检查、非空且修改时间不早于原文件。按原文件名确定媒体类型，长度、强 ETag、修改时间和范围偏移均取自所选文件。服务端直接发送文件字节，不解压核对内容。请在发布时从同一版本生成并校验各文件，使用原子替换。
- **动态压缩**　适用于文本、JSON、XML、SVG、JavaScript、WebAssembly 和 NDJSON 等类型。跳过事件流、gRPC、已编码响应、范围请求、部分内容以及带 `Cache-Control: no-transform` 的请求或响应。已设置的 `Content-Encoding` 由原处理器或上游负责。动态编码将强 ETag 改为弱标签，移除原文摘要和 `Accept-Ranges`。文件的范围请求可使用协商后的预压缩文件，否则按原文件处理。
- **正文与预算**　内联正文按需生成，每个 worker 每条路由最多共享两份压缩结果。缓冲响应使用编码后的长度。动态压缩流一次最多读取 8 KiB 原文，HTTP/1.1 用 chunked，HTTP/1.0 以关闭连接结束，HTTP/2 和 HTTP/3 使用各自的流结束标记。HEAD 不发送正文，动态流的 HEAD 省略长度。每个正在编码的流在源缓冲之外，按 gzip 384 KiB、Brotli 128 KiB 预留 `max_buffer_bytes` 额度。预压缩文件不使用编码器，仍可使用普通文件的原生发送路径。
- **处理器**　`Router::new` 和 `Router::with_handler_factory` 为内联、代理和自定义处理器绑定动态压缩。静态文件处理器在判断条件和范围之前完成协商。直接构建非文件处理器或由阶段模块提前返回的响应不经过这层路由处理。

可用以下命令检查已发布的三个版本。每次只请求一种编码，可从返回头核对 `Content-Encoding`、`Vary` 和 `ETag`。

```sh
for coding in br gzip identity; do
  curl -fsS -D - -o /dev/null -H "Accept-Encoding: $coding" http://127.0.0.1:8080/assets/app.js
done
```

### 路由响应缓存

在需要缓存的 `GET` 路由里加 `cache = {}` 即可使用默认值。省略 `cache` 时关闭。HTTP/1、HTTP/2 和 HTTP/3 都支持静态文件、反代、内联响应和通过 `Router::with_handler_factory` 绑定的自定义路由。直接调用 `route.build_handler()` 或替换整个路由器时不会自动添加这一层。

**只对公开且可在用户间共享的内容启用。** 命中时仍检查 Host、路径和准入限制，但会跳过文件查找、上游访问和业务处理器。不要用于按客户端 IP、登录状态或其他身份信息返回不同内容的接口。下面分别缓存静态目录和一个公开接口。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/assets/"
static_root = "public"
cache = { ttl_secs = 60, max_entries = 1024, max_bytes = 8388608, max_object_bytes = 262144 }

[[modules.http.routes]]
path = "/catalog"
proxy_pass = "127.0.0.1:9000"
[modules.http.routes.cache]
ttl_secs = 10
coalesce = true
coalesce_timeout_ms = 1000
stale_if_error_secs = 60
stale_while_revalidate_secs = 5
purge = true
disk_path = "/var/cache/maia/catalog"
disk_max_bytes = 268435456
```

| 路由内的字段 | 默认值 | 作用 |
| --- | ---: | --- |
| `cache.ttl_secs` | 60 | 最长新鲜时间，1 到 604800 秒。命中不续期 |
| `cache.max_entries` | 1024 | 可命中条目上限，1 到 65536。在途填充也占名额，满额时允许暂存一个替换候选，仍受字节预算限制 |
| `cache.max_bytes` | 8388608 | 每条路由、每个 worker 独立的字节预算，1 到 `isize::MAX` |
| `cache.max_object_bytes` | 65536 | 单份正文上限，1 到 16777216 字节，不能超过 `max_bytes` |
| `cache.coalesce` | false | 共享映射内各 worker 对同一键的并发 GET 等待首个请求完成填充 |
| `cache.coalesce_timeout_ms` | 1000 | 等待上限，1 到 86400000 毫秒。超时后独立回源 |
| `cache.stale_if_error_secs` | 0 | 过期后允许回源失败时回退的秒数，0 到 604800 |
| `cache.stale_while_revalidate_secs` | 0 | 过期后可立即返回旧副本并异步更新的秒数，0 到 604800 |
| `cache.purge` | false | 为此路由增加仅限本机的 `PURGE` 方法 |
| `cache.disk_path` | 未设置 | 可选的二级缓存目录，省略时只使用内存 |
| `cache.disk_max_bytes` | 268435456 | 目录内已发布文件的总字节预算，必须为正数 |

#### 复用和失效

- 仅存完整的无请求体 GET 的 200 响应。隐式 HEAD 可命中 GET，独立配置的 HEAD 走自己的处理器。命中响应带 `Age`，每次生成新的 `X-Request-Id`。独立配置路由时，缓存和失效操作按监听隔离。缓存键及失效目标区分明文和 TLS、Host（忽略大小写，保留端口）、当前 `Request.uri` 中的编码路径与查询串。缓存键还区分 `Accept`、`Accept-Encoding`、`Accept-Language`、`Origin`、`User-Agent` 等[受支持的请求头](src/cache.rs)。每个 worker 的内存缓存对同一目标最多保留 32 种表示。未开启压缩且未配置 `Vary` 的内置静态文件处理器对这些请求头返回相同的内容，复用同一份缓存。反代和自定义处理器保留请求头区分。
- 带 Cookie、授权、范围、条件、缓存指令或未识别请求头的请求直接访问原处理器，不读取或更新缓存。含 `private`、`no-store`、`no-cache`、`Set-Cookie` 等的响应不入缓存。`Vary` 只接受 `Accept`、`Accept-Encoding`、`Accept-Language`。响应的 `s-maxage`、`max-age`、`Expires` 依次优先，扣除已消耗的时间后还受本地 TTL 限制。缺少这些指令时使用配置 TTL。默认过期后重新取完整响应。
- 内置路由器上的 POST、PUT、DELETE 等写请求得到 2xx 或 3xx 后，**共用映射的所有 worker** 的目标版本同时失效，包括各请求头变体、过期副本、在途填充和磁盘副本。其他 worker 在查找、接收响应头、发布正文和过期回退时核对[共享计数器](src/cache/shared.rs)。同槽的其他目标可能多一次未命中。已开始发给客户端的响应可以继续完成。上游提前发出 2xx 且继续双向传输时，响应结束或取消会再次失效。旧 worker 即使未配置该目标的缓存，也会发布写入失效。独立 master 和其他机器之间不共享计数。
- reload 期间，旧 worker 在排空时完成的写请求仍会使同一监听端点上的新缓存失效，包括默认路由与独立路由互换、同地址的 TCP 与 UDP 监听拆分或合并。继承默认路由的监听继续共用缓存。只有一个计数器的路由直接读取该计数器。需要核对多个计数器的路由在发布时记录目标的变更通知。未过期的内存副本只要通知值未变即可复用，通知变化后重新核对本路由的计数器。详见[共享内存](../../docs/shared-memory.md)。
- 静态文件命中时不重新检查源文件。替换文件后，可从本机发送 `curl -i -X PURGE -H 'Host: edge.test' http://127.0.0.1:8080/catalog`。协议、Host（含端口）、编码路径和查询串须与目标一致。独立配置路由时，须向缓存该响应的监听发送请求。成功返回 204，即使条目已不存在。实际套接字对端、应用 PROXY 头后的来源地址和最终客户端地址都必须是回环地址，否则返回 403。配置了 `cache.purge` 的路由组不能再声明同名方法。前置代理应拒绝外部 PURGE，尤其是通过本机代理转发时。

#### 回源与过期策略

- 启用合并后，首个 GET 在读取磁盘或请求源站前登记。其他请求异步等待，共享完整可缓存的结果。首个请求取消、填充过期、拒存、等待超时或资源不足时，等待者可以独立回源。磁盘读取和合并等待分别受各自的时限约束，等待结束后需要回源时，从开始回源起计算响应头超时。每条路由每个 worker 最多登记 `min(max_entries, 1024)` 个键，每个键最多 256 个等待者。每个 worker 只有第一个等待者需要每 4 ms 复查一次共享目录。同一 worker 的其他请求通过本地唤醒通知恢复。登记包含 worker 的槽位、启动序号、租期和唯一令牌。确认持有者退出或租期结束后，其他 worker 可以接手。旧持有者的迟到响应仍可返回原请求，但不能释放新登记或覆盖接手者的缓存。没有取得登记的独立回源请求也不回填。
- 两个过期窗口都从新鲜期结束时起算。后台刷新窗口内先返回带实际 `Age` 的旧副本，首个 GET 触发一次完整回源。同一 worker 对相同键同时只刷新一次，启用合并时跨 worker 协调刷新。完整响应到达后才替换旧值。窗口结束后先回源，仍在错误回退窗口内时，收到 500、502、503、504 或响应头超时可返回旧副本。已发送响应头后发生的正文错误不会切换内容。
- 源站的 `stale-if-error` 和 `stale-while-revalidate` 可以缩短对应窗口。含 `must-revalidate`、`proxy-revalidate` 或 `s-maxage` 的响应禁止过期复用。开启过期复用的路由回源收到 404、410 或源站撤销共享许可时，所有 worker 停用该目标的旧副本。即使收到该响应的 worker 没有本地副本，或请求为隐式 HEAD，也会通知其他 worker。没有任一过期策略时到期即停止复用。
- 后台刷新复用原 worker 的连接和文件服务，每个 worker 最多 8 个任务，每个任务每轮读取至多 32 KiB。每个任务占一个空闲流记录，保留的请求和回源缓冲受 `max_buffer_bytes` 限制。采用代理响应超时并限制在 30 秒以内。资源不足时跳过本次刷新，worker 排空时取消在途任务。

#### 存储与回收

- 每个 worker 优先查询本地 LRU。内存缓存把一部分完整响应写入 `http::cache_hot` 环形区。启用合并时，其他 worker 可直接复用相同键的完整响应。未启用合并时，同代内存缓存仍独立，reload 后可从共享区恢复仍然新鲜的副本。旧记录被覆盖、单个响应放不下或目录探测的 8 个槽都在使用时，允许独立回源。大对象可启用磁盘缓存，首个请求的登记保留到异步写盘完成。
- 共享区和磁盘用同一套键。监听端点和 TLS、PROXY 配置、站点、路由、实际引用的上游、允许的 Host、可信代理及处理阶段配置共同决定命名空间。只调整 worker 数量或路由顺序不会使已有响应失效。reload 和保留映射的兼容升级复用匹配的命名空间，完整重启使用新命名空间。启动工作目录也参与命名空间计算，以区分相对路径指向的不同文件。只替换同路径静态文件、证书内容或自定义处理器代码时，配置指纹不会改变。若响应内容或适用对象发生变化，应在切换前发送 PURGE 或等待缓存过期。
- 磁盘目录应为 worker 可读写的独立私有目录，放在静态服务根目录之外。磁盘只接收通过内存准入的完整对象。内联正文由进程内的路由直接持有，不写入共享缓存区或磁盘。磁盘命中保留原年龄和过期时间。失效立即阻止旧文件命中，文件在到期或容量淘汰时删除。
- 每个 worker 的磁盘路由共用一个 I/O 线程，队列最多 32 个任务，在途记录预算 64 MiB。磁盘读等待上限 250 毫秒。目录不可写、队列满、文件损坏或读取超时均可继续使用内存和源站。目录按预算和对象上限分成至多 256 个分片，每片最多 256 个文件。按最早过期顺序淘汰，写入时及每 30 秒清理过期文件和遗留临时文件。原子替换期间每个正在写入的分片可额外占用一个临时文件。目录元数据和文件系统块对齐另计。
- 同一目录使用一套分片数和额度，配置不同的路由应使用独立目录。重载改变分片布局时，新一代 worker 在首次写入或定期清理时先按新额度清理所有旧分片。遇到锁占用或 I/O 错误时跳过本次写入。切换成功后，旧代不能再按旧布局写入或清理。
- `max_bytes` 计入正文、键、响应头、填充容量和对索引、分配开销的保守估算。内置内联正文已由路由持有，所有协议共用该分配，每个键只追加元数据。路由预算无法精确预测进程 RSS。估算总用量时要考虑启用缓存的路由数、worker 数和重载期间的新旧进程。正文与元数据之和超出预算时仍正常返回原响应。
- 每个 worker 按路由维护 LRU 顺序。索引槽按需增长，移除条目后供后续填充复用。路由清空时释放扩容的槽数组。64 位平台上，使用默认上限 1,024 条时，每条路由的槽数组最多约 16 KiB。上限设为 65,536 条时，峰值容量对应约 1 MiB，条目减少后可能暂时保留。
- 已收齐的缓冲响应可以按最近最少使用顺序替换旧条目。每次检查至多 32 个候选，无法腾出足够容量时保留原有条目。流式响应只用剩余字节暂存，已知长度先预留，未知长度按收到的数据增长。未开启合并时其他请求不等待填充。空间不足时跳过本次缓存。建议为正在传输的对象预留足够的字节预算，尤其是大文件。流式替换要等数据收齐才生效，超限、中断和截断不会挤走旧条目。被慢读者引用的条目在最后一次读取结束后才释放预算。
- 每条有活动条目的路由至多使用一个 worker 定时器，分批回收已过期的条目和未完成的副本。写入失效会取消本地在途填充，其他 worker 在核对版本或到期时回收。
- HTTP/1 命中可以直接发送缓存中的共享字节。明文静态文件在确认可填充后才切换到文件线程读取，拒存时保留原生发送路径。未配置磁盘缓存时，Linux 明文 HTTP/1 对符合条件且至少 128 KiB 的文件使用匿名内存文件保存快照，封存后可用 `sendfile` 发送。每个进程最多占用 128 个此类描述符，同时限制在描述符软上限的 1/16 以内。无法创建快照时保留原文件发送。快照数据计入缓存预算，查看内存时还需考虑内核共享内存页。

### 静态文件服务

只有设置了 `static_root` 的路由才启用文件服务。每条路由可指定独立目录。`[modules.http]` 顶层不接受此字段。要公开 `public/images/` 下的文件，请先创建该目录，然后加入以下路由。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/images/"
static_root = "public"
headers = { "Cache-Control" = "public, max-age=3600" }
```

- 文件处理器将**完整的规范化路径**拼接到根目录下，保留匹配前缀。`GET /images/a.png?v=1` 读取 `public/images/a.png`，`GET /images/` 读取 `public/images/index.html`。即使存在 `public/a.png`，这条路由也不会处理 `/a.png`。只有匹配到文件处理器时才查找文件，找不到时直接返回 404。
- 只允许 `GET`（默认）和 `HEAD`，`status` 必须为 200，`body` 必须为空。可省略这三个字段。原文件和预压缩文件按打开时的长度流式发送，HEAD 保留 Content-Length 并省略正文。动态压缩流的长度规则见[动态压缩与预压缩文件](#动态压缩与预压缩文件)。
- 成功响应默认按扩展名设置 `Content-Type`，未知类型使用 `application/octet-stream`，并附上 `X-Content-Type-Options: nosniff`。路由的 `headers` 可以覆盖这两项，另可配置最多 54 个响应头，开启压缩后最多 52 个。`Accept-Ranges`、`Content-Range`、`ETag` 和 `Last-Modified` 由文件处理器生成，静态路由不能手动设置这四项。

#### 断点续传与条件请求

HTTP/1、HTTP/2 和 HTTP/3 的静态文件路由自动支持单段字节范围。下表适用于原文件或协商选中的预压缩文件。首次下载时保存响应中的 `ETag`。例如，已保存前 1024 字节后，用下列请求继续下载，其中 `If-Range` 的值要替换为原响应的完整 ETag，保留双引号。

```http
GET /images/a.png HTTP/1.1
Host: example.com
Range: bytes=1024-
If-Range: "3d665aae188f63dd0afdc91318e76172"
```

只在收到 **206** 且 `Content-Range` 起点与本地长度一致时追加数据。收到 **200** 时用完整正文替换本地文件。文件的 ETag 根据已打开句柄的文件标识、长度和高精度时间生成，无需通读文件。发布新版本时请原子替换文件，避免原地改写。跨主机的相同内容可能具有不同的 ETag。

| 请求 | 静态文件响应 |
| --- | --- |
| 普通 GET 或 HEAD | 200，带 `Accept-Ranges: bytes`、`ETag` 和秒级 `Last-Modified`。HEAD 忽略 Range，不读正文 |
| GET 带 `bytes=10-19`、`bytes=10-` 或 `bytes=-10` | 206，分别返回第 10 至 19 字节（从 0 计）、偏移 10 至末尾或最后 10 字节。结束位置截到文件末尾。`Content-Range` 给出实际范围和文件总长，`Content-Length` 为本次长度 |
| 起点越界、后缀长度为 0 或对空文件请求范围 | 416，带 `Content-Range: bytes */总长`，无正文 |
| 格式错误、未知单位、重复或多段 Range | 忽略范围，按完整请求处理 |
| `If-Range` 与 Range 同时出现 | 只在强 ETag 完全匹配时处理范围。日期无法排除同秒替换，和弱标签、失配标签一样回退到完整 200 |
| `If-None-Match` 或 `If-Modified-Since` | GET 和 HEAD 先检查 ETag，支持 `*`、列表和弱比较。没有 `If-None-Match` 时才比较修改日期。未修改返回 304，保留校验与缓存字段，不发送正文 |
| `If-Match` 或 `If-Unmodified-Since` | 优先于上述条件，前者按强标签比较并优先于后者。失败返回 412 |

[条件请求优先于范围请求](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.2.2)。例如，`If-None-Match` 命中时即使范围越界也返回 304。带范围或条件的请求绕过[路由响应缓存](#路由响应缓存)，按本次打开的文件判断。412 和 416 返回 `Cache-Control: no-store`。内联响应和反向代理不启用文件处理器的这些规则。

#### 文件查找与发送

- 文件服务支持 Unix 和 Windows。Windows 从打开的根目录句柄逐段查找，拒绝重解析点、备用数据流及短文件名别名。相对路径以启动工作目录为基准。`check` 校验配置，worker 启动时按路由打开根目录，打开失败会导致该 worker 启动失败。处理器从根目录描述符逐段打开普通文件，拒绝隐藏路径、符号链接和特殊文件，不提供目录列表。打开后检查文件描述符，硬链接计数不为 1 的文件返回 404。
- 每个启用文件服务的 worker 都有两个文件线程，供该 worker 上的所有静态路由共享。首次读取、常规文件查找和大文件发送由文件线程负责。符合下述条件的 Linux 热小文件可由 HTTP worker 直接发送。`StaticFileHandler::respond` 对合法路径返回 `Reply::Pending`。每个 worker 最多同时保留 128 个文件任务或正在发送的文件流。另有最多 384 个请求可按到达顺序等候名额，等候时不打开文件、不分配正文，取消时移出队列或转交名额。等候沿用原响应头超时，等候队列也满时返回 503。HEAD 不读正文。
- Linux 明文 HTTP/1 对未开启压缩且不带范围或条件头的 GET，在本地 ext 系列、XFS、Btrfs、tmpfs 上可直接发送 1 B 至 8 KiB 的热文件。要求内核允许 `openat2(RESOLVE_CACHED)`，配置预算每连接至少 32 KiB。每个 worker 最多保留 64 条热文件提示。首次完整读取后有效期为 1 秒。提示生效满半秒后，若单次发送完整文件且记录未变化、未过期，可续期。每次请求都从根目录重新打开并校验文件身份、时间、类型和链接数。路径超过 8 段、跨挂载、文件已变化、需要响应缓存填充或查找无法立即完成时，仍交给文件线程。
- 热文件响应头用 `MSG_MORE` 提示紧接着有正文，同一轮通过 `sendfile` 发送，短写按实际进度计入 32 KiB 读写预算。写阻塞等待套接字就绪。记录过期时后续发送改交文件池，内核不支持时从同一文件当前偏移分块读取。近期读过的页仍可能被回收，缺页可能暂时阻塞 worker。发布文件时应原子替换，避免原地修改。见 [bj-02 小文件 sendfile 对照](../../docs/http-static.md#http-static-bj-sendfile)和[截止积压复测](../../docs/http-static.md#http-static-bj-deadline)。
- Linux 和 macOS 明文 HTTP/1 未走上述路径的 GET，选定正文长度为 1 B 至 1 KiB 时可在查找时读完正文。要求配置预算每连接至少 32 KiB，且连接已有 2 KiB 可复用额度或可用缓冲充足。查找任务按最多 1 KiB 正文记账。完成后 HTTP/1 接管同一块内存，与响应头一起向量写出，短写从原偏移继续。Linux 上，同一个 worker 的多个完成通知在读取前只写一次 `eventfd`。见 [bj-02 静态文件优化与 Nginx 对照](../../docs/http-static.md#http-static-bj-optimized)。
- Linux 和 macOS 的明文 HTTP/1 对选定正文长度至少 64 KiB 且无需填充缓存的文件自动使用原生 `sendfile`。响应头发送完毕后，每次在文件线程上提交至多 256 KiB，同一连接只保留一个任务。短写按实际发送字节推进，套接字不可写时等待写就绪。文件系统不支持时，从已校验的同一文件句柄和当前偏移回退到普通块读取。遇到文件提前结束或不可恢复的读写错误时关闭连接。发布新版本请先写新文件，再原子替换路径，避免原地改写客户端仍在接收的数据。macOS 仅支持库和独立传输测试，完整多进程运行时支持 Linux 和 Windows。
- 其余文件、TLS、HTTP/2、HTTP/3 及其他平台使用文件线程池分块读取。GET 按实际读取块容量计入缓冲预算。普通块最多 8 KiB，且不超过配置预算的一半。选定正文长度达到 64 KiB 时，若共享缓冲余量至少为 128 KiB 且有大块名额，则改用 64 KiB 块。每个 worker 的大块名额为 `max_buffer_bytes / 8 / workers / 65536` 向下取整。名额用完、共享表忙或余量不足时沿用普通块。余量检查只提供选择块大小的依据，并发请求仍可能在最终记账时耗尽预算。
- Windows 明文 HTTP/1 直接从文件线程池返回的块写入套接字，与同一轮的其他读写共用 32 KiB 限额。短写后保留未发送部分，整块发送完才提交下一次读取。TLS、HTTP/2 和 HTTP/3 仍通过原有读取器传输。
- 使用仅含公开文件的本地目录，禁止不可信用户写入。目录索引和编码别名可能指向同一文件，例如 `/pub:one/` 与 `/pub%3Aone/index.html`。精确路由仅约束匹配的 URI，受限资源应移出公开根目录，并在最终资源上统一授权。链接计数检查不能替代目录权限。取消请求可以释放排队的读取数据，已经进入内核的文件操作需要等待返回。慢存储可能占满文件线程或延长停机时间。

## FastCGI 与 PHP-FPM

[FastCgiHandler](src/reverse_proxy/fastcgi.rs) 把 HTTP/1、HTTP/2 和 HTTP/3 请求交给 [FastCGI v1 Responder](https://fastcgi-archives.github.io/FastCGI_Specification.html)。PHP-FPM 由外部服务管理。下面两条路由把 `/app/` 下的 GET、HEAD 和 POST 请求交给同一个入口脚本。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/app/"
method = "GET"
fastcgi_pass = "unix:/run/php/php-fpm.sock"
fastcgi_script = "/srv/app/public/index.php"

[[modules.http.routes]]
match_type = "prefix"
path = "/app/"
method = "POST"
fastcgi_pass = "unix:/run/php/php-fpm.sock"
fastcgi_script = "/srv/app/public/index.php"
```

- `fastcgi_pass` 要与应用的监听地址一致。Unix 系统可使用文件系统套接字，worker 需要连接权限。TCP 可写成 `127.0.0.1:9000`、`[::1]:9000` 或 `php-fpm:9000`。每个请求独占一条明文连接，完成或取消后关闭。FastCGI 路由不使用 HTTP 上游组、连接池、TLS 或 WebSocket 选项。
- `fastcgi_script` 是应用进程可见的绝对文件名。使用 PHP-FPM 时请指定该字段，其他不依赖文件名的应用可省略。Maia 将它原样写入 `SCRIPT_FILENAME`，从文件名和父目录生成 `SCRIPT_NAME` 和 `DOCUMENT_ROOT`。请求路径、正则捕获和查询参数都不会改变执行文件。配置检查不连接上游，也不读取脚本。
- 例如请求 `/app/orders?id=42` 时，应用收到 `REQUEST_URI=/app/orders?id=42`、`QUERY_STRING=id=42`、`SCRIPT_NAME=/index.php`。其他 [CGI 参数](https://www.rfc-editor.org/rfc/rfc3875.html#section-4.1)包括请求方法、HTTP 版本、Host、有效客户端地址、HTTPS 标志和正文类型。`REMOTE_ADDR` 取有效客户端 IP，`REMOTE_PORT` 取连接来源端口。`SERVER_ADDR` 取可用的 TCP 目的 IP。PROXY 头提供目的地址时，`SERVER_PORT` 取其端口，否则取 Host 中的端口，缺省时按 HTTP 或 HTTPS 使用 80 或 443。普通请求头转换为 `HTTP_*`，过滤逐跳头、含下划线的别名、客户端转发头和 `Proxy`，并使用 Maia 生成的请求 ID。
- 定长上传按批发送 `STDIN`。分块请求和未声明长度的 HTTP/2、HTTP/3 上传先缓冲，再设置 `CONTENT_LENGTH`，受 `max_body_bytes` 和 1 MiB 两个上限约束。客户端 trailers 经校验后丢弃。应用可以在定长上传结束前开始返回响应正文，包括错误响应。只要响应尚未结束且应用仍在接收数据，Maia 就会继续转发上传内容。
- 响应按流转发。支持 `Status`、`Content-Length` 和多条 `Set-Cookie`。省略 `Status` 时默认 200，带 `Location` 时默认 302。`STDERR` 不写入客户端响应。应用日志应在应用侧收集。
- 共用 worker 的 `proxy_max_in_flight`、描述符和 HTTP 缓冲预算。等待上游响应沿用 [proxy_response_timeout_ms](#上游响应超时)。发送响应头前，上游连接失败或协议错误返回 502，资源不足返回 503，超时返回 504。发送响应头后遇到错误会中止当前响应。

## 反向代理

[路由级代理配置](#路由级代理配置) · [上游 HTTP 版本](#上游-http-版本) · [缓存与上游时序](#缓存和上游请求时序) · [WebSocket](#websocket-反向代理) · [命名上游组](#命名上游组) · [负载均衡和健康检查](#负载均衡和健康检查) · [TLS](#上游-tls) · [转发规则](#请求与响应转发) · [超时](#上游响应超时) · [并发](#上游并发与文件描述符) · [连接池](#上游连接池)

在 `[[modules.http.routes]]` 中选择一种代理目标。已有的单节点和内联多节点配置可继续使用。

| 路由字段 | 适用场景 | 策略配置 |
| --- | --- | --- |
| `proxy_pass` | 一个 HTTP、HTTPS 地址或 Unix 套接字 | 路由的 `proxy_tls`、`proxy_health` |
| `proxy_backends` | 一条路由独享一组节点 | 路由的 `proxy_balance`、`proxy_tls`、`proxy_health` |
| `proxy_upstream` | 多条路径或方法共用一个[命名上游组](#命名上游组) | 组的 `balance`、`tls`、`health` |

下面两条路由把 `/api/` 下的 GET、HEAD 和 POST 请求发往本机 9000 端口。仅配置 GET 时，HEAD 会复用该处理器，POST 则返回 405。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/api/"
method = "GET"
proxy_pass = "localhost:9000"

[[modules.http.routes]]
match_type = "prefix"
path = "/api/"
method = "POST"
proxy_pass = "localhost:9000"
```

`proxy_pass` 接受 ASCII 域名、IPv4 或带方括号的 IPv6 地址。可以写 `http://api.example.com` 或 `https://api.example.com`，默认端口分别为 80 和 443。省略协议时必须指定非零端口，例如 `localhost:9000`、`127.0.0.1:9000` 或 `[::1]:9000`，默认使用明文 HTTP。网络地址不接受路径、查询串或用户信息。同一条路由不能同时配置 `static_root`、自定义 `status`、`body` 或 `headers`。

在 Unix 系统上，`proxy_pass` 和节点的 `address` 还接受 `unix:/绝对路径`。例如，下面的路由通过 [Core 的非阻塞连接接口](../../README.md#worker-的主动连接与域名解析)访问本机应用，worker 需要连接该文件的权限。

```toml
[[modules.http.routes]]
path = "/local"
proxy_pass = "unix:/run/app.sock"
```

Unix 上游支持明文 HTTP/1.1 和 HTTP/2。普通请求、WebSocket 代理和健康检查默认用 `localhost` 作为上游 Host 或 `:authority`。连接池按套接字路径和 `proxy_host` 隔离。配置检查会拒绝 Unix 上游的 TLS 和 HTTP/3 选项。

自定义路由工厂可用 `ReverseProxyHandler::from_authority("https://api.example.com")?` 创建处理器。需要指定证书名称或 CA 时调用 `ReverseProxyHandler::from_upstream(peer, Some(&policy))?`，其中 `policy` 为 [`ProxyTlsConfig`](src/reverse_proxy/tls.rs)。已有 `RemoteEndpoint` 时可用 `ReverseProxyHandler::new(upstream)` 创建明文 HTTP 处理器。

### 路由级代理配置

以下选项可用于全局和站点内的 `proxy_pass`、`proxy_backends`、`proxy_upstream` 路由。它们也作用于 WebSocket 的上游握手。省略时沿用原有行为。要修改返回给客户端的字段，见[客户端响应头](#客户端响应头)。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/api/"
proxy_pass = "127.0.0.1:9000"
proxy_connect_timeout_ms = 1500
proxy_response_timeout_ms = 10000
proxy_host = "api.internal.test:9000"
proxy_set_headers = { X-Service = "catalog" }
proxy_add_headers = { X-Tag = "edge" }
proxy_remove_headers = ["X-Debug", "X-Internal-Token"]
```

| 路由字段 | 转发行为 |
| --- | --- |
| `proxy_connect_timeout_ms` | 显式设置时，DNS、建连、TLS 或 QUIC 握手和故障转移共享该总时限。节点自身的握手时限仍生效。省略时沿用 5 秒建连预算，HTTPS 额外计入组内最长的握手时限。 |
| `proxy_response_timeout_ms` | 覆盖模块的[上游响应超时](#上游响应超时)，分别限制最终响应头和每次等待后续正文的时间。 |
| `proxy_host` | 将指定值原样写入 HTTP/1.1 的 `Host` 或 HTTP/2、HTTP/3 的 `:authority`。可用 ASCII 域名、IPv4 或带方括号的 IPv6，可带非零端口，最长 260 字节。省略端口时不会补上节点端口。 |
| `proxy_set_headers` | 移除入站请求中同名字段的全部值，再写入配置的值。原来没有该字段时直接新增。 |
| `proxy_add_headers` | 保留已有值，追加一条同名字段。适合允许重复的字段。 |
| `proxy_remove_headers` | 按名称列表删除同名字段的全部值。 |

两个超时的范围均为 1 到 86400000 毫秒。响应头计时从请求收齐开始，包含剩余的建连和发送时间。两个期限重叠时先到者生效。WebSocket 握手成功后按会话的空闲和帧读写期限处理。

- `proxy_host` 不改变 DNS、连接地址、TLS 的 SNI 和证书校验名称。不同的 `proxy_host` 使用独立的连接池条目。主动健康检查继续使用节点自己的 Host 和探测时限，不附带路由的请求头。
- 请求头名称忽略大小写，同一个名称只能配置一次。值是固定字符串，空字符串表示发送空值。Maia 先校验入站请求并过滤逐跳字段，再写入路由配置的值。改动只作用于上游请求头，入站路由、负载均衡键、日志、`X-Forwarded-Host` 及请求尾部仍使用原有规则。
- 配置检查会拒绝非法名称、换行、首尾空格或制表符，以及 `Host`、`Content-Length`、逐跳头、`Expect`、`X-Request-Id` 和[由代理管理的转发头](src/reverse_proxy/request.rs)。WebSocket 路由还保留 `Origin` 和 `Sec-WebSocket-*`。
- 增删改合计最多 64 项，按每项名称和值的字节数加 32 计算，合计最多 64 KiB。应用规则后，普通转发字段超过 64 项或完整上游请求头超过 64 KiB 时返回 431。
- 缓存查找和压缩协商基于入站请求。路由写入 `Authorization`、`Cookie`、`Cache-Control`、`Pragma`、`Range` 或 `If-*` 时，不填充响应缓存。覆盖 `Accept-Encoding` 前请确认客户端能处理上游返回的编码。

### 上游 HTTP 版本

在代理**路由**上用 `proxy_http_version` 选择上游协议，适用于 `proxy_pass`、`proxy_backends` 和 `proxy_upstream`。入站协议由监听配置决定，HTTP/1、HTTP/2 和 HTTP/3 客户端均可访问下表中的任意上游。

| `proxy_http_version` | 上游协议 | 连接要求 |
| --- | --- | --- |
| `"v1"`（默认） | HTTP/1.1 | 明文 TCP 或 HTTPS |
| `"v2"` | HTTP/2 | 明文直接发送 HTTP/2 前言，HTTPS 必须协商 ALPN `h2` |
| `"v3"` | HTTP/3 | QUIC v1、UDP、TLS 1.3 和 ALPN `h3`，每个节点都要开启 TLS |

例如，将 `/images/` 的 GET 和 HEAD 请求转发给本机的明文 HTTP/2 服务，将 `/api/` 的 POST 请求转发给 HTTP/3 服务。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/images/"
proxy_pass = "http://127.0.0.1:9000"
proxy_http_version = "v2"

[[modules.http.routes]]
match_type = "prefix"
path = "/api/"
method = "POST"
proxy_pass = "https://api.example.com"
proxy_http_version = "v3"
```

明文 HTTP/2 要求上游支持直接连接（prior knowledge），不发送 HTTP/1.1 Upgrade。HTTP/3 可使用 `https://` 地址，或给带端口的地址配置 TLS。协议固定，握手或 ALPN 校验失败时不会降级。普通请求无需上游开启扩展 CONNECT。[WebSocket 握手](#websocket-反向代理)仍由 `websocket_upstream_version` 独立控制。

自定义处理器可用 `ReverseProxyHandler::from_authority("https://api.example.com")?.with_http_version(ProxyHttpVersion::V3)?`。省略 `with_http_version` 时保持 HTTP/1.1。

### 缓存和上游请求时序

以下是启用缓存的普通 GET 代理路由成功返回的两条路径。各上游版本沿用同一套缓存策略。

```mermaid
sequenceDiagram
    participant R as 已选路的请求
    participant K as 路由缓存
    participant P as 代理处理器
    participant U as 上游
    R->>K: 检查是否可用缓存
    alt 命中
        K-->>R: 返回缓存响应和 Age
    else 未命中或绕过
        K->>P: 调用原处理器
        P->>P: 选节点并核对地址
        P->>U: 复用或新建连接<br/>按路由指定的 HTTP 版本发送请求
        U-->>P: 响应头和正文
        P-->>K: 交付响应
        K-->>R: 向客户端传递数据
        Note over R,K: 未命中时可填充合格的完整响应
    end
```

[缓存](src/cache.rs)保存可共享的响应，[连接池](src/reverse_proxy/pool.rs)保存可复用的上游连接。缓存命中会跳过代理，协议层仍附上本次请求的 ID。绕过缓存的请求既不查也不写缓存。连接池命中仍会向上游发送请求，首次写入请求字节后代理不会自动重发。

### WebSocket 反向代理

在 GET 代理路由上设置 `websocket = true`，用 `websocket_upstream_version` 单独选择上游协议。HTTP/1.1、HTTP/2、HTTP/3 入口都可连接下表中的任意一种上游。

| 路由配置 | 上游传输 | 握手 |
| --- | --- | --- |
| `"v1"`（默认） | TCP 或 TLS | HTTP/1.1 GET Upgrade |
| `"v2"` | TCP 明文直连，或 TLS 协商 `h2` | [HTTP/2 扩展 CONNECT](https://www.rfc-editor.org/rfc/rfc8441.html) |
| `"v3"` | UDP 上的 QUIC v1，TLS 1.3 协商 `h3` | [HTTP/3 扩展 CONNECT](https://www.rfc-editor.org/rfc/rfc9220.html) |

下例将 `/ws` 和原始查询串转发到本机的明文 HTTP/2 上游，将 `/chat` 转发到使用系统信任根的 HTTP/3 上游。

```toml
[[modules.http.routes]]
path = "/ws"
websocket = true
proxy_pass = "ws://127.0.0.1:9000"
websocket_upstream_version = "v2"

[[modules.http.routes]]
path = "/chat"
websocket = true
proxy_pass = "wss://chat.example.com:443"
websocket_upstream_version = "v3"
```

- 可选 `proxy_pass`、`proxy_backends` 或 `proxy_upstream`。上游 `ws://` 和 `wss://` 分别沿用 HTTP 和 HTTPS 的端口及 TLS 策略。使用这两种地址的路由都要开启 WebSocket。普通路由与升级路由共用命名上游时，用 `http://`、`https://` 或主机加端口。客户端与上游的 TLS 可独立配置。
- 握手沿用[服务端](#websocket-服务端)的同源检查。Maia 保留客户端的 `Origin` 和子协议列表，去除扩展提议，按代理规则重建 `Host` 和转发头。如果上游也检查来源，应允许对外服务的源。
- 连接 HTTP/1.1 上游时，Maia 转发 HTTP/1.1 客户端的握手密钥，或为每条入站扩展 CONNECT 流生成新的密钥，并校验上游 101 和 `Sec-WebSocket-Accept`。
- 连接 HTTP/2、HTTP/3 上游时，Maia 等待上游在 SETTINGS 中启用扩展 CONNECT，再发送 `:protocol = websocket`。`:authority` 优先使用路由的 `proxy_host`，省略时取自选中节点，`:scheme` 取决于上游 TLS。上游握手不携带 HTTP/1.1 升级头或密钥。每个会话独占一条双向流。上游未启用扩展 CONNECT 或 ALPN 不匹配时返回 502，不自动降级。
- 校验上游握手和子协议后，Maia 向 HTTP/1.1 客户端返回 101 及对应的 `Sec-WebSocket-Accept`，向 HTTP/2 或 HTTP/3 客户端返回 200。无效的握手返回 502。上游扩展 CONNECT 的 3xx、4xx、5xx 拒绝响应在收完后转发，正文上限为 64 KiB，超限或长度不符返回 502。握手成功后，`max_body_bytes` 按每条 WebSocket 消息计算。
- 同一路由上的普通 HTTP 请求和主动健康检查使用 [`proxy_http_version`](#上游-http-版本)。上游只提供 HTTP/2 或 HTTP/3 时，请同时设置这两个版本字段。
- 同一 worker 下的 HTTP/2、HTTP/3 上游自动[复用连接](src/reverse_proxy/multiplexed/shared.rs)。先按负载均衡和健康状态选节点，再匹配[连接池分区](#上游连接池)、协议、含端口的上游 authority、当前解析结果和 TLS 身份。同一站点内的并发握手可共用一次建连。跨站点共享上游连接需显式引用全局组。每条连接的并发会话数受 `[modules.http]` 下的 `max_concurrent_streams`（默认 128，取值 1 到 1024）和上游流额度共同限制。该配置与 HTTP/2、HTTP/3 入站连接共用，HTTP/1.1 入口转发到这两种上游时也生效。额度不足或收到 GOAWAY 后，新会话可另建连接。单流取消不影响其他会话，物理连接故障会影响该连接上的会话。已发送的 CONNECT 不会重放。
- 最后一个会话结束后，可复用的上游连接与普通 HTTP/1.1 连接共用空闲池容量和过期时间。设 `proxy_pool_max_idle = 0` 可关闭空闲保留，活动连接仍能承载并发会话。HTTP/1.1 Upgrade、NTLM 和 Negotiate 认证使用专用连接。文件描述符和共享协议缓冲按物理连接计费，空闲期间继续计入预算。HTTP/3 的传输窗口预算随并发上限调整。默认 128 条流时，每条上游连接为传输窗口和握手预留约 1.36 MiB，另计流状态和实际缓冲。
- 每个会话单独占用 worker、组和节点的在途名额，直到会话关闭。两个方向分别按帧检查并流式转发，保留客户端掩码、分片和 Ping/Pong，慢接收方只暂停本方向的读取。消息大小和帧速率限制分别作用于两端。收到 Close 后等待对端最多 5 秒。排空或超时时，在完整帧边界尝试向两端发送关闭帧。
- 自定义处理器可调用 `ReverseProxyHandler::from_authority("wss://chat.example.com")?.with_websocket_upstream(WebSocketUpstream::V3)?`。`with_websocket()` 保留默认的 HTTP/1.1 上游握手。

### 命名上游组

在 `[modules.http.upstreams.api]` 定义一次后端列表，再用 `proxy_upstream = "api"` 引用。下例让 GET、HEAD 和 POST 按最少连接策略共用节点在途计数与健康状态。两个后端都需提供 `GET /health`，正常时返回 2xx。

```toml
[modules.http.upstreams.api]
balance = "least_conn"
max_in_flight = 512
backends = [
    { address = "127.0.0.1:9001", weight = 2, max_in_flight = 256 },
    { address = "localhost:9002" },
]
health = { path = "/health", interval_ms = 300, timeout_ms = 150, fall = 1, rise = 1 }

[[modules.http.routes]]
match_type = "prefix"
path = "/shared/"
proxy_upstream = "api"

[[modules.http.routes]]
match_type = "prefix"
path = "/shared/"
method = "POST"
proxy_upstream = "api"
```

最多声明 1024 个组。组名区分大小写，限 1 到 64 个 ASCII 字母、数字、点、下划线或连字符。含点的名称要用引号，例如 `[modules.http.upstreams."api.v2"]`。`check` 检查所有组和引用，即使某个组尚未被路由使用。引用不存在的组，或在引用路由上再设置 `proxy_pass`、`proxy_backends`、`proxy_tls`、`proxy_health`，都会报错。

同一组的路由共享调度进度、最少连接策略的在途计数、失败与恢复计数、摘除状态和探测时间。**只要组名和上游配置一致，reload、兼容的二进制热升级和 worker 补拉都会沿用这些状态**，单 worker 部署也一样。上游配置包括按顺序排列的后端地址和权重、组和节点在途上限、负载均衡算法及其参数、TLS 配置、健康检查策略以及引用该组的路由所用的最高普通 HTTP 版本。更改组名、节点顺序、权重或策略会使用独立状态，旧代在途请求仍按原配置处理。DNS 缓存、连接池和 TLS 连接由各 worker 独立维护。

### 负载均衡和健康检查

命名组和站点内的命名组使用 `balance`、`hash_key`、`sticky_cookie`。使用 `proxy_backends` 的内联路由对应使用 `proxy_balance`、`proxy_hash_key`、`proxy_sticky_cookie`。引用 `proxy_upstream` 的路由直接沿用组的策略。单地址 `proxy_pass` 不接受这些选项。

| `balance` 或 `proxy_balance` | 如何选择节点 |
| --- | --- |
| `round_robin`（默认） | 平滑加权轮询。 |
| `least_conn` | 比较各节点的全局在途请求数除以权重，选择比值最小的节点。并列时只在并列节点间平滑加权轮询。 |
| `consistent_hash` | 加权 Rendezvous 一致性哈希。用 `hash_key` 指定 `uri`（默认，含查询串）、`path`（不含查询串）、`header:X-Tenant` 或 `cookie:session`。读取首个匹配值，缺失或为空时回退到加权轮询。 |
| `ip_hash` | 按[可信入口代理](#可信入口代理与共享-nat-出口)规则解析出的客户端 IP 做加权一致性哈希。忽略端口，将 IPv4 映射地址归一为 IPv4。共享 NAT 出口的客户端可能集中在同一节点。 |
| `sticky` | 优先选择路由 Cookie 指定的节点。缺失、未知或目标不可用时按权重轮询，选定新节点后通过 `Set-Cookie` 建立或更新绑定。 |

每种策略都跳过已摘除、正被其他请求试探、在当前 worker 已满或本次请求已尝试过的节点。哈希策略按请求键与节点规范化地址计算稳定顺序，有节点不可用时顺延。其他节点权重不变时，增加节点只会迁移由新节点接管的键，删除节点只会重新分配原来命中它的键。哈希排序在共享锁外完成，等待共享锁和重试时沿用同一请求键。

`least_conn` 在同一把进程间锁内选址并登记占用。等待建连、上传、读取响应正文和 WebSocket 会话都计入负载，HTTP/2 和 HTTP/3 每个在途流分别计数，空闲连接与健康探测不计。请求完成、取消或换节点时归还。共享区同时保存各 worker 的占用，master 确认进程退出后按槽位和启动序号回收，避免误清同槽新进程。原有[并发上限](#上游并发与文件描述符)仍按 worker 执行。共用同一映射且配置相同的组共享负载。

多后端组和开启健康检查的组通过共享区同步选路状态。每次操作最多尝试获取锁 8 次。Linux 上连续 4 次未获取锁时，会先让出一次 CPU，给同一 CPU 上被抢占的持锁 worker 运行机会。8 次后仍忙时延后处理，同一 worker 按顺序提交结果。下次选址或申请探测取得锁时，先在同一把锁内提交该组最多 16 条待处理结果。仍有积压则本次只提交结果，稍后重试选址。worker 定期刷新队列，即使没有新请求也会处理。归还操作排队期间，所有 worker 都按尚未释放的计数选址，提交后生效。

只读选址和仅改变在途计数的操作无需重新发布健康状态快照。`fall = 1` 时，普通成功请求若没有在途计数需要归还，也不需要另行取锁上报。失败、恢复试探和计数归还仍经过共享区。更高的 `fall` 阈值下，成功请求仍检查并清零其他 worker 累计的连续失败数。

`sticky_cookie` 仅用于 `sticky`，默认名为 `MAIA_ROUTE`。同一主机上的不同组请使用不同名称，并避开应用自己的 Cookie。名称须为不超过 128 字节的 HTTP token，不能以 `__Host-` 或 `__Secure-` 开头。代理保留该名称，过滤上游写入的同名 Cookie，保留其他 Cookie。路由 Cookie 使用 `Path=/`、`HttpOnly`、`SameSite=Lax`，入站 TLS 时还带 `Secure`。签发或更新绑定时会追加 `Cache-Control: private, no-store`，防止下游共享缓存向其他客户端重放路由 Cookie。已命中绑定、上游返回 5xx 或预留压缩头后无法同时容纳这两个字段时不签发。该策略不填充 Maia 的响应缓存。Cookie 只作为选路提示，不能用作身份凭据。已有业务会话 Cookie 时，也可用 `balance = "consistent_hash"` 和 `hash_key = "cookie:session"` 按其值分配请求。

单条路由可以直接使用 `proxy_backends`。下面的路由将 GET 和 HEAD 请求按 2∶1 分配给两个 HTTPS 后端。两个节点都使用系统信任根，无需配置证书文件。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/balanced/"
proxy_backends = [
    { address = "https://api-a.example.com", weight = 2 },
    { address = "https://api-b.example.com", weight = 1 },
]
proxy_health = { path = "/ready", interval_ms = 5000, timeout_ms = 2000, fall = 2, rise = 2 }
```

命名组的 `backends` 和路由内的 `proxy_backends` 都支持 1 到 64 个不同的地址，`weight` 默认 1，范围 1 到 65535。组内所有节点使用相同的传输协议，避免 HTTPS 故障时降级到明文。代理先选择健康节点，再查找本 worker 的连接池。

内联代理用匹配类型、方法和路径标识路由。只要这些字段和上游配置保持不变，所有代的 worker 就共用轮询和健康状态。上例两个节点都健康时，从初始状态依次选择 A、B、A、A、B、A。另一条路由即使写了相同的 `proxy_backends`，也有自己的轮询进度和探测计划。需要合并时请引用同一个命名组。

多节点默认记录实际请求的失败。DNS 或连接错误、TLS 握手失败、上游超时、响应解析或读取错误及 HTTP 5xx 都计入被动健康检查。仅当等待上游正文的读取间隔超时先于或等于响应总写时限时，才会因该次等待计入上游失败。上传绝对期限到期、响应总时限先到、客户端中断或下游背压不会导致摘除。worker 本地文件描述符、临时端口、内存、事件监听名额或套接字缓冲不足时，代理在能返回错误响应的阶段返回 503，停止重试，主动和被动检查都保持原有健康状态。上游实际返回的 503 仍按上游错误计数。单节点需要显式配置 `health` 或 `proxy_health` 才启用健康管理。

| 组的 `health` 或路由的 `proxy_health` 字段 | 默认值 | 行为 |
| --- | --- | --- |
| `path` | 省略 | 指定规范化路径后，worker 激活时开始主动 GET 探测。收到合法的最终 2xx 响应头视为成功。探测沿用节点的 DNS、Host、SNI、证书和双向认证配置，使用独立连接。 |
| `interval_ms` | 5000 | 50 到 86400000 毫秒。有主动探测时从上次探测结束开始计时。无主动探测时，故障节点在冷却期结束后可接受一个试探请求。 |
| `timeout_ms` | 2000 | 单次主动探测的总时限，1 到 300000 毫秒，包含解析、连接、握手和等待响应头。 |
| `fall` | 1 | 连续失败多少次后摘除节点。主动探测和业务请求分别计数，任一达到阈值即可摘除。 |
| `rise` | 1 | 摘除后连续成功多少次才恢复。启用主动探测时只靠探测恢复，否则使用冷却后的试探请求。 |

主动探测按路由的 `proxy_http_version` 发送 GET。引用同一命名组的路由使用不同版本时，整组按其中最高的版本探测，顺序为 `v3`、`v2`、`v1`。如果不同协议的健康状态需要独立判断，请分成不同的组。

HTTP/2 和 HTTP/3 主动探测没有下游请求可分摊缓冲用量，必须使用 worker 的共享缓冲记录。记录暂时耗尽时跳过本次探测，保留节点健康状态。本地缓冲预算不足也不会计为上游故障。

**每组的每个节点每轮由一个 worker 发起探测。** 同组的多条路由和新旧 worker 共用探测计划。每次探测的租期为 `timeout_ms` 加 100 毫秒。若负责探测的 worker 退出，其他 worker 可在租期到期后接手。过期的结果或节点摘除前启动的旧探测不能恢复节点。每个 worker 最多同时运行 32 个探测，超出时按到期顺序等待。停止接收新请求时取消探测。没有可选节点时立即返回 503。

仅启用被动检查时，同一节点在冷却结束后同时只允许一个试探请求。试探期间的 worker 若异常退出，其他 worker 在试探期限结束后可重新尝试。期限覆盖请求读取、等待上游响应和响应写入，总计 `max(header_timeout_ms, body_timeout_ms) + proxy_response_timeout_ms + write_timeout_ms + 100` 毫秒，其中响应超时取本次试探路由的有效值。

**故障转移只发生在上游接受第一个 HTTP 请求字节之前。** 代理按剩余候选节点分配建连时间，依次尝试其他健康节点，每个节点至多选择一次。切换节点时默认更新 `Host` 或 `:authority`，显式设置的 `proxy_host` 保持不变。请求目标和正文始终保留。写入开始后发生的错误不会触发重发，已收到的 5xx 响应仍返回给当前客户端。所有节点共用[路由建连预算](#路由级代理配置)，客户端侧的超时仍然生效。

HTTP 使用[跨代共享区](../../README.md#跨代共享区)保存上游状态。需要跨 worker 协同时，在配置中声明代理路由，并通过 [`RouteHandlers`](#自定义-handler-和流式传输) 绑定。直接在 worker 工厂中调用 `ReverseProxyHandler::from_backends(&nodes, tls, health)?` 创建的组仅在这个 worker 内共享状态。

### 上游 TLS

HTTP 负责选择上游、声明 TLS 策略和指定 ALPN。master 通过 [Core 预建出站 TLS 上下文](../../docs/tls.md#出站-tls)。worker 在启动时取得上下文句柄，每条新建的 TLS 连接独立握手。[上游连接池](#上游连接池)命中时，请求直接复用原 TLS 实例和握手结果。主动健康检查与同版本的普通代理共用 TLS 上下文。轮换 CA 或客户端凭据后请执行 `-s reload`。

普通代理配置 `proxy_pass = "https://api.example.com"` 即可启用 TLS。按 `proxy_http_version` 分别只提供 `http/1.1`、`h2` 或 `h3`。前两者允许 TLS 1.2 或 1.3，HTTP/3 只用 TLS 1.3。WebSocket 上游的 ALPN 由 `websocket_upstream_version` 决定。入站 HTTP 和 HTTPS 监听都可以访问 HTTPS 上游。

- **默认开启校验**。`verify = true` 时验证证书链、有效期和目标名称。未指定 `ca_file` 时，Core 在配置校验阶段加载系统信任根。如果没有可用根证书，配置校验失败。普通单向 HTTPS 无需配置客户端证书和私钥。
- **私有 CA**。仅在需要特定信任根时设置 `ca_file`，此时只信任该文件中的 CA。文件限 1 MiB，只包含一个或多个 PEM 证书和空白字符。
- **双向 TLS**。仅当后端要求客户端认证时成对设置 `client_cert` 和 `client_key`。前者是 PEM 客户端证书链，后者是匹配的私钥。配置检查会拒绝缺项、文件无法读取或密钥不匹配的情况。证书更换后重新加载配置。
- **关闭校验有风险**。`verify = false` 会跳过服务端证书链、有效期和身份校验，连接仍加密，但无法防止上游被冒充。握手签名仍须正确。仅建议临时调试时使用。
- 默认使用节点域名发送 SNI 并校验证书。直连 IP 时省略 SNI，按证书 IP SAN 校验。`server_name` 可覆盖为精确的 ASCII 域名，仅影响握手。下例 TCP 目标和 HTTP Host 仍为 `10.0.0.8:8443`。
- `handshake_timeout_ms` 默认 5000，范围 1 到 300000 毫秒。未能切换到其他节点时，握手超时返回 504，其他握手错误返回 502。握手失败时不发送 HTTP 请求。
- 在无协议的 `host:port` 上设置 TLS 策略也会启用 TLS。显式 `http://` 与 TLS 策略互斥。内联路由使用 `proxy_tls`，命名组使用 [`[modules.http.upstreams.api.tls]`](../../docs/tls.md#出站-tls)。节点可用 `tls = { ... }` **完整替换**继承的策略。若该节点仍需私有 CA 或客户端证书，请在节点策略内一起写明。

```toml
[[modules.http.routes]]
match_type = "prefix"
path = "/internal/"
proxy_pass = "https://10.0.0.8:8443"

[modules.http.routes.proxy_tls]
server_name = "origin.example.com"
ca_file = "certs/origin-ca.pem"
# 仅在上游要求双向认证时启用以下两项
# client_cert = "certs/client-chain.pem"
# client_key = "certs/client-key.pem"
```

### 请求与响应转发

- 代理按规范化路径选路，转发时保留请求方法和 `Request.uri` 中的完整编码路径与查询串。没有改写时沿用原始编码，有阶段改写时使用新路径并保留查询串。访问 `http://localhost:8080/api/items?id=42` 时，默认上游收到 `GET /api/items?id=42 HTTP/1.1` 和 `Host: localhost:9000`。即使连接到了 `127.0.0.1`，Host 仍使用配置的上游主机名和端口。客户端的 Host 或 absolute-form 目标无法改变上游地址。
- Maia 在客户端一侧处理 `Expect: 100-continue`，转发前删除 `Expect`、`Forwarded`、`X-Forwarded-*`、`X-Real-IP` 和 `X-Request-Id` 等字段。根据有效客户端 IP 和入站连接是否使用 TLS 生成 `X-Forwarded-For` 和 `X-Forwarded-Proto`。
- **只有显式配置不含 `"*"` 的 `allowed_hosts` 且有效 Host 匹配时，代理才生成 `X-Forwarded-Host`。** 默认配置仍允许合法 Host 访问路由，但省略该转发头。若上游使用它生成绝对链接或重定向，请配置明确的域名。白名单只写域名会接受并转发任意合法端口，需要固定端口时请写完整的 `域名:端口`。
- 请求和响应都移除逐跳头和 `Connection` 指定的字段。HTTP/1 请求的 `Connection` 指定 Host、Content-Length 或 Transfer-Encoding 时返回 400。HTTP/2 请求含 `Connection` 会触发流级协议错误，HTTP/3 返回 400。端到端头保留重复项，例如多条 `Set-Cookie`。响应的 `X-Request-Id` 由 Maia 生成。
- **全双工流式传输**　上游在上传期间发回可携带正文的 2xx 响应头后，客户端可以一边读响应，一边继续发送请求体。两个方向独立推进，各自受流控、缓冲和超时限制。上游提前拒绝请求或响应已结束时，代理停止剩余上传。HTTP/1 在请求未收完就开始响应时，将在响应后关闭客户端连接，避免把剩余数据解释成下一条请求。HTTP/2 和 HTTP/3 只结束相关流。
- **HTTP/2 双工上传**　两端使用 HTTP/2 时，上一批上传写完且没有排队数据，代理可以直接接收一个 DATA 帧，最多 16 KiB。后续帧仍按流排队。明文上游可一次写出帧头和正文，短写时保留未发送的数据。上传仍受接收窗口、上游发送窗口和共享缓冲预算限制。
- **请求 trailers**　尾部字段在正文结束时单独校验和转发，保留同名字段的顺序。请求头中有 `Trailer` 声明时，只接受声明内的字段。禁止通过 trailers 改写消息边界、路由或认证信息。代理会按上游协议重建可转发的声明。
- **HTTP/1.1 上游**　HTTP/1 的定长请求仍按 `Content-Length` 转发。分块请求和来自 HTTP/2、HTTP/3 的流式上传使用 chunked。即使入站流声明了长度，代理也会逐段核对字节数，并在收到流结束标记且校验成功后才发送终止块和 trailers。这样也能传送未预先声明的尾部字段。
- **HTTP/2 和 HTTP/3 上游**　用 `proxy_host` 或所选节点的主机名和端口生成 `:authority`，按上游 TLS 设置生成 `:scheme`。通过 DATA 流式转发正文并保留声明的长度。有尾部字段时，在最后一段 DATA 之后发送 HEADERS，再用 HTTP/2 的 `END_STREAM` 或 QUIC 的 FIN 结束请求。
- **响应 trailers**　HTTP/2 和 HTTP/3 客户端从末尾的 HEADERS 接收尾部字段。HTTP/1.1 客户端须用 [`TE: trailers`](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.1.4) 表示支持，并发送 `Connection: TE`。代理将可转发的字段写入 chunked 终止块之后，无需启用 `chunked_response`。HTTP/1.0 不接收 trailers。代理核对上游声明的正文长度。响应头预算允许且未改变内容编码时，代理会保留上游 `Trailer` 声明中可转发的字段名，实际值只在尾部发送。声明或实际携带 trailers 的响应不写入缓存。
- 已发送最终响应头后，若正文长度不符、尾部校验失败或传输超时，HTTP/1 关闭连接，HTTP/2 和 HTTP/3 重置对应流，避免发送第二个状态码。
- 数字 IP 直接作为连接目标。域名通过 [worker 的共享解析器](../../README.md#worker-的主动连接与域名解析) 查询，解析队列已满且无法接纳新主机名时返回 503。没有可复用的上游连接时，代理通过 `Connector` 按顺序尝试最多 8 个候选地址，单次解析与建连默认合计最多 5 秒，可通过路由的 `proxy_connect_timeout_ms` 调整。请求开始写入后不会自动重发。

### gRPC 反向代理

原生 [gRPC over HTTP/2](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md) 使用普通 POST 代理路由。将入站和上游都设为 HTTP/2，即可转发一元调用、客户端流、服务端流和双向流。下面的明文配置将 `/maia.test.Echo/Chat` 等方法转发给本机 50051 端口的服务。

```toml
[modules.http]
listen = [{ address = "127.0.0.1:8080", versions = ["v2"] }]
max_body_bytes = 4194304

[[modules.http.routes]]
method = "POST"
match_type = "prefix"
path = "/maia.test.Echo/"
proxy_pass = "http://127.0.0.1:50051"
proxy_http_version = "v2"
```

- 将路径替换为实际的 `/包名.服务名/`。明文使用 h2c 直接连接。启用入站 TLS 时，在该监听中设置 `tls = true` 并配置 `[modules.http.tls]`。加密上游使用 `https://` 和[上游 TLS](#上游-tls) 设置，双方各自通过 ALPN 协商 `h2`。
- Maia 为上游生成 `te: trailers`，透传 gRPC 消息、`grpc-timeout`、消息压缩设置和二进制元数据。上游的 `grpc-status`、`grpc-message` 和其他尾部字段随流结束交付。仅含最终头部的 Trailers-Only 响应也可转发。代理自身的连接和超时错误仍按 HTTP 状态或流重置处理。
- `max_body_bytes` 限制**整条 RPC 的请求体**，包括消息帧头，默认 64 KiB。示例提高到 4 MiB。长连接还需按最长通话时间和消息间隔配置 `body_timeout_ms`、`write_timeout_ms` 和 [`proxy_response_timeout_ms`](#上游响应超时)。代理不解析 Protobuf 消息，也不做 gRPC-Web 转码。
- Linux 上可用 [grpcio 互操作测试](../../tests/common/grpc_proxy.py) 验证明文和双端 TLS，运行方式见[验证](../../README.md#验证)。

### 上游响应超时

响应超时优先使用[代理路由](#路由级代理配置)的 `proxy_response_timeout_ms`，其次使用 `[modules.http]` 下的同名字段，最后回退到 `idle_timeout_ms`（默认 15000）。取值范围为 1 到 86400000 毫秒。连接池回收和主动健康检查有各自的时限。

- 请求接收完成后，等待完整最终响应头的时间包含余下的建连和发送时间。零散的响应头不会延长期限。此时超时返回 504，连接失败或响应格式错误返回 502。上传期间仍受 `body_timeout_ms` 限制，因上游背压而暂停读取的时间不计入客户端最低读取速率。
- 响应开始后，每次等待下一段上游正文都受该超时限制。全双工代理提前收到 2xx 时，从请求收齐到最后一批上传写完也单独受该超时限制，响应正文的进展不会延长上传期限。等待期间暂停客户端最低写速率计时，`write_timeout_ms` 仍限制整个响应的发送时间。已发送最终响应头后发生超时，HTTP/1 关闭连接，HTTP/2 和 HTTP/3 重置对应的流。
- HTTP/3 还受 QUIC 连接空闲期限约束。长轮询时，服务端 `idle_timeout_ms` 和对端协商的空闲上限都要容纳预期的静默时间。

例如，允许上游在 60 秒内返回响应头，或在两段正文间最多静默 60 秒，单次 SSE 响应最长发送 10 分钟。把以下字段合并到现有的 `[modules.http]`，并让上游在空闲期限前发送心跳。写入总时限到期后客户端需要重连。

```toml
proxy_response_timeout_ms = 60000
write_timeout_ms = 600000
```

### 上游并发与文件描述符

旧 TOML 可省略新增字段，使用下表默认值。直接构造完整 Rust 结构体字面量的调用方需要补齐新增字段，涉及 `HttpConfig`、`RouteConfig`、`UpstreamConfig` 和 `ProxyBackend`。以下上限分别按 worker 计算，均接受 1 到 65536。旧代排空期间，各代仍有独立额度。规划后端总容量时需要计入所有进程和指向同一地址的不同组。

| 配置位置 | 字段 | 默认值 | 作用范围 |
| --- | --- | ---: | --- |
| `[modules.http]` | `proxy_max_in_flight` | 1024 | 本 worker 的全部业务代理请求 |
| `[modules.http.upstreams.<名称>]` | `max_in_flight` | 512 | 引用此组的所有路由 |
| 含 `proxy_pass` 或 `proxy_backends` 的路由 | `proxy_max_in_flight` | 512 | 当前路由，`proxy_pass` 的单节点也使用此值 |
| `backends` 或 `proxy_backends` 数组元素 | `max_in_flight` | 256 | 该组中的单个节点 |

业务请求在选路前取得 worker 和组名额，等待共享锁或重试时继续持有，直到读完上游正文、取消或最终失败。取用空闲连接或新建连接前都需要节点名额，重试更换节点时释放旧节点名额。调度跳过已满节点，容量不足时返回 503，计入 `ExchangeContext::proxy_overload_rejections()`，不降低上游健康评分。主动探测另有每 worker 32 个并发上限。排空时若有待写回的健康结果，最后一条连接结束后最多再尝试 100 ms，进程排空期限可能更早结束。

Unix 上可读取文件描述符软上限时，代理套接字预算为软上限扣除启动时可统计的已开描述符和 32 个预留后的一半，向下取整，最低为 0。已开数量仅在 Linux 可读 `/proc/self/fd` 时扣除。建连、探测、在用和空闲套接字共用此预算，满时优先回收空闲连接。该估算无法保证其他模块增长时仍有足够描述符，部署时应同时核算入站连接、文件和日志。

### 上游连接池

每个 worker 的所有代理路由和客户端共享一个上游连接池的容量。监听直属代理路由有自己的连接池分区。站点内的代理路由和本站命名组只能在该站点及其别名之间复用连接。顶层代理路由和全局命名组共用全局分区，多个站点引用同一全局组时也使用这个分区。只有规范化后的主机名或 IP、端口一致，且连接的对端地址仍在当前候选列表中，才会复用该连接。两个域名即使解析到同一 IP 也不会共用连接。明文和 TLS 连接分开复用。HTTPS 还要求校验开关、证书名称、信任根策略和客户端身份相同。自定义 CA 和客户端证书链按内容的 SHA-256 指纹区分。复用时无需重新建连或握手。以下字段放在 `[modules.http]` 中。

| 字段 | 默认值 | 范围 | 行为 |
| --- | --- | --- | --- |
| `proxy_pool_max_idle` | 128 | 0 到 1024 | 每个 worker 的空闲上游连接总数上限。池满时淘汰最早进入空闲状态的连接。设为 0 时不保留空闲连接。新默认值按需保留连接，较原默认值每个 worker 最多多占 96 个空闲套接字。文件描述符或上游连接紧张时可显式设为 32。 |
| `proxy_pool_idle_timeout_ms` | 30000 | 1 到 86400000 | 上游连接的最长空闲时间，单位为毫秒。 |

HTTP/2 和 HTTP/3 按协议分开[复用连接](src/reverse_proxy/multiplexed/shared.rs)。同一连接可以同时承载普通请求和 WebSocket 会话，每个请求单独占用一个流和一份在途名额。并发上限取 `max_concurrent_streams` 和对端流额度中较小者。额度不足或收到 GOAWAY 后可另建连接。取消一个流不会关闭其他流。最后一个流释放后，连接与 HTTP/1.1 共用空闲池容量和过期时间。即使关闭空闲保留，活动连接仍可复用。

普通 HTTP/1.1 上游请求携带 `Connection: keep-alive`。协商响应 trailers 时改用 `Connection: keep-alive, TE` 和 `TE: trailers`。仅在请求已完整发送、响应已完整读完且允许持久连接时才回收连接。检测到 FIN、额外数据、提前响应、HTTP/1.0、`Connection: close` 或依靠关闭连接确定正文结束时，连接不再复用。TLS 连接存在未发送的密文、未读的明文、不完整的记录或 `close_notify` 时也会被淘汰。收到完整的 TLS 1.3 会话票据后可继续复用。取出空闲连接后若首次写入失败且尚未写入任何请求字节，除本地资源不足外，代理会尝试新建连接。

普通 HTTP/1.1 请求每次从池中取连接时，代理最多检查 4 个匹配项，跳过已过期或失效的连接。Windows 上若未找到可复用的连接，且选中上游的在途请求数超过非零空闲池上限，代理会在新建连接前最多让出 3 轮调度，再次检查池中是否已有归还的连接。等待计入原连接期限，禁用池时直接建连。

共享连接适用于逐请求认证。带 `Authorization: NTLM` 或 `Authorization: Negotiate` 的请求会绕过共享池。代理不保证多轮认证期间的连接亲和性。

客户端的 HTTP 或 HTTPS 连接按独立的 keep-alive 策略复用。若上游在客户端上传完成前给出最终响应，Maia 转发该响应后关闭 HTTP/1 连接，或结束相应的 HTTP/2 或 HTTP/3 流。[WebSocket 代理](#websocket-反向代理)需要显式开启，支持 HTTP/1.1 Upgrade 和 HTTP/2、HTTP/3 扩展 CONNECT，不支持通用 CONNECT 隧道。

## 验证与排查

HTTP 是独立 crate，在仓库根目录运行以下命令。首条覆盖协议、路由和阶段等模块测试，第二条编译检查自定义流式示例。

```sh
cargo test --locked --manifest-path modules/http/Cargo.toml
cargo check --locked --manifest-path modules/http/Cargo.toml --example streaming
```

真实进程测试需先按[根文档的验证步骤](../../README.md#验证)装配并设置测试程序路径。Linux 可分别运行 [HTTP](../../tests/http_runtime.rs) 和 [HTTPS](../../tests/https_runtime.rs) 测试，Windows 见 [Windows 进程测试](../../tests/windows_runtime.rs)。HTTP/3 互操作需要支持 HTTP/3 的客户端。复测工具与环境说明见[负载工具](../../tools/http-load/README.md)和[性能报告索引](../../docs/README.md#按问题查性能报告)。

| 现象 | 优先检查 |
| --- | --- |
| `check` 通过，端口没有监听 | `check` 只做预检。检查 `run` 日志、`modules.http.listen`、`modules.http.listeners` 和监听协议。只启用 v3 时没有 TCP 端口。 |
| 双站点示例返回 403 或 421 | 使用示例的 Host。先核对 `allowed_hosts`，再看站点、默认路由和 TLS SNI 是否对应同一站点。 |
| 路由不符合预期 | 核对改写后的路径、末尾斜杠和请求方法。前缀 `/api` 也包含 `/apix`，`/api/` 则不包含。 |
| 降低连接上限后新连接被拒绝 | 查看 `HTTP connection rejected` 或 `HTTP/3 connection attempts rejected`，核对跨代占用、单 IP 限额和[共享记录容量](#http-容量规划)。`HTTP reservations refused` 单独统计准入表繁忙和缓冲增额失败。 |
| 代理返回 503 或 504 | 503 可来自本地准入、队列或没有健康上游，504 可来自等待上游超时。结合请求 ID、上游状态和[响应超时](#上游响应超时)逐项定位。 |

排查负载相关问题时，可对照[阶段引擎尾延迟与上传吞吐](../../docs/http-phase-tail.md)和 [HTTP/3 CPU 竞争与换代复测](../../docs/http3-competition.md)记录的协议、并发与资源条件。
