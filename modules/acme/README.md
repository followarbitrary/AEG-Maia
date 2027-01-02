# ACME 自动签发与续期

[装配计划](../../builds/acme.toml) · [完整配置](../../examples/acme.toml) · [TLS 和 SNI](../../docs/tls.md)

`maia-module-acme` 通过 ACME v2 的 HTTP-01 验证申请 DNS 证书。可同时管理多张证书，每张可包含多个精确域名。只处理配置中声明且被 TLS 引用的名称，收到陌生 Host 不会触发申请。默认构建不含此模块。首次签发或续期成功后，HTTP/1、HTTP/2 和 HTTP/3 的新握手自动使用新证书，无需 reload。

## 启用

需要 Rust 1.88+。在仓库根目录装配并检查示例。若指定的输出目录已用于旧版独立适配器，请为本次构建选择新的 `--output-dir`，并同步调整以下可执行文件路径。Windows 可在 PowerShell 中执行同一条构建命令，可执行文件带 `.exe` 后缀。

```sh
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/acme.toml --output-dir target/assembled/acme --release
maia=./target/assembled/acme/target/release/aeg-maia
"$maia" check -c examples/acme.toml
```

`check` 校验模块、监听、信任根、已有账号所属的 CA 目录和已有证书，允许首次签发前没有状态目录。它不创建账号、不写文件，也不联系 CA。启动前完成以下准备。

1. 把示例里的域名和联系邮箱换成自己的值。所有域名的 A 和 AAAA 记录应指向能转发验证请求的入口。按 [RFC 8555 §8.3](https://www.rfc-editor.org/rfc/rfc8555.html#section-8.3)，CA 从公网 TCP 80 请求 `/.well-known/acme-challenge/<token>`。可用端口转发，保留原始 Host 和路径。若直接监听低端口，请配置相应的绑定权限。
2. 确保明文监听启用了 HTTP/1，`allowed_hosts`、站点及请求限制允许每个域名。装配适配器在启动前逐一检查每个域名是否存在允许该 Host 的明文 HTTP/1 监听。检查允许端口转发，无法验证外网可达性和转发后的实际 Host。模块复用 HTTP 监听。匹配的明文 GET 在路由、重写、代理和缓存之前返回验证内容。启用模块后，验证前缀下的 HTTPS、非 GET 请求及无效、过期或不匹配的 token 返回 404。其他路径仍交给现有业务处理。多台主机或独立 master 之间不共享挑战，请将所有验证请求送到同一实例。
3. 确认接受所选 CA 的条款后使用 `accept_terms = true`。示例使用 [Let's Encrypt 测试环境](https://letsencrypt.org/docs/staging-environment/)，其证书不受普通客户端信任。正式上线时改用 `https://acme-v02.api.letsencrypt.org/directory` 或其他生产 CA，切换目录会使用独立账号和证书。
4. 为 `state_dir` 选择持久化私有目录。相对路径按服务工作目录解析。必须置于静态文件、上传、日志及配置目录之外。Linux 自动创建目录时使用 0700、文件使用 0600。若设置 `process.worker_identity`，确保降权后仍能创建目录或读写预置目录。Windows 应提前限制父目录 ACL，仅允许服务账户和管理员访问。

使用准备好的配置启动服务。以下命令以已修改的示例为例。

```sh
"$maia" run -c examples/acme.toml
```

在另一终端观察日志和 `aeg-maia status -p maia-acme.pid`。首次签发前，等待证书的身份拒绝 TLS 握手，不会回落到其他站点的默认证书。看到 `published certificate site` 后，可用 `openssl s_client -connect example.org:443 -servername example.org -showcerts` 查看证书链。

## 配置约束

| 字段 | 用途 |
| --- | --- |
| `modules.acme.directory` | 必填的 HTTPS 目录 URL。所有 ACME 请求校验 TLS 证书和目标名称，不跟随重定向。 |
| `modules.acme.ca_file` | 可选 PEM 根证书包，替代系统根，仅用于信任 ACME 服务端的 HTTPS 连接。 |
| `modules.acme.email` | 注册账号时使用的可选邮箱。修改后不会更新已注册的账号。 |
| `modules.acme.accept_terms` | 必须显式为 true。 |
| `modules.acme.state_dir` | 私有状态目录，保存账号凭据、证书链、私钥、当前版本、排他锁及重试记录。 |
| `modules.acme.certificate_slots` | 默认 2，可设为 1 至 128。每个槽位预留约 64 KiB 共享内存，单版 PEM 证书链与私钥合计最多 32 KiB。 |
| `modules.acme.certificates` | 至少一个表，数量不能超过预留槽位。每个 `name` 长 1 至 64 字节，仅允许 ASCII 字母、数字、下划线和连字符。每个 `domains` 含 1 至 100 个 DNS 名，忽略大小写，全局不重复。 |

示例将 `memory.region_bytes` 设为 8 MiB，供 HTTP 和两张证书共用。HTTP 自身也会按总预算分配空间。增加槽位时请一起增加预算并用 `check` 检查。首次启用、停用模块，变更 `state_dir` 或槽位数都会改变共享区域布局，需要重启 master。预留容量内增加、删除或调整域名和证书引用可按正常配置流程 reload。

`certificate` 和 `private_key` 都填写同一个 `provider://acme/site`，末段对应证书的 `name`。支持 HTTP 模块默认 TLS、独立监听、站点 TLS 和 `tls.sni`，可与静态 PEM 混用。显式声明的 TLS 名称必须在对应证书的域名列表中。使用国际化域名时请填写 ASCII A-label。暂不支持通配符、IP 标识、DNS-01、TLS-ALPN-01 或要求外部账号绑定的 CA。

在示例基础上为另一个站点增加独立证书时，也要把 `api.example.org` 加入 `allowed_hosts`，并允许其访问明文监听。

```toml
[[modules.acme.certificates]]
name = "api"
domains = ["api.example.org"]

[[modules.http.tls.sni]]
server_names = ["api.example.org"]
certificate = "provider://acme/api"
private_key = "provider://acme/api"
```

## 代码装配与生效流程

[ACME 模块清单](module.toml) 使用同一个 Cargo 包中的 [`register_http`](src/http01.rs) 入口。它先通过 `HttpModule::with_early_handler` 注入验证处理器并注册 HTTP，再注册 ACME。[构建计划](../../builds/acme.toml) 只需引用这份清单，无需另列 HTTP 模块，也无需在运行配置中添加 `phase_modules`、验证路由或新监听。

### 自定义 HTTP-01 接入

每个应用从前三个注册入口中选一个。只有 `register_http` 需要默认的 `http` 特性。若使用自己的 HTTP 接入层，可在依赖 `maia-module-acme` 时设置 `default-features = false`，由自己的处理器调用 `http_01`。

| 接口 | 参数 | 行为 |
| --- | --- | --- |
| `maia_module_acme::register_http` | `&mut Registry` | 注册 Maia HTTP 和 ACME，安装挑战处理器，并检查每个域名能否通过明文 HTTP/1 监听的 Host 与站点选择。 |
| `maia_module_acme::register` | `&mut Registry` | 只注册证书提供方。适用于入口已有独立校验的应用，ACME 不会额外检查明文监听。 |
| `maia_module_acme::register_with_http01` | `&mut Registry, Http01Check` | 注册证书提供方和自定义配置检查。配置了 ACME 时，Core 在规划共享区时调用检查函数，出错会拒绝该配置。 |
| `maia_module_acme::http_01` | `&Arc<SharedMemory>, &str, &str` | 传入 Worker 共享映射、去掉端口的 DNS 主机名和原始 token，返回 `Result<Option<String>, String>`。 |

[`Http01Check`](src/lib.rs) 的类型是 `fn(&Config, &[String]) -> Result<(), String>`。第二个参数汇集所有证书规范化后的域名。回调应检查本地入口配置，返回 `Err` 时指出未覆盖的域名。该检查无法确认公网可达性。

下面的例子适用于已自行注册 Maia HTTP 并安装挑战处理器的应用。它复用 [Maia HTTP 的入口检查](src/http01.rs)。使用其他 HTTP 实现时，把 `check_hosts` 中的逻辑换成对该实现监听和域名规则的检查。

```rust
use aeg_maia::{config::Config, module::Registry};
use maia_module_acme::{Http01Check, register_with_http01};
use maia_module_http::HttpConfig;

fn check_hosts(config: &Config, domains: &[String]) -> Result<(), String> {
    let http = HttpConfig::parse(config.modules.get("http"))?;
    http.validate_cleartext_hosts("v1", domains)
        .map_err(|err| format!("HTTP-01: {err}"))
}

pub fn register_provider(registry: &mut Registry) -> Result<(), String> {
    let check: Http01Check = check_hosts;
    register_with_http01(registry, check)
}
```

运行时，在重写、代理和缓存之前识别明文 GET 请求 `/.well-known/acme-challenge/<token>`。将原始 URI 去掉该前缀后的内容直接交给 [`http_01(&ctx.shared, host, token)`](src/challenge.rs)，其中 `ctx` 是 `WorkerContext`。不要对 token 做 URL 解码。token 长度为 22 至 256 字节，仅允许 ASCII 字母、数字、`-` 和 `_`。按内置处理器的约定，`Ok(Some(proof))` 返回 200 和原样的验证正文，`Ok(None)` 返回 404，读取共享状态失败返回 503。验证响应均设置 `Cache-Control: no-store`。

### 跨 Worker 签发与证书生效

下面以签发和验证落在不同 Worker 的情况为例。首次签发和续期走同一条发布路径。

```mermaid
sequenceDiagram
    participant M as Master
    participant W as 持锁 Worker
    participant S as 共享内存
    participant A as ACME CA
    participant H as 接收请求的 Worker
    participant C as 客户端
    M->>S: 创建验证区和证书槽
    M->>S: 确认当前代已提交
    W->>A: 创建订单并获取授权
    C->>H: 在签发期间发起 TLS 握手
    alt 首次签发且本地无有效证书
        H-->>C: 本次握手失败
    else 正在续期且旧证书有效
        H-->>C: 使用旧证书完成握手
    end
    A-->>W: HTTP-01 挑战和 token
    W->>S: 发布域名、token 的摘要和公钥指纹
    W->>A: 通知验证已就绪
    A->>H: GET /.well-known/acme-challenge/{token}
    H->>S: 按 Host 和原始 token 查询
    S-->>H: 有效的挑战记录
    H-->>A: EarlyRespond 返回 200 和 key authorization
    W->>A: 轮询授权
    A-->>W: 授权通过
    W->>S: 清理挑战记录
    W->>A: 提交 CSR 并下载证书
    A-->>W: 返回证书链
    W->>W: 校验并持久化证书和私钥
    W->>S: 写入备用槽并切换版本
    W-->>H: 通知版本变化
    H->>S: 读取同一版本的证书链和私钥
    H->>H: 发布到本地 TLS 上下文
    C->>H: 新建 TCP TLS 或 QUIC 连接
    H-->>C: 使用新证书完成握手
```

1. master 校验声明，为证书和验证记录分配共享空间。Worker 启动时从磁盘恢复仍有效的证书。没有可用证书的身份暂时拒绝握手，明文 HTTP 继续服务。
2. 整代提交后，一个 Worker 同时持有 master 共享区的健壮互斥锁和状态目录的 `issuer.lock` 文件锁，负责签发。前者确保即使锁文件被替换也只有一个共享内存写入者。两把锁均由后台线程管理，普通请求和 TLS 握手不获取它们。任一正常 Worker 都能接手，避免依赖进程编号。外连使用 Core 的解析器、Connector 和预建的客户端 TLS 策略。单线程 Tokio 执行器在每个启用模块的 Worker 的后台线程中运行。
3. 签发者先将域名与 token 的联合摘要及账户公钥指纹写入共享区，再通知 CA 开始验证。任一 Worker 可在 [PostRead](../../docs/http-phase-engine.md) 阶段按原始请求中的 Host 和 token 查找记录。命中即通过 `EarlyRespond` 返回 200 和 key authorization，响应带 `Cache-Control: no-store`。常规准入、请求校验和日志仍然生效。完成、出错或取消时清除本次记录。换代时立即拒绝旧代的挑战，异常退出遗留的记录在新签发者接管时清除，最长保留 300 秒。
4. 每次申请均生成新的 ECDSA 密钥。发布前检查整条链的有效期交集、DNS 名称、服务端用途、相邻证书签名和私钥匹配关系。若声明了 Key Usage，叶证书必须允许数字签名，签发证书必须允许证书签名。CA 通过受信的 ACME HTTPS 端点提供链，客户端仍须使用自己的信任库验证证书。
5. 签发者先保存版本化 PEM 文件并原子替换 `.current` 指针，再写入共享内存的备用槽并切换版本号。进程间消息只提示版本更新。各 Worker 收到提示后更新本地证书，另有每秒一次的版本检查补偿丢失的通知。若本地激活失败，保留有效的旧快照，60 秒后重试。更新的版本无需等待这次重试。握手只读取本地快照，不访问磁盘、CA 或共享内存。已建立的连接可继续使用，轮换会清除关联 TLS 上下文的恢复缓存。
6. 成功签发不会切换 Worker 代，也不会意外载入正在编辑的配置。显式重载沿用正常的配置校验和换代流程。签发者崩溃后，新持锁者会重新读取持久化版本并补发通知。重复发布同一版本时，只复用内容逐字节一致的不可变文件。

## 续期与恢复

- CA 支持 [ACME Renewal Information](https://www.rfc-editor.org/rfc/rfc9773.html) 时，模块按建议窗口分散续期，带上被替换证书的标识。建议窗口和下次查询时间保存在内存中，换代后会重新查询。有有效建议时，查询间隔限定为 1 分钟至 24 小时。查询失败或建议窗口无效时保留已有计划，没有可用计划时使用本地期限，默认 6 小时后重查。有效期剩余三分之一时最迟开始续期，有效期短于 10 天时按中点计算。策略参考 [Let's Encrypt 集成指南](https://letsencrypt.org/docs/integration-guide/#when-to-renew)。
- 单次请求超时 30 秒，单笔订单总时限 240 秒。失败时保留仍有效的证书，按 1 分钟、10 分钟、100 分钟、24 小时的间隔退避。失败响应中的 `Retry-After` 可延长等待时间，支持秒数和 HTTP 日期，最长 30 天。重试记录与当前证书版本绑定，跨重载和重启保留。过期证书停止用于握手。
- 账户凭据保存在私有目录。证书私钥还会进入兼容升级前后所有 Worker 可访问的共享内存，不通过配置快照或 IPC 消息发送。仅装配可信模块。备份时保护整个目录，历史版本文件不会自动删除，清理前请确认没有进程或指针引用。
- 申请失败时先查 `acme` 日志、目录权限、DNS 与公网 80 端口转发。损坏的当前版本或不匹配的密钥会导致校验失败，应从备份恢复完整版本。请勿在运行期间手工改写状态文件。

## 本地验证

```sh
cargo test --locked --manifest-path modules/acme/Cargo.toml
cargo test --locked --manifest-path modules/acme/Cargo.toml --no-default-features
AEG_MAIA_ACME_TEST_BIN="$PWD/${maia#./}" go -C tools/http-load test -mod=readonly -v -count=1 -timeout=180s ../../modules/acme/tests/acme_test.go
```

最后一条命令需要 Linux、Go 1.22+ 和上述装配产物。[测试 CA](tests/acme_test.go) 只监听回环地址，校验请求签名、nonce、两个域名的并发 HTTP-01 验证和 CSR。测试覆盖三 Worker 下首次签发、ARI 提前续期、本地期限与失败退避、挑战清理、HTTP/1–3 续期期间并发新握手与证书切换、旧连接保持、显式重载、重启复用、强制终止签发者后的接管及状态文件权限。

[性能与验证报告](performance.md) 记录了隔离分支与静态证书基线的对照测试，附复现命令和原始数据。
