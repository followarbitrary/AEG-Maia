# 入站 mTLS 与 SNI 通配符

[返回 TLS 文档](tls.md) · [HTTP 站点与 Host 校验](../modules/http/README.md#虚拟主机与独立站点)

## 在示例中启用客户端认证

按[装配与运行](tls.md#装配与运行)准备服务端证书并启用[主配置](../examples/maia.toml)的 `OPTIONAL TLS` 段。准备好签发客户端证书的 CA 文件后，将以下两行放在现有的 `[modules.http.tls]` 表内、`[modules.http.tls.session]` 表头之前。

```toml
client_auth = "required"
client_ca_file = "certs/client-ca.pem"
```

8443 上的 [`localhost` 站点](../examples/listeners/https.toml)现在要求客户端提供受信任的证书，验证通过后 `/health` 返回 `admin`。[8080 的明文路由](../examples/listeners/http.toml)仍为 `/health` 返回 `ok`，没有 `/admin`。如需把更多路径限制在需要客户端证书的监听上，只在该监听的路由文件中声明这些路径。

## 内联监听与通配符证书

以下是独立的内联配置示例。HTTP/1.1、HTTP/2 和 HTTP/3 使用同一组客户端 CA。所有客户端都必须持有受信任的证书。`api.edge.test` 使用独立的服务端证书，`www.edge.test` 使用通配符证书。两个域名都必须通过 HTTP 的 Host 检查。

```toml
[modules.http]
listen = [{ address = "127.0.0.1:8443", versions = ["v1", "v2", "v3"], tls = true }]
allowed_hosts = ["api.edge.test", "www.edge.test"]

[modules.http.tls]
certificate = "certs/wildcard-chain.pem"
private_key = "certs/wildcard-key.pem"
server_names = ["*.edge.test"]
unknown_sni = "reject"
missing_sni = "reject"
client_auth = "required"
client_ca_file = "certs/client-ca.pem"

[[modules.http.tls.sni]]
server_names = ["api.edge.test"]
certificate = "certs/api-chain.pem"
private_key = "certs/api-key.pem"

[[modules.http.routes]]
path = "/health"
body = "ok\n"
```

内联监听需要显式设置 `tls = true` 才会使用 `[modules.http.tls]` 中的客户端认证策略。同时省略 `routes` 和 `sites` 的监听共享模块顶层路由和站点。若还有其他入口，请检查[各监听的路由范围](../modules/http/README.md#按监听配置独立路由)，避免通过明文监听公开需要客户端证书的路径。

## 客户端证书

| `client_auth` | 不提供客户端证书 | 提供客户端证书 | `client_ca_file` |
|---|---|---|---|
| `off`（默认） | 允许 | 服务端不请求证书 | 必须省略 |
| `optional` | 允许 | 必须验证通过 | 必填 |
| `required` | 拒绝 | 必须验证通过 | 必填 |

- [核心上下文](../src/net/tls/context.rs)在握手时使用 rustls 校验客户端证书链和握手签名。仅信任指定 PEM 文件中的信任锚，文件上限为 1 MiB。系统 CA 和出站代理的 `ca_file` 不参与入站校验。
- 每个 `TlsContextSpec` 的客户端认证策略覆盖该上下文的全部服务端证书。可以[按监听配置不同的客户端认证策略](../modules/http/README.md#按监听配置协议和-tls)。同一监听上的站点和路由均无法覆盖该策略。未启用 CRL 或在线吊销检查。
- 业务代码可从 `TlsHandshakeInfo.client_cert_sha256` 获取已验证客户端叶证书 DER 的 SHA-256 指纹。匿名连接和出站连接返回 `None`。HTTP 日志模板可显式使用 `{tls_client_cert_sha256}` 记录 64 位小写十六进制指纹，缺失时显示 `-`。客户端证书不会自动转发给上游。
- 同代同一 worker 内的会话恢复会沿用原认证身份。若要求每次连接都重新提交证书，可将 `[modules.http.tls.session]` 下的 `enabled` 改为 `false`，同时保持 `[modules.http]` 下的 `http3_zero_rtt` 关闭。替换 CA、证书或私钥后请用 `-s reload` 强制重载。仅文件内容变化时，`-s reload-if-changed` 会跳过重载。候选配置校验失败时旧代继续服务。新代不会复用旧代的会话缓存。

直接用 Rust 结构体字面量构造入站上下文时，原有配置可补上 `client_auth: ClientAuth::Off` 和 `client_ca_file: None`，或沿用 `..Default::default()`。自行构造 `TlsHandshakeInfo` 测试快照时，匿名连接使用 `client_cert_sha256: None`。

## SNI 选择次序

1. 首先查找精确名称，忽略 ASCII 字母大小写。
2. 其次查找以 `*.` 开头的映射。星号必须占据完整的最左标签，后缀至少有两个 DNS 标签。`*.edge.test` 匹配 `www.edge.test`，不匹配 `edge.test` 或 `a.b.edge.test`。
3. 未命中时应用 `unknown_sni`。未发送 SNI 时单独应用 `missing_sni`。两者默认均为 `fallback`，使用顶层证书。

顶层 `tls.server_names` 和额外的 `tls.sni[].server_names` 都接受通配符。相同模式不能重复声明，允许精确映射覆盖通配符。站点证书的名称、上游校验名称仍须是精确 DNS 名。通配符只影响握手时的证书选择，HTTP 路由、`allowed_hosts` 和跨站检查各自生效。部署时应确保证书 SAN 覆盖对应域名。

## 验证

以下命令都假定 `client-chain.pem` 的签发者受 `client-ca.pem` 信任。去掉 `--cert` 和 `--key` 后应无法得到 HTTP 响应。支持 HTTP/3 的 curl 可将 `--http1.1` 改为 `--http3-only` 检查 QUIC。

使用主配置和本机开发证书时，应收到 `admin`。

```sh
curl --http1.1 --noproxy '*' --resolve localhost:8443:127.0.0.1 \
  --cacert certs/localhost.pem \
  --cert certs/client-chain.pem --key certs/client-key.pem \
  https://localhost:8443/health
```

使用内联监听示例时，假定两张服务端证书都由 `server-ca.pem` 签发。访问 `api.edge.test` 应收到 `ok`。

```sh
curl --http1.1 --noproxy '*' --resolve api.edge.test:8443:127.0.0.1 \
  --cacert certs/server-ca.pem \
  --cert certs/client-chain.pem --key certs/client-key.pem \
  https://api.edge.test:8443/health
```
