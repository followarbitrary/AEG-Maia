# 配置示例

[examples/](../examples/) 只存放 TOML 配置。[Stream 四层代理](../modules/stream/README.md)使用独立的 [stream.toml](../examples/stream.toml)。HTTP 推荐用一个主文件声明监听，每个监听单独导入路由。复制时保留以下三个文件的相对目录结构。

| 文件 | 配置内容 |
| --- | --- |
| [maia.toml](../examples/maia.toml) | 进程、日志、HTTP 公共参数、监听地址和 TLS |
| [listeners/http.toml](../examples/listeners/http.toml) | 8080 的默认路由，包含精确、前缀和正则匹配 |
| [listeners/https.toml](../examples/listeners/https.toml) | 8443 的站点和独立路由，按域名匹配 |

要保留默认手册，将 [html](../html/) 一并复制到启动工作目录，确保 worker 有读取权限。8080 的 `/` 仅匹配首页，`/docs/` 前缀提供目录、章节与资源。使用自己的站点时可以同时替换或移除这两条路由。

主文件保留原来的八个章节。第 5 节列出所有监听共用的 HTTP 选项，第 6 节加载 8080 的路由，第 8 节可启用 8443。配置项旁的英文注释说明其作用和取值。启用可选段时，取消相应表头和设置的注释，保留说明文字和首尾标记。

示例显式设置了进程启动、排空和终止时限，以及重启策略和内存预算。HTTP 各监听合计最多接收 1024 个连接，每个来源 IP 限制为 64，保留缓冲区总预算为 64 MiB。请求头上限为 16 KiB，正文上限为 64 KiB。响应发送完成后，Keep-Alive 单独等待 15 秒，修改 `idle_timeout_ms` 不会改变这个值。访问日志默认省略查询参数。

第 6 节的静态文件、反向代理等可选路由会追加到 8080 监听。要把它们放进 `listeners/http.toml`，将 `[[modules.http.listeners.routes]]` 简写为 `[[routes]]`，子表也去掉 `modules.http.listeners.` 前缀。命名上游组保留在主文件的 `[modules.http.upstreams.*]` 下。

第 6 节的 `OPTIONAL PROXY PROTOCOL` 是一组独立的[双向 PROXY protocol 示例](proxy-protocol.md)，使用 9080 和 9081 两个本地 TCP 端口。启用后仍可直接访问 8080。

## 启动和修改

从仓库根目录使用[装配好的 Maia](../README.md#构建与运行)。默认只开启明文 HTTP，访问 `http://localhost:8080/health` 返回 `ok`。

```sh
aeg-maia check -c examples/maia.toml
aeg-maia run -c examples/maia.toml
```

[准备本地证书](tls.md#装配与运行)后，在主文件中取消 `BEGIN OPTIONAL TLS` 和 `END OPTIONAL TLS` 之间各项设置的注释。保留标记行。检查主配置后，在另一终端执行 `aeg-maia -s reload-if-changed -p aeg-maia.pid`，再分别访问两个端口。

```sh
curl http://localhost:8080/health
curl --cacert certs/localhost.pem https://localhost:8443/health
```

8080 仍返回 `ok`，8443 返回 `admin`。只有 8443 提供 `/admin`。要增加站点，在 HTTPS 文件中追加 `[[sites]]` 和对应的 `[[sites.routes]]`，并在主文件中配置允许的主机名和证书。

`include` 相对于声明它的文件解析，`static_root`、证书、日志和 PID 文件路径相对于启动目录。修改路由后始终对主文件执行 `check`。只替换证书文件时使用 `-s reload`。

`[modules.http]` 下的 `listen`、`routes` 和 `sites` 仍然有效。监听省略 `routes` 和 `sites` 时继承模块级配置。详见[按监听配置独立路由](../modules/http/README.md#按监听配置独立路由)。旧配置如在 `[process]` 下声明了 `listen`，请先按[迁移说明](../README.md#监听资源归属)调整。
