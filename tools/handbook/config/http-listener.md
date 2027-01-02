## 路径与请求方法

### `routes` · 选择处理请求的路由

每个 `[[routes]]` 声明一条路由。导入后它属于当前监听的 [`[[modules.http.listeners.routes]]`](/docs/config/maia/#modules.http.listeners.routes.match_type)。Maia 先选择路径，再查找该路径允许的请求方法。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `match_type` | 决定如何解释 `path`。 | `"exact"` 精确匹配，`"prefix"` 匹配字面前缀，`"regex"` 用正则匹配完整路径。优先级依次为精确、最长前缀、首个命中的正则。 | `"exact"` |
| `path` | 指定请求要匹配的路径，不含查询串。 | 最多 4096 字节。精确和前缀匹配使用以 `/` 开头的规范路径。正则匹配使用非空 ASCII 表达式，如 `'/items/[0-9]+'`。 | `"/"` |
| `method` | 限定请求方法。没有单独的 HEAD 路由时，HEAD 沿用 GET 并省略正文。 | 1 至 32 字节的大写 ASCII 方法名，如 `"GET"`、`"HEAD"` 或 `"POST"`。同一匹配方式和路径最多 32 种方法。 | `"GET"` |

例如 `/users/42` 命中 `/users/`，而 `/users` 缺少末尾的斜杠。`/items/42` 符合数字规则，`/items/abc` 不符合。找不到路径返回 `404`，路径命中但方法不符返回 `405`。

## 静态文件与固定响应

### `routes` · 确定返回内容

首页和章节共用 `html` 目录。`/` 精确匹配首页，`/docs/` 前缀覆盖所有章节与资源。部署自有站点时可一起替换这两条路由。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `static_root` | 保留请求路径，从指定目录读取文件。目录请求读取 `index.html`。 | 非空目录路径，绝对路径或相对启动工作目录的路径。仅限 GET 或 HEAD，不能同时返回非空 `body`。 | 未设置 |
| `body` | 原样返回文本，如 `/health` 返回 `"ok\n"`，`/json` 返回 JSON 字符串。 | UTF-8 字符串，最多 65536 字节。状态码为 `204`、`205` 或 `304` 时须为空。 | `""` |
| `headers` | 为响应设置初始字段。`Content-Type` 指定媒体类型，`X-Example` 是示例自定义字段。 | 字符串键值表，如 `{ "Content-Type" = "application/json" }`。字段名不可重复，具体限制见[响应头规则](/docs/http/routes/)。 | `{}` |
| `status` | 设置固定响应的状态码。示例均省略此项。 | `200` 至 `599`。静态文件路由保留 `200`，实际状态由文件处理结果决定。 | `200` |

`/assets/` 和 `/users/` 都设置了 `body`，访问子路径时仍返回固定文本。若要提供资源文件，可删除对应的 `body`，改用 [`static_root`](/docs/http/static/)。

## 首页压缩

### `routes.compression` · 压缩方式和长度门槛

取消 `OPTIONAL COMPRESSION` 中表头和三个字段的注释，保持该表在第一条路由之后、下一条 `[[routes]]` 之前。这样只有首页参与压缩。省略整张表时不启用压缩。

| 配置项 | 作用 | 可选值与限制 | 默认值 |
| --- | --- | --- | --- |
| `gzip` | 客户端接受 gzip 时允许动态编码。 | `true` 开启，`false` 关闭。可以与 Brotli 同时启用。 | `false` |
| `brotli` | 客户端接受 `br` 时允许动态 Brotli 编码。 | `true` 开启，`false` 关闭。实际编码按请求的 `Accept-Encoding` 协商。 | `false` |
| `min_length` | 已知正文长度时，决定多大的响应才参与动态压缩。 | 非负整数字节数。示例取 `0`，取消长度门槛，其他[压缩条件](/docs/http/compression/)仍然生效。 | `1024` |
| `precompressed` | 允许读取已发布的同名 `.br` 或 `.gz` 文件。 | `true` 或 `false`。只用于静态文件，可独立于动态编码开启。 | `false` |
