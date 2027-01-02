# 生成 AEG Maia 使用手册

手册随默认 HTTP 示例交付。启动后访问 [手册首页](http://127.0.0.1:8080/) 或 [文档目录](http://127.0.0.1:8080/docs/)。页面和图表全部在本地读取，运行服务不依赖文档构建工具。

## 更新页面

在仓库根目录使用 Node.js 22 或更高版本和 npm。首次安装按锁文件下载构建依赖，依赖已安装时生成过程可以离线进行。

```sh
npm --prefix tools/handbook ci --ignore-scripts
npm --prefix tools/handbook run build
npm --prefix tools/handbook test
npm --prefix tools/handbook run check
```

在原 Markdown、构建计划或示例配置中维护内容。`tools/handbook/content.mjs` 选择章节、页面地址、选用段落和归档清单。新增文档时一并登记。图表在构建时转成 SVG，保留可查看的图定义。章节链接在生成时重写，源码引用指向项目仓库。只发布 `html/`，请勿将静态根目录设置为仓库根目录。

[主配置](../../examples/maia.toml)、[HTTP 监听](../../examples/listeners/http.toml)、[HTTPS 站点](../../examples/listeners/https.toml)、[Stream](../../examples/stream.toml) 和 [ACME](../../examples/acme.toml) 的字段说明维护在 `tools/handbook/config/`。三级标题以该示例文件中的 TOML 表路径开始，下方每行依次写配置项、作用、可选值与限制、程序默认值。生成器用表路径和键名创建定位链接及搜索条目。修改示例时请同步核对可选项和内联表，完整示例由生成器直接读取。

修改 [Core 模块接口](../../src/module.rs) 时，同步更新 [Module 与 Registry 的方法签名](../../docs/core-module-api.md)和 [WorkerContext 字段表](../../docs/core-worker-api.md)。`npm --prefix tools/handbook test` 会对照源码检查这两处。修改[创建模块教程](../../docs/core-new-module.md)中的代码时，可在独立的仓库副本里按步骤验证，避免将教学用的 Pulse 编入实际计划。

[Worker 私有内存](../../docs/core-worker-api.md#按需借用缓冲)、[共享内存通用接口](../../docs/core-shared-api.md)、[共享容器](../../docs/core-shared-containers.md)和 [Slab](../../docs/core-shared-slab.md) 使用三列表格，每行分别填写 `类型::方法(参数)`、`返回类型` 和使用说明。前两列使用行内代码。字段写作 `类型.字段`，枚举值写作 `类型::变体`，避免字段与同名方法共用定位链接。测试会核对公开方法签名、字段类型及枚举值的索引。

`build` 生成静态站点，`check` 在内存中重新生成并检查文件、链接和锚点。修改文档后应将生成结果一起交付。站点首页使用 `assets/maia.svg`，多尺寸图标来自 `assets/maia.ico`。

### 维护接口索引和原文链接

[QUIC 应用](../../docs/core-quic-api.md)、[控制消息](../../docs/core-ipc-api.md)、[进程状态](../../docs/core-status-api.md)和 [HTTP 接口](../../docs/http-rust-api.md)等页面启用 `methods: true` 后，接口表使用三列。首列仅放一个行内代码标识符，如 `Application::poll`、`Packet::encode(&self)` 或 `RuntimeStatus.workers`。每页的限定名称必须唯一。搜索短名称或限定名称均可定位到表格行。正文有右侧目录的页面会自动生成可在窄屏展开的本页目录。

页面下方的“原文”指向仓库 `master` 上的源文件。手册测试会检查本地路径，发布前仍应核对新文件是否已纳入提交。可在仓库根目录执行 `git status --short --untracked-files=all`，检查 Markdown、配置说明、生成器和 `html/`。待对应源文件进入 `master` 后再对外发布静态目录，避免读者访问尚未发布的原文。部署包只需包含静态产物，仓库原文不依赖 HTTP 服务转发。

## 更新实测数据

第九章只发布与当前程序输入一致的实测数据。HTTP 与 Core UDP 重载、Stream 转发各自保留受测提交号、装配依赖锁、环境和原始记录，详见[性能报告](report/README.md)。程序输入变更后请重新生成页面。未完成复测时，报告页显示“当前版本尚无实测数据”。文档、导航和样式的修改不会改变程序构建身份。

维护者在受测提交的干净源码中计算程序输入摘要，连同基础批次的完整提交号写入 `tools/handbook/program.json`。摘要覆盖 Rust 源文件、构建清单、依赖锁文件、构建计划、HTTP 与 Core UDP 负载工具，排除独立测试目录及文件末尾受条件编译保护的单元测试模块。Stream 补测使用相同的程序输入摘要，另由 `stream.sha256` 校验新增的负载工具源码和测量记录。构建器先核对程序输入，再验证两个批次的摘要和记录。请在复测后一起更新原始记录、摘要和 `report/measurements.mjs` 的版本约束。原始记录不进入 `html/`。

```sh
git rev-parse HEAD
node --input-type=module -e "import { inputsDigest } from './tools/handbook/revision.mjs'; console.log(inputsDigest())"
```

## 部署示例

在启动工作目录保留 `examples/`、`html/` 和装配好的可执行文件。使用 `aeg-maia check -c examples/maia.toml` 核对配置，随后运行 `aeg-maia run -c examples/maia.toml`。验证首页、章节和健康检查后再切换访问入口。单独更新站点时可在运行目录外准备新目录，验证后替换静态目录。

以下命令在 Linux 上打包默认装配的发布程序、默认 HTTP 配置、手册和许可。在仓库根目录完成默认发布构建后执行。解压后在解压目录中运行 `./aeg-maia run -c examples/maia.toml`。

```sh
npm --prefix tools/handbook run check
tar -czf target/maia-http-example.tar.gz LICENSE html examples/maia.toml \
  examples/listeners/http.toml examples/listeners/https.toml \
  -C target/assembled/default/target/release aeg-maia
```
