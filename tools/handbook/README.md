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

`build` 生成静态站点，`check` 在内存中重新生成并检查文件、链接和锚点。修改文档后应将生成结果一起交付。站点首页使用 `assets/maia.svg`，多尺寸图标来自 `assets/maia.ico`。

## 更新实测数据

第九章只发布与当前程序构建一致的一次实测。受测构建的完整提交号、版本、环境和原始记录保存在 `tools/handbook/report/measurements/`。页面只使用通过校验的数值。代码或依赖变更后请重新生成页面。未完成复测时，报告页显示“当前版本尚无实测数据”。文档、导航和样式的修改不会改变程序构建身份。

维护者在受测提交的干净源码中计算程序输入摘要，连同完整提交号写入 `tools/handbook/program.json`。摘要覆盖 Rust 源文件、构建清单、依赖锁文件、构建计划和负载工具，排除独立测试目录及文件末尾受条件编译保护的单元测试模块。构建器先核对摘要，再验证提交号和本批记录。请在复测后一起更新原始记录、摘要和 `report/measurements.mjs` 的版本约束。原始记录不进入 `html/`。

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
