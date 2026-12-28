# Windows HTTP/3 旧端兼容补丁

[`0eb65e2-windows.patch`](0eb65e2-windows.patch) 适用于从 `0eb65e2` 直接升级到支持握手转发的新版。旧端与接管端使用同一个 UDP 地址，无需额外入口、备用实例或暂停新建连接。见[压测方法和结果](../../../../docs/http3-direct-upgrade.md)。

**部署时点很重要。** 必须在旧端接入这批连接之前运行兼容构建。替换磁盘上的文件不会改变正在运行的原版进程。原版到兼容版的那一次热升级仍有同样的风险。补丁只回移了旧端接收逻辑，接管端应使用本仓库新版。未验证两个兼容版之间的升级。

## 构建

在仓库根目录使用 PowerShell 7，按[Windows 构建说明](../../../../docs/windows-upgrade.md#复现)准备工具链。以下命令在独立工作树应用补丁，并将两个程序分别保存，保留当前分支和工作区。

```powershell
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$patch = (Resolve-Path tools/http-load/upgrade/legacy/0eb65e2-windows.patch).Path
$legacy = 'target/legacy-0eb65e2'
git worktree add --detach $legacy 0eb65e2fe5113110ddd700fe5a25eebc004a345c
git -C $legacy apply --check $patch
git -C $legacy apply $patch
Push-Location $legacy
try {
    cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
} finally {
    Pop-Location
}
$exe = 'target/assembled/default/target/release/aeg-maia.exe'
$compat = 'target/0eb65e2-compat.exe'
Copy-Item -LiteralPath "$legacy/$exe" -Destination $compat
cargo run --locked --manifest-path tools/maia-build/Cargo.toml -- build --plan builds/default.toml --output-dir target/assembled/default --release
go -C tools/http-load build -o ../../target/upgrade-load.exe ./upgrade
```

## 直连验证

使用同一份旧端构建发起每轮测试。每次调用都在独立的临时目录和回环端口启动服务。`-initial-bin` 只用于第零代。首轮升级以及之后的每一轮都由 `-bin` 指定的新版接管。

```powershell
$common = @('-mode', 'h3', '-initial-bin', $compat, '-bin', $exe, '-drain-wait', '60s', '-stop-wait', '60s')
& target/upgrade-load.exe @common -workers 2 -clients 128
& target/upgrade-load.exe @common -workers 2 -clients 256
& target/upgrade-load.exe @common -workers 4 -clients 256 -h3-trace-repeats
& target/upgrade-load.exe @common -workers 4 -clients 512 -h3-trace-repeats
& target/upgrade-load.exe @common -workers 2 -clients 512
& target/upgrade-load.exe @common -workers 4 -clients 256 -steps 100 -interval 300ms -h3-probe-sockets 64
```

检查 `steps[0].activation_health_ok`、全程 `traffic.errors` 和 `traffic.client_packets.finish`。进程观察期限为 60 秒，客户端集中上传仍有 20 秒期限。两项等待参数都不控制探针。

## 适用范围

- 旧端在 Windows 二进制交接后接收匹配旧连接的握手报文。首个请求只允许双向流 0，宽限最多 200 毫秒，握手和排空期限仍生效。普通重载和回滚不启用宽限。
- 旧端每轮最多读取 64 条升级消息。处理过消息后立即进入下一轮，仍先处理控制消息。空闲时检查管道并短暂休眠。
- 兼容构建从连接建立时起就对 Windows HTTP/3 客户端请求流公告 8 KiB 初始接收额度，随消费和预算增长。连接级、单向流和默认自定义 QUIC 应用的额度保持原值。此补丁面向旧版单接收方架构。
