# Worker 绑核、降权与资源限制

以下为 Linux 示例。将设置合入现有的 `[process]` 表，使用本机为服务分配的非 root UID 和 GID，并按部署环境调整资源预算。省略这三项配置时，Worker 继承 Master 的 CPU 掩码、身份和资源限额。

```toml
[process]
workers = 4
worker_cpu_affinity = "auto"
worker_identity = { uid = 1001, gid = 1001 }

[process.worker_limits]
nofile = 65536
core_bytes = 0
address_space_bytes = 4294967296
```

## 绑核

- Linux 和 Windows 支持 `worker_cpu_affinity`。默认值 `[]` 让操作系统在原掩码范围内调度。设为 `"auto"` 时，按允许的逻辑 CPU 编号升序循环分配。例如允许 1、3 两个 CPU 时，四个 Worker 依次绑定 1、3、1、3。
- Linux 可选 `worker_cpu_affinity = "auto_avoid_rx"`。Master 在准备每一代时读一次 `/proc/softirqs`，按允许核的 `NET_RX` 累计次数升序循环分配，次数相同时优先较小的核编号。读取失败、列缺失或格式异常时回退到 `"auto"`。`check` 只校验掩码，Windows 拒绝此选项。旧版 Worker 无法识别新选项，升级后再启用。
- 也可指定 `worker_cpu_affinity = [1, 3, 3, 1]`。列表长度须等于 `workers`，允许重复。编号按平台的实际掩码解释。Linux 使用 `cpu_set_t`，Windows 使用主处理器组内的进程掩码。目标平台的 `check` 会检查允许范围，macOS 只做结构校验。
- Master 保持原掩码。分配依据是本代的启动顺序，跨代复用或跳过进程槽位不会错位。同代补拉沿用原分配。重载可重新分配 CPU，排空中的 Worker 保持原设置。CPU 下线或可用掩码改变导致无法绑定时，该 Worker 启动失败。

`NET_RX` 包括回环和其他设备的流量。累计次数不能代表当前收包耗时，启动后也不会跟随 IRQ 迁移。建议在典型负载下对比两次 `/proc/softirqs` 和 `/proc/interrupts`，结合 [P99.9 与吞吐实测](http3-worker-tails.md)选择。收包核固定时可显式指定其余核。绑核不改变 IRQ 路由或宿主机对 vCPU 的调度。

## 特权进程的职责

Linux 中由前台 Master 保留启动身份。以具备相应权限的账号启动后，Master 负责绑定监听端口、管理 PID 文件、准备共享内存、读取配置和证书、打开日志、重载及补拉。它不处理业务请求。Worker 继承已打开的监听、日志和本代 TLS 上下文。换证时使用 `-s reload`，仅替换 PEM 文件不会触发 `-s reload-if-changed`。

`worker_identity` 要求同时填写非零的数字 UID 和 GID，最大值为 4294967294。新增、更改或删除身份配置都要重启 Master，避免漏写配置后启动高权限 Worker。Linux 子进程在创建日志线程和调用模块 `start` 前执行以下步骤。

1. 应用 CPU 亲和性和资源限额。
2. 清空附加组，设置实际、有效、保存的 [GID 和 UID](https://man7.org/linux/man-pages/man2/setresuid.2.html)，清空[有效、许可和可继承能力](https://man7.org/linux/man-pages/man2/capset.2.html)，启用 [no_new_privs](https://man7.org/linux/man-pages/man2/PR_SET_NO_NEW_PRIVS.2const.html)。
3. 身份切换会清除[父进程死亡信号](https://man7.org/linux/man-pages/man2/PR_SET_PDEATHSIG.2const.html)，因此随后重新设置 SIGKILL 并复查父 PID。Master 异常退出时 Worker 不会遗留监听。

只有配置身份时才执行第 2 步。若目标 UID 与 Master 的实际、有效 UID 均不同，Master 必须保留有效的 `CAP_KILL`，以便在启动回滚和强制停机时终止已降权的子进程。Master 在每次 fork 前检查这一条件，权限不足时不创建该子进程。操作权限不足或任一设置失败时，Worker 退出，候选代回滚。首次启动失败时没有旧代可以接管。`check` 不切换身份或实际设置资源限额。

部署时让服务账号只能读取必要的静态目录、解析器配置和业务文件。配置、证书、日志目录和可执行文件的写权限应保留给管理账号。降权不会隔离同一地址空间中的可信模块，Worker 仍持有 TLS 私钥对应的签名能力。模块注册、配置校验等 Master 回调同样需要受信任。Windows 会拒绝 Linux 的身份及限额配置。

## 硬限制

只为列出的项目调用 [setrlimit](https://man7.org/linux/man-pages/man2/getrlimit.2.html)，软、硬上限都设为指定值。重载对新代生效，同代补拉重新应用配置。Master 保持原限额，需要为跨代并存的监听、控制通道、日志和临时描述符预留空间。

| 配置键 | Linux 限额 | 单位和注意事项 |
| --- | --- | --- |
| `nofile` | `RLIMIT_NOFILE` | 可分配的最大描述符编号加一，需覆盖监听、客户端、上游连接和内部 FD |
| `address_space_bytes` | `RLIMIT_AS` | 虚拟地址空间字节数，计入继承的映射、线程栈和堆，区别于常驻物理内存 |
| `cpu_seconds` | `RLIMIT_CPU` | 每个进程生命周期内累计 CPU 秒数，达到硬限额会终止 Worker，长驻服务慎用 |
| `file_size_bytes` | `RLIMIT_FSIZE` | 可写文件的最大字节数，含继承的日志文件，超限可能收到 SIGXFSZ |
| `core_bytes` | `RLIMIT_CORE` | 普通 core 文件最大字节数，0 禁用，管道式系统转储另行管理 |
| `nproc` | `RLIMIT_NPROC` | 按实际 UID 统计线程，包括其他进程和排空代。规划时须覆盖日志、解析器等线程，root 等有例外 |

仅 `core_bytes` 和 `file_size_bytes` 可为 0。首次上线前应核对系统上限、峰值并发和重载时的开销。过低的限额会导致分配失败或进程退出，持续补拉失败会触发 `process.restart` 的重试上限。

## 核验

在 Linux 上以有权查看进程信息的账号运行。将 PID 路径替换为实际值。

```sh
master=$(cat aeg-maia.pid)
for pid in "$master" $(cat "/proc/$master/task/$master/children"); do
    echo "PID $pid"
    grep -E '^(Uid|Gid|Groups|CapEff|NoNewPrivs|Cpus_allowed_list):' "/proc/$pid/status"
    cat "/proc/$pid/limits"
done
```

[进程测试](../tests/runtime/worker_policy.rs)验证限额生效、重载回滚、补拉、Master 异常退出和身份不变。[入站 TLS 测试](../tests/https_runtime/inbound_tls.rs)验证 Worker 在无权打开证书目录时仍可使用 Master 准备的证书和日志，且 CA 轮换可正常生效。需要 root 的两项测试仅在隔离的 Linux 测试环境中显式启用，见 [CI](../.github/workflows/ci.yml)。
