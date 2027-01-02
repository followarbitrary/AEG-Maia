// These documents remain in the repository. Never publish or index them.
export const archived = [
  'docs/benchmarks/linux/logging.md',
  'docs/benchmarks/shared-memory/README.md',
  'docs/benchmarks/shared-memory/hot.md',
  'docs/benchmarks/shared-memory/pause-load.md',
  'docs/benchmarks/shared-memory/pause-observe.md',
  'docs/benchmarks/shared-memory/pause.md',
  'docs/benchmarks/shared-memory/profile-control.md',
  'docs/benchmarks/shared-memory/profile.md',
  'docs/benchmarks/shared-memory/steady.md',
  'docs/benchmarks/shared-memory/tail.md',
  'docs/benchmarks/shared-memory/validation.md',
  'docs/http-measurements.md',
  'docs/http-phase-tail.md',
  'docs/http-proxy-baselines.md',
  'docs/http-proxy-linux.md',
  'docs/http-static.md',
  'docs/http3-admission.md',
  'docs/http3-closed.md',
  'docs/http3-competition.md',
  'docs/http3-direct-upgrade.md',
  'docs/http3-epoll.md',
  'docs/http3-fixed-rate.md',
  'docs/http3-get-latency.md',
  'docs/http3-get-residency.md',
  'docs/http3-performance.md',
  'docs/http3-phase-tail.md',
  'docs/http3-scale.md',
  'docs/http3-steady.md',
  'docs/http3-tail.md',
  'docs/http3-upload-cutover.md',
  'docs/http3-wakeup.md',
  'docs/http3-worker-steady.md',
  'docs/http3-worker-tails.md',
  'docs/http3-workers.md',
  'docs/linux-performance.md',
  'docs/proxy-protocol-performance.md',
  'docs/udp/linux-performance.md',
  'docs/windows-performance.md',
  'docs/windows-upgrade.md',
  'modules/acme/performance.md',
  'tools/http-load/upgrade/legacy/README.md',
];

// Keep whole fenced blocks intact. Select material by named boundaries so
// edits to the source do not silently shift the section being published.
function cut(source, text, start, end) {
  const from = start ? text.indexOf(start) : 0;
  const to = end ? text.indexOf(end, from + 1) : text.length;
  if (from < 0 || to <= from) {
    throw new Error(source + ': missing handbook boundary ' + (from < 0 ? start : end));
  }
  return text.slice(from, to).trim();
}

function fence(language, body) {
  return '```' + language + '\n' + body.trimEnd() + '\n```';
}

function archivedLink(source, text) {
  for (const [, path] of text.matchAll(/\]\(<?([^#>)\s]+)/g)) {
    const resolved = new URL(path, 'file:///' + source);
    if (archived.includes(resolved.pathname.slice(1))) return true;
  }
  return false;
}

// In mixed guides, standalone references to benchmarks are often the final
// sentence of an otherwise useful paragraph. Handle inline references before
// this pass. Fail on new ambiguous references rather than deleting advice.
function publish(source, text) {
  let code = false;
  let promote = text.startsWith('### ');
  const output = [];
  for (let line of text.trim().split('\n')) {
    if (line.startsWith('```')) code = !code;
    if (code || line.startsWith('```')) {
      output.push(line);
      continue;
    }
    if (/^## /.test(line)) promote = false;
    if (promote && line.startsWith('###')) line = line.slice(1);
    if (line.includes('](')) {
      line = line.split(/(?<=。)/u).filter(sentence => {
        if (!archivedLink(source, sentence)) return true;
        if (/^(详见|参见|见|连接分配、CPU|多 worker 反代回归场景|排查负载相关问题时|旧版时间轮|读历史基准|\[Windows 性能报告\]|\[分机报告\]|\[性能与验证报告\])/.test(sentence)) return false;
        throw new Error(source + ': review archived link in ' + sentence);
      }).join('');
    }
    if (line || output.at(-1)) output.push(line);
  }
  if (code) throw new Error(source + ': incomplete code block');
  return output.join('\n').trim();
}

export function chapters(read) {
  const cache = new Map();
  function load(source) {
    if (!cache.has(source)) cache.set(source, read(source).replaceAll('\r\n', '\n'));
    return cache.get(source);
  }
  function page(source, slug, title, markdown) {
    return { slug, title, source, markdown: publish(source, markdown) };
  }
  function guide(source, prepare = text => text) {
    const text = prepare(load(source).replace(/^# .+\n+/, ''));
    const part = (start, end) => cut(source, text, start, end);
    const article = (slug, title, start, end) => page(source, slug, title, part(start, end));
    article.part = part;
    return article;
  }

  const root = guide('README.md', text => text
    .replace(/、\[R4 设计与复审\].*?和\[Windows 直收验收\]/, '和[Windows 直收验收]')
    .replace(/和\[Linux 分片微基准与 HTTP 对照\]\([^)]+\)/, '')
    .replace('它不是旧基准里的 Box LLRB，也不是 BTreeMap。', '')
    .replace(/^# 可选，单 worker 回环对照.*\n.*\n/m, '')
    .replace(/<a name="[^"]+"><\/a>/g, ''));
  const index = guide('docs/README.md', text => text
    .replace('R4 设计与复审', '交接场景')
    .replace('定时器运行时与性能', '定时器运行时')
    .replace(/ · \[队列维护\].*\|/, ' |'));
  const plans = ['default', 'http-only', 'https', 'stream', 'acme', 'core-only'];
  const planBody = plans.map(name => {
    const source = 'builds/' + name + '.toml';
    return '## ' + source + '\n\n' + fence('toml', load(source));
  }).join('\n\n');
  function example(slug, title, filename, intro, sections = [slug]) {
    const source = 'examples/' + filename + '.toml';
    const reference = page(source, slug, title, [
      intro,
      '**默认值**指省略配置项时程序采用的值，范围包含两端。' +
        (slug === 'maia' ? '搜索字段名或完整路径（如 [`process.workers`](#process.workers)）可直达说明。启用可选段时，只取消表头和配置项的注释。' : ''),
      fence('toml source', load(source)),
      ...sections.map(name => load('tools/handbook/config/' + name + '.md').trim()),
    ].join('\n\n'));
    return { ...reference, settings: true };
  }

  const http = guide('modules/http/README.md', text => text
    .replace('换代边界与实测', '换代边界')
    .replace(/\[并发上传时的重复发送\]\([^)]+\)/, '并发上传时的重复发送')
    .replace(/^  解析微基准：.*$/m, '')
    .replace('和[性能报告索引](../../docs/README.md#按问题查性能报告)', ''));
  const phases = guide('docs/http-phase-engine.md', text => text
    .replace(/^\[返回文档目录\].*\n+/, '')
    .replace(/^在基线 .*$/m, '')
    .replace('实测中，立即发送连接关闭帧甚至固定延后关闭都可能使客户端丢掉已确认但尚未读取的正文。', ''));
  const quic = guide('docs/quic-workers.md', text => text
    .replace(/Linux 回环压测时，.*$/m, '')
    .replace(/^Windows 的 `0eb65e2`.*$/m, '')
    .replace(/^选定版在 Linux ARM64.*$/m, '')
    .replace(/^\[Windows 并发升级复测\].*?。/m, '')
    .replace(/^\[Linux ARM64 分流复测\].*?情况。/m, ''));
  const timer = guide('docs/timer-runtime.md', text => text
    .replace(/^\[返回文档目录\].*\n+/, '')
    .replace('，**不是 BTreeMap，也不是旧基准的 Box LLRB**', '')
    .replace(/第 8 节记录 .*当时版本的结果。/, ''));
  const tls = guide('docs/tls.md');
  const acme = guide('modules/acme/README.md');
  const dev = guide('docs/module-assembly.md', text => text
    .replace('对比测试应让两版共用同一份应用锁文件。', ''));
  const worker = guide('docs/worker-process.md', text => text
    .replace('对比两次', '检查两次')
    .replace(/，结合 \[P99\.9 与吞吐实测\]\([^)]+\)选择/, '，根据实际收包负载选择 CPU'));
  const udp = guide('docs/udp-sessions.md', text => text
    .replace(/两池各 32 端口、.*?保留一个候选端点。/, '')
    .replace(/ · \[Linux 容量预检\]\([^)]+\)/, '')
    .replace(/^\| 核对实现和实测范围 .*$/m, '')
    .replace(/^\[查看原始验收时序图\].*$/m, '')
    .replace('[大表分批退出](udp/linux-performance.md)', '大表分批退出'));
  const windows = guide('docs/udp/windows-udp-feasibility.md', text => text
    .replace(/^\*\*容量变化。.*$/m, '')
    .replace(/^\[首次 Windows CI 日志\].*$/m, ''));
  const loadTest = guide('tools/http-load/README.md', text => text
    .replace('，即使附加延迟和丢包均为零，也应分组比较', '')
    .replace('比较多轮时可同时看均值和截止快照', '可同时看均值和截止快照'));
  const echoPath = 'modules/echo/src/lib.rs';
  const echo = load(echoPath);

  // Reuse scenario illustrations only. The surrounding UDP proposals describe
  // an earlier protocol. Do not include their prose or their message sequences.
  const reviewPath = 'docs/udp/maia-udp-review.md';
  const windowsPath = 'docs/udp/windows-udp-feasibility.md';
  function diagram(source, heading) {
    const section = cut(source, load(source), heading, '\n## ');
    const block = section.match(/^```mermaid\n[\s\S]*?^```$/m);
    if (!block) throw new Error(source + ': missing diagram under ' + heading);
    return block[0];
  }

  return [
    {
      id: 'start', title: '快速开始', intro: '从仓库根目录装配并启动第一个 HTTP 服务。默认构建要求 Rust 1.85 或更高版本，示例监听 127.0.0.1:8080。',
      pages: [
        page('README.md', '', '启动第一个服务', [
          '## 构建与运行',
          '默认计划包含 HTTP 和 Echo 模块，示例只启用 HTTP。其他装配方式见[选择构建计划](/docs/config/plans/)。',
          root.part('### Linux 快速开始', '### 选择构建计划')
            .replaceAll('### Linux 快速开始', '## Linux 快速开始')
            .replaceAll('### Windows 快速开始', '## Windows 快速开始'),
          '## 访问手册',
          root.part('启动后打开 [AEG Maia 使用手册]', '### Linux 快速开始'),
        ].join('\n\n')),
        page('README.md', 'overview', '认识 AEG Maia', [
          '## 项目概览',
          root.part('AEG Maia 是面向', '\n[构建与运行]'),
          '## 编译环境与运行配置',
          root.part('使用 Rust 2024', '启动后打开 [AEG Maia 使用手册]'),
          root.part('## 尚未扩展'),
        ].join('\n\n')),
        index('topics', '按任务查阅', '## 开发与运行', '## 按问题查性能报告'),
      ],
    },
    {
      id: 'config', title: '配置参考', intro: '区分构建计划与运行配置，按监听拆分文件，查阅完整的 TOML 示例。',
      pages: [
        guide('docs/config-examples.md')('', '主配置与监听文件'),
        page('README.md', 'include', '配置层级与 include', [
          root.part('### 用 include 拆分配置', '### 按配置变化重载'),
          // Keep bookmarks to the old process table useful without duplicating the reference.
          '<a id="配置与换代"></a>进程参数和默认值见[主配置 maia.toml](/docs/config/maia/#1-进程与-worker)。换代过程和失败处理见[配置重载与回滚](/docs/ops/reload/)。',
        ].join('\n\n')),
        page('README.md', 'plans', '选择构建计划',
          root.part('### 选择构建计划', '### 进程控制与 PID 文件') + '\n\n' + planBody),
        example('maia', '主配置 maia.toml', 'maia',
          '示例在 `127.0.0.1:8080` 提供 HTTP 服务，路由来自 [listeners/http.toml](/docs/config/http/)。修改后在仓库根目录执行 `aeg-maia check -c examples/maia.toml`。',
          ['core', 'http', 'routes', 'optional']),
        example('http', 'HTTP 监听示例', 'listeners/http',
          '此文件为 [主配置的 8080 监听](/docs/config/maia/#modules.http.listeners.include)提供七条路由。监听地址和协议在主文件中设置。修改后执行 `aeg-maia check -c examples/maia.toml`。',
          ['http-listener']),
        example('https', 'HTTPS 站点示例', 'listeners/https',
          '先[准备证书](/docs/tls/)，在[主配置](/docs/config/maia/#modules.http.tls.certificate)中启用 `OPTIONAL TLS`。8443 监听会导入此文件。修改后执行 `aeg-maia check -c examples/maia.toml`。',
          ['https-site']),
        example('stream', 'Stream 示例', 'stream',
          '使用 [Stream 构建计划](/docs/config/plans/#buildsstreamtoml)装配程序，执行 `aeg-maia check -c examples/stream.toml`。TCP 和 UDP 在 `127.0.0.1:9000` 分别接入，按[四层代理说明](/docs/stream/)准备后端。'),
        example('acme', 'ACME 示例', 'acme',
          '使用 [ACME 构建计划](/docs/config/plans/#buildsacmetoml)装配程序。先按[签发说明](/docs/tls/acme/)替换示例域名、邮箱和状态目录，再执行 `aeg-maia check -c examples/acme.toml`。检查配置不会申请证书。'),
      ],
    },
    {
      id: 'core', title: 'Core 运行时', intro: '从零创建并重载业务模块，查阅生命周期回调、Worker 服务、网络与共享内存接口。',
      pages: [
        root('', '架构与启动', '## Core 架构', '## 边界与结构'),
        guide('docs/core-new-module.md')('new-module', '从零创建业务模块'),
        guide('docs/core-module-api.md')('module-api', 'Module 与 Registry 接口'),
        { ...guide('docs/core-worker-api.md')('worker-api', 'WorkerContext 与运行时服务'), methods: true },
        { ...guide('docs/core-status-api.md')('status-api', '进程状态与配置类型'), methods: true },
        { ...guide('docs/core-network-api.md')('network-api', 'Core 网络接口'), methods: true },
        { ...guide('docs/core-quic-api.md')('quic-api', 'QUIC 应用与客户端接口'), methods: true },
        root('workers', '模块与事件循环', '## 边界与结构', '### 监听资源归属'),
        root('listeners', '监听、连接与解析', '### 监听资源归属', '## 配置与换代'),
        root('timer', '定时器接口', '## 定时器：进程私有双后端与公共接口', '## 核心 TLS 与 HTTP 内部 HTTPS 适配'),
        timer('timer-runtime', '定时器调度', undefined, '### 微基准必须区分'),
        root('ipc', 'IPC 与内存', '## IPC 与内存', '## 验证'),
        { ...guide('docs/core-ipc-api.md')('ipc-api', '控制消息与 Linux 平台接口'), methods: true },
        guide('docs/shared-memory.md')('shared-memory', '跨代共享内存', '## 生命周期'),
        { ...guide('docs/core-shared-api.md')('shared-api', '共享内存通用接口'), methods: true },
        { ...guide('docs/core-shared-containers.md')('shared-containers', '共享内存容器'), methods: true },
        { ...guide('docs/core-shared-slab.md')('shared-slab', 'Slab 与动态分配接口'), methods: true },
        root('protocols', 'Core 与业务协议', '## 核心 TLS 与 HTTP 内部 HTTPS 适配', '## 日志系统'),
      ],
    },
    {
      id: 'http', title: 'HTTP 服务', intro: '配置协议和站点，处理请求，提供静态内容或连接上游服务。',
      pages: [
        http('', '快速开始与最小配置', undefined, '## 模块架构'),
        http('architecture', '架构、请求与换代', '## 模块架构', '## 协议与站点'),
        http('sites', '监听与虚拟主机', '## 协议与站点', '### HTTP/1 传输与限制'),
        http('http2', 'HTTP/1 与 HTTP/2', '### HTTP/1 传输与限制', '### 启用 HTTP/3'),
        http('http3', 'HTTP/3 与连接迁移', '### 启用 HTTP/3', '### WebSocket 服务端'),
        page('docs/quic-workers.md', 'quic', 'QUIC 多 Worker 分流',
          quic.part(undefined, '## 验证') + '\n\n## 验证\n\n' + quic.part('### 功能回归')),
        http('routes', '路由与响应头', '## 路由、限额与日志', '### HTTP 资源限额与超时'),
        http('limits', '限额、超时与容量', '### HTTP 资源限额与超时', '### PROXY protocol'),
        http('access', '可信代理与访问日志', '### PROXY protocol', '## 内容处理'),
        guide('docs/proxy-protocol.md')('proxy-protocol', 'PROXY protocol'),
        phases('phases', '九阶段执行引擎', undefined, '## 通过代码注册提前响应'),
        phases('pipeline', '阶段扩展与排空', '## 通过代码注册提前响应', '## 初次重构性能对比'),
        { ...http('handler', 'Handler 与流式传输', '## 内容处理', '### 动态压缩与预压缩文件'), methods: true },
        { ...guide('docs/http-rust-api.md')('rust-api', 'HTTP Rust 接口速查'), methods: true },
        http('compression', '压缩与预压缩', '### 动态压缩与预压缩文件', '### 路由响应缓存'),
        http('cache', '路由响应缓存', '### 路由响应缓存', '### 静态文件服务'),
        http('static', '静态文件服务', '### 静态文件服务', '## FastCGI 与 PHP-FPM'),
        http('fastcgi', 'FastCGI 与 PHP-FPM', '## FastCGI 与 PHP-FPM', '## 反向代理'),
        http('proxy', '反向代理', '## 反向代理', '### WebSocket 反向代理'),
        http('upstreams', '上游组与健康检查', '### 命名上游组', '### 上游 TLS'),
        http('upstream-tls', '上游 TLS 与转发', '### 上游 TLS', '### gRPC 反向代理'),
        http('grpc', 'gRPC 反向代理', '### gRPC 反向代理', '### 上游响应超时'),
        http('pool', '上游超时与连接池', '### 上游响应超时', '## 验证与排查'),
        { ...page('modules/http/README.md', 'websocket', 'WebSocket 服务与代理',
          http.part('### WebSocket 服务端', '## 路由、限额与日志') + '\n\n'
          + http.part('### WebSocket 反向代理', '### 命名上游组')), methods: true },
        http('verify', '验证与排查', '## 验证与排查'),
      ],
    },
    {
      id: 'stream', title: 'Stream 四层代理', intro: '配置 TCP 转发和 UDP 会话，跟踪重载时的分区、上游套接字与读写权限。',
      pages: [
        guide('modules/stream/README.md')('', '配置 TCP 与 UDP'),
        udp('udp', 'UDP 接收与会话交接', undefined, '## 模块接入'),
        udp('requests', '模块接入与异步请求', '## 模块接入', '## 运行时与故障边界'),
        udp('handoff', '运行时与交接状态', '## 运行时与故障边界', '## 故障恢复'),
        page('docs/udp-sessions.md', 'custody', '套接字登记与换代', [
          '## 新会话的首包',
          '[Worker](../src/process/udp/runtime.rs) 申请会话槽和源端点，创建上游套接字 A。登记操作入队后就可处理首包，业务收发不等待 Master 确认。若原进程在完成托管前崩溃，A 可能无法恢复。',
          registration,
          '## 同一 Master 内的正常重载',
          '以下为一次成功交接的主要[控制消息](../src/process/udp.rs)。[Master](../src/process/udp/broker.rs) 先确认新代已预装，逐步停下原执行者，待所有旧执行者冻结后核对新代。提交前失败可以回滚，提交后由新代恢复。',
          handoff,
          '## 选择恢复方式',
          '先判断故障范围。需要撤销读者权限时，获得停止或退出证明且核清引用后才能重新授权。Master 只恢复已托管且未到期的会话。各类故障的操作条件见[故障恢复](#故障恢复)。',
          recovery,
        ].join('\n\n')),
        udp('recovery', '故障恢复', '## 故障恢复', '## 逐池预发租约'),
        udp('capacity', '租约与容量规划', '## 逐池预发租约', '## 验收和复现'),
        page(reviewPath, 'scenarios', '会话交接图解', [
          '## 实现复审',
          '以下场景使用 [Managed 会话](../udp-sessions.md#如何选择策略)。同一会话的上游套接字 A 已完成登记，且本次配置变更允许保留该会话。图中 Gen 1 和 Gen 2 分别表示交接前后的 Worker。',
          '## Linux 多队列',
          '图中八个接收队列分别交给八个 Worker。每个 Worker 处理自己负责的分区，Master 保留上游引用，候选 Worker 获得授权后才能接管。',
          diagram(reviewPath, '## 03　总体架构与职责'),
          '## 客户端静默时收到旧响应',
          '上游暂扣第一次响应，等新代接管后才放行。客户端无需再发数据报，新 Worker 就应从 A 读到响应，并继续使用 A 处理后续请求。',
          diagram(reviewPath, '### B　跨代回包'),
          '## 新请求先完成',
          '支持并发关联的 Request 模块按请求保存接纳时的规则。第二个请求按 V2 完成后，第一个请求仍按 V1 处理。普通 Datagram 转发只需要保留会话和上游套接字。',
          diagram(reviewPath, '### C　并发乱序'),
          '## 回滚与恢复',
          '提交前可以撤销候选代。提交后按新代恢复，不会把同一个分区同时交给两代。图示为逻辑状态，运行状态字段见[观察交接](../udp-sessions.md#观察交接)。',
          diagram(reviewPath, '## 08　异常、回滚与停止'),
        ].join('\n\n')),
        page(windowsPath, 'windows', 'Windows 直收与分区重装', [
          '## 同代接收与转交',
          '多个 Worker 直接从同一监听读取。数据报落到其他分区的读者时，在同一代内转交一次。以下是两个 Worker 的示例。',
          diagram(windowsPath, '## W2　公共监听与同代一次转交'),
          windows.part('### Managed 监听的接收和等待', '### Windows 原生测试'),
          '### 分区重装时序',
          '以下以 q4 为例。所有消息均针对本次分区修复，q0 可继续服务。参见[重装步骤](../udp-sessions.md#同一-pid-中只重装一个分区)。',
          partition,
          windows.part('### Windows 原生测试', '共享算法另测'),
        ].join('\n\n')),
        udp('verify', '交接与恢复测试', '## 验收和复现', '### 平台验收范围'),
      ],
    },
    {
      id: 'tls', title: 'TLS 与 ACME', intro: '从测试证书开始，配置入站与出站 TLS、客户端认证和自动续期。',
      pages: [
        tls('', '启用 HTTPS', '## 装配与运行', '## Session 策略'),
        tls('context', 'TLS 上下文与动态证书', '## 分层设计', '## 出站 TLS'),
        tls('outbound', '出站 TLS', '## 出站 TLS', '## TCP 入站 TLS'),
        tls('inbound', '入站 TCP 与 HTTP/3', '## TCP 入站 TLS', '## 装配与运行'),
        tls('sni', '会话策略与证书选择', '## Session 策略'),
        guide('docs/inbound-tls.md')('mtls', 'mTLS 与 SNI 通配符'),
        acme('acme', 'ACME 自动签发', undefined, '## 代码装配与生效流程'),
        { ...acme('renewal', '证书生效、续期与恢复', '## 代码装配与生效流程'), methods: true },
      ],
    },
    {
      id: 'dev', title: '模块开发', intro: '装配可执行程序，注册自定义模块，在目标平台验证行为。',
      pages: [
        dev('', '编译与装配', undefined, '## 4. 新建业务模块'),
        dev('module', '模块开发与生命周期', '## 4. 新建业务模块', '## 5. 运行配置与 reload'),
        page(echoPath, 'echo', 'Echo 模块实例', [
          '## 注册两个实例',
          '默认构建计划将 Echo 作为一个注册组加入程序。两个实例分别读取 `[modules.echo]` 和 `[modules.echo_secondary]` 的配置，默认都不监听。可在[主配置的第 7 节](/docs/config/maia/)启用它们。',
          fence('rust', cut(echoPath, echo, 'pub fn register(', '// Each response')),
          '## 由模块声明监听',
          '下面的 `Module::listeners` 实现按实例名选择配置，为每个地址返回一个监听声明。Core 负责绑定地址并将接入的连接交给相应实例。',
          fence('rust', cut(echoPath, echo, '    fn listeners(', '    fn shared_regions(').replace(/^    /gm, '')),
          '## 验证换代',
          '按[用 Echo 观察换代](/docs/ops/echo/)连接服务，确认启用的实例和新旧 Worker 的响应。',
        ].join('\n\n')),
        dev('delivery', '配置、验证与交付', '## 5. 运行配置与 reload'),
        guide('tools/handbook/README.md')('handbook', '构建与更新手册'),
        root('tests', '运行项目测试', '## 验证', '<details>'),
        page('tools/http-load/README.md', 'load', 'HTTP 负载工具', [
          '## 使用范围',
          '以下命令用于本机回环环境。`inline` 访问 HTTP/1.1 内联响应，`h1` 通过 HTTP/1.1 反向代理访问模拟上游。先确认[单次请求](../../modules/http/README.md#快速开始)成功，再检查每轮运行的错误计数。',
          loadTest.part('## 准备', '## bj-02 静态文件压测'),
          loadTest.part('## 纯回环运行', '### HTTP/3 多队列回环对照'),
          '## 大文件、上传和 HTTP/1 流水线',
          '以下三个参数互斥。运行时选择其中一个，并按协议选择适用的模式。',
          loadTest.part('- `--static-bytes` 指定', 'Go 客户端在开始屏障前'),
          loadTest.part('## 测量口径'),
          '## 固定速率与积压',
          loadTest.part('- `--rate 0` 默认闭环', '### 对齐慢请求、定速积压与 vCPU 唤醒延迟'),
          loadTest.part('## HTTP/3 迁移与 0-RTT 互通测试', '## HTTP 阶段执行与换代'),
        ].join('\n\n')),
      ],
    },
    {
      id: 'ops', title: '部署与运维', intro: '查看运行状态，管理 Worker、重载配置、升级程序并维护日志。',
      pages: [
        root('', '进程控制与运行状态', '### 进程控制与 PID 文件', '### 二进制热升级'),
        worker('resources', 'Worker 绑核、降权与限制'),
        root('reload', '配置重载与回滚', '### 按配置变化重载', '## Windows 运行方式'),
        root('upgrade', '二进制热升级', '### 二进制热升级', '### 用 Echo 观察换代'),
        root('echo', '用 Echo 观察换代', '### 用 Echo 观察换代', '## Core 架构'),
        root('windows', 'Windows 运行方式', '## Windows 运行方式', '## 定时器：进程私有双后端与公共接口'),
        root('logging', '日志与变量', '## 日志系统', '### 普通日志调用'),
        root('rotation', '日志写入与轮转', '### 普通日志调用', '## IPC 与内存'),
        guide('tools/http-load/quic-ingress/README.md')('ingress', 'HTTP/3 双后端切换'),
      ],
    },
  ];
}

// The proposal diagrams used commands that are not on the wire. Use the
// implemented paths in src/process/udp.rs, udp/{runtime,broker}.rs and
// udp/{runtime,broker}/partition.rs instead.
const registration = fence('mermaid', `sequenceDiagram
    participant C as 客户端
    participant W as Worker
    participant M as Master
    participant U as 上游
    C->>W: 新会话首包
    W->>W: 选择后端，绑定并连接 A
    W->>W: 加入本地就绪表，登记操作入队
    par 登记通道
        W->>M: Register · 移交 A 的引用
        M->>M: 核对并保存引用
        M-->>W: Accepted
    and 业务通道
        W->>U: 从 A 发送首包
        U-->>W: 回复至 A
        W-->>C: 返回响应
    end`);

const handoff = fence('mermaid', `sequenceDiagram
    participant O as 旧 Worker
    participant M as Master
    participant N as 候选 Worker
    M->>N: 安装套接字和增量，预留资源
    N-->>M: Loaded
    M->>O: Pause
    O-->>M: Paused
    M->>O: Freeze
    O-->>M: Frozen
    M->>N: Seal
    N-->>M: Prepared
    Note over M,N: 提交会话归属
    M->>N: Grant
    N-->>M: Ready
    M->>N: Serve
    N-->>M: Reading
    N->>N: 首轮检查监听和上游
    N-->>M: Covered
    N-->>M: Serving`);

const recovery = fence('mermaid', `flowchart TD
    A["发生故障"] --> B{"故障范围"}
    B -->|单个分区| C["暂停并重装该分区"]
    B -->|登记通道中断| D["保留原套接字，换管并对账"]
    B -->|身份或恢复状态不明| E["隔离读者，核对旧访问期"]
    B -->|进程崩溃| F["等待系统回收"]
    C -->|恢复超时| E
    D -->|无法确认| E
    E -->|原进程仍可用| G["同 PID 重新装载"]
    F -->|允许重启| H["在原槽位补拉"]
    F -->|重启预算已耗尽| I["停用读者，等待兼容重载"]`);

const partition = fence('mermaid', `sequenceDiagram
    participant W as Worker
    participant M as Master
    W->>M: Request · 请求重装 q4
    M->>M: 核对分区归属并预留端点
    M->>W: Stop
    W->>W: 隔离 q4 入口，结清待办，解除本地引用
    W-->>M: Stopped
    M->>W: 仅为 q4 安装已登记的上游套接字
    M->>W: Seal
    W-->>M: Prepared
    M->>W: Grant
    W->>W: 恢复 q4，探测就绪事件
    W-->>M: Covered`);
