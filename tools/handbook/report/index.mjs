import { readFile } from 'node:fs/promises';
import { measuredRevision, readMeasurements } from './measurements.mjs';

const scenarios = {
  http: ['HTTP/1.1', 'HTTP/1.1 明文响应', '128 个长连接 · 2 B 内联响应',
    '每个连接顺序发送 GET /bench，收到并校验上一次响应后再发送请求。'],
  h2: ['HTTP/2', 'HTTP/2 加密响应', '4 个 TLS 连接 × 32 路流 · 2 B 内联响应',
    '通过 TLS 使用 HTTP/2。单连接每秒新建流上限配置为 100 万。'],
  h3: ['HTTP/3', 'HTTP/3 加密响应', '4 个 QUIC 连接 × 32 路流 · 2 B 内联响应',
    '通过 QUIC 使用 HTTP/3。关闭小响应合并，单连接每秒新建流上限配置为 100 万。'],
  proxy: ['反向代理', 'HTTP/1.1 反向代理', '128 个长连接 · 2 B 上游响应',
    '客户端与代理通过明文 HTTP/1.1 通信。上游为同机 Go 进程，返回固定长度响应，代理连接池最多保留 1,024 条空闲连接。'],
  files: ['静态文件', 'HTTP/1.1 静态文件', '16 个长连接 · 4 KiB 热文件',
    '通过明文 HTTP/1.1 反复请求同一份已预热的 /bench 文件。客户端使用标准库解析响应并校验全部 4,096 字节。此场景未请求手册首页。'],
  udp: ['UDP 重载', '普通 UDP 连续重载', '10,000 个持久会话 · 每批最多 64 个会话',
    '本场景使用 Core 的 udp_sessions 测试代理验证普通 UDP 会话交接。初始 4 个 worker，随后按 2、3 交替配置。驱动在监测重载状态的同时遍历所有会话。'],
};

function streamScenario({ network, size }) {
  const label = `${network.toUpperCase()} ${size === 16384 ? '16 KiB' : size + ' B'}`;
  const tcp = network === 'tcp';
  return [label, `Stream 转发 · ${label}`,
    `128 ${tcp ? '条持久连接' : '个持久会话'} · 1 个回显上游`,
    tcp ? '每条 TCP 连接按固定长度收发。' : '每个 UDP 会话发送一个数据报并收到一个回包，合计 1 次往返。'];
}

const environment = 'Apple M3 Pro 上的 Linux ARM64 虚拟机，4 vCPU、4 GiB 内存。客户端和服务端共用虚拟机，未绑核。仅通过同机回环测试，未注入延迟或丢包。';
const httpMethod = 'HTTP 使用 1 个 worker，关闭访问日志。客户端闭环发压，每路预热至少 400 ms，每轮计时 2 秒。建连和握手在计时前完成。';
const streamMethod = 'Stream 使用 1 个 worker，明文转发至同机 Go 回显服务。每路逐字节校验回包后再发送下一条。转发与直连分别测 7 轮，每轮计时 2 秒，按轮交替先后顺序。建连和每路至少 400 ms 的预热均在计时前完成。延迟统计包含收尾。直连对照与转发共用测试环境，二者之差不能直接解释为代理自身开销。';
const reloadMethod = '从发出重载命令计至驱动确认新一代就绪、旧一代退出。驱动每隔 2 ms 查询状态，耗时包含轮询等待，排除冷启动。';
const windowMethod = '每轮统计 157 个窗口的整批收发耗时，前 156 批各 64 个会话，最后一批 16 个。每轮遍历均延续到重载完成后。';
const msPrecision = { minimumFractionDigits: 3, maximumFractionDigits: 3 };
const transferMetrics = ['吞吐量', 'P99', 'P99.9'];
const reloadMetrics = ['重载耗时', '窗口 P50', '窗口 P99'];

export function median(values) {
  const sorted = values.toSorted((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  if (sorted.length % 2) return sorted[mid];
  // Only UDP reloads have an even sample count. Average integer microseconds so
  // half-microsecond ties survive rounding to three decimal places in ms.
  return (Math.round(sorted[mid - 1] * 1000) + Math.round(sorted[mid] * 1000)) / 2000;
}

const rate = n => n.toLocaleString('zh-CN', { maximumFractionDigits: 1 });
const payload = (n, size) => (n * size / 1_048_576).toLocaleString('zh-CN',
  { minimumFractionDigits: 2, maximumFractionDigits: 2 });

function comparison({ series, size, direct }) {
  const forwarded = median(series[0]);
  return `<dl class="r-comparison" aria-label="7 轮中位数">
    <div><dt>转发中位数</dt><dd>${rate(forwarded)} <small>往返/秒</small></dd></div>
    <div><dt>单向有效载荷</dt><dd>${payload(forwarded, size)} <small>MiB/s</small></dd></div>
    <div><dt>直连中位数</dt><dd>${rate(median(direct))} <small>往返/秒</small></dd></div>
  </dl>`;
}

function metricTable(reload, title, commit, data, index) {
  const { series, size, direct } = data;
  const values = series[index];
  const label = (reload ? reloadMetrics : transferMetrics)[index];
  const unit = reload || index > 0 ? 'ms' : direct ? '往返/秒' : '请求/秒';
  const format = unit === 'ms' ? n => n.toLocaleString('zh-CN', msPrecision) : rate;
  const range = `${values.length} 轮范围为 ${format(Math.min(...values))}–${format(Math.max(...values))} ${unit}。`;
  let method;
  if (reload) {
    method = index === 0 ? reloadMethod : windowMethod;
  } else if (index === 0) {
    method = direct
      ? '按 2 秒内完成校验的往返数计算吞吐量。单向有效载荷按每秒往返数乘以单条消息大小换算。直连上游的结果仅供参考。'
      : '每路预热至少 400 ms。吞吐量按 2 秒计时窗口内成功完成的请求数计算。';
  } else {
    const latency = direct ? '从客户端开始发送计至完成回显校验，包含收尾往返。' : '从客户端发起请求计至完成响应校验，包含收尾请求。';
    method = `${latency}先算每轮的 ${label}，再取 7 轮中位数。`;
  }
  const compare = direct && index === 0;
  const headings = compare
    ? '<th>转发<span>（往返/秒）</span></th><th>单向载荷<span>（MiB/s）</span></th><th>直连<span>（往返/秒）</span></th>'
    : `<th>${label}（${unit}）</th>`;
  const extra = (v, reference) => `<td>${payload(v, size)}</td><td>${rate(reference)}</td>`;
  const rows = values.map((v, i) =>
    `<tr><td>第 ${i + 1} 轮</td><td data-value="${v}">${format(v)}</td>${compare ? extra(v, direct[i]) : ''}</tr>`);
  const mid = median(values);
  return `<details name="report-metric" class="r-data" data-unit="${unit}">
    <summary>${label}</summary>
    <div class="r-method">${range}${method}</div>
    <table>
      <caption>${title} · ${commit.slice(0, 7)}</caption>
      <thead><tr><th>${reload ? '重载' : '测试'}轮次</th>${headings}</tr></thead>
      <tbody>${rows.join('')}</tbody>
      <tfoot><tr><th>${values.length} 轮中位数</th><td>${format(mid)}</td>${compare ? extra(mid, median(direct)) : ''}</tr></tfoot>
    </table>
  </details>`;
}

function origin(key, data, build) {
  if (key === 'udp') return {
    commit: build.commit,
    source: 'udp.txt',
    tools: 'tools/udp_sessions.rs',
    protocol: `${reloadMethod}重载耗时不能用来推算服务中断时长。完整遍历耗时中位数为 ${median(data.sweeps).toLocaleString('zh-CN', msPrecision)} ms。${windowMethod}`,
  };
  if (data.direct) return {
    commit: build.streamCommit,
    source: 'stream.jsonl',
    tools: 'builds/stream.toml · tools/stream-load/run.py',
    protocol: streamMethod,
  };
  return {
    commit: build.commit,
    source: key === 'files' ? 'static.jsonl' : 'http.jsonl',
    tools: 'builds/http-only.toml · tools/http-load/run.py',
    protocol: httpMethod,
  };
}

function scenarioTable(key, [, title, meta, method], data, build) {
  const reload = key === 'udp';
  const stream = Boolean(data.direct);
  const { commit, source, tools, protocol } = origin(key, data, build);
  const summary = reload
    ? `连续重载后，${data.stable.toLocaleString('zh-CN')} 个会话的源 IP、源端口和后端均保持不变，新会话已接入新后端，错误 ${data.errors} 次。`
    : `7 轮计时内完成 ${data.within.toLocaleString('zh-CN')} 次${stream ? '往返' : '请求'}，含收尾共校验 ${data.success.toLocaleString('zh-CN')} 次，错误 ${data.errors} 次。` +
      (data.retransmits ? `采样期间，容器网络命名空间的 TCP 重传段计数增加 ${data.retransmits}。` : '');
  return `<details name="report-scene" class="r-scene" data-scene="${key}">
    <summary>${title}</summary>
    <div class="r-meta">Linux ARM64 · ${reload ? '' : '单 worker · '}${meta}</div>
    ${stream ? comparison(data) : ''}
    <div class="r-summary">${summary}</div>
    ${data.series.map((_, i) => metricTable(reload, title, commit, data, i)).join('\n')}
    <details class="r-origin"><summary>测试条件与数据来源</summary>
      <div>${environment}${method}${protocol}结果仅适用于本次短时测试。
        <code>AEG Maia · ${commit}</code>
        <code>${tools}</code>
        <code>tools/handbook/report/measurements/${source}</code>
      </div>
    </details>
  </details>`;
}

// The static, accessible tables supply all measurements to the chart. The
// external script progressively enhances them without another data file.
function body({ build, cases }) {
  const scenes = Object.entries(cases).map(([key, data]) => [key, scenarios[key] ?? streamScenario(data)]);
  const tabs = scenes.map(([key, [label]]) =>
    `<button type="button" data-test="${key}">${label}</button>`);
  const icon = id => `<svg class="m-ico" aria-hidden="true"><use href="#mm-${id}"/></svg>`;
  return `<div class="r-title"><h1>性能报告</h1>
    <div class="r-release">
      <span>HTTP 与 UDP 重载 <b>v${build.version} · ${build.commit.slice(0, 7)}</b> ${build.date} 实测</span>
      <span>Stream 转发 <b>${build.streamCommit.slice(0, 7)}</b> ${build.streamDate} 实测</span>
    </div>
  </div>
  <div class="r-interactive" hidden>
    <div class="r-topics" role="group" aria-label="测试场景">${tabs.join('\n')}</div>
    <div class="r-head">
      <div class="r-heading"><h2></h2><div class="r-meta"></div></div>
      <div class="r-choices" role="group" aria-label="性能指标"></div>
    </div>
    <figure class="r-figure" aria-label="实测结果">
      <div class="r-display">
        <div class="r-left">
          <div class="r-key"></div>
          <div class="r-view">
            <svg class="r-chart" role="img" xmlns="http://www.w3.org/2000/svg"></svg>
            <div class="r-targets"></div>
          </div>
          <div class="r-x"></div>
        </div>
        <div class="r-side">
          <div class="r-switch">
            <b></b>
            <div>
              <button type="button" aria-label="上一轮" data-move="-1">${icon('chevron')}</button>
              <button type="button" aria-label="下一轮" data-move="1">${icon('chevron')}</button>
            </div>
          </div>
          <div class="r-current"></div>
          <span class="r-announce" aria-live="polite"></span>
        </div>
      </div>
      <figcaption>${icon('stats')}<span></span></figcaption>
    </figure>
    <div class="r-method"></div>
    <details class="r-data"><summary>查看图表数据</summary><div></div></details>
    <details class="r-origin"><summary>测试条件与数据来源</summary><div></div></details>
  </div>
  <div class="r-tables">${scenes.map(([key, scene]) => scenarioTable(key, scene, cases[key], build)).join('\n')}</div>`;
}

export async function renderReport(revision) {
  if (revision !== measuredRevision) {
    return { html: '<h1>性能报告</h1><p>当前版本尚无实测数据。</p>', css: '', js: '' };
  }
  const [data, css, js] = await Promise.all([
    readMeasurements(),
    readFile(new URL('./report.css', import.meta.url), 'utf8'),
    readFile(new URL('./chart.js', import.meta.url), 'utf8'),
  ]);
  return { html: body(data), css, js, builds: [data.build.commit, data.build.streamCommit] };
}
