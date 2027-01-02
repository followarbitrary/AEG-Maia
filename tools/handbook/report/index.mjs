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
    '使用 Core 的 udp_sessions 测试代理验证普通 UDP 会话交接，未测量 Stream 转发性能。初始 4 个 worker，随后按 2、3 交替配置。驱动在监测重载状态的同时遍历所有会话。'],
};

const environment = 'Apple M3 Pro 上的 Linux ARM64 虚拟机，4 vCPU、4 GiB 内存。客户端和服务端共用虚拟机，未绑核。仅通过同机回环测试，未注入延迟或丢包。';
const httpMethod = 'HTTP 使用 1 个 worker，关闭访问日志。客户端闭环发压，每路预热至少 400 ms，每轮计时 2 秒。建连和握手在计时前完成。';
const reloadMethod = '从发出重载命令计至驱动确认新一代就绪、旧一代退出。驱动每隔 2 ms 查询状态，耗时包含轮询等待，排除冷启动。';
const windowMethod = '每轮统计 157 个窗口的整批收发耗时，前 156 批各 64 个会话，最后一批 16 个。每轮遍历均延续到重载完成后。';
const msPrecision = { minimumFractionDigits: 3, maximumFractionDigits: 3 };
const httpMetrics = ['吞吐量', 'P99', 'P99.9'];
const udpMetrics = ['重载耗时', '窗口 P50', '窗口 P99'];

export function median(values) {
  const sorted = values.toSorted((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  if (sorted.length % 2) return sorted[mid];
  // Only UDP has an even sample count. Average integer microseconds so
  // half-microsecond ties survive rounding to three decimal places in ms.
  return (Math.round(sorted[mid - 1] * 1000) + Math.round(sorted[mid] * 1000)) / 2000;
}

function metricTable(udp, title, index, values) {
  const label = (udp ? udpMetrics : httpMetrics)[index];
  const unit = udp || index > 0 ? 'ms' : '请求/秒';
  const precision = unit === 'ms' ? msPrecision : { maximumFractionDigits: 1 };
  const format = n => n.toLocaleString('zh-CN', precision);
  const range = `${values.length} 轮范围为 ${format(Math.min(...values))}–${format(Math.max(...values))} ${unit}。`;
  const method = udp ? (index === 0 ? reloadMethod : windowMethod)
    : index === 0 ? '每路预热至少 400 ms。吞吐量按 2 秒计时窗口内成功完成的请求数计算。'
    : `从客户端发起请求计至完成响应校验，包含收尾请求。先算每轮的 ${label}，再取 7 轮中位数。`;
  const rows = values.map((v, i) =>
    `<tr><td>第 ${i + 1} 轮</td><td data-value="${v}">${format(v)}</td></tr>`);
  return `<details name="report-metric" class="r-data" data-unit="${unit}">
    <summary>${label}</summary>
    <div class="r-method">${range}${method}</div>
    <table>
      <caption>${title} · ${measuredRevision.slice(0, 7)}</caption>
      <thead><tr><th>${udp ? '重载' : '测试'}轮次</th><th>${label}（${unit}）</th></tr></thead>
      <tbody>${rows.join('')}</tbody>
      <tfoot><tr><th>${values.length} 轮中位数</th><td>${format(median(values))}</td></tr></tfoot>
    </table>
  </details>`;
}

function scenarioTable(key, data) {
  const [, title, meta, method] = scenarios[key];
  const udp = key === 'udp';
  const summary = udp
    ? `连续重载后，${data.stable.toLocaleString('zh-CN')} 个会话的源 IP、源端口和后端均保持不变，新会话已接入新后端，错误 ${data.errors} 次。`
    : `7 轮计时内完成 ${data.within.toLocaleString('zh-CN')} 次请求，含收尾共校验 ${data.success.toLocaleString('zh-CN')} 次，错误 ${data.errors} 次。` +
      (data.retransmits ? `采样期间，容器网络命名空间的 TCP 重传段计数增加 ${data.retransmits}。` : '');
  const source = udp ? 'udp.txt' : key === 'files' ? 'static.jsonl' : 'http.jsonl';
  const tools = udp ? 'tools/udp_sessions.rs' : 'builds/http-only.toml · tools/http-load/run.py';
  const protocol = udp
    ? `${reloadMethod}重载耗时不能用来推算服务中断时长。完整遍历耗时中位数为 ${median(data.sweeps).toLocaleString('zh-CN', msPrecision)} ms。${windowMethod}`
    : httpMethod;
  return `<details name="report-scene" class="r-scene" data-scene="${key}">
    <summary>${title}</summary>
    <div class="r-meta">Linux ARM64 · ${udp ? '' : '单 worker · '}${meta}</div>
    <div class="r-summary">${summary}</div>
    ${data.series.map((values, i) => metricTable(udp, title, i, values)).join('\n')}
    <details class="r-origin"><summary>测试条件与数据来源</summary>
      <div>${environment}${method}${protocol}结果仅适用于本次短时测试。
        <code>AEG Maia · ${measuredRevision}</code>
        <code>${tools}</code>
        <code>tools/handbook/report/measurements/${source}</code>
      </div>
    </details>
  </details>`;
}

// The static, accessible tables supply all measurements to the chart. The
// external script progressively enhances them without another data file.
function body({ build, cases }) {
  const tabs = Object.entries(scenarios).map(([key, [label]]) =>
    `<button type="button" data-test="${key}">${label}</button>`);
  const icon = id => `<svg class="m-ico" aria-hidden="true"><use href="#mm-${id}"/></svg>`;
  return `<div class="r-title"><h1>性能报告</h1>
    <div class="r-release"><b>v${build.version} · ${build.commit.slice(0, 7)}</b><span>${build.date} 实测</span></div>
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
  <div class="r-tables">${Object.keys(scenarios).map(key => scenarioTable(key, cases[key])).join('\n')}</div>`;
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
  return { html: body(data), css, js };
}
