import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { Script } from 'node:vm';
import { median, renderReport } from './index.mjs';
import { httpCase, measuredRevision, readMeasurements, udpCase } from './measurements.mjs';

const rawText = name => readFile(new URL('./measurements/' + name, import.meta.url), 'utf8');

test('only the exact, full measured SHA publishes a report', async () => {
  const other = measuredRevision.slice(0, -1) + (measuredRevision.endsWith('f') ? 'e' : 'f');
  for (const id of [other, measuredRevision.slice(0, 7), measuredRevision + '\n', null, undefined, '']) {
    assert.deepEqual(await renderReport(id), {
      html: '<h1>性能报告</h1><p>当前版本尚无实测数据。</p>', css: '', js: '',
    });
  }
});

test('all inputs, including metadata and lockfile, are checked before use', async () => {
  for (const filename of ['build.json', 'raw.sha256', 'http.jsonl', 'static.jsonl', 'udp.txt',
    'assembled-Cargo.lock', 'SHA256SUMS']) {
    await assert.rejects(readMeasurements(async url => {
      const bytes = await readFile(url);
      return url.pathname.endsWith('/' + filename) ? bytes.subarray(1) : bytes;
    }), /Invalid handbook measurements/);
  }
  await assert.rejects(readMeasurements(url => {
    if (url.pathname.endsWith('/udp.txt')) throw new Error('missing UDP measurement');
    return readFile(url);
  }), /missing UDP/);
});

test('HTTP samples must be complete, from the intended workload, and internally consistent', async () => {
  const rows = (await rawText('http.jsonl')).trim().split('\n').map(s => JSON.parse(s));
  const h2 = rows.filter(row => row.mode === 'h2');
  const files = (await rawText('static.jsonl')).trim().split('\n').map(s => JSON.parse(s));
  assert.throws(() => httpCase([{ ...files[0], h1_parser: 'auto' }, ...files.slice(1)], 'inline', 4096),
    /Invalid handbook measurements/);
  assert.throws(() => httpCase(h2.slice(1), 'h2', 2), /sample count/);
  for (const change of [
    { run: 2 }, { workers: 2 }, { max_streams_per_sec: 16384 }, { rate: 1 }, { streams: 16 },
    { cpu_affinity: [0] }, { error_counts: { timeout: 1 } }, { TcpRetransSegs: -1 },
    { rps: 0 }, { drain_ok: 0 }, { errors: 1 }, { p99_us: null }, { p999_us: Infinity },
  ]) {
    const modified = [{ ...h2[0], ...change }, ...h2.slice(1)];
    assert.throws(() => httpCase(modified, 'h2', 2), /Invalid handbook measurements/);
  }
});

test('UDP medians preserve half-microsecond ties before display rounding', () => {
  assert.equal(median([1.001, 0.9]), 0.9505);
});

test('ordinary UDP excludes cold start and validates every handoff and sweep', async () => {
  const text = await rawText('udp.txt');
  const { series } = udpCase(text);
  assert.deepEqual(series.map(values => values.length), [12, 12, 12]);
  assert.deepEqual(series.map(values => values[0]), [14.653, 0.278, 1.147]);
  for (const [from, to] of [
    ['generation=2 workers=2', 'generation=2 workers=3'],
    ['verified_generation=13 registered=10000', 'verified_generation=13 registered=9999'],
    ['phase=reload round=3', 'phase=after round=3'], ['drops=0', 'drops=1'],
    ['timeline=false', 'timeline=true'], ['diagnostics=true', 'diagnostics=false'],
    ['pending_releases=0', 'pending_releases=1'],
    ['registered=10001 partitions=8/8', 'registered=10001 partitions=0/8'],
    ['phase=new_backend round=27 replies=1', 'phase=new_backend round=27 replies=0'],
    [/phase=reload round=3 replies=10000 elapsed_us=\d+/, 'phase=reload round=3 replies=10000 elapsed_us=1'],
    ['new_backend=ok', 'new_backend=failed'], ['stable_sources=10000', 'stable_sources=9999'],
  ]) {
    assert.throws(() => udpCase(text.replace(from, to)), /Invalid handbook measurements/);
  }
});

test('offline chart uses the same approved values as all 18 script-free tables', async () => {
  const { cases } = await readMeasurements();
  const { html, css, js } = await renderReport(measuredRevision);
  const entries = Object.values(cases);
  assert.equal(entries.reduce((total, entry) => total + (entry.within ?? 0), 0), 14601844);
  assert.equal(entries.reduce((total, entry) => total + (entry.success ?? 0), 0), 14605539);
  assert.equal(entries.filter(entry => entry.errors === 0).length, 6);
  assert.match(html, /class="r-interactive" hidden/);
  assert.equal((html.match(/name="report-scene"/g) ?? []).length, 6);
  assert.equal((html.match(/<table>/g) ?? []).length, 18);
  assert.match(html, /7 轮范围为 1\.408–3\.122 ms/);
  assert.match(html, /完整遍历耗时中位数为 51\.852 ms/);
  assert.match(html, /TCP 重传段计数增加 3/);
  assert.deepEqual(Array.from(html.matchAll(/data-value="([^"]+)"/g), match => +match[1]),
    entries.flatMap(entry => entry.series.flat()));
  assert.deepEqual(Array.from(html.matchAll(/<tfoot>.*?<td>(.*?)<\/td>/g), match => match[1]), [
    '311,383.5', '0.482', '0.815',
    '291,609', '1.092', '1.444',
    '272,743.5', '1.165', '1.466',
    '110,612', '1.502', '1.887',
    '62,568.5', '0.394', '0.516',
    '15.087', '0.286', '1.061',
  ]);
  assert.doesNotMatch(html + css + js, /pid=|rss_kib|error_counts|source_pool|manifest_sha256/);
  assert.doesNotMatch(html, /<script|<article|<style|<a\s|<iframe/);
  assert.doesNotMatch(js, /fetch\(|window\.openai|XMLHttpRequest|https:|innerHTML/);
  assert.match(css, /#maia-handbook \.r-chart/);
  new Script(js);
});
