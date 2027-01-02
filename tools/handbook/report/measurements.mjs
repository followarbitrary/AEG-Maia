import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';

// Pin the measurement identity outside the files it authenticates. Replacing a
// batch requires an explicit review of the workload, the commit and this pin.
export const measuredRevision = '1150717548ff06abc2b9a8e07b1f649b528850c4';
const metadataDigest = '743ea66517f8ba060845ea02089b8b45813b2104f056467f7773e86fed52aaf6';
const files = ['http.jsonl', 'static.jsonl', 'udp.txt', 'assembled-Cargo.lock', 'SHA256SUMS'];
const sha256 = bytes => createHash('sha256').update(bytes).digest('hex');

function check(ok, label) {
  if (!ok) throw new Error(`Invalid handbook measurements: ${label}`);
}

// Only pass the chart's numeric fields to the renderer. In particular the
// diagnostics and timings of unrelated processes are not publication data.
export function httpCase(rows, mode, size) {
  const samples = rows.filter(row => row.mode === mode).sort((a, b) => a.run - b.run);
  const file = size === 4096;
  const multiplexed = mode === 'h2' || mode === 'off';
  const concurrency = file ? 16 : 128;
  check(samples.length === 7, mode + ' sample count');
  let within = 0;
  let success = 0;
  let retransmits = 0;
  for (const [i, row] of samples.entries()) {
    const name = `${mode} round ${i + 1}`;
    check(row.run === i + 1 && row.workers === 1 && row.ms === 2000 &&
      row.c === concurrency && row.rate === 0 && row.shaping === false &&
      row.rtt_ms === 0 && row.loss_pct === 0 && row.client_procs === 2 &&
      row.origin_procs === (file ? null : 2) && row.body_bytes === size &&
      row.static_bytes === (file ? size : undefined) && !row.pipeline && !row.upload_bytes &&
      row.cpu_affinity === undefined &&
      (multiplexed || (row.h1_parser === (file ? 'stdlib' : 'auto') && row.h1_head_bytes === 40)) &&
      row.pool === (mode === 'h1' ? 1024 : null) &&
      row.connections === (multiplexed ? 4 : concurrency) &&
      row.streams === (multiplexed ? 32 : 1) &&
      row.max_streams_per_sec === (multiplexed ? 1_000_000 : null), name + ' workload');
    check([row.ok, row.within, row.drain_ok].every(n => Number.isSafeInteger(n) && n >= 0) &&
      row.ok === row.within + row.drain_ok && row.ok === row.started_within &&
      row.within > 0 && row.rps === row.within / 2 &&
      row.error === '' && row.errors === 0 && row.errors_within === 0 &&
      row.error_counts && Object.keys(row.error_counts).length === 0 &&
      row.drain_errors === 0 && !row.failure, name + ' completions');
    const percentiles = [row.p50_us, row.p95_us, row.p99_us, row.p999_us, row.max_us];
    check(percentiles.every((n, j) => Number.isFinite(n) && n > 0 &&
      (!j || n >= percentiles[j - 1])), name + ' latency');
    check(Number.isSafeInteger(row.TcpRetransSegs) && row.TcpRetransSegs >= 0,
      name + ' TCP counters');
    within += row.within;
    success += row.ok;
    retransmits += row.TcpRetransSegs;
  }
  // Client timestamps have nanosecond precision, expressed in microseconds.
  const ms = field => samples.map(row => Math.round(row[field] * 1000) / 1_000_000);
  return { series: [samples.map(r => r.rps), ms('p99_us'), ms('p999_us')], within, success, retransmits, errors: 0 };
}

export function udpCase(text) {
  const lines = text.trimEnd().split('\n').map(line => Object.fromEntries(
    line.split(/\s+/).filter(token => token.includes('=')).map(token => token.split('=', 2))
  ));
  const first = lines[0];
  const last = lines.at(-1);
  check(first.flows === '10000' && first.reloads === '12' && first.window === '64' &&
    first.queues === '8' && first.persistent_clients === 'true' &&
    first.diagnostics === 'true' && first.timeline === 'false' && first.nofile === '131072',
    'UDP workload');
  check(last.stable_sources === '10000' && last.stable_backends === '10000' &&
    last.new_backend === 'ok' && last.errors === '0', 'UDP continuity');
  const counters = ['drops', 'losses', 'duplicates', 'pending_releases', 'stop_timeouts', 'InErrors',
    'RcvbufErrors', 'SndbufErrors', 'MemErrors', 'partition_repairs', 'registry_reconnects'];
  check(counters.every(key => lines.some(row => key in row) &&
    lines.every(row => !(key in row) || row[key] === '0')), 'UDP counters');
  const generations = lines.filter(row => 'generation' in row);
  const checks = lines.filter(row => 'verified_generation' in row);
  const reloads = lines.filter(row => row.phase === 'reload');
  const after = lines.filter(row => row.phase === 'after');
  check(generations.length === 13 && checks.length === 14 &&
    reloads.length === 12 && after.length === 12, 'UDP sample count');
  for (const [i, generation] of generations.entries()) {
    check(+generation.generation === i + 1 && +generation.workers === (i === 0 ? 4 : i % 2 ? 2 : 3) &&
      +checks[i].verified_generation === i + 1 && checks[i].registered === '10000' &&
      checks[i].partitions === '8/8', 'UDP generation ' + (i + 1));
  }
  const fresh = lines.filter(row => row.phase === 'new_backend');
  check(checks[13].verified_generation === '13' && checks[13].registered === '10001' &&
    checks[13].partitions === '8/8' && fresh.length === 1 && fresh[0].round === '27' &&
    fresh[0].replies === '1' && fresh[0].windows === '1', 'UDP new session');
  for (const [i, sweep] of reloads.entries()) {
    check(+sweep.round === 2 * i + 3 && +after[i].round === 2 * i + 4 &&
      [sweep, after[i]].every(row => row.replies === '10000' && row.windows === '157') &&
      +sweep.window_p50_us <= +sweep.window_p99_us, 'UDP sweep ' + (i + 1));
  }
  const ms = (rows, field) => rows.map(row => {
    check(Number.isSafeInteger(+row[field]) && +row[field] > 0, 'UDP ' + field);
    return +row[field] / 1000;
  });
  const handoff = ms(generations.slice(1), 'ready_and_retired_us');
  const sweeps = ms(reloads, 'elapsed_us');
  check(sweeps.every((duration, i) => duration > handoff[i]), 'UDP sweep coverage');
  return {
    series: [handoff, ms(reloads, 'window_p50_us'), ms(reloads, 'window_p99_us')],
    sweeps,
    stable: +last.stable_sources, errors: +last.errors,
  };
}

export async function readMeasurements(read = readFile) {
  const load = name => read(new URL('./measurements/' + name, import.meta.url));
  const metadata = await load('build.json');
  check(sha256(metadata) === metadataDigest, 'build.json');
  const { commit, version, date, manifest_sha256 } = JSON.parse(metadata.toString('utf8'));
  check(commit === measuredRevision && /^\d+\.\d+\.\d+$/.test(version) &&
    /^\d{4}-\d{2}-\d{2}$/.test(date), 'build identity');
  const manifest = await load('raw.sha256');
  check(sha256(manifest) === manifest_sha256, 'raw.sha256');
  // Construct the expected manifest using fixed filenames. Never join paths
  // from the manifest itself, or reopen a file between hashing and parsing.
  const raw = await Promise.all(files.map(load));
  const expected = files.map((name, i) => sha256(raw[i]) + '  ' + name + '\n').join('');
  check(expected === manifest.toString('utf8'), 'raw file digests');
  const lines = buffer => buffer.toString('utf8').trimEnd().split('\n').map(s => JSON.parse(s));
  const http = lines(raw[0]);
  const statics = lines(raw[1]);
  check(http.length === 28 && statics.length === 7, 'HTTP sample count');
  const order = ['inline', 'h2', 'off', 'h1', 'h1', 'off', 'h2', 'inline'];
  check(http.every((row, i) => row.mode === order[i % order.length] && row.run === 1 + Math.floor(i / 4)),
    'HTTP alternating rounds');
  return {
    build: { commit, version, date },
    cases: {
      http: httpCase(http, 'inline', 2),
      h2: httpCase(http, 'h2', 2),
      h3: httpCase(http, 'off', 2),
      proxy: httpCase(http, 'h1', 2),
      files: httpCase(statics, 'inline', 4096),
      udp: udpCase(raw[2].toString('utf8')),
    }
  };
}
