import assert from 'node:assert/strict';
import { test } from 'node:test';
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { Script } from 'node:vm';
import { archived, chapters } from './content.mjs';
import { compile, repository } from './markdown.mjs';
import { inputsDigest, revisionFor, root } from './revision.mjs';
import { validate } from './validate.mjs';
import { measuredRevision } from './report/measurements.mjs';

const read = name => readFileSync(join(root, name), 'utf8').replaceAll('\r\n','\n');
const sources = new Set();
const catalog = chapters(path => {
  sources.add(path);
  return read(path);
});
const pages = catalog.flatMap(chapter => chapter.pages.map(page =>
  ({...page, chapter, url: '/docs/' + chapter.id + '/' + (page.slug ? page.slug + '/' : '')})));

function inventory(directory, suffix) {
  const found = [];
  for (const entry of readdirSync(join(root,directory), {withFileTypes:true})) {
    if (entry.name.startsWith('.') || ['node_modules','target','html'].includes(entry.name)) continue;
    const name = directory + entry.name;
    if (entry.isDirectory()) found.push(...inventory(name + '/', suffix));
    else if (name.endsWith(suffix)) found.push(name);
  }
  return found.sort();
}

test('each guide is assigned and no archive is loaded into the handbook', () => {
  const articles = [...sources].filter(name => name.endsWith('.md'));
  const internal = 'tools/handbook/report/README.md';
  assert.deepEqual([...articles, ...archived, internal].sort(), inventory('', '.md'));
  assert.deepEqual(catalog.map(c => c.id), ['start','config','core','http','stream','tls','dev','ops']);
  for (const c of catalog) assert.equal(c.pages[0].slug, '');
  assert.ok(pages.every(p => p.markdown && !archived.includes(p.source)));
  const body = pages.map(p => p.markdown).join('\n');
  assert.equal(body.match(/^```mermaid$/gm).length, 19);
  for (const file of [...inventory('examples/', '.toml'), ...inventory('builds/', '.toml')]) {
    assert.ok(body.includes(read(file).trimEnd()), 'Missing or altered configuration: ' + file);
  }
});

function exampleFields(slug) {
  const page = pages.find(p => p.url === '/docs/config/' + slug + '/');
  const index = compile([page], new Map());
  const sourceAnchor = page.source.replace(/[/.]/g, '');
  assert.ok(page.body.includes(`<details class="m-example" id="${sourceAnchor}"><summary>查看完整示例 <code>${page.source}</code></summary><pre data-lang="toml">`));
  assert.ok(!index.some(row => row.text.includes('BEGIN OPTIONAL')), 'raw template in search results');
  const fields = new Map();
  for (const [,path,body] of page.body.matchAll(/<tr id="([^"]+)">([\s\S]*?)<\/tr>/g)) {
    const cells = [...body.matchAll(/<td>(.+?)<\/td>/g)].map(m => m[1]);
    assert.equal(cells.length, 4, path);
    assert.ok(cells[0].includes('href="#' + path + '"'), path);
    assert.ok(index.some(row => row.heading === path && row.url === page.url + '#' + path), path);
    assert.ok(!fields.has(path), path);
    fields.set(path, cells);
  }

  // The four smaller examples have commented tables in their intended
  // scopes. The main template also has alternatives outside the target table.
  const keys = new Set([...fields.keys()].map(path => path.split('.').at(-1)));
  let scope;
  for (const line of read(page.source).split('\n')) {
    const example = line.replace(/^# /, '').split(' #')[0];
    const assignment = slug === 'maia' ? line : example;
    const table = assignment.match(/^\[+([\w.]+)\]+/);
    if (table) scope = table[1];
    const key = assignment.match(/^([a-z]\w*)\s*=/);
    if (key) assert.ok(fields.has(scope + '.' + key[1]), page.source + ': ' + line);
    if (/^(?:[a-z]\w*\s*=|\s*\{ )/.test(example)) {
      for (const [,key] of example.matchAll(/(?:^|[{,]\s*)([a-z]\w*)\s*=/g)) {
        assert.ok(keys.has(key), 'Missing setting ' + key);
      }
    }
  }
  return {page, fields};
}

test('maia.toml documents active, optional and nested keys with searchable scoped links', () => {
  const {page, fields} = exampleFields('maia');
  assert.deepEqual(page.headings.filter(h => h.level === 2).map(h => h.title.split('.')[0]),
    ['1','2','3','4','5','6','7','8']);
  assert.equal(fields.get('process.drain_timeout_ms')[3], '<code>0</code>');
  assert.match(fields.get('process.draining_overflow')[2], /reject.*terminate_oldest/);
  assert.match(fields.get('modules.http.listeners.versions')[3], /继承/);
  assert.match(fields.get('modules.http.listeners.routes.cache.max_object_bytes')[2], /max_bytes/);
  assert.match(fields.get('modules.http.tls.client_auth')[2], /off.*optional.*required/);
});

test('listener examples explain routes, optional compression and site-scoped upstreams', () => {
  const {fields: http} = exampleFields('http');
  assert.match(http.get('routes.match_type')[2], /exact.*prefix.*regex/);
  assert.equal(http.get('routes.compression.min_length')[3], '<code>1024</code>');
  const {fields: https} = exampleFields('https');
  assert.match(https.get('sites.routes.proxy_upstream')[2], /本站/);
  assert.match(https.get('sites.upstreams.local.backends.address')[2], /host:port/);
  assert.match(https.get('sites.tls.private_key')[2], /PEM/);
});

test('standalone examples explain transport-specific choices and certificate references', () => {
  const {fields: stream} = exampleFields('stream');
  assert.match(stream.get('modules.stream.tcp.balance')[2], /round_robin.*least_conn/);
  assert.doesNotMatch(stream.get('modules.stream.udp.balance')[2], /least_conn/);
  for (const protocol of ['tcp', 'udp']) {
    const prefix = 'modules.stream.' + protocol + '.';
    assert.match(stream.get(prefix + 'balance')[2], /ip_hash.*consistent_hash/);
    assert.match(stream.get(prefix + 'backends.address')[2], /域名/);
    assert.equal(stream.get(prefix + 'health.interval_ms')[3], '<code>0</code>');
  }
  assert.equal(stream.get('modules.stream.tcp.tls.handshake_timeout_ms')[3], '<code>10000</code>');
  assert.equal(stream.get('modules.stream.tcp.upstream_tls.verify')[3], '<code>true</code>');
  assert.equal(stream.get('modules.stream.tcp.backends.weight')[3], '<code>1</code>');
  assert.equal(stream.get('modules.stream.udp.session.source_port_last')[3], '<code>29999</code>');
  const {fields: acme} = exampleFields('acme');
  assert.match(acme.get('modules.http.listen.address')[2], /65535/);
  assert.match(acme.get('modules.http.listen.versions')[2], /v1.*v2.*v3/);
  assert.equal(acme.get('modules.http.listen.tls')[3], '<code>false</code>');
  assert.match(acme.get('modules.http.tls.certificate')[2], /provider:\/\/acme\//);
  assert.match(acme.get('modules.acme.accept_terms')[2], /true/);
});

test('include guide explains composition and links to the main reference for process settings', () => {
  const guide = read('html/docs/config/include/index.html');
  const main = read('html/docs/config/maia/index.html');
  assert.match(guide, /id="用-include-拆分配置"/);
  assert.match(guide, /id="配置与换代"/);
  assert.match(guide, /同名表递归合并/);
  assert.match(guide, /docs\/config\/maia\/index\.html#1-/);
  assert.doesNotMatch(guide, /drain_timeout_ms|worker_cpu_affinity|draining_overflow/);
  assert.match(main, /id="process.drain_timeout_ms"/);
  assert.match(main, /id="modules.http.listeners.include"[\s\S]*?href="[^"]*docs\/config\/include\/index\.html"/);
});

test('Core reference follows the public Module, Registry and WorkerContext API', () => {
  const source = read('src/module.rs');
  const reference = read('docs/core-module-api.md');
  // The guide imports types and omits the leading _ on unused arguments.
  const normalize = s => s.replace(/\b(?:crate::(?:config::|memory::)?|std::path::)/g, '')
    .replace(/\b_(?=\w+:)/g, '').replace(/\s+/g, '').replaceAll(',)', ')');
  const methods = {};
  for (const [owner, block] of [
    ['Module', source.match(/^pub trait Module\b[^\n]*\{\n([\s\S]*?)^\}/m)[1]],
    ['Registry', source.match(/^impl Registry \{\n([\s\S]*?)^\}/m)[1]],
  ]) {
    for (const [, signature, name] of block.matchAll(/^    ((?:pub )?fn (\w+)\([^;{]*)/gm)) {
      if (owner === 'Registry' && !signature.startsWith('pub ')) continue;
      methods[owner + '::' + name] = normalize(signature);
    }
  }
  const documented = {};
  const headings = /^### `((?:Module|Registry)::\w+)`\n\n```rust\n(?:#\[[^\n]*\]\n)?([^;]+);\n```/gm;
  for (const [, name, signature] of reference.matchAll(headings)) documented[name] = normalize(signature);
  assert.deepEqual(documented, methods);

  const context = source.match(/^pub struct WorkerContext \{\n([\s\S]*?)^\}/m)[1];
  const table = read('docs/core-worker-api.md').split('## WorkerContext 字段速查')[1].split('\n## ')[0];
  assert.deepEqual([...table.matchAll(/^\| `(\w+)` \|/gm)].map(m => m[1]).sort(),
    [...context.matchAll(/^    pub (\w+):/gm)].map(m => m[1]).sort());
});

test('memory and container signatures match Core and link to individual methods', () => {
  const files = ['memory', 'memory/zone', 'memory/shared/zone', 'memory/shared/windows',
    'memory/slab', 'containers', 'containers/dict', 'containers/fifo', 'containers/tree'];
  // Platform stubs prefix unused arguments with underscores. Keep the types.
  const normalize = s => s.replace(/\b_(?=\w+:)/g, '').replace(/\s+/g, '')
    .replaceAll(',)', ')').replace(/->\(\)$/, '');
  const methods = new Map();
  for (const file of files) {
    const source = read('src/' + file + '.rs');
    const blocks = /^([ \t]*)impl(?:<[^>]+>)? (\w+)(?:<[^>]+>)? \{\n([\s\S]*?)^\1\}/gm;
    for (const [, , type, block] of source.matchAll(blocks)) {
      for (const [, signature, name] of block.matchAll(/^ +pub fn ((\w+)[^{]*)\{/gm)) {
        const id = type + '::' + name;
        const full = normalize(type + '::' + signature);
        if (methods.has(id)) assert.equal(methods.get(id), full, 'Platform mismatch for ' + id);
        methods.set(id, full);
      }
    }
  }
  const references = pages.filter(p => p.methods && (p.slug === 'worker-api' || p.slug.startsWith('shared-')))
    .map(p => ({ ...p, markdown: p.slug === 'worker-api' ? p.markdown.split('## 私有缓冲与共享内存')[1] : p.markdown }));
  const index = compile(references, new Map());
  const documented = new Map();
  for (const page of references) {
    const rows = /^\| `((\w+::\w+)(?:<\w+>)?\([^`]*\))` \| `([^`]+)` \| (.+) \|$/gm;
    for (const [, signature, id, result] of page.markdown.matchAll(rows)) {
      assert.ok(!documented.has(id), 'Duplicate method ' + id);
      assert.ok(index.some(r => r.heading === id && r.url === page.url + '#' + id), id);
      documented.set(id, normalize(signature + ' -> ' + result));
    }
  }
  assert.deepEqual(documented, methods);
});

test('public memory fields and enum variants have separate, searchable entries', () => {
  const source = ['memory', 'memory/zone', 'memory/slab'].map(name => read('src/' + name + '.rs')).join('\n');
  const expected = new Map();
  for (const [, type, body] of source.matchAll(/^pub struct (\w+) \{\n([\s\S]*?)^\}/gm)) {
    for (const [, field, kind] of body.matchAll(/^    pub (\w+): (.+),$/gm)) {
      expected.set(type + '.' + field, kind);
    }
  }
  const variants = new Set();
  for (const [, type, body] of source.matchAll(/^pub enum (\w+) \{\n([\s\S]*?)^\}/gm)) {
    for (const [, variant] of body.matchAll(/^    (\w+)\b/gm)) variants.add(type + '::' + variant);
  }
  const docs = pages.filter(p => p.methods && p.slug.startsWith('shared-')).map(p => ({ ...p }));
  const index = compile(docs, new Map());
  for (const [field, kind] of expected) {
    const row = index.find(r => r.heading === field && r.url.endsWith('#' + field));
    assert.ok(row?.text.startsWith(field + ' ' + kind + ' '), field);
  }
  for (const name of variants) {
    assert.ok(index.some(r => r.heading === name && r.url.endsWith('#' + name)), name);
  }
});

test('network, IPC and process references index public callbacks, fields and variants', () => {
  const rows = compile(pages.filter(p => p.methods).map(p => ({...p})), new Map());
  const targets = new Set(rows.filter(row => row.url.endsWith('#' + row.heading)).map(row => row.url));
  function expectEntry(page, name) {
    const url = '/docs/' + page + '/#' + name;
    assert.ok(targets.has(url), 'Missing API reference ' + url);
  }
  for (const [file, page, names] of [
    ['src/net/quic/application.rs', 'core/quic-api', ['Application', 'Budget']],
    ['modules/http/src/websocket.rs', 'http/websocket', ['Session']],
    ['src/ipc.rs', 'core/ipc-api', ['ControlMessage', 'Packet']],
    ['src/net/udp/request.rs', 'core/network-api', ['Direction', 'SendResult', 'CancelReason']],
    ['src/process/status.rs', 'core/status-api',
      ['MasterState', 'WorkerState', 'ReloadMode', 'ReloadResult', 'UdpPhase',
        'RuntimeStatus', 'WorkerStatus', 'ReloadStatus', 'ManagedUdpStatus']],
  ]) {
    const source = read(file);
    for (const name of names) {
      const block = source.match(new RegExp('^pub (trait|enum|struct) ' + name + '\\b[^\\n]*\\{\\n([\\s\\S]*?)^\\}', 'm'));
      assert.ok(block, 'Missing definition of ' + name);
      const member = {
        trait: /^    (?:fn|const|type) (\w+)/gm,
        enum: /^    (\w+)\b/gm,
        struct: /^    pub (\w+):/gm,
      }[block[1]];
      const entries = [...block[2].matchAll(member)];
      assert.ok(entries.length, 'Missing members of ' + name);
      const separator = block[1] === 'struct' ? '.' : '::';
      for (const [, key] of entries) expectEntry(page, name + separator + key);
    }
  }
  for (const [,name] of read('src/net/quic/client.rs').matchAll(/^    pub fn (\w+)\(/gm)) {
    expectEntry('core/quic-api', 'Client::' + name);
  }
  for (const [page, names] of Object.entries({
    'core/worker-api': ['LoggingModule::prepare', 'logging::builtin_variables', 'LogConfig::validate_registered', 'LogConfig::resolve_file_path'],
    'core/network-api': ['Connection::file_sender', 'FileSender::send_at', 'Connection::tls_ready', 'TlsStream::poll_io'],
    'core/quic-api': ['Config.max_bidi_total', 'Context.reply_credit'],
    'http/handler': ['Exchange::take_body_timeout', 'Http1BodyHint::Complete', 'Http1BodyHint::Grow', 'ReverseProxyHandler::from_backends_with_limit'],
    'http/rust-api': ['ProxyTransport.socket_endpoints', 'types::parse_authority', 'parser::parse_request'],
    'tls/renewal': ['maia_module_acme::register_with_http01', 'maia_module_acme::http_01'],
  })) {
    for (const name of names) expectEntry(page, name);
  }
});

test('the handbook includes recovery, validation and platform-specific regression instructions', () => {
  const body = url => pages.find(p => p.url === '/docs/' + url + '/').markdown;
  assert.match(body('ops'), /完整重启与恢复[\s\S]+check -c[\s\S]+-s restart[\s\S]+run -c/);
  assert.match(body('ops/echo'), /module_shared/);
  for (const page of ['dev/tests', 'dev/delivery']) {
    assert.match(body(page), /--manifest-path modules\/acme\/Cargo.toml/);
  }
  const tests = body('dev/tests');
  for (const [,name] of read('.github/workflows/ci.yml').matchAll(/--ignored --exact (\w+::\w+)/g)) {
    assert.ok(tests.includes(name), 'Missing CI test ' + name);
  }
  assert.match(tests, /Skipping the HTTP\/3 client test[\s\S]+1 passed/);
  assert.match(tests, /log_upgrade::/);
  assert.match(body('stream/capacity'), /ceil\(owner_partitions \/ process.workers\)[\s\S]+aggregate managed UDP lease quota/);
  assert.match(body('config/acme'), /no usable system roots/);
  const phases = body('http/pipeline');
  assert.match(phases, /运行功能回归[\s\S]+go test .*\.\/reload/);
  assert.doesNotMatch(phases, /初次重构性能对比|cd09be6|300\/300|phases\.py/);
});

test('HTML stays static, local and navigable without a JavaScript runtime', () => {
  const files = new Map(inventory('html/', '').map(name => [name.slice(5), read(name)]));
  const search = files.get('docs/_static/search.js');
  const rows = JSON.parse(search.slice('window.maiaIndex='.length).trim().slice(0,-1));
  validate(files, rows, archived);
  for (const page of pages) {
    const path = page.url.slice(1) + 'index.html';
    const html = files.get(path);
    assert.ok(html?.includes('<h1') && html.includes('<nav'), path);
    assert.ok(rows.some(row => row.url === page.url), 'Missing search entry ' + path);
    const aside = html.match(/<nav class="m-aside"[^>]*><h3>[^<]*<\/h3>(.*?)<\/nav>/s);
    if (aside) {
      const mobile = html.match(/<details class="m-page-nav">.*?<nav[^>]*>(.*?)<\/nav>/s);
      assert.equal(mobile?.[1], aside[1], 'Incomplete mobile page outline ' + path);
    }
  }
  assert.match(files.get('index.html'), /href="\.\/docs\/start\/index\.html"/);
  const sources = new Set();
  for (const [path, html] of files) {
    if (path.endsWith('.html')) {
      assert.doesNotMatch(html, /href="(?:\.\.?\/)+docs\/(?:[^"#]*\/)?(?=[#"])/, path);
      for (const [,href] of html.matchAll(/href="([^"]+)"/g)) {
        if (!href.startsWith(repository)) continue;
        const source = href.slice(repository.length).match(/^(?:tree|blob)\/master\/([^#?]+)/)?.[1];
        if (source) sources.add(decodeURIComponent(source));
      }
    }
  }
  for (const source of sources) assert.ok(existsSync(join(root,source)), 'Missing repository source ' + source);
  assert.match(files.get('docs/start/index.html'), /data-os="windows"/);
  assert.ok(rows.some(row => row.url.startsWith('/docs/core/new-module/#') && row.text.includes('builds/pulse.toml')));
  assert.ok(rows.some(row => row.url.startsWith('/docs/core/module-api/#') && row.heading === 'Module::on_network_ready'));
  assert.ok(rows.some(row => row.url.startsWith('/docs/http/proxy/') && row.text.includes('proxy_pass')));
  assert.equal(rows.filter(row => row.url.startsWith('/docs/reports/')).length, 1);
  assert.doesNotMatch(search, /manifest_sha256|stable_sources=|docs\/benchmarks\//);
  for (const [path,text] of files) {
    if (path.endsWith('.svg') || path.endsWith('.css')) assert.doesNotMatch(text, /@import|url\(["']?https?:/);
    if (path.endsWith('.js')) new Script(text);
    assert.doesNotMatch(path, /(?:\.md|\.jsonl|\.toml|\.lock|\.pem|\.key|\.txt)$/i);
  }
  for (const name of ['maia.svg','maia.ico']) {
    assert.deepEqual(readFileSync(join(root,'html/docs/_static',name)),readFileSync(join(root,'assets',name)));
  }
});

test('only matching program inputs can publish the measured build', () => {
  const program = JSON.parse(read('tools/handbook/program.json'));
  assert.equal(program.commit, measuredRevision);
  assert.equal(revisionFor(program.inputs,program), measuredRevision);
  assert.equal(revisionFor('changed', program), null);
  const html = read('html/docs/reports/index.html');
  const valid = revisionFor(inputsDigest(), program) === measuredRevision;
  assert.equal(html.includes('data-value='),valid);
  assert.equal(html.includes(measuredRevision.slice(0,7)),valid);
  for (const name of ['report.css','report.js']) {
    assert.equal(existsSync(join(root,'html/docs/_static',name)),valid);
  }
  if (!valid) assert.match(html, /当前版本尚无实测数据/);
});

test('markdown escapes raw HTML and resolves a fragment in its own guide', () => {
  const pages = ['a','b'].map(key => ({
    url:'/docs/'+key+'/', title:key, source:key+'.md', chapter:{title:key},
    markdown:'## 说明\n\n[本页](#说明) [另页](b.md#说明)\n\n<script>alert(1)</script>',
  }));
  compile(pages,new Map());
  assert.doesNotMatch(pages[0].body, /<script>/);
  assert.match(pages[0].body, /href="#说明"/);
  assert.match(pages[0].body, /href="\/docs\/b\/#说明"/);
});

test('validation rejects broken targets, duplicate id and external dependencies', () => {
  for (const html of ['<a href="#missing"></a>','<a href="missing/"></a>',
    '<i id="dup"></i><i id="dup"></i>', '<script src="https://example.org/script.js"></script>']) {
    const files = new Map([['index.html','<!doctype html>' + html]]);
    assert.throws(() => validate(files, [], []), /missing target|duplicate id|external resource/);
  }
});
