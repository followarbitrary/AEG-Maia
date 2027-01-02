import assert from 'node:assert/strict';
import { test } from 'node:test';
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { Script } from 'node:vm';
import { archived, chapters } from './content.mjs';
import { compile } from './markdown.mjs';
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
  }
  assert.match(files.get('index.html'), /href=".\/docs\/start\/"/);
  assert.match(files.get('docs/start/index.html'), /data-os="windows"/);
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
