import { existsSync, lstatSync, mkdirSync, readdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { parseArgs } from 'node:util';
import { archived, chapters } from './content.mjs';
import { compile, digest, escape } from './markdown.mjs';
import { layout } from './layout.mjs';
import { inputsDigest, revisionFor, root } from './revision.mjs';
import { renderReport } from './report/index.mjs';
import { validate } from './validate.mjs';

const { values: { check } } = parseArgs({options: {check: {type:'boolean'}}});
const read = path => readFileSync(join(root, path), 'utf8').replaceAll('\r\n', '\n');
const catalog = chapters(read);
const version = read('Cargo.toml').match(/^version = "([^"]+)"/m)[1];
const identity = JSON.parse(read('tools/handbook/program.json'));
const revision = revisionFor(inputsDigest(), identity);
const report = await renderReport(revision);
const files = new Map();
const pages = [];
for (const chapter of catalog) {
  for (const page of chapter.pages) {
    page.chapter = chapter;
    page.url = `/docs/${chapter.id}/` + (page.slug ? page.slug + '/' : '');
    pages.push(page);
  }
}
const index = compile(pages, files);
const reports = {
  id:'reports', title:'性能报告', intro:report.js ? '查看 HTTP 请求、Stream TCP 与 UDP 转发的吞吐量和延迟，以及普通 UDP 的重载耗时。' : '当前版本尚无实测数据。',
  pages: [{title:'性能报告', url:'/docs/reports/', body:report.html}],
};
reports.pages[0].chapter = reports;
catalog.push(reports);
index.push({title:reports.title, heading:'运维与验证', url:'/docs/reports/', text:reports.intro});
pages.push(reports.pages[0], {title:'手册首页',url:'/'},{title:'文档目录',url:'/docs/'},
  {title:'项目许可',url:'/docs/license/',body:`<pre class="m-license" lang="en">${escape(read('LICENSE'))}</pre>`});

const assets = {};
function asset(name, data) {
  if (!data) return;
  assets[name] = digest(data);
  files.set('docs/_static/' + name, data);
}
for (const name of ['maia.svg', 'maia.ico']) asset(name, readFileSync(join(root, 'assets', name)));
for (const name of ['site.css', 'site.js', 'settings.css']) asset(name, read('tools/handbook/theme/' + name));
asset('search.js', `window.maiaIndex=${JSON.stringify(index).replaceAll('<','\\u003c')};\n`);
asset('report.js', report.js);
asset('report.css', report.css);
for (const page of pages) {
  const path = page.url.slice(1) + 'index.html';
  if (files.has(path)) throw new Error('Duplicate page ' + path);
  files.set(path, layout(catalog, page, version, assets));
}
validate(files, index, archived);

// Only update files inside this dedicated directory. Reject symlinks and
// unexpected content rather than deleting or exposing unrelated files.
const target = join(root, 'html');
const current = new Set();
function scan(prefix) {
  for (const entry of readdirSync(join(target, prefix), {withFileTypes:true})) {
    const path = prefix + entry.name;
    if (entry.isDirectory()) scan(path + '/');
    else if (entry.isFile()) current.add(path);
    else throw new Error('Unexpected file type in html: ' + path);
  }
}
if (existsSync(target)) {
  if (!lstatSync(target).isDirectory()) throw new Error('Expected a directory ' + target);
  scan('');
}
const stale = [...current].filter(path => !files.has(path));
for (const path of stale) {
  if (!/^docs\/(?:_static\/(?:diagram-[a-f0-9]{12}\.svg|report\.(?:css|js))|(?:[a-z0-9-]+\/)+index\.html)$/.test(path)) {
    throw new Error(`Unexpected public file ${path}. Move it outside html.`);
  }
}
const changed = [...files].filter(([p, data]) => !current.has(p) || !readFileSync(join(target,p)).equals(Buffer.from(data)));
if (check && (changed.length || stale.length)) {
  throw new Error('Regenerate with npm --prefix tools/handbook run build: ' +
    [...changed.map(([name]) => name), ...stale].join(', '));
}
for (const [p,data] of changed) {
  const path = join(target, p);
  mkdirSync(dirname(path), {recursive:true});
  const tmp = path + '.' + process.pid + '.tmp';
  writeFileSync(tmp, data, { flag:'wx' });
  renameSync(tmp, path);
}
for (const path of stale) unlinkSync(join(target, path));
console.log(`${check ? 'Verified' : 'Built'} ${pages.length} pages, ${index.length} search entries, ${files.size} files. Measured builds: ${report.builds?.join(', ') ?? 'none'}.`);
