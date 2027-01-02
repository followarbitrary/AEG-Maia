import { parse } from 'parse5';

// Resolve from the same directory URL that the HTTP file handler serves.
const origin = 'https://handbook.invalid';
export function validate(files, index, archived) {
  const refs = [];
  const anchors = new Map();
  for (const [name, data] of files) {
    if (!/^(?:[a-z0-9_-]+\/)*[a-z0-9_-]+\.(?:html|svg|ico|css|js)$/.test(name)) throw Error('Bad path ' + name);
    if (!name.endsWith('.html')) continue;
    const ids = new Set();
    anchors.set(name, ids);
    const document = parse(data, {onParseError(err) {
      throw new Error(`${name}:${err.startLine}: ${err.code}`);
    }});
    function visit(node) {
      for (const {name:attr, value} of node.attrs || []) {
        if (attr === 'id') {
          if (ids.has(value)) throw new Error(`${name}: duplicate id ${value}`);
          ids.add(value);
        } else if (['src','href','data-search-index'].includes(attr)) {
          const url = new URL(value, origin + '/' + name);
          if (url.origin === origin) refs.push([name,url]);
          else if (node.tagName !== 'a' || !['https:', 'http:', 'mailto:'].includes(url.protocol)) {
            throw new Error(`${name}: external resource ${value}`);
          }
        }
      }
      for (const child of node.childNodes || []) visit(child);
    }
    visit(document);
  }
  for (const row of index) refs.push(['search',new URL(row.url,origin)]);
  for (const [name, url] of refs) {
    const target = url.pathname.slice(1) + (url.pathname.endsWith('/') ? 'index.html' : '');
    const fragment = decodeURIComponent(url.hash.slice(1));
    if (!files.has(target) || (fragment && !anchors.get(target)?.has(fragment))) {
      throw new Error(`${name}: missing target ${target}#${fragment}`);
    }
  }
  const publicText = [...files.values()].filter(v => typeof v === 'string').join('\n');
  for (const path of archived) {
    if (publicText.includes(path)) throw new Error('Archived source in public files: ' + path);
  }
}
