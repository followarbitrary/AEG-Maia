import { createHash } from 'node:crypto';
import { posix as path } from 'node:path';
import MarkdownIt from 'markdown-it';
import Slugger, { slug } from 'github-slugger';
import hljs from 'highlight.js/lib/common';
import { renderMermaidSVG } from 'beautiful-mermaid';
import { archived } from './content.mjs';

const md = new MarkdownIt({ html: false, linkify: false });
export const escape = md.utils.escapeHtml;
export const digest = value => createHash('sha256').update(value).digest('hex').slice(0, 12);
export const repository = 'https://github.com/followarbitrary/AEG-Maia/';
const plain = token => (token.children ?? []).map(t => t.content).join('').trim();

// A table row with an id also becomes a directly searchable reference entry.
function linkRow(page, row, token, id, scope) {
  if (page.anchors.has(id)) throw new Error(page.source + ': duplicate reference ' + id);
  row.attrSet('id', id);
  page.anchors.add(id);
  const link = new token.constructor('link_open', 'a', 1);
  link.attrSet('href', '#' + id);
  link.attrSet('title', id);
  if (scope) link.attrSet('data-scope', scope);
  token.children = [link, ...token.children, new token.constructor('link_close', 'a', -1)];
}

// Use Type.field and Type::method to distinguish fields from their setters.
function apiAnchors(tokens, page) {
  let table, columns;
  for (const [i, token] of tokens.entries()) {
    if (token.type === 'table_open') {
      table = token;
      columns = 0;
    }
    if (token.type === 'th_open') columns++;
    // Only the signature / type / contract tables use the stacked reference layout.
    if (columns !== 3 || token.type !== 'tr_open' || tokens[i + 1]?.type !== 'td_open') continue;
    const cell = tokens[i + 2];
    if (cell.children?.length !== 1 || cell.children[0].type !== 'code_inline') continue;
    const key = plain(cell);
    const method = key.match(/^(\w+::\w+)(?:<\w+>)?\((?!.*\)\.).*\)$/)?.[1];
    const id = method ?? key.match(/^(?:[A-Z]\w*\.\w+|\w+::\w+)$/)?.[0];
    if (!id) continue;
    table.attrSet('class', 'm-methods');
    if (!method) token.attrSet('class', 'm-member');
    linkRow(page, token, cell, id);
  }
}

// Every table in a configuration reference belongs to the TOML path
// in its h3. Keep identically named keys in different scopes addressable.
function settingsAnchors(tokens, page) {
  let scope, row;
  // Preserve links to the former heading named after each example file.
  page.anchors.add(slug(page.source));
  for (const [i, token] of tokens.entries()) {
    if (token.type === 'heading_open') {
      scope = token.tag === 'h3' ? tokens[i + 1].children[0].content : null;
    }
    if (token.type === 'tr_open') row = token;
    if (token.type !== 'inline' || tokens[i - 1]?.type !== 'td_open') continue;
    if (!plain(token)) throw new Error(`Missing configuration detail under ${scope}`);
    if (row.attrGet('id')) continue;
    const key = plain(token);
    if (!scope || !/^[a-z][\w.]*$/.test(scope) || !/^[a-z]\w*$/.test(key)) {
      throw new Error(`Invalid configuration path: ${scope}.${key}`);
    }
    linkRow(page, row, token, scope + '.' + key, scope);
  }
}

// Raw HTML stays disabled, even for local Markdown. Preserve the small set of
// legacy anchor tags used by the guides, without enabling arbitrary attributes.
function parse(page) {
  const tokens = md.parse(page.markdown, {});
  const slugs = new Slugger();
  page.headings = [];
  page.anchors = new Set();
  for (const [i, token] of tokens.entries()) {
    if (token.type === 'heading_open') {
      const title = plain(tokens[i + 1]);
      const id = slugs.slug(title);
      if (!id || token.tag === 'h1') throw new Error(`${page.url}: invalid heading ${title}`);
      token.attrSet('id', id);
      page.headings.push({ id, title, level: Number(token.tag[1]) });
      page.anchors.add(id);
    }
    if (token.type !== 'inline' || !token.content.includes('<a ')) continue;
    for (const child of token.children) {
      if (child.type !== 'text') continue;
      child.content = child.content.replace(/<a (?:name|id)="([\p{L}\p{N}_.:-]+)"><\/a>/gu, (_, id) => {
        page.anchors.add(id);
        token.meta ??= [];
        token.meta.push(id);
        return '';
      });
    }
  }
  if (page.settings) settingsAnchors(tokens, page);
  if (page.methods) apiAnchors(tokens, page);
  return tokens;
}

const renderText = md.renderer.rules.text;
md.renderer.rules.text = (...args) => renderText(...args).replace(/&lt;br\s*\/?&gt;/gi, '<br>');
md.renderer.rules.table_open = (tokens, idx) => tokens[idx].attrGet('class') === 'm-methods'
  ? '<div class="m-table m-methods"><table>\n' : '<div class="m-table"><table>\n';
md.renderer.rules.table_close = () => '</table></div>\n';
md.renderer.rules.fence = (tokens, idx, options, env) => {
  const { info, content } = tokens[idx];
  const lang = info.trim().split(/\s+/)[0] || 'text';
  const source = content.replace(/\n$/, '');
  if (lang === 'mermaid') {
    const name = `docs/_static/diagram-${digest(source)}.svg`;
    if (!env.files.has(name)) {
      const svg = renderMermaidSVG(source, {
        font: 'system-ui', padding: 22, bg: '#f7faff', fg: '#193455', accent: '#255fe8',
      }).replace(/^\s*@import [^\n]+$/gm, '');
      if (/@import|https:\/\/|<script|<foreignObject|\son\w+=/i.test(svg)) throw new Error(`Unexpected SVG in ${env.page.url}`);
      env.files.set(name, svg);
    }
    const alt = escape((env.section || env.page.title) + ' · ' + (source.startsWith('sequenceDiagram') ? '时序图' : '流程图'));
    return `<figure class="m-diagram"><a href="/${name}" target="_blank" rel="noopener" aria-label="放大${alt}"><img loading="lazy" src="/${name}" alt="${alt}"></a>
<figcaption><details><summary>查看 Mermaid 源码</summary><pre><code>${escape(source)}</code></pre></details><a href="/${name}" target="_blank" rel="noopener">放大查看 ↗</a></figcaption></figure>\n`;
  }
  const syntax = lang === 'toml' ? 'ini' : lang;
  const code = hljs.getLanguage(syntax) && syntax !== 'text'
    ? hljs.highlight(source, { language: syntax, ignoreIllegals: true }).value : escape(source);
  const block = `<pre data-lang="${escape(lang)}"><code>${code}</code></pre>\n`;
  if (env.page.settings && info === 'toml source') {
    return `<details class="m-example" id="${slug(env.page.source)}"><summary>查看完整示例 <code>${escape(env.page.source)}</code></summary>${block}</details>\n`;
  }
  return block;
};

function locate(pages) {
  const routes = new Map([['LICENSE', '/docs/license/'], ['docs/README.md', '/docs/'],
    ['builds/', '/docs/config/plans/'], ['examples/', '/docs/config/'], ['html/', '/']]);
  for (const page of pages) {
    if (!routes.has(page.source)) routes.set(page.source, page.url);
    for (const id of page.anchors) routes.set(page.source + '#' + id, page.url + '#' + id);
    for (const { id, title } of page.headings) {
      if (title.startsWith('builds/') && title.endsWith('.toml')) routes.set(title, page.url + '#' + id);
    }
  }
  return (href, page) => {
    if (href.startsWith('/docs/') || href === '/') return href;
    if (/^https?:\/\/127\.0\.0\.1:8080\/(?:docs\/.*)?$/.test(href)) return new URL(href).pathname;
    if (/^(https?:|mailto:)/.test(href)) return href;
    const [file, fragment] = decodeURIComponent(href).split('#');
    const source = file ? path.join(path.dirname(page.source), file) : page.source;
    if (archived.includes(source) || source.startsWith('docs/benchmarks/') || source.startsWith('../')) {
      throw new Error(`${page.url}: unexpected link to ${source}`);
    }
    if (fragment) {
      if (source === page.source && page.anchors.has(fragment)) return '#' + fragment;
      const anchor = routes.get(source + '#' + fragment);
      if (anchor) return anchor;
    }
    if (!fragment && routes.has(source)) return routes.get(source);
    // Only source files and sections not included in the reader link out.
    return repository + (source.endsWith('/') ? 'tree/' : 'blob/') + 'master/' + source + (fragment ? '#' + fragment : '');
  };
}

// Resolve links after all headings have been indexed. A source file can span
// many pages and the same fragment may be reused in different source files.
export function compile(pages, files) {
  for (const page of pages) page.tokens = parse(page);
  const resolve = locate(pages);
  const index = [];
  for (const page of pages) {
    const env = { page, files };
    let section, os, row;
    const blocks = [];
    const tokens = page.tokens;
    const newSection = (title, anchor) => {
      section = { title: page.title, heading: title, url: page.url + anchor, text: '' };
      index.push(section);
      env.section = title;
    };
    newSection(page.chapter.title, '');
    const explicit = new Set(page.headings.map(h => h.id));
    for (const [i, token] of tokens.entries()) {
      if (token.type === 'tr_open' && token.attrGet('id')) {
        const path = token.attrGet('id');
        row = { title: page.title, heading: path, url: page.url + '#' + path, text: '' };
        index.push(row);
      }
      if (token.type === 'tr_close') row = null;
      if (token.type === 'heading_open') {
        const heading = plain(tokens[i + 1]);
        if (token.tag === 'h2') {
          if (os) blocks.push('</section>');
          os = page.url === '/docs/start/' && heading.match(/^(Linux|Windows) 快速开始$/)?.[1].toLowerCase();
          if (os) blocks.push(`<section data-os="${os}">`);
        }
        newSection(heading, '#' + token.attrGet('id'));
      }
      if (token.type === 'inline') {
        for (const id of token.meta || []) {
          if (!explicit.has(id)) blocks.push(`<span id="${escape(id)}"></span>`);
          explicit.add(id);
        }
        for (const child of token.children) {
          if (child.type === 'link_open') child.attrSet('href', resolve(child.attrGet('href'), page));
          if (child.type === 'image') throw new Error(`Register image in public assets: ${child.attrGet('src')}`);
        }
        (row ?? section).text += ' ' + plain(token);
        blocks.push(md.renderer.renderInline(token.children, md.options, env));
      } else {
        if (token.type === 'fence' && !['mermaid','toml source'].includes(token.info)) section.text += ' ' + token.content;
        const rule = md.renderer.rules[token.type];
        blocks.push(rule ? rule(tokens, i, md.options, env, md.renderer) : md.renderer.renderToken(tokens, i, md.options));
      }
    }
    if (os) blocks.push('</section>');
    page.body = blocks.join('');
    delete page.tokens;
  }
  for (const row of index) row.text = row.text.replace(/\s+/g, ' ').trim();
  return index;
}
