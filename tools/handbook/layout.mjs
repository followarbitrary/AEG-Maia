import { readFileSync } from 'node:fs';
import { escape as e, repository } from './markdown.mjs';

const template = name => readFileSync(new URL('theme/' + name, import.meta.url), 'utf8').replaceAll('\r\n', '\n');
const symbols = template('icons.svg');
const home = template('home.html');
const icons = { start:'term', config:'code', core:'chip', http:'web', stream:'network', tls:'shield', dev:'box', ops:'pulse', reports:'stats' };
const groups = { start:'入门', core:'架构与模块', ops:'运维与验证' };
const icon = id => `<svg class="m-ico" aria-hidden="true"><use href="#mm-${id}"/></svg>`;
const logo = '<img alt="" src="/docs/_static/maia.svg" width="36" height="36">AEG Maia';
const link = (url, text, active = false) =>
  `<a href="${e(url)}"${active ? ' aria-current="page"' : ''}>${text}</a>`;

function navigation(chapters, page, expand) {
  return chapters.map(c => {
    const active = page.chapter === c;
    const header = groups[c.id] && expand ? `<h3>${groups[c.id]}</h3>` : '';
    const entry = link(c.pages[0].url, icon(icons[c.id]) + e(c.title), active);
    const children = active && expand && c.pages.length > 1
      ? `<div class="m-sub">${c.pages.map(p => link(p.url, e(p.title), p === page)).join('')}</div>` : '';
    return header + entry + children;
  }).join('\n');
}

function header(chapters, page) {
  const selected = page.chapter?.id;
  return `<header class="m-header">
  <div class="m-shell m-bar">
    <a class="m-logo" href="/">${logo}</a>
    <nav class="m-nav" aria-label="主导航">
    ${link('/', '文档首页', page.url === '/')}
    ${chapters.filter(c => ['start','config','reports'].includes(c.id))
      .map(c => link(c.pages[0].url, e(c.title), selected === c.id)).join('')}
    </nav>
    <div class="m-tools">
      <button class="m-search" data-search>${icon('search')}搜索文档<kbd>/</kbd></button>
      <button class="m-tool m-small-search" aria-label="搜索文档" data-search>${icon('search')}</button>
      <button class="m-tool m-theme" aria-label="切换深浅色">${icon('moon')}</button>
      <button class="m-tool m-menu" aria-label="文档目录" aria-expanded="false">${icon('menu')}</button>
      <noscript>${link('/docs/', '文档目录')}</noscript>
    </div>
  </div>
  <nav class="m-popmenu" aria-label="移动端导航" hidden>${link('/docs/',icon('book')+'文档目录')}${navigation(chapters, page, false)}</nav>
  <div class="m-popsearch" hidden>
    <div class="m-query">${icon('search')}<input type="search" aria-label="搜索章节" placeholder="搜索章节、配置项和命令" autocomplete="off"><button class="m-tool" aria-label="关闭搜索">${icon('close')}</button></div>
    <div class="m-results" aria-live="polite"></div>
  </div>
</header>`;
}

function directory(chapters) {
  return '<h1>文档目录</h1><div class="m-list">' + chapters.map(c =>
    `<section><h2 id="${c.id}">${icon(icons[c.id])} ${e(c.title)}</h2>
     <p>${e(c.intro)}</p><div>${c.pages.map(p => link(p.url, e(p.title) + icon('chevron'))).join('')}</div></section>`
  ).join('\n') + '</div>';
}

function reader(chapters, page) {
  const {chapter, title, source, headings = []} = page;
  const id = chapter?.id ?? 'extra';
  const report = id === 'reports';
  const first = page === chapter?.pages[0];
  const parent = chapter && !first ? link(chapter.pages[0].url, e(chapter.title)) : '';
  const crumb = [link('/', '文档首页'), page.url !== '/docs/' && link('/docs/', '文档目录'),
    parent, `<span>${e(first ? chapter.title : title)}</span>`].filter(Boolean).join(icon('chevron'));
  const opening = headings[0];
  const firstHeader = opening && `<h2 id="${opening.id}">${e(title)}</h2>`;
  const promote = !first && opening && page.body.startsWith(firstHeader);
  const outline = promote ? headings.slice(1) : headings;
  const sections = outline.filter(h => h.level === 2);
  const toc = (sections.length > 1 ? sections : outline.filter(h => h.level <= 3))
    .map(h => link('#' + h.id, e(h.title))).join('');
  const aside = toc ? `<nav class="m-aside" aria-label="本页导航"><h3>本页内容</h3>${toc}</nav>` : '';
  const pageNav = toc
    ? `<details class="m-page-nav"><summary>${page.settings ? '按章节查找配置项' : '本页目录'}</summary><nav aria-label="本页导航">${toc}</nav></details>` : '';
  const items = chapter?.pages.length > 1
    ? `<details class="m-sections"><summary>本章目录</summary>${chapter.pages.map(p => link(p.url, e(p.title), p === page)).join('')}</details>` : '';
  const list = chapters.flatMap(c => c.pages);
  const i = list.indexOf(page);
  const prev = list[i - 1], next = list[i + 1];
  const adjacent = i < 0 ? '' : `<nav class="m-next" aria-label="上一篇和下一篇">
    ${link(prev?.url || '/', icon('arrow') + e(prev?.title || '文档首页'))}
    ${link(next?.url || '/docs/', e(next?.title || '文档目录') + icon('arrow'))}</nav>`;
  const byline = source ? `<div class="m-source">原文　${link(repository+'blob/master/'+source, e(source))}</div>` : '';
  const body = page.url === '/docs/' ? directory(chapters) : promote ? page.body.slice(firstHeader.length) : page.body;
  const headingId = promote ? ` id="${opening.id}"` : '';
  const heading = report || page.url === '/docs/' ? '' : `<h1${headingId}>${e(first ? chapter.title : title)}</h1>`;
  const intro = first && !report ? `<p class="m-intro-text">${e(chapter.intro)}</p>` : '';
  return `<div class="m-shell m-reader${report ? ' r-open' : !toc ? ' m-wide' : ''}">
  <nav class="m-side" aria-label="文档章节">${navigation(chapters, page, true)}</nav>
  <div class="m-article">
    <nav class="m-crumb" aria-label="当前位置">${crumb}</nav>
    ${items}
    <article data-page="${id}"${report ? '' : ' class="m-prose"'}>${heading}${intro}${pageNav}${body}</article>
    ${byline}${adjacent}
  </div>
  ${aside}
</div>`;
}

export function layout(chapters, page, version, assets) {
  const { url } = page;
  const isHome = url === '/';
  const prefix = isHome ? './' : '../'.repeat(url.split('/').length - 2);
  const asset = name => '/docs/_static/' + name + '?v=' + assets[name];
  const report = page.chapter?.id === 'reports' && assets['report.js'];
  const main = isHome ? home.replace('{{version}}', e(version)) : reader(chapters, page);
  const doc = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>${isHome ? '' : e(page.title)+' · '}AEG Maia 使用手册</title>
<link rel="icon" href="/docs/_static/maia.ico" sizes="any">
<link rel="icon" href="/docs/_static/maia.svg" type="image/svg+xml">
<link rel="stylesheet" href="${asset('site.css')}">${page.settings ? `\n<link rel="stylesheet" href="${asset('settings.css')}">` : ''}
${report ? `<link rel="stylesheet" href="${asset('report.css')}">` : ''}
<script defer src="${asset('site.js')}" data-search-index="${asset('search.js')}"></script>
${report ? `<script defer src="${asset('report.js')}"></script>` : ''}
</head>
<body id="top">
<div id="maia-handbook" data-root="${prefix}">
${symbols}
${header(chapters, page)}
<main>${main}</main>
<footer class="m-shell m-foot"><span>${logo} · ${link('/docs/license/', 'MITNC-1.0')}</span>
<a href="#top">返回顶部 ${icon('up')}</a></footer>
</div>
</body>
</html>
`;
  // Local files need an explicit index even without JS. The HTTP homepage
  // is served at / only, so retain the existing root link.
  return doc.replace(/^[ \t]+$/gm, '')
    .replace(/href="(\/docs\/(?:[^"#]*\/)?)(?=[#"])/g, 'href="$1index.html')
    .replace(/\b(href|src|data-search-index)="\/(?!\/)/g, (_, attr) => attr + '="' + prefix);
}
