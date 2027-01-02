(() => {
  'use strict';
  const root = document.getElementById('maia-handbook');
  const query = selector => root.querySelector(selector);
  const all = selector => [...root.querySelectorAll(selector)];
  const searchIndex = document.currentScript.dataset.searchIndex;
  const base = new URL(root.dataset.root, location.href);
  const currentPath = location.pathname.replace(/index\.html$/, '');
  const local = location.protocol === 'file:';
  const svg = name => {
    const icon = query('.m-search svg').cloneNode(true);
    icon.querySelector('use').setAttribute('href', '#' + 'mm-' + name);
    return icon;
  };
  function pageLink(href) {
    const url = new URL(href, base);
    if (local && url.protocol === 'file:' && url.pathname.endsWith('/')) url.pathname += 'index.html';
    return url.href;
  }
  // Keep short directory URLs when served by Maia. Local chapter links are
  // already explicit. Only the site root needs an index on the filesystem.
  for (const a of all('a[href]')) {
    const href = a.getAttribute('href');
    if (local && href === root.dataset.root) a.href = pageLink(a.href);
    if (!local && href.startsWith(root.dataset.root + 'docs/')) {
      a.setAttribute('href', href.replace(/index\.html(?=#|$)/, ''));
    }
  }
  const theme = query('.m-theme');
  const system = matchMedia('(prefers-color-scheme: dark)');
  function setTheme(value) {
    const dark = value ? value === 'dark' : system.matches;
    root.dataset.theme = dark ? 'dark' : 'light';
    document.documentElement.style.colorScheme = root.dataset.theme;
    theme.replaceChildren(svg(dark ? 'sun' : 'moon'));
    theme.setAttribute('aria-label', dark ? '切换到浅色' : '切换到深色');
  }
  let preference;
  try { preference = localStorage.getItem('maia-theme'); } catch {}
  setTheme(preference);
  system.addEventListener('change', () => setTheme(preference));
  theme.addEventListener('click', () => {
    preference = root.dataset.theme === 'dark' ? 'light' : 'dark';
    setTheme(preference);
    try { localStorage.setItem('maia-theme', preference); } catch {}
  });
  const menu = query('.m-menu');
  const mobile = query('.m-popmenu');
  const search = query('.m-popsearch');
  const field = query('.m-query input');
  const results = query('.m-results');
  let opener;
  function close() {
    search.hidden = mobile.hidden = true;
    menu.setAttribute('aria-expanded', 'false');
    menu.replaceChildren(svg('menu'));
    for (const trigger of all('[data-search]')) trigger.setAttribute('aria-expanded','false');
  }
  menu.addEventListener('click', () => {
    const open = mobile.hidden;
    close();
    if (open) {
      opener = menu;
      mobile.hidden = false;
      menu.setAttribute('aria-expanded','true');
      menu.replaceChildren(svg('close'));
    }
  });
  let loaded;
  function loadIndex() {
    if (!loaded) loaded = new Promise((resolve, reject) => {
      const script = document.createElement('script');
      script.src = searchIndex;
      script.onload = () => window.maiaIndex ? resolve() : reject();
      script.onerror = reject;
      document.head.append(script);
    });
    return loaded;
  }
  function renderMatches() {
    if (!window.maiaIndex) return;
    const term = field.value.trim().toLowerCase();
    const words = term.split(/\s+/).filter(Boolean);
    const matches = [];
    for (const row of window.maiaIndex) {
      const title = (row.title + ' ' + row.heading).toLowerCase();
      const text = row.text.toLowerCase();
      if (!words.every(w => title.includes(w) || text.includes(w))) continue;
      if (!words.length && row.url.includes('#')) continue;
      // Prefer a full path, then a matching key. When examples share a key,
      // show its explanation in the open example before the other pages.
      const heading = row.heading.toLowerCase();
      const exact = heading === term ? 2 : heading.endsWith('.' + term) || heading.endsWith('::' + term) ? 1 : 0;
      const here = exact && new URL(row.url.slice(1),base).pathname === currentPath;
      const score = words.reduce((sum,w) => sum + (title.includes(w) ? 10 : 0)
        + Math.min(6, text.split(w, 7).length - 1), 0) - (row.heading.endsWith('.toml') ? 2 : 0);
      matches.push({row,exact,here,score});
    }
    results.replaceChildren();
    if (!matches.length) results.textContent = '没有匹配的章节，请尝试配置项或命令。';
    for (const {row} of matches.sort((a,b) => b.exact - a.exact || b.here - a.here || b.score - a.score).slice(0, 12)) {
      const a = document.createElement('a');
      a.href = pageLink(row.url.slice(1));
      const body = document.createElement('span');
      const caption = document.createElement('small');
      body.textContent = row.heading === row.title ? row.title : row.title + ' · ' + row.heading;
      const offset = words.length ? row.text.toLowerCase().indexOf(words[0]) : -1;
      const start = Math.max(0, offset - 15);
      caption.textContent = (start ? '…' : '') + row.text.slice(start,start + 62) + (row.text.length > start + 62 ? '…' : '');
      if (row.text) body.append(caption);
      a.append(body,svg('chevron'));
      results.append(a);
    }
  }
  async function openSearch(trigger) {
    close();
    opener = trigger;
    trigger.setAttribute('aria-expanded','true');
    search.hidden = false;
    field.value = '';
    field.focus();
    results.textContent = '正在读取本地索引…';
    try {
      await loadIndex();
      renderMatches();
    } catch {
      loaded = null;
      results.textContent = '无法读取搜索索引，请从文档目录浏览。';
    }
  }
  for (const trigger of all('[data-search]')) trigger.addEventListener('click', () => openSearch(trigger));
  field.addEventListener('input',renderMatches);
  query('.m-query button').addEventListener('click', () => { close(); opener?.focus(); });
  const header = query('.m-header');
  document.addEventListener('click', event => {
    // Switching the menu icon can detach the original event target.
    if (!event.composedPath().includes(header) || event.target.closest('a')) close();
  });
  document.addEventListener('keydown', event => {
    if (event.key === 'Escape' && (!search.hidden || !mobile.hidden)) {
      close();
      opener?.focus();
    } else if (event.key === '/' && !event.metaKey && !event.ctrlKey && !event.altKey
        && !event.target.closest('input,textarea,[contenteditable]')) {
      event.preventDefault();
      openSearch(all('[data-search]').find(t => t.offsetWidth));
    } else if (!search.hidden) {
      const links = [...results.children];
      const i = links.indexOf(document.activeElement);
      if (event.key === 'Enter' && event.target === field) links[0]?.click();
      if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
        event.preventDefault();
        (links[i + (event.key === 'ArrowDown' ? 1 : -1)] || field).focus();
      }
    }
  });

  const platforms = all('section[data-os]');
  if (platforms.length) {
    const tabs = document.createElement('div');
    tabs.className = 'm-tabs';
    tabs.setAttribute('role','group');
    tabs.setAttribute('aria-label','操作系统');
    platforms[0].before(tabs);
    function select(os) {
      for (const section of platforms) section.hidden = section.dataset.os !== os;
      for (const button of tabs.children) button.setAttribute('aria-pressed',String(button.dataset.system === os));
    }
    for (const section of platforms) {
      const button = document.createElement('button');
      button.dataset.system = section.dataset.os;
      button.textContent = section.dataset.os === 'linux' ? 'Linux' : 'Windows';
      button.onclick = () => {
        select(section.dataset.os);
        if (location.hash) history.replaceState(null, '', '#' + encodeURIComponent(section.querySelector('h2').id));
      };
      tabs.append(button);
    }
    const reveal = () => {
      let anchor;
      try { anchor = decodeURIComponent(location.hash.slice(1)); } catch { return; }
      const target = document.getElementById(anchor);
      const section = target?.closest('[data-os]');
      if (section) {
        select(section.dataset.os);
        target.scrollIntoView();
      }
    };
    select('linux');
    reveal();
    window.addEventListener('hashchange',reveal);
    for (const a of all('.m-aside a, .m-page-nav a')) a.addEventListener('click', () => {
      const section = document.getElementById(decodeURIComponent(a.hash.slice(1)))?.closest('[data-os]');
      if (section) select(section.dataset.os);
    });
  }

  for (const block of all('.m-prose pre:not(.m-license)')) {
    const head = document.createElement('div');
    const copy = document.createElement('button');
    head.className = 'm-code-head';
    head.textContent = block.dataset.lang || 'Mermaid';
    copy.className = 'm-copy';
    copy.setAttribute('aria-label','复制代码');
    copy.append(svg('copy'));
    head.append(copy);
    block.prepend(head);
  }
  for (const copy of all('.m-copy')) copy.addEventListener('click', async () => {
    const code = copy.closest('pre,.m-verify').querySelector('code');
    let done = false;
    try {
      await navigator.clipboard.writeText(code.textContent);
      done = true;
    } catch {
      const range = document.createRange();
      range.selectNodeContents(code);
      const selection = getSelection();
      selection.removeAllRanges();
      selection.addRange(range);
      try { done = document.execCommand('copy'); } catch {}
      if (done) selection.removeAllRanges();
    }
    copy.textContent = done ? '已复制' : '已选中';
    copy.setAttribute('aria-live','polite');
    setTimeout(() => copy.replaceChildren(svg('copy')),1600);
  });

  const links = all('.m-aside a');
  if (links.length) {
    const headings = links.map(a => document.getElementById(decodeURIComponent(a.hash.slice(1))));
    function highlight() {
      const i = headings.findLastIndex(h => h?.getClientRects().length && h.getBoundingClientRect().top < 130);
      const active = links[Math.max(i, 0)];
      if (active.hasAttribute('aria-current')) return;
      for (const a of links) a.removeAttribute('aria-current');
      active.setAttribute('aria-current', 'location');
      if (active.offsetParent) {
        const nav = active.parentElement;
        if (active.offsetTop < nav.scrollTop || active.offsetTop + active.offsetHeight > nav.scrollTop + nav.clientHeight) {
          nav.scrollTop = active.offsetTop - nav.clientHeight / 2;
        }
      }
    }
    window.addEventListener('scroll',highlight,{passive:true});
    highlight();
  }
  const current = query('.m-sub [aria-current]');
  if (current) {
    const side = current.closest('.m-side');
    if (current.offsetTop + 40 > side.clientHeight) side.scrollTop = current.offsetTop - side.clientHeight / 2;
  }
  root.classList.add('interactive');
})();
