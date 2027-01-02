(() => {
  const page = document.querySelector('#maia-handbook article[data-page="reports"]');
  const ui = page?.querySelector('.r-interactive');
  if (!ui || !window.ResizeObserver) return;

  const one = (selector, scope = ui) => scope.querySelector(selector);
  const all = (selector, scope = ui) => Array.from(scope.querySelectorAll(selector));
  const element = (tag, text = '') => {
    const node = document.createElement(tag);
    node.textContent = text;
    return node;
  };

  // Reuse the actual table and the same formatted strings as the offline
  // view. Only one set of samples is ever attached to the active chart.
  const scenes = new Map();
  for (const scene of all('.r-scene', page)) {
    const metrics = all('.r-data', scene).map(group => {
      const table = one('table', group);
      const cells = all('tbody [data-value]', table);
      return {
        name: one('summary', group).textContent,
        label: table.tHead.rows[0].cells[1].textContent,
        unit: group.dataset.unit,
        method: one('.r-method', group).textContent,
        values: cells.map(cell => Number(cell.dataset.value)),
        text: cells.map(cell => cell.textContent),
        median: table.tFoot.rows[0].cells[1].textContent,
        table,
      };
    });
    scenes.set(scene.dataset.scene, {
      title: one('summary', scene).textContent,
      meta: one('.r-meta', scene).textContent,
      comparison: one('.r-comparison', scene),
      summary: one('.r-summary', scene).textContent,
      source: one('.r-origin div', scene),
      metrics,
    });
  }
  const chart = one('.r-chart');
  const targets = one('.r-targets');
  const round = i => `第 ${i + 1} 轮`;
  let scene;
  let metric;
  let selected;

  function svg(tag, attrs, text) {
    const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
    if (text !== undefined) node.textContent = text;
    chart.append(node);
  }

  function draw() {
    const width = chart.clientWidth;
    const height = chart.clientHeight;
    if (!width || !height) return;
    const { values, text } = metric;
    const n = values.length;
    const raw = Math.max(...values) / 4;
    const base = 10 ** Math.floor(Math.log10(raw));
    const step = [1, 1.25, 1.5, 2, 2.5, 3, 4, 5, 6, 7, 8, 9, 10].find(x => x >= raw / base) * base;
    const ticks = [0, step, 2 * step, 3 * step, 4 * step];
    const tick = n => n >= 10000 ? +(n / 10000).toFixed(2) + '万' : String(+n.toFixed(4));
    const left = Math.max(28, ...ticks.map(v => tick(v).length * (width < 430 ? 7 : 8) + 13));
    const right = width - 3;
    const bottom = height - 29;
    const span = (right - left) / n;
    const bar = Math.min(51, span * 0.62);
    const center = i => left + (i + 0.5) * span;
    const y = v => bottom - (bottom - 26) * v / ticks[4];
    const label = (x, y, value, active = false, align = 'middle') => svg('text', {
      x, y, fill: active ? 'var(--rich)' : 'var(--soft)',
      'text-anchor': align, 'font-weight': active ? 650 : 400,
    }, value);

    chart.replaceChildren();
    chart.setAttribute('aria-label', `${scene.title} · ${metric.name}，${n} 轮中位数 ${metric.median} ${metric.unit}`);

    // Leave room for the selected value above all bars it spans on mobile.
    const value = text[selected];
    const half = value.length * 3.9 + 4;
    const tx = Math.max(left + half, Math.min(center(selected), width - half));
    const ty = Math.min(...values.map((v, i) =>
      Math.abs(center(i) - tx) < half + bar / 2 ? y(v) : bottom)) - 10;
    for (const v of ticks) {
      const line = (x1, x2) => svg('line', {
        x1, x2, y1: y(v), y2: y(v), stroke: 'var(--grid)', 'stroke-dasharray': v ? '3 4' : 'none',
      });
      if (Math.abs(y(v) - ty + 4) < 9) {
        line(left, tx - half);
        line(tx + half, right);
      } else {
        line(left, right);
      }
      label(left - 8, y(v) + 4, tick(v), false, 'end');
    }

    // Reuse buttons across redraws so arrow-key navigation preserves focus.
    if (targets.childElementCount !== n) targets.replaceChildren();
    values.forEach((v, i) => {
      const active = i === selected;
      const cx = center(i);
      const top = y(v);
      const r = Math.min(bar * 0.18, 5);
      const d = `M${cx - bar / 2} ${bottom} V${top + r} q0 ${-r} ${r} ${-r} h${bar - 2*r} q${r} 0 ${r} ${r} V${bottom} Z`;
      svg('path', { d, fill: 'var(--r0)', opacity: active ? 1 : 0.45, 'data-round': i + 1 });
      label(cx, bottom + 20, i + 1, active);
      if (active) {
        if (ty < top - 14) svg('line', {
          x1: cx, x2: cx, y1: ty + 5, y2: top - 4, stroke: 'var(--r0)', 'stroke-dasharray': '2 3',
        });
        label(tx, ty, value, true);
      }
      let button = targets.children[i];
      if (!button) {
        button = element('button');
        button.type = 'button';
        button.dataset.pick = i;
        targets.append(button);
      }
      button.setAttribute('aria-label', `${round(i)}，${metric.name} ${text[i]} ${metric.unit}`);
      button.setAttribute('aria-pressed', active);
      button.style.left = (left + i * span) + 'px';
      button.style.width = span + 'px';
    });
  }

  function pick(i, announce = true) {
    if (!Number.isInteger(i) || i < 0 || i >= metric.values.length) return;
    selected = i;
    one('.r-switch b').textContent = round(i);
    for (const button of all('[data-move]')) {
      button.disabled = !(i + Number(button.dataset.move) in metric.values);
    }
    const current = one('.r-current');
    current.replaceChildren();
    const medianLabel = metric.values.length + ' 轮中位数';
    for (const [name, value] of [[metric.name, metric.text[i]], [medianLabel, metric.median]]) {
      const section = element('section');
      const heading = element('div', name);
      heading.className = 'r-name';
      const amount = element('strong', value);
      amount.append(element('small', metric.unit));
      section.append(heading, amount);
      current.append(section);
    }
    all('tbody tr', metric.table).forEach((row, j) => row.classList.toggle('current', i === j));
    if (announce) {
      one('.r-announce').textContent = `${scene.title}，${round(i)}，${metric.name} ${metric.text[i]} ${metric.unit}`;
    }
    draw();
  }

  function showMetric(index, focus) {
    metric = scene.metrics[index];
    const choices = one('.r-choices');
    scene.metrics.forEach(({ name }, i) => {
      let button = choices.children[i];
      if (!button) {
        button = element('button');
        button.type = 'button';
        button.dataset.metric = i;
        choices.append(button);
      }
      button.textContent = name;
      button.setAttribute('aria-pressed', i === index);
    });
    one('.r-key strong')?.remove();
    one('.r-key').prepend(element('strong', metric.label));
    one('.r-method').textContent = metric.method;
    one('.r-data div').replaceChildren(metric.table);
    pick(focus ?? metric.values.length - 1);
  }

  function showScene(key) {
    scene = scenes.get(key);
    for (const tab of all('[data-test]')) tab.setAttribute('aria-pressed', tab.dataset.test === key);
    one('.r-head h2').textContent = scene.title;
    one('.r-meta').textContent = scene.meta;
    one('.r-comparison')?.remove();
    if (scene.comparison) one('.r-head').after(scene.comparison);
    one('.r-x').textContent = key === 'udp' ? '重载轮次' : '测试轮次';
    one('.r-key').replaceChildren(element('span', key === 'udp' ? '连续重载 12 次' : '7 轮 × 2 秒'));
    one('.r-figure figcaption span').textContent = scene.summary;
    one('.r-origin div').replaceWith(scene.source);
    showMetric(0);
  }

  targets.addEventListener('pointerover', event => {
    const i = Number(event.target.dataset.pick);
    if (event.pointerType === 'mouse' && i !== selected) pick(i, false);
  });
  targets.addEventListener('keydown', event => {
    if (!['ArrowLeft', 'ArrowRight'].includes(event.key)) return;
    event.preventDefault();
    const i = Number(event.target.dataset.pick) + (event.key === 'ArrowLeft' ? -1 : 1);
    if (targets.children[i]) {
      pick(i);
      targets.children[i].focus();
    }
  });
  ui.addEventListener('click', event => {
    const button = event.target.closest('button');
    if (!button) return;
    const { test, metric, pick: point, move } = button.dataset;
    if (test !== undefined) showScene(test);
    if (metric !== undefined) showMetric(Number(metric), selected);
    if (point !== undefined) pick(Number(point));
    if (move !== undefined) pick(selected + Number(move));
  });

  ui.hidden = false;
  showScene('http');
  one('.r-tables', page).remove();
  new ResizeObserver(draw).observe(one('.r-view'));
})();
