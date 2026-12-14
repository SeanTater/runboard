/* Runboard dashboard — vanilla JS, no build step. */
'use strict';

const state = {
  runs: [],
  statusFilter: 'all',
  search: '',
  selected: null,          // { project, slug }
  detail: null,            // { run, panels, events }
  history: {},             // runKey -> [{ts, done}] for rate/ETA
  prevStatus: {},          // runKey -> status (for notifications)
  panelJson: {},           // panelId -> last JSON string pushed to widget iframes
};

// ---------- tiny DOM helper ----------
function h(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === 'class') el.className = v;
    else if (k === 'html') el.innerHTML = v;
    else if (k.startsWith('on')) el.addEventListener(k.slice(2), v);
    else if (v !== null && v !== undefined) el.setAttribute(k, v);
  }
  for (const c of children.flat()) {
    if (c === null || c === undefined) continue;
    el.append(c.nodeType ? c : document.createTextNode(String(c)));
  }
  return el;
}

function toast(msg) {
  const t = document.getElementById('toast');
  t.textContent = msg;
  t.classList.remove('hidden');
  clearTimeout(t._timer);
  t._timer = setTimeout(() => t.classList.add('hidden'), 4000);
}

// ---------- formatting ----------
function fmtDuration(ms) {
  const s = Math.max(0, Math.floor(ms / 1000));
  if (s < 60) return s + 's';
  const m = Math.floor(s / 60);
  if (m < 60) return m + 'm' + (s % 60 ? ' ' + (s % 60) + 's' : '');
  const hrs = Math.floor(m / 60);
  if (hrs < 48) return hrs + 'h' + (m % 60 ? ' ' + (m % 60) + 'm' : '');
  return Math.floor(hrs / 24) + 'd ' + (hrs % 24) + 'h';
}

function fmtTs(ts) {
  return new Date(ts).toLocaleTimeString([], { hour12: false });
}

function runKey(r) { return r.project + '/' + r.slug; }

function progressPct(r) {
  if (!r.total || r.total <= 0) return null;
  return Math.min(100, (r.done / r.total) * 100);
}

function trackHistory(r) {
  const key = runKey(r);
  let hist = state.history[key];
  if (!hist) hist = state.history[key] = [];
  const last = hist[hist.length - 1];
  if (!last || last.done !== r.done) {
    if (last && r.done < last.done) hist.length = 0; // run was reset/restarted
    hist.push({ ts: Date.now(), done: r.done });
    if (hist.length > 240) hist.shift();
  }
}

function rateAndEta(r) {
  const hist = state.history[runKey(r)];
  if (!r.total || !hist || hist.length < 2) return null;
  const a = hist[0], b = hist[hist.length - 1];
  const dt = (b.ts - a.ts) / 1000;
  if (dt < 10) return null;
  const rate = (b.done - a.done) / dt;
  if (rate <= 0) return null;
  return { rate, eta: (r.total - r.done) / rate };
}

// ---------- data ----------
async function fetchJson(url) {
  const resp = await fetch(url);
  if (!resp.ok) throw new Error(url + ' -> ' + resp.status);
  return resp.json();
}

let refreshTimer = null;
function scheduleRefresh() {
  if (refreshTimer) return;
  refreshTimer = setTimeout(() => { refreshTimer = null; refresh(); }, 400);
}

async function refresh() {
  try {
    const params = new URLSearchParams();
    if (state.statusFilter !== 'all') params.set('status', state.statusFilter);
    if (state.search) params.set('q', state.search);
    const qs = params.toString();
    const { runs } = await fetchJson('/api/runs' + (qs ? '?' + qs : ''));
    state.runs = runs;
    runs.forEach(trackHistory);
    checkStatusChanges();
    renderBoard();
    if (!runs.length && state.statusFilter === 'all' && !state.search && !state.selected) {
      location.replace('/help');
      return;
    }
    if (state.selected) await refreshDetail();
    document.getElementById('conn').classList.add('ok');
  } catch (e) {
    document.getElementById('conn').classList.remove('ok');
  }
}

function detailSig(d) {
  // cheap identity for "did anything the detail view shows actually change?"
  // — prevents rebuilding custom-widget iframes (and their mount side effects)
  // on every SSE tick
  return JSON.stringify([
    d.run.updated_at, d.run.status, d.run.done, d.run.message,
    d.panels.map(p => [p.id, p.updated_at, p.kind]),
    d.events.length, d.events.length ? d.events[d.events.length - 1].id : 0,
  ]);
}

async function refreshDetail() {
  if (!state.selected) return;
  const { project, slug } = state.selected;
  try {
    const detail = await fetchJson(`/api/runs/${encodeURIComponent(project)}/${encodeURIComponent(slug)}`);
    const sig = detailSig(detail);
    if (sig === state.detailSig) return; // nothing visible changed
    state.detail = detail;
    state.detailSig = sig;
    renderDetail();
  } catch (e) {
    if (String(e).includes('404')) { state.selected = null; showBoard(); }
  }
}

// ---------- notifications ----------
function checkStatusChanges() {
  for (const r of state.runs) {
    const key = runKey(r);
    const prev = state.prevStatus[key];
    if (prev && prev !== r.status &&
        ['failed', 'stalled', 'done'].includes(r.status)) {
      const title = `Runboard: ${r.name} is ${r.status}`;
      const body = `${r.project}/${r.slug} — ${r.message || ''}`;
      if (Notification.permission === 'granted') {
        try { new Notification(title, { body }); } catch (_) { /* mobile quirks */ }
      }
      toast(title);
    }
    state.prevStatus[key] = r.status;
  }
}

// ---------- board rendering ----------
function renderBoard() {
  const board = document.getElementById('board');
  board.innerHTML = '';
  if (!state.runs.length) {
    if (state.statusFilter === 'all' && !state.search && !state.selected) {
      location.replace('/help'); // empty board doubles as the landing page
      return;
    }
    board.append(h('div', { class: 'empty' },
      'No matching runs. New to Runboard? See ',
      h('a', { href: '/help' }, 'how to use it'),
      ' or the agent contract at ',
      h('a', { href: '/skill.md', target: '_blank' }, '/skill.md')));
    return;
  }
  const order = { stalled: 0, running: 1, failed: 2, done: 3 };
  const sorted = [...state.runs].sort((a, b) =>
    (order[a.status] - order[b.status]) || (b.updated_at - a.updated_at));
  for (const r of sorted) board.append(renderCard(r));
}

function renderCard(r) {
  const pct = progressPct(r);
  const age = Date.now() - (r.finished_at || r.updated_at || r.started_at);
  const etaInfo = rateAndEta(r);
  const card = h('div', { class: 'card ' + r.status, onclick: () => selectRun(r) },
    h('div', { class: 'top' },
      h('div', {},
        h('div', { class: 'name' }, r.name),
        h('div', { class: 'key' }, r.project + '/' + r.slug)),
      h('span', { class: 'badge ' + r.status }, r.status)),
    pct !== null
      ? h('div', { class: 'bar' }, h('div', { style: `width:${pct.toFixed(1)}%` }))
      : h('div', { class: 'bar' }, h('div', { style: 'width:100%;opacity:.15' })),
    h('div', { class: 'meta' },
      h('span', {}, pct !== null ? `${r.done.toLocaleString()} / ${r.total.toLocaleString()} (${pct.toFixed(0)}%)` : `${r.done.toLocaleString()} done`),
      h('span', {}, etaInfo ? `~${fmtDuration(etaInfo.eta * 1000)} left · ${etaInfo.rate.toFixed(1)}/s` : fmtDuration(age))),
    r.message ? h('div', { class: 'msg', title: r.message }, r.message) : null,
    r.tags && r.tags.length
      ? h('div', { class: 'tags' }, r.tags.map(t => h('span', { class: 'tag' }, t)))
      : null
  );
  return card;
}

function selectRun(r) {
  state.selected = { project: r.project, slug: r.slug };
  state.detailSig = null; // force a fresh render of the detail view
  document.getElementById('board').classList.add('hidden');
  document.getElementById('detail').classList.remove('hidden');
  refreshDetail();
}

function showBoard() {
  state.selected = null;
  state.detail = null;
  state.detailSig = null;
  document.getElementById('detail').classList.add('hidden');
  document.getElementById('board').classList.remove('hidden');
  refresh();
}

// ---------- detail rendering ----------
function renderDetail() {
  const d = state.detail;
  if (!d) return;
  const r = d.run;
  const pct = progressPct(r);
  const head = document.getElementById('detailHead');
  head.innerHTML = '';
  head.append(
    h('div', { class: 'detail-head' },
      h('div', { class: 'top', style: 'display:flex;justify-content:space-between;align-items:baseline' },
        h('h2', {}, r.name),
        h('span', { class: 'badge ' + r.status }, r.status)),
      h('div', { class: 'key' }, r.project + '/' + r.slug),
      pct !== null
        ? h('div', { class: 'bar' }, h('div', { style: `width:${pct.toFixed(1)}%` }))
        : null,
      h('div', { class: 'meta' },
        h('span', {}, pct !== null ? `${r.done.toLocaleString()} / ${r.total?.toLocaleString()} (${pct.toFixed(0)}%)` : `${r.done.toLocaleString()} done`),
        h('span', {}, `started ${new Date(r.started_at).toLocaleString()} · updated ${fmtDuration(Date.now() - r.updated_at)} ago`)),
      r.message ? h('div', { class: 'msg' }, r.message) : null,
      Object.keys(r.metadata || {}).length
        ? h('details', { class: 'metadata' },
            h('summary', {}, 'metadata'),
            h('pre', {}, JSON.stringify(r.metadata, null, 2)))
        : null)
  );

  const panels = document.getElementById('panels');
  panels.innerHTML = '';
  for (const p of d.panels) panels.append(renderPanel(p, d));
  if (!d.panels.length) panels.append(h('div', { class: 'empty' }, 'No panels — agents add them via POST /api/runs/.../panels'));

  const ev = document.getElementById('events');
  ev.innerHTML = '';
  for (const e of d.events.slice(-300)) {
    ev.append(
      h('div', { class: e.kind === 'error' ? 'error' : '' },
        h('span', { class: 'ts' }, fmtTs(e.ts)),
        h('span', {},
          e.kind === 'artifact'
            ? h('span', { class: 'artifact' },
                (() => {
                  const link = h('a', { href: e.data && e.data.path ? '/artifacts/' + e.data.path : '#', target: '_blank' },
                    `📎 ${e.message || (e.data && e.data.path) || 'artifact'}`);
                  return link;
                })())
            : `[${e.kind}] ${e.message || ''}${e.value !== null && e.value !== undefined ? ' ' + e.value : ''}`))
    );
    ev.scrollTop = ev.scrollHeight;
  }
}

// ---------- panels ----------
function renderPanel(p, d) {
  const box = h('div', { class: 'panel' }, h('h4', {}, p.title || p.id));
  const body = h('div', { class: 'panel-body' });
  box.append(body);
  try {
    renderPanelBody(p, d, body);
  } catch (e) {
    body.append(h('div', { style: 'color:var(--red)' }, 'panel error: ' + e.message));
  }
  return box;
}

function renderPanelBody(p, d, body) {
  const data = p.data || {};
  switch (p.kind) {
    case 'markdown': return renderMarkdown(data.markdown || '', body);
    case 'table': return renderTable(data, body);
    case 'log': return renderLogPanel(d, data.limit || 200, body);
    case 'image': return renderImage(data, body);
    case 'sparkline': return renderSparkline(data, body);
    case 'histogram': return renderHistogram(data, body);
    case 'violin': return renderViolin(data, body);
    case 'kde1d': return renderKde1d(data, body);
    case 'heatmap': return renderHeatmap(data, body);
    case 'custom': return renderCustom(p, body);
    default: body.append(h('div', {}, `unknown panel kind: ${p.kind}`));
  }
}

function renderMarkdown(md, body) {
  const div = h('div', { class: 'md' });
  body.append(div);
  if (window.marked) {
    div.innerHTML = window.marked.parse(md);
    if (window.mermaid) {
      const blocks = div.querySelectorAll('code.language-mermaid');
      blocks.forEach((code, i) => {
        const pre = h('pre', { class: 'mermaid' });
        pre.textContent = code.textContent;
        code.closest('pre')?.replaceWith(pre);
      });
      try { window.mermaid.initialize({ startOnLoad: false, theme: 'dark' }); window.mermaid.run({ nodes: div.querySelectorAll('.mermaid') }); }
      catch (_) { /* diagram syntax error: leave as pre */ }
    }
  } else {
    const pre = h('pre', {}, md);
    div.append(pre);
  }
}

function renderTable(data, body) {
  const cols = data.columns || [];
  const rows = (data.rows || []).slice(0, 500);
  const table = h('table');
  const thead = h('thead', {}, h('tr', {}, cols.map(c => h('th', {}, String(c)))));
  const tbody = h('tbody', {}, rows.map(row =>
    h('tr', {}, cols.map((_, i) => h('td', {}, String(row[i] ?? ''))))));
  table.append(thead, tbody);
  body.append(h('div', { style: 'overflow-x:auto' }, table));
  if ((data.rows || []).length > 500) body.append(h('div', { class: 'caption' }, `showing 500 of ${data.rows.length} rows`));
}

function renderLogPanel(d, limit, body) {
  const log = h('div', { class: 'log' });
  const evs = (d.events || []).filter(e => e.kind === 'log' || e.kind === 'error').slice(-limit);
  for (const e of evs) {
    log.append(h('div', { class: e.kind }, `${fmtTs(e.ts)}  ${e.message || ''}`));
  }
  if (!evs.length) log.append(h('div', { style: 'color:var(--muted)' }, 'no log events yet'));
  body.append(log);
  log.scrollTop = log.scrollHeight;
}

function renderImage(data, body) {
  let src = data.url || null;
  if (!src && data.path) src = '/artifacts/' + String(data.path).split('/').map(encodeURIComponent).join('/');
  if (!src) { body.append(h('div', {}, 'image panel needs data.path or data.url')); return; }
  body.append(h('img', { src, alt: data.caption || '' }));
  if (data.caption) body.append(h('div', { class: 'caption' }, data.caption));
}

function svgEl(tag, attrs) {
  const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
  return el;
}

function makeSvg(w, hgt) {
  return svgEl('svg', { viewBox: `0 0 ${w} ${hgt}`, preserveAspectRatio: 'none' });
}

function renderSparkline(data, body) {
  const values = (data.values || []).slice(-2000);
  if (values.length < 2) { body.append(h('div', { style: 'color:var(--muted)' }, 'sparkline needs data.values[]')); return; }
  const W = 400, H = 60;
  const min = Math.min(...values), max = Math.max(...values);
  const span = max - min || 1;
  const svg = makeSvg(W, H);
  const pts = values.map((v, i) =>
    `${(i / (values.length - 1)) * W},${H - 4 - ((v - min) / span) * (H - 8)}`).join(' ');
  svg.append(svgEl('polyline', { points: pts, fill: 'none', stroke: 'var(--accent)', 'stroke-width': 1.5 }));
  body.append(svg);
}

function computeHistogram(values, bins) {
  const min = Math.min(...values), max = Math.max(...values);
  if (!bins) bins = Math.max(5, Math.min(40, Math.ceil(Math.log2(values.length) + 1)));
  const span = max - min || 1;
  const counts = new Array(bins).fill(0);
  for (const v of values) {
    let b = Math.floor(((v - min) / span) * bins);
    if (b >= bins) b = bins - 1;
    counts[b]++;
  }
  return { counts, min, max, bins };
}

function renderHistogram(data, body) {
  const values = (data.values || []).slice(-50000);
  if (!values.length) { body.append(h('div', { style: 'color:var(--muted)' }, 'histogram needs data.values[]')); return; }
  const { counts, min, max, bins } = computeHistogram(values, data.bins);
  const W = 400, H = 120;
  const maxC = Math.max(...counts) || 1;
  const svg = makeSvg(W, H);
  const bw = W / bins;
  counts.forEach((c, i) => {
    const bh = (c / maxC) * (H - 16);
    svg.append(svgEl('rect', { x: i * bw + 0.5, y: H - 12 - bh, width: Math.max(1, bw - 1), height: bh, fill: 'var(--accent)', opacity: 0.8 }));
  });
  const t1 = svgEl('text', { x: 2, y: H - 2, fill: 'var(--muted)', 'font-size': 9 });
  t1.textContent = min.toFixed(2);
  svg.append(t1);
  const t2 = svgEl('text', { x: W - 2, y: H - 2, fill: 'var(--muted)', 'font-size': 9, 'text-anchor': 'end' });
  t2.textContent = max.toFixed(2);
  svg.append(t2);
  body.append(svg);
  body.append(h('div', { class: 'caption' }, `${values.length.toLocaleString()} samples · ${bins} bins`));
}

function kde(values, points = 128) {
  const n = values.length;
  if (!n) return { xs: [], ys: [] };
  const sample = values.length > 5000 ? values.filter((_, i) => i % Math.ceil(values.length / 5000) === 0) : values;
  const m = sample.length;
  const mean = sample.reduce((a, b) => a + b, 0) / m;
  const sd = Math.sqrt(sample.reduce((a, b) => a + (b - mean) ** 2, 0) / Math.max(1, m - 1)) || 1;
  const bwk = 1.06 * sd * Math.pow(m, -0.2) || 1;
  const min = Math.min(...sample), max = Math.max(...sample);
  const pad = (max - min) * 0.1 || 1;
  const xs = [], ys = [];
  const norm = 1 / (m * bwk * Math.sqrt(2 * Math.PI));
  for (let i = 0; i < points; i++) {
    const x = min - pad + (2 * pad) * i / (points - 1);
    let s = 0;
    for (const v of sample) { const u = (x - v) / bwk; s += Math.exp(-0.5 * u * u); }
    xs.push(x); ys.push(s * norm);
  }
  return { xs, ys };
}

function renderKde1d(data, body) {
  const values = data.values || [];
  if (!values.length) { body.append(h('div', { style: 'color:var(--muted)' }, 'kde1d needs data.values[]')); return; }
  const { xs, ys } = kde(values);
  const W = 400, H = 100;
  const maxY = Math.max(...ys) || 1;
  const x = i => (i / (xs.length - 1)) * W;
  const y = v => H - 4 - (v / maxY) * (H - 12);
  const svg = makeSvg(W, H);
  let path = `M 0,${H}`;
  xs.forEach((_, i) => { path += ` L ${x(i).toFixed(1)},${y(ys[i]).toFixed(1)}`; });
  path += ` L ${W},${H} Z`;
  svg.append(svgEl('path', { d: path, fill: 'var(--accent)', opacity: 0.35 }));
  let line = '';
  xs.forEach((_, i) => { line += `${i ? ' L' : 'M'} ${x(i).toFixed(1)},${y(ys[i]).toFixed(1)}`; });
  svg.append(svgEl('path', { d: line, fill: 'none', stroke: 'var(--accent)', 'stroke-width': 1.5 }));
  body.append(svg);
  body.append(h('div', { class: 'caption' }, `${values.length.toLocaleString()} samples · Silverman bandwidth`));
}

function renderViolin(data, body) {
  const values = data.values || [];
  if (!values.length) { body.append(h('div', { style: 'color:var(--muted)' }, 'violin needs data.values[]')); return; }
  const { xs, ys } = kde(values);
  const W = 400, H = 110, cy = H / 2;
  const maxY = Math.max(...ys) || 1;
  const x = i => (i / (xs.length - 1)) * W;
  const half = v => (v / maxY) * (cy - 8);
  const svg = makeSvg(W, H);
  let up = '', down = '';
  xs.forEach((_, i) => { up += `${i ? ' L' : 'M'} ${x(i).toFixed(1)},${(cy - half(ys[i])).toFixed(1)}`; });
  for (let i = xs.length - 1; i >= 0; i--) down += ` L ${x(i).toFixed(1)},${(cy + half(ys[i])).toFixed(1)}`;
  svg.append(svgEl('path', { d: up + down + ' Z', fill: 'var(--purple)', opacity: 0.45, stroke: 'var(--purple)', 'stroke-width': 1 }));
  svg.append(svgEl('line', { x1: 0, y1: cy, x2: W, y2: cy, stroke: 'var(--muted)', 'stroke-width': 0.5, 'stroke-dasharray': '3,3' }));
  body.append(svg);
}

function renderHeatmap(data, body) {
  const grid = data.grid || [];
  if (!grid.length || !Array.isArray(grid[0])) { body.append(h('div', { style: 'color:var(--muted)' }, 'heatmap needs data.grid: [[number]]')); return; }
  const rows = grid.length, cols = grid[0].length;
  let min = Infinity, max = -Infinity;
  for (const row of grid) for (const v of row) { if (v < min) min = v; if (v > max) max = v; }
  const span = max - min || 1;
  const canvas = document.createElement('canvas');
  const cw = 24, ch = 24;
  canvas.width = cols * cw; canvas.height = rows * ch;
  canvas.style.width = '100%'; canvas.style.height = 'auto';
  const ctx = canvas.getContext('2d');
  const color = v => {
    const t = (v - min) / span; // 0..1 blue→yellow→red
    const r = Math.round(255 * Math.min(1, 2 * t));
    const g = Math.round(255 * Math.max(0, Math.min(1, 2 - 2 * Math.abs(2 * t - 1))));
    const b = Math.round(255 * Math.max(0, 1 - 2 * t));
    return `rgb(${r},${g},${b})`;
  };
  grid.forEach((row, ri) => row.forEach((v, ci) => {
    ctx.fillStyle = color(v);
    ctx.fillRect(ci * cw, ri * ch, cw - 1, ch - 1);
  }));
  body.append(canvas);
  const label = [];
  if (data.x_labels) label.push('x: ' + data.x_labels.join(', '));
  if (data.y_labels) label.push('y: ' + data.y_labels.join(', '));
  if (label.length) body.append(h('div', { class: 'caption' }, label.join(' · ')));
  body.append(h('div', { class: 'caption' }, `range ${min.toFixed(3)} … ${max.toFixed(3)}`));
}

// ---------- custom widget iframes + bridge ----------
function renderCustom(p, body) {
  const { project, slug } = state.selected;
  const src = `/w/${encodeURIComponent(project)}/${encodeURIComponent(slug)}/${encodeURIComponent(p.id)}`;
  const iframe = h('iframe', {
    src,
    sandbox: 'allow-scripts',
    'data-panel': p.id,
    'data-project': project,
    'data-slug': slug,
    loading: 'lazy',
  });
  body.append(iframe);
  pushToWidget(p, iframe);
}

function pushToWidget(p, iframe) {
  const key = `${state.selected.project}/${state.selected.slug}/${p.id}`;
  const json = JSON.stringify(p.data || {});
  if (state.panelJson[key] === json) return;
  const first = !(key in state.panelJson);
  state.panelJson[key] = json;
  const post = () => iframe.contentWindow &&
    iframe.contentWindow.postMessage({ source: 'runboard', type: first ? 'init' : 'update', panel: p }, '*');
  if (first) iframe.addEventListener('load', post, { once: true });
  else post();
}

window.addEventListener('message', (e) => {
  const d = e.data;
  if (!d || d.source !== 'runboard-widget') return;
  const iframe = [...document.querySelectorAll('iframe[data-panel]')]
    .find(f => f.contentWindow === e.source);
  if (!iframe) return;
  const { panel, project, slug } = iframe.dataset;
  if (d.type === 'ready') {
    const p = (state.detail?.panels || []).find(p => p.id === panel);
    if (p) iframe.contentWindow.postMessage({ source: 'runboard', type: 'init', panel: p }, '*');
  } else if (d.type === 'host-call') {
    handleHostCall(iframe, d);
  }
});

async function handleHostCall(iframe, d) {
  const reply = (ok, value, error) => iframe.contentWindow.postMessage(
    { source: 'runboard', type: 'host-result', callId: d.callId, ok, value: value ?? null, error: error ?? null }, '*');
  const { method, args = {} } = d;
  try {
    if (method === 'log') {
      console.log(`[widget ${iframe.dataset.panel}]`, args.message);
      // best-effort: record in the run's event log
      const { project, slug } = iframe.dataset;
      fetch(`/api/runs/${encodeURIComponent(project)}/${encodeURIComponent(slug)}/events`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ events: [{ kind: 'log', message: `[widget] ${args.message}` }] }),
      }).catch(() => {});
      reply(true);
    } else if (method === 'copyText') {
      await navigator.clipboard.writeText(args.text || '');
      reply(true);
    } else if (method === 'openUrl') {
      const u = new URL(args.url || '', window.location.origin);
      if (!['http:', 'https:'].includes(u.protocol)) throw new Error('only http/https URLs');
      window.open(u.toString(), '_blank', 'noopener');
      reply(true);
    } else {
      throw new Error(`unknown host method: ${method}`);
    }
  } catch (err) {
    reply(false, null, err.message);
  }
}

// ---------- wiring ----------
document.getElementById('statusFilters').addEventListener('click', (e) => {
  const btn = e.target.closest('button[data-status]');
  if (!btn) return;
  state.statusFilter = btn.dataset.status;
  document.querySelectorAll('#statusFilters button').forEach(b => b.classList.toggle('active', b === btn));
  refresh();
});

let searchTimer = null;
document.getElementById('search').addEventListener('input', (e) => {
  clearTimeout(searchTimer);
  searchTimer = setTimeout(() => { state.search = e.target.value.trim(); refresh(); }, 200);
});

document.getElementById('backBtn').addEventListener('click', showBoard);

document.getElementById('notifyBtn').addEventListener('click', async () => {
  if (!('Notification' in window)) { toast('this browser has no Notification API'); return; }
  const perm = await Notification.requestPermission();
  const btn = document.getElementById('notifyBtn');
  btn.classList.toggle('on', perm === 'granted');
  btn.textContent = perm === 'granted' ? '🔔 alerts on' : '🔔 alerts';
  if (perm !== 'granted') toast('notifications not enabled');
});

// SSE: any server change triggers a debounced refresh
function connectStream() {
  const es = new EventSource('/api/stream');
  es.onmessage = scheduleRefresh;
  es.onopen = () => document.getElementById('conn').classList.add('ok');
  es.onerror = () => {
    document.getElementById('conn').classList.remove('ok');
    es.close();
    setTimeout(connectStream, 3000); // EventSource doesn't auto-reconnect custom SSE cleanly across all browsers
  };
}

if ('Notification' in window && Notification.permission === 'granted') {
  const btn = document.getElementById('notifyBtn');
  btn.classList.add('on');
  btn.textContent = '🔔 alerts on';
}

connectStream();
refresh();
setInterval(refresh, 30000); // slow polling as a backstop for missed SSE events