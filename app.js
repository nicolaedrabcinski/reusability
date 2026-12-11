'use strict';
/* Omics Data Reuse Explorer: static front end. Data files are built by scripts/export_site_data.py. */

const CLASSES = ['MGED', 'RSGED', 'RSRA', 'WGSRA'];
const CLASS_INFO = {
  MGED: 'GEO, microarray gene expression',
  RSGED: 'GEO, RNA-seq gene expression',
  RSRA: 'SRA, RNA-seq raw reads',
  WGSRA: 'SRA, other raw reads (WGS, amplicon, etc.)',
};
const LAST_FULL_YEAR = 2025;
const REASONS = {
  'card cites this paper': 'Repository record cites this paper',
  'card cites another paper; no shared people/institution': 'Record cites another paper; no shared authors or institution',
  'card cites another paper; same lab or unknown, < 12 mo (companion?)': 'Record cites another paper from the same lab within 12 months (companion paper)',
  'card cites another paper; submitter unknown, released >= 12 mo before': 'Record cites another paper; released at least 12 months earlier',
  'card cites earlier paper of same lab (>= 12 mo before)': 'Record cites an earlier paper of the same lab (lab reusing its own data)',
  'no card': 'No repository record found',
  'no citation on card; dataset public after the paper': 'Dataset released after the paper',
  'no citation on card; inconclusive (close dates, company submitter or no submitter)': 'Record inconclusive',
  'no citation on card; other institution, >= 36 mo before': 'Submitted by another institution at least 3 years earlier',
  'no citation on card; other people, released >= 3 mo before': 'Submitted by other people at least 3 months earlier',
  'no citation on card; same lab but > 36 mo before': 'Same lab, but released more than 3 years earlier',
  'no citation on card; same people/institution, gap <= 36 mo': 'Submitted by the same authors or institution within 3 years',
};
const PAGE = 50;

const $ = (s, el = document) => el.querySelector(s);
const view = $('#view');
const tip = $('#tip');
const cache = new Map();
const fmt = n => n == null ? '—' : Number(n).toLocaleString('en-US');
const fmt2 = n => n == null ? '—' : Number(n).toLocaleString('en-US', { maximumFractionDigits: 2 });
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const cssVar = n => getComputedStyle(document.documentElement).getPropertyValue(n).trim();

function getJSON(path) {
  if (!cache.has(path)) {
    cache.set(path, fetch(path).then(r => {
      if (!r.ok) throw new Error(`${path}: HTTP ${r.status}`);
      return r.json();
    }).catch(e => { cache.delete(path); throw e; }));
  }
  return cache.get(path);
}

function fnv1a(s) {
  let h = 0x811c9dc5;
  for (const b of new TextEncoder().encode(s)) {
    h ^= b;
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h >>> 0;
}
const shardOf = (acc, n) => (fnv1a(acc) % n).toString(16).padStart(2, '0');

async function lookup(acc) {
  const meta = await getJSON('data/meta.json');
  const shard = await getJSON(`data/shards/${shardOf(acc, meta.nshard)}.json`);
  return shard[acc] || null;
}

function repoLink(acc) {
  const u = encodeURIComponent(acc);
  if (/^GSE/.test(acc)) return ['GEO', `https://www.ncbi.nlm.nih.gov/geo/query/acc.cgi?acc=${u}`];
  if (/^SRP/.test(acc)) return ['SRA', `https://www.ncbi.nlm.nih.gov/sra/?term=${u}`];
  if (/^ERP/.test(acc)) return ['ENA', `https://www.ebi.ac.uk/ena/browser/view/${u}`];
  if (/^DRP/.test(acc)) return ['DDBJ', `https://ddbj.nig.ac.jp/resource/sra-study/${u}`];
  if (/^E-/.test(acc)) return ['ArrayExpress', `https://www.ebi.ac.uk/biostudies/arrayexpress/studies/${u}`];
  return ['NCBI', `https://www.ncbi.nlm.nih.gov/search/all/?term=${u}`];
}
const pmcLink = id => `https://pmc.ncbi.nlm.nih.gov/articles/${encodeURIComponent(id)}/`;

/* ---------- tooltip ---------- */
function showTip(html, ev) {
  tip.innerHTML = html;
  tip.hidden = false;
  const pad = 14, w = tip.offsetWidth, h = tip.offsetHeight;
  let x = ev.clientX + pad, y = ev.clientY + pad;
  if (x + w > innerWidth - 8) x = ev.clientX - w - pad;
  if (y + h > innerHeight - 8) y = ev.clientY - h - pad;
  tip.style.left = x + 'px';
  tip.style.top = y + 'px';
}
const hideTip = () => { tip.hidden = true; };

/* ---------- charts (plain SVG) ---------- */
function niceMax(v) {
  if (v <= 0) return 1;
  const p = 10 ** Math.floor(Math.log10(v));
  for (const m of [1, 1.2, 1.6, 2, 2.4, 3, 4, 5, 6, 8, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}
const NS = 'http://www.w3.org/2000/svg';
function el(tag, attrs = {}, parent) {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (parent) parent.appendChild(e);
  return e;
}

/* bars: [{label, value, tip}] single series */
function barChart(container, data, { height = 220, yLabel = '', color = '--series-1', xEvery = 1, yFmt = fmt } = {}) {
  const W = 640, H = height, m = { t: 10, r: 8, b: 26, l: 44 };
  const svg = el('svg', { viewBox: `0 0 ${W} ${H}`, role: 'img', 'aria-label': yLabel });
  const iw = W - m.l - m.r, ih = H - m.t - m.b;
  const max = niceMax(Math.max(...data.map(d => d.value)));
  const g = el('g', { transform: `translate(${m.l},${m.t})` }, svg);
  const grid = el('g', { class: 'grid axis' }, g);
  for (let i = 0; i <= 4; i++) {
    const y = ih - ih * i / 4;
    el('line', { x1: 0, x2: iw, y1: y, y2: y }, grid);
    el('text', { x: -8, y: y + 4, 'text-anchor': 'end' }, grid).textContent = yFmt(max * i / 4);
  }
  const bw = iw / data.length, gap = Math.min(2, bw * 0.2), fill = cssVar(color);
  const ax = el('g', { class: 'axis' }, g);
  data.forEach((d, i) => {
    const h = ih * d.value / max, x = i * bw + gap / 2, w = bw - gap;
    const r = Math.min(4, w / 2, h);
    if (h > 0) {
      el('path', {
        d: `M${x},${ih}V${ih - h + r}q0,-${r} ${r},-${r}H${x + w - r}q${r},0 ${r},${r}V${ih}Z`, fill,
      }, g);
    }
    const hit = el('rect', { x: i * bw, y: 0, width: bw, height: ih, fill: 'transparent' }, g);
    hit.addEventListener('mousemove', ev => showTip(d.tip || `${esc(d.label)}: <b>${fmt(d.value)}</b>`, ev));
    hit.addEventListener('mouseleave', hideTip);
    if (i % xEvery === 0 || i === data.length - 1) {
      el('text', { x: i * bw + bw / 2, y: ih + 16, 'text-anchor': 'middle' }, ax).textContent = d.label;
    }
  });
  container.replaceChildren(svg);
}

/* lines: x = years, series = [{name, values, color}] with crosshair tooltip and end labels */
function lineChart(container, years, series, { height = 260 } = {}) {
  const W = 640, H = height, m = { t: 10, r: 64, b: 26, l: 52 };
  const svg = el('svg', { viewBox: `0 0 ${W} ${H}`, role: 'img', 'aria-label': 'line chart' });
  const iw = W - m.l - m.r, ih = H - m.t - m.b;
  const max = niceMax(Math.max(...series.flatMap(s => s.values)));
  const X = i => iw * i / (years.length - 1), Y = v => ih - ih * v / max;
  const g = el('g', { transform: `translate(${m.l},${m.t})` }, svg);
  const grid = el('g', { class: 'grid axis' }, g);
  for (let i = 0; i <= 4; i++) {
    el('line', { x1: 0, x2: iw, y1: Y(max * i / 4), y2: Y(max * i / 4) }, grid);
    el('text', { x: -8, y: Y(max * i / 4) + 4, 'text-anchor': 'end' }, grid).textContent = fmt(max * i / 4);
  }
  const ax = el('g', { class: 'axis' }, g);
  years.forEach((y, i) => {
    if (y % 5 === 0 || i === years.length - 1) el('text', { x: X(i), y: ih + 16, 'text-anchor': 'middle' }, ax).textContent = y;
  });
  // end labels, nudged apart
  const ends = series.map(s => ({ s, y: Y(s.values[s.values.length - 1]) })).sort((a, b) => a.y - b.y);
  for (let i = 1; i < ends.length; i++) if (ends[i].y - ends[i - 1].y < 14) ends[i].y = ends[i - 1].y + 14;
  for (const s of series) {
    el('path', {
      d: s.values.map((v, i) => `${i ? 'L' : 'M'}${X(i)},${Y(v)}`).join(''),
      fill: 'none', stroke: cssVar(s.color), 'stroke-width': 2, 'stroke-linejoin': 'round',
    }, g);
  }
  for (const e of ends) el('text', { x: iw + 8, y: e.y + 4, class: 'lbl' }, g).textContent = e.s.name;
  const cross = el('line', { y1: 0, y2: ih, stroke: cssVar('--text-secondary'), 'stroke-width': 1, visibility: 'hidden' }, g);
  const dots = series.map(s => el('circle', { r: 4, fill: cssVar(s.color), stroke: cssVar('--surface-1'), 'stroke-width': 2, visibility: 'hidden' }, g));
  const hit = el('rect', { x: 0, y: 0, width: iw, height: ih, fill: 'transparent' }, g);
  hit.addEventListener('mousemove', ev => {
    const pt = svg.createSVGPoint(); pt.x = ev.clientX; pt.y = ev.clientY;
    const p = pt.matrixTransform(g.getScreenCTM().inverse());
    const i = Math.max(0, Math.min(years.length - 1, Math.round(p.x / iw * (years.length - 1))));
    cross.setAttribute('x1', X(i)); cross.setAttribute('x2', X(i)); cross.setAttribute('visibility', 'visible');
    dots.forEach((d, k) => { d.setAttribute('cx', X(i)); d.setAttribute('cy', Y(series[k].values[i])); d.setAttribute('visibility', 'visible'); });
    const rows = series.map(s => [s, s.values[i]]).sort((a, b) => b[1] - a[1])
      .map(([s, v]) => `<div><span class="dot" style="background:${cssVar(s.color)}"></span>${esc(s.name)} <b>${fmt(v)}</b></div>`).join('');
    showTip(`<div class="muted">${years[i]}</div>${rows}`, ev);
  });
  hit.addEventListener('mouseleave', () => {
    hideTip(); cross.setAttribute('visibility', 'hidden'); dots.forEach(d => d.setAttribute('visibility', 'hidden'));
  });
  container.replaceChildren(svg);
}

/* ---------- tables with paging ---------- */
function pagedTable(container, { columns, rows, rowClass }) {
  let page = 0;
  const pages = Math.max(1, Math.ceil(rows.length / PAGE));
  function draw() {
    const slice = rows.slice(page * PAGE, (page + 1) * PAGE);
    container.innerHTML = `<div class="tablewrap"><table><thead><tr>${columns.map(c => `<th class="${c.r ? 'r' : ''}">${c.h}</th>`).join('')}</tr></thead>
      <tbody>${slice.map((r, i) => `<tr class="${rowClass ? rowClass(r) : ''}">${columns.map(c => `<td class="${c.r ? 'r num' : ''}">${c.f(r, page * PAGE + i)}</td>`).join('')}</tr>`).join('')
      || `<tr><td colspan="${columns.length}" class="muted">No rows.</td></tr>`}</tbody></table></div>
      ${pages > 1 ? `<div class="pager small muted"><button class="ghost" data-p="-1" ${page === 0 ? 'disabled' : ''}>Previous</button>
      <span>Page ${page + 1} of ${pages} · ${fmt(rows.length)} rows</span>
      <button class="ghost" data-p="1" ${page >= pages - 1 ? 'disabled' : ''}>Next</button></div>` : ''}`;
    container.querySelectorAll('[data-p]').forEach(b => b.onclick = () => { page += +b.dataset.p; draw(); });
  }
  draw();
}

function evidence(p, meta) {
  const raw = p[5] == null ? null : meta.reasons[p[5]];
  const txt = raw == null ? '' : (REASONS[raw] || raw);
  if (p[4] === 'lca') return `<span class="small muted">${esc(txt ? txt + '; ' : '')}role from text model</span>`;
  if (p[4] === 'card') return `<span class="small">${esc(txt)}</span>`;
  return '<span class="small muted">—</span>';
}

/* ---------- views ---------- */
async function viewHome() {
  const [meta, stats] = await Promise.all([getJSON('data/meta.json'), getJSON('data/stats.json')]);
  const tot = CLASSES.reduce((a, c) => a + stats[c].reused, 0);
  view.innerHTML = `
    <h1>How often are public omics datasets reused?</h1>
    <p class="muted">${fmt(meta.papers)} PubMed Central publications mention ${fmt(meta.datasets)} GEO and SRA datasets
      (${fmt(meta.pairs)} publication–dataset pairs). Search a dataset above to see who reused it.</p>
    <div class="tiles">
      <div class="card tile"><div class="k">Datasets</div><div class="v">${fmt(meta.datasets)}</div><div class="s">GEO series and SRA studies</div></div>
      <div class="card tile"><div class="k">Reused at least once</div><div class="v">${fmt(tot)}</div><div class="s">${fmt2(100 * tot / meta.datasets)}% of datasets</div></div>
      <div class="card tile"><div class="k">Publications</div><div class="v">${fmt(meta.papers)}</div><div class="s">${fmt(meta.journals)} journals</div></div>
    </div>
    <h2>By data class</h2>
    <div class="card tablewrap"><table>
      <thead><tr><th>Class</th><th>Description</th><th class="r">Datasets</th><th class="r">Reused ≥1</th><th class="r">Mean RI (reused)</th><th class="r">Median RI (reused)</th><th class="r">Publications</th><th></th></tr></thead>
      <tbody>${CLASSES.map((c, i) => { const s = stats[c]; return `<tr>
        <td><span class="dot" style="background:var(--series-${i + 1})"></span><b>${c}</b></td><td class="muted">${CLASS_INFO[c]}</td>
        <td class="r num">${fmt(s.datasets)}</td><td class="r num">${fmt2(100 * s.reused / s.datasets)}%</td>
        <td class="r num">${fmt2(s.ri_mean_reused)}</td><td class="r num">${fmt2(s.ri_median_reused)}</td>
        <td class="r num">${fmt(s.papers)}</td><td><a href="#/top/${c}">Top datasets</a></td></tr>`; }).join('')}</tbody>
    </table></div>
    <div class="two">
      <div><h2>Publications reusing data, per year</h2>
        <div class="card chart" id="c-years"></div>
        <p class="small muted">Distinct publications with at least one secondary (reuse) mention of a dataset in the class. Through ${LAST_FULL_YEAR}; ${LAST_FULL_YEAR + 1} is partial.</p></div>
      <div><h2>How many times is a dataset reused?</h2>
        <div class="row" id="ri-cls">${CLASSES.map(c => `<button class="ghost" data-c="${c}">${c}</button>`).join('')}</div>
        <div class="card chart" id="c-ri"></div>
        <p class="small muted">Share of datasets in the class by reuse index (RI, number of independent publications reusing it).</p></div>
    </div>`;
  const y0 = 2005;
  const years = []; for (let y = y0; y <= LAST_FULL_YEAR; y++) years.push(y);
  lineChart($('#c-years'), years, CLASSES.map((c, i) => ({
    name: c, color: `--series-${i + 1}`,
    values: years.map(y => { const k = stats[c].years.indexOf(y); return k < 0 ? 0 : stats[c].reuse_papers[k]; }),
  })));
  const drawRi = c => {
    const s = stats[c];
    document.querySelectorAll('#ri-cls button').forEach(b => b.classList.toggle('on', b.dataset.c === c));
    barChart($('#c-ri'), s.ri_hist.labels.map((l, i) => ({
      label: l, value: 100 * s.ri_hist.counts[i] / s.datasets,
      tip: `RI ${esc(l)}: <b>${fmt(s.ri_hist.counts[i])}</b> datasets (${fmt2(100 * s.ri_hist.counts[i] / s.datasets)}%)`,
    })), { yLabel: '% of datasets', yFmt: v => fmt2(v) + '%', color: `--series-${CLASSES.indexOf(c) + 1}` });
  };
  document.querySelectorAll('#ri-cls button').forEach(b => b.onclick = () => drawRi(b.dataset.c));
  drawRi('MGED');
}

async function viewDataset(acc) {
  let rec = await lookup(acc);
  if (rec && rec['=']) {
    const to = [].concat(rec['=']);
    if (to.length === 1) {
      $('#search-msg').textContent = `${acc} is part of ${to[0]}; showing ${to[0]}.`;
      history.replaceState(null, '', `#/d/${to[0]}`);
      acc = to[0];
      rec = await lookup(acc);
    } else {
      view.innerHTML = `<h1>${esc(acc)}</h1><p>This accession maps to several datasets:</p>
        <ul>${to.map(a => `<li><a href="#/d/${esc(a)}">${esc(a)}</a></li>`).join('')}</ul>`;
      return;
    }
  }
  if (!rec) {
    view.innerHTML = `<h1>${esc(acc)}</h1><p>Not found. This accession is not mentioned in any publication in our corpus,
      or it is not a GEO series (GSE) or SRA study/project/run accession.</p>`;
    return;
  }
  const [repo, url] = repoLink(acc);
  const gen = rec.p.filter(p => p[3] === 'G'), reu = rec.p.filter(p => p[3] === 'R');
  let rank = '';
  if (rec.c) {
    const top = await getJSON(`data/top/${rec.c}.json`).catch(() => null);
    const i = top ? top.ri.findIndex(r => r[0] === acc) : -1;
    if (i >= 0) rank = `#${i + 1} by RI among ${rec.c} datasets`;
  }
  view.innerHTML = `
    <div class="row"><h1 style="margin:0">${esc(acc)}</h1>${rec.c ? `<span class="chip">${rec.c}</span>` : ''}
      <a class="small" href="${url}" target="_blank" rel="noopener">Open in ${repo} ↗</a></div>
    <p class="muted" style="margin-top:0">${esc(CLASS_INFO[rec.c] || rec.r)}${rec.s ? ' · ' + esc(rec.s) : ''}</p>
    <div class="tiles">
      <div class="card tile"><div class="k">Reuse index (RI)</div><div class="v">${fmt(rec.ri)}</div><div class="s">${rank || 'independent reusing publications'}</div></div>
      <div class="card tile"><div class="k">Normalized RI (NRI)</div><div class="v">${fmt2(rec.nri)}</div><div class="s">RI per year public</div></div>
      <div class="card tile"><div class="k">Public since</div><div class="v">${esc(rec.d || '—')}</div><div class="s">${rec.y != null ? fmt2(rec.y) + ' years (min. 1)' : ''}</div></div>
      <div class="card tile"><div class="k">Generating publications</div><div class="v">${fmt(gen.length)}</div><div class="s">${gen.length ? '' : 'none found in PMC open access'}</div></div>
    </div>
    <h2>Details</h2>
    <div class="card"><dl class="meta">
      <dt>Repository</dt><dd>${esc(rec.r)}</dd>
      <dt>Organism</dt><dd>${esc(rec.s || '—')}</dd>
      ${rec.l ? `<dt>Library strategy</dt><dd>${esc(rec.l)}</dd>` : ''}
      ${rec.a ? `<dt>Also cited as</dt><dd>${rec.a.map(esc).join(', ')}</dd>` : ''}
    </dl></div>
    ${reu.length ? `<h2>Reusing publications per year</h2><div class="card chart" id="c-ds"></div>` : ''}
    <h2>Publications mentioning this dataset</h2>
    <div class="row">
      <button class="ghost on" data-f="all">All (${fmt(rec.p.length)})</button>
      <button class="ghost" data-f="G">Generating (${fmt(gen.length)})</button>
      <button class="ghost" data-f="R">Reusing (${fmt(reu.length)})</button>
      <input id="jf" placeholder="Filter by journal or PMC ID" style="flex:1;min-width:180px;font:inherit;padding:6px 10px;border:1px solid var(--border);border-radius:8px;background:var(--surface-1);color:inherit">
    </div>
    <div class="card" id="papers"></div>`;
  if (reu.length) {
    const ys = reu.map(p => +(p[2] || '').slice(0, 4)).filter(Boolean);
    const lo = Math.min(...ys), hi = Math.max(...ys), data = [];
    for (let y = lo; y <= hi; y++) data.push({ label: String(y), value: ys.filter(v => v === y).length });
    barChart($('#c-ds'), data, { height: 180, yLabel: 'reusing publications', xEvery: data.length > 14 ? 2 : 1 });
  }
  const meta = await getJSON('data/meta.json');
  const hasEv = (meta.reasons || []).length > 0;
  let role = 'all';
  const draw = () => {
    const q = $('#jf').value.trim().toLowerCase();
    const rows = rec.p.filter(p => (role === 'all' || p[3] === role) && (!q || (p[1] || '').toLowerCase().includes(q) || p[0].toLowerCase().includes(q)));
    pagedTable($('#papers'), {
      rows,
      rowClass: p => p[3] === 'G' ? 'gen' : '',
      columns: [
        { h: 'Role', f: p => p[3] === 'G' ? '<span class="chip g">generating</span>' : '<span class="chip">reusing</span>' },
        { h: 'Publication', f: p => `<a href="${pmcLink(p[0])}" target="_blank" rel="noopener">${esc(p[0])}</a>` },
        { h: 'Journal', f: p => esc(p[1] || '—') },
        { h: 'Date', f: p => esc(p[2] || '—'), r: true },
        ...(hasEv ? [{ h: 'Evidence', f: p => evidence(p, meta) }] : []),
      ],
    });
  };
  document.querySelectorAll('[data-f]').forEach(b => b.onclick = () => {
    role = b.dataset.f;
    document.querySelectorAll('[data-f]').forEach(x => x.classList.toggle('on', x === b));
    draw();
  });
  $('#jf').oninput = draw;
  draw();
  document.title = `${acc} · Omics Data Reuse Explorer`;
}

async function viewTop(cls) {
  if (!CLASSES.includes(cls)) cls = 'MGED';
  const top = await getJSON(`data/top/${cls}.json`);
  let key = 'ri';
  view.innerHTML = `
    <h1>Most reused datasets</h1>
    <p class="muted">Top ${fmt(top.ri.length)} datasets per class. RI counts independent publications that reuse the dataset;
      NRI divides RI by the years the dataset has been public (at least 1).</p>
    <div class="row">${CLASSES.map(c => `<a href="#/top/${c}"><button class="ghost ${c === cls ? 'on' : ''}" tabindex="-1">${c}</button></a>`).join('')}
      <span class="muted small" style="margin-left:8px">${CLASS_INFO[cls]}</span></div>
    <div class="row"><span class="small muted">Rank by</span>
      <button class="ghost on" data-k="ri">RI</button><button class="ghost" data-k="nri">NRI</button>
      <input id="sf" placeholder="Filter by organism" style="flex:1;min-width:180px;font:inherit;padding:6px 10px;border:1px solid var(--border);border-radius:8px;background:var(--surface-1);color:inherit"></div>
    <div class="card" id="toptable"></div>`;
  const draw = () => {
    const q = $('#sf').value.trim().toLowerCase();
    const rows = top[key].map((r, i) => [...r, i + 1]).filter(r => !q || (r[2] || '').toLowerCase().includes(q));
    pagedTable($('#toptable'), {
      rows,
      columns: [
        { h: '#', f: r => r[5], r: true },
        { h: 'Dataset', f: r => `<a href="#/d/${esc(r[0])}">${esc(r[0])}</a>` },
        { h: 'Organism', f: r => esc(r[2] || '—') },
        { h: 'Public since', f: r => esc(r[1] || '—') },
        { h: 'RI', f: r => fmt(r[3]), r: true },
        { h: 'NRI', f: r => fmt2(r[4]), r: true },
      ],
    });
  };
  document.querySelectorAll('[data-k]').forEach(b => b.onclick = () => {
    key = b.dataset.k;
    document.querySelectorAll('[data-k]').forEach(x => x.classList.toggle('on', x === b));
    draw();
  });
  $('#sf').oninput = draw;
  draw();
}

async function viewAbout() {
  const meta = await getJSON('data/meta.json');
  view.innerHTML = `<div class="prose">
    <h1>About the data</h1>
    <p>We scanned the full text of the PubMed Central open access subset for accession numbers of datasets in the
      Gene Expression Omnibus (GEO) and the Sequence Read Archive (SRA). Each publication–dataset pair is labeled
      <b>generating</b> (the publication produced the dataset) or <b>reusing</b> (the publication used a dataset produced by others).
      Mentions of SRA projects, experiments, samples and runs are mapped to their SRA study.</p>
    ${(meta.reasons || []).length ? `<h2>How roles are assigned</h2>
    <p>For each pair we read the dataset's repository record at NCBI (GEO series, SRA study, BioProject): which publications
      it cites, who submitted it, from which institution, and when it was released. If the record settles the question
      (for example, it cites this paper, or it was submitted by another group years earlier) that decides the role.
      Otherwise the role comes from a latent class model that combines the publication date, the repository link, author overlap
      and the text around the mention. Each publication on a dataset page shows the evidence used.</p>` : ''}
    <h2>Metrics</h2>
    <p><b>Reuse index (RI)</b>: the number of independent publications that reuse the dataset.<br>
      <b>Normalized reuse index (NRI)</b>: RI divided by the number of years since the dataset was released,
      counted to ${esc(meta.ref_date)} and set to at least one year.</p>
    <h2>Data classes</h2>
    <ul>${CLASSES.map(c => `<li><b>${c}</b>: ${CLASS_INFO[c]}</li>`).join('')}</ul>
    <h2>This build</h2>
    <p class="small">Roles: <code>${esc(meta.variant)}</code> · reference date ${esc(meta.ref_date)} · built ${esc(meta.built)} ·
      ${fmt(meta.pairs)} pairs, ${fmt(meta.datasets)} datasets, ${fmt(meta.papers)} publications, ${fmt(meta.journals)} journals.</p>
    <h2>Download</h2>
    <p><a href="data/pairs.csv.gz" download>pairs.csv.gz</a>: the full publication × dataset table
      (PMC ID, journal, date, accession, repository, class, release date, organism, library strategy, role, RI, NRI).</p>
    <h2>Code</h2>
    <p><a href="https://github.com/nicolaedrabcinski/reusability" target="_blank" rel="noopener">github.com/nicolaedrabcinski/reusability</a></p>
  </div>`;
}

/* ---------- router & search ---------- */
async function route() {
  hideTip();
  const h = decodeURIComponent(location.hash.replace(/^#\/?/, ''));
  const [page, arg] = h.split('/');
  document.querySelectorAll('[data-nav]').forEach(a => a.classList.toggle('on', a.dataset.nav === (page === 'd' ? '' : page || 'home')));
  document.title = 'Omics Data Reuse Explorer';
  if (page !== 'd') $('#search-msg').textContent = '';
  view.innerHTML = '<p class="muted">Loading…</p>';
  try {
    if (page === 'd' && arg) await viewDataset(arg.toUpperCase());
    else if (page === 'top') await viewTop(arg);
    else if (page === 'about') await viewAbout();
    else await viewHome();
  } catch (e) {
    view.innerHTML = `<p>Could not load data: ${esc(e.message)}</p>`;
  }
  scrollTo(0, 0);
}

$('#search').addEventListener('submit', ev => {
  ev.preventDefault();
  const q = $('#q').value.trim().toUpperCase().replace(/\s+/g, '');
  $('#search-msg').textContent = '';
  if (!q) return;
  if (!/^[A-Z][A-Z0-9-]{3,}$/.test(q)) { $('#search-msg').textContent = 'Enter one accession, e.g. GSE31210 or SRP044705.'; return; }
  location.hash = `#/d/${q}`;
});
addEventListener('hashchange', route);
getJSON('data/meta.json').then(m => {
  $('#footer').innerHTML = `Data: PubMed Central open access, GEO, SRA · roles: ${esc(m.variant)} · built ${esc(m.built)} · <a href="#/about">About &amp; download</a>`;
}).catch(() => {});
route();
