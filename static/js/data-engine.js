/* Data engine (/data): find series, combine and transform them, export.
 *
 * API: /api/series/search, /api/series/data, /api/series/export
 * (backend/series/). Page state lives in the URL query string so any
 * view can be shared:  ?s=id1,id2&t=pct_yoy,level&ax=L,R&r=5y&f=Q&h=mean&v=chart
 */
/* global Chart, Theme, ChartExport */
(function () {
  'use strict';

  const MAX_SERIES = 12;
  const COLORS = ['blue', 'red', 'green', 'amber', 'violet', 'cyan', 'orange', 'pink'];
  const TRANSFORMS = [
    ['level', 'Level'], ['pct_yoy', '% y/y'], ['pct_pop', '% period'],
    ['diff_pop', 'Change, period'], ['diff_yoy', 'Change y/y'], ['index100', 'Index = 100'],
  ];
  const FREQ_LABEL = { D: 'Daily', W: 'Weekly', M: 'Monthly', Q: 'Quarterly', A: 'Annual' };
  const FACETS = [['source', 'All sources'], ['region', 'All regions'],
                  ['category', 'All categories'], ['frequency', 'All frequencies']];
  const STARTERS = [
    ['US CPI: headline vs core, % y/y', [['cpi:us:all_items', 'pct_yoy'], ['cpi:us:core', 'pct_yoy']]],
    ['Inflation: US, UK, euro area', [['cpi:us:all_items', 'pct_yoy'], ['cpi:uk:all_items', 'level'], ['cpi:ea:all_items', 'level']]],
    ['2Y vs 10Y Treasury', [['fred:DGS2', 'level'], ['fred:DGS10', 'level']]],
    ['US unemployment rate', [['fred:UNRATE', 'level']]],
    ['Brazil: policy rate vs inflation', [['em:policy:BRA', 'level'], ['em:cpi:BRA', 'level']]],
    ['G7 GDP growth (IMF)', [['weo:NGDP_RPCH:USA', 'level'], ['weo:NGDP_RPCH:DEU', 'level'],
                             ['weo:NGDP_RPCH:JPN', 'level'], ['weo:NGDP_RPCH:GBR', 'level']]],
  ];

  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g,
    (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

  const state = {
    q: '', filters: {}, offset: 0, total: 0, results: [],
    series: [],          // [{id, t, ax, meta}]
    data: {},            // id -> response series (for current t/freq/range)
    errors: {},          // id -> message
    range: '10y', freq: '', how: 'mean', view: 'chart',
  };
  const metaCache = {};
  let chart = null;
  let searchTimer = null;
  let loadSeq = 0;

  // ── URL state ─────────────────────────────────────────────

  function readUrl() {
    const p = new URLSearchParams(location.search);
    const ids = (p.get('s') || '').split(',').filter(Boolean).slice(0, MAX_SERIES);
    const ts = (p.get('t') || '').split(',');
    const axs = (p.get('ax') || '').split(',');
    state.series = ids.map((id, i) => ({ id, t: ts[i] || 'level', ax: axs[i] === 'R' ? 'R' : 'L' }));
    state.range = p.get('r') || '10y';
    state.freq = p.get('f') || '';
    state.how = p.get('h') === 'last' ? 'last' : 'mean';
    state.view = p.get('v') === 'table' ? 'table' : 'chart';
    state.q = p.get('q') || '';
  }

  function writeUrl() {
    const p = new URLSearchParams();
    if (state.series.length) {
      p.set('s', state.series.map((s) => s.id).join(','));
      p.set('t', state.series.map((s) => s.t).join(','));
      if (state.series.some((s) => s.ax === 'R')) p.set('ax', state.series.map((s) => s.ax).join(','));
    }
    if (state.range !== '10y') p.set('r', state.range);
    if (state.freq) p.set('f', state.freq);
    if (state.freq && state.how !== 'mean') p.set('h', state.how);
    if (state.view !== 'chart') p.set('v', state.view);
    if (state.q) p.set('q', state.q);
    const qs = p.toString();
    history.replaceState(null, '', location.pathname + (qs ? '?' + qs : ''));
  }

  // ── Search ────────────────────────────────────────────────

  async function runSearch(append) {
    const p = new URLSearchParams({ q: state.q, limit: '50', offset: String(append ? state.offset : 0) });
    Object.entries(state.filters).forEach(([k, v]) => v && p.set(k, v));
    $('de-count').textContent = 'Searching…';
    try {
      const r = await fetch('/api/series/search?' + p);
      const data = await r.json();
      data.results.forEach((m) => { metaCache[m.id] = m; });
      state.results = append ? state.results.concat(data.results) : data.results;
      state.total = data.total;
      state.offset = state.results.length;
      renderFacets(data.facets);
      renderResults();
    } catch (e) {
      $('de-count').textContent = 'Search failed. Try again.';
    }
  }

  function renderFacets(facets) {
    $('de-facets').innerHTML = FACETS.map(([f, all]) => {
      const cur = state.filters[f] || '';
      const opts = (facets[f] || []).slice(0, 60);
      if (cur && !opts.some(([v]) => v === cur)) opts.unshift([cur, 0]);
      return `<select data-facet="${f}" class="${cur ? 'is-set' : ''}" aria-label="${all}">
        <option value="">${all}</option>
        ${opts.map(([v, n]) => `<option value="${esc(v)}" ${v === cur ? 'selected' : ''}>${esc(f === 'frequency' ? (FREQ_LABEL[v] || v) : v)} (${n})</option>`).join('')}
      </select>`;
    }).join('');
  }

  function metaLine(m) {
    return [m.source, m.region, FREQ_LABEL[m.frequency] || m.frequency, m.unit].filter(Boolean).join(' · ');
  }

  function renderResults() {
    const added = new Set(state.series.map((s) => s.id));
    $('de-count').textContent = state.total
      ? `${state.total.toLocaleString()} series${state.q ? ` match “${state.q}”` : ''}`
      : (state.q ? `No series match “${state.q}”.` : '');
    $('de-results').innerHTML = state.results.map((m) => `
      <li><button class="de-result ${added.has(m.id) ? 'is-added' : ''}" data-id="${esc(m.id)}"
            title="${added.has(m.id) ? 'Remove from chart' : 'Add to chart'}">
        <span><span class="de-result-name">${esc(m.name)}</span>
          <span class="de-result-meta">${esc(metaLine(m))}</span></span>
        <span class="de-result-add" aria-hidden="true">${added.has(m.id) ? '✓' : '+'}</span>
      </button></li>`).join('');
    $('de-more').hidden = state.results.length >= state.total;
  }

  // ── Browse + curated ──────────────────────────────────────

  async function renderBrowse() {
    try {
      const data = await (await fetch('/api/series/search?limit=1')).json();
      const cats = data.facets.category || [];
      const srcs = data.facets.source || [];
      $('de-browse').innerHTML =
        '<h3>By category</h3>' + cats.map(([c, n]) =>
          `<button data-browse-cat="${esc(c)}"><span>${esc(c)}</span><span class="n">${n.toLocaleString()}</span></button>`).join('') +
        '<h3>By source</h3>' + srcs.map(([s, n]) =>
          `<button data-browse-src="${esc(s)}"><span>${esc(s)}</span><span class="n">${n.toLocaleString()}</span></button>`).join('');
    } catch (e) {
      $('de-browse').textContent = 'Could not load categories.';
    }
  }

  function renderCurated() {
    const cat = (window.ParraData && window.ParraData.CATALOG) || { categories: [] };
    $('de-curated').innerHTML = cat.categories.map((c) =>
      `<h3>${esc(c.label)}</h3>` + c.datasets.map((d) =>
        `<a href="/data/${esc(c.id)}/${esc(d.id)}"><span>${esc(d.label)}</span><span class="n">→</span></a>`).join('')
    ).join('');
  }

  function setTab(tab) {
    document.querySelectorAll('.de-tab').forEach((b) => b.classList.toggle('is-active', b.dataset.tab === tab));
    document.querySelectorAll('.de-pane').forEach((p) => { p.hidden = p.dataset.pane !== tab; });
  }

  // ── Series list ───────────────────────────────────────────

  function toggleSeries(id) {
    const i = state.series.findIndex((s) => s.id === id);
    if (i >= 0) {
      state.series.splice(i, 1);
      delete state.data[id];
    } else {
      if (state.series.length >= MAX_SERIES) { toast(`Up to ${MAX_SERIES} series at a time.`); return; }
      state.series.push({ id, t: 'level', ax: 'L' });
    }
    renderResults();
    refresh();
  }

  function colorFor(i) { return Theme.c(COLORS[i % COLORS.length]); }

  function fmt(v) {
    if (v == null || isNaN(v)) return '—';
    const a = Math.abs(v);
    return v.toLocaleString('en-US', { maximumFractionDigits: a >= 1000 ? 0 : a >= 100 ? 1 : 2 });
  }

  function renderList() {
    const has = state.series.length > 0;
    $('de-list').hidden = !has;
    $('de-empty').hidden = has;
    $('de-chart-wrap').hidden = !has || state.view !== 'chart';
    $('de-table-wrap').hidden = !has || state.view !== 'table';
    ['de-xlsx', 'de-csv', 'de-png', 'de-link'].forEach((id) => { $(id).disabled = !has; });
    $('de-png').disabled = !has || state.view !== 'chart';
    $('de-list').querySelector('tbody').innerHTML = state.series.map((s, i) => {
      const d = state.data[s.id];
      const m = (d && d.meta) || metaCache[s.id] || { name: s.id };
      // Latest actual: for series with forecasts (IMF WEO), skip projected years.
      const actual = d ? d.points.filter(([dt]) => !d.forecast_from || dt < d.forecast_from) : [];
      const last = actual.length ? actual[actual.length - 1] : null;
      const err = state.errors[s.id];
      return `<tr data-id="${esc(s.id)}">
        <td><span class="de-swatch" style="background:${colorFor(i)}"></span></td>
        <td><span class="de-sname">${esc(m.name)}</span>
            <span class="de-smeta">${esc(metaLine(m))}</span>
            ${err ? `<span class="de-err">${esc(err)}</span>` : ''}</td>
        <td><select data-role="t" aria-label="Transform">${TRANSFORMS.map(([k, l]) =>
          `<option value="${k}" ${k === s.t ? 'selected' : ''}>${l}</option>`).join('')}</select></td>
        <td><select data-role="ax" aria-label="Axis"><option value="L" ${s.ax === 'L' ? 'selected' : ''}>Left</option>
            <option value="R" ${s.ax === 'R' ? 'selected' : ''}>Right</option></select></td>
        <td class="num">${last ? `${fmt(last[1])}<span class="de-sdate">${last[0]}</span>` : (d ? 'no data' : '…')}</td>
        <td><button class="de-remove" data-role="rm" aria-label="Remove">×</button></td>
      </tr>`;
    }).join('');
  }

  // ── Data loading ──────────────────────────────────────────

  function rangeStart() {
    if (state.range === 'max') return '';
    const yrs = parseInt(state.range, 10) || 10;
    const d = new Date();
    d.setFullYear(d.getFullYear() - yrs);
    return d.toISOString().slice(0, 10);
  }

  function queryParams() {
    const p = new URLSearchParams({
      ids: state.series.map((s) => s.id).join(','),
      t: state.series.map((s) => s.t).join(','),
    });
    const start = rangeStart();
    if (start) p.set('start', start);
    if (state.freq) { p.set('freq', state.freq); p.set('how', state.how); }
    return p;
  }

  async function refresh() {
    writeUrl();
    syncToolbar();
    renderList();
    if (!state.series.length) { destroyChart(); return; }
    const seq = ++loadSeq;
    showStatus('Loading…');
    $('de-foot').textContent = '';
    // Names for series added from a link or a starter set, before the
    // (possibly slow) data request returns.
    const unknown = state.series.filter((s) => !metaCache[s.id]).map((s) => s.id);
    if (unknown.length) {
      fetch('/api/series/meta?ids=' + encodeURIComponent(unknown.join(',')))
        .then((r) => r.json())
        .then((d) => { (d.series || []).forEach((m) => { metaCache[m.id] = m; }); if (seq === loadSeq) renderList(); })
        .catch(() => {});
    }
    try {
      const r = await fetch('/api/series/data?' + queryParams());
      const data = await r.json();
      if (seq !== loadSeq) return;           // a newer request superseded this one
      state.data = {};
      state.errors = {};
      (data.series || []).forEach((s) => { state.data[s.meta.id] = s; metaCache[s.meta.id] = s.meta; });
      (data.errors || []).forEach((e) => { state.errors[e.id] = e.error; });
      renderList();
      renderView();
      showStatus(Object.keys(state.data).length ? '' : 'No data for this selection.');
    } catch (e) {
      if (seq === loadSeq) showStatus('Could not load data. Try again.');
    }
  }

  function showStatus(msg) {
    $('de-status').hidden = !msg;
    $('de-status').textContent = msg || '';
  }

  // ── Chart / table ─────────────────────────────────────────

  function alignedDates() {
    const set = new Set();
    Object.values(state.data).forEach((s) => s.points.forEach(([d]) => set.add(d)));
    return Array.from(set).sort();
  }

  function destroyChart() { if (chart) { chart.destroy(); chart = null; } }

  function renderView() {
    if (state.view === 'table') { destroyChart(); renderTable(); } else { renderChart(); }
    const notes = [];
    if (Object.values(state.data).some((s) => s.forecast_from)) notes.push('Dashed lines are forecasts.');
    const srcs = Array.from(new Set(Object.values(state.data).map((s) => s.meta.source)));
    if (srcs.length) notes.push('Source: ' + srcs.join(', ') + '.');
    $('de-foot').textContent = notes.join(' ');
  }

  function renderChart() {
    const labels = alignedDates();
    const rightUsed = state.series.some((s) => s.ax === 'R' && state.data[s.id]);
    const datasets = state.series.map((s, i) => {
      const d = state.data[s.id];
      if (!d) return null;
      const map = new Map(d.points);
      const color = colorFor(i);
      const fc = d.forecast_from;
      return {
        label: `${d.meta.name} (${d.transform_label})`,
        data: labels.map((x) => (map.has(x) ? map.get(x) : null)),
        borderColor: color, backgroundColor: color,
        borderWidth: 1.75, pointRadius: 0, pointHitRadius: 6, spanGaps: true, tension: 0,
        yAxisID: s.ax === 'R' ? 'y2' : 'y',
        segment: fc ? { borderDash: (ctx) => (labels[ctx.p1DataIndex] > fc ? [5, 4] : undefined) } : undefined,
      };
    }).filter(Boolean);

    const ink4 = Theme.c('ink-4');
    const grid = Theme.c('rule');
    const axis = (pos, show) => ({
      position: pos, display: show,
      grid: { color: pos === 'left' ? grid : 'transparent', drawTicks: false },
      border: { color: Theme.c('rule-strong') },
      ticks: { color: ink4, font: { size: 11 }, padding: 6, callback: (v) => fmt(v) },
    });
    destroyChart();
    chart = new Chart($('de-chart'), {
      type: 'line',
      data: { labels, datasets },
      options: {
        responsive: true, maintainAspectRatio: false, animation: false,
        interaction: { mode: 'index', intersect: false },
        plugins: {
          legend: { display: false },
          tooltip: {
            backgroundColor: Theme.c('surface'), borderColor: Theme.c('rule-strong'), borderWidth: 1,
            titleColor: Theme.c('ink'), bodyColor: Theme.c('ink-2'),
            filter: (item) => item.parsed.y != null,
            callbacks: { label: (c) => ` ${c.dataset.label}: ${fmt(c.parsed.y)}` },
          },
        },
        scales: {
          x: {
            grid: { display: false }, border: { color: Theme.c('rule-strong') },
            ticks: {
              color: ink4, font: { size: 11 }, maxRotation: 0, autoSkip: true, maxTicksLimit: 9,
              callback: function (v) { const l = this.getLabelForValue(v); return l ? l.slice(0, 7) : ''; },
            },
          },
          y: axis('left', true),
          y2: axis('right', rightUsed),
        },
      },
    });
  }

  function renderTable() {
    const dates = alignedDates().reverse();
    const cols = state.series.filter((s) => state.data[s.id]).map((s) => state.data[s.id]);
    const maps = cols.map((d) => new Map(d.points));
    $('de-table-wrap').innerHTML = `<table><thead><tr><th>Date</th>${cols.map((d) =>
      `<th title="${esc(d.meta.name)}">${esc(d.meta.name)}<br><span style="font-weight:400">${esc(d.transform_label)}</span></th>`).join('')}</tr></thead>
      <tbody>${dates.slice(0, 2000).map((dt) => `<tr><td>${dt}</td>${maps.map((m) =>
        `<td>${m.has(dt) ? fmt(m.get(dt)) : ''}</td>`).join('')}</tr>`).join('')}</tbody></table>`;
  }

  // ── Toolbar ───────────────────────────────────────────────

  function syncToolbar() {
    document.querySelectorAll('#de-range button').forEach((b) => b.classList.toggle('is-active', b.dataset.range === state.range));
    document.querySelectorAll('#de-view button').forEach((b) => b.classList.toggle('is-active', b.dataset.view === state.view));
    $('de-freq').value = state.freq;
    $('de-how').value = state.how;
    $('de-how-wrap').hidden = !state.freq;
  }

  function toast(msg) {
    const t = document.createElement('div');
    t.className = 'de-toast';
    t.textContent = msg;
    document.body.appendChild(t);
    setTimeout(() => t.remove(), 2200);
  }

  function download(format) {
    const p = queryParams();
    if (format === 'csv') p.set('format', 'csv');
    window.location.href = '/api/series/export?' + p;
  }

  // ── Wiring ────────────────────────────────────────────────

  function bind() {
    $('de-q').value = state.q;
    $('de-q').addEventListener('input', (e) => {
      clearTimeout(searchTimer);
      searchTimer = setTimeout(() => {
        state.q = e.target.value.trim();
        state.offset = 0;
        writeUrl();
        setTab('search');
        runSearch(false);
      }, 200);
    });
    $('de-facets').addEventListener('change', (e) => {
      const f = e.target.dataset.facet;
      if (!f) return;
      state.filters[f] = e.target.value;
      runSearch(false);
    });
    $('de-results').addEventListener('click', (e) => {
      const b = e.target.closest('.de-result');
      if (b) toggleSeries(b.dataset.id);
    });
    $('de-more').addEventListener('click', () => runSearch(true));
    document.querySelectorAll('.de-tab').forEach((b) => b.addEventListener('click', () => setTab(b.dataset.tab)));
    $('de-browse').addEventListener('click', (e) => {
      const b = e.target.closest('button');
      if (!b) return;
      state.filters = {};
      if (b.dataset.browseCat) state.filters.category = b.dataset.browseCat;
      if (b.dataset.browseSrc) state.filters.source = b.dataset.browseSrc;
      setTab('search');
      runSearch(false);
    });
    $('de-list').addEventListener('change', (e) => {
      const row = e.target.closest('tr');
      const s = row && state.series.find((x) => x.id === row.dataset.id);
      if (!s) return;
      if (e.target.dataset.role === 't') s.t = e.target.value;
      if (e.target.dataset.role === 'ax') s.ax = e.target.value;
      refresh();
    });
    $('de-list').addEventListener('click', (e) => {
      if (e.target.dataset.role !== 'rm') return;
      toggleSeries(e.target.closest('tr').dataset.id);
    });
    $('de-range').addEventListener('click', (e) => {
      const r = e.target.dataset.range;
      if (r) { state.range = r; refresh(); }
    });
    $('de-view').addEventListener('click', (e) => {
      const v = e.target.dataset.view;
      if (v && v !== state.view) { state.view = v; writeUrl(); syncToolbar(); renderList(); renderView(); }
    });
    $('de-freq').addEventListener('change', (e) => { state.freq = e.target.value; refresh(); });
    $('de-how').addEventListener('change', (e) => { state.how = e.target.value; refresh(); });
    $('de-xlsx').addEventListener('click', () => download('xlsx'));
    $('de-csv').addEventListener('click', () => download('csv'));
    $('de-png').addEventListener('click', () => {
      const names = Object.values(state.data).map((s) => s.meta.name);
      const title = names.length <= 2 ? names.join(' vs ') : `${names.slice(0, 2).join(', ')} and ${names.length - 2} more`;
      const srcs = Array.from(new Set(Object.values(state.data).map((s) => s.meta.source))).join(', ');
      ChartExport.download($('de-chart'), { title, source: srcs + '; Parra Macro' });
    });
    $('de-link').addEventListener('click', async () => {
      try { await navigator.clipboard.writeText(location.href); toast('Link copied'); }
      catch (e) { toast('Copy failed. The address bar has the link.'); }
    });
    $('de-starters').innerHTML = STARTERS.map(([label], i) => `<button data-starter="${i}">${esc(label)}</button>`).join('');
    $('de-starters').addEventListener('click', (e) => {
      const i = e.target.dataset.starter;
      if (i == null) return;
      state.series = STARTERS[i][1].map(([id, t]) => ({ id, t, ax: 'L' }));
      renderResults();
      refresh();
    });
    Theme.onChange(() => { renderList(); if (state.series.length) renderView(); });
  }

  readUrl();
  bind();
  renderCurated();
  renderBrowse();
  runSearch(false);
  refresh();
})();
