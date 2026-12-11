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
  const RANGES = ['1y', '3y', '5y', '10y', '20y', 'max'];
  const TRANSFORM_IDS = ['level', 'pct_yoy', 'pct_pop', 'diff_pop', 'diff_yoy', 'index100'];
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
  let searchSeq = 0;

  // ── URL state ─────────────────────────────────────────────

  function readUrl() {
    const p = new URLSearchParams(location.search);
    const ids = (p.get('s') || '').split(',').filter(Boolean);
    const ts = (p.get('t') || '').split(',');
    const axs = (p.get('ax') || '').split(',');
    const seen = new Set();
    state.series = [];
    ids.forEach((id, i) => {
      if (seen.has(id) || state.series.length >= MAX_SERIES) return;   // ignore duplicates
      seen.add(id);
      state.series.push({ id, t: TRANSFORM_IDS.includes(ts[i]) ? ts[i] : 'level', ax: axs[i] === 'R' ? 'R' : 'L' });
    });
    state.range = RANGES.includes(p.get('r')) ? p.get('r') : '10y';
    state.freq = ['W', 'M', 'Q', 'A'].includes(p.get('f')) ? p.get('f') : '';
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
    if (append && state.offset == null) return;
    const seq = ++searchSeq;
    const p = new URLSearchParams({ q: state.q, limit: '50', offset: String(append ? state.offset : 0) });
    Object.entries(state.filters).forEach(([k, v]) => v && p.set(k, v));
    $('de-count').textContent = 'Searching…';
    $('de-more').disabled = true;
    try {
      const r = await fetch('/api/series/search?' + p);
      const data = await r.json();
      if (seq !== searchSeq) return;          // a newer search replaced this one
      data.results.forEach((m) => { if (!metaCache[m.id] || m.remote) metaCache[m.id] = m; });
      const have = new Set(append ? state.results.map((m) => m.id) : []);
      state.results = (append ? state.results : []).concat(data.results.filter((m) => !have.has(m.id)));
      state.total = data.total;
      state.offset = data.next_offset;        // server cursor over local results
      renderFacets(data.facets);
      renderResults();
    } catch (e) {
      if (seq === searchSeq) $('de-count').textContent = 'Search failed. Try again.';
    } finally {
      if (seq === searchSeq) $('de-more').disabled = false;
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
    $('de-more').hidden = state.offset == null;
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
      state.series.push({ id, t: defaultTransform(metaCache[id]), ax: 'L' });
    }
    renderResults();
    refresh();
  }

  function colorFor(i) { return Theme.c(COLORS[i % COLORS.length]); }
  // Series 9-12 reuse the hues, dotted, so lines stay distinguishable.
  function dashFor(i) { return i >= COLORS.length ? [2, 3] : undefined; }

  // Series whose values are already rates or ratios (%, pp): a % change
  // of them is meaningless, so only level / change transforms make sense.
  function isRate(m) { return !!m && /%|pp\b|y\/y/.test(m.unit || ''); }

  // Price indices are read as inflation, so start them at % y/y.
  function defaultTransform(m) {
    return m && /index/i.test(m.unit || '') && m.category === 'Prices' ? 'pct_yoy' : 'level';
  }

  const RATE_SAFE = { pct_yoy: 'diff_yoy', pct_pop: 'diff_pop' };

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
      const rate = isRate(m);
      const shown = d ? [m.source, m.region, FREQ_LABEL[m.frequency] || m.frequency, unitLabel(d)].filter(Boolean).join(' · ') : metaLine(m);
      return `<tr data-id="${esc(s.id)}">
        <td><span class="de-swatch" style="background:${colorFor(i)}${i >= COLORS.length ? ';opacity:.6' : ''}"></span></td>
        <td><span class="de-sname">${esc(m.name)}</span>
            <span class="de-smeta">${esc(shown)}</span>
            ${d && d.note ? `<span class="de-note-s">${esc(d.note)}</span>` : ''}
            ${d && !d.points.length ? `<span class="de-note-s">${esc(m.source || 'The source')} returned no data for this series in this range. Try a longer range, or try again later.</span>` : ''}
            ${err ? `<span class="de-err">${esc(err === 'unknown series' ? 'Not found. The link may be out of date.' : err)}</span>` : ''}</td>
        <td><select data-role="t" aria-label="Transform">${TRANSFORMS.map(([k, l]) => {
          const off = rate && RATE_SAFE[k];
          return `<option value="${k}" ${k === s.t ? 'selected' : ''} ${off ? 'disabled title="Already a rate: use a change instead"' : ''}>${l}</option>`;
        }).join('')}</select></td>
        <td><select data-role="ax" aria-label="Axis"><option value="L" ${s.ax === 'L' ? 'selected' : ''}>Left</option>
            <option value="R" ${s.ax === 'R' ? 'selected' : ''}>Right</option></select></td>
        <td class="num">${last ? `${fmt(last[1])}<span class="de-sdate">${last[0]}</span>` : (d ? 'no data' : (err ? '—' : '…'))}</td>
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
      (data.series || []).forEach((s) => {
        const prev = metaCache[s.meta.id];
        if (prev && s.meta.name === s.meta.id.split(':').pop() && prev.name !== s.meta.name) {
          s.meta = { ...s.meta, name: prev.name, unit: s.meta.unit || prev.unit };
        }
        state.data[s.meta.id] = s;
        metaCache[s.meta.id] = s.meta;
      });
      (data.errors || []).forEach((e) => { state.errors[e.id] = e.error; });
      // A % change asked for on a series that is already a rate (e.g. from
      // an old link): switch to the matching change and say so.
      const fixed = state.series.filter((x) => RATE_SAFE[x.t] && isRate(metaCache[x.id]));
      if (fixed.length) {
        fixed.forEach((x) => { x.t = RATE_SAFE[x.t]; });
        toast('Already a rate, so showing the change instead of a % change.');
        refresh();
        return;
      }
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

  const PERIOD = { D: 'd/d', W: 'w/w', M: 'm/m', Q: 'q/q', A: 'y/y' };

  // What the plotted numbers are measured in, after the transform.
  function unitLabel(d) {
    const u = d.meta.unit || '';
    const pct = /%/.test(u);
    switch (d.transform) {
      case 'pct_yoy': return '% y/y';
      case 'pct_pop': return '% ' + (PERIOD[d.meta.frequency] || 'period');
      case 'diff_pop': return pct ? `pp change, ${PERIOD[d.meta.frequency] || 'period'}` : `change${u ? ', ' + u : ''}`;
      case 'diff_yoy': return pct ? 'pp change y/y' : `change y/y${u ? ', ' + u : ''}`;
      case 'index100': return 'index, start = 100';
      default: return u;
    }
  }

  function plotted() {
    return state.series.map((s, i) => ({ s, i, d: state.data[s.id] })).filter((x) => x.d);
  }

  function axisTitle(side) {
    const units = Array.from(new Set(plotted().filter((x) => (x.s.ax === 'R') === (side === 'R'))
      .map((x) => unitLabel(x.d)).filter(Boolean)));
    return units.length > 2 ? 'mixed units' : units.join(' / ');
  }

  // Chart.js config shared by the on-screen chart and the PNG export.
  function chartConfig(forExport) {
    const labels = alignedDates();
    const rightUsed = plotted().some((x) => x.s.ax === 'R');
    const annualOnly = plotted().every((x) => x.d.meta.frequency === 'A');
    const datasets = plotted().map(({ s, i, d }) => {
      const map = new Map(d.points);
      const color = colorFor(i);
      const fc = d.forecast_from;
      return {
        label: `${d.meta.name} (${d.transform_label})`,
        data: labels.map((x) => (map.has(x) ? map.get(x) : null)),
        borderColor: color, backgroundColor: color,
        borderWidth: forExport ? 2 : 1.75, pointRadius: 0, pointHitRadius: 6, spanGaps: true, tension: 0,
        yAxisID: s.ax === 'R' ? 'y2' : 'y',
        borderDash: dashFor(i),
        segment: fc ? { borderDash: (ctx) => (labels[ctx.p1DataIndex] >= fc ? [5, 4] : dashFor(i)) } : undefined,
      };
    });
    const fs = forExport ? 12 : 11;
    const ink4 = Theme.c('ink-4');
    const axis = (pos, show, title) => ({
      position: pos, display: show,
      grid: { color: pos === 'left' ? Theme.c('rule') : 'transparent', drawTicks: false },
      border: { color: Theme.c('rule-strong') },
      ticks: { color: ink4, font: { size: fs }, padding: 6, callback: (v) => fmt(v) },
      title: { display: !!title, text: title, color: Theme.c('ink-3'), font: { size: fs } },
    });
    return {
      type: 'line',
      data: { labels, datasets },
      options: {
        responsive: !forExport, maintainAspectRatio: false, animation: false,
        devicePixelRatio: forExport ? 2 : undefined,
        interaction: { mode: 'index', intersect: false },
        plugins: {
          legend: { display: false },
          tooltip: {
            enabled: !forExport,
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
              color: ink4, font: { size: fs }, maxRotation: 0, autoSkip: true, maxTicksLimit: forExport ? 10 : 9,
              callback: function (v) {
                const l = this.getLabelForValue(v);
                return l ? (annualOnly ? l.slice(0, 4) : l.slice(0, 7)) : '';
              },
            },
          },
          y: axis('left', true, axisTitle('L')),
          y2: axis('right', rightUsed, rightUsed ? axisTitle('R') : ''),
        },
      },
    };
  }

  function renderChart() {
    destroyChart();
    chart = new Chart($('de-chart'), chartConfig(false));
  }

  // "United States: Real GDP growth" + "Germany: Real GDP growth" ->
  // "Real GDP growth: United States, Germany"; one region -> named once.
  function chartTitle(names) {
    const parts = names.map((n) => { const i = n.indexOf(': '); return i > 0 ? [n.slice(0, i), n.slice(i + 2)] : [null, n]; });
    const list = (xs) => (xs.length <= 2 ? xs.join(' vs ') : xs.join(', '));
    if (parts.every((p) => p[0])) {
      const items = new Set(parts.map((p) => p[1]));
      const regions = new Set(parts.map((p) => p[0]));
      if (items.size === 1 && names.length > 1) return `${parts[0][1]}: ${parts.map((p) => p[0]).join(', ')}`;
      if (regions.size === 1) return `${parts[0][0]}: ${list(parts.map((p) => p[1]))}`;
    }
    return names.length <= 2 ? names.join(' vs ') : `${names.slice(0, 2).join(', ')} and ${names.length - 2} more`;
  }

  function monthYear(iso) {
    const [y, m] = iso.split('-').map(Number);
    return new Date(Date.UTC(y, m - 1, 15)).toLocaleDateString('en-US', { month: 'short', year: 'numeric', timeZone: 'UTC' });
  }

  // PNG: a fixed-size chart drawn off-screen (same look at any window
  // width), with title, subtitle, legend and source added by ChartExport.
  function exportPng() {
    const items = plotted();
    if (!items.length) return;
    const title = chartTitle(items.map((x) => x.d.meta.name));
    const dates = alignedDates();
    const freqs = Array.from(new Set(items.map((x) => FREQ_LABEL[x.d.meta.frequency] || x.d.meta.frequency)));
    const freqText = state.freq
      ? `${FREQ_LABEL[state.freq]} ${state.how === 'last' ? 'end-of-period values' : 'averages'}`
      : `${freqs.join(' and ')} data`;
    const subtitle = dates.length ? `${freqText} · ${monthYear(dates[0])} – ${monthYear(dates[dates.length - 1])}` : freqText;
    const rightUsed = items.some((x) => x.s.ax === 'R');
    const legend = items.map(({ s, i, d }) => ({
      label: `${d.meta.name}: ${unitLabel(d) || d.transform_label}${rightUsed ? (s.ax === 'R' ? ' (right)' : ' (left)') : ''}`,
      color: colorFor(i),
      dash: dashFor(i),
    }));
    if (items.some((x) => x.d.forecast_from)) legend.push({ label: 'Forecast', color: Theme.c('ink-4'), dashed: true });
    const srcs = Array.from(new Set(items.map((x) => x.d.meta.source))).join(', ');

    const holder = document.createElement('div');
    holder.style.cssText = 'position:fixed;left:-10000px;top:0;width:1120px;height:520px;';
    const canvas = document.createElement('canvas');
    canvas.style.cssText = 'width:1120px;height:520px;';
    canvas.width = 1120;
    canvas.height = 520;
    holder.appendChild(canvas);
    document.body.appendChild(holder);
    const c = new Chart(canvas, chartConfig(true));
    try {
      ChartExport.download(canvas, { title, subtitle, legend, source: `${srcs}; Parra Macro` });
    } finally {
      c.destroy();
      holder.remove();
    }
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
    $('de-png').addEventListener('click', exportPng);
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
