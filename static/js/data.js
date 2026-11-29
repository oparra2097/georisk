/**
 * Data Page — Main application.
 * Phases 1-5: catalog-driven sidebar, pill tabs, search, mobile, WEO.
 */

(function () {
    'use strict';

    const PD = window.ParraData;
    const state = PD.state;

    const COLORS = [
        Theme.c('blue'), Theme.c('green'), Theme.c('amber'), Theme.c('red'), Theme.c('pink'),
        Theme.c('violet'), Theme.c('orange'), Theme.c('cyan'), Theme.c('green'), Theme.c('red-text'),
        Theme.c('violet'), Theme.c('cyan'), Theme.c('red'), Theme.c('violet'), Theme.c('green'),
        Theme.c('amber'), Theme.c('cyan'), Theme.c('violet'), Theme.c('ink-4'), Theme.c('orange-text'),
    ];

    let searchIndex = null;

    // ══════════════════════════════════════════════════════
    // BOOTSTRAP
    // ══════════════════════════════════════════════════════

    document.addEventListener('DOMContentLoaded', () => {
        // Build search index
        searchIndex = PD.buildSearchIndex();

        // Parse URL to set initial state
        PD.parseUrl();

        // Render the sidebar
        renderSidebar();

        // Render breadcrumb
        renderBreadcrumb();

        // Setup search overlay
        setupSearchOverlay();

        // Setup mobile bottom sheet
        setupBottomSheet();

        // Setup mobile nav bar
        setupMobileNavBar();

        // Handle browser back/forward
        window.addEventListener('popstate', () => {
            PD.parseUrl();
            renderSidebar();
            renderBreadcrumb();
            loadAndRender();
        });

        // Navigation callback
        PD.onNavigate = () => {
            renderSidebar();
            renderBreadcrumb();
            loadAndRender();
        };

        // Initial load
        loadAndRender();

        // Share button — copies the current URL to the clipboard. Uses
        // delegation so it works for every panel variant (single handler,
        // re-bound automatically when panels re-render).
        document.addEventListener('click', (e) => {
            const btn = e.target.closest && e.target.closest('#panel-share-btn, .js-share-url');
            if (!btn) return;
            e.preventDefault();
            const url = btn.dataset.shareUrl || window.location.href;
            copyToClipboard(url).then((ok) => {
                if (ok) {
                    btn.classList.add('copied');
                    const label = btn.querySelector('.share-btn-label');
                    const prev = label ? label.textContent : null;
                    if (label) label.textContent = 'Copied';
                    showShareToast('Link copied — paste it into LinkedIn, X, or Substack');
                    setTimeout(() => {
                        btn.classList.remove('copied');
                        if (label && prev !== null) label.textContent = prev;
                    }, 1800);
                } else {
                    showShareToast('Copy failed — ' + url);
                }
            });
        });

        // Download-PNG button — exports the current chart canvas as a PNG
        // with a solid background (canvas is transparent, which looks bad
        // on light backgrounds like LinkedIn).
        document.addEventListener('click', (e) => {
            const btn = e.target.closest && e.target.closest('#panel-png-btn');
            if (!btn) return;
            e.preventDefault();
            downloadChartPng();
        });
    });

    function downloadChartPng() {
        const canvas = document.getElementById('panel-chart');
        if (!canvas || !canvas.width) { showShareToast('No chart to download yet'); return; }
        try {
            const tmp = document.createElement('canvas');
            tmp.width = canvas.width;
            tmp.height = canvas.height;
            const ctx = tmp.getContext('2d');
            ctx.fillStyle = Theme.c('surface');            // slate-900, matches site bg
            ctx.fillRect(0, 0, tmp.width, tmp.height);
            ctx.drawImage(canvas, 0, 0);
            const ds = PD.findDataset(state.category, state.dataset);
            const base = (ds ? ds.label : 'chart').replace(/[^a-z0-9]+/gi, '-').toLowerCase();
            const view = state.reserveType ? '-' + state.reserveType : '';
            const a = document.createElement('a');
            a.href = tmp.toDataURL('image/png');
            a.download = 'parramacro-' + base + view + '.png';
            document.body.appendChild(a);
            a.click();
            a.remove();
            showShareToast('PNG downloaded');
        } catch (err) {
            showShareToast('PNG export failed');
        }
    }

    function copyToClipboard(text) {
        if (navigator.clipboard && window.isSecureContext) {
            return navigator.clipboard.writeText(text).then(() => true, () => false);
        }
        // Fallback for older browsers / http contexts
        try {
            const ta = document.createElement('textarea');
            ta.value = text;
            ta.style.position = 'fixed';
            ta.style.opacity = '0';
            document.body.appendChild(ta);
            ta.select();
            const ok = document.execCommand('copy');
            document.body.removeChild(ta);
            return Promise.resolve(ok);
        } catch (_) {
            return Promise.resolve(false);
        }
    }

    function showShareToast(msg) {
        let toast = document.getElementById('share-toast');
        if (!toast) {
            toast = document.createElement('div');
            toast.id = 'share-toast';
            toast.className = 'share-toast';
            document.body.appendChild(toast);
        }
        toast.textContent = msg;
        requestAnimationFrame(() => toast.classList.add('show'));
        clearTimeout(toast._hideTimer);
        toast._hideTimer = setTimeout(() => toast.classList.remove('show'), 2200);
    }

    // ══════════════════════════════════════════════════════
    // SIDEBAR RENDERING (Phase 2)
    // ══════════════════════════════════════════════════════

    function renderSidebar() {
        const nav = document.getElementById('sidebar-nav');
        if (!nav) return;

        let html = '';
        for (const cat of PD.CATALOG.categories) {
            // Only show categories that have datasets
            if (!cat.datasets || cat.datasets.length === 0) continue;

            const needsApproval = cat.requiresAuth && !PD.hasInsuranceAccess;
            const lockIcon = needsApproval
                ? ' <svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" style="opacity:0.5;vertical-align:-1px;" title="Approval required"><rect x="3" y="11" width="18" height="11" rx="2" ry="2"/><path d="M7 11V7a5 5 0 0110 0v4"/></svg>'
                : '';
            html += '<div class="sidebar-category-heading">' + cat.icon + ' ' + cat.label + lockIcon + '</div>';
            for (const ds of cat.datasets) {
                const isActive = state.category === cat.id && state.dataset === ds.id;
                html += '<button class="sidebar-item' + (isActive ? ' active' : '') +
                    '" data-cat="' + cat.id + '" data-ds="' + ds.id + '">' +
                    ds.label + '</button>';
            }
        }
        nav.innerHTML = html;

        // Bind click handlers
        nav.querySelectorAll('.sidebar-item').forEach(btn => {
            btn.addEventListener('click', () => {
                PD.navigate(btn.dataset.cat, btn.dataset.ds, null);
            });
        });
    }

    // ══════════════════════════════════════════════════════
    // BREADCRUMB (Phase 2 + Phase 4 mobile)
    // ══════════════════════════════════════════════════════

    function renderBreadcrumb() {
        const bc = document.getElementById('data-breadcrumb');
        if (!bc) return;

        const cat = PD.findCategory(state.category);
        const ds = PD.findDataset(state.category, state.dataset);

        let html = '<span class="bc-segment bc-root" data-level="root">Data</span>';

        if (cat) {
            html += '<span class="bc-sep">\u203a</span>';
            html += '<span class="bc-segment" data-level="category" data-id="' + cat.id + '">' + cat.label + '</span>';
        }
        if (ds) {
            html += '<span class="bc-sep">\u203a</span>';
            html += '<span class="bc-segment" data-level="dataset" data-id="' + ds.id + '">' + ds.label + '</span>';
        }
        if (state.subview && state.subview !== 'overview' && ds && ds.subviews) {
            const sv = ds.subviews.find(s => s.id === state.subview);
            if (sv) {
                html += '<span class="bc-sep">\u203a</span>';
                html += '<span class="bc-segment bc-active">' + sv.label + '</span>';
            }
        }

        bc.innerHTML = html;

        // Mobile: breadcrumb taps open bottom sheet
        bc.querySelectorAll('.bc-segment').forEach(seg => {
            seg.addEventListener('click', () => {
                if (window.innerWidth > 768) return;
                const level = seg.dataset.level;
                openBottomSheet(level, seg.dataset.id);
            });
        });
    }

    // ══════════════════════════════════════════════════════
    // TAB STRIP (Phase 2)
    // ══════════════════════════════════════════════════════

    function renderTabStrip() {
        const container = document.getElementById('dataset-tabs');
        if (!container) return;

        const ds = PD.findDataset(state.category, state.dataset);
        if (!ds || !ds.subviews || ds.subviews.length <= 1) {
            container.innerHTML = '';
            container.style.display = 'none';
            return;
        }

        container.style.display = '';
        const activeSubview = state.subview || 'overview';
        let html = '';
        for (const sv of ds.subviews) {
            const isActive = sv.id === activeSubview;
            html += '<button class="dataset-tab' + (isActive ? ' active' : '') +
                '" data-sv="' + sv.id + '">' + sv.label + '</button>';
        }
        container.innerHTML = html;

        container.querySelectorAll('.dataset-tab').forEach(tab => {
            tab.addEventListener('click', () => {
                PD.navigate(state.category, state.dataset, tab.dataset.sv);
            });
        });
    }

    // ══════════════════════════════════════════════════════
    // DYNAMIC PANEL RENDERING (Phase 2)
    // ══════════════════════════════════════════════════════

    function renderPanel() {
        const panel = document.getElementById('active-panel');
        if (!panel) return;

        // Reset country picker binding flag — the old <select> DOM node
        // is destroyed when we rebuild the panel, so the new one needs
        // a fresh event listener.
        _countryPickerBound = false;

        const ds = PD.findDataset(state.category, state.dataset);
        if (!ds) {
            panel.innerHTML = '<p style="color:var(--text-muted);padding:40px;">Select a dataset from the sidebar.</p>';
            return;
        }

        const subview = state.subview || 'overview';
        const isComponent = subview !== 'overview' && ds.subviews && ds.subviews.length > 1;
        const svLabel = isComponent ? (ds.subviews.find(s => s.id === subview) || {}).label || subview : '';
        const title = isComponent ? ds.label + ': ' + svLabel : ds.label;
        const exportUrl = isComponent && ds.componentExportUrl ? ds.componentExportUrl : ds.exportUrl;

        let controlsHtml = buildControlsHtml(ds);

        const exportBtn = exportUrl
            ? '<a href="' + exportUrl + '" class="export-btn-data" title="Download Excel">' +
              '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">' +
              '<path d="M21 15v4a2 2 0 01-2 2H5a2 2 0 01-2-2v-4"/>' +
              '<polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/>' +
              '</svg>Excel</a>'
            : '';

        const shareBtn =
            '<button type="button" class="share-btn-data" id="panel-share-btn" title="Copy shareable link">' +
            '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">' +
            '<circle cx="18" cy="5" r="3"/><circle cx="6" cy="12" r="3"/><circle cx="18" cy="19" r="3"/>' +
            '<line x1="8.59" y1="13.51" x2="15.42" y2="17.49"/><line x1="15.41" y1="6.51" x2="8.59" y2="10.49"/>' +
            '</svg><span class="share-btn-label">Share</span></button>';

        const pngBtn =
            '<button type="button" class="export-btn-data" id="panel-png-btn" title="Download chart as PNG">' +
            '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">' +
            '<rect x="3" y="3" width="18" height="18" rx="2"/><circle cx="8.5" cy="8.5" r="1.5"/>' +
            '<path d="M21 15l-5-5L5 21"/>' +
            '</svg>PNG</button>';

        panel.innerHTML = `
            <div class="data-section-header">
                <div>
                    <h1 class="data-title" id="panel-title">${title}</h1>
                    <p class="data-source">${ds.source} &mdash; ${ds.sourceDetail || ''}</p>
                </div>
                <div class="data-controls" id="panel-controls">
                    ${controlsHtml}
                    ${shareBtn}
                    ${pngBtn}
                    ${exportBtn}
                </div>
            </div>
            <div class="cpi-summary-cards" id="panel-summary"></div>
            <div class="chart-container" id="panel-chart-container">
                <canvas id="panel-chart"></canvas>
                <div class="chart-loading" id="panel-loading">
                    <div class="spinner"></div>
                    <p>Loading data...</p>
                </div>
            </div>
            <div class="data-table-container" id="panel-table-container">
                <table class="data-table" id="panel-table">
                    <thead id="panel-thead"></thead>
                    <tbody id="panel-tbody"></tbody>
                </table>
            </div>
            <div class="data-meta" id="panel-meta"></div>
            <div id="panel-history-section" style="display:none; margin-top: 32px;">
                <div class="data-section-header" style="margin-bottom: 0;">
                    <div>
                        <h2 class="data-title" style="font-size: 1.1rem;">Historical Quarterly Averages</h2>
                        <p class="data-source">yfinance &mdash; 10-Year Quarterly Average Prices</p>
                    </div>
                </div>
                <div class="chart-container" id="history-chart-container">
                    <canvas id="history-chart"></canvas>
                </div>
                <div class="data-table-container" id="history-table-container">
                    <table class="data-table" id="history-table">
                        <thead id="history-thead"></thead>
                        <tbody id="history-tbody"></tbody>
                    </table>
                </div>
            </div>
        `;

        bindControlListeners(ds);
    }

    function buildControlsHtml(ds) {
        let html = '';
        if (ds.controls.includes('freq')) {
            html += '<select id="ctrl-freq" class="data-select">' +
                '<option value="monthly"' + (state.freq === 'monthly' ? ' selected' : '') + '>Monthly</option>' +
                '<option value="quarterly"' + (state.freq === 'quarterly' ? ' selected' : '') + '>Quarterly</option>' +
                '<option value="yearly"' + (state.freq === 'yearly' ? ' selected' : '') + '>Yearly</option>' +
                '</select>';
        }
        if (ds.controls.includes('view')) {
            html += '<select id="ctrl-view" class="data-select">' +
                '<option value="yoy"' + (state.view === 'yoy' ? ' selected' : '') + '>YoY %</option>' +
                '<option value="qoq"' + (state.view === 'qoq' ? ' selected' : '') + '>QoQ %</option>' +
                '<option value="level"' + (state.view === 'level' ? ' selected' : '') + '>Level</option>' +
                '</select>';
        }
        if (ds.controls.includes('range')) {
            html += '<select id="ctrl-range" class="data-select">' +
                '<option value="5"' + (state.range === '5' ? ' selected' : '') + '>Last 5 Years</option>' +
                '<option value="10"' + (state.range === '10' ? ' selected' : '') + '>Last 10 Years</option>' +
                '<option value="all"' + (state.range === 'all' ? ' selected' : '') + '>All Available</option>' +
                '</select>';
        }
        if (ds.controls.includes('scenario')) {
            // Initial placeholder — populateScenarioDropdown replaces this
            // with the group-specific scenario list once data loads.
            html += '<select id="ctrl-scenario" class="data-select">' +
                '<option value="' + (state.scenario || 'Base') + '" selected>' +
                (state.scenario || 'Base') + '</option>' +
                '</select>';
        }
        if (ds.controls.includes('comm-freq')) {
            html += '<select id="ctrl-comm-freq" class="data-select">' +
                '<option value="quarterly"' + (state.commFreq === 'quarterly' ? ' selected' : '') + '>Quarterly</option>' +
                '<option value="yearly"' + (state.commFreq === 'yearly' ? ' selected' : '') + '>Yearly</option>' +
                '</select>';
        }
        if (ds.controls.includes('region')) {
            html += '<select id="ctrl-region" class="data-select">' +
                '<option value="World">Top 20</option>' +
                '</select>';
        }
        if (ds.controls.includes('reserve-type')) {
            html += '<select id="ctrl-reserve-type" class="data-select">' +
                '<option value="crossover"' + (state.reserveType === 'crossover' ? ' selected' : '') + '>Gold vs US Treasurys</option>' +
                '<option value="total"' + (state.reserveType === 'total' ? ' selected' : '') + '>Total Reserves</option>' +
                '<option value="fx"' + (state.reserveType === 'fx' ? ' selected' : '') + '>FX Reserves</option>' +
                '<option value="gold"' + (state.reserveType === 'gold' ? ' selected' : '') + '>Gold (tonnes)</option>' +
                '<option value="gold_pct"' + (state.reserveType === 'gold_pct' ? ' selected' : '') + '>Gold % of reserves</option>' +
                '<option value="gold_usd"' + (state.reserveType === 'gold_usd' ? ' selected' : '') + '>Gold ($B)</option>' +
                '</select>';
        }
        if (ds.controls.includes('ins-region')) {
            html += '<select id="ctrl-ins-region" class="data-select">' +
                '<option value="all"' + (state.insRegion === 'all' ? ' selected' : '') + '>All Regions</option>' +
                '<option value="us"' + (state.insRegion === 'us' ? ' selected' : '') + '>US</option>' +
                '<option value="uk"' + (state.insRegion === 'uk' ? ' selected' : '') + '>UK</option>' +
                '<option value="eu"' + (state.insRegion === 'eu' ? ' selected' : '') + '>EU</option>' +
                '</select>';
        }
        if (ds.controls.includes('countries')) {
            html += '<select id="ctrl-countries" class="data-select" multiple>' +
                '</select>';
        }
        if (ds.controls.includes('em-universe')) {
            const u = state.emUniverse || 'em40';
            html += '<select id="ctrl-em-universe" class="data-select">' +
                '<option value="em40"' + (u === 'em40' ? ' selected' : '') + '>Top 40 EM (default)</option>' +
                '<option value="em"' + (u === 'em' ? ' selected' : '') + '>All EMs</option>' +
                '<option value="all"' + (u === 'all' ? ' selected' : '') + '>All Countries</option>' +
                '<option value="custom"' + (u === 'custom' ? ' selected' : '') + '>Custom Selection</option>' +
                '</select>';
        }
        return html;
    }

    function bindControlListeners(ds) {
        function bind(id, setter) {
            const el = document.getElementById(id);
            if (el) el.addEventListener('change', (e) => { setter(e.target.value); PD.pushState(); renderCurrentDataset(); });
        }
        bind('ctrl-freq', v => { state.freq = v; });
        bind('ctrl-view', v => { state.view = v; });
        bind('ctrl-range', v => { state.range = v; });
        bind('ctrl-scenario', v => { state.scenario = v; });
        bind('ctrl-comm-freq', v => { state.commFreq = v; });
        bind('ctrl-region', v => { state.region = v; });
        bind('ctrl-reserve-type', v => { state.reserveType = v; });
        bind('ctrl-ins-region', v => { state.insRegion = v; });
        bind('ctrl-em-universe', v => {
            state.emUniverse = v;
            // Re-entering "custom" after leaving it should re-seed defaults.
            if (v !== 'custom') state.emCustomTouched = false;
        });
    }

    // ══════════════════════════════════════════════════════
    // LOAD AND RENDER DISPATCHER
    // ══════════════════════════════════════════════════════

    function loadAndRender() {
        renderTabStrip();
        renderPanel();

        const ds = PD.findDataset(state.category, state.dataset);
        if (!ds) return;

        const apiUrl = ds.api;
        const cached = PD.getCached(apiUrl);

        // Common post-load setup: populate dynamic dropdowns + render
        function onDataReady() {
            hideLoading();
            renderCurrentDataset();
            if (ds.type === 'forecast-group') populateScenarioDropdown(ds);
            if (ds.type === 'cofer') populateRegionDropdown();
        }

        if (cached) {
            onDataReady();
        } else {
            fetchData(apiUrl, onDataReady);
        }

        // CPI component data — let renderCpi() handle fetching internally
        // to avoid double-fetch race conditions. renderCpi() already calls
        // fetchData(componentApi) if the component data isn't cached.
    }

    function hideLoading() {
        const el = document.getElementById('panel-loading');
        if (el) el.style.display = 'none';
    }

    async function fetchData(url, callback) {
        // Deduplicate in-flight requests — if already fetching this URL,
        // queue the callback to fire when the existing request completes.
        if (PD._fetching[url]) {
            PD._fetching[url].push(callback);
            return;
        }
        PD._fetching[url] = [callback];

        try {
            const resp = await fetch(url);
            if (resp.status === 401) {
                delete PD._fetching[url];
                try { const body = await resp.json(); if (body.login_url) { window.location.href = body.login_url; return; } } catch(e) {}
                window.location.href = '/auth/login';
                return;
            }
            if (resp.status === 403) {
                delete PD._fetching[url];
                try {
                    const body = await resp.json();
                    const panel = document.getElementById('active-panel');
                    if (panel) {
                        const loadEl = document.getElementById('panel-loading');
                        if (loadEl) loadEl.style.display = 'none';
                        const meta = document.getElementById('panel-meta');
                        if (meta) meta.innerHTML = '<div style="padding:30px;text-align:center;"><p style="color:var(--amber);font-size:15px;font-weight:600;">' + (body.error || 'Access denied') + '</p><p style="color:var(--ink-4);font-size:13px;margin-top:8px;">Contact the administrator for access.</p></div>';
                    }
                } catch(e) {}
                return;
            }
            if (!resp.ok) throw new Error('HTTP ' + resp.status);
            const data = await resp.json();
            PD.setCached(url, data);
            // Fire all queued callbacks
            const callbacks = PD._fetching[url] || [];
            delete PD._fetching[url];
            callbacks.forEach(cb => { if (cb) cb(); });
        } catch (err) {
            console.error('Fetch failed for ' + url + ':', err);
            delete PD._fetching[url];
            const el = document.getElementById('panel-loading');
            if (el) {
                el.innerHTML = '<p style="color:var(--text-muted)">Failed to load data.</p>' +
                    '<button onclick="location.reload()" style="margin-top:8px;padding:6px 16px;' +
                    'border-radius:6px;border:1px solid var(--border);background:var(--bg-tertiary);' +
                    'color:var(--text-muted);cursor:pointer;font-size:12px;">Retry</button>';
                el.style.display = '';
            }
        }
    }

    function renderCurrentDataset() {
        const ds = PD.findDataset(state.category, state.dataset);
        if (!ds) return;

        // Guard: don't render if primary data isn't cached yet (still loading)
        if (!PD.getCached(ds.api)) return;

        switch (ds.type) {
            case 'cofer': renderCofer(ds); break;
            case 'cpi': renderCpi(ds); break;
            case 'forecast-group': renderForecast(ds); break;
            case 'weo': renderWeo(ds); break;
            case 'wb': renderWeo(ds); break;  // World Bank uses same data shape as WEO
            case 'sovereign-debt': renderSovereignDebt(ds); break;
            case 'fertilizer-em': renderFertilizerEM(ds); break;
            case 'cofer-nowcast': renderCoferNowcast(ds); break;
            case 'insurance-inflation': renderInsuranceInflation(ds); break;
            case 'yale-tariff': renderYaleTariff(ds); break;
            case 'gdp-nowcast': renderGdpNowcast(ds); break;
            case 'em-vulnerability': renderEmVulnerability(ds); break;
            case 'em-reserves': renderEmReserves(ds); break;
            case 'us-trade-quarterly': renderUsTradeQuarterly(ds); break;
            case 'currency-debt': renderCurrencyDebt(ds); break;
        }
    }

    // ══════════════════════════════════════════════════════
    // DATA AGGREGATION UTILITIES (unchanged from original)
    // ══════════════════════════════════════════════════════

    function toQuarterly(points) {
        const buckets = {};
        for (const p of points) {
            const q = Math.ceil(p.month / 3);
            const key = p.year + '-Q' + q;
            if (!buckets[key]) buckets[key] = { year: p.year, quarter: q, values: [], date: key };
            buckets[key].values.push(p.value);
        }
        return Object.values(buckets)
            .map(b => ({ year: b.year, quarter: b.quarter, value: b.values.reduce((a, c) => a + c, 0) / b.values.length, date: b.date }))
            .sort((a, b) => a.year - b.year || a.quarter - b.quarter);
    }

    function toYearly(points) {
        const buckets = {};
        for (const p of points) {
            if (!buckets[p.year]) buckets[p.year] = { year: p.year, values: [], date: String(p.year) };
            buckets[p.year].values.push(p.value);
        }
        return Object.values(buckets)
            .map(b => ({ year: b.year, value: b.values.reduce((a, c) => a + c, 0) / b.values.length, date: b.date }))
            .sort((a, b) => a.year - b.year);
    }

    function computeYoY(points, freq) {
        const result = [];
        for (let i = 0; i < points.length; i++) {
            const pt = points[i];
            let prev = null;
            if (freq === 'monthly') prev = points.find(p => p.year === pt.year - 1 && p.month === pt.month);
            else if (freq === 'quarterly') prev = points.find(p => p.year === pt.year - 1 && p.quarter === pt.quarter);
            else prev = points.find(p => p.year === pt.year - 1);
            let yoy = null;
            if (prev && prev.value !== 0) yoy = ((pt.value - prev.value) / Math.abs(prev.value)) * 100;
            result.push({ ...pt, yoy });
        }
        return result;
    }

    function computePoP(points) {
        const result = [];
        for (let i = 0; i < points.length; i++) {
            let pop = null;
            if (i > 0 && points[i - 1].value !== 0) pop = ((points[i].value - points[i - 1].value) / Math.abs(points[i - 1].value)) * 100;
            result.push({ ...points[i], pop });
        }
        return result;
    }

    function transformSeries(rawPoints, freq, view, isUs) {
        let points;
        if (freq === 'quarterly') points = toQuarterly(rawPoints);
        else if (freq === 'yearly') points = toYearly(rawPoints);
        else points = rawPoints.map(p => ({ ...p }));

        if (isUs) {
            if (view === 'level') return points.map(p => ({ date: p.date, y: round2(p.value), year: p.year }));
            else if (view === 'yoy') { const w = computeYoY(points, freq); return w.map(p => ({ date: p.date, y: p.yoy != null ? round2(p.yoy) : null, year: p.year })); }
            else { const w = computePoP(points); return w.map(p => ({ date: p.date, y: p.pop != null ? round2(p.pop) : null, year: p.year })); }
        } else {
            if (view === 'level' || view === 'yoy') return points.map(p => ({ date: p.date, y: round2(p.value), year: p.year }));
            else { const w = computePoP(points); return w.map(p => ({ date: p.date, y: p.pop != null ? round2(p.pop) : null, year: p.year })); }
        }
    }

    function round2(v) { return v != null ? Math.round(v * 100) / 100 : null; }

    function getYAxisLabel(view, isUs) { return (isUs && view === 'level') ? 'Index' : '%'; }
    function getTooltipSuffix(view, isUs) {
        if (isUs && view === 'level') return '';
        if (view === 'qoq') return ' pp';
        return '%';
    }

    function prepareChartData(rawPoints, rangeVal, freq, view, isUs) {
        const currentYear = new Date().getFullYear();
        let filtered = rawPoints;
        if (rangeVal !== 'all') {
            const computeMinYear = currentYear - parseInt(rangeVal) - 1;
            filtered = rawPoints.filter(p => p.year >= computeMinYear);
        }
        let transformed = transformSeries(filtered, freq, view, isUs);
        if (rangeVal !== 'all') {
            const minYear = currentYear - parseInt(rangeVal);
            transformed = transformed.filter(p => p.year >= minYear);
        }
        return transformed;
    }

    // ══════════════════════════════════════════════════════
    // COFER RENDERER
    // ══════════════════════════════════════════════════════

    function populateRegionDropdown() {
        const data = PD.getCached('/api/cofer');
        if (!data) return;
        const sel = document.getElementById('ctrl-region');
        if (!sel) return;
        const regions = data.regions || [];
        regions.forEach(r => {
            if (r === 'World') return;
            const opt = document.createElement('option');
            opt.value = r;
            opt.textContent = r;
            if (r === state.region) opt.selected = true;
            sel.appendChild(opt);
        });
    }

    function renderCofer(ds) {
        // Gold vs US-Treasurys reserve-share crossover — a global 2-line
        // view (Sløk/Crescat de-dollarization chart) from a separate
        // endpoint. Skips the per-country machinery entirely.
        if (state.reserveType === 'crossover') {
            renderGoldTreasuryCrossover();
            return;
        }

        const data = PD.getCached(ds.api);
        if (!data) return;

        const years = data.years || [];
        let countries = data.countries || [];
        const regionMembers = data.region_members || {};

        // Reserve-type → series + unit formatting. 'gold' is the direct
        // gold *tonnage* (World Gold Council / IMF), 'gold_usd' is the gold
        // market value in USD billions, 'gold_pct' is gold as a share of
        // total reserves (the de-dollarization gauge).
        const isTonnes = state.reserveType === 'gold';
        const isPct = state.reserveType === 'gold_pct';
        const isGold = state.reserveType === 'gold' || state.reserveType === 'gold_usd' || isPct;
        function seriesFor(c) {
            if (state.reserveType === 'fx') return c.fx_reserves;
            if (state.reserveType === 'gold') return c.gold_tonnes || [];
            if (state.reserveType === 'gold_usd') return c.gold_reserves;
            if (state.reserveType === 'gold_pct') {
                // gold market value ÷ total reserves × 100. Gold can't
                // exceed total reserves, so a >100% read means a
                // valuation mismatch — drop it rather than show it.
                const g = c.gold_reserves || [];
                const t = c.total_reserves || [];
                return t.map((tv, i) => {
                    if (!tv || tv <= 0 || g[i] == null) return null;
                    const pct = (g[i] / tv) * 100;
                    return (pct >= 0 && pct <= 100) ? pct : null;
                });
            }
            return c.total_reserves;
        }
        // Rank gold views by gold TONNAGE (size), so all of them — tonnes,
        // $, and % — show the major holders (US, Germany, Italy, France,
        // China, Russia…). Ranking the % view by its own value instead
        // surfaces obscure gold-heavy minnows (Lebanon, Cyprus) and makes
        // the chart an unreadable mess.
        function goldTonnesLatest(c) {
            const a = c.gold_tonnes || [];
            for (let i = a.length - 1; i >= 0; i--) if (a[i] != null) return a[i];
            return -Infinity;
        }
        function fmtVal(v) {
            if (v == null) return 'N/A';
            if (isTonnes) return Math.round(v).toLocaleString() + ' t';
            if (isPct) return v.toFixed(1) + '%';
            return '$' + v.toFixed(1) + 'B';
        }

        if (state.region === 'World') {
            if (isGold) {
                countries = countries.slice().sort((a, b) => goldTonnesLatest(b) - goldTonnesLatest(a));
            }
            countries = countries.slice(0, 20);
        } else {
            const members = regionMembers[state.region] || [];
            countries = countries.filter(c => members.includes(c.iso3));
            if (isGold) countries.sort((a, b) => goldTonnesLatest(b) - goldTonnesLatest(a));
        }

        // Chart
        PD.destroyChart('main');
        const canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        const ctx = canvasEl.getContext('2d');

        const datasets = countries.map((c, i) => {
            let values = seriesFor(c);
            return {
                label: c.name,
                data: values.map(v => v != null ? v : null),
                borderColor: COLORS[i % COLORS.length],
                backgroundColor: 'transparent',
                borderWidth: 2, fill: false, pointRadius: 0, pointHitRadius: 8, tension: 0.3,
                spanGaps: true,
            };
        });

        PD.setChart('main', new Chart(ctx, {
            type: 'line',
            data: { labels: years, datasets },
            options: chartOptions({
                legend: true,
                tooltip: (ctx) => {
                    const val = ctx.parsed.y;
                    if (val == null) return ctx.dataset.label + ': N/A';
                    return ctx.dataset.label + ': ' + fmtVal(val);
                },
                yCallback: (val) => isTonnes ? val.toLocaleString() + ' t'
                    : isPct ? val + '%'
                    : '$' + val.toLocaleString() + 'B',
                xCallback: function(value, index) {
                    const label = years[index] || '';
                    if (label.endsWith('-01')) return label.slice(0, 4);
                    return null;
                },
                beginAtZero: true,
                maxRotation: 0,
                maxTicksLimitX: 30,
            }),
        }));

        // Table — show last 36 periods (months or years) to keep it readable
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            const maxCols = 36;
            const tableStart = Math.max(0, years.length - maxCols);
            let hdr = '<tr><th>Country</th>';
            for (let i = years.length - 1; i >= tableStart; i--) hdr += '<th>' + years[i] + '</th>';
            hdr += '</tr>';
            thead.innerHTML = hdr;

            let rows = '';
            for (const c of countries) {
                const values = seriesFor(c);
                rows += '<tr><td>' + c.name + '</td>';
                for (let i = years.length - 1; i >= tableStart; i--) {
                    const v = values[i];
                    rows += v == null ? '<td>\u2014</td>' : '<td>' + fmtVal(v) + '</td>';
                }
                rows += '</tr>';
            }
            tbody.innerHTML = rows;
        }

        // Meta
        const metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            const meta = data.meta || {};
            const parts = [];
            // For any gold view, lead with the World Gold Council / IMF
            // attribution (the direct gold series), then the reserves source.
            if (isGold && meta.gold_attribution) parts.push(meta.gold_attribution);
            if (meta.source) parts.push(meta.source);
            if (meta.frequency) parts.push(meta.frequency);
            if (meta.year_range) parts.push(meta.year_range);
            parts.push(countries.length + ' countries shown');
            if (meta.country_count) parts.push(meta.country_count + ' total');
            metaEl.textContent = parts.join(' \u00b7 ');
        }

        // Summary not needed for COFER
        const summary = document.getElementById('panel-summary');
        if (summary) summary.innerHTML = '';
    }

    // ══════════════════════════════════════════════════════
    // GOLD vs US-TREASURYS CROSSOVER (Sløk / Crescat)
    // ══════════════════════════════════════════════════════

    function renderGoldTreasuryCrossover() {
        const url = '/api/cofer/gold-treasury';
        const data = PD.getCached(url);
        if (!data) {
            fetchData(url, () => {
                if (state.reserveType === 'crossover') renderGoldTreasuryCrossover();
            });
            return;
        }

        const periods = data.periods || [];
        const meta = data.meta || {};
        const goldColor = Theme.c('series-gold');     // gold
        const treColor = Theme.c('series-treasury');      // treasury (Apollo-ish blue)

        if (meta.error || periods.length < 2) {
            const loadEl = document.getElementById('panel-loading');
            if (loadEl) loadEl.style.display = 'none';
            const metaEl = document.getElementById('panel-meta');
            if (metaEl) {
                metaEl.innerHTML = '<div style="padding:24px;text-align:center;color:var(--amber);">'
                    + 'Crossover data unavailable' + (meta.error ? ': ' + meta.error : '')
                    + '<div style="color:var(--ink-4);font-size:12px;margin-top:6px;">'
                    + 'Needs a FRED_API_KEY on the server for the gold-price + Treasury series.</div></div>';
            }
            PD.destroyChart('main');
            return;
        }

        PD.destroyChart('main');
        const canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        const ctx = canvasEl.getContext('2d');

        const datasets = [
            {
                label: meta.gold_label || 'Gold',
                data: (data.gold_share || []).map(v => v != null ? v : null),
                borderColor: goldColor, backgroundColor: 'transparent',
                borderWidth: 2.5, fill: false, pointRadius: 0, pointHitRadius: 8,
                tension: 0.3, spanGaps: true,
            },
            {
                label: meta.treasury_label || 'US Treasurys (foreign-held)',
                data: (data.treasury_share || []).map(v => v != null ? v : null),
                borderColor: treColor, backgroundColor: 'transparent',
                borderWidth: 2.5, fill: false, pointRadius: 0, pointHitRadius: 8,
                tension: 0.3, spanGaps: true,
            },
        ];

        PD.setChart('main', new Chart(ctx, {
            type: 'line',
            data: { labels: periods, datasets },
            options: chartOptions({
                legend: true,
                tooltip: (c) => {
                    const v = c.parsed.y;
                    return c.dataset.label + ': ' + (v == null ? 'N/A' : v.toFixed(1) + '%');
                },
                yCallback: (v) => v + '%',
                xCallback: function (value, index) {
                    const label = periods[index] || '';
                    if (label.endsWith('-01')) return label.slice(0, 4);
                    return null;
                },
                beginAtZero: true,
                maxTicksLimitX: 30,
            }),
        }));

        // Takeaway title + crossover callout + source, in the meta strip.
        const metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            const g = meta.latest_gold_share, t = meta.latest_treasury_share;
            const bits = [];
            if (g != null && t != null) {
                bits.push('Gold ' + g.toFixed(1) + '% vs Treasurys ' + t.toFixed(1) + '%');
            }
            if (meta.crossover_period) bits.push('crossover ' + meta.crossover_period);
            if (meta.source) bits.push(meta.source);
            metaEl.innerHTML =
                '<div style="font-weight:600;color:var(--ink);margin-bottom:4px;">'
                + (meta.title || 'Gold vs US Treasurys in central-bank reserves') + '</div>'
                + '<div style="color:var(--ink-3);font-size:12px;">' + bits.join(' · ') + '</div>';
        }

        // Table: last 24 periods of the two shares.
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            const maxCols = 24;
            const start = Math.max(0, periods.length - maxCols);
            let hdr = '<tr><th>Series</th>';
            for (let i = periods.length - 1; i >= start; i--) hdr += '<th>' + periods[i] + '</th>';
            thead.innerHTML = hdr + '</tr>';
            const rowFor = (label, arr) => {
                let r = '<tr><td>' + label + '</td>';
                for (let i = periods.length - 1; i >= start; i--) {
                    const v = (arr || [])[i];
                    r += v == null ? '<td>—</td>' : '<td>' + v.toFixed(1) + '%</td>';
                }
                return r + '</tr>';
            };
            tbody.innerHTML = rowFor('Gold', data.gold_share) + rowFor('US Treasurys', data.treasury_share);
        }

        const loadEl = document.getElementById('panel-loading');
        if (loadEl) loadEl.style.display = 'none';
        const summary = document.getElementById('panel-summary');
        if (summary) summary.innerHTML = '';
    }

    // ══════════════════════════════════════════════════════
    // COFER NOWCAST RENDERER (currency composition)
    // ══════════════════════════════════════════════════════

    function renderCoferNowcast(ds) {
        const data = PD.getCached(ds.api);
        if (!data) return;

        const hist = data.historical || {};
        const nc = data.nowcast;
        const colors = data.currency_colors || {};
        const currencies = (data.metadata || {}).currencies || ['USD','EUR','JPY','GBP','CNY','AUD','CAD','CHF','Other'];
        const basePeriod = (data.metadata || {}).cofer_base_period || '';

        // Merge historical quarterly + nowcast weekly into one timeline
        const periods = [...(hist.periods || [])];
        const mergedShares = {};
        for (const ccy of currencies) {
            mergedShares[ccy] = [...(hist.shares[ccy] || [])];
        }

        if (nc && nc.dates && nc.shares) {
            for (let i = 0; i < nc.dates.length; i++) {
                periods.push(nc.dates[i]);
                for (const ccy of currencies) {
                    const vals = nc.shares[ccy] || [];
                    mergedShares[ccy].push(vals[i] != null ? vals[i] : null);
                }
            }
        }

        // Chart: stacked area of currency shares
        PD.destroyChart('main');
        const canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        const ctx = canvasEl.getContext('2d');

        const step = Math.max(1, Math.floor(periods.length / 20));
        const datasets = currencies.map(ccy => {
            const color = colors[ccy] || Theme.c('ink-3');
            const r = parseInt(color.slice(1,3),16);
            const g = parseInt(color.slice(3,5),16);
            const b = parseInt(color.slice(5,7),16);
            return {
                label: ccy,
                data: mergedShares[ccy].map(v => v != null ? v : null),
                backgroundColor: `rgba(${r},${g},${b},0.55)`,
                borderColor: color,
                borderWidth: 1,
                fill: true,
                pointRadius: 0,
                pointHitRadius: 6,
                tension: 0.15,
            };
        });

        PD.setChart('main', new Chart(ctx, {
            type: 'line',
            data: { labels: periods, datasets },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                plugins: {
                    legend: { position: 'bottom', labels: { boxWidth: 12, font: { size: 11 } } },
                    tooltip: {
                        mode: 'index', intersect: false,
                        callbacks: {
                            title: (items) => items[0] ? items[0].label : '',
                            label: (ctx) => ctx.dataset.label + ': ' + (ctx.parsed.y != null ? ctx.parsed.y.toFixed(1) + '%' : 'N/A'),
                        },
                    },
                },
                interaction: { mode: 'index', intersect: false },
                scales: {
                    x: { ticks: { callback: (v,i) => i % step === 0 ? periods[i] : '', maxRotation: 45, font: { size: 10 } } },
                    y: { stacked: true, min: 0, max: 100, title: { display: true, text: 'Share of Allocated Reserves (%)' } },
                },
            },
        }));

        // Table: latest values
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            let hdr = '<tr><th>Currency</th><th>COFER (' + basePeriod + ')</th>';
            if (nc && nc.dates) hdr += '<th>Nowcast (' + nc.dates[nc.dates.length-1] + ')</th><th>Change</th><th>90% CI</th>';
            hdr += '</tr>';
            thead.innerHTML = hdr;

            let rows = '';
            for (const ccy of currencies) {
                const histVals = hist.shares[ccy] || [];
                const coferVal = histVals[histVals.length - 1];
                rows += '<tr><td style="font-weight:600;color:' + (colors[ccy]||Theme.c('ink-5')) + '">' + ccy + '</td>';
                rows += '<td>' + (coferVal != null ? coferVal.toFixed(1) + '%' : '\u2014') + '</td>';

                if (nc && nc.shares && nc.shares[ccy]) {
                    const ncVals = nc.shares[ccy];
                    const ncVal = ncVals[ncVals.length - 1];
                    const change = (ncVal != null && coferVal != null) ? ncVal - coferVal : null;
                    const lo = nc.confidence_lower && nc.confidence_lower[ccy] ? nc.confidence_lower[ccy][ncVals.length-1] : null;
                    const hi = nc.confidence_upper && nc.confidence_upper[ccy] ? nc.confidence_upper[ccy][ncVals.length-1] : null;

                    rows += '<td>' + (ncVal != null ? ncVal.toFixed(1) + '%' : '\u2014') + '</td>';
                    rows += '<td style="color:' + (change > 0 ? Theme.c('green-text') : change < 0 ? Theme.c('red-text') : Theme.c('ink-4')) + '">' +
                            (change != null ? (change >= 0 ? '+' : '') + change.toFixed(2) + 'pp' : '\u2014') + '</td>';
                    rows += '<td>' + (lo != null && hi != null ? '[' + lo.toFixed(1) + ', ' + hi.toFixed(1) + ']' : '\u2014') + '</td>';
                }
                rows += '</tr>';
            }
            tbody.innerHTML = rows;
        }

        // Summary card
        const summary = document.getElementById('panel-summary');
        if (summary) {
            const diag = data.diagnostics || {};
            const daysSince = diag.days_since_cofer || 0;
            const baseTotal = diag.total_reserves_base_usd_bn;
            let html = '<div style="display:flex;gap:24px;flex-wrap:wrap;margin-bottom:8px">';
            html += '<div><span style="color:var(--ink-3);font-size:11px">COFER Base</span><br><strong>' + basePeriod + '</strong></div>';
            html += '<div><span style="color:var(--ink-3);font-size:11px">Days Since Release</span><br><strong>' + daysSince + '</strong></div>';
            if (baseTotal) html += '<div><span style="color:var(--ink-3);font-size:11px">Total Allocated</span><br><strong>$' + Math.round(baseTotal).toLocaleString() + 'B</strong></div>';
            html += '<div><span style="color:var(--ink-3);font-size:11px">Model</span><br><strong>ParraMacro Ferranti v' + ((data.metadata||{}).model_version||'1.0') + '</strong></div>';
            html += '</div>';
            summary.innerHTML = html;
        }

        // Meta
        const metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            const meta = data.metadata || {};
            const parts = ['Source: IMF COFER + FRED FX Rates'];
            if (meta.nowcast_through) parts.push('Nowcast through ' + meta.nowcast_through);
            parts.push('Generated ' + (meta.generated_at || '').split('T')[0]);
            metaEl.textContent = parts.join(' \u00b7 ');
        }
    }

    // ══════════════════════════════════════════════════════
    // CPI RENDERER
    // ══════════════════════════════════════════════════════

    function renderCpi(ds) {
        const subview = state.subview || 'overview';
        const isComponent = subview !== 'overview';

        if (isComponent) {
            // Need component data
            const compData = PD.getCached(ds.componentApi);
            if (!compData) {
                fetchData(ds.componentApi, () => renderCpi(ds));
                return;
            }
            renderCpiComponent(ds, compData, subview);
        } else {
            const data = PD.getCached(ds.api);
            if (!data) return;
            renderCpiOverview(ds, data);
        }
    }

    function renderCpiOverview(ds, data) {
        const isUs = ds.isUs;
        const series = data.series || {};
        const categories = data.categories || {};
        const colors = data.colors || {};
        const suffix = getTooltipSuffix(state.view, isUs);
        const yLabel = getYAxisLabel(state.view, isUs);

        // Summary cards
        renderCpiSummary(data, isUs);

        // Chart
        PD.destroyChart('main');
        const canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        const ctx = canvasEl.getContext('2d');

        const datasets = Object.entries(categories).map(([key, label]) => {
            const rawPoints = series[key] || [];
            const transformed = prepareChartData(rawPoints, state.range, state.freq, state.view, isUs);
            return {
                label: label,
                data: transformed.filter(d => d.y !== null && d.y !== undefined).map(d => ({ x: d.date, y: d.y })),
                borderColor: colors[key] || COLORS[0],
                backgroundColor: 'transparent',
                borderWidth: 2, fill: false, pointRadius: 0, pointHitRadius: 8, tension: 0.3,
            };
        });

        PD.setChart('main', new Chart(ctx, {
            type: 'line',
            data: { datasets },
            options: chartOptions({
                legend: true,
                xType: 'category',
                tooltip: (ctx) => {
                    const val = ctx.parsed.y;
                    if (val == null) return ctx.dataset.label + ': N/A';
                    return ctx.dataset.label + ': ' + val.toFixed(2) + suffix;
                },
                yCallback: (val) => yLabel === 'Index' ? val.toFixed(1) : val.toFixed(1) + '%',
            }),
        }));

        // Table
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            const transformed = {};
            Object.keys(categories).forEach(key => {
                transformed[key] = prepareChartData(series[key] || [], state.range, state.freq, state.view, isUs);
            });
            const firstKey = Object.keys(categories)[0];
            const dates = (transformed[firstKey] || []).map(p => p.date);
            const reversedDates = dates.slice().reverse();
            const isIndex = isUs && state.view === 'level';

            let hdr = '<tr><th>Date</th>';
            Object.values(categories).forEach(label => { hdr += '<th>' + label + '</th>'; });
            hdr += '</tr>';
            thead.innerHTML = hdr;

            const lookups = {};
            Object.keys(categories).forEach(key => {
                lookups[key] = {};
                (transformed[key] || []).forEach(p => { lookups[key][p.date] = p.y; });
            });

            let rows = '';
            for (const date of reversedDates) {
                rows += '<tr><td>' + date + '</td>';
                Object.keys(categories).forEach(key => {
                    const val = lookups[key][date];
                    if (val == null) rows += '<td>--</td>';
                    else if (isIndex) rows += '<td>' + val.toFixed(1) + '</td>';
                    else rows += '<td>' + val.toFixed(2) + suffix + '</td>';
                });
                rows += '</tr>';
            }
            tbody.innerHTML = rows;
        }

        // Meta
        renderCpiMeta(data, ds.isUs);
    }

    function renderCpiComponent(ds, data, key) {
        const isUs = ds.isUs;
        const series = data.series || {};
        const categories = data.categories || {};
        const colors = data.colors || {};
        const label = categories[key] || key;
        const suffix = getTooltipSuffix(state.view, isUs);
        const yLabel = getYAxisLabel(state.view, isUs);
        const color = colors[key] || COLORS[0];
        const isIndex = isUs && state.view === 'level';

        // Update title
        const titleEl = document.getElementById('panel-title');
        if (titleEl) titleEl.textContent = ds.label + ': ' + label;

        // Summary
        renderCompSummary(data, key, isUs);

        // Chart
        PD.destroyChart('main');
        const canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        const ctx = canvasEl.getContext('2d');

        const rawPoints = series[key] || [];
        const transformed = prepareChartData(rawPoints, state.range, state.freq, state.view, isUs);
        const chartData = transformed.filter(d => d.y !== null && d.y !== undefined).map(d => ({ x: d.date, y: d.y }));

        PD.setChart('main', new Chart(ctx, {
            type: 'line',
            data: {
                datasets: [{
                    label: label,
                    data: chartData,
                    borderColor: color,
                    backgroundColor: color + '1A',
                    borderWidth: 2, fill: true, pointRadius: 0, pointHitRadius: 8, tension: 0.3,
                }]
            },
            options: chartOptions({
                legend: false,
                xType: 'category',
                tooltip: (ctx) => {
                    const val = ctx.parsed.y;
                    if (val == null) return 'N/A';
                    return val.toFixed(2) + suffix;
                },
                yCallback: (val) => yLabel === 'Index' ? val.toFixed(1) : val.toFixed(1) + '%',
            }),
        }));

        // Table
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            thead.innerHTML = '<tr><th>Date</th><th>' + label + '</th></tr>';
            const reversedPts = transformed.slice().reverse();
            let rows = '';
            for (const pt of reversedPts) {
                rows += '<tr><td>' + pt.date + '</td>';
                if (pt.y == null) rows += '<td>--</td>';
                else if (isIndex) rows += '<td>' + pt.y.toFixed(1) + '</td>';
                else rows += '<td>' + pt.y.toFixed(2) + suffix + '</td>';
                rows += '</tr>';
            }
            tbody.innerHTML = rows;
        }

        // Meta
        renderCpiMeta(data, isUs, label);
    }

    function renderCpiSummary(data, isUs) {
        const container = document.getElementById('panel-summary');
        if (!container) return;

        const series = data.series || {};
        const categories = data.categories || {};
        const colors = data.colors || {};
        const suffix = getTooltipSuffix(state.view, isUs);
        const isIndex = isUs && state.view === 'level';

        let html = '';
        for (const [key, label] of Object.entries(categories)) {
            const rawPoints = series[key] || [];
            const transformed = prepareChartData(rawPoints, state.range, state.freq, state.view, isUs);
            let latest = null, prev = null;
            for (let i = transformed.length - 1; i >= 0; i--) {
                if (transformed[i].y != null) {
                    if (!latest) latest = transformed[i];
                    else if (!prev) { prev = transformed[i]; break; }
                }
            }
            if (!latest) continue;
            const val = latest.y;
            const dir = prev ? (val > prev.y ? 'up' : val < prev.y ? 'down' : 'flat') : 'flat';
            const arrow = dir === 'up' ? '&#9650;' : dir === 'down' ? '&#9660;' : '';
            const dirClass = dir === 'up' ? 'summary-up' : dir === 'down' ? 'summary-down' : '';
            const formatted = isIndex ? val.toFixed(1) : val.toFixed(2) + suffix;
            const borderColor = colors[key] || Theme.c('blue');
            html += '<div class="cpi-summary-card" style="border-top: 3px solid ' + borderColor + '">' +
                '<div class="cpi-summary-label">' + label + '</div>' +
                '<div class="cpi-summary-value ' + dirClass + '">' + formatted +
                '<span class="cpi-summary-arrow ' + dirClass + '">' + arrow + '</span></div>' +
                '<div class="cpi-summary-date">' + latest.date + '</div></div>';
        }
        container.innerHTML = html;
    }

    function renderCompSummary(data, key, isUs) {
        const container = document.getElementById('panel-summary');
        if (!container) return;

        const series = data.series || {};
        const categories = data.categories || {};
        const colors = data.colors || {};
        const suffix = getTooltipSuffix(state.view, isUs);
        const isIndex = isUs && state.view === 'level';
        const rawPoints = series[key] || [];
        const transformed = prepareChartData(rawPoints, state.range, state.freq, state.view, isUs);
        const label = categories[key] || key;
        const borderColor = colors[key] || Theme.c('blue');

        let latest = null, prev = null;
        for (let i = transformed.length - 1; i >= 0; i--) {
            if (transformed[i].y != null) {
                if (!latest) latest = transformed[i];
                else if (!prev) { prev = transformed[i]; break; }
            }
        }
        if (!latest) { container.innerHTML = ''; return; }

        const val = latest.y;
        const dir = prev ? (val > prev.y ? 'up' : val < prev.y ? 'down' : 'flat') : 'flat';
        const arrow = dir === 'up' ? '&#9650;' : dir === 'down' ? '&#9660;' : '';
        const dirClass = dir === 'up' ? 'summary-up' : dir === 'down' ? 'summary-down' : '';
        const formatted = isIndex ? val.toFixed(1) : val.toFixed(2) + suffix;

        container.innerHTML = '<div class="cpi-summary-card" style="border-top: 3px solid ' + borderColor + '">' +
            '<div class="cpi-summary-label">' + label + '</div>' +
            '<div class="cpi-summary-value ' + dirClass + '">' + formatted +
            '<span class="cpi-summary-arrow ' + dirClass + '">' + arrow + '</span></div>' +
            '<div class="cpi-summary-date">' + latest.date + '</div></div>';
    }

    function renderCpiMeta(data, isUs, componentLabel) {
        const el = document.getElementById('panel-meta');
        if (!el) return;
        const meta = data.meta || {};
        const parts = [];
        if (meta.source) parts.push(meta.source);
        if (componentLabel) parts.push(componentLabel);
        const freqLabels = { monthly: 'Monthly', quarterly: 'Quarterly', yearly: 'Yearly' };
        parts.push(freqLabels[state.freq] || 'Monthly');
        const viewLabels = {
            yoy: 'Year-over-Year',
            qoq: state.freq === 'monthly' ? 'Month-over-Month' : state.freq === 'quarterly' ? 'Quarter-over-Quarter' : 'Year-over-Year',
            level: isUs ? 'Index Level' : 'Annual Rate',
        };
        parts.push(viewLabels[state.view] || '');
        if (meta.year_range) parts.push(meta.year_range);
        el.textContent = parts.join(' \u00b7 ');
    }

    // ══════════════════════════════════════════════════════
    // FORECAST RENDERER
    // ══════════════════════════════════════════════════════

    function populateScenarioDropdown(ds) {
        const data = PD.getCached(ds.api);
        if (!data) return;
        const sel = document.getElementById('ctrl-scenario');
        if (!sel) return;
        const group = (data.groups || {})[ds.forecastGroupName];
        if (!group) return;
        const order = group.scenario_order || [];
        sel.innerHTML = '';
        // Scenarios-only dropdown (no 'All' mode): user picks exactly one
        // scenario line to display on the overview. Default is the group's
        // base scenario.
        order.forEach(sc => {
            if (sc === 'Actual') return;
            const opt = document.createElement('option');
            opt.value = sc; opt.textContent = sc;
            if (state.scenario === sc) opt.selected = true;
            sel.appendChild(opt);
        });
        // Pick a sensible fallback when the persisted state.scenario isn't
        // in this group's order (legacy 'Weighted Avg' / 'All' from
        // localStorage, or a group that uses 'Base Case' vs 'Base').
        const validValues = Array.from(sel.options).map(o => o.value);
        if (!validValues.includes(state.scenario)) {
            const baseScenario = order.find(sc => sc === 'Base Case' || sc === 'Base')
                || validValues[0] || 'Base';
            state.scenario = baseScenario;
            sel.value = baseScenario;
        }
    }

    function renderForecast(ds) {
        const data = PD.getCached(ds.api);
        if (!data) return;

        const subview = state.subview || 'overview';
        if (subview !== 'overview') {
            renderForecastCommodity(ds, data, subview);
        } else {
            renderForecastGroup(ds, data);
        }
    }

    function renderForecastGroup(ds, data) {
        const groupName = ds.forecastGroupName;
        const group = (data.groups || {})[groupName];
        if (!group) return;

        const scenario = state.scenario;
        const isAllScenarios = scenario === 'All';
        const commFreq = state.commFreq || 'quarterly';
        const commodities = group.commodities || {};
        const groupColors = group.colors || {};
        const scenarioColors = group.scenario_colors || {};
        const scenarioOrder = group.scenario_order || [];
        const timeCtx = data.time_context || {};
        const forecastLabels = timeCtx.labels || [];
        const labelTypes = timeCtx.label_types || [];

        // ── Build unified timeline: historical quarters + current year forecast ──
        const histLabelSet = new Set();
        Object.values(commodities).forEach(info => {
            (info.historical || []).forEach(h => histLabelSet.add(h.label));
        });
        const histLabels = Array.from(histLabelSet).sort((a, b) => {
            const [ya, qa] = a.split(' Q'); const [yb, qb] = b.split(' Q');
            return (parseInt(ya) * 10 + parseInt(qa)) - (parseInt(yb) * 10 + parseInt(qb));
        });

        const allQLabels = histLabels.concat(forecastLabels);
        const forecastStartIdx = histLabels.length;

        // Build per-scenario maps for each commodity: { commodityName: { scenario: { label: val } } }
        const scenariosToShow = isAllScenarios
            ? scenarioOrder.filter(sc => sc !== 'Actual')
            : [scenario];

        const commodityScenMaps = {};
        Object.entries(commodities).forEach(([name, info]) => {
            const scMaps = {};
            scenariosToShow.forEach(sc => {
                const valMap = {};
                // Historical data (same for all scenarios)
                (info.historical || []).forEach(h => { valMap[h.label] = h.avg_price; });
                // Forecast portion from this scenario
                const scenData = (info.scenarios || {})[sc] || {};
                forecastLabels.forEach(l => { if (scenData[l] != null) valMap[l] = scenData[l]; });
                scMaps[sc] = valMap;
            });
            commodityScenMaps[name] = scMaps;
        });

        // ── Helper: parse year from label ──
        function labelYear(l) {
            if (!l) return data.forecast_year || new Date().getFullYear();
            const bare = String(l).replace('*', '').trim();
            const parts = bare.split(/\s+/);
            if (parts.length === 2) {
                // "2026 Q3" (historical) → year is parts[0]
                if (/^\d{4}$/.test(parts[0])) return parseInt(parts[0], 10);
                // "Q3 2027" (forecast) → year is parts[1]
                if (/^\d{4}$/.test(parts[1])) return parseInt(parts[1], 10);
            }
            // Legacy "Q3'27" fallback
            if (bare.includes("'")) return 2000 + parseInt(bare.split("'")[1], 10);
            return data.forecast_year || new Date().getFullYear();
        }

        // ── Aggregate to yearly if needed ──
        let chartLabels, chartForecastStartIdx, chartIsForecast;
        const chartDatasets = [];

        if (commFreq === 'yearly') {
            // Aggregate quarterly data into yearly averages
            const yearSet = new Set();
            allQLabels.forEach(l => yearSet.add(labelYear(l)));
            const sortedYears = Array.from(yearSet).sort();
            const forecastYear = data.forecast_year || new Date().getFullYear();

            chartLabels = sortedYears.map(String);
            chartForecastStartIdx = sortedYears.findIndex(y => y >= forecastYear);
            if (chartForecastStartIdx < 0) chartForecastStartIdx = chartLabels.length;
            chartIsForecast = (idx) => idx >= chartForecastStartIdx;

            const commNames = Object.keys(commodities);
            commNames.forEach((name, ci) => {
                scenariosToShow.forEach((sc, si) => {
                    const valMap = commodityScenMaps[name][sc];
                    const yearAggs = {};
                    allQLabels.forEach(l => {
                        const yr = labelYear(l);
                        const v = valMap[l];
                        if (v != null) {
                            if (!yearAggs[yr]) yearAggs[yr] = [];
                            yearAggs[yr].push(v);
                        }
                    });
                    const lineColor = isAllScenarios
                        ? (scenarioColors[sc] || COLORS[si % COLORS.length])
                        : (groupColors[name] || COLORS[ci % COLORS.length]);
                    const label = isAllScenarios ? name + ' (' + sc + ')' : name;
                    chartDatasets.push({
                        label: label,
                        data: sortedYears.map(yr => {
                            const vals = yearAggs[yr];
                            return vals && vals.length > 0 ? vals.reduce((s, v) => s + v, 0) / vals.length : null;
                        }),
                        borderColor: lineColor,
                        backgroundColor: 'transparent',
                        borderWidth: 2,
                        borderDash: [],
                        fill: false, pointRadius: 3, pointHitRadius: 8,
                        pointBackgroundColor: lineColor, pointBorderColor: lineColor, tension: 0.3,
                        segment: chartForecastStartIdx > 0 ? {
                            borderDash: ctx2 => ctx2.p0DataIndex >= chartForecastStartIdx - 1 ? [4, 3] : [],
                        } : undefined,
                    });
                });
            });
        } else {
            // Quarterly mode — use allQLabels directly
            chartLabels = allQLabels;
            chartForecastStartIdx = forecastStartIdx;
            chartIsForecast = (idx) => idx >= forecastStartIdx;

            const commNames = Object.keys(commodities);
            commNames.forEach((name, ci) => {
                scenariosToShow.forEach((sc, si) => {
                    const valMap = commodityScenMaps[name][sc];
                    const lineColor = isAllScenarios
                        ? (scenarioColors[sc] || COLORS[si % COLORS.length])
                        : (groupColors[name] || COLORS[ci % COLORS.length]);
                    const label = isAllScenarios ? name + ' (' + sc + ')' : name;
                    chartDatasets.push({
                        label: label,
                        data: allQLabels.map(l => valMap[l] != null ? valMap[l] : null),
                        borderColor: lineColor,
                        backgroundColor: 'transparent',
                        borderWidth: 2,
                        borderDash: [],
                        fill: false, pointRadius: 0, pointHitRadius: 8,
                        pointBackgroundColor: lineColor, pointBorderColor: lineColor, tension: 0.3,
                        // Metals overview: Copper (~$5/lb) and Silver (~$50/oz)
                        // sit on a secondary axis so they aren't dwarfed by
                        // Gold (~$4000/oz), Aluminum (~$2600/MT), Platinum.
                        yAxisID: (groupName === 'Metals' && (name === 'Copper' || name === 'Silver'))
                            ? 'y1' : 'y',
                        segment: forecastStartIdx > 0 ? {
                            borderDash: ctx2 => ctx2.p0DataIndex >= forecastStartIdx - 1 ? [4, 3] : [],
                        } : undefined,
                    });
                });
            });
        }

        // Also tag yearly-mode datasets (built earlier) with yAxisIDs.
        if (commFreq === 'yearly') {
            chartDatasets.forEach(ds => {
                if (ds.yAxisID) return;
                const commodity = (ds.label || '').split(' (')[0];
                ds.yAxisID = (groupName === 'Metals' && (commodity === 'Copper' || commodity === 'Silver'))
                    ? 'y1' : 'y';
            });
        }

        // ── Hero KPI strip + per-commodity spot card grid ──
        renderForecastHeroCards(groupName, group, data, scenario);

        // ── Chart ──
        PD.destroyChart('main');
        const canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        const ctx = canvasEl.getContext('2d');

        PD.setChart('main', new Chart(ctx, {
            type: 'line',
            data: { labels: chartLabels, datasets: chartDatasets },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                interaction: { mode: 'index', intersect: false },
                plugins: {
                    legend: {
                        position: 'top',
                        labels: { color: Theme.c('ink-3'), font: { size: 11 }, boxWidth: 12, padding: 10, usePointStyle: true, pointStyle: 'line' }
                    },
                    tooltip: {
                        backgroundColor: Theme.c('surface-2', 0.96),
                        titleColor: Theme.c('ink-strong'),
                        bodyColor: Theme.c('ink-2'),
                        borderColor: Theme.c('ink', 0.1),
                        borderWidth: 1,
                        bodyFont: { size: 12 },
                        callbacks: {
                            label: (tooltipCtx) => {
                                const val = tooltipCtx.parsed.y;
                                if (val == null) return tooltipCtx.dataset.label + ': N/A';
                                return tooltipCtx.dataset.label + ': ' + val.toFixed(2);
                            }
                        }
                    }
                },
                scales: (() => {
                    const base = {
                        x: {
                            type: 'category',
                            ticks: {
                                color: (tickCtx) => {
                                    if (chartIsForecast(tickCtx.index)) return Theme.c('ink-4');
                                    return Theme.c('ink-3');
                                },
                                font: { size: 11 },
                                maxRotation: 45,
                                autoSkip: true,
                                maxTicksLimit: commFreq === 'yearly' ? 15 : 20,
                            },
                            grid: { color: Theme.c('ink-5', 0.3) },
                        },
                        y: {
                            type: 'linear',
                            position: 'left',
                            ticks: { color: Theme.c('ink-4'), font: { size: 10 } },
                            grid: { color: Theme.c('ink-5', 0.3) },
                            title: groupName === 'Metals'
                                ? { display: true, text: 'Gold / Platinum / Aluminum', color: Theme.c('ink-4'), font: { size: 10 } }
                                : undefined,
                        },
                    };
                    if (groupName === 'Metals') {
                        base.y1 = {
                            type: 'linear',
                            position: 'right',
                            ticks: { color: Theme.c('violet-text'), font: { size: 10 } },
                            grid: { drawOnChartArea: false },
                            title: { display: true, text: 'Copper / Silver', color: Theme.c('violet-text'), font: { size: 10 } },
                        };
                    }
                    return base;
                })(),
            },
        }));

        // ── Table: quarterly forecast values per commodity ──
        // Columns: Commodity · Unit · Spot · Q+1..Q+4 · FY current · FY next.
        // Addresses the UX ask to clearly show forecast quarters (not a
        // yearly-average rollup) and to make the forecast year explicit.
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            const activeScenarioLocal = isAllScenarios ? scenariosToShow[0] : scenario;
            const forecastOnlyLabels = forecastLabels.filter((_, i) => labelTypes[i] === 'forecast');
            const currentYear = data.forecast_year || new Date().getFullYear();
            const nextYear = currentYear + 1;

            let hdr = '<tr>'
                + '<th rowspan="2">Commodity</th>'
                + '<th rowspan="2">Unit</th>'
                + '<th rowspan="2" class="tright">Spot</th>'
                + '<th colspan="' + forecastOnlyLabels.length + '" class="tcenter col-forecast">Quarterly forecast (' + escapeHtml(activeScenarioLocal) + ')</th>'
                + '<th rowspan="2" class="tright">FY ' + currentYear + '</th>'
                + '<th rowspan="2" class="tright col-forecast">FY ' + nextYear + '</th>'
                + '</tr><tr>';
            forecastOnlyLabels.forEach(l => {
                hdr += '<th class="tright col-forecast">' + escapeHtml(l) + '</th>';
            });
            hdr += '</tr>';
            thead.innerHTML = hdr;

            let rows = '';
            const DASH = '—';
            Object.entries(commodities).forEach(([name, info]) => {
                const scenDataLocal = (info.scenarios || {})[activeScenarioLocal] || {};
                const spot = info.latest_close;
                rows += '<tr>'
                    + '<td>' + escapeHtml(name) + '</td>'
                    + '<td class="tmuted">' + escapeHtml(info.unit || '') + '</td>'
                    + '<td class="tright">' + (spot != null ? spot.toFixed(2) : DASH) + '</td>';
                forecastOnlyLabels.forEach(l => {
                    const v = scenDataLocal[l];
                    rows += '<td class="tright col-forecast">' + (v != null ? v.toFixed(2) : DASH) + '</td>';
                });
                rows += '<td class="tright">' + (scenDataLocal.FY != null ? scenDataLocal.FY.toFixed(2) : DASH) + '</td>';
                rows += '<td class="tright col-forecast">' + (scenDataLocal.FY2 != null ? scenDataLocal.FY2.toFixed(2) : DASH) + '</td>';
                rows += '</tr>';
            });
            tbody.innerHTML = rows;
        }

        // Meta / Footnote
        const metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            const meta = data.meta || {};
            const weights = group.scenario_weights || {};
            const yearEndLabels = timeCtx.year_end_labels || [];

            // Line 1: Source · Scenario · Frequency · Horizon
            const line1 = [];
            if (meta.source) line1.push(meta.source);
            line1.push(isAllScenarios ? 'All Scenarios' : scenario);
            if (!isAllScenarios && weights[scenario]) line1.push('Weight: ' + (weights[scenario] * 100).toFixed(0) + '%');
            line1.push(commFreq === 'yearly' ? 'Yearly averages' : 'Quarterly');
            const fqCount = forecastLabels.filter((_, i) => labelTypes[i] === 'forecast').length;
            line1.push(fqCount + '-quarter rolling forecast');
            if (yearEndLabels.length > 1) line1.push(yearEndLabels.join(' & '));

            // Line 2: Methodology details
            const line2 = [];
            line2.push('Absolute price targets per scenario');
            line2.push('Current quarter from live YTD data (yfinance)');
            if (meta.last_updated) line2.push('Updated ' + meta.last_updated.split('T')[0]);

            metaEl.innerHTML = '<span>' + line1.join(' · ') + '</span><br><span style="opacity:0.7">' + line2.join(' · ') + '</span>';
        }

        // Hide history section (unified into main chart)
        const histSection = document.getElementById('panel-history-section');
        if (histSection) histSection.style.display = 'none';
    }

    // Convert a forecast/history label to the consensus key "Q4_2026" used in
    // data/consensus.yaml. Accepts either "2026 Q4" (historical format) or
    // "Q4 2026" (forecast label format).
    function labelToConsensusKey(label) {
        if (!label) return null;
        const parts = String(label).replace('*', '').trim().split(/\s+/);
        if (parts.length !== 2) return null;
        if (parts[0].startsWith('Q') && /^\d{4}$/.test(parts[1])) {
            return parts[0] + '_' + parts[1];       // "Q4 2026" → "Q4_2026"
        }
        if (parts[1].startsWith('Q') && /^\d{4}$/.test(parts[0])) {
            return parts[1] + '_' + parts[0];       // "2026 Q4" → "Q4_2026"
        }
        return null;
    }

    // Build a {quarterLabel: medianForecast} map across all consensus banks
    // for one commodity. Returns the median across banks for each forecast
    // quarter the frontend displays.
    function consensusMedianByLabel(consensusList, forecastLabels) {
        const result = {};
        if (!Array.isArray(consensusList) || consensusList.length === 0) return result;
        forecastLabels.forEach(label => {
            const key = labelToConsensusKey(label);
            if (!key) return;
            const values = [];
            consensusList.forEach(entry => {
                const q = (entry && entry.quarters) || {};
                const v = q[key];
                if (typeof v === 'number' && Number.isFinite(v)) values.push(v);
            });
            if (values.length > 0) {
                values.sort((a, b) => a - b);
                const mid = Math.floor(values.length / 2);
                result[label] = values.length % 2 === 1
                    ? values[mid]
                    : (values[mid - 1] + values[mid]) / 2;
            }
        });
        return result;
    }

    // Draw a tiny sparkline from an array of points onto a canvas; dashed
    // segment for the forecast portion.
    function renderMiniSparkline(canvas, points, color, forecastStartIdx) {
        if (!canvas || !Array.isArray(points) || points.length === 0) return;
        const ctx = canvas.getContext('2d');
        const W = canvas.width;
        const H = canvas.height;
        ctx.clearRect(0, 0, W, H);

        const vals = points.filter(p => p != null && Number.isFinite(p));
        if (vals.length < 2) return;
        const min = Math.min.apply(null, vals);
        const max = Math.max.apply(null, vals);
        const span = Math.max(max - min, 1e-6);

        const n = points.length;
        const pad = 2;
        const innerW = W - pad * 2;
        const innerH = H - pad * 2;

        function x(i) { return pad + (i * innerW) / Math.max(1, n - 1); }
        function y(v) { return pad + innerH - ((v - min) / span) * innerH; }

        // Area fill (forecast portion only)
        ctx.globalAlpha = 0.15;
        ctx.fillStyle = color;
        ctx.beginPath();
        let moved = false;
        for (let i = 0; i < n; i++) {
            const v = points[i];
            if (v == null) continue;
            if (!moved) { ctx.moveTo(x(i), y(v)); moved = true; }
            else ctx.lineTo(x(i), y(v));
        }
        ctx.lineTo(x(n - 1), H - pad);
        ctx.lineTo(x(0), H - pad);
        ctx.closePath();
        ctx.fill();
        ctx.globalAlpha = 1;

        // Lines: solid for history, dashed for forecast
        ctx.strokeStyle = color;
        ctx.lineWidth = 1.5;
        ctx.lineJoin = 'round';

        // Solid portion
        ctx.setLineDash([]);
        ctx.beginPath();
        moved = false;
        for (let i = 0; i < Math.min(n, forecastStartIdx + 1); i++) {
            const v = points[i];
            if (v == null) continue;
            if (!moved) { ctx.moveTo(x(i), y(v)); moved = true; }
            else ctx.lineTo(x(i), y(v));
        }
        ctx.stroke();

        // Dashed portion
        ctx.setLineDash([3, 2]);
        ctx.beginPath();
        moved = false;
        for (let i = Math.max(0, forecastStartIdx); i < n; i++) {
            const v = points[i];
            if (v == null) continue;
            if (!moved) { ctx.moveTo(x(i), y(v)); moved = true; }
            else ctx.lineTo(x(i), y(v));
        }
        ctx.stroke();
        ctx.setLineDash([]);

        // Dot at the last historical point
        if (forecastStartIdx > 0 && points[forecastStartIdx - 1] != null) {
            ctx.fillStyle = color;
            ctx.beginPath();
            ctx.arc(x(forecastStartIdx - 1), y(points[forecastStartIdx - 1]), 2, 0, Math.PI * 2);
            ctx.fill();
        }
    }

    // Render hero KPI strip + per-commodity spot card grid above the group
    // chart. Mounts into #panel-summary.
    function renderForecastHeroCards(groupName, group, data, scenario) {
        const summary = document.getElementById('panel-summary');
        if (!summary) return;

        const commodities = group.commodities || {};
        const groupColors = group.colors || {};
        const scenarioOrder = group.scenario_order || [];
        const baseScenario = scenarioOrder.find(sc => sc === 'Base Case' || sc === 'Base')
            || scenarioOrder[1] || scenarioOrder[0];
        const activeScenario = scenario && scenario !== 'All'
            ? scenario
            : baseScenario;

        const timeCtx = data.time_context || {};
        const forecastLabels = timeCtx.labels || [];
        const labelTypes = timeCtx.label_types || [];
        // Future-quarter labels (what we'd call Q+1..Q+N).
        const horizonLabels = forecastLabels.filter((_, i) => labelTypes[i] === 'forecast');
        const firstHorizon = horizonLabels[0];

        const meta = data.meta || {};
        const sourceCounts = meta.forecast_sources || {};
        const modelCount = sourceCounts.model || 0;
        const hardcodedCount = sourceCounts.hardcoded || 0;
        const totalCount = modelCount + hardcodedCount;

        // Collect per-commodity deltas vs consensus for the first horizon
        const perCommodityDeltas = [];
        Object.entries(commodities).forEach(([name, info]) => {
            const scenData = (info.scenarios || {})[activeScenario] || {};
            const ours = firstHorizon ? scenData[firstHorizon] : null;
            const medianMap = consensusMedianByLabel(info.consensus || [], horizonLabels);
            const theirs = firstHorizon ? medianMap[firstHorizon] : null;
            if (ours != null && theirs != null) {
                perCommodityDeltas.push({
                    name,
                    ours,
                    theirs,
                    deltaPct: ((ours - theirs) / Math.abs(theirs)) * 100,
                });
            }
        });

        let avgDeltaPct = null;
        if (perCommodityDeltas.length > 0) {
            avgDeltaPct = perCommodityDeltas.reduce((s, d) => s + d.deltaPct, 0) / perCommodityDeltas.length;
        }

        // Latest spot refresh — prefer meta.last_updated.
        let refreshedShort = '';
        if (meta.last_updated) {
            try {
                const d = new Date(meta.last_updated);
                refreshedShort = d.toISOString().slice(5, 10).replace('-', '/');
            } catch (_) { refreshedShort = meta.last_updated.slice(5, 10); }
        }

        // ── Build KPI strip ──
        const kpiTiles = [];
        kpiTiles.push({
            label: 'Commodities',
            value: String(Object.keys(commodities).length),
            sub: totalCount > 0 ? modelCount + ' modelled' : '',
        });
        kpiTiles.push({
            label: 'Active scenario',
            value: activeScenario || '—',
            sub: group.scenario_weights && group.scenario_weights[activeScenario]
                ? (group.scenario_weights[activeScenario] * 100).toFixed(0) + '% weight'
                : '',
        });
        if (firstHorizon) {
            kpiTiles.push({
                label: 'Horizon',
                value: firstHorizon.replace(' Q', ' Q') + ' → ' + (horizonLabels[horizonLabels.length - 1] || ''),
                sub: horizonLabels.length + '-quarter rolling',
            });
        }
        if (avgDeltaPct != null) {
            const deltaSign = avgDeltaPct >= 0 ? '+' : '';
            const deltaClass = Math.abs(avgDeltaPct) < 2 ? 'delta-neutral'
                : (avgDeltaPct > 0 ? 'delta-up' : 'delta-down');
            kpiTiles.push({
                label: 'Avg Δ vs consensus (' + (firstHorizon || '') + ')',
                value: deltaSign + avgDeltaPct.toFixed(1) + '%',
                sub: perCommodityDeltas.length + ' with consensus',
                valueClass: deltaClass,
            });
        } else if (refreshedShort) {
            kpiTiles.push({
                label: 'Last refresh',
                value: refreshedShort,
                sub: 'daily 24h cache',
            });
        }

        let kpiHtml = '<div class="forecast-kpi-strip">';
        kpiTiles.forEach(t => {
            kpiHtml += '<div class="forecast-kpi-tile">'
                + '<div class="forecast-kpi-label">' + escapeHtml(t.label) + '</div>'
                + '<div class="forecast-kpi-value ' + (t.valueClass || '') + '">' + escapeHtml(t.value) + '</div>'
                + (t.sub ? '<div class="forecast-kpi-sub">' + escapeHtml(t.sub) + '</div>' : '')
                + '</div>';
        });
        kpiHtml += '</div>';

        // ── Build spot card grid ──
        let cardsHtml = '<div class="forecast-spot-grid">';
        Object.entries(commodities).forEach(([name, info]) => {
            const color = groupColors[name] || Theme.c('accent');
            const spot = info.latest_close;
            const unit = info.unit || '';
            const scenData = (info.scenarios || {})[activeScenario] || {};

            // Build spark points: last 4 historical quarters + 4 forecast horizons
            const hist = (info.historical || []).slice(-4);
            const sparkPoints = hist.map(h => h.avg_price);
            const forecastStartIdx = sparkPoints.length;
            horizonLabels.forEach(l => {
                const v = scenData[l];
                sparkPoints.push(typeof v === 'number' ? v : null);
            });

            // Compute Q+1 forecast and delta vs consensus
            const ours = firstHorizon ? scenData[firstHorizon] : null;
            const medianMap = consensusMedianByLabel(info.consensus || [], horizonLabels);
            const theirs = firstHorizon ? medianMap[firstHorizon] : null;

            let badgeHtml = '';
            if (ours != null && theirs != null) {
                const deltaPct = ((ours - theirs) / Math.abs(theirs)) * 100;
                const sign = deltaPct >= 0 ? '+' : '';
                const cls = Math.abs(deltaPct) < 2 ? 'delta-neutral'
                    : (deltaPct > 0 ? 'delta-up' : 'delta-down');
                badgeHtml = '<div class="spot-card-badge ' + cls + '" title="Us vs consensus median at ' + escapeHtml(firstHorizon) + '">'
                    + sign + deltaPct.toFixed(1) + '% vs Street'
                    + '</div>';
            } else if (info.consensus && info.consensus.length === 0) {
                badgeHtml = '<div class="spot-card-badge delta-missing">No consensus</div>';
            }

            const subviewId = ds_subview_id(name);
            const groupId = state.datasetId || '';
            const linkAttr = groupId
                ? ' data-forecast-link="' + escapeHtml(groupId) + '|' + escapeHtml(subviewId) + '"'
                : '';

            const forecastStr = ours != null ? ours.toFixed(2) : '—';
            const horizonStr = firstHorizon || '';

            cardsHtml += '<div class="forecast-spot-card"' + linkAttr + ' role="button" tabindex="0">'
                + '<div class="spot-card-header">'
                +   '<div class="spot-card-name">'
                +     '<span class="spot-card-swatch" style="background:' + color + '"></span>'
                +     escapeHtml(name)
                +   '</div>'
                +   badgeHtml
                + '</div>'
                + '<div class="spot-card-price">'
                +   '<span class="spot-card-price-val">' + (spot != null ? spot.toFixed(2) : '—') + '</span>'
                +   '<span class="spot-card-price-unit">' + escapeHtml(unit) + '</span>'
                + '</div>'
                + '<canvas class="spot-card-spark" width="200" height="40" data-spark="' + escapeHtml(name) + '"></canvas>'
                + '<div class="spot-card-forecast">'
                +   '<span class="spot-card-forecast-label">' + escapeHtml(horizonStr) + ' ' + escapeHtml(activeScenario) + '</span>'
                +   '<span class="spot-card-forecast-val">' + forecastStr + '</span>'
                + '</div>'
                + '</div>';
        });
        cardsHtml += '</div>';

        // ── "Us vs Street" divergence table ──
        // For each commodity, show our forecast (active scenario) vs consensus
        // median across all horizon labels. Only commodities with at least
        // one consensus entry are included.
        let vsStreetHtml = '';
        const commodityRows = Object.entries(commodities).map(([name, info]) => {
            const scenData = (info.scenarios || {})[activeScenario] || {};
            const medianMap = consensusMedianByLabel(info.consensus || [], horizonLabels);
            const nBanks = (info.consensus || []).length;
            if (nBanks === 0 || Object.keys(medianMap).length === 0) return null;
            return { name, info, scenData, medianMap, nBanks };
        }).filter(Boolean);

        if (commodityRows.length > 0) {
            vsStreetHtml = '<div class="forecast-vs-street">'
                + '<div class="forecast-vs-street-header">'
                +   '<h3 class="forecast-vs-street-title">Us vs Street</h3>'
                +   '<span class="forecast-vs-street-sub">' + escapeHtml(activeScenario) + ' forecast vs median of ' + commodityRows.length + ' banks per commodity</span>'
                + '</div>'
                + '<div class="forecast-vs-street-table-wrap">'
                + '<table class="forecast-vs-street-table"><thead><tr>'
                +   '<th>Commodity</th>'
                +   '<th>Unit</th>'
                +   '<th class="tcenter">Banks</th>';
            horizonLabels.forEach(l => {
                vsStreetHtml += '<th colspan="3" class="tcenter">' + escapeHtml(l) + '</th>';
            });
            vsStreetHtml += '</tr><tr class="forecast-vs-street-subheader">'
                +   '<th></th><th></th><th></th>';
            horizonLabels.forEach(() => {
                vsStreetHtml += '<th class="tright">Us</th><th class="tright">Street</th><th class="tright">Δ%</th>';
            });
            vsStreetHtml += '</tr></thead><tbody>';
            commodityRows.forEach(({ name, info, scenData, medianMap, nBanks }) => {
                vsStreetHtml += '<tr>'
                    + '<td><span class="spot-card-swatch" style="background:' + (groupColors[name] || Theme.c('accent')) + '"></span>' + escapeHtml(name) + '</td>'
                    + '<td class="tmuted">' + escapeHtml(info.unit || '') + '</td>'
                    + '<td class="tcenter tmuted">' + nBanks + '</td>';
                horizonLabels.forEach(l => {
                    const ours = scenData[l];
                    const theirs = medianMap[l];
                    if (ours != null && theirs != null) {
                        const pct = ((ours - theirs) / Math.abs(theirs)) * 100;
                        const cls = Math.abs(pct) < 2 ? 'delta-neutral'
                            : (pct > 0 ? 'delta-up' : 'delta-down');
                        const sign = pct >= 0 ? '+' : '';
                        vsStreetHtml += '<td class="tright">' + ours.toFixed(2) + '</td>'
                            + '<td class="tright">' + theirs.toFixed(2) + '</td>'
                            + '<td class="tright vs-street-delta ' + cls + '">' + sign + pct.toFixed(1) + '%</td>';
                    } else {
                        vsStreetHtml += '<td class="tright">' + (ours != null ? ours.toFixed(2) : '—') + '</td>'
                            + '<td class="tright tmuted">' + (theirs != null ? theirs.toFixed(2) : '—') + '</td>'
                            + '<td class="tright tmuted">—</td>';
                    }
                });
                vsStreetHtml += '</tr>';
            });
            vsStreetHtml += '</tbody></table></div></div>';
        }

        summary.innerHTML = kpiHtml + cardsHtml + vsStreetHtml;

        // Render sparklines after mount (canvas elements exist now)
        Object.entries(commodities).forEach(([name, info]) => {
            const canvas = summary.querySelector('canvas[data-spark="' + CSS.escape(name) + '"]');
            if (!canvas) return;
            const color = groupColors[name] || Theme.c('accent');
            const scenData = (info.scenarios || {})[activeScenario] || {};
            const hist = (info.historical || []).slice(-4);
            const points = hist.map(h => h.avg_price);
            const forecastStartIdx = points.length;
            horizonLabels.forEach(l => {
                const v = scenData[l];
                points.push(typeof v === 'number' ? v : null);
            });
            renderMiniSparkline(canvas, points, color, forecastStartIdx);
        });

        // Click handler — jump to single-commodity subview
        summary.querySelectorAll('.forecast-spot-card').forEach(card => {
            const link = card.getAttribute('data-forecast-link');
            if (!link) return;
            const [groupId, subview] = link.split('|');
            const activate = () => {
                if (typeof window.PD !== 'undefined' && typeof window.PD.activateDataset === 'function') {
                    window.PD.activateDataset(groupId, subview);
                } else {
                    state.subview = subview;
                    // Fallback: full re-render by clicking the tab if present.
                    const tab = document.querySelector('.dataset-tab[data-subview="' + CSS.escape(subview) + '"]');
                    if (tab) tab.click();
                }
            };
            card.addEventListener('click', activate);
            card.addEventListener('keydown', e => {
                if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); activate(); }
            });
        });
    }

    // Minimal HTML escape for user-safe text injection.
    function escapeHtml(s) {
        return String(s == null ? '' : s)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    // Derive a tab/subview id from a commodity name — matches the id scheme
    // used in data-catalog for forecast subviews.
    function ds_subview_id(commodityName) {
        return String(commodityName)
            .toLowerCase()
            .replace(/[^a-z0-9]+/g, '-')
            .replace(/^-+|-+$/g, '');
    }

    function renderForecastCommodity(ds, data, commodityName) {
        const groupName = ds.forecastGroupName;
        const group = (data.groups || {})[groupName];
        if (!group) return;

        const info = (group.commodities || {})[commodityName];
        if (!info) return;

        const scenarios = info.scenarios || {};
        const scenarioColors = group.scenario_colors || {};
        const scenarioLabels = group.scenario_labels || {};
        const scenarioOrder = group.scenario_order || ['Actual', 'Base Case', 'Severe Case', 'Worst Case'];
        const timeCtx = data.time_context || {};
        const forecastLabels = timeCtx.labels || [];
        const labelTypes = timeCtx.label_types || [];
        const yearEndLabel = timeCtx.year_end_label || 'FY Avg';
        const yearEndLabels = timeCtx.year_end_labels || [yearEndLabel];
        const fyKeys = ['FY'].concat(yearEndLabels.slice(1).map((_, i) => 'FY' + (i + 2)));
        const forecastYear = data.forecast_year || new Date().getFullYear();

        // ── Build unified timeline: historical + current year scenarios ──
        const historical = info.historical || [];
        const histLabels = historical.map(h => h.label);
        const histMap = {};
        historical.forEach(h => { histMap[h.label] = h.avg_price; });

        const allLabels = histLabels.concat(forecastLabels);
        const forecastStartIdx = histLabels.length;

        // Update title
        const titleEl = document.getElementById('panel-title');
        if (titleEl) titleEl.textContent = commodityName + ' \u2014 Scenario Forecast';

        // Methodology button — opens the per-commodity white paper modal
        const summary = document.getElementById('panel-summary');
        if (summary) {
            summary.innerHTML =
                '<div class="forecast-cta-row">' +
                  '<button class="methodology-btn" onclick="window.openMethodology(\'' +
                    commodityName.replace(/'/g, "\\'") +
                  '\')">View methodology →</button>' +
                  '<button class="scenario-btn" onclick="window.toggleScenarioPanel(\'' +
                    commodityName.replace(/'/g, "\\'") +
                  '\')">Build scenario →</button>' +
                '</div>' +
                '<div id="panel-scenario-container"></div>';
        }

        // ── Chart ──
        PD.destroyChart('main');
        const canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        const ctx = canvasEl.getContext('2d');

        const baseScenario = scenarioOrder.find(sc => sc === 'Base Case' || sc === 'Base') || scenarioOrder[1];

        // Build one "History" line + scenario fan lines
        const datasets = [];

        // Historical line (single line covering the historical portion)
        if (histLabels.length > 0) {
            datasets.push({
                label: 'Historical',
                data: allLabels.map((l, i) => i < forecastStartIdx ? (histMap[l] != null ? histMap[l] : null) : null),
                borderColor: Theme.c('ink-3'),
                backgroundColor: '#94a3b81A',
                borderWidth: 2, fill: true, pointRadius: 0, pointHitRadius: 8,
                pointBackgroundColor: Theme.c('ink-3'), pointBorderColor: Theme.c('ink-3'), tension: 0.3,
            });
        }

        // ── Fan chart band: filled area between extreme scenarios ──
        // For Oil & Gas (directional: Base/Severe/Worst) fill between Base
        // and Worst. For Agri/Metals (symmetric Bear/Base/Bull) fill between
        // Bear and Bull. Rendered as two near-invisible lines with the upper
        // one filling to the lower one.
        const scenarioKeys = scenarioOrder.filter(sc => scenarios[sc] && sc !== 'Actual');
        let lowBandScenario = null, highBandScenario = null;
        if (scenarioKeys.length >= 2) {
            // Compute mean of each scenario's forecast values to find the
            // lowest / highest envelope — robust to naming conventions.
            const scenMeans = scenarioKeys.map(sc => {
                const vals = forecastLabels
                    .map(l => scenarios[sc][l])
                    .filter(v => typeof v === 'number' && Number.isFinite(v));
                const m = vals.length ? vals.reduce((s, v) => s + v, 0) / vals.length : null;
                return { sc, m };
            }).filter(x => x.m != null);
            if (scenMeans.length >= 2) {
                scenMeans.sort((a, b) => a.m - b.m);
                lowBandScenario = scenMeans[0].sc;
                highBandScenario = scenMeans[scenMeans.length - 1].sc;
            }
        }

        if (lowBandScenario && highBandScenario && lowBandScenario !== highBandScenario) {
            const bandColor = Theme.c('accent') || '#60a5fa';
            const lowData = allLabels.map((l, i) => {
                if (i < forecastStartIdx) {
                    return i === forecastStartIdx - 1 && histMap[l] != null ? histMap[l] : null;
                }
                const fl = forecastLabels[i - forecastStartIdx];
                const v = scenarios[lowBandScenario][fl];
                return typeof v === 'number' ? v : null;
            });
            const highData = allLabels.map((l, i) => {
                if (i < forecastStartIdx) {
                    return i === forecastStartIdx - 1 && histMap[l] != null ? histMap[l] : null;
                }
                const fl = forecastLabels[i - forecastStartIdx];
                const v = scenarios[highBandScenario][fl];
                return typeof v === 'number' ? v : null;
            });

            // Lower boundary — invisible line, no fill
            datasets.push({
                label: lowBandScenario + ' (band low)',
                data: lowData,
                borderColor: 'rgba(0,0,0,0)',
                backgroundColor: 'rgba(0,0,0,0)',
                borderWidth: 0,
                pointRadius: 0,
                pointHitRadius: 0,
                tension: 0.3,
                spanGaps: true,
                fill: false,
                order: 10,
                _bandBoundary: true,
            });
            // Upper boundary — invisible line filled to previous dataset
            datasets.push({
                label: 'Scenario band',
                data: highData,
                borderColor: 'rgba(0,0,0,0)',
                backgroundColor: bandColor + '22',
                borderWidth: 0,
                pointRadius: 0,
                pointHitRadius: 0,
                tension: 0.3,
                spanGaps: true,
                fill: '-1',
                order: 9,
                _bandBoundary: true,
            });
        }

        // Scenario lines (covering the forecast portion, connecting from last historical point)
        scenarioOrder
            .filter(sc => scenarios[sc] && sc !== 'Actual')
            .forEach(sc => {
                const scenData = scenarios[sc];
                const color = scenarioColors[sc] || Theme.c('ink-3');
                const isDashed = false;
                const isBase = sc === baseScenario;

                // Build data array: null for historical, then scenario values
                // But connect to the last historical point for continuity
                const lineData = allLabels.map((l, i) => {
                    if (i < forecastStartIdx) {
                        // Show the last historical point as the starting anchor
                        if (i === forecastStartIdx - 1 && histMap[l] != null) return histMap[l];
                        return null;
                    }
                    return scenData[forecastLabels[i - forecastStartIdx]] != null ? scenData[forecastLabels[i - forecastStartIdx]] : null;
                });

                datasets.push({
                    label: sc,
                    data: lineData,
                    borderColor: color,
                    backgroundColor: isBase ? color + '1A' : 'transparent',
                    borderWidth: 2,
                    borderDash: isDashed ? [6, 3] : [],
                    fill: false, pointRadius: 4, pointHitRadius: 8,
                    pointBackgroundColor: color, pointBorderColor: color, tension: 0.3,
                    spanGaps: true,
                });
            });

        // ── Consensus overlay: median line + per-bank dots ──
        const consensus = Array.isArray(info.consensus) ? info.consensus : [];
        const horizonLabels = forecastLabels.filter((_, i) => labelTypes[i] === 'forecast');
        if (consensus.length > 0 && horizonLabels.length > 0) {
            // Per-horizon {bankSource: price} and median series
            const medianMap = consensusMedianByLabel(consensus, horizonLabels);
            const hasMedian = Object.keys(medianMap).length > 0;

            if (hasMedian) {
                // Median line across horizon labels (null elsewhere)
                const medianData = allLabels.map((l, i) => {
                    if (i < forecastStartIdx) return null;
                    const fl = forecastLabels[i - forecastStartIdx];
                    const v = medianMap[fl];
                    return typeof v === 'number' ? v : null;
                });
                datasets.push({
                    label: 'Consensus median',
                    data: medianData,
                    borderColor: Theme.c('ink-2') || '#cbd5e1',
                    backgroundColor: 'transparent',
                    borderWidth: 2,
                    borderDash: [2, 2],
                    pointRadius: 3,
                    pointHitRadius: 8,
                    pointStyle: 'rectRot',
                    pointBackgroundColor: Theme.c('ink-2') || '#cbd5e1',
                    pointBorderColor: Theme.c('ink-2') || '#cbd5e1',
                    fill: false,
                    tension: 0,
                    spanGaps: true,
                    order: 5,
                });

                // Per-bank scatter: one dataset per bank; dots only.
                // Keep the consensus list small (< ~12 banks) so legend doesn't
                // explode — colour-cycle through COLORS when more.
                const bankPalette = ['#64748b', '#94a3b8', '#78716c', '#a78bfa', '#38bdf8',
                                     '#fb7185', '#facc15', '#4ade80', '#fb923c', '#e879f9'];
                consensus.forEach((entry, bi) => {
                    const src = entry && entry.source ? entry.source : 'Bank';
                    const dotColor = bankPalette[bi % bankPalette.length];
                    const dotData = allLabels.map((l, i) => {
                        if (i < forecastStartIdx) return null;
                        const fl = forecastLabels[i - forecastStartIdx];
                        const key = labelToConsensusKey(fl);
                        const v = entry.quarters && key ? entry.quarters[key] : null;
                        return typeof v === 'number' && Number.isFinite(v) ? v : null;
                    });
                    const hasPoint = dotData.some(v => v != null);
                    if (!hasPoint) return;
                    datasets.push({
                        label: src,
                        data: dotData,
                        borderColor: 'rgba(0,0,0,0)',
                        backgroundColor: dotColor,
                        borderWidth: 0,
                        pointRadius: 4,
                        pointHoverRadius: 6,
                        pointHitRadius: 8,
                        pointStyle: 'circle',
                        pointBackgroundColor: dotColor,
                        pointBorderColor: Theme.c('surface-2') || '#1f2937',
                        pointBorderWidth: 1,
                        showLine: false,
                        fill: false,
                        tension: 0,
                        spanGaps: true,
                        _consensusBank: true,
                        order: 3,
                    });
                });
            }
        }

        const unit = info.unit || '';

        PD.setChart('main', new Chart(ctx, {
            type: 'line',
            data: { labels: allLabels, datasets },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                interaction: { mode: 'index', intersect: false },
                plugins: {
                    legend: {
                        position: 'top',
                        labels: {
                            color: Theme.c('ink-3'), font: { size: 11 }, boxWidth: 12, padding: 10,
                            usePointStyle: true, pointStyle: 'line',
                            filter: (legendItem, chartData) => {
                                const ds = chartData.datasets[legendItem.datasetIndex];
                                return !ds._bandBoundary && !ds._consensusBank;
                            },
                        }
                    },
                    tooltip: {
                        backgroundColor: Theme.c('surface-2', 0.96),
                        titleColor: Theme.c('ink-strong'),
                        bodyColor: Theme.c('ink-2'),
                        borderColor: Theme.c('ink', 0.1),
                        borderWidth: 1,
                        bodyFont: { size: 12 },
                        filter: (tooltipItem) => !tooltipItem.dataset._bandBoundary,
                        callbacks: {
                            label: (tooltipCtx) => {
                                const val = tooltipCtx.parsed.y;
                                if (val == null) return tooltipCtx.dataset.label + ': N/A';
                                return tooltipCtx.dataset.label + ': ' + val.toFixed(2) + ' ' + unit;
                            }
                        }
                    }
                },
                scales: {
                    x: {
                        type: 'category',
                        ticks: {
                            color: (tickCtx) => {
                                if (tickCtx.index >= forecastStartIdx) {
                                    const fIdx = tickCtx.index - forecastStartIdx;
                                    if (labelTypes[fIdx] === 'current_q') return Theme.c('amber');
                                    if (labelTypes[fIdx] === 'forecast') return Theme.c('ink-4');
                                }
                                return Theme.c('ink-3');
                            },
                            font: { size: 11 },
                            maxRotation: 45,
                            autoSkip: true,
                            maxTicksLimit: 20,
                        },
                        grid: { color: Theme.c('ink-5', 0.3) },
                    },
                    y: {
                        ticks: { color: Theme.c('ink-4'), font: { size: 10 } },
                        grid: { color: Theme.c('ink-5', 0.3) },
                    }
                }
            },
        }));

        // ── Table: scenarios × forecast labels (keep existing format) ──
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            let hdr = '<tr><th>Scenario</th>';
            forecastLabels.forEach((l, i) => {
                const cls = labelTypes[i] === 'forecast' ? ' class="col-forecast"' : labelTypes[i] === 'current_q' ? ' class="col-current"' : ' class="col-actual"';
                hdr += '<th' + cls + '>' + l + '</th>';
            });
            yearEndLabels.forEach(lbl => { hdr += '<th>' + lbl + '</th>'; });
            hdr += '</tr>';
            thead.innerHTML = hdr;

            let rows = '';
            scenarioOrder.forEach(sc => {
                const scenData = scenarios[sc];
                if (!scenData) return;
                const color = scenarioColors[sc] || Theme.c('ink-3');
                rows += '<tr><td><span style="display:inline-block;width:8px;height:8px;border-radius:50%;background:' + color + ';margin-right:6px;"></span>' + sc + '</td>';
                forecastLabels.forEach((l, i) => {
                    const v = scenData[l];
                    const cls = labelTypes[i] === 'forecast' ? ' class="col-forecast"' : labelTypes[i] === 'current_q' ? ' class="col-current"' : ' class="col-actual"';
                    rows += v != null ? '<td' + cls + '>' + v.toFixed(2) + '</td>' : '<td' + cls + '>\u2014</td>';
                });
                fyKeys.forEach(key => {
                    const fy = scenData[key];
                    rows += fy != null ? '<td>' + fy.toFixed(2) + '</td>' : '<td>\u2014</td>';
                });
                rows += '</tr>';
            });
            tbody.innerHTML = rows;
        }

        // Meta / Footnote
        const metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            const meta = data.meta || {};
            const weights = group.scenario_weights || {};

            // Line 1: Scenario narratives with weights
            const scenParts = [];
            scenarioOrder.filter(sc => sc !== 'Actual').forEach(sc => {
                const w = weights[sc] ? (weights[sc] * 100).toFixed(0) + '%' : '';
                const label = scenarioLabels[sc] || '';
                if (label) scenParts.push('<strong>' + sc + ' (' + w + ')</strong>: ' + label);
            });

            // Line 2: Methodology
            const fqCount = forecastLabels.filter((_, i) => labelTypes[i] === 'forecast').length;
            const methParts = [];
            methParts.push(fqCount + '-quarter rolling forecast');
            methParts.push('Current quarter uses live YTD data');
            if (yearEndLabels.length > 1) methParts.push(yearEndLabels.join(' & ') + ' annual averages');
            else if (yearEndLabels.length === 1) methParts.push(yearEndLabels[0] + ' annual average');
            if (meta.last_updated) methParts.push('Updated ' + meta.last_updated.split('T')[0]);

            metaEl.innerHTML = '<div style="margin-bottom:4px">' + scenParts.join('<br>') + '</div>' +
                '<div style="opacity:0.7">' + methParts.join(' · ') + '</div>';
        }

        // Hide separate history section (now unified into main chart)
        const histSection = document.getElementById('panel-history-section');
        if (histSection) histSection.style.display = 'none';
    }

    // renderForecastHistory removed — historical data now unified into main chart

    // ══════════════════════════════════════════════════════
    // WEO RENDERER (Phase 5)
    // ══════════════════════════════════════════════════════

    function weoFormatValue(val, ds) {
        if (val == null) return '\u2014';
        const decimals = ds.weoValueDecimals != null ? ds.weoValueDecimals : 2;
        const prefix = ds.weoValuePrefix || '';
        const suffix = ds.weoValueSuffix || '%';
        return prefix + val.toFixed(decimals) + suffix;
    }

    let _countryPickerBound = false;

    function populateCountryPicker(ds) {
        const data = PD.getCached(ds.api);
        if (!data) return;
        const sel = document.getElementById('ctrl-countries');
        if (!sel) return;

        const countryData = data.countries || {};
        const groups = ds.countryGroups || {};

        // Build options: group presets first, separator, then individual countries
        let html = '<option value="" disabled selected>Select countries\u2026</option>';
        Object.entries(groups).forEach(([name, isos]) => {
            html += '<option value="group:' + name + '">\u25B8 ' + name + '</option>';
        });
        if (Object.keys(groups).length > 0) html += '<option disabled>\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500</option>';

        // Sort countries by name
        const sorted = Object.entries(countryData)
            .map(([iso, c]) => ({ iso, name: c.name || iso }))
            .sort((a, b) => a.name.localeCompare(b.name));
        sorted.forEach(c => {
            html += '<option value="' + c.iso + '">' + c.name + '</option>';
        });
        sel.innerHTML = html;

        // Make it a single-select dropdown
        sel.size = 1;
        sel.removeAttribute('multiple');

        // Only bind the change listener once to prevent stacking
        if (!_countryPickerBound) {
            _countryPickerBound = true;
            sel.addEventListener('change', () => {
                const v = sel.value;
                const currentDs = PD.findDataset(state.category, state.dataset);
                const currentGroups = currentDs ? (currentDs.countryGroups || {}) : {};
                if (v.startsWith('group:')) {
                    const groupName = v.replace('group:', '');
                    state.countries = currentGroups[groupName] || [];
                } else if (v) {
                    state.countries = [v];
                }
                PD.pushState();
                // Re-render just chart + table, not the whole panel
                renderWeoContent(currentDs);
            });
        }
    }

    function renderWeo(ds) {
        const data = PD.getCached(ds.api);
        if (!data) return;

        // Populate country picker (builds options, binds listener once)
        populateCountryPicker(ds);

        // Summary not used
        const summary = document.getElementById('panel-summary');
        if (summary) summary.innerHTML = '';

        renderWeoContent(ds);
    }

    function renderWeoContent(ds) {
        const data = PD.getCached(ds.api);
        if (!data) return;

        const countries = state.countries.length > 0 ? state.countries : (ds.defaultCountries || []);
        const countryData = data.countries || {};
        const years = data.years || [];
        const forecastStart = data.forecast_start_year || null;

        // Filter years by range
        const currentYear = new Date().getFullYear();
        let filteredYears = years;
        if (state.range !== 'all') {
            const minYear = currentYear - parseInt(state.range);
            filteredYears = years.filter(y => y >= minYear);
        }

        // Unit formatting from catalog
        const valueSuffix = ds.weoValueSuffix != null ? ds.weoValueSuffix : '%';
        const valuePrefix = ds.weoValuePrefix || '';
        const decimals = ds.weoValueDecimals != null ? ds.weoValueDecimals : 2;

        // Chart
        PD.destroyChart('main');
        const canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        const ctx = canvasEl.getContext('2d');

        const forecastIdx = forecastStart ? filteredYears.indexOf(forecastStart) : -1;
        const yearLabels = filteredYears.map(y => String(y));

        const datasets = countries.map((iso, i) => {
            const cData = countryData[iso];
            if (!cData) return null;
            const color = COLORS[i % COLORS.length];
            return {
                label: cData.name || iso,
                data: filteredYears.map(y => {
                    const val = cData.values[String(y)];
                    return val != null ? val : null;
                }),
                borderColor: color,
                backgroundColor: 'transparent',
                borderWidth: 2, fill: false, pointRadius: 3,
                pointBackgroundColor: color, pointBorderColor: color, tension: 0.3,
                segment: forecastIdx > 0 ? {
                    borderDash: ctx2 => ctx2.p0DataIndex >= forecastIdx - 1 ? [4, 3] : [],
                } : undefined,
            };
        }).filter(Boolean);

        PD.setChart('main', new Chart(ctx, {
            type: 'line',
            data: { labels: yearLabels, datasets },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                interaction: { mode: 'index', intersect: false },
                plugins: {
                    legend: {
                        position: 'top',
                        labels: { color: Theme.c('ink-3'), font: { size: 11 }, boxWidth: 12, padding: 10, usePointStyle: true, pointStyle: 'line' }
                    },
                    tooltip: {
                        backgroundColor: Theme.c('surface-2', 0.96),
                        titleColor: Theme.c('ink-strong'),
                        bodyColor: Theme.c('ink-2'),
                        borderColor: Theme.c('ink', 0.1),
                        borderWidth: 1,
                        bodyFont: { size: 12 },
                        callbacks: {
                            label: (tooltipCtx) => {
                                const val = tooltipCtx.parsed.y;
                                if (val == null) return tooltipCtx.dataset.label + ': N/A';
                                return tooltipCtx.dataset.label + ': ' + valuePrefix + val.toFixed(decimals) + valueSuffix;
                            }
                        }
                    }
                },
                scales: {
                    x: {
                        type: 'category',
                        ticks: {
                            color: (tickCtx) => {
                                const yr = parseInt(yearLabels[tickCtx.index]);
                                if (forecastStart && yr >= forecastStart) return Theme.c('ink-4');
                                return Theme.c('ink-3');
                            },
                            font: { size: 11 },
                            maxRotation: 0,
                            autoSkip: true,
                            maxTicksLimit: 15,
                        },
                        grid: { color: Theme.c('ink-5', 0.3) },
                        title: { display: true, text: 'Year', color: Theme.c('ink-4'), font: { size: 11 } },
                    },
                    y: {
                        ticks: {
                            color: Theme.c('ink-4'), font: { size: 10 },
                            callback: (val) => valuePrefix + val.toFixed(decimals > 1 ? 1 : decimals) + valueSuffix,
                        },
                        grid: { color: Theme.c('ink-5', 0.3) },
                    }
                }
            },
        }));

        // Table
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            const reversedYears = filteredYears.slice().reverse();
            let hdr = '<tr><th>Country</th>';
            reversedYears.forEach(y => {
                const cls = forecastStart && y >= forecastStart ? ' class="col-forecast"' : '';
                hdr += '<th' + cls + '>' + y + '</th>';
            });
            hdr += '</tr>';
            thead.innerHTML = hdr;

            let rows = '';
            countries.forEach(iso => {
                const cData = countryData[iso];
                if (!cData) return;
                rows += '<tr><td>' + (cData.name || iso) + '</td>';
                reversedYears.forEach(y => {
                    const val = cData.values[String(y)];
                    const cls = forecastStart && y >= forecastStart ? ' class="col-forecast"' : '';
                    rows += '<td' + cls + '>' + weoFormatValue(val, ds) + '</td>';
                });
                rows += '</tr>';
            });
            tbody.innerHTML = rows;
        }

        // Meta
        const metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            const meta = data.meta || {};
            const parts = [];
            if (meta.source) parts.push(meta.source);
            if (meta.indicator_name) parts.push(meta.indicator_name);
            if (forecastStart) parts.push('Forecast from ' + forecastStart);
            parts.push(countries.length + ' countries');
            if (meta.last_updated) parts.push('Updated: ' + meta.last_updated);
            metaEl.textContent = parts.join(' \u00b7 ');
        }

        // Hide history section
        const histSection = document.getElementById('panel-history-section');
        if (histSection) histSection.style.display = 'none';
    }

    // ══════════════════════════════════════════════════════
    // YALE BUDGET LAB — AVERAGE EFFECTIVE TARIFF RATE
    // ══════════════════════════════════════════════════════

    function renderYaleTariff(ds) {
        var data = PD.getCached(ds.api);
        if (!data) return;

        var MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
        function monthLabel(ym) { return MONTHS[parseInt(ym.slice(5, 7), 10) - 1] + ' ' + ym.slice(0, 4); }
        function nextMonth(ym) {
            var y = +ym.slice(0, 4), m = +ym.slice(5, 7) + 1;
            if (m > 12) { m = 1; y += 1; }
            return y + '-' + (m < 10 ? '0' : '') + m;
        }
        function daysIn(ym) { return new Date(Date.UTC(+ym.slice(0, 4), +ym.slice(5, 7), 0)).getUTCDate(); }
        function bySort(a, b) { return a.date < b.date ? -1 : 1; }
        function valid(p) { return p && p.date && p.value != null; }

        var stat = (data.points || []).filter(valid).slice().sort(bySort);
        var cs = data.collected_series || {};
        var coll = (cs.points || []).filter(valid).slice().sort(bySort);
        if (!coll.length && !stat.length) return;

        // Both lines show by default; the toggle hides the Yale overlay.
        var compare = state.tariffCompare !== false;
        var collByMonth = {};
        coll.forEach(function (p) { collByMonth[p.date.slice(0, 7)] = p.value; });

        // Statutory rate as a monthly time-weighted average of Yale's
        // step function, so it shares the monthly axis without hiding
        // intra-month swings (e.g. May 2025's court rulings).
        var statFirstDay = stat.length ? stat[0].date.slice(0, 10) : null;
        function statAvg(ym) {
            if (!stat.length) return null;
            var nd = daysIn(ym), sum = 0, cnt = 0;
            for (var d = 1; d <= nd; d++) {
                var day = ym + '-' + (d < 10 ? '0' : '') + d;
                if (day < statFirstDay) continue;
                var v = null;
                for (var i = 0; i < stat.length; i++) {
                    if (stat[i].date.slice(0, 10) <= day) v = stat[i].value; else break;
                }
                if (v != null) { sum += v; cnt++; }
            }
            return cnt ? Math.round(sum / cnt * 100) / 100 : null;
        }
        function eventsIn(ym) {
            return stat.filter(function (p) { return p.date.slice(0, 7) === ym && p.note; });
        }

        // Monthly axis from Jan 2021 (Slok's chart start) to the latest
        // collected month; with the comparison on, out to Yale's latest too.
        var lastColl = coll.length ? coll[coll.length - 1].date.slice(0, 7) : null;
        var lastStat = stat.length ? stat[stat.length - 1].date.slice(0, 7) : null;
        var startYm = coll.length ? (coll[0].date.slice(0, 7) > '2021-01' ? coll[0].date.slice(0, 7) : '2021-01')
                                  : stat[0].date.slice(0, 7);
        var endYm = lastColl || lastStat;
        if (compare && lastStat && lastStat > endYm) endYm = lastStat;
        var months = [];
        for (var ym = startYm; ym <= endYm; ym = nextMonth(ym)) months.push(ym);

        var collVals = months.map(function (m) { return m in collByMonth ? collByMonth[m] : null; });
        var statVals = compare ? months.map(function (m) { return m >= statFirstDay.slice(0, 7) ? statAvg(m) : null; }) : [];

        // Takeaway headline in Slok's style, computed from the data.
        function headline() {
            if (!coll.length) return 'US effective tariff rate';
            var latest = coll[coll.length - 1];
            var recent = coll.slice(-4).map(function (p) { return p.value; });
            var lo = Math.min.apply(null, recent), hi = Math.max.apply(null, recent);
            if (hi - lo <= 1.0) {
                var a = Math.floor(lo), b = Math.ceil(hi);
                if (b === a) b = a + 1;
                return 'US effective tariff rate has stabilized between ' + a + '% and ' + b + '%';
            }
            var prior = coll[Math.max(0, coll.length - 7)].value;
            return 'US effective tariff rate has ' + (latest.value > prior ? 'risen' : 'declined') +
                ' to ' + latest.value.toFixed(1) + '%';
        }

        // ── Summary tiles ──────────────────────────────────
        var latestColl = coll.length ? coll[coll.length - 1] : null;
        var peakColl = coll.reduce(function (acc, p) {
            return (p.date.slice(0, 7) >= startYm && (!acc || p.value > acc.value)) ? p : acc;
        }, null);
        var latestStat = stat.length ? stat[stat.length - 1] : null;
        var summary = document.getElementById('panel-summary');
        if (summary) {
            function tile(label, value, caption, color) {
                return '<div class="yale-tariff-tile">' +
                    '<div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">' + label + '</div>' +
                    '<div class="yale-tariff-tile-val" style="color:' + color + ';">' + value + '</div>' +
                    '<div style="color:var(--ink-4);font-size:11px;">' + caption + '</div></div>';
            }
            summary.innerHTML = '<div class="yale-tariff-tiles">' +
                tile('Effective tariff rate',
                    latestColl ? latestColl.value.toFixed(1) + '%' : 'N/A',
                    latestColl ? 'Census duties ÷ imports, ' + monthLabel(latestColl.date.slice(0, 7)) : 'Census data unavailable',
                    Theme.c('green-text')) +
                tile('Peak since ' + monthLabel(startYm),
                    peakColl ? peakColl.value.toFixed(1) + '%' : 'N/A',
                    peakColl ? monthLabel(peakColl.date.slice(0, 7)) : '',
                    Theme.c('red-text')) +
                tile('Statutory rate (Yale)',
                    latestStat ? latestStat.value.toFixed(1) + '%' : 'N/A',
                    latestStat ? 'pre-substitution, ' + latestStat.date.slice(0, 10) : '',
                    Theme.c('blue-soft')) +
                tile('Statutory − collected',
                    (latestStat && latestColl) ? (latestStat.value - latestColl.value).toFixed(1) + ' pp' : 'N/A',
                    'exemptions, substitution, timing',
                    Theme.c('amber-text')) +
                '</div>';
        }

        // ── Compare toggle in the controls bar ──────────────
        var controlsBar = document.getElementById('panel-controls');
        if (controlsBar && !document.getElementById('tariff-compare-toggle')) {
            var lbl = document.createElement('label');
            lbl.className = 'export-btn-data';
            lbl.style.cursor = 'pointer';
            lbl.style.gap = '6px';
            lbl.title = 'Overlay the Yale Budget Lab statutory rate';
            lbl.innerHTML = '<input type="checkbox" id="tariff-compare-toggle" style="margin:0;cursor:pointer;">Show Yale statutory';
            controlsBar.insertBefore(lbl, controlsBar.firstChild);
            lbl.querySelector('input').addEventListener('change', function (e) {
                state.tariffCompare = e.target.checked;
                renderYaleTariff(ds);
            });
        }
        var toggleEl = document.getElementById('tariff-compare-toggle');
        if (toggleEl) toggleEl.checked = compare;

        // ── Chart (Apollo "Daily Spark" styling) ─────────────
        PD.destroyChart('main');
        var container = document.getElementById('panel-chart-container');
        var canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        if (container) {
            container.style.background = Theme.c('ink-strong');
            container.style.borderColor = Theme.c('ink');
            container.style.height = (window.innerWidth < 768 ? 380 : 470) + 'px';
        }

        var visible = collVals.concat(statVals).filter(function (v) { return v != null; });
        var vMin = visible.length ? Math.min.apply(null, visible) : 0;
        var vMax = visible.length ? Math.max.apply(null, visible) : 10;
        var step = (vMax - Math.min(vMin, 0)) > 14 ? 5 : 1;
        var yMin = step === 1 ? Math.floor(vMin) : 0;
        var yMax = Math.ceil(vMax / step) * step;
        if (yMax - yMin < 2) yMax = yMin + 2;

        var INK = Theme.c('surface'), MUTED = Theme.c('ink-5'), GREEN = Theme.c('series-tariff');
        var FONT = 'Inter, "Helvetica Neue", Helvetica, Arial, sans-serif';
        var datasets = [{
            label: 'US effective tariff rate',
            data: collVals,
            borderColor: GREEN,
            backgroundColor: GREEN,
            borderWidth: 2.25,
            pointRadius: 0,
            pointHoverRadius: 4,
            pointHitRadius: 8,
            tension: 0,
            fill: false,
            yAxisID: 'y',
        }];
        if (compare) {
            datasets.push({
                label: 'Statutory rate (Yale Budget Lab, monthly avg)',
                data: statVals,
                borderColor: Theme.c('ink-3'),
                backgroundColor: Theme.c('ink-3'),
                borderWidth: 1.5,
                borderDash: [5, 4],
                pointRadius: 0,
                pointHoverRadius: 4,
                pointHitRadius: 8,
                tension: 0,
                fill: false,
                yAxisID: 'y',
            });
        }

        var apolloStyle = {
            id: 'apolloStyle',
            beforeDraw: function (chart) {
                var c = chart.ctx;
                c.save();
                c.fillStyle = Theme.c('ink-strong');
                c.fillRect(0, 0, chart.width, chart.height);
                c.restore();
            },
            afterDraw: function (chart) {
                var c = chart.ctx, area = chart.chartArea;
                c.save();
                c.fillStyle = Theme.c('ink-4');
                c.font = '600 9px Helvetica, Arial, sans-serif';
                c.textAlign = 'right';
                c.textBaseline = 'top';
                c.fillText('PARRA MACRO', chart.width - 6, 4);
                c.fillStyle = MUTED;
                c.font = '10px Helvetica, Arial, sans-serif';
                c.textAlign = 'center';
                c.textBaseline = 'bottom';
                var yl = chart.scales.y, yr = chart.scales.y2;
                if (yl) c.fillText('%', yl.left + yl.width / 2, area.top - 6);
                if (yr) c.fillText('%', yr.left + yr.width / 2, area.top - 6);

                // Latest-value marker at the end of the effective-rate line.
                var meta = chart.getDatasetMeta(0);
                var lastIdx = -1;
                for (var k = collVals.length - 1; k >= 0; k--) { if (collVals[k] != null) { lastIdx = k; break; } }
                if (meta && !meta.hidden && lastIdx >= 0 && meta.data[lastIdx]) {
                    var pt = meta.data[lastIdx];
                    c.fillStyle = GREEN;
                    c.beginPath();
                    c.arc(pt.x, pt.y, 3.5, 0, Math.PI * 2);
                    c.fill();
                    c.font = '600 12px ' + FONT;
                    c.textAlign = 'right';
                    c.textBaseline = 'bottom';
                    c.fillText(collVals[lastIdx].toFixed(1) + '%', pt.x - 6, pt.y - 6);
                    c.font = '10px ' + FONT;
                    c.fillStyle = Theme.c('ink-4');
                    c.fillText(monthLabel(months[lastIdx]), pt.x - 6, pt.y - 20);
                }
                c.restore();
            },
        };

        var yTicks = {
            color: MUTED,
            font: { size: 10, family: FONT },
            stepSize: step,
            callback: function (v) { return v; },
        };

        try {
            PD.setChart('main', new Chart(canvasEl.getContext('2d'), {
                type: 'line',
                data: { labels: months, datasets: datasets },
                plugins: [apolloStyle],
                options: {
                    responsive: true,
                    maintainAspectRatio: false,
                    animation: false,
                    layout: { padding: { top: 6, right: 6, left: 2, bottom: 2 } },
                    interaction: { mode: 'index', intersect: false },
                    plugins: {
                        title: {
                            display: true,
                            text: headline(),
                            align: 'start',
                            color: INK,
                            font: { family: 'Georgia, "Times New Roman", serif', size: 18, weight: 'normal' },
                            padding: { top: 2, bottom: compare ? 6 : 10 },
                        },
                        subtitle: {
                            display: !compare,
                            text: 'US effective tariff rate',
                            align: 'center',
                            color: INK,
                            font: { size: 12, family: FONT },
                            padding: { bottom: 14 },
                        },
                        legend: {
                            display: compare,
                            position: 'top',
                            labels: { color: INK, font: { size: 11, family: FONT }, usePointStyle: true, pointStyle: 'line', boxWidth: 26, padding: 14 },
                        },
                        tooltip: {
                            backgroundColor: Theme.c('ink-strong'),
                            titleColor: INK,
                            bodyColor: MUTED,
                            borderColor: Theme.c('ink-2'),
                            borderWidth: 1,
                            titleFont: { weight: '600', family: FONT },
                            bodyFont: { family: FONT },
                            callbacks: {
                                title: function (items) { return items.length ? monthLabel(items[0].label) : ''; },
                                label: function (item) {
                                    if (item.parsed.y == null) return null;
                                    var name = item.datasetIndex === 0 ? 'Effective (Census)' : 'Statutory (Yale avg)';
                                    return name + ': ' + item.parsed.y.toFixed(2) + '%';
                                },
                                afterBody: function (items) {
                                    if (!compare || !items.length) return [];
                                    return eventsIn(items[0].label).map(function (p) { return '• ' + p.note; });
                                },
                            },
                        },
                    },
                    scales: {
                        x: {
                            type: 'category',
                            grid: { display: false },
                            border: { color: Theme.c('ink-3') },
                            ticks: {
                                color: MUTED,
                                font: { size: 10, family: FONT },
                                autoSkip: false,
                                maxRotation: 0,
                                callback: function (val) {
                                    var lab = this.getLabelForValue(val), mm = lab.slice(5, 7);
                                    if (mm === '01') return 'Jan';
                                    if (mm === '04') return 'Apr';
                                    if (mm === '07') return ['Jul', lab.slice(0, 4)];
                                    if (mm === '10') return 'Oct';
                                    return '';
                                },
                            },
                        },
                        y: {
                            position: 'left',
                            min: yMin,
                            max: yMax,
                            grid: { display: false },
                            border: { color: Theme.c('ink-3') },
                            ticks: yTicks,
                        },
                        y2: {
                            position: 'right',
                            min: yMin,
                            max: yMax,
                            grid: { display: false },
                            border: { color: Theme.c('ink-3') },
                            ticks: yTicks,
                        },
                    },
                },
            }));
        } catch (err) {
            console.error('Tariff chart error:', err);
        }
        var ld = document.getElementById('panel-loading');
        if (ld) ld.style.display = 'none';

        // Source note under the chart, as in Slok's chart.
        var noteEl = document.getElementById('tariff-chart-note');
        if (!noteEl && container && container.parentNode) {
            noteEl = document.createElement('p');
            noteEl.id = 'tariff-chart-note';
            noteEl.style.cssText = 'color:var(--ink-3);font-size:12px;line-height:1.5;margin:-8px 0 18px;';
            container.parentNode.insertBefore(noteEl, container.nextSibling);
        }
        if (noteEl) {
            var noteText = cs.note || 'Note: Calculated as monthly Census "Calculated Duty" divided by total US goods imports, multiplied by 100. Sources: US Census Bureau, Apollo Chief Economist (Torsten Slok) methodology.';
            if (compare) noteText += ' Statutory rate: Yale Budget Lab pre-substitution average effective tariff rate, averaged over each month.';
            if (!cs.origin) noteText += ' Census feed not connected yet; showing estimated monthly values.';
            noteEl.textContent = noteText;
        }

        // ── Monthly table (latest first) ─────────────────────
        var thead = document.getElementById('panel-thead');
        var tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            thead.innerHTML = '<tr><th>Month</th><th>Effective Tariff Rate</th><th>Change vs. Prior</th><th>Yale Statutory (avg)</th><th>Policy Events</th></tr>';
            var rows = '';
            var tableMonths = months.slice();
            if (lastStat && lastStat > tableMonths[tableMonths.length - 1]) {
                for (var t = nextMonth(tableMonths[tableMonths.length - 1]); t <= lastStat; t = nextMonth(t)) tableMonths.push(t);
            }
            for (var i = tableMonths.length - 1; i >= 0; i--) {
                var m = tableMonths[i];
                var v = m in collByMonth ? collByMonth[m] : null;
                var pv = i > 0 && (tableMonths[i - 1] in collByMonth) ? collByMonth[tableMonths[i - 1]] : null;
                var delta = '<span style="color:var(--ink-4);">—</span>';
                if (v != null && pv != null) {
                    var d = v - pv;
                    var col = d > 0 ? Theme.c('red') : (d < 0 ? Theme.c('green') : Theme.c('ink-4'));
                    delta = '<span style="color:' + col + ';">' + (d > 0 ? '+' : '') + d.toFixed(2) + ' pp</span>';
                }
                var sAvg = (statFirstDay && m >= statFirstDay.slice(0, 7)) ? statAvg(m) : null;
                var ev = eventsIn(m).map(function (p) { return p.date.slice(5, 10) + ': ' + p.note; }).join('<br>');
                rows += '<tr><td>' + monthLabel(m) + '</td>' +
                    '<td>' + (v != null ? v.toFixed(2) + '%' : '—') + '</td>' +
                    '<td>' + delta + '</td>' +
                    '<td>' + (sAvg != null ? sAvg.toFixed(2) + '%' : '—') + '</td>' +
                    '<td style="max-width:360px;color:var(--ink-3);font-size:12px;">' + (ev || '—') + '</td></tr>';
            }
            tbody.innerHTML = rows;
        }

        // ── Meta ─────────────────────────────────────────────
        var metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            var parts = [];
            if (cs.source) parts.push('Effective rate: ' + cs.source);
            if (data.source) parts.push('Statutory rate: ' + data.source);
            if (cs.last_updated || data.last_updated) parts.push('Last updated: ' + (cs.last_updated || data.last_updated));
            var metaHtml = '<div>' + parts.join(' · ') + '</div>';
            if (cs.methodology) metaHtml += '<p style="margin-top:8px;color:var(--ink-4);font-size:12px;line-height:1.6;">' + cs.methodology + '</p>';
            metaEl.innerHTML = metaHtml;
        }

        var histSection = document.getElementById('panel-history-section');
        if (histSection) histSection.style.display = 'none';
    }

    // ══════════════════════════════════════════════════════
    // GDP NOWCAST RENDERER
    // ══════════════════════════════════════════════════════

    function renderGdpNowcast(ds) {
        const data = PD.getCached(ds.api);
        if (!data) return;
        if (data.error) {
            const summary = document.getElementById('panel-summary');
            if (summary) summary.innerHTML = '<div style="color:var(--amber);padding:30px;text-align:center;"><div style="font-size:15px;font-weight:600;">GDP Nowcast Unavailable</div><div style="color:var(--ink-4);font-size:13px;margin-top:8px;">' + data.error + '</div></div>';
            const loadEl = document.getElementById('panel-loading');
            if (loadEl) loadEl.style.display = 'none';
            return;
        }

        const nowcast = data.nowcast || {};
        const prior = data.prior_quarter || {};
        const contributions = data.contributions || [];
        const history = data.history || [];

        const estimate = nowcast.estimate != null ? nowcast.estimate : 0;
        const estColor = estimate >= 0 ? Theme.c('green') : Theme.c('red');
        const estSign = estimate >= 0 ? '+' : '';
        const priorActual = prior.actual;
        const priorColor = priorActual != null ? (priorActual >= 0 ? Theme.c('green') : Theme.c('red')) : Theme.c('ink-4');
        const priorSign = priorActual != null && priorActual >= 0 ? '+' : '';

        // Summary cards
        const summary = document.getElementById('panel-summary');
        if (summary) {
            summary.innerHTML = `
                <div class="yale-tariff-tiles" style="grid-template-columns:repeat(3, minmax(0, 1fr));">
                    <div class="yale-tariff-tile" style="padding:20px;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">Nowcast</div>
                        <div class="yale-tariff-tile-val" style="color:${estColor};font-size:36px;">${estSign}${estimate.toFixed(1)}%</div>
                        <div style="color:var(--ink-4);font-size:12px;margin-top:4px;">${nowcast.quarter} (annualized)</div>
                        <div style="color:var(--ink-5);font-size:11px;">as of ${nowcast.as_of}</div>
                    </div>
                    <div class="yale-tariff-tile" style="padding:20px;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">Prior Quarter</div>
                        <div class="yale-tariff-tile-val" style="color:${priorColor};font-size:36px;">${priorActual != null ? priorSign + priorActual.toFixed(1) + '%' : 'N/A'}</div>
                        <div style="color:var(--ink-4);font-size:12px;margin-top:4px;">${prior.quarter || ''} (actual)</div>
                    </div>
                    <div class="yale-tariff-tile" style="padding:20px;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">Indicators</div>
                        <div class="yale-tariff-tile-val" style="color:var(--ink);font-size:36px;">${contributions.filter(c => c.signal !== 'unavailable').length}<span style="font-size:18px;color:var(--ink-4);">/${contributions.length}</span></div>
                        <div style="color:var(--ink-4);font-size:12px;margin-top:4px;">reporting this quarter</div>
                    </div>
                </div>
            `;
        }

        // Chart: contributions horizontal bar
        const canvasEl = document.getElementById('panel-chart');
        if (canvasEl) {
            const ctx = canvasEl.getContext('2d');
            const validContribs = contributions.filter(c => c.signal !== 'unavailable');
            const labels = validContribs.map(c => c.label);
            const values = validContribs.map(c => c.contribution);
            const colors = values.map(v => v >= 0 ? Theme.c('green') : Theme.c('red'));

            PD.setChart('main', new Chart(ctx, {
                type: 'bar',
                data: {
                    labels: labels,
                    datasets: [{
                        data: values,
                        backgroundColor: colors,
                        borderRadius: 4,
                    }]
                },
                options: {
                    indexAxis: 'y',
                    responsive: true,
                    maintainAspectRatio: false,
                    plugins: {
                        legend: { display: false },
                        title: {
                            display: true,
                            text: 'Indicator Contributions to GDP Nowcast (pp)',
                            color: Theme.c('ink-3'),
                            font: { size: 13, weight: '500' },
                            padding: { bottom: 16 },
                        },
                        tooltip: {
                            backgroundColor: Theme.c('surface-2', 0.96),
                            titleColor: Theme.c('ink-strong'),
                            bodyColor: Theme.c('ink-2'),
                            borderColor: Theme.c('ink', 0.1),
                            borderWidth: 1,
                            callbacks: {
                                label: function(ctx) {
                                    const c = validContribs[ctx.dataIndex];
                                    const sign = c.contribution >= 0 ? '+' : '';
                                    const parts = [sign + c.contribution.toFixed(2) + ' pp'];
                                    if (c.pct_change != null) parts.push('QoQ: ' + (c.pct_change >= 0 ? '+' : '') + c.pct_change.toFixed(1) + '%');
                                    parts.push('Weight: ' + (c.weight * 100).toFixed(0) + '%');
                                    return parts;
                                }
                            }
                        }
                    },
                    scales: {
                        x: {
                            ticks: { color: Theme.c('ink-4'), font: { size: 10 }, callback: v => (v >= 0 ? '+' : '') + v.toFixed(1) },
                            grid: { color: Theme.c('ink-5', 0.3) },
                        },
                        y: {
                            ticks: { color: Theme.c('ink-3'), font: { size: 11 } },
                            grid: { display: false },
                        }
                    }
                }
            }));
        }

        // Table: indicator details
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            thead.innerHTML = '<tr><th>Indicator</th><th>Latest</th><th>QoQ Change</th><th>Contribution</th><th>Signal</th></tr>';
            let rows = '';
            contributions.forEach(c => {
                const signalColors = { positive: Theme.c('green'), negative: Theme.c('red'), neutral: Theme.c('ink-3'), unavailable: Theme.c('ink-5') };
                const signalColor = signalColors[c.signal] || Theme.c('ink-4');
                const contribSign = c.contribution >= 0 ? '+' : '';
                const qoqStr = c.pct_change != null ? (c.pct_change >= 0 ? '+' : '') + c.pct_change.toFixed(1) + '%' : '—';
                const latestStr = c.latest_value != null ? c.latest_value.toLocaleString() : '—';
                const dateStr = c.latest_date ? ' <span style="color:var(--ink-5);font-size:11px;">(' + c.latest_date + ')</span>' : '';
                rows += '<tr>' +
                    '<td>' + c.label + '</td>' +
                    '<td>' + latestStr + dateStr + '</td>' +
                    '<td>' + qoqStr + '</td>' +
                    '<td style="color:' + signalColor + ';font-weight:600;">' + contribSign + c.contribution.toFixed(2) + ' pp</td>' +
                    '<td><span style="color:' + signalColor + ';text-transform:capitalize;">' + c.signal + '</span></td>' +
                    '</tr>';
            });
            tbody.innerHTML = rows;
        }

        // Meta
        const metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            const refreshed = data.last_refreshed ? ' · Last refreshed: ' + data.last_refreshed : '';
            metaEl.innerHTML = '<div>Source: FRED (Federal Reserve Economic Data) · Parra Macro bridge equation model' + refreshed + '</div>' +
                '<div style="color:var(--ink-5);font-size:11px;margin-top:4px;">' + (data.methodology || '') + '</div>';
        }

        // History section — actual GDP + current nowcast estimate
        const histSection = document.getElementById('panel-history-section');
        if (histSection && (history.length > 0 || nowcast.estimate != null)) {
            histSection.style.display = 'block';
            histSection.innerHTML = `
                <h3 style="color:var(--ink);font-size:14px;font-weight:600;margin-bottom:12px;">GDP Growth (Recent Quarters)</h3>
                <div style="height:250px;"><canvas id="gdp-history-chart"></canvas></div>
            `;
            const hCtx = document.getElementById('gdp-history-chart').getContext('2d');

            // Build label + value arrays: actuals + prior estimate (if BEA
            // hasn't released yet) + current-quarter nowcast
            const hLabels = history.map(h => h.quarter);
            const actualValues = history.map(h => h.actual);
            const estimateValues = history.map(() => null);

            // If the immediately prior quarter (e.g. Q1 2026) isn't in BEA
            // history, insert the model's retroactive estimate for it
            const priorOfficial = prior.official_quarter || '';
            const priorInHistory = hLabels.includes(priorOfficial);
            if (!priorInHistory && priorOfficial && prior.model_estimate != null) {
                hLabels.push(priorOfficial + '†');
                actualValues.push(null);
                estimateValues.push(prior.model_estimate);
            }

            // Append current-quarter nowcast
            if (nowcast.quarter && nowcast.estimate != null) {
                hLabels.push(nowcast.quarter + '*');
                actualValues.push(null);
                estimateValues.push(nowcast.estimate);
            }

            const actualColors = actualValues.map(v => v == null ? 'transparent' : (v >= 0 ? Theme.c('green', 0.7) : Theme.c('red', 0.7)));

            const estColors = estimateValues.map(v => v == null ? 'transparent' : (v >= 0 ? Theme.c('blue', 0.7) : Theme.c('red', 0.7)));

            new Chart(hCtx, {
                type: 'bar',
                data: {
                    labels: hLabels,
                    datasets: [
                        {
                            label: 'BEA Actual',
                            data: actualValues,
                            backgroundColor: actualColors,
                            borderRadius: 4,
                        },
                        {
                            label: 'Estimate',
                            data: estimateValues,
                            backgroundColor: estColors,
                            borderColor: Theme.c('blue'),
                            borderWidth: 2,
                            borderDash: [4, 3],
                            borderRadius: 4,
                        },
                    ]
                },
                options: {
                    responsive: true,
                    maintainAspectRatio: false,
                    plugins: {
                        legend: {
                            position: 'top',
                            labels: { color: Theme.c('ink-3'), font: { size: 11 }, boxWidth: 12, padding: 10 },
                        },
                        tooltip: {
                            backgroundColor: Theme.c('surface-2', 0.96),
                            titleColor: Theme.c('ink-strong'),
                            bodyColor: Theme.c('ink-2'),
                            callbacks: {
                                label: function(ctx) {
                                    const val = ctx.parsed.y;
                                    if (val == null) return null;
                                    const sign = val >= 0 ? '+' : '';
                                    const suffix = ctx.datasetIndex === 1 ? ' (model estimate)' : '';
                                    return ctx.dataset.label + ': ' + sign + val.toFixed(1) + '%' + suffix;
                                }
                            }
                        }
                    },
                    scales: {
                        x: { ticks: { color: Theme.c('ink-4'), font: { size: 10 } }, grid: { color: Theme.c('ink-5', 0.3) } },
                        y: { ticks: { color: Theme.c('ink-4'), font: { size: 10 }, callback: v => v.toFixed(0) + '%' }, grid: { color: Theme.c('ink-5', 0.3) } }
                    }
                }
            });
        } else if (histSection) {
            histSection.style.display = 'none';
        }
    }


    // ══════════════════════════════════════════════════════
    // CHART OPTIONS HELPERS
    // ══════════════════════════════════════════════════════

    function chartOptions(opts) {
        return {
            responsive: true,
            maintainAspectRatio: false,
            interaction: { mode: 'index', intersect: false },
            plugins: {
                legend: opts.legend ? {
                    position: 'top',
                    labels: { color: Theme.c('ink-3'), font: { size: 11 }, boxWidth: 12, padding: 10, usePointStyle: true, pointStyle: 'line' }
                } : { display: false },
                tooltip: {
                    backgroundColor: Theme.c('surface-2', 0.96),
                    titleColor: Theme.c('ink-strong'),
                    bodyColor: Theme.c('ink-2'),
                    borderColor: Theme.c('ink', 0.1),
                    borderWidth: 1,
                    bodyFont: { size: 12 },
                    callbacks: opts.tooltip ? { label: opts.tooltip } : {},
                }
            },
            scales: {
                x: {
                    type: opts.xType || 'category',
                    ticks: {
                        color: Theme.c('ink-4'), font: { size: 10 },
                        maxRotation: opts.maxRotation || 0,
                        autoSkip: opts.xCallback ? false : true,
                        maxTicksLimit: opts.xCallback ? undefined : (opts.maxTicksLimitX || 12),
                        callback: opts.xCallback || undefined,
                    },
                    grid: { color: Theme.c('ink-5', 0.3) }
                },
                y: {
                    ticks: {
                        color: Theme.c('ink-4'), font: { size: 10 },
                        callback: opts.yCallback || undefined,
                    },
                    grid: { color: Theme.c('ink-5', 0.3) },
                    beginAtZero: opts.beginAtZero || false,
                }
            }
        };
    }

    // forecastChartOptions removed — chart options now inline in each renderer

    // ══════════════════════════════════════════════════════
    // SEARCH OVERLAY (Phase 3)
    // ══════════════════════════════════════════════════════

    function setupSearchOverlay() {
        const overlay = document.getElementById('search-overlay');
        const input = document.getElementById('search-input');
        const results = document.getElementById('search-results');
        if (!overlay || !input || !results) return;

        let selectedIdx = -1;

        // Open with Ctrl+K / Cmd+K
        document.addEventListener('keydown', (e) => {
            if ((e.metaKey || e.ctrlKey) && e.key === 'k') {
                e.preventDefault();
                openSearch();
            }
            if (e.key === 'Escape' && overlay.style.display !== 'none') {
                closeSearch();
            }
        });

        // Sidebar search trigger
        const sidebarSearch = document.getElementById('sidebar-search-input');
        if (sidebarSearch) {
            sidebarSearch.addEventListener('focus', (e) => {
                e.target.blur();
                openSearch();
            });
        }

        // Overlay click to close
        overlay.addEventListener('click', (e) => {
            if (e.target === overlay) closeSearch();
        });

        // Filter on input
        input.addEventListener('input', () => {
            selectedIdx = -1;
            const q = input.value.toLowerCase().trim();
            if (!q) { results.innerHTML = ''; return; }

            const matches = searchIndex.filter(item => item.terms.includes(q)).slice(0, 10);
            results.innerHTML = matches.map((m, i) =>
                '<div class="search-result' + (i === selectedIdx ? ' selected' : '') + '" data-idx="' + i + '">' +
                '<span class="search-result-label">' + m.label + '</span>' +
                '<span class="search-result-category">' + m.category + '</span>' +
                '</div>'
            ).join('');

            results.querySelectorAll('.search-result').forEach((el, i) => {
                el.addEventListener('click', () => {
                    navigateToResult(matches[i]);
                    closeSearch();
                });
            });
        });

        // Keyboard navigation
        input.addEventListener('keydown', (e) => {
            const items = results.querySelectorAll('.search-result');
            if (e.key === 'ArrowDown') {
                e.preventDefault();
                selectedIdx = Math.min(selectedIdx + 1, items.length - 1);
                items.forEach((el, i) => el.classList.toggle('selected', i === selectedIdx));
            } else if (e.key === 'ArrowUp') {
                e.preventDefault();
                selectedIdx = Math.max(selectedIdx - 1, 0);
                items.forEach((el, i) => el.classList.toggle('selected', i === selectedIdx));
            } else if (e.key === 'Enter' && selectedIdx >= 0) {
                e.preventDefault();
                const q = input.value.toLowerCase().trim();
                const matches = searchIndex.filter(item => item.terms.includes(q)).slice(0, 10);
                if (matches[selectedIdx]) {
                    navigateToResult(matches[selectedIdx]);
                    closeSearch();
                }
            }
        });

        function openSearch() {
            overlay.style.display = '';
            input.value = '';
            results.innerHTML = '';
            selectedIdx = -1;
            setTimeout(() => input.focus(), 50);
        }

        function closeSearch() {
            overlay.style.display = 'none';
        }

        function navigateToResult(item) {
            PD.navigate(item.categoryId, item.datasetId, item.subviewId);
        }
    }

    // ══════════════════════════════════════════════════════
    // MOBILE BOTTOM SHEET (Phase 4)
    // ══════════════════════════════════════════════════════

    function setupBottomSheet() {
        const sheet = document.getElementById('bottom-sheet');
        const sheetOverlay = document.getElementById('bottom-sheet-overlay');
        if (!sheet || !sheetOverlay) return;

        sheetOverlay.addEventListener('click', closeBottomSheet);

        const closeBtn = sheet.querySelector('.bottom-sheet-close');
        if (closeBtn) closeBtn.addEventListener('click', closeBottomSheet);

        // Filter input inside the bottom sheet
        const filterInput = document.getElementById('bottom-sheet-search-input');
        if (filterInput) {
            filterInput.addEventListener('input', () => {
                const q = filterInput.value.toLowerCase().trim();
                const items = sheet.querySelectorAll('.bs-item');
                const headings = sheet.querySelectorAll('.bs-heading');

                if (!q) {
                    items.forEach(el => el.style.display = '');
                    headings.forEach(el => el.style.display = '');
                    return;
                }

                // Track which headings have visible children
                const headingVisible = new Map();
                headings.forEach(h => headingVisible.set(h, false));

                items.forEach(el => {
                    const text = el.textContent.toLowerCase();
                    const match = text.includes(q);
                    el.style.display = match ? '' : 'none';
                    if (match) {
                        // Find preceding heading
                        let prev = el.previousElementSibling;
                        while (prev && !prev.classList.contains('bs-heading')) {
                            prev = prev.previousElementSibling;
                        }
                        if (prev) headingVisible.set(prev, true);
                    }
                });

                headings.forEach(h => {
                    h.style.display = headingVisible.get(h) ? '' : 'none';
                });
            });
        }
    }

    // Current bottom sheet level for reuse by nav bar
    let _sheetLevel = 'root';

    function openBottomSheet(level, id) {
        const sheet = document.getElementById('bottom-sheet');
        const sheetOverlay = document.getElementById('bottom-sheet-overlay');
        const sheetContent = document.getElementById('bottom-sheet-content');
        const filterInput = document.getElementById('bottom-sheet-search-input');
        if (!sheet || !sheetOverlay || !sheetContent) return;

        _sheetLevel = level;

        // Reset filter
        if (filterInput) {
            filterInput.value = '';
            // Show/hide filter — only useful for browse level
            filterInput.parentElement.style.display = (level === 'root' || level === 'category') ? '' : 'none';
        }

        let html = '';

        if (level === 'root' || level === 'category') {
            // Show categories and their datasets
            for (const cat of PD.CATALOG.categories) {
                if (!cat.datasets || cat.datasets.length === 0) continue;
                html += '<div class="bs-heading">' + cat.label + '</div>';
                for (const ds of cat.datasets) {
                    const isActive = state.category === cat.id && state.dataset === ds.id;
                    html += '<button class="bs-item' + (isActive ? ' active' : '') +
                        '" data-cat="' + cat.id + '" data-ds="' + ds.id + '">' + ds.label + '</button>';
                }
            }
        } else if (level === 'dataset') {
            // Show sub-views for current dataset
            const ds = PD.findDataset(state.category, state.dataset);
            if (ds && ds.subviews && ds.subviews.length > 1) {
                html += '<div class="bs-heading">' + ds.label + '</div>';
                for (const sv of ds.subviews) {
                    const isActive = (state.subview || 'overview') === sv.id;
                    html += '<button class="bs-item' + (isActive ? ' active' : '') +
                        '" data-sv="' + sv.id + '">' + sv.label + '</button>';
                }
            }
        }

        sheetContent.innerHTML = html;

        // Bind clicks
        sheetContent.querySelectorAll('.bs-item').forEach(btn => {
            btn.addEventListener('click', () => {
                if (btn.dataset.cat) {
                    PD.navigate(btn.dataset.cat, btn.dataset.ds, null);
                } else if (btn.dataset.sv) {
                    PD.navigate(state.category, state.dataset, btn.dataset.sv);
                }
                closeBottomSheet();
            });
        });

        sheet.classList.add('open');
        sheetOverlay.classList.add('open');
    }

    function closeBottomSheet() {
        const sheet = document.getElementById('bottom-sheet');
        const sheetOverlay = document.getElementById('bottom-sheet-overlay');
        if (sheet) sheet.classList.remove('open');
        if (sheetOverlay) sheetOverlay.classList.remove('open');
    }

    // ══════════════════════════════════════════════════════
    // MOBILE NAV BAR
    // ══════════════════════════════════════════════════════

    function setupMobileNavBar() {
        const browseBtn = document.getElementById('mobile-nav-browse');
        const searchBtn = document.getElementById('mobile-nav-search');

        if (browseBtn) {
            browseBtn.addEventListener('click', () => {
                openBottomSheet('root', null);
            });
        }

        if (searchBtn) {
            searchBtn.addEventListener('click', () => {
                // Reuse the existing Ctrl+K search overlay
                const overlay = document.getElementById('search-overlay');
                const input = document.getElementById('search-input');
                const results = document.getElementById('search-results');
                if (overlay && input) {
                    overlay.style.display = '';
                    input.value = '';
                    if (results) results.innerHTML = '';
                    setTimeout(() => input.focus(), 50);
                }
            });
        }
    }


    // ══════════════════════════════════════════════════════
    // SOVEREIGN DEBT INDICATOR RENDERER
    // ══════════════════════════════════════════════════════

    let _debtMapChart = null;
    let _debtBarChart = null;

    const TIER_COLORS = {
        Critical: { bg: Theme.c('red-tint'), light: Theme.c('red-soft'), text: Theme.c('red-soft') },
        High:     { bg: Theme.c('orange-strong'), light: Theme.c('orange-soft'), text: Theme.c('orange-soft') },
        Elevated: { bg: Theme.c('amber-strong'), light: Theme.c('amber-soft'), text: Theme.c('amber-soft') },
        Moderate: { bg: Theme.c('green-strong'), light: Theme.c('green-soft'), text: Theme.c('green-soft') },
        Low:      { bg: Theme.c('blue-strong'), light: Theme.c('blue-soft'), text: Theme.c('blue-soft') },
    };

    const TIER_ORDER = ['Critical', 'High', 'Elevated', 'Moderate', 'Low'];

    // Persistent map state — so we don't re-fetch world atlas on every filter change
    let _sdMapState = null;  // { svg, g, paths, codeMap, gapLookup, colorScale }

    function renderSovereignDebt(ds) {
        const data = PD.getCached(ds.api);
        if (!data || !data.countries) return;

        const panel = document.getElementById('active-panel');
        const subview = state.subview || 'map';

        const summary = data.summary || {};
        const tierCounts = summary.tier_counts || {};

        let tierBadges = TIER_ORDER.map(t => {
            const c = TIER_COLORS[t];
            const n = tierCounts[t] || 0;
            return `<span class="sd-tier-badge" style="background:${c.bg};color:${c.text}">${t}: ${n}</span>`;
        }).join('');

        const regions = [...new Set(Object.values(data.countries).map(c => c.region).filter(Boolean))].sort();
        let regionOpts = '<option value="all">All Regions</option>' +
            regions.map(r => `<option value="${r}">${r}</option>`).join('');
        let tierOpts = '<option value="all">All Tiers</option>' +
            TIER_ORDER.map(t => `<option value="${t}">${t}</option>`).join('');

        panel.innerHTML = `
            <div class="sd-header">
                <div class="sd-title-row">
                    <h2 class="sd-title">Shadow Debt Indicator</h2>
                    <a href="${ds.exportUrl}" class="sd-export-btn" title="Export Excel">
                        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">
                            <path d="M21 15v4a2 2 0 01-2 2H5a2 2 0 01-2-2v-4"/>
                            <polyline points="7 10 12 15 17 10"/>
                            <line x1="12" y1="15" x2="12" y2="3"/>
                        </svg>
                        Export
                    </a>
                </div>
                <div class="sd-summary">
                    <span class="sd-stat">${summary.total_countries || 0} countries</span>
                    <span class="sd-stat">Avg official: ${summary.avg_official || '—'}%</span>
                    <span class="sd-stat">Avg estimated: ${summary.avg_estimated || '—'}%</span>
                    <span class="sd-stat">Avg gap: ${summary.avg_gap || '—'}pp</span>
                    <span class="sd-stat">Avg svc/exports: ${summary.avg_debt_service_pct || '—'}%</span>
                </div>
                <div class="sd-tier-row">${tierBadges}</div>
                <div class="sd-controls">
                    <select id="sd-region-filter" class="sd-select">${regionOpts}</select>
                    <select id="sd-tier-filter" class="sd-select">${tierOpts}</select>
                </div>
            </div>
            <div id="sd-content"></div>
        `;

        // Reset map state when switching into this view
        _sdMapState = null;

        const regionSelect = document.getElementById('sd-region-filter');
        const tierSelect = document.getElementById('sd-tier-filter');

        function onFilterChange() {
            const r = regionSelect.value, t = tierSelect.value;
            if (subview === 'map') {
                // Update map colors + opacity in place (no full re-render)
                _updateMapFilters(data, r, t);
                // Re-draw only the bar chart
                _drawDebtTopChart(_filterDebtCountries(data, r, t));
            } else {
                _renderDebtSubview(subview, data, r, t);
            }
        }

        regionSelect.addEventListener('change', onFilterChange);
        tierSelect.addEventListener('change', onFilterChange);

        _renderDebtSubview(subview, data, regionSelect.value, tierSelect.value);
    }

    function _filterDebtCountries(data, regionFilter, tierFilter) {
        let entries = Object.entries(data.countries);
        if (regionFilter !== 'all') {
            entries = entries.filter(([, c]) => c.region === regionFilter);
        }
        if (tierFilter !== 'all') {
            entries = entries.filter(([, c]) => c.risk_tier === tierFilter);
        }
        return entries;
    }

    function _renderDebtSubview(subview, data, regionFilter, tierFilter) {
        const container = document.getElementById('sd-content');
        if (!container) return;
        const filtered = _filterDebtCountries(data, regionFilter, tierFilter);

        switch (subview) {
            case 'map':
                _renderDebtMap(container, filtered, data, regionFilter, tierFilter);
                break;
            case 'ranking':
                _renderDebtRanking(container, filtered);
                break;
            case 'table':
                _renderDebtTable(container, filtered);
                break;
            default:
                _renderDebtMap(container, filtered, data, regionFilter, tierFilter);
        }
    }

    function _renderDebtMap(container, entries, data, regionFilter, tierFilter) {
        container.innerHTML = `
            <div class="sd-map-wrap" id="sd-map-wrap">
                <div id="sd-map-svg"></div>
                <div id="sd-map-tooltip" class="sd-tooltip hidden"></div>
                <div class="sd-map-legend">
                    <span>Low gap</span>
                    <div class="sd-legend-bar"></div>
                    <span>High gap</span>
                </div>
                <button id="sd-download-map" class="sd-download-btn" title="Download map as PNG">
                    <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">
                        <rect x="3" y="3" width="18" height="18" rx="2"/><circle cx="8.5" cy="8.5" r="1.5"/>
                        <path d="M21 15l-5-5L5 21"/>
                    </svg>
                    PNG
                </button>
            </div>
            <div class="sd-map-below">
                <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:10px">
                    <h3>Top 20 — Largest Shadow Debt Gaps</h3>
                    <button id="sd-download-chart" class="sd-download-btn-inline" title="Download chart as PNG">
                        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">
                            <rect x="3" y="3" width="18" height="18" rx="2"/><circle cx="8.5" cy="8.5" r="1.5"/>
                            <path d="M21 15l-5-5L5 21"/>
                        </svg>
                        PNG
                    </button>
                </div>
                <div id="sd-top-chart-wrap"><canvas id="sd-top-chart"></canvas></div>
            </div>
        `;

        if (typeof d3 === 'undefined') {
            document.getElementById('sd-map-svg').innerHTML =
                '<p style="text-align:center;color:var(--text-muted);padding:40px;">Map requires D3.js.</p>';
        } else {
            _drawDebtChoropleth(data, regionFilter, tierFilter);
        }
        _drawDebtTopChart(entries);

        // Wire download buttons
        document.getElementById('sd-download-map')?.addEventListener('click', _downloadDebtMap);
        document.getElementById('sd-download-chart')?.addEventListener('click', _downloadDebtChart);
    }

    async function _drawDebtChoropleth(data, regionFilter, tierFilter) {
        const svgContainer = document.getElementById('sd-map-svg');
        if (!svgContainer || typeof d3 === 'undefined') return;

        const width = 960, height = 500;

        // Clear any previous SVG
        d3.select('#sd-map-svg').selectAll('*').remove();

        const svg = d3.select('#sd-map-svg')
            .append('svg')
            .attr('viewBox', `0 0 ${width} ${height}`)
            .attr('preserveAspectRatio', 'xMidYMid meet')
            .style('width', '100%')
            .style('display', 'block');

        svg.append('rect').attr('width', width).attr('height', height).attr('fill', Theme.c('bg'));

        const g = svg.append('g');
        const projection = d3.geoNaturalEarth1().scale(160).translate([width / 2, height / 2 + 20]);
        const pathGen = d3.geoPath().projection(projection);

        // Build numeric-id → ISO3 code map
        let codeMap = {};
        try {
            const res = await fetch('/static/data/country_codes.json');
            const codes = await res.json();
            codes.forEach(c => {
                if (c['country-code'] && c['alpha-3']) {
                    codeMap[String(parseInt(c['country-code']))] = c['alpha-3'];
                }
            });
        } catch (e) {}

        // Gap lookup from full data (not filtered — filters just change opacity)
        const gapLookup = {};
        for (const [iso3, c] of Object.entries(data.countries)) {
            gapLookup[iso3] = c;
        }

        const colorScale = d3.scaleLinear()
            .domain([0, 10, 25, 50])
            .range([Theme.c('green-text'), Theme.c('amber'), Theme.c('orange-text'), Theme.c('red-text')])
            .clamp(true);

        // Build a Set of currently filtered ISO3 codes
        const filtered = _filterDebtCountries(data, regionFilter, tierFilter);
        const filteredSet = new Set(filtered.map(([iso3]) => iso3));

        try {
            const world = await d3.json('/static/vendor/world-atlas/countries-110m.json');
            const geoCountries = topojson.feature(world, world.objects.countries);

            const paths = g.selectAll('path.sd-country')
                .data(geoCountries.features)
                .join('path')
                .attr('class', 'sd-country')
                .attr('d', pathGen)
                .attr('fill', d => {
                    const iso3 = codeMap[String(d.id)];
                    const c = gapLookup[iso3];
                    if (!c || c.debt_gap_pp == null) return Theme.c('surface-2');
                    return colorScale(c.debt_gap_pp);
                })
                .attr('opacity', d => {
                    const iso3 = codeMap[String(d.id)];
                    if (!iso3 || !gapLookup[iso3]) return 0.3;
                    return filteredSet.has(iso3) ? 1 : 0.15;
                })
                .attr('stroke', Theme.c('rule-strong'))
                .attr('stroke-width', 0.5)
                .style('cursor', 'pointer');

            // Tooltip — use mouse position relative to the map container
            const mapWrap = document.getElementById('sd-map-wrap');
            const tooltip = document.getElementById('sd-map-tooltip');

            paths
                .on('mouseenter', function (event, d) {
                    const iso3 = codeMap[String(d.id)];
                    const c = gapLookup[iso3];
                    d3.select(this).attr('stroke', Theme.c('ink')).attr('stroke-width', 1.5).raise();

                    if (!c) {
                        tooltip.innerHTML = `<strong>${iso3 || '—'}</strong><br><span style="color:var(--ink-4)">No data</span>`;
                    } else {
                        const tc = TIER_COLORS[c.risk_tier] || TIER_COLORS.Low;
                        tooltip.innerHTML =
                            `<strong>${c.name}</strong>` +
                            `<span class="sd-tip-tier" style="background:${tc.bg};color:${tc.text}">${c.risk_tier}</span>` +
                            `<div class="sd-tip-grid">` +
                            `<span>Official</span><span>${c.official_debt_gdp != null ? c.official_debt_gdp.toFixed(1) + '%' : '—'}</span>` +
                            `<span>Estimated</span><span>${c.estimated_debt_gdp != null ? c.estimated_debt_gdp.toFixed(1) + '%' : '—'}</span>` +
                            `<span>Gap</span><span style="color:${c.debt_gap_pp > 10 ? Theme.c('amber') : Theme.c('ink-3')}">${c.debt_gap_pp != null ? c.debt_gap_pp.toFixed(1) + 'pp' : '—'}</span>` +
                            `</div>` +
                            (c.debt_service_pct_exports != null || c.interest_pct_revenue != null ? (
                            `<div style="margin-top:6px;padding-top:6px;border-top:1px solid color-mix(in srgb, var(--ink) 10%, transparent)">` +
                            `<span style="font-size:9px;color:var(--ink-4);text-transform:uppercase;letter-spacing:0.5px">Debt Service</span>` +
                            `<div class="sd-tip-grid" style="font-size:10px">` +
                            (c.debt_service_pct_exports != null ? `<span>Svc/Exports</span><span style="color:${c.debt_service_pct_exports > 25 ? Theme.c('amber') : Theme.c('ink-2')}">${c.debt_service_pct_exports.toFixed(0)}%</span>` : '') +
                            (c.interest_pct_revenue != null ? `<span>Int/Revenue</span><span style="color:${c.interest_pct_revenue > 15 ? Theme.c('amber') : Theme.c('ink-2')}">${c.interest_pct_revenue.toFixed(0)}%</span>` : '') +
                            (c.short_term_pct != null && c.short_term_pct > 15 ? `<span>ST share</span><span style="color:var(--amber)">${c.short_term_pct.toFixed(0)}%</span>` : '') +
                            `</div></div>`) : '');
                    }
                    tooltip.classList.remove('hidden');
                })
                .on('mousemove', function (event) {
                    if (!mapWrap || !tooltip) return;
                    const rect = mapWrap.getBoundingClientRect();
                    let x = event.clientX - rect.left + 14;
                    let y = event.clientY - rect.top - 10;
                    // Keep tooltip inside the map container
                    if (x + 220 > rect.width) x = event.clientX - rect.left - 230;
                    if (y < 0) y = 10;
                    tooltip.style.left = x + 'px';
                    tooltip.style.top = y + 'px';
                })
                .on('mouseleave', function () {
                    d3.select(this).attr('stroke', Theme.c('rule-strong')).attr('stroke-width', 0.5);
                    tooltip.classList.add('hidden');
                });

            // Zoom — use filter to allow mouse wheel scroll through page
            const zoom = d3.zoom()
                .scaleExtent([1, 8])
                .filter(event => {
                    // Only zoom on ctrl+wheel or pinch, not plain scroll
                    if (event.type === 'wheel') return event.ctrlKey;
                    return !event.button; // allow drag pan
                })
                .on('zoom', e => g.attr('transform', e.transform));
            svg.call(zoom);
            svg.on('dblclick.zoom', () =>
                svg.transition().duration(400).call(zoom.transform, d3.zoomIdentity));

            // Save state for filter updates
            _sdMapState = { paths, codeMap, gapLookup, colorScale, filteredSet };

        } catch (e) {
            svgContainer.innerHTML = '<p style="text-align:center;color:var(--text-muted);padding:40px;">Could not load map data</p>';
        }
    }

    function _updateMapFilters(data, regionFilter, tierFilter) {
        if (!_sdMapState || !_sdMapState.paths) return;
        const { paths, codeMap, gapLookup } = _sdMapState;

        // Rebuild filtered set
        const filtered = _filterDebtCountries(data, regionFilter, tierFilter);
        const filteredSet = new Set(filtered.map(([iso3]) => iso3));
        _sdMapState.filteredSet = filteredSet;

        // Update opacity only — no full re-render
        paths.transition().duration(300)
            .attr('opacity', d => {
                const iso3 = codeMap[String(d.id)];
                if (!iso3 || !gapLookup[iso3]) return 0.15;
                return filteredSet.has(iso3) ? 1 : 0.15;
            });
    }

    function _downloadDebtMap() {
        const svgEl = document.querySelector('#sd-map-svg svg');
        if (!svgEl) return;

        const width = 960, height = 560;

        // Clone SVG and inject title + legend for export
        const clone = svgEl.cloneNode(true);
        clone.setAttribute('viewBox', '0 0 ' + width + ' ' + height);
        clone.setAttribute('width', width);
        clone.setAttribute('height', height);
        clone.setAttribute('xmlns', 'http://www.w3.org/2000/svg');

        // Reset zoom — show full unzoomed map shifted down for title
        const mapGroup = clone.querySelector('g');
        if (mapGroup) mapGroup.setAttribute('transform', 'translate(0, 30)');
        const bgRect = clone.querySelector('rect');
        if (bgRect) bgRect.setAttribute('height', height);

        // Title
        const ns = 'http://www.w3.org/2000/svg';
        const title = document.createElementNS(ns, 'text');
        title.setAttribute('x', width / 2);
        title.setAttribute('y', 22);
        title.setAttribute('text-anchor', 'middle');
        title.setAttribute('fill', Theme.c('ink'));
        title.setAttribute('font-family', 'Arial, sans-serif');
        title.setAttribute('font-size', '16');
        title.setAttribute('font-weight', 'bold');
        title.textContent = 'Shadow Debt Indicator \u2014 ParraMacro';
        clone.appendChild(title);

        // Legend at bottom
        const ly = height - 25;
        const colors = [Theme.c('green-text'), Theme.c('amber'), Theme.c('orange-text'), Theme.c('red-text')];
        const sw = 30;
        const lx = width / 2 - (sw * colors.length) / 2;
        colors.forEach(function (c, i) {
            const r = document.createElementNS(ns, 'rect');
            r.setAttribute('x', lx + i * sw);
            r.setAttribute('y', ly);
            r.setAttribute('width', sw);
            r.setAttribute('height', 8);
            r.setAttribute('fill', c);
            clone.appendChild(r);
        });
        var lowLbl = document.createElementNS(ns, 'text');
        lowLbl.setAttribute('x', lx - 5); lowLbl.setAttribute('y', ly + 6);
        lowLbl.setAttribute('text-anchor', 'end'); lowLbl.setAttribute('fill', Theme.c('ink-3'));
        lowLbl.setAttribute('font-size', '10'); lowLbl.textContent = 'Low gap';
        clone.appendChild(lowLbl);
        var highLbl = document.createElementNS(ns, 'text');
        highLbl.setAttribute('x', lx + sw * colors.length + 5); highLbl.setAttribute('y', ly + 6);
        highLbl.setAttribute('fill', Theme.c('ink-3')); highLbl.setAttribute('font-size', '10');
        highLbl.textContent = 'High gap';
        clone.appendChild(highLbl);

        // Render to canvas → PNG download
        var serializer = new XMLSerializer();
        var svgStr = serializer.serializeToString(clone);
        var blob = new Blob([svgStr], { type: 'image/svg+xml;charset=utf-8' });
        var url = URL.createObjectURL(blob);

        var img = new Image();
        img.onload = function () {
            var canvas = document.createElement('canvas');
            canvas.width = width * 2;
            canvas.height = height * 2;
            var ctx = canvas.getContext('2d');
            ctx.scale(2, 2);
            ctx.drawImage(img, 0, 0, width, height);
            URL.revokeObjectURL(url);
            canvas.toBlob(function (pngBlob) {
                var a = document.createElement('a');
                a.href = URL.createObjectURL(pngBlob);
                a.download = 'shadow_debt_map.png';
                a.click();
                URL.revokeObjectURL(a.href);
            }, 'image/png');
        };
        img.src = url;
    }

    function _downloadDebtChart() {
        var chartCanvas = document.getElementById('sd-top-chart');
        if (!chartCanvas) return;

        var pad = 50;
        var canvas = document.createElement('canvas');
        canvas.width = chartCanvas.width;
        canvas.height = chartCanvas.height + pad;
        var ctx = canvas.getContext('2d');

        // Dark background
        ctx.fillStyle = Theme.c('bg');
        ctx.fillRect(0, 0, canvas.width, canvas.height);

        // Title
        ctx.fillStyle = Theme.c('ink');
        ctx.font = 'bold 24px Arial, sans-serif';
        ctx.textAlign = 'center';
        ctx.fillText('Top 20 Shadow Debt Gaps \u2014 ParraMacro', canvas.width / 2, 32);

        // Draw chart below title
        ctx.drawImage(chartCanvas, 0, pad);

        canvas.toBlob(function (blob) {
            var a = document.createElement('a');
            a.href = URL.createObjectURL(blob);
            a.download = 'shadow_debt_top20.png';
            a.click();
            URL.revokeObjectURL(a.href);
        }, 'image/png');
    }

    function _drawDebtTopChart(entries) {
        const canvas = document.getElementById('sd-top-chart');
        if (!canvas) return;

        if (_debtBarChart) { _debtBarChart.destroy(); _debtBarChart = null; }

        // Top 20 by gap
        const top20 = [...entries]
            .sort((a, b) => (b[1].debt_gap_pp || 0) - (a[1].debt_gap_pp || 0))
            .slice(0, 20);

        const labels = top20.map(([, c]) => c.name || c.iso3);
        const officialData = top20.map(([, c]) => c.official_debt_gdp || 0);
        const gapData = top20.map(([, c]) => c.debt_gap_pp || 0);

        _debtBarChart = new Chart(canvas, {
            type: 'bar',
            data: {
                labels,
                datasets: [
                    {
                        label: 'Official Debt (% GDP)',
                        data: officialData,
                        backgroundColor: Theme.c('blue-strong'),
                        borderRadius: 2,
                    },
                    {
                        label: 'Shadow Debt Gap (pp)',
                        data: gapData,
                        backgroundColor: Theme.c('red-strong'),
                        borderRadius: 2,
                    },
                ],
            },
            options: {
                indexAxis: 'y',
                responsive: true,
                maintainAspectRatio: false,
                plugins: {
                    legend: { labels: { color: Theme.c('ink-3'), font: { size: 11 } } },
                    tooltip: {
                        callbacks: {
                            label: ctx => `${ctx.dataset.label}: ${ctx.raw.toFixed(1)}${ctx.datasetIndex === 0 ? '%' : 'pp'}`,
                        },
                    },
                },
                scales: {
                    x: {
                        stacked: true,
                        grid: { color: Theme.c('surface-2') },
                        ticks: { color: Theme.c('ink-3'), font: { size: 10 } },
                        title: { display: true, text: '% of GDP', color: Theme.c('ink-4'), font: { size: 10 } },
                    },
                    y: {
                        stacked: true,
                        grid: { display: false },
                        ticks: { color: Theme.c('ink'), font: { size: 11 } },
                    },
                },
            },
        });
    }

    function _renderDebtRanking(container, entries) {
        const sorted = [...entries].sort((a, b) => (b[1].debt_gap_pp || 0) - (a[1].debt_gap_pp || 0));

        let rows = sorted.map(([iso3, c], i) => {
            const tier = c.risk_tier || 'Low';
            const tc = TIER_COLORS[tier];
            const gapWidth = Math.min(100, (c.debt_gap_pp || 0) / 60 * 100);
            return `
                <div class="sd-rank-row">
                    <span class="sd-rank-num">${i + 1}</span>
                    <span class="sd-rank-name">${c.name || iso3}</span>
                    <span class="sd-rank-tier" style="background:${tc.bg};color:${tc.text}">${tier}</span>
                    <div class="sd-rank-bar-wrap">
                        <div class="sd-rank-bar-official" style="width:${Math.min(100, (c.official_debt_gdp || 0) / 250 * 100)}%"></div>
                        <div class="sd-rank-bar-gap" style="width:${gapWidth}%"></div>
                    </div>
                    <span class="sd-rank-val">${(c.official_debt_gdp || 0).toFixed(0)}%</span>
                    <span class="sd-rank-gap">+${(c.debt_gap_pp || 0).toFixed(1)}pp</span>
                    <span class="sd-rank-svc" style="color:${(c.debt_service_pct_exports||0) > 25 ? Theme.c('amber') : Theme.c('ink-4')}">${c.debt_service_pct_exports != null ? c.debt_service_pct_exports.toFixed(0) + '%' : '—'}</span>
                </div>
            `;
        }).join('');

        container.innerHTML = `
            <div class="sd-ranking">
                <div class="sd-rank-header">
                    <span></span><span>Country</span><span>Tier</span>
                    <span>Official + Gap</span><span>Official</span><span>Gap</span><span>Svc/Exp</span>
                </div>
                ${rows}
            </div>
        `;
    }

    function _renderDebtTable(container, entries) {
        const sorted = [...entries].sort((a, b) => (b[1].estimated_debt_gdp || 0) - (a[1].estimated_debt_gdp || 0));

        let rows = sorted.map(([iso3, c]) => {
            const tier = c.risk_tier || 'Low';
            const tc = TIER_COLORS[tier];
            return `<tr>
                <td>${c.name || iso3}</td>
                <td>${iso3}</td>
                <td>${c.region || ''}</td>
                <td>${_fmtNum(c.official_debt_gdp)}%</td>
                <td class="sd-cell-est">${_fmtNum(c.estimated_debt_gdp)}%</td>
                <td class="sd-cell-gap" style="color:${(c.debt_gap_pp||0) > 10 ? Theme.c('amber') : Theme.c('ink-3')}">${_fmtNum(c.debt_gap_pp)}pp</td>
                <td><span class="sd-tier-cell" style="background:${tc.bg};color:${tc.text}">${tier}</span></td>
                <td style="color:${(c.debt_service_pct_exports||0) > 25 ? Theme.c('amber') : ''}">${_fmtNum(c.debt_service_pct_exports)}%</td>
                <td style="color:${(c.interest_pct_revenue||0) > 15 ? Theme.c('amber') : ''}">${_fmtNum(c.interest_pct_revenue)}%</td>
                <td>${_fmtNum(c.reserve_coverage_pct, '', '%', 0)}</td>
                <td>${_fmtNum(c.short_term_debt_usd_bn, '$', 'B')}</td>
                <td>${_fmtNum(c.long_term_debt_usd_bn, '$', 'B')}</td>
                <td>${_fmtNum(c.short_term_pct)}%</td>
            </tr>`;
        }).join('');

        container.innerHTML = `
            <div class="sd-table-wrap">
                <table class="sd-table">
                    <thead>
                        <tr>
                            <th>Country</th><th>ISO3</th><th>Region</th>
                            <th>Official<br>(%GDP)</th><th>Estimated<br>(%GDP)</th><th>Gap</th>
                            <th>Tier</th>
                            <th>Svc/<br>Exports</th><th>Int/<br>Revenue</th><th>Reserve<br>Cover</th>
                            <th>ST Debt<br>($B)</th><th>LT Debt<br>($B)</th><th>ST %</th>
                        </tr>
                    </thead>
                    <tbody>${rows}</tbody>
                </table>
            </div>
        `;
    }

    function _fmtNum(val, prefix, suffix, dec) {
        if (val == null) return '—';
        const d = dec != null ? dec : 1;
        return (prefix || '') + val.toFixed(d) + (suffix || '');
    }


    // ══════════════════════════════════════════════════════
    // FERTILIZER & EM INFLATION IMPACT
    // ══════════════════════════════════════════════════════

    function renderFertilizerEM(ds) {
        const data = PD.getCached(ds.api);
        if (!data || !data.countries) return;

        const panel = document.getElementById('active-panel');
        const subview = state.subview || 'ranking';

        // Build header with export button
        const exportBtn = ds.exportUrl
            ? `<a href="${ds.exportUrl}" style="display:inline-flex;align-items:center;gap:6px;padding:6px 14px;background:var(--surface-2);color:var(--ink-3);border:1px solid var(--rule-strong);border-radius:6px;font-size:12px;text-decoration:none;cursor:pointer;transition:all .15s;" onmouseover="this.style.background='var(--ink-5)';this.style.color='var(--ink-strong)'" onmouseout="this.style.background='var(--surface-2)';this.style.color='var(--ink-3)'"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M21 15v4a2 2 0 01-2 2H5a2 2 0 01-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>Excel</a>`
            : '';

        panel.innerHTML = `
            <div style="display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:16px;">
                <div>
                    <h2 style="color:var(--ink-strong);font-size:20px;font-weight:700;margin:0;">${ds.label}</h2>
                    <p style="color:var(--ink-4);font-size:12px;margin:4px 0 0;">${ds.source} — ${ds.sourceDetail || ''}</p>
                </div>
                ${exportBtn}
            </div>
            <div id="fert-em-content"></div>
        `;

        const content = document.getElementById('fert-em-content');
        if (subview === 'ranking')    _renderFertEMRanking(content, data);
        else if (subview === 'fertilizer') _renderFertPrices(content, data);
        else if (subview === 'scenarios')  _renderFertEMScenarios(content, data);
    }

    function _tierColor(tier) {
        if (tier.includes('SEVERE')) return { bg: Theme.c('red-soft'), text: Theme.c('red-tint'), badge: Theme.c('red') };
        if (tier.includes('HIGH'))   return { bg: Theme.c('orange-soft'), text: Theme.c('orange-tint'), badge: Theme.c('amber') };
        if (tier.includes('MODERATE')) return { bg: Theme.c('amber-soft'), text: Theme.c('amber-tint'), badge: Theme.c('amber') };
        return { bg: Theme.c('green-soft'), text: Theme.c('green-tint'), badge: Theme.c('green') };
    }

    function _renderFertEMRanking(panel, data) {
        const summary = data.summary || {};
        const countries = data.countries || {};

        // Sort by total impact
        const sorted = Object.entries(countries).sort((a, b) =>
            (b[1].total_addl_cpi_pp || 0) - (a[1].total_addl_cpi_pp || 0)
        );

        // Summary cards
        let html = `
            <div style="display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin-bottom: 20px;">
                <div style="background: var(--surface-2); border-radius: 8px; padding: 16px; text-align: center;">
                    <div style="color: var(--ink-3); font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em;">Countries Analyzed</div>
                    <div style="color: var(--ink-strong); font-size: 28px; font-weight: 700; margin-top: 4px;">${summary.total_countries || 0}</div>
                </div>
                <div style="background: var(--surface-2); border-radius: 8px; padding: 16px; text-align: center;">
                    <div style="color: var(--ink-3); font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em;">Blended Fert Shock</div>
                    <div style="color: var(--red); font-size: 28px; font-weight: 700; margin-top: 4px;">+${(summary.blended_fert_shock_pct || 0).toFixed(0)}%</div>
                </div>
                <div style="background: var(--surface-2); border-radius: 8px; padding: 16px; text-align: center;">
                    <div style="color: var(--ink-3); font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em;">Brent YoY</div>
                    <div style="color: var(--amber); font-size: 28px; font-weight: 700; margin-top: 4px;">+${(summary.brent_yoy_pct || 0).toFixed(0)}%</div>
                </div>
                <div style="background: var(--surface-2); border-radius: 8px; padding: 16px; text-align: center;">
                    <div style="color: var(--ink-3); font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em;">Severe Impact</div>
                    <div style="color: var(--red); font-size: 28px; font-weight: 700; margin-top: 4px;">${(summary.tier_counts || {})['Tier 1'] || 0}</div>
                    <div style="color: var(--ink-3); font-size: 10px;">countries</div>
                </div>
            </div>
        `;

        // Ranking table
        html += `<div style="overflow-x: auto;">
        <table style="width: 100%; border-collapse: collapse; font-size: 13px;">
            <thead>
                <tr style="background: var(--surface-2); color: var(--ink-3); font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em;">
                    <th style="padding: 10px 8px; text-align: left;">#</th>
                    <th style="padding: 10px 8px; text-align: left;">Country</th>
                    <th style="padding: 10px 8px; text-align: left;">Region</th>
                    <th style="padding: 10px 8px; text-align: center;">Tier</th>
                    <th style="padding: 10px 8px; text-align: center;">Energy (pp)</th>
                    <th style="padding: 10px 8px; text-align: center;">Food/Fert (pp)</th>
                    <th style="padding: 10px 8px; text-align: center;">Total (pp)</th>
                    <th style="padding: 10px 8px; text-align: center;">Current CPI</th>
                    <th style="padding: 10px 8px; text-align: center;">Est. CPI</th>
                </tr>
            </thead>
            <tbody>`;

        sorted.forEach(([name, c], i) => {
            const tc = _tierColor(c.impact_tier || '');
            const tierLabel = (c.impact_tier || '').split(' — ')[1] || c.impact_tier || '';
            html += `
                <tr style="border-bottom: 1px solid var(--rule); ${i < 5 ? 'font-weight: 600;' : ''}">
                    <td style="padding: 8px; color: var(--ink-4);">${i + 1}</td>
                    <td style="padding: 8px; color: var(--ink-strong);">${name}</td>
                    <td style="padding: 8px; color: var(--ink-3); font-size: 12px;">${c.region || ''}</td>
                    <td style="padding: 8px; text-align: center;">
                        <span style="background: ${tc.badge}22; color: ${tc.badge}; padding: 2px 8px; border-radius: 10px; font-size: 11px; font-weight: 600;">${tierLabel}</span>
                    </td>
                    <td style="padding: 8px; text-align: center; color: var(--ink-3);">+${(c.energy_impact_pp || 0).toFixed(1)}</td>
                    <td style="padding: 8px; text-align: center; color: var(--amber);">+${(c.food_fert_impact_pp || 0).toFixed(1)}</td>
                    <td style="padding: 8px; text-align: center; color: var(--red); font-weight: 700;">+${(c.total_addl_cpi_pp || 0).toFixed(1)}</td>
                    <td style="padding: 8px; text-align: center; color: var(--ink-3);">${(c.current_cpi || 0).toFixed(0)}%</td>
                    <td style="padding: 8px; text-align: center; color: var(--ink-strong); font-weight: 600;">${(c.new_est_cpi || 0).toFixed(0)}%</td>
                </tr>`;
        });

        html += '</tbody></table></div>';
        html += '<p style="color: var(--ink-4); font-size: 11px; margin-top: 12px;">Estimated additional CPI inflation (percentage points) from combined energy and fertilizer cost-push. Transmission lag: 6-12 months. Food impact peaks late 2026 / early 2027.</p>';

        panel.innerHTML = html;
    }

    function _renderFertPrices(panel, data) {
        const ferts = data.fertilizer_forecasts || {};
        const quarters = ['Q1', 'Q2', 'Q3', 'Q4', 'FY 2026'];
        const scenarios = ['Base Case', 'Severe Case', 'Worst Case', 'Weighted Avg'];
        const scenarioColors = { 'Base Case': Theme.c('blue'), 'Severe Case': Theme.c('amber'), 'Worst Case': Theme.c('red'), 'Weighted Avg': Theme.c('green') };

        let html = '';
        for (const fertName of ['Urea', 'DAP', 'Potash']) {
            const fert = ferts[fertName];
            if (!fert) continue;

            html += `
                <div style="margin-bottom: 24px;">
                    <div style="display: flex; align-items: baseline; gap: 12px; margin-bottom: 8px;">
                        <h3 style="color: var(--ink-strong); font-size: 16px; font-weight: 700; margin: 0;">${fertName}</h3>
                        <span style="color: var(--ink-4); font-size: 12px;">${fert.unit || '$/ton'}</span>
                        <span style="color: var(--red); font-size: 13px; font-weight: 600;">+${fert.yoy_pct || 0}% YoY</span>
                        <span style="color: var(--ink-4); font-size: 12px;">2025 baseline: $${fert.baseline_2025 || 0}</span>
                    </div>
                    <table style="width: 100%; border-collapse: collapse; font-size: 13px;">
                        <thead>
                            <tr style="background: var(--surface-2); color: var(--ink-3); font-size: 11px; text-transform: uppercase;">
                                <th style="padding: 8px; text-align: left;">Scenario</th>
                                ${quarters.map(q => `<th style="padding: 8px; text-align: center;">${q}</th>`).join('')}
                            </tr>
                        </thead>
                        <tbody>`;

            for (const s of scenarios) {
                const prices = (fert.scenarios || {})[s] || {};
                const color = scenarioColors[s] || Theme.c('ink-3');
                const bold = s === 'Weighted Avg' ? 'font-weight: 700;' : '';
                html += `<tr style="border-bottom: 1px solid var(--rule); ${bold}">
                    <td style="padding: 8px; color: ${color};">${s}</td>
                    ${quarters.map(q => `<td style="padding: 8px; text-align: center; color: var(--ink);">${prices[q] != null ? '$' + prices[q].toLocaleString() : '—'}</td>`).join('')}
                </tr>`;
            }

            html += '</tbody></table></div>';
        }

        html += `<div style="background: var(--surface-2); border-radius: 8px; padding: 12px; margin-top: 8px;">
            <span style="color: var(--ink-3); font-size: 12px;">Blended fertilizer shock (N 60% / P 25% / K 15%): </span>
            <span style="color: var(--red); font-weight: 700;">+${(ferts.blended_yoy_pct || 0).toFixed(1)}% YoY</span>
        </div>`;

        panel.innerHTML = html;
    }

    function _renderFertEMScenarios(panel, data) {
        const countries = data.countries || {};
        const scenarios = ['Base Case', 'Severe Case', 'Worst Case'];
        const scenarioColors = { 'Base Case': Theme.c('blue'), 'Severe Case': Theme.c('amber'), 'Worst Case': Theme.c('red') };

        // Sort by worst case total
        const sorted = Object.entries(countries).sort((a, b) => {
            const aWC = (a[1].scenarios || {})['Worst Case'] || {};
            const bWC = (b[1].scenarios || {})['Worst Case'] || {};
            return (bWC.total_pp || 0) - (aWC.total_pp || 0);
        });

        let html = `<div style="overflow-x: auto;">
        <table style="width: 100%; border-collapse: collapse; font-size: 13px;">
            <thead>
                <tr style="background: var(--surface-2); color: var(--ink-3); font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em;">
                    <th style="padding: 10px 8px; text-align: left;" rowspan="2">Country</th>
                    <th style="padding: 6px 8px; text-align: center; color: var(--blue); border-bottom: 1px solid var(--rule-strong);" colspan="2">Base Case</th>
                    <th style="padding: 6px 8px; text-align: center; color: var(--amber); border-bottom: 1px solid var(--rule-strong);" colspan="2">Severe</th>
                    <th style="padding: 6px 8px; text-align: center; color: var(--red); border-bottom: 1px solid var(--rule-strong);" colspan="2">Worst Case</th>
                </tr>
                <tr style="background: var(--surface-2); color: var(--ink-4); font-size: 10px;">
                    <th style="padding: 4px 8px; text-align: center;">Food (pp)</th>
                    <th style="padding: 4px 8px; text-align: center;">Total (pp)</th>
                    <th style="padding: 4px 8px; text-align: center;">Food (pp)</th>
                    <th style="padding: 4px 8px; text-align: center;">Total (pp)</th>
                    <th style="padding: 4px 8px; text-align: center;">Food (pp)</th>
                    <th style="padding: 4px 8px; text-align: center;">Total (pp)</th>
                </tr>
            </thead>
            <tbody>`;

        sorted.forEach(([name, c], i) => {
            const sc = c.scenarios || {};
            html += `<tr style="border-bottom: 1px solid var(--rule); ${i < 5 ? 'font-weight: 600;' : ''}">
                <td style="padding: 8px; color: var(--ink-strong);">${name}</td>`;

            for (const s of scenarios) {
                const d = sc[s] || {};
                const color = scenarioColors[s];
                html += `
                    <td style="padding: 8px; text-align: center; color: var(--ink-3);">+${(d.food_pp || 0).toFixed(1)}</td>
                    <td style="padding: 8px; text-align: center; color: ${color}; font-weight: 600;">+${(d.total_pp || 0).toFixed(1)}</td>`;
            }

            html += '</tr>';
        });

        html += '</tbody></table></div>';
        html += '<p style="color: var(--ink-4); font-size: 11px; margin-top: 12px;">Scenario weights: Base Case 70% | Severe Case 20% | Worst Case 10%. All values in percentage points of additional CPI inflation.</p>';

        panel.innerHTML = html;
    }


    // ══════════════════════════════════════════════════════
    // INSURANCE / REINSURANCE INFLATION (LOGIN-GATED)
    // ══════════════════════════════════════════════════════

    // ── Insurance inflation helpers ────────────────────────────────────────

    function _insAggregateToQuarterly(points) {
        const buckets = {};
        for (const p of points) {
            const q = Math.ceil(p.month / 3);
            const key = p.year + '-Q' + q;
            if (!buckets[key]) buckets[key] = { year: p.year, quarter: q, values: [], date: key };
            buckets[key].values.push(p.value);
        }
        return Object.values(buckets)
            .map(b => ({ year: b.year, month: b.quarter * 3, quarter: 'Q' + b.quarter,
                         value: Math.round((b.values.reduce((a, c) => a + c, 0) / b.values.length) * 100) / 100,
                         date: b.date }))
            .sort((a, b) => a.year - b.year || a.quarter - b.quarter);
    }

    function _insComputeQoQ(rawPoints, isQuarterlyNative) {
        let qPoints;
        if (isQuarterlyNative) {
            qPoints = rawPoints.map(p => ({...p})).sort((a, b) => a.year - b.year || a.month - b.month);
        } else {
            // Aggregate monthly indices to quarterly averages
            const buckets = {};
            for (const p of rawPoints) {
                const q = Math.ceil(p.month / 3);
                const key = p.year + '-Q' + q;
                if (!buckets[key]) buckets[key] = { year: p.year, quarter: q, values: [], date: key };
                buckets[key].values.push(p.value);
            }
            qPoints = Object.values(buckets)
                .map(b => ({ year: b.year, quarter: b.quarter, month: b.quarter * 3,
                             value: b.values.reduce((a, c) => a + c, 0) / b.values.length,
                             date: b.date }))
                .sort((a, b) => a.year - b.year || a.quarter - b.quarter);
        }

        const byQ = {};
        for (const p of qPoints) {
            const q = p.quarter || Math.ceil(p.month / 3);
            byQ[p.year + '-' + q] = p.value;
        }

        const result = [];
        for (const p of qPoints) {
            const q = typeof p.quarter === 'number' ? p.quarter : parseInt(String(p.quarter).replace('Q', ''));
            let prevQ = q - 1, prevYear = p.year;
            if (prevQ === 0) { prevQ = 4; prevYear--; }
            const prevVal = byQ[prevYear + '-' + prevQ];
            if (prevVal != null && prevVal !== 0) {
                const qoq = ((p.value - prevVal) / Math.abs(prevVal)) * 100;
                result.push({ ...p, value: Math.round(qoq * 100) / 100 });
            }
        }
        return result;
    }

    function _insGetPoints(key, data, freq, comp) {
        const seriesMeta = data.series_meta || {};
        const meta = seriesMeta[key] || {};
        const isQuarterly = meta.freq === 'Q';

        if (comp === 'qoq') {
            const raw = (data.series_raw || {})[key] || [];
            return raw.length ? _insComputeQoQ(raw, isQuarterly) : [];
        }
        // YoY mode (or level fallback)
        let points = (data.series || {})[key] || [];
        if (freq === 'quarterly' && !isQuarterly && points.length) {
            points = _insAggregateToQuarterly(points);
        }
        return points;
    }

    // ── Main insurance renderer ─────────────────────────────────────────────

    function renderInsuranceInflation(ds) {
        const data = PD.getCached(ds.api);
        if (!data || !data.series) return;

        const subview = state.subview || 'medical';
        const categories = data.categories || {};
        const catInfo = categories[subview];
        if (!catInfo) return;

        const freq = state.freq || 'quarterly';
        const comp = state.view || 'yoy';
        const compLabel = comp === 'qoq' ? 'QoQ %' : 'YoY %';
        const freqLabel = freq === 'quarterly' ? 'Quarterly' : (freq === 'yearly' ? 'Yearly' : 'Monthly');

        const allSeriesKeys = catInfo.series || [];
        const seriesMeta = data.series_meta || {};
        const insRegion = state.insRegion || 'all';

        // Filter series by region
        const seriesKeys = allSeriesKeys.filter(key => {
            if (insRegion === 'all') return true;
            if (insRegion === 'us') return key.startsWith('us_');
            if (insRegion === 'uk') return key.startsWith('uk_');
            if (insRegion === 'eu') return key.startsWith('eu_') || key.startsWith('nl_') || key.startsWith('it_');
            return true;
        });

        const regionLabel = insRegion === 'all' ? 'All' : insRegion.toUpperCase();

        // Update title
        const titleEl = document.getElementById('panel-title');
        if (titleEl) titleEl.textContent = `${catInfo.label} — ${compLabel} Change (${freqLabel}, ${regionLabel})`;

        // Update export button URL with current params
        const exportBtn = document.querySelector('.export-btn-data');
        if (exportBtn && ds.exportUrl) {
            exportBtn.href = `${ds.exportUrl}?freq=${freq}&comparison=${comp}&region=${insRegion}`;
        }

        // Hide loading
        const loadEl = document.getElementById('panel-loading');
        if (loadEl) loadEl.style.display = 'none';

        // Build chart datasets and collect all dates for chronological sorting
        const COLORS = [Theme.c('red'),Theme.c('amber'),Theme.c('green'),Theme.c('blue'),Theme.c('violet'),Theme.c('cyan'),Theme.c('orange'),Theme.c('red-text'),Theme.c('green'),Theme.c('ink-4'),Theme.c('amber-text'),Theme.c('violet')];
        const chartDatasets = [];
        const allDates = new Set();

        // Helper: convert date string to sortable number
        function _dateSortKey(d) {
            // "2024-03" → 202403, "2024-Q1" → 202403
            const parts = d.split('-');
            const year = parseInt(parts[0]) || 0;
            const part2 = parts[1] || '';
            if (part2.startsWith('Q')) {
                return year * 100 + parseInt(part2.replace('Q', '')) * 3;
            }
            return year * 100 + (parseInt(part2) || 0);
        }

        seriesKeys.forEach((key, i) => {
            const meta = seriesMeta[key] || {};
            const points = _insGetPoints(key, data, freq, comp);
            if (!points.length) return;

            points.forEach(p => allDates.add(p.date));

            chartDatasets.push({
                label: meta.label || key,
                data: points.map(p => ({ x: p.date, y: p.value })),
                borderColor: meta.color || COLORS[i % COLORS.length],
                backgroundColor: 'transparent',
                borderWidth: 2,
                fill: false,
                pointRadius: 1,
                pointHitRadius: 8,
                tension: 0,
                borderDash: meta.approximate ? [5, 5] : [],
            });
        });

        // Sort all dates chronologically
        const sortedLabels = [...allDates].sort((a, b) => _dateSortKey(a) - _dateSortKey(b));

        // Render chart
        const canvas = document.getElementById('panel-chart');
        if (canvas && chartDatasets.length > 0) {
            PD.destroyChart('main');
            const ctx = canvas.getContext('2d');
            const chart = new Chart(ctx, {
                type: 'line',
                data: { labels: sortedLabels, datasets: chartDatasets },
                options: {
                    responsive: true,
                    maintainAspectRatio: false,
                    interaction: { mode: 'index', intersect: false },
                    plugins: {
                        legend: {
                            position: 'bottom',
                            labels: { color: Theme.c('ink-3'), font: { size: 11 }, boxWidth: 20, padding: 12 }
                        },
                        tooltip: {
                            backgroundColor: Theme.c('surface-2'),
                            titleColor: Theme.c('ink-strong'),
                            bodyColor: Theme.c('ink-3'),
                            borderColor: Theme.c('rule-strong'),
                            borderWidth: 1,
                            callbacks: {
                                label: ctx => `${ctx.dataset.label}: ${ctx.parsed.y != null ? ctx.parsed.y.toFixed(1) + '%' : '—'}`
                            }
                        }
                    },
                    scales: {
                        x: {
                            type: 'category',
                            ticks: { color: Theme.c('ink-4'), font: { size: 10 }, maxTicksLimit: 24 },
                            grid: { color: Theme.c('surface-2') }
                        },
                        y: {
                            title: { display: true, text: compLabel, color: Theme.c('ink-4'), font: { size: 11 } },
                            ticks: { color: Theme.c('ink-4'), font: { size: 10 }, callback: v => v.toFixed(0) + '%' },
                            grid: { color: Theme.c('surface-2') }
                        }
                    }
                }
            });
            PD.charts['main'] = chart;
        }

        // Render data table
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (!thead || !tbody) return;

        thead.innerHTML = `<tr>
            <th style="text-align:left;">Series</th><th>Source</th><th>Freq</th>
            <th>Latest ${compLabel}</th><th>Date</th><th>Points</th>
        </tr>`;

        let tbHtml = '';
        seriesKeys.forEach((key, i) => {
            const meta = seriesMeta[key] || {};
            const points = _insGetPoints(key, data, freq, comp);
            const latest = points.length ? points[points.length - 1] : null;
            const approx = '';
            const bg = i % 2 === 0 ? 'background:color-mix(in srgb, var(--surface) 25%, transparent);' : '';

            tbHtml += `<tr style="border-bottom:1px solid var(--rule);${bg}">
                <td style="padding:8px;color:var(--ink-strong);">
                    <span style="display:inline-block;width:10px;height:10px;border-radius:50%;background:${meta.color || Theme.c('ink-3')};margin-right:8px;"></span>
                    ${meta.label || key}${approx}
                </td>
                <td style="padding:8px;text-align:center;color:var(--ink-4);font-size:12px;">${meta.source || ''}</td>
                <td style="padding:8px;text-align:center;color:var(--ink-4);font-size:12px;">${(freq === 'quarterly' || comp === 'qoq') ? 'Q' : (meta.freq || 'M')}</td>
                <td style="padding:8px;text-align:center;color:${latest && latest.value > 0 ? Theme.c('red') : Theme.c('green')};font-weight:600;">${latest ? latest.value.toFixed(1) + '%' : '—'}</td>
                <td style="padding:8px;text-align:center;color:var(--ink-3);font-size:12px;">${latest ? latest.date : '—'}</td>
                <td style="padding:8px;text-align:center;color:var(--ink-4);font-size:12px;">${points.length}</td>
            </tr>`;
        });
        tbody.innerHTML = tbHtml;
    }

    // ══════════════════════════════════════════════════════
    // EM EXTERNAL VULNERABILITY METRICS — Bubble Chart
    // ══════════════════════════════════════════════════════
    //
    // X: Foreign Reserves / Short-Term External Debt (%)
    // Y: Basic Balance = Current Account + Net FDI (% of GDP)
    // Bubble size: Nominal GDP (USD)
    // Color: EM (red) vs. non-EM (blue)
    // Selection: Top 40 EM default; all EMs / all countries / custom toggle.

    function _emSelectedISO(data) {
        const mode = state.emUniverse || 'em40';
        const all = data.countries || {};
        if (mode === 'custom') {
            // Once the user has touched the custom picker, respect their
            // exact selection — including an empty list (don't fall back).
            if (state.emCustomTouched) {
                return (state.countries || []).filter(i => all[i]);
            }
            if (state.countries && state.countries.length) {
                return state.countries.filter(i => all[i]);
            }
        }
        if (mode === 'all') {
            return Object.keys(all);
        }
        if (mode === 'em') {
            return (data.em_countries || []).filter(i => all[i]);
        }
        // em40 default
        return (data.default_em_countries || []).filter(i => all[i]);
    }

    function _emFormatUsd(v) {
        if (v == null) return '—';
        const abs = Math.abs(v);
        if (abs >= 1e12) return '$' + (v / 1e12).toFixed(2) + 'T';
        if (abs >= 1e9) return '$' + (v / 1e9).toFixed(1) + 'B';
        if (abs >= 1e6) return '$' + (v / 1e6).toFixed(1) + 'M';
        return '$' + v.toFixed(0);
    }

    function renderEmReserves(ds) {
        const data = PD.getCached(ds.api);
        const panel = document.getElementById('active-panel');
        if (!panel) return;
        if (!data || !data.countries) {
            panel.innerHTML = '<p style="color:var(--text-muted);padding:24px;">' +
                'Monthly reserves data is unavailable right now.</p>';
            return;
        }

        const meta = data.meta || {};
        const countries = data.countries;
        const order = (data.order && data.order.length)
            ? data.order
            : Object.keys(countries);
        const periods = data.periods || [];
        // Show the most recent 12 months as columns (newest on the right).
        const months = periods.slice(-12);

        const fmtBn = v => (v == null || isNaN(v))
            ? '<span style="color:var(--text-muted)">—</span>'
            : Number(v).toLocaleString(undefined, { minimumFractionDigits: 1, maximumFractionDigits: 1 });
        const fmtPct = v => {
            if (v == null || isNaN(v)) return '<span style="color:var(--text-muted)">—</span>';
            const c = v > 0 ? Theme.c('green-text') : (v < 0 ? Theme.c('red-text') : 'var(--text-muted)');
            const s = (v > 0 ? '+' : '') + Number(v).toFixed(1) + '%';
            return `<span style="color:${c}">${s}</span>`;
        };
        const monthLabel = p => {
            // "2025-05" → "May '25"
            const m = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun',
                       'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
            const parts = (p || '').split('-');
            if (parts.length < 2) return p || '';
            const mi = parseInt(parts[1], 10) - 1;
            return (m[mi] || parts[1]) + " '" + parts[0].slice(2);
        };

        const cbCount = (meta.direct_cb_countries || []).length;

        const controlsHtml = (typeof buildControlsHtml === 'function') ? buildControlsHtml(ds) : '';
        const exportBtn = ds.exportUrl
            ? '<a href="' + ds.exportUrl + '" class="export-btn-data" title="Download Excel">' +
              '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">' +
              '<path d="M21 15v4a2 2 0 01-2 2H5a2 2 0 01-2-2v-4"/>' +
              '<polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/>' +
              '</svg>Excel</a>'
            : '';

        // Header cells for the month columns.
        const monthHead = months.map(p =>
            `<th class="emr-num" title="${p}">${monthLabel(p)}</th>`).join('');

        const rowsHtml = order.map(iso => {
            const r = countries[iso];
            if (!r) return '';
            const series = r.series || {};
            const monthCells = months.map(p =>
                `<td class="emr-num">${fmtBn(series[p])}</td>`).join('');
            const isCB = r.source_tier === 'central_bank';
            const badge = isCB
                ? '<span class="emr-badge emr-badge-cb" title="' + (r.source || '') + '">CB</span>'
                : '<span class="emr-badge emr-badge-imf" title="' + (r.source || '') + '">IMF</span>';
            return '<tr>' +
                `<td class="emr-country" title="${iso}">${r.name || iso}</td>` +
                monthCells +
                `<td class="emr-num emr-latest">${fmtBn(r.latest_usd_bn)}</td>` +
                `<td class="emr-num">${fmtPct(r.mom_pct)}</td>` +
                `<td class="emr-num">${fmtPct(r.yoy_pct)}</td>` +
                `<td class="emr-src">${badge} <span class="emr-src-period">${r.latest_period || ''}</span></td>` +
                '</tr>';
        }).join('');

        panel.innerHTML = `
            <div class="data-section-header">
                <div>
                    <h1 class="data-title" id="panel-title">${ds.label}</h1>
                    <p class="data-source">${ds.source} &mdash; ${ds.sourceDetail || ''}</p>
                </div>
                <div class="data-controls" id="panel-controls">
                    ${controlsHtml}
                    ${exportBtn}
                </div>
            </div>
            <div class="emr-summary">
                <span class="emr-stat"><strong>${meta.country_count || order.length}</strong> emerging markets</span>
                <span class="emr-stat">Latest month: <strong>${meta.latest_period || '—'}</strong></span>
                <span class="emr-stat"><strong>${cbCount}</strong> via direct central-bank feed</span>
                <span class="emr-stat">Units: USD&nbsp;billion (total reserves, incl. gold)</span>
            </div>
            <div class="emr-table-wrap">
                <table class="emr-table">
                    <thead>
                        <tr>
                            <th class="emr-country">Country</th>
                            ${monthHead}
                            <th class="emr-num emr-latest">Latest</th>
                            <th class="emr-num">MoM</th>
                            <th class="emr-num">YoY</th>
                            <th class="emr-src">Source</th>
                        </tr>
                    </thead>
                    <tbody>${rowsHtml}</tbody>
                </table>
            </div>
            <p class="emr-foot">CB = latest print sourced directly from the country's central bank
            (Brazil · Mexico · Türkiye); IMF = IMF monthly reserves template (central-bank
            submissions). MoM / YoY computed on months present in the series.</p>
        `;
    }

    function renderEmVulnerability(ds) {
        const data = PD.getCached(ds.api);
        if (!data || !data.countries) return;

        const panel = document.getElementById('active-panel');
        if (!panel) return;

        // Pick countries to plot
        const allCountries = data.countries;
        let selected = _emSelectedISO(data);
        // Need at least the basic-balance value to place a Y coord. Countries
        // without a reserves/ST-debt ratio (typically advanced economies — WB
        // doesn't collect short-term external debt for them) get plotted at
        // the chart's right edge with a tooltip note.
        const plottableWithRatio = selected.filter(iso => {
            const c = allCountries[iso];
            return c && c.reserves_to_st_debt_pct != null && c.basic_balance_pct_gdp != null;
        });
        const plottableNoRatio = selected.filter(iso => {
            const c = allCountries[iso];
            return c && c.reserves_to_st_debt_pct == null && c.basic_balance_pct_gdp != null;
        });
        const plottable = plottableWithRatio.concat(plottableNoRatio);
        const missing = selected.length - plottable.length;
        // Visual clip: ratios above 1500% are already "off the charts safe"
        // (Gulf states, some AEs), so we plot them at the clip line instead
        // of letting them stretch the X axis out to 4000%+. Negative ratios
        // (NIR < 0 for Turkey / Argentina) pass through unchanged — they
        // belong in the bottom-left "most vulnerable" zone which is the
        // entire point of this chart.
        const VISUAL_MAX_RATIO = 1500;
        const fallbackX = VISUAL_MAX_RATIO;
        function clipRatio(v) {
            if (v == null) return null;
            return v > VISUAL_MAX_RATIO ? VISUAL_MAX_RATIO : v;
        }
        // Dynamic X-axis min: 0 unless some ratio is negative, then extend
        // left with padding so the point isn't flush against the axis.
        const realRatios = plottableWithRatio
            .map(i => allCountries[i].reserves_to_st_debt_pct)
            .filter(v => v != null);
        const minRatioShown = realRatios.length ? Math.min(...realRatios) : 0;
        const xAxisMin = minRatioShown >= 0
            ? 0
            : Math.floor((minRatioShown * 1.2) / 100) * 100;

        // Bubble scaling — radius proportional to sqrt(GDP) so that area ~ GDP
        const gdpValues = plottable.map(i => allCountries[i].gdp_usd || 0).filter(v => v > 0);
        const maxGdp = gdpValues.length ? Math.max(...gdpValues) : 1;
        const minR = 6;
        const maxR = 42;

        function radiusFor(gdp) {
            if (!gdp || gdp <= 0) return minR;
            const norm = Math.sqrt(gdp / maxGdp);
            return Math.max(minR, Math.min(maxR, minR + (maxR - minR) * norm));
        }

        // Build Chart.js datasets — split EM vs. non-EM for color coding
        const emColor = Theme.c('red', 0.55);      // red/salmon (EM) like the AIG chart
        const emBorder = Theme.c('red-strong');
        const dmColor = Theme.c('blue', 0.55);     // blue (non-EM)
        const dmBorder = Theme.c('blue-strong');

        function pointFor(iso) {
            const c = allCountries[iso];
            const ratio = c.reserves_to_st_debt_pct;
            return {
                x: ratio != null ? clipRatio(ratio) : fallbackX,
                xClipped: ratio != null && ratio > VISUAL_MAX_RATIO,
                y: c.basic_balance_pct_gdp,
                r: radiusFor(c.gdp_usd),
                iso: iso,
                name: c.name || iso,
                ca: c.ca_pct_gdp,
                caSource: c.ca_source,
                caYear: c.ca_year,
                fdi: c.fdi_pct_gdp,
                fdiNote: c.fdi_note,
                basic: c.basic_balance_pct_gdp,
                ratio: ratio,
                ratioMissing: ratio == null,
                gdp: c.gdp_usd,
                gdpSource: c.gdp_source,
                gdpYear: c.gdp_year,
                reserves: c.reserves_usd,
                reservesSource: c.reserves_source,
                reservesPeriod: c.reserves_period,
                stDebt: c.st_debt_usd,
                stDebtYear: c.st_debt_year,
                stDebtSource: c.st_debt_source,
                year: c.year,
                isEm: !!c.is_em,
            };
        }

        const emPoints = plottable.filter(i => allCountries[i].is_em).map(pointFor);
        const dmPoints = plottable.filter(i => !allCountries[i].is_em).map(pointFor);

        const chartDatasets = [
            {
                label: 'Emerging Markets',
                data: emPoints,
                backgroundColor: emColor,
                borderColor: emBorder,
                borderWidth: 1,
            },
            {
                label: 'Advanced / Other',
                data: dmPoints,
                backgroundColor: dmColor,
                borderColor: dmBorder,
                borderWidth: 1,
            },
        ];

        // Build panel HTML
        const controlsHtml = buildControlsHtml(ds);
        const exportBtn = ds.exportUrl
            ? '<a href="' + ds.exportUrl + '" class="export-btn-data" title="Download Excel">' +
              '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">' +
              '<path d="M21 15v4a2 2 0 01-2 2H5a2 2 0 01-2-2v-4"/>' +
              '<polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/>' +
              '</svg>Excel</a>'
            : '';
        const shareBtnEm =
            '<button type="button" class="share-btn-data" id="panel-share-btn" title="Copy shareable link">' +
            '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">' +
            '<circle cx="18" cy="5" r="3"/><circle cx="6" cy="12" r="3"/><circle cx="18" cy="19" r="3"/>' +
            '<line x1="8.59" y1="13.51" x2="15.42" y2="17.49"/><line x1="15.41" y1="6.51" x2="8.59" y2="10.49"/>' +
            '</svg><span class="share-btn-label">Share</span></button>';

        panel.innerHTML = `
            <div class="data-section-header">
                <div>
                    <h1 class="data-title" id="panel-title">${ds.label}</h1>
                    <p class="data-source">${ds.source} &mdash; ${ds.sourceDetail || ''}</p>
                </div>
                <div class="data-controls" id="panel-controls">
                    ${controlsHtml}
                    ${shareBtnEm}
                    ${exportBtn}
                </div>
            </div>
            <div class="em-vuln-legend" id="em-vuln-legend">
                <span class="em-vuln-swatch" style="background:${emColor};border:1px solid ${emBorder};"></span>
                <span class="em-vuln-legend-label">Emerging Markets</span>
                <span class="em-vuln-swatch" style="background:${dmColor};border:1px solid ${dmBorder};"></span>
                <span class="em-vuln-legend-label">Advanced / Other</span>
                <span class="em-vuln-legend-label em-vuln-legend-note">Bubble size &#8776; nominal GDP (USD)</span>
            </div>
            <div class="chart-container em-vuln-chart-container">
                <canvas id="panel-chart"></canvas>
            </div>
            <div class="em-vuln-picker" id="em-vuln-picker-wrap" style="display:none;">
                <div class="em-vuln-picker-head">
                    <span>Custom selection</span>
                    <button type="button" class="em-vuln-btn" id="em-vuln-selall">Select All Shown</button>
                    <button type="button" class="em-vuln-btn" id="em-vuln-selem">Top 40 EM</button>
                    <button type="button" class="em-vuln-btn" id="em-vuln-selclear">Clear</button>
                    <input type="text" class="em-vuln-search" id="em-vuln-search" placeholder="Filter countries…">
                </div>
                <div class="em-vuln-picker-grid" id="em-vuln-picker"></div>
            </div>
            <div class="data-table-container">
                <table class="data-table" id="panel-table">
                    <thead id="panel-thead"></thead>
                    <tbody id="panel-tbody"></tbody>
                </table>
            </div>
            <div class="data-meta" id="panel-meta"></div>
        `;

        bindControlListeners(ds);
        _emBindExtraControls(ds, data);

        // Render chart
        PD.destroyChart('main');
        const ctx = document.getElementById('panel-chart').getContext('2d');

        PD.setChart('main', new Chart(ctx, {
            type: 'bubble',
            data: { datasets: chartDatasets },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                layout: { padding: { top: 8, right: 18, bottom: 8, left: 8 } },
                plugins: {
                    legend: { display: false },
                    tooltip: {
                        backgroundColor: Theme.c('surface-2', 0.96),
                        titleColor: Theme.c('ink-strong'),
                        bodyColor: Theme.c('ink-2'),
                        borderColor: Theme.c('ink', 0.1),
                        borderWidth: 1,
                        callbacks: {
                            title: items => items.length ? items[0].raw.name + ' (' + items[0].raw.iso + ')' : '',
                            label: ctx2 => {
                                const p = ctx2.raw;
                                const lines = [];
                                lines.push('Basic Balance: ' + (p.basic != null ? p.basic.toFixed(2) : '—') + '% GDP');
                                const caTag = p.caSource && p.caSource !== 'World Bank'
                                    ? ' (' + p.caSource + (p.caYear ? ' ' + p.caYear : '') + ')'
                                    : '';
                                lines.push('CA: ' + (p.ca != null ? p.ca.toFixed(2) : '—') + '%' + caTag +
                                    '  ·  FDI: ' + (p.fdi != null ? p.fdi.toFixed(2) : '—') + '%');
                                if (p.fdiNote) {
                                    lines.push('⚠ Net FDI neutralized (SPE / capital-in-transit)');
                                }
                                // Synthetic ratios (GCC net creditors, sanctions, WAEMU pool)
                                // are flagged via st_debt_source that doesn't start with "World Bank".
                                const isSynth = p.stDebtSource &&
                                    !p.stDebtSource.startsWith('World Bank');
                                let ratioLine;
                                if (p.ratio == null) {
                                    ratioLine = 'N/A — plotted at chart edge';
                                } else if (isSynth) {
                                    ratioLine = p.ratio.toFixed(0) + '% (synthetic — ' + p.stDebtSource + ')';
                                } else if (p.xClipped) {
                                    ratioLine = p.ratio.toFixed(0) + '% (clipped to 1500% on chart)';
                                } else {
                                    ratioLine = p.ratio.toFixed(0) + '%';
                                }
                                lines.push('Reserves / ST Debt: ' + ratioLine);
                                let resvTag = '';
                                if (p.reservesSource === 'IMF IFS' && p.reservesPeriod) {
                                    resvTag = ' (IFS ' + p.reservesPeriod + ')';
                                } else if (p.reservesSource && !p.reservesSource.startsWith('World Bank') && p.reservesSource !== 'IMF IFS') {
                                    // NIR override (BCRA, TCMB, CBE, SBP, ...)
                                    resvTag = ' — NIR · ' + p.reservesSource;
                                }
                                lines.push('Reserves: ' + _emFormatUsd(p.reserves) + resvTag);
                                let stTag = '';
                                if (p.stDebtYear) {
                                    const srcHint = p.stDebtSource && p.stDebtSource !== 'World Bank WDI'
                                        ? ', ' + p.stDebtSource.replace('World Bank ', '')
                                        : '';
                                    stTag = ' (' + p.stDebtYear + srcHint + ')';
                                }
                                lines.push('ST Ext Debt: ' + _emFormatUsd(p.stDebt) + stTag);
                                const gdpTag = p.gdpSource && p.gdpSource !== 'World Bank' && p.gdpYear
                                    ? ' (' + p.gdpSource + ' ' + p.gdpYear + ')'
                                    : (p.gdpYear ? ' (' + p.gdpYear + ')' : '');
                                lines.push('GDP: ' + _emFormatUsd(p.gdp) + gdpTag + '  ·  As of: ' + (p.year || '—'));
                                return lines;
                            },
                        },
                    },
                    datalabelsShim: false,
                },
                scales: {
                    x: {
                        type: 'linear',
                        title: {
                            display: true,
                            text: 'Foreign Reserves / Short-Term External Debt (%)',
                            color: Theme.c('ink-3'),
                            font: { size: 11 },
                        },
                        ticks: {
                            color: Theme.c('ink-4'),
                            font: { size: 10 },
                            callback: v => v + '%',
                        },
                        grid: { color: Theme.c('ink-5', 0.3) },
                        min: xAxisMin,
                        max: 1600,  // 1500% clip + 100 buffer for labels
                    },
                    y: {
                        type: 'linear',
                        title: {
                            display: true,
                            text: 'Basic Balance (C/A + Net FDI), % GDP',
                            color: Theme.c('ink-3'),
                            font: { size: 11 },
                        },
                        ticks: {
                            color: Theme.c('ink-4'),
                            font: { size: 10 },
                            callback: v => v + '%',
                        },
                        grid: {
                            color: ctx2 => (ctx2.tick.value === 0 ? Theme.c('ink-3', 0.6) : Theme.c('ink-5', 0.3)),
                            lineWidth: ctx2 => (ctx2.tick.value === 0 ? 1.2 : 1),
                        },
                    },
                },
            },
            plugins: [_emLabelsPlugin()],
        }));

        // Table rows — sorted by GDP descending
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            thead.innerHTML =
                '<tr>' +
                '<th>Country</th>' +
                '<th>EM</th>' +
                '<th>Year</th>' +
                '<th>Basic Bal. (% GDP)</th>' +
                '<th>C/A (% GDP)</th>' +
                '<th>Net FDI (% GDP)</th>' +
                '<th>Reserves / ST Debt</th>' +
                '<th>Reserves</th>' +
                '<th>ST Ext. Debt</th>' +
                '<th>GDP</th>' +
                '</tr>';
            const rows = selected
                .map(i => allCountries[i])
                .filter(Boolean)
                .sort((a, b) => (b.gdp_usd || 0) - (a.gdp_usd || 0));
            tbody.innerHTML = rows.map(r => {
                const ratio = r.reserves_to_st_debt_pct;
                return '<tr>' +
                    '<td>' + (r.name || r.iso3) + '</td>' +
                    '<td>' + (r.is_em ? 'Yes' : '—') + '</td>' +
                    '<td>' + (r.year || '—') + '</td>' +
                    '<td>' + (r.basic_balance_pct_gdp != null ? r.basic_balance_pct_gdp.toFixed(2) + '%' : '—') + '</td>' +
                    '<td>' + (r.ca_pct_gdp != null ? r.ca_pct_gdp.toFixed(2) + '%' : '—') + '</td>' +
                    '<td>' + (r.fdi_pct_gdp != null ? r.fdi_pct_gdp.toFixed(2) + '%' : '—') + '</td>' +
                    '<td>' + (ratio != null ? ratio.toFixed(0) + '%' : '—') + '</td>' +
                    '<td>' + _emFormatUsd(r.reserves_usd) + '</td>' +
                    '<td>' + _emFormatUsd(r.st_debt_usd) + '</td>' +
                    '<td>' + _emFormatUsd(r.gdp_usd) + '</td>' +
                    '</tr>';
            }).join('');
        }

        // Meta
        const metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            const m = data.meta || {};
            const parts = [];
            if (m.source) parts.push(m.source);
            parts.push(plottable.length + ' countries plotted');
            if (plottableNoRatio.length > 0) parts.push(plottableNoRatio.length + ' at chart edge (no ST debt data)');
            if (missing > 0) parts.push(missing + ' selected w/o basic balance');
            if (m.latest_data_year) parts.push('Latest year: ' + m.latest_data_year);
            if (m.last_updated) parts.push('Updated: ' + m.last_updated);
            metaEl.textContent = parts.join(' · ');
        }

        // Empty-state banner — surfaces backend state (vs. silent blank chart)
        if (plottable.length === 0) {
            const m = data.meta || {};
            const totalCountries = Object.keys(allCountries).length;
            let reason;
            if (totalCountries === 0) {
                const errs = m.fetch_errors
                    ? ' (' + Object.entries(m.fetch_errors).map(([k, v]) => k + ': ' + v).join('; ') + ')'
                    : '';
                reason = 'World Bank fetch is still warming up or failed' + errs +
                    '. Wait ~15–30 seconds and refresh — data caches for 24 h after first load.';
            } else if (selected.length === 0) {
                reason = 'No countries selected. Pick a universe or open "Custom Selection".';
            } else {
                reason = selected.length + ' countries selected but none have the required World Bank series for this year.';
            }
            const container = document.querySelector('.em-vuln-chart-container');
            if (container && !container.querySelector('.em-vuln-empty-banner')) {
                const banner = document.createElement('div');
                banner.className = 'em-vuln-empty-banner';
                banner.innerHTML = '<strong>No data to plot.</strong><br><span>' + reason + '</span>' +
                    '<br><button type="button" class="em-vuln-btn" id="em-vuln-retry" style="margin-top:10px;">Retry</button>';
                container.appendChild(banner);
                const btn = banner.querySelector('#em-vuln-retry');
                if (btn) btn.addEventListener('click', () => {
                    PD.clearCache(ds.api);
                    loadAndRender();
                });
            }
        }
    }

    function _emBindExtraControls(ds, data) {
        // Show/hide custom picker when universe = custom
        const wrap = document.getElementById('em-vuln-picker-wrap');
        if (!wrap) return;
        const mode = state.emUniverse || 'em40';
        wrap.style.display = mode === 'custom' ? '' : 'none';

        if (mode !== 'custom') return;

        // Seed state.countries with defaults the first time the picker opens,
        // but never override a deliberate empty list (the Clear button).
        if (!state.emCustomTouched && (!state.countries || state.countries.length === 0)) {
            state.countries = (data.default_em_countries || []).slice();
        }

        const grid = document.getElementById('em-vuln-picker');
        if (!grid) return;

        const allCountries = data.countries || {};
        const sorted = Object.values(allCountries)
            .slice()
            .sort((a, b) => (a.name || '').localeCompare(b.name || ''));

        function renderPicker(filter) {
            const f = (filter || '').toLowerCase().trim();
            const selected = new Set(state.countries);
            grid.innerHTML = sorted
                .filter(c => !f || (c.name || '').toLowerCase().includes(f) || c.iso3.toLowerCase().includes(f))
                .map(c => {
                    const checked = selected.has(c.iso3) ? 'checked' : '';
                    const tag = c.is_em ? '<span class="em-vuln-em-tag">EM</span>' : '';
                    return '<label class="em-vuln-opt"><input type="checkbox" value="' + c.iso3 + '" ' + checked + '>' +
                        '<span class="em-vuln-opt-name">' + (c.name || c.iso3) + '</span>' + tag + '</label>';
                }).join('');
        }

        renderPicker('');

        grid.addEventListener('change', (e) => {
            const t = e.target;
            if (!t || t.tagName !== 'INPUT') return;
            const iso = t.value;
            const set = new Set(state.countries);
            if (t.checked) set.add(iso); else set.delete(iso);
            state.countries = Array.from(set);
            state.emCustomTouched = true;
            PD.pushState();
            renderCurrentDataset();
        });

        const search = document.getElementById('em-vuln-search');
        if (search) search.addEventListener('input', e => renderPicker(e.target.value));

        const bSelAll = document.getElementById('em-vuln-selall');
        const bEm = document.getElementById('em-vuln-selem');
        const bClr = document.getElementById('em-vuln-selclear');
        if (bSelAll) bSelAll.addEventListener('click', () => {
            state.countries = Object.keys(allCountries);
            state.emCustomTouched = true;
            PD.pushState();
            renderCurrentDataset();
        });
        if (bEm) bEm.addEventListener('click', () => {
            state.countries = (data.default_em_countries || []).slice();
            state.emCustomTouched = true;
            PD.pushState();
            renderCurrentDataset();
        });
        if (bClr) bClr.addEventListener('click', () => {
            state.countries = [];
            state.emCustomTouched = true;
            PD.pushState();
            renderCurrentDataset();
        });
    }

    function _emLabelsPlugin() {
        // Draws an ISO3 label centered on every bubble when it's big enough.
        return {
            id: 'emBubbleLabels',
            afterDatasetsDraw(chart) {
                const ctx = chart.ctx;
                ctx.save();
                ctx.textAlign = 'center';
                ctx.textBaseline = 'middle';
                ctx.fillStyle = Theme.c('ink-strong');
                ctx.font = '600 10px system-ui, -apple-system, sans-serif';
                chart.data.datasets.forEach((dataset, dsi) => {
                    const meta = chart.getDatasetMeta(dsi);
                    meta.data.forEach((el, i) => {
                        const pt = dataset.data[i];
                        if (!pt || !pt.iso) return;
                        if (el.options.radius < 10) return;
                        ctx.fillText(pt.iso, el.x, el.y);
                    });
                });
                ctx.restore();
            },
        };
    }

    // ══════════════════════════════════════════════════════
    // Methodology modal — per-commodity white paper viewer
    // ══════════════════════════════════════════════════════

    // Minimal markdown renderer covering what our white papers use:
    // # / ## / ### headers, paragraphs, bulleted lists, **bold**, *italic*,
    // `inline code`, blockquotes, links, and horizontal rules. No table
    // support (not needed for the commodity notes).
    function renderMarkdown(md) {
        const esc = s => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
        const inline = s => s
            .replace(/`([^`]+)`/g, (_, t) => '<code>' + esc(t) + '</code>')
            .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
            .replace(/\*([^*]+)\*/g, '<em>$1</em>')
            .replace(/\[([^\]]+)\]\(([^)]+)\)/g, '<a href="$2" target="_blank" rel="noopener">$1</a>');

        const lines = md.replace(/\r\n/g, '\n').split('\n');
        const out = [];
        let inList = false;
        let inQuote = false;
        let para = [];
        const flushPara = () => {
            if (para.length) {
                out.push('<p>' + inline(para.join(' ')) + '</p>');
                para = [];
            }
        };
        const closeList = () => { if (inList) { out.push('</ul>'); inList = false; } };
        const closeQuote = () => { if (inQuote) { out.push('</blockquote>'); inQuote = false; } };

        for (let raw of lines) {
            const line = raw.trimEnd();
            if (!line.trim()) { flushPara(); closeList(); closeQuote(); continue; }

            let m;
            if ((m = line.match(/^(#{1,6})\s+(.+)$/))) {
                flushPara(); closeList(); closeQuote();
                const level = m[1].length;
                out.push('<h' + level + '>' + inline(m[2]) + '</h' + level + '>');
                continue;
            }
            if (/^(---|\*\*\*|___)$/.test(line.trim())) {
                flushPara(); closeList(); closeQuote();
                out.push('<hr>');
                continue;
            }
            if ((m = line.match(/^\s*[-*]\s+(.+)$/))) {
                flushPara(); closeQuote();
                if (!inList) { out.push('<ul>'); inList = true; }
                out.push('<li>' + inline(m[1]) + '</li>');
                continue;
            }
            if ((m = line.match(/^\s*>\s?(.*)$/))) {
                flushPara(); closeList();
                if (!inQuote) { out.push('<blockquote>'); inQuote = true; }
                out.push(inline(m[1] || ''));
                continue;
            }
            para.push(line.trim());
        }
        flushPara(); closeList(); closeQuote();
        return out.join('\n');
    }

    function openMethodology(commodity) {
        let overlay = document.getElementById('methodology-overlay');
        if (!overlay) {
            overlay = document.createElement('div');
            overlay.id = 'methodology-overlay';
            overlay.className = 'methodology-overlay';
            overlay.innerHTML =
                '<div class="methodology-modal">' +
                  '<div class="methodology-header">' +
                    '<span class="methodology-title" id="methodology-title">Methodology</span>' +
                    '<button class="methodology-close" id="methodology-close" aria-label="Close">&times;</button>' +
                  '</div>' +
                  '<div class="methodology-body" id="methodology-body">Loading…</div>' +
                '</div>';
            document.body.appendChild(overlay);
            overlay.addEventListener('click', e => {
                if (e.target === overlay) closeMethodology();
            });
            document.getElementById('methodology-close').addEventListener('click', closeMethodology);
            document.addEventListener('keydown', e => {
                if (e.key === 'Escape' && overlay.style.display !== 'none') closeMethodology();
            });
        }
        overlay.style.display = 'flex';
        document.getElementById('methodology-title').textContent = commodity + ' — Methodology';
        const body = document.getElementById('methodology-body');
        body.innerHTML = '<div class="methodology-loading">Loading…</div>';

        fetch('/api/forecasts/methodology/' + encodeURIComponent(commodity))
            .then(r => r.ok ? r.json() : Promise.reject(r.status))
            .then(j => {
                body.innerHTML = renderMarkdown(j.markdown || '');
            })
            .catch(err => {
                body.innerHTML = '<p style="color:var(--text-muted)">Methodology unavailable (' + err + ').</p>';
            });
    }
    function closeMethodology() {
        const overlay = document.getElementById('methodology-overlay');
        if (overlay) overlay.style.display = 'none';
    }
    window.openMethodology = openMethodology;


    // ══════════════════════════════════════════════════════
    // Scenario builder — interactive shock sliders per commodity
    // ══════════════════════════════════════════════════════

    // In-memory per-commodity scenario state. Schema:
    //   { shocks: {id: magnitude}, catalogue: [...], lastForecast: {...} }
    const scenarioState = {};

    // Debounced per-commodity fetch so quick slider drags coalesce.
    const scenarioDebouncers = {};

    function scenarioLocalKey(commodity) {
        return 'parra.scenario.' + commodity;
    }

    function loadScenarioFromStorage(commodity) {
        try {
            const raw = localStorage.getItem(scenarioLocalKey(commodity));
            if (!raw) return null;
            const parsed = JSON.parse(raw);
            return (parsed && parsed.shocks && typeof parsed.shocks === 'object') ? parsed : null;
        } catch (_) { return null; }
    }

    function saveScenarioToStorage(commodity, shocks) {
        try {
            const hasAny = Object.values(shocks || {}).some(v => Number(v) !== 0);
            if (!hasAny) {
                localStorage.removeItem(scenarioLocalKey(commodity));
                return;
            }
            localStorage.setItem(scenarioLocalKey(commodity), JSON.stringify({
                shocks: shocks, saved_at: new Date().toISOString()
            }));
        } catch (_) { /* ignore quota / private-mode errors */ }
    }

    function scenarioFromUrl(commodity) {
        try {
            const params = new URLSearchParams(window.location.search);
            const enc = params.get('scenario');
            if (!enc) return null;
            const parsed = JSON.parse(atob(enc.replace(/-/g, '+').replace(/_/g, '/')));
            if (parsed && parsed.commodity === commodity && parsed.shocks) {
                return { shocks: parsed.shocks };
            }
        } catch (_) { /* ignore bad base64 */ }
        return null;
    }

    function scenarioBuildShareUrl(commodity, shocks) {
        const hasAny = Object.values(shocks || {}).some(v => Number(v) !== 0);
        const url = new URL(window.location.href);
        if (!hasAny) {
            url.searchParams.delete('scenario');
        } else {
            const json = JSON.stringify({ commodity: commodity, shocks: shocks });
            const enc = btoa(json).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
            url.searchParams.set('scenario', enc);
        }
        return url.toString();
    }

    function collectShocksArray(state) {
        return Object.entries(state.shocks || {})
            .filter(([_, v]) => Number(v) !== 0)
            .map(([id, v]) => ({ id: id, magnitude: Number(v) }));
    }

    // ── Chart overlay ─────────────────────────────────────────────────

    // Adds / refreshes three overlay datasets on the commodity chart:
    // scenario p2.5, p50, p97.5. Removes them cleanly when shocks reset.
    const SCENARIO_DATASET_PREFIX = '_scenario:';

    function removeScenarioDatasets() {
        const chart = PD.charts.main;
        if (!chart || !chart.data) return;
        chart.data.datasets = chart.data.datasets.filter(
            ds => !(ds.label && ds.label.indexOf(SCENARIO_DATASET_PREFIX) === 0)
        );
        try { chart.update('none'); } catch (_) { chart.update(); }
    }

    function applyScenarioToChart(commodityName, scenarioForecast) {
        const chart = PD.charts.main;
        if (!chart || !chart.data) return;

        // Remove any prior scenario overlays
        chart.data.datasets = chart.data.datasets.filter(
            ds => !(ds.label && ds.label.indexOf(SCENARIO_DATASET_PREFIX) === 0)
        );
        if (!scenarioForecast) {
            try { chart.update('none'); } catch (_) { chart.update(); }
            return;
        }

        const labels = chart.data.labels || [];
        // Scenario forecast is keyed Q+1..Q+4; its entries carry a `label` like 'Q3 2026'.
        // Map to the chart's x-axis by walking forecast-typed labels in order.
        const forecastQuarterKeys = ['Q+1', 'Q+2', 'Q+3', 'Q+4'];
        const scenarioQuarters = forecastQuarterKeys
            .map(k => scenarioForecast[k])
            .filter(Boolean);
        // Identify chart indices that correspond to forecast quarters (the last N).
        const nForecasts = scenarioQuarters.length;
        const forecastIndices = labels.slice(-nForecasts).map((_, i) => labels.length - nForecasts + i);

        const medianData = new Array(labels.length).fill(null);
        const lowData    = new Array(labels.length).fill(null);
        const highData   = new Array(labels.length).fill(null);
        forecastIndices.forEach((idx, i) => {
            const q = scenarioQuarters[i];
            if (!q) return;
            medianData[idx] = q.median;
            lowData[idx]    = q.p2_5;
            highData[idx]   = q.p97_5;
        });
        // Anchor line at the last non-forecast point so it's visually continuous
        const anchorIdx = (labels.length - nForecasts) - 1;
        if (anchorIdx >= 0 && chart.data.datasets.length > 0) {
            const baseline = chart.data.datasets.find(ds => ds.label === 'Historical') || chart.data.datasets[0];
            if (baseline && baseline.data && baseline.data[anchorIdx] != null) {
                medianData[anchorIdx] = baseline.data[anchorIdx];
                lowData[anchorIdx]    = baseline.data[anchorIdx];
                highData[anchorIdx]   = baseline.data[anchorIdx];
            }
        }

        const purple = Theme.c('violet-text');
        chart.data.datasets.push({
            label: SCENARIO_DATASET_PREFIX + 'p97.5',
            data: highData,
            borderColor: purple + '88', borderWidth: 1, borderDash: [4, 4],
            fill: false, pointRadius: 0, pointHitRadius: 6, tension: 0.3, spanGaps: true,
        });
        chart.data.datasets.push({
            label: SCENARIO_DATASET_PREFIX + 'median',
            data: medianData,
            borderColor: purple, backgroundColor: purple + '22', borderWidth: 3,
            fill: false, pointRadius: 5, pointHitRadius: 8,
            pointBackgroundColor: purple, pointBorderColor: purple,
            tension: 0.3, spanGaps: true,
        });
        chart.data.datasets.push({
            label: SCENARIO_DATASET_PREFIX + 'p2.5',
            data: lowData,
            borderColor: purple + '88', borderWidth: 1, borderDash: [4, 4],
            fill: '-2', backgroundColor: purple + '18',
            pointRadius: 0, pointHitRadius: 6, tension: 0.3, spanGaps: true,
        });
        try { chart.update('none'); } catch (_) { chart.update(); }
    }

    // ── API plumbing ─────────────────────────────────────────────────

    function fetchCatalogue(commodity) {
        const url = '/api/forecasts/shocks/' + encodeURIComponent(commodity);
        const cached = PD.getCached(url);
        if (cached) return Promise.resolve(cached);
        return fetch(url).then(r => r.json()).then(j => {
            PD.setCached(url, j);
            return j;
        });
    }

    function postScenario(commodity, shocks) {
        return fetch('/api/forecasts/scenario', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ commodity: commodity, shocks: shocks }),
        }).then(r => r.ok ? r.json() : r.json().then(j => Promise.reject(j)));
    }

    function scheduleScenarioUpdate(commodity) {
        if (scenarioDebouncers[commodity]) clearTimeout(scenarioDebouncers[commodity]);
        scenarioDebouncers[commodity] = setTimeout(() => {
            runScenarioUpdate(commodity);
        }, 250);
    }

    function runScenarioUpdate(commodity) {
        const state = scenarioState[commodity];
        if (!state) return;
        const shocks = collectShocksArray(state);
        const container = document.getElementById('panel-scenario-container');
        const statusEl = container ? container.querySelector('.scenario-status') : null;

        if (shocks.length === 0) {
            // No shocks active → clear overlay
            applyScenarioToChart(commodity, null);
            state.lastForecast = null;
            saveScenarioToStorage(commodity, {});
            if (statusEl) statusEl.textContent = 'Baseline forecast (no shocks applied).';
            updateShareButton(commodity);
            return;
        }

        if (statusEl) statusEl.textContent = 'Computing scenario…';
        postScenario(commodity, shocks)
            .then(j => {
                state.lastForecast = j.forecast;
                applyScenarioToChart(commodity, j.forecast);
                saveScenarioToStorage(commodity, state.shocks);
                updateShareButton(commodity);
                if (statusEl) {
                    const names = shocks.map(s => s.id + '=' + s.magnitude).join(', ');
                    statusEl.textContent = 'Active: ' + names;
                }
            })
            .catch(err => {
                if (statusEl) statusEl.textContent = 'Scenario failed: ' +
                    (err && err.error ? err.error : 'network error');
            });
    }

    function updateShareButton(commodity) {
        const btn = document.getElementById('scenario-share-btn');
        if (!btn) return;
        const state = scenarioState[commodity] || { shocks: {} };
        const anyActive = Object.values(state.shocks).some(v => Number(v) !== 0);
        btn.disabled = !anyActive;
        btn.textContent = anyActive ? 'Copy share link' : 'No shocks to share';
    }

    // ── Slider rendering ─────────────────────────────────────────────

    function renderSlider(shock, currentValue) {
        const safeId = 'scn-' + shock.id.replace(/[^a-z0-9]/gi, '-');
        const v = currentValue != null ? currentValue : (shock.default || 0);
        return (
            '<div class="scenario-row" data-shock-id="' + shock.id + '">' +
              '<div class="scenario-row-head">' +
                '<label for="' + safeId + '"><strong>' + shock.name + '</strong>' +
                  '<span class="scenario-unit">' + (shock.unit || '') + '</span>' +
                '</label>' +
                '<output class="scenario-value" id="' + safeId + '-out">' + v + '</output>' +
              '</div>' +
              '<input type="range" id="' + safeId + '" ' +
                    'min="' + shock.min + '" max="' + shock.max + '" ' +
                    'step="' + shock.step + '" value="' + v + '" ' +
                    'data-shock-id="' + shock.id + '">' +
              '<div class="scenario-note">' + (shock.note || '') + '</div>' +
            '</div>'
        );
    }

    function renderScenarioPanelHtml(commodity, catalogue, state) {
        if (!catalogue || !catalogue.length) {
            return '<div class="scenario-empty">No scenario levers defined for ' + commodity + ' yet.</div>';
        }
        const sliders = catalogue.map(s => renderSlider(s, state.shocks[s.id])).join('');
        return (
            '<div class="scenario-panel-header">' +
              '<div class="scenario-title">What-if scenario</div>' +
              '<div class="scenario-actions">' +
                '<button class="scenario-btn-ghost" id="scenario-reset-btn">Reset</button>' +
                '<button class="scenario-btn-ghost" id="scenario-share-btn" disabled>No shocks to share</button>' +
                '<button class="scenario-btn-ghost" id="scenario-close-btn">Close ×</button>' +
              '</div>' +
            '</div>' +
            '<div class="scenario-status">Baseline forecast (no shocks applied).</div>' +
            '<div class="scenario-grid">' + sliders + '</div>' +
            '<div class="scenario-footer">Shocks apply an elasticity-based price multiplier with ' +
              'geometric per-quarter decay. Purple band on the chart is the scenario forecast (p2.5/p50/p97.5).</div>'
        );
    }

    function attachScenarioHandlers(commodity) {
        const container = document.getElementById('panel-scenario-container');
        if (!container) return;
        const state = scenarioState[commodity];

        container.querySelectorAll('input[type="range"]').forEach(input => {
            const shockId = input.dataset.shockId;
            const out = container.querySelector('#' + input.id + '-out');
            input.addEventListener('input', () => {
                const val = Number(input.value);
                if (out) out.textContent = val;
                state.shocks[shockId] = val;
                scheduleScenarioUpdate(commodity);
            });
        });

        const resetBtn = container.querySelector('#scenario-reset-btn');
        if (resetBtn) resetBtn.addEventListener('click', () => {
            state.shocks = {};
            container.querySelectorAll('input[type="range"]').forEach(inp => {
                const sid = inp.dataset.shockId;
                const spec = state.catalogue.find(s => s.id === sid);
                const def = spec ? (spec.default || 0) : 0;
                inp.value = def;
                const out = container.querySelector('#' + inp.id + '-out');
                if (out) out.textContent = def;
            });
            runScenarioUpdate(commodity);
        });

        const shareBtn = container.querySelector('#scenario-share-btn');
        if (shareBtn) shareBtn.addEventListener('click', () => {
            const url = scenarioBuildShareUrl(commodity, state.shocks);
            navigator.clipboard.writeText(url).then(() => {
                shareBtn.textContent = 'Copied!';
                setTimeout(() => updateShareButton(commodity), 1500);
            }).catch(() => {
                shareBtn.textContent = 'Copy failed';
                setTimeout(() => updateShareButton(commodity), 1500);
            });
        });

        const closeBtn = container.querySelector('#scenario-close-btn');
        if (closeBtn) closeBtn.addEventListener('click', () => {
            container.innerHTML = '';
            removeScenarioDatasets();
        });
    }

    function toggleScenarioPanel(commodity) {
        const container = document.getElementById('panel-scenario-container');
        if (!container) return;
        // If already open for this commodity, close it
        if (container.dataset.commodity === commodity && container.childElementCount > 0) {
            container.innerHTML = '';
            container.removeAttribute('data-commodity');
            removeScenarioDatasets();
            return;
        }

        container.innerHTML = '<div class="scenario-loading">Loading scenario levers…</div>';
        container.dataset.commodity = commodity;

        // Initial state: URL > localStorage > empty
        const fromUrl     = scenarioFromUrl(commodity);
        const fromStorage = loadScenarioFromStorage(commodity);
        const initialShocks = (fromUrl && fromUrl.shocks) || (fromStorage && fromStorage.shocks) || {};

        fetchCatalogue(commodity).then(j => {
            const catalogue = (j && j.shocks) || [];
            scenarioState[commodity] = {
                shocks: Object.assign({}, initialShocks),
                catalogue: catalogue,
                lastForecast: null,
            };
            container.innerHTML = renderScenarioPanelHtml(commodity, catalogue, scenarioState[commodity]);
            attachScenarioHandlers(commodity);
            if (Object.values(scenarioState[commodity].shocks).some(v => Number(v) !== 0)) {
                runScenarioUpdate(commodity);
            } else {
                updateShareButton(commodity);
            }
        }).catch(() => {
            container.innerHTML = '<div class="scenario-empty">Failed to load scenario levers.</div>';
        });
    }

    window.toggleScenarioPanel = toggleScenarioPanel;

    // ══════════════════════════════════════════════════════
    // US TRADE QUARTERLY RENDERER (FRED / BEA NIPA)
    // ══════════════════════════════════════════════════════

    function _tradeQSortKey(d) {
        const parts = d.split('-Q');
        return parseInt(parts[0]) * 10 + parseInt(parts[1]);
    }

    function _tradeYoY(points) {
        const idx = {};
        points.forEach(p => { idx[p.date] = p.value; });
        return points.map(p => {
            const prev = idx[(p.year - 1) + '-Q' + p.quarter];
            const yoy = (prev != null && prev !== 0) ? ((p.value - prev) / Math.abs(prev)) * 100 : null;
            return { ...p, y: yoy };
        });
    }

    function _tradeQoQ(points) {
        return points.map((p, i) => {
            const prev = i > 0 ? points[i - 1].value : null;
            const qoq = (prev != null && prev !== 0) ? ((p.value - prev) / Math.abs(prev)) * 100 : null;
            return { ...p, y: qoq };
        });
    }

    function renderUsTradeQuarterly(ds) {
        const data = PD.getCached(ds.api);
        if (!data) return;

        const allSeries = data.series || {};
        const view = state.view || 'level';
        const rangeYears = state.range === 'all' ? null : parseInt(state.range);
        const currentYear = new Date().getFullYear();

        const seriesOrder = [
            { key: 'exports',      color: Theme.c('green'), dash: []    },
            { key: 'imports',      color: Theme.c('red'), dash: []    },
            { key: 'net_exports',  color: Theme.c('blue'), dash: [4,3] },
        ];
        const useSeries = seriesOrder;

        function pointsFor(key) {
            const s = allSeries[key];
            if (!s || !s.points) return [];
            let pts = s.points.slice().sort((a, b) => _tradeQSortKey(a.date) - _tradeQSortKey(b.date));
            if (rangeYears) {
                const minYear = currentYear - rangeYears;
                pts = pts.filter(p => p.year >= minYear - 1);
            }
            if (view === 'yoy') pts = _tradeYoY(pts);
            else if (view === 'qoq') pts = _tradeQoQ(pts);
            else pts = pts.map(p => ({ ...p, y: p.value }));
            if (rangeYears) {
                const minYear = currentYear - rangeYears;
                pts = pts.filter(p => p.year >= minYear);
            }
            return pts;
        }

        const allLabels = new Set();
        useSeries.forEach(s => pointsFor(s.key).forEach(p => allLabels.add(p.date)));
        const labels = [...allLabels].sort((a, b) => _tradeQSortKey(a) - _tradeQSortKey(b));

        const chartDatasets = useSeries.map(s => {
            const pts = pointsFor(s.key);
            const byLabel = {};
            pts.forEach(p => { byLabel[p.date] = p.y; });
            return {
                label: (allSeries[s.key] || {}).label || s.key,
                data: labels.map(l => byLabel[l] != null ? byLabel[l] : null),
                borderColor: s.color,
                backgroundColor: 'transparent',
                borderWidth: 2,
                borderDash: s.dash,
                fill: false,
                pointRadius: 0,
                pointHitRadius: 6,
                tension: 0.2,
                spanGaps: true,
            };
        });

        const summary = document.getElementById('panel-summary');
        if (summary) {
            const latest = (key) => {
                const s = allSeries[key];
                if (!s || !s.points || s.points.length === 0) return { value: null, date: '' };
                const last = s.points[s.points.length - 1];
                return { value: last.value, date: last.date };
            };
            const fmt = (v) => v == null ? '—' : '$' + v.toLocaleString(undefined, { maximumFractionDigits: 1 }) + 'B';
            const exp = latest('exports');
            const imp = latest('imports');
            const net = latest('net_exports');
            const expPct = latest('exports_pct');
            const impPct = latest('imports_pct');
            summary.innerHTML = `
                <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin-bottom:20px;width:100%;">
                    <div style="background:var(--surface-2);border-radius:8px;padding:14px;text-align:center;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">Exports</div>
                        <div style="color:var(--green);font-size:22px;font-weight:700;margin-top:4px;">${fmt(exp.value)}</div>
                        <div style="color:var(--ink-4);font-size:11px;">${exp.date}</div>
                    </div>
                    <div style="background:var(--surface-2);border-radius:8px;padding:14px;text-align:center;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">Imports</div>
                        <div style="color:var(--red);font-size:22px;font-weight:700;margin-top:4px;">${fmt(imp.value)}</div>
                        <div style="color:var(--ink-4);font-size:11px;">${imp.date}</div>
                    </div>
                    <div style="background:var(--surface-2);border-radius:8px;padding:14px;text-align:center;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">Net Exports</div>
                        <div style="color:${net.value != null && net.value < 0 ? Theme.c('amber') : Theme.c('blue')};font-size:22px;font-weight:700;margin-top:4px;">${fmt(net.value)}</div>
                        <div style="color:var(--ink-4);font-size:11px;">${net.date}</div>
                    </div>
                    <div style="background:var(--surface-2);border-radius:8px;padding:14px;text-align:center;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">Exports % GDP</div>
                        <div style="color:var(--ink-strong);font-size:22px;font-weight:700;margin-top:4px;">${expPct.value != null ? expPct.value.toFixed(1) + '%' : '—'}</div>
                        <div style="color:var(--ink-4);font-size:11px;">${expPct.date}</div>
                    </div>
                    <div style="background:var(--surface-2);border-radius:8px;padding:14px;text-align:center;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">Imports % GDP</div>
                        <div style="color:var(--ink-strong);font-size:22px;font-weight:700;margin-top:4px;">${impPct.value != null ? impPct.value.toFixed(1) + '%' : '—'}</div>
                        <div style="color:var(--ink-4);font-size:11px;">${impPct.date}</div>
                    </div>
                </div>
            `;
        }

        PD.destroyChart('main');
        const canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        const ctx = canvasEl.getContext('2d');

        const isPct = view === 'yoy' || view === 'qoq';
        const yLabel = isPct ? (view === 'yoy' ? 'YoY %' : 'QoQ %') : 'Billions $ (SAAR)';

        PD.setChart('main', new Chart(ctx, {
            type: 'line',
            data: { labels: labels, datasets: chartDatasets },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                interaction: { mode: 'index', intersect: false },
                plugins: {
                    legend: {
                        position: 'top',
                        labels: { color: Theme.c('ink-3'), font: { size: 11 }, boxWidth: 14, padding: 10, usePointStyle: true, pointStyle: 'line' }
                    },
                    tooltip: {
                        backgroundColor: Theme.c('surface-2', 0.96),
                        titleColor: Theme.c('ink-strong'),
                        bodyColor: Theme.c('ink-2'),
                        borderColor: Theme.c('ink', 0.1),
                        borderWidth: 1,
                        callbacks: {
                            label: (tt) => {
                                const v = tt.parsed.y;
                                if (v == null) return tt.dataset.label + ': N/A';
                                if (isPct) return tt.dataset.label + ': ' + v.toFixed(2) + '%';
                                return tt.dataset.label + ': $' + v.toFixed(1) + 'B';
                            }
                        }
                    }
                },
                scales: {
                    x: {
                        ticks: { color: Theme.c('ink-3'), font: { size: 11 }, maxRotation: 0, autoSkip: true, maxTicksLimit: 16 },
                        grid: { color: Theme.c('ink-5', 0.3) },
                        title: { display: true, text: 'Quarter', color: Theme.c('ink-4'), font: { size: 11 } },
                    },
                    y: {
                        ticks: {
                            color: Theme.c('ink-4'), font: { size: 10 },
                            callback: (v) => isPct ? v.toFixed(1) + '%' : '$' + v.toFixed(0) + 'B',
                        },
                        grid: { color: Theme.c('ink-5', 0.3) },
                        title: { display: true, text: yLabel, color: Theme.c('ink-4'), font: { size: 11 } },
                    }
                }
            }
        }));

        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            const tableSeries = [
                { key: 'exports',      label: 'Exports ($B)' },
                { key: 'imports',      label: 'Imports ($B)' },
                { key: 'net_exports',  label: 'Net Exports ($B)' },
                { key: 'exports_pct',  label: 'Exports (% GDP)' },
                { key: 'imports_pct',  label: 'Imports (% GDP)' },
            ];
            const tableLabels = labels.slice(-24).reverse();
            const pointsByKey = {};
            tableSeries.forEach(ts => {
                const s = allSeries[ts.key];
                const map = {};
                (s ? s.points : []).forEach(p => { map[p.date] = p.value; });
                pointsByKey[ts.key] = map;
            });

            let hdr = '<tr><th>Quarter</th>';
            tableSeries.forEach(ts => { hdr += '<th>' + ts.label + '</th>'; });
            hdr += '</tr>';
            thead.innerHTML = hdr;

            let rows = '';
            tableLabels.forEach(q => {
                rows += '<tr><td>' + q + '</td>';
                tableSeries.forEach(ts => {
                    const v = pointsByKey[ts.key][q];
                    if (v == null) { rows += '<td>—</td>'; return; }
                    const isPctCol = ts.key.endsWith('_pct');
                    rows += '<td>' + (isPctCol ? v.toFixed(2) + '%' : '$' + v.toFixed(1) + 'B') + '</td>';
                });
                rows += '</tr>';
            });
            tbody.innerHTML = rows;
        }

        const metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            const meta = data.meta || {};
            const parts = [];
            if (meta.source) parts.push(meta.source);
            if (meta.latest_quarter) parts.push('Latest: ' + meta.latest_quarter);
            if (meta.last_updated) parts.push('Updated: ' + meta.last_updated);
            parts.push('Seasonally adjusted annual rate (SAAR)');
            metaEl.textContent = parts.join(' · ');
        }

        const histSection = document.getElementById('panel-history-section');
        if (histSection) histSection.style.display = 'none';
    }

    // ══════════════════════════════════════════════════════
    // CURRENCY DEBT COMPOSITION RENDERER (World Bank IDS)
    // ══════════════════════════════════════════════════════

    let _currencyDebtSelectedIso = null;

    // Map subview id -> debt-stock series key (when applicable)
    const _CURRENCY_SUBVIEW_STOCK_KEY = {
        'total': 'total_ext',
        'lt': 'lt_ext',
        'st': 'st_ext',
    };

    function renderCurrencyDebt(ds) {
        const data = PD.getCached(ds.api);
        if (!data) return;

        const panel = document.getElementById('active-panel');
        if (!panel) return;

        const meta = data.meta || {};
        const subview = state.subview || 'currency';
        const isCurrencyView = subview === 'currency';
        const isDomesticView = subview === 'domestic';
        const stockKey = _CURRENCY_SUBVIEW_STOCK_KEY[subview];  // 'total_ext', etc.

        // Country universe depends on subview: currency view uses the currency
        // composition countries; stock views use the stocks countries; both
        // sources cover roughly the same ~120 DRS-reporting LMICs but the
        // intersections aren't identical year-to-year.
        let countriesIndex;
        if (isCurrencyView) countriesIndex = data.countries || {};
        else if (stockKey) countriesIndex = data.stocks || {};
        else countriesIndex = data.country_names || {};  // domestic view: just the name list

        const sortedCountries = Object.entries(countriesIndex)
            .map(([iso, c]) => ({ iso, name: (typeof c === 'string') ? c : (c.name || iso) }))
            .sort((a, b) => a.name.localeCompare(b.name));

        if (!_currencyDebtSelectedIso || !countriesIndex[_currencyDebtSelectedIso]) {
            const preferred = ['BRA', 'IND', 'IDN', 'TUR', 'MEX', 'NGA', 'ZAF', 'ARG', 'PAK', 'EGY'];
            _currencyDebtSelectedIso = preferred.find(iso => countriesIndex[iso]) || (sortedCountries[0] && sortedCountries[0].iso);
        }

        const optsHtml = sortedCountries.map(c =>
            `<option value="${c.iso}"${c.iso === _currencyDebtSelectedIso ? ' selected' : ''}>${c.name}</option>`
        ).join('');

        panel.innerHTML = `
            <div class="data-section-header">
                <div>
                    <h1 class="data-title" id="panel-title">${ds.label}</h1>
                    <p class="data-source">${ds.source} &mdash; ${ds.sourceDetail || ''}</p>
                </div>
                <div class="data-controls">
                    <select id="ctrl-currency-country" class="data-select" style="min-width:180px;">${optsHtml}</select>
                    <a href="${ds.exportUrl}" class="export-btn-data" title="Download Excel">
                        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2">
                            <path d="M21 15v4a2 2 0 01-2 2H5a2 2 0 01-2-2v-4"/>
                            <polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/>
                        </svg>Excel
                    </a>
                </div>
            </div>
            <div class="cpi-summary-cards" id="panel-summary"></div>
            <div class="chart-container" id="panel-chart-container">
                <canvas id="panel-chart"></canvas>
            </div>
            <div class="data-table-container" id="panel-table-container">
                <table class="data-table" id="panel-table">
                    <thead id="panel-thead"></thead>
                    <tbody id="panel-tbody"></tbody>
                </table>
            </div>
            <div class="data-meta" id="panel-meta"></div>
        `;

        const sel = document.getElementById('ctrl-currency-country');
        if (sel) {
            sel.addEventListener('change', (e) => {
                _currencyDebtSelectedIso = e.target.value;
                _drawCurrencyDebtSubview(data, _currencyDebtSelectedIso, subview);
            });
        }

        _drawCurrencyDebtSubview(data, _currencyDebtSelectedIso, subview);
    }

    function _drawCurrencyDebtSubview(data, iso, subview) {
        if (subview === 'domestic') {
            _drawDomesticPlaceholder(data);
            return;
        }
        if (subview === 'currency' || !subview) {
            _drawCurrencyMix(data, iso);
            return;
        }
        const stockKey = _CURRENCY_SUBVIEW_STOCK_KEY[subview];
        if (stockKey) {
            _drawDebtStock(data, iso, subview, stockKey);
        }
    }

    // ── Domestic placeholder ──────────────────────────────────────────────
    function _drawDomesticPlaceholder(data) {
        const panel = document.getElementById('active-panel');
        // Replace the chart/table area with a clear "not available" message.
        const summary = document.getElementById('panel-summary');
        if (summary) summary.innerHTML = '';
        PD.destroyChart('main');
        const chartEl = document.getElementById('panel-chart-container');
        if (chartEl) {
            chartEl.innerHTML = `
                <div style="padding:60px 24px;text-align:center;color:var(--ink-3);">
                    <svg width="48" height="48" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" style="opacity:0.4;margin-bottom:12px;"><circle cx="12" cy="12" r="10"/><line x1="12" y1="8" x2="12" y2="12"/><line x1="12" y1="16" x2="12" y2="16"/></svg>
                    <p style="font-size:14px;margin:0 0 6px 0;">Domestic public debt is not published in WB IDS.</p>
                    <p style="font-size:12px;color:var(--ink-4);margin:0;max-width:540px;margin-left:auto;margin-right:auto;">
                        WB IDS only covers external debt. Domestic public debt (held by residents)
                        and its currency composition come from national authorities or IMF SDDS+.
                        This view will pick up that data once we add an integration.
                    </p>
                </div>
            `;
        }
        const tableC = document.getElementById('panel-table-container');
        if (tableC) tableC.style.display = 'none';
        const metaEl = document.getElementById('panel-meta');
        if (metaEl) metaEl.textContent = (data.meta || {}).source || '';
    }

    // ── Currency Mix (LT PPG, % stacked bar) ─────────────────────────────
    function _drawCurrencyMix(data, iso) {
        const currencies = data.currencies || [];
        const country = (data.countries || {})[iso];
        if (!country) {
            _drawNoCountryData('currency mix');
            return;
        }
        const history = country.history || {};
        const years = Object.keys(history).sort();
        const latestYear = country.latest_year;
        const latest = country.latest || {};

        const sortedLatest = currencies
            .map(c => ({ ...c, value: latest[c.key] }))
            .filter(c => c.value != null)
            .sort((a, b) => b.value - a.value);

        const summary = document.getElementById('panel-summary');
        if (summary) {
            const top = sortedLatest.slice(0, 3);
            const fmt = (v) => v == null ? '—' : v.toFixed(1) + '%';
            const cardHtml = (rank, item) => `
                <div style="background:var(--surface-2);border-radius:8px;padding:14px;text-align:center;">
                    <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">#${rank} · ${item ? item.label : '—'}</div>
                    <div style="color:${item ? item.color : Theme.c('ink-strong')};font-size:24px;font-weight:700;margin-top:4px;">${item ? fmt(item.value) : '—'}</div>
                    <div style="color:var(--ink-4);font-size:11px;">${latestYear || ''}</div>
                </div>
            `;
            summary.innerHTML = `
                <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin-bottom:20px;width:100%;">
                    ${cardHtml(1, top[0])}
                    ${cardHtml(2, top[1])}
                    ${cardHtml(3, top[2])}
                    <div style="background:var(--surface-2);border-radius:8px;padding:14px;text-align:center;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">Reporting Years</div>
                        <div style="color:var(--ink-strong);font-size:24px;font-weight:700;margin-top:4px;">${years.length}</div>
                        <div style="color:var(--ink-4);font-size:11px;">${years.length ? years[0] + '–' + years[years.length - 1] : ''}</div>
                    </div>
                </div>
            `;
        }

        PD.destroyChart('main');
        const canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        const ctx = canvasEl.getContext('2d');

        const chartDatasets = currencies.map(c => ({
            label: c.label,
            data: years.map(y => {
                const v = (history[y] || {})[c.key];
                return v != null ? v : null;
            }),
            backgroundColor: c.color,
            borderColor: c.color,
            borderWidth: 0,
            stack: 'currency',
        }));

        PD.setChart('main', new Chart(ctx, {
            type: 'bar',
            data: { labels: years, datasets: chartDatasets },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                interaction: { mode: 'index', intersect: false },
                plugins: {
                    legend: { position: 'bottom', labels: { color: Theme.c('ink-3'), font: { size: 11 }, boxWidth: 12, padding: 10, usePointStyle: true, pointStyle: 'rect' } },
                    tooltip: {
                        backgroundColor: Theme.c('surface-2', 0.96), titleColor: Theme.c('ink-strong'), bodyColor: Theme.c('ink-2'),
                        borderColor: Theme.c('ink', 0.1), borderWidth: 1,
                        callbacks: { label: (tt) => tt.parsed.y == null ? tt.dataset.label + ': N/A' : tt.dataset.label + ': ' + tt.parsed.y.toFixed(1) + '%' }
                    },
                    title: { display: true, text: country.name + ' — Long-Term PPG External Debt by Currency', color: Theme.c('ink'), font: { size: 13, weight: '600' }, padding: { bottom: 10 } }
                },
                scales: {
                    x: { stacked: true, ticks: { color: Theme.c('ink-3'), font: { size: 10 }, maxRotation: 0, autoSkip: true, maxTicksLimit: 20 }, grid: { display: false }, title: { display: true, text: 'Year', color: Theme.c('ink-4'), font: { size: 11 } } },
                    y: { stacked: true, beginAtZero: true, max: 100, ticks: { color: Theme.c('ink-4'), font: { size: 10 }, callback: (v) => v + '%' }, grid: { color: Theme.c('ink-5', 0.3) }, title: { display: true, text: '% of LT PPG Debt', color: Theme.c('ink-4'), font: { size: 11 } } }
                }
            }
        }));

        // Table
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            const tableYears = years.slice(-10).reverse();
            let hdr = '<tr><th>Year</th>';
            currencies.forEach(c => { hdr += '<th>' + c.label + '</th>'; });
            hdr += '<th>Total</th></tr>';
            thead.innerHTML = hdr;
            let rows = '';
            tableYears.forEach(y => {
                const yvals = history[y] || {};
                rows += '<tr><td>' + y + '</td>';
                let total = 0, hasAny = false;
                currencies.forEach(c => {
                    const v = yvals[c.key];
                    if (v != null) { rows += '<td>' + v.toFixed(1) + '%</td>'; total += v; hasAny = true; }
                    else { rows += '<td>—</td>'; }
                });
                rows += '<td>' + (hasAny ? total.toFixed(1) + '%' : '—') + '</td></tr>';
            });
            tbody.innerHTML = rows;
        }
        const tc = document.getElementById('panel-table-container');
        if (tc) tc.style.display = '';

        const metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            const m = data.meta || {};
            const parts = [];
            if (m.source) parts.push(m.source);
            if (m.year_range) parts.push('Year range: ' + m.year_range);
            parts.push('Long-term PPG external debt only (publicly guaranteed)');
            if (m.last_updated) parts.push('Updated: ' + m.last_updated);
            metaEl.textContent = parts.join(' · ');
        }
    }

    // ── Debt Stock ($B over time) — total / lt / st ──────────────────────
    function _drawDebtStock(data, iso, subview, stockKey) {
        const stocks = data.stocks || {};
        const country = stocks[iso];
        const stockSeries = data.stock_series || [];
        const seriesMeta = stockSeries.find(s => s.key === stockKey) || { label: subview, color: Theme.c('blue') };

        if (!country) {
            _drawNoCountryData(seriesMeta.label);
            return;
        }

        const history = country.history || {};
        const years = Object.keys(history).sort();
        const values = years.map(y => {
            const v = (history[y] || {})[stockKey];
            return v != null ? v : null;
        });

        // Latest + 5y change for summary
        const lastIdx = (() => {
            for (let i = values.length - 1; i >= 0; i--) if (values[i] != null) return i;
            return -1;
        })();
        const latest = lastIdx >= 0 ? values[lastIdx] : null;
        const latestYear = lastIdx >= 0 ? years[lastIdx] : '';
        const fiveBackIdx = lastIdx >= 5 && values[lastIdx - 5] != null ? lastIdx - 5 : -1;
        const fiveYrChange = (latest != null && fiveBackIdx >= 0)
            ? ((latest - values[fiveBackIdx]) / values[fiveBackIdx]) * 100
            : null;

        const fmt$B = (v) => v == null ? '—' : (v >= 1000 ? '$' + (v/1000).toFixed(1) + 'T' : '$' + v.toFixed(1) + 'B');

        const summary = document.getElementById('panel-summary');
        if (summary) {
            summary.innerHTML = `
                <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin-bottom:20px;width:100%;">
                    <div style="background:var(--surface-2);border-radius:8px;padding:14px;text-align:center;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">${seriesMeta.label}</div>
                        <div style="color:${seriesMeta.color};font-size:24px;font-weight:700;margin-top:4px;">${fmt$B(latest)}</div>
                        <div style="color:var(--ink-4);font-size:11px;">${latestYear}</div>
                    </div>
                    <div style="background:var(--surface-2);border-radius:8px;padding:14px;text-align:center;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">5-Year Change</div>
                        <div style="color:${fiveYrChange != null && fiveYrChange < 0 ? Theme.c('green') : Theme.c('amber')};font-size:24px;font-weight:700;margin-top:4px;">${fiveYrChange == null ? '—' : (fiveYrChange >= 0 ? '+' : '') + fiveYrChange.toFixed(1) + '%'}</div>
                        <div style="color:var(--ink-4);font-size:11px;">vs ${lastIdx >= 5 ? years[lastIdx-5] : ''}</div>
                    </div>
                    <div style="background:var(--surface-2);border-radius:8px;padding:14px;text-align:center;">
                        <div style="color:var(--ink-3);font-size:11px;text-transform:uppercase;letter-spacing:0.05em;">Reporting Years</div>
                        <div style="color:var(--ink-strong);font-size:24px;font-weight:700;margin-top:4px;">${years.length}</div>
                        <div style="color:var(--ink-4);font-size:11px;">${years.length ? years[0] + '–' + years[years.length - 1] : ''}</div>
                    </div>
                </div>
            `;
        }

        PD.destroyChart('main');
        const canvasEl = document.getElementById('panel-chart');
        if (!canvasEl) return;
        const ctx = canvasEl.getContext('2d');

        PD.setChart('main', new Chart(ctx, {
            type: 'line',
            data: {
                labels: years,
                datasets: [{
                    label: seriesMeta.label + ' ($B)',
                    data: values,
                    borderColor: seriesMeta.color,
                    backgroundColor: seriesMeta.color + '22',
                    borderWidth: 2,
                    fill: true,
                    pointRadius: 0,
                    pointHitRadius: 6,
                    tension: 0.2,
                    spanGaps: true,
                }]
            },
            options: {
                responsive: true, maintainAspectRatio: false,
                interaction: { mode: 'index', intersect: false },
                plugins: {
                    legend: { display: false },
                    tooltip: {
                        backgroundColor: Theme.c('surface-2', 0.96), titleColor: Theme.c('ink-strong'), bodyColor: Theme.c('ink-2'),
                        borderColor: Theme.c('ink', 0.1), borderWidth: 1,
                        callbacks: { label: (tt) => tt.parsed.y == null ? 'N/A' : seriesMeta.label + ': ' + fmt$B(tt.parsed.y) }
                    },
                    title: { display: true, text: country.name + ' — ' + seriesMeta.label, color: Theme.c('ink'), font: { size: 13, weight: '600' }, padding: { bottom: 10 } }
                },
                scales: {
                    x: { ticks: { color: Theme.c('ink-3'), font: { size: 10 }, maxRotation: 0, autoSkip: true, maxTicksLimit: 20 }, grid: { color: Theme.c('ink-5', 0.3) }, title: { display: true, text: 'Year', color: Theme.c('ink-4'), font: { size: 11 } } },
                    y: { beginAtZero: true, ticks: { color: Theme.c('ink-4'), font: { size: 10 }, callback: (v) => fmt$B(v) }, grid: { color: Theme.c('ink-5', 0.3) }, title: { display: true, text: 'USD Billions', color: Theme.c('ink-4'), font: { size: 11 } } }
                }
            }
        }));

        // Table — last 10 years
        const thead = document.getElementById('panel-thead');
        const tbody = document.getElementById('panel-tbody');
        if (thead && tbody) {
            thead.innerHTML = '<tr><th>Year</th><th>' + seriesMeta.label + ' ($B)</th><th>YoY Change</th></tr>';
            const tableYears = years.slice(-10).reverse();
            let rows = '';
            tableYears.forEach(y => {
                const yi = years.indexOf(y);
                const v = values[yi];
                const prev = yi > 0 ? values[yi-1] : null;
                const yoy = (v != null && prev != null && prev !== 0) ? ((v - prev)/prev)*100 : null;
                rows += '<tr><td>' + y + '</td><td>' + fmt$B(v) + '</td><td>'
                     + (yoy == null ? '—' : (yoy >= 0 ? '+' : '') + yoy.toFixed(1) + '%')
                     + '</td></tr>';
            });
            tbody.innerHTML = rows;
        }
        const tc = document.getElementById('panel-table-container');
        if (tc) tc.style.display = '';

        const metaEl = document.getElementById('panel-meta');
        if (metaEl) {
            const m = data.meta || {};
            const parts = [];
            if (m.source) parts.push(m.source);
            if (m.year_range) parts.push('Year range: ' + m.year_range);
            parts.push('External debt stocks (USD billions, current prices)');
            parts.push('Currency composition is published by WB IDS only for Long-Term PPG');
            if (m.last_updated) parts.push('Updated: ' + m.last_updated);
            metaEl.textContent = parts.join(' · ');
        }
    }

    function _drawNoCountryData(label) {
        const summary = document.getElementById('panel-summary');
        if (summary) summary.innerHTML = '';
        PD.destroyChart('main');
        const chartEl = document.getElementById('panel-chart-container');
        if (chartEl) {
            chartEl.innerHTML = `
                <div style="padding:60px 24px;text-align:center;color:var(--ink-3);">
                    <p style="font-size:14px;margin:0;">No ${label} data for this country in WB IDS.</p>
                </div>
            `;
        }
        const tc = document.getElementById('panel-table-container');
        if (tc) tc.style.display = 'none';
    }

})();
