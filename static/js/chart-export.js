/* PNG export for dashboard charts, branded for sharing.
 *
 * ChartExport.attach({ source }) adds a "PNG" button to the header of
 * every .lm-section that holds a chart <canvas id="…">. The download is
 * the chart redrawn onto a solid background with its section title on
 * top, the source bottom-left and the Parra Macro wordmark bottom-right
 * (the house style of bank research charts). Colours follow the
 * current theme.
 *
 * ChartExport.download(canvas, { title, subtitle, legend, source, filename })
 * does the same for any canvas; legend is [{label, color, dashed | dash}].
 */
/* eslint-env browser */
(function () {
  'use strict';

  const BRAND = 'Parra Macro';

  function slug(s) {
    return (s || 'chart').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '').slice(0, 60);
  }

  function today() {
    return new Date().toISOString().slice(0, 10);
  }

  // Break text into at most maxLines lines that fit maxWidth. If it
  // doesn't all fit, the last line ends with an ellipsis.
  function wrap(ctx, text, maxWidth, maxLines) {
    const words = String(text || '').split(/\s+/).filter(Boolean);
    const lines = [];
    let line = '';
    words.forEach((w) => {
      const trial = line ? line + ' ' + w : w;
      if (!line || ctx.measureText(trial).width <= maxWidth) line = trial;
      else { lines.push(line); line = w; }
    });
    if (line) lines.push(line);
    if (lines.length <= maxLines && lines.every((l) => ctx.measureText(l).width <= maxWidth)) return lines;
    const out = lines.slice(0, maxLines);
    out[out.length - 1] = fit(ctx, lines.slice(maxLines - 1).join(' ') + ' ', maxWidth, true);
    return out;
  }

  // Shorten text to maxWidth with an ellipsis (always, if force).
  function fit(ctx, text, maxWidth, force) {
    if (!force && ctx.measureText(text).width <= maxWidth) return text;
    let t = text;
    while (t && ctx.measureText(t + '…').width > maxWidth) t = t.slice(0, -1);
    return t.replace(/\s+$/, '') + '…';
  }

  /* opts: title, subtitle, legend [{label, color, dashed}], source.
     Layout, top to bottom: title (up to 2 lines, shrinks to fit), subtitle,
     legend, chart, then source bottom-left and the wordmark bottom-right. */
  function compose(canvas, opts) {
    // Work at the chart's backing-store resolution so the PNG is as
    // sharp as the screen (Chart.js already scales by devicePixelRatio).
    const k = canvas.width / (canvas.clientWidth || canvas.width) || 1;
    const pad = 24 * k;
    const width = canvas.width + pad * 2;
    const inner = width - pad * 2;
    const sans = getComputedStyle(document.body).fontFamily || 'sans-serif';
    const serif = (getComputedStyle(document.documentElement).getPropertyValue('--font-serif') || 'Georgia, serif').trim();
    const m = document.createElement('canvas').getContext('2d');   // for measuring

    // Title: largest size (20 → 15) at which it fits in two lines.
    let titleSize = 20 * k;
    let titleLines = [];
    if (opts.title) {
      for (let size = 20; size >= 15; size--) {
        titleSize = size * k;
        m.font = `600 ${titleSize}px ${serif}`;
        titleLines = wrap(m, opts.title, inner, 2);
        if (!titleLines[titleLines.length - 1].endsWith('…')) break;   // fits at this size
      }
    }
    const titleLH = titleSize * 1.25;
    const subSize = 13 * k;

    // Legend: rows of [line swatch + label], wrapping to the next row.
    const legSize = 12.5 * k;
    const sw = 18 * k;
    const legRows = [];
    if (opts.legend && opts.legend.length) {
      m.font = `${legSize}px ${sans}`;
      let row = [];
      let x = 0;
      opts.legend.forEach((it) => {
        const label = fit(m, it.label, inner - sw - 8 * k);
        const w = sw + 6 * k + m.measureText(label).width;
        if (row.length && x + w > inner) { legRows.push(row); row = []; x = 0; }
        row.push({ ...it, label, x, w });
        x += w + 18 * k;
      });
      if (row.length) legRows.push(row);
    }
    const legLH = legSize * 1.6;

    let headH = 0;
    if (titleLines.length) headH += titleLines.length * titleLH;
    if (opts.subtitle) headH += 6 * k + subSize * 1.3;
    if (legRows.length) headH += 12 * k + legRows.length * legLH;
    headH += 12 * k;
    const footH = 48 * k;

    const out = document.createElement('canvas');
    out.width = width;
    out.height = pad + headH + canvas.height + footH;
    const ctx = out.getContext('2d');
    ctx.fillStyle = Theme.c('surface');
    ctx.fillRect(0, 0, out.width, out.height);
    ctx.textBaseline = 'top';
    ctx.textAlign = 'left';

    let y = pad;
    ctx.fillStyle = Theme.c('ink-strong');
    ctx.font = `600 ${titleSize}px ${serif}`;
    titleLines.forEach((line) => { ctx.fillText(line, pad, y); y += titleLH; });
    if (opts.subtitle) {
      y += 6 * k;
      ctx.font = `${subSize}px ${sans}`;
      ctx.fillStyle = Theme.c('ink-3');
      ctx.fillText(fit(ctx, opts.subtitle, inner), pad, y);
      y += subSize * 1.3;
    }
    if (legRows.length) {
      y += 12 * k;
      ctx.font = `${legSize}px ${sans}`;
      legRows.forEach((row) => {
        row.forEach((it) => {
          const mid = y + legLH / 2;
          ctx.strokeStyle = it.color;
          ctx.lineWidth = 2.5 * k;
          ctx.setLineDash(it.dash ? it.dash.map((v) => v * k) : (it.dashed ? [5 * k, 4 * k] : []));
          ctx.beginPath();
          ctx.moveTo(pad + it.x, mid);
          ctx.lineTo(pad + it.x + sw, mid);
          ctx.stroke();
          ctx.setLineDash([]);
          ctx.fillStyle = Theme.c('ink-2');
          ctx.textBaseline = 'middle';
          ctx.fillText(it.label, pad + it.x + sw + 6 * k, mid);
          ctx.textBaseline = 'top';
        });
        y += legLH;
      });
    }

    const chartTop = pad + headH;
    ctx.drawImage(canvas, pad, chartTop);

    // Footer: source bottom-left, wordmark bottom-right, same line.
    const footMid = chartTop + canvas.height + footH / 2;
    const logoSize = 20 * k;
    ctx.textBaseline = 'middle';
    ctx.font = `700 ${logoSize}px ${serif}`;
    const logoW = ctx.measureText(BRAND).width;
    ctx.fillStyle = Theme.c('ink-strong');
    ctx.textAlign = 'right';
    ctx.fillText(BRAND, pad + inner, footMid);
    ctx.textAlign = 'left';
    ctx.font = `${12 * k}px ${sans}`;
    ctx.fillStyle = Theme.c('ink-4');
    if (opts.source) ctx.fillText(fit(ctx, `Source: ${opts.source}`, inner - logoW - 24 * k), pad, footMid);

    return out;
  }

  function download(canvas, opts) {
    opts = opts || {};
    if (!canvas || !canvas.width || !canvas.height) return false;
    const out = compose(canvas, opts);
    const a = document.createElement('a');
    a.download = opts.filename || `parramacro-${slug(opts.title)}-${today()}.png`;
    a.href = out.toDataURL('image/png');
    document.body.appendChild(a);
    a.click();
    a.remove();
    return true;
  }

  function attach(config) {
    config = config || {};
    document.querySelectorAll('.lm-section').forEach((section) => {
      const canvas = section.querySelector('canvas[id]');
      const header = section.querySelector('.lm-section-header');
      if (!canvas || !header || header.querySelector('.chart-png-btn')) return;

      // Keep any existing toggles and the new button together on the right.
      let actions = header.querySelector('.lm-section-actions');
      if (!actions) {
        actions = document.createElement('div');
        actions.className = 'lm-section-actions';
        const toggles = header.querySelector(':scope > .lm-toggle-group');
        if (toggles) actions.appendChild(toggles);
        header.appendChild(actions);
      }

      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'chart-png-btn';
      btn.title = 'Download this chart as a PNG';
      btn.innerHTML = '<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M21 15v4a2 2 0 01-2 2H5a2 2 0 01-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>PNG';
      btn.addEventListener('click', () => {
        const h2 = section.querySelector('h2');
        const title = h2 ? h2.textContent.replace(/\s+/g, ' ').trim() : '';
        const prefix = config.titlePrefix ? `${config.titlePrefix}: ` : '';
        if (!download(canvas, { title: prefix + title, source: config.source })) {
          const label = btn.innerHTML;
          btn.textContent = 'No chart yet';
          setTimeout(() => { btn.innerHTML = label; }, 1500);
        }
      });
      actions.appendChild(btn);
    });
  }

  window.ChartExport = { attach, download, compose };
})();
