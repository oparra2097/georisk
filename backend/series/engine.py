"""Search, transform and export for the data engine (see providers.py)."""
import logging
import re
import threading
from typing import Optional

import pandas as pd

from backend.series.providers import PROVIDERS

logger = logging.getLogger(__name__)

# Providers listed first rank first among equally good matches; the large
# country-by-indicator tables (WEO, World Bank) come last so a plain
# "inflation" search leads with the national releases.
_PROVIDER_RANK = {'fred': 0, 'cpi': 0, 'labor': 0, 'mkt': 1, 'em': 1, 'weo': 2, 'wb': 3}

# Country words that mean a region code (matched on the code, so "us"
# doesn't also match "United Kingdom" via "united").
_REGION_ALIASES = {
    'us': 'USA', 'usa': 'USA',
    'uk': 'GBR', 'britain': 'GBR', 'british': 'GBR', 'england': 'GBR',
    'eurozone': 'EA', 'ea': 'EA',
}

# Search words that should also match other spellings.
_ALIASES = {
    'inflation': ['cpi', 'hicp', 'prices'], 'cpi': ['hicp'], 'hicp': ['cpi'],
    'jobs': ['payrolls', 'employment'], 'employment': ['payrolls'],
    'oil': ['crude', 'wti', 'brent'], 'crude': ['oil'],
    'yield': ['yields', 'treasury'], 'yields': ['yield'], 'rates': ['rate'],
    'gdp': ['output'], 'fx': ['dollar', 'currency'], 'dollar': ['usd', 'dxy'],
}

FREQ_ORDER = {'D': 0, 'W': 1, 'M': 2, 'Q': 3, 'A': 4}
FREQ_PANDAS = {'W': 'W-FRI', 'M': 'MS', 'Q': 'QS', 'A': 'YS'}
PERIODS_PER_YEAR = {'W': 52, 'M': 12, 'Q': 4, 'A': 1}

TRANSFORMS = {
    'level':    'Level',
    'pct_yoy':  '% change y/y',
    'pct_pop':  '% change, period on period',
    'diff_pop': 'Change, period on period',
    'diff_yoy': 'Change y/y',
    'index100': 'Index, start of range = 100',
}

_index = None
_index_lock = threading.Lock()


def _words(text):
    return re.findall(r'[a-z0-9]+(?:\.[a-z0-9]+)*', text.lower())


def _build_index():
    rows = []
    for pkey, prov in PROVIDERS.items():
        try:
            for m in prov.list_series():
                hay = ' '.join([m['name'], m['source'], m['region'], m['region_code'], m['category'],
                                m['unit'], m['id'], ' '.join(m['tags'])])
                rows.append((m, set(_words(hay)), set(_words(m['name'])), pkey))
        except Exception as e:  # noqa: BLE001
            logger.warning(f'series provider {pkey} failed to list: {e}')
    return rows


def index():
    global _index
    if _index is None:
        with _index_lock:
            if _index is None:
                _index = _build_index()
    return _index


def get_meta(series_id) -> Optional[dict]:
    for m, *_ in index():
        if m['id'] == series_id:
            return m
    return None


def _token_score(tok, words, name_words, region_code=''):
    """Best score for one query word, or 0 if it doesn't match."""
    if tok in _REGION_ALIASES:
        return 5 if region_code == _REGION_ALIASES[tok] else 0
    cands = [tok] + _ALIASES.get(tok, [])
    best = 0
    for c in cands:
        if c in name_words:
            best = max(best, 6)
        elif c in words:
            best = max(best, 4)
        elif len(c) >= 3 and any(w.startswith(c) for w in name_words):
            best = max(best, 3)
        elif len(c) >= 3 and any(w.startswith(c) for w in words):
            best = max(best, 2)
    return best


FACETS = ('source', 'region', 'category', 'frequency')


def search(q='', filters=None, limit=50, offset=0, remote=True):
    """Ranked series matching every query word, with facet counts.

    filters: {facet: value}. Facet counts for each facet are computed with
    the other facets' filters applied (standard faceted search).
    """
    filters = {k: v for k, v in (filters or {}).items() if v and k in FACETS}
    parts = (q or '').split()
    toks = [t for p in parts if not p.startswith('-') for t in _words(p)]
    neg = [t for p in parts if p.startswith('-') and len(p) > 1 for t in _words(p[1:])]

    matched = []
    for m, words, name_words, pkey in index():
        if any(n in words for n in neg):
            continue
        score = 0
        ok = True
        for t in toks:
            s = _token_score(t, words, name_words, m['region_code'])
            if not s:
                ok = False
                break
            score += s
        if not ok:
            continue
        if toks and (q or '').strip().lower() == m['id'].split(':', 1)[-1].lower():
            score += 50
        matched.append((score, (_PROVIDER_RANK.get(pkey, 5), m.get('priority', 50)), m))

    def passes(m, skip=None):
        return all(m[f] == v for f, v in filters.items() if f != skip)

    facets = {}
    for f in FACETS:
        counts = {}
        for _, _, m in matched:
            if passes(m, skip=f) and m[f]:
                counts[m[f]] = counts.get(m[f], 0) + 1
        facets[f] = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))

    hits = [(s, r, m) for s, r, m in matched if passes(m)]
    hits.sort(key=lambda x: (-x[0], x[1], x[2]['name']))
    results = [m for _, _, m in hits[offset:offset + limit]]
    total = len(hits)
    # paging cursor over local hits only (live FRED extras aren't paged)
    next_offset = offset + len(results) if offset + len(results) < total else None

    # Live FRED search adds series we don't list locally (first page only).
    if remote and toks and offset == 0 and filters.get('source') in (None, 'FRED') \
            and not any(k in filters for k in ('region', 'category', 'frequency')):
        local_ids = {m['id'] for _, _, m in matched}
        extra = [m for m in PROVIDERS['fred'].search_remote(q) if m['id'] not in local_ids]
        results += extra
        total += len(extra)

    return {'total': total, 'results': results, 'facets': facets, 'next_offset': next_offset}


# ── data + transforms ─────────────────────────────────────────────────────

def _to_series(points):
    if not points:
        return pd.Series(dtype=float, index=pd.DatetimeIndex([]))
    s = pd.Series([v for _, v in points], index=pd.to_datetime([d for d, _ in points]), dtype=float)
    return s[~s.index.duplicated(keep='last')].sort_index()


FREQ_LABEL = {'D': 'Daily', 'W': 'Weekly', 'M': 'Monthly', 'Q': 'Quarterly', 'A': 'Annual'}


def infer_frequency(s, default='M'):
    """D/W/M/Q/A from the typical spacing of the dates."""
    if len(s) < 3:
        return default
    gap = s.index.to_series().diff().dt.days.median()
    return 'D' if gap <= 4 else 'W' if gap <= 10 else 'M' if gap <= 45 else 'Q' if gap <= 120 else 'A'


def convert_frequency(s, from_freq, to_freq, how='mean'):
    """Downsample to W/M/Q/A (never upsample). Drops a trailing period the
    data doesn't cover in full (e.g. this year when only 10 months are out).
    Returns (series, effective frequency, note or None)."""
    if s.empty or not to_freq or to_freq == from_freq:
        return s, from_freq, None
    if FREQ_ORDER.get(to_freq, -1) < FREQ_ORDER.get(from_freq, -1):
        return s, from_freq, (f'{FREQ_LABEL[from_freq]} data can’t be shown as '
                              f'{FREQ_LABEL[to_freq].lower()}; showing {FREQ_LABEL[from_freq].lower()}.')
    rule = FREQ_PANDAS[to_freq]
    r = s.resample(rule)
    out = r.last() if how == 'last' else (r.sum() if how == 'sum' else r.mean())
    out = out.dropna()
    note = None
    if len(out):
        step = pd.Timedelta(days={'D': 4, 'W': 7, 'M': 31, 'Q': 92}.get(from_freq, 31))
        last_raw = s.index[-1]
        if to_freq == 'W':          # labelled by the week's end (Friday)
            complete = last_raw >= out.index[-1] - pd.Timedelta(days=1)
        else:                       # labelled by the period's start
            nxt = out.index[-1] + pd.tseries.frequencies.to_offset(rule)
            complete = last_raw + step >= nxt
        if not complete:
            out = out.iloc[:-1]
            note = f'Latest {FREQ_LABEL[to_freq].lower()} period is incomplete and left out.'
    return out, to_freq, note


# How far back "a year ago" / "the previous period" is, and how close an
# observation must be to that date (None: the exact date must exist).
_YOY_TOL = {'D': '7D', 'W': '6D'}
_POP_OFFSET = {'W': pd.DateOffset(weeks=1), 'M': pd.DateOffset(months=1),
               'Q': pd.DateOffset(months=3), 'A': pd.DateOffset(years=1)}


def _lagged(s, offset, tol):
    """Value at (date - offset) for every date, matched by date, not by row,
    so a missing month never shifts the comparison."""
    target = s.index - offset
    prev = s.reindex(target, method='ffill', tolerance=pd.Timedelta(tol)) if tol else s.reindex(target)
    prev.index = s.index
    return prev


def apply_transform(s, transform, freq, base_date=None):
    if s.empty or transform in (None, '', 'level'):
        return s
    if transform in ('pct_yoy', 'diff_yoy'):
        prev = _lagged(s, pd.DateOffset(years=1), _YOY_TOL.get(freq))
    elif transform in ('pct_pop', 'diff_pop'):
        prev = s.shift(1) if freq == 'D' else _lagged(s, _POP_OFFSET.get(freq, pd.DateOffset(months=1)),
                                                       '3D' if freq == 'W' else None)
    elif transform == 'index100':
        after = s[s.index >= pd.Timestamp(base_date)] if base_date else s
        base = after.dropna()
        if not len(base) or base.iloc[0] <= 0:
            return s.iloc[0:0]           # no meaningful base
        return (s / base.iloc[0] * 100).dropna()
    else:
        raise ValueError(f'unknown transform {transform!r}')
    if transform.startswith('pct'):
        prev = prev.where(prev > 0)      # % change from zero/negative is meaningless
        out = (s / prev - 1) * 100
    else:
        out = s - prev
    return out.replace([float('inf'), float('-inf')], float('nan')).dropna()


def fetch_raw(series_id):
    pkey, _, key = series_id.partition(':')
    prov = PROVIDERS.get(pkey)
    if not prov or not key:
        raise KeyError(series_id)
    return prov.fetch(key)


def resolve_meta(series_id, points=None):
    """Index meta, or for a FRED id outside the core list, FRED's own title
    and frequency (inferred from the data when FRED can't be asked)."""
    meta = get_meta(series_id)
    if meta is not None:
        return meta
    if not series_id.startswith('fred:'):
        raise KeyError(series_id)
    sid = series_id.split(':', 1)[1]
    info = PROVIDERS['fred'].series_info(sid) or {}
    freq = info.get('frequency') or (infer_frequency(_to_series(points)) if points else 'M')
    return {'id': series_id, 'name': info.get('name') or sid, 'source': 'FRED', 'region': '',
            'region_code': '', 'category': 'FRED (all series)', 'frequency': freq,
            'unit': info.get('unit', ''), 'tags': [sid], 'priority': 50, 'note': ''}


def first_date(series_id, start=None):
    """First observation on/after start (for a common index=100 base)."""
    s = _to_series(fetch_raw(series_id)['points'])
    if start:
        s = s[s.index >= pd.Timestamp(start)]
    return s.index[0] if len(s) else None


def get_series(series_id, transform='level', freq=None, how='mean', start=None, end=None, base_date=None):
    raw = fetch_raw(series_id)
    meta = resolve_meta(series_id, raw['points'])
    s = _to_series(raw['points'])
    native = meta['frequency']
    if native in ('M', 'W') and len(s) > 400 and infer_frequency(s) == 'D':
        native = 'D'
    s, eff_freq, note = convert_frequency(s, native, freq, how)
    s = apply_transform(s, transform, eff_freq, base_date or start)
    if start:
        s = s[s.index >= pd.Timestamp(start)]
    if end:
        s = s[s.index <= pd.Timestamp(end)]
    label = TRANSFORMS.get(transform or 'level')
    if transform == 'index100' and len(s):
        ref = base_date or start
        after = s[s.index >= pd.Timestamp(ref)] if ref else s
        b = after.index[0] if len(after) else s.index[0]
        label = f'Index, {b:%b %Y} = 100'
    notes = [n for n in (meta.get('note'), note) if n]
    return {
        'meta': {**meta, 'frequency': eff_freq},
        'transform': transform or 'level',
        'transform_label': label,
        'forecast_from': raw.get('forecast_from'),
        'note': ' '.join(notes),
        'points': [[d.strftime('%Y-%m-%d'), round(float(v), 6)] for d, v in s.items()],
    }


def _text(cell):
    """Keep text that starts like a formula as plain text in Excel."""
    if isinstance(cell.value, str) and cell.value[:1] in ('=', '+', '-', '@', '\t', '\r'):
        cell.data_type = 's'
    return cell


def export_xlsx(series_list):
    """Workbook: aligned data (one column per series) + series details."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, Alignment
    from openpyxl.utils import get_column_letter

    wb = Workbook()
    ws = wb.active
    ws.title = 'Data'
    bold = Font(bold=True)
    dates = sorted({d for s in series_list for d, _ in s['points']})
    lookup = [dict((d, v) for d, v in s['points']) for s in series_list]

    header_rows = [
        ('Series', [s['meta']['name'] for s in series_list]),
        ('Transform', [s['transform_label'] for s in series_list]),
        ('Unit', [s['meta']['unit'] for s in series_list]),
        ('Source', [s['meta']['source'] for s in series_list]),
        ('ID', [s['meta']['id'] for s in series_list]),
        ('Forecast from', [s.get('forecast_from') or '' for s in series_list]),
    ]
    for r, (label, vals) in enumerate(header_rows, 1):
        ws.cell(r, 1, label).font = bold
        for c, v in enumerate(vals, 2):
            cell = _text(ws.cell(r, c, v))
            cell.font = bold if r == 1 else Font(italic=True, color='666666')
            cell.alignment = Alignment(wrap_text=True, vertical='top')
    first = len(header_rows) + 2
    ws.cell(first - 1, 1, 'Date').font = bold
    fc_font = Font(italic=True, color='888888')
    for i, d in enumerate(dates):
        row = first + i
        ws.cell(row, 1, pd.Timestamp(d).to_pydatetime()).number_format = 'yyyy-mm-dd'
        for c, (lk, s) in enumerate(zip(lookup, series_list), 2):
            v = lk.get(d)
            if v is not None:
                cell = ws.cell(row, c, v)
                if s.get('forecast_from') and d >= s['forecast_from']:
                    cell.font = fc_font          # forecasts in grey italics
    ws.column_dimensions['A'].width = 12
    for c in range(2, len(series_list) + 2):
        ws.column_dimensions[get_column_letter(c)].width = 22
    ws.freeze_panes = ws.cell(first, 2)

    info = wb.create_sheet('Series details')
    cols = ['ID', 'Name', 'Source', 'Region', 'Category', 'Frequency', 'Unit', 'Transform',
            'First date', 'Last actual date', 'Last actual value', 'Forecast from', 'Notes']
    for c, h in enumerate(cols, 1):
        info.cell(1, c, h).font = bold
    for r, s in enumerate(series_list, 2):
        m, pts = s['meta'], s['points']
        fc = s.get('forecast_from')
        actual = [p for p in pts if not fc or p[0] < fc]
        vals = [m['id'], m['name'], m['source'], m['region'], m['category'], m['frequency'], m['unit'],
                s['transform_label'], pts[0][0] if pts else '', actual[-1][0] if actual else '',
                actual[-1][1] if actual else '', fc or '', s.get('note') or '']
        for c, v in enumerate(vals, 1):
            _text(info.cell(r, c, v))
    for c, w in enumerate([26, 48, 16, 18, 14, 10, 18, 26, 12, 14, 14, 12, 40], 1):
        info.column_dimensions[get_column_letter(c)].width = w
    info.cell(len(series_list) + 3, 1, 'Exported from parramacro.com/data. Forecast values are in grey italics.').font = \
        Font(italic=True, color='666666')
    return wb
