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
    'us': 'USA', 'usa': 'USA', 'america': 'USA', 'american': 'USA',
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
    toks = [t for t in _words(q or '')]
    neg = [t[1:].lower() for t in (q or '').split() if t.startswith('-') and len(t) > 1]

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
        if toks and q.strip().lower() == m['id'].split(':', 1)[-1].lower():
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

    # Live FRED search adds series we don't list locally (first page only).
    if remote and toks and offset == 0 and filters.get('source') in (None, 'FRED') \
            and not any(k in filters for k in ('region', 'category', 'frequency')):
        local_ids = {m['id'] for _, _, m in matched}
        extra = [m for m in PROVIDERS['fred'].search_remote(q) if m['id'] not in local_ids]
        results += extra
        total += len(extra)

    return {'total': total, 'results': results, 'facets': facets}


# ── data + transforms ─────────────────────────────────────────────────────

def _to_series(points):
    if not points:
        return pd.Series(dtype=float)
    s = pd.Series([v for _, v in points], index=pd.to_datetime([d for d, _ in points]), dtype=float)
    return s[~s.index.duplicated(keep='last')].sort_index()


def convert_frequency(s, from_freq, to_freq, how='mean'):
    """Downsample to W/M/Q/A (never upsample)."""
    if s.empty or not to_freq or FREQ_ORDER.get(to_freq, -1) <= FREQ_ORDER.get(from_freq, -1):
        return s, from_freq
    r = s.resample(FREQ_PANDAS[to_freq])
    out = r.last() if how == 'last' else (r.sum() if how == 'sum' else r.mean())
    return out.dropna(), to_freq


def apply_transform(s, transform, freq):
    if s.empty or transform in (None, '', 'level'):
        return s
    if transform in ('pct_yoy', 'diff_yoy'):
        if freq == 'D':
            prev = s.reindex(s.index - pd.DateOffset(years=1), method='ffill')
            prev.index = s.index
            # need a real observation within ~10 days of one year earlier
            if not s.empty:
                first_ok = s.index[0] + pd.DateOffset(years=1)
                prev[s.index < first_ok] = float('nan')
        else:
            prev = s.shift(PERIODS_PER_YEAR.get(freq, 12))
        out = (s / prev - 1) * 100 if transform == 'pct_yoy' else s - prev
    elif transform == 'pct_pop':
        out = s.pct_change(fill_method=None) * 100
    elif transform == 'diff_pop':
        out = s.diff()
    elif transform == 'index100':
        base = s.dropna()
        out = s / base.iloc[0] * 100 if len(base) and base.iloc[0] else s * float('nan')
    else:
        raise ValueError(f'unknown transform {transform!r}')
    return out.replace([float('inf'), float('-inf')], float('nan')).dropna()


def fetch_raw(series_id):
    pkey, _, key = series_id.partition(':')
    prov = PROVIDERS.get(pkey)
    if not prov or not key:
        raise KeyError(series_id)
    return prov.fetch(key)


def get_series(series_id, transform='level', freq=None, how='mean', start=None, end=None):
    meta = get_meta(series_id)
    if meta is None and series_id.startswith('fred:'):
        sid = series_id.split(':', 1)[1]
        meta = {'id': series_id, 'name': sid, 'source': 'FRED', 'region': '', 'region_code': '',
                'category': 'FRED (all series)', 'frequency': 'M', 'unit': '', 'tags': [sid]}
    if meta is None:
        raise KeyError(series_id)
    raw = fetch_raw(series_id)
    s = _to_series(raw['points'])
    native = meta['frequency']
    if native == 'M' and len(s) > 400 and s.index.to_series().diff().dt.days.median() < 10:
        native = 'D'
    s, eff_freq = convert_frequency(s, native, freq, how)
    # rebase to the first point inside the range, not the first ever
    if transform == 'index100' and start:
        s = s[s.index >= pd.Timestamp(start)]
    s = apply_transform(s, transform, eff_freq)
    if start:
        s = s[s.index >= pd.Timestamp(start)]
    if end:
        s = s[s.index <= pd.Timestamp(end)]
    return {
        'meta': {**meta, 'frequency': eff_freq},
        'transform': transform or 'level',
        'transform_label': TRANSFORMS.get(transform or 'level'),
        'forecast_from': raw.get('forecast_from'),
        'points': [[d.strftime('%Y-%m-%d'), round(float(v), 6)] for d, v in s.items()],
    }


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
    ]
    for r, (label, vals) in enumerate(header_rows, 1):
        ws.cell(r, 1, label).font = bold
        for c, v in enumerate(vals, 2):
            cell = ws.cell(r, c, v)
            cell.font = bold if r == 1 else Font(italic=True, color='666666')
            cell.alignment = Alignment(wrap_text=True, vertical='top')
    first = len(header_rows) + 2
    ws.cell(first - 1, 1, 'Date').font = bold
    for i, d in enumerate(dates):
        row = first + i
        ws.cell(row, 1, pd.Timestamp(d).to_pydatetime()).number_format = 'yyyy-mm-dd'
        for c, lk in enumerate(lookup, 2):
            v = lk.get(d)
            if v is not None:
                ws.cell(row, c, v)
    ws.column_dimensions['A'].width = 12
    for c in range(2, len(series_list) + 2):
        ws.column_dimensions[get_column_letter(c)].width = 22
    ws.freeze_panes = ws.cell(first, 2)

    info = wb.create_sheet('Series details')
    cols = ['ID', 'Name', 'Source', 'Region', 'Category', 'Frequency', 'Unit', 'Transform',
            'First date', 'Last date', 'Last value']
    for c, h in enumerate(cols, 1):
        info.cell(1, c, h).font = bold
    for r, s in enumerate(series_list, 2):
        m, pts = s['meta'], s['points']
        vals = [m['id'], m['name'], m['source'], m['region'], m['category'], m['frequency'], m['unit'],
                s['transform_label'], pts[0][0] if pts else '', pts[-1][0] if pts else '',
                pts[-1][1] if pts else '']
        for c, v in enumerate(vals, 1):
            info.cell(r, c, v)
    for c, w in enumerate([26, 48, 16, 18, 14, 10, 18, 26, 12, 12, 12], 1):
        info.column_dimensions[get_column_letter(c)].width = w
    info.cell(len(series_list) + 3, 1, 'Exported from parramacro.com/data').font = Font(italic=True, color='666666')
    return wb
