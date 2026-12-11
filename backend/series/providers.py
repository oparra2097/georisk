"""Series providers for the data engine.

Every provider lists its series from static metadata (cheap, no network)
and fetches one series on demand from the existing cached data sources.
A series is identified by ``<provider>:<key>``, e.g. ``weo:NGDP_RPCH:BRA``
or ``fred:UNRATE``.

list_series() -> iterable of meta dicts:
    id, name, source, region, region_code, category, frequency (D/W/M/Q/A),
    unit, tags (list of extra search words)
fetch(key) -> {'points': [(YYYY-MM-DD, float), ...], 'forecast_from': date|None}
"""
import csv
import io
import json
import logging
import os
import re
from typing import Optional

logger = logging.getLogger(__name__)

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


# ── helpers ──────────────────────────────────────────────────────────────

def norm_date(s) -> Optional[str]:
    """'2024' / '2024-03' / '2024-03-15' / '2024Q2' / '2024-Q2' -> 'YYYY-MM-DD'."""
    if s is None:
        return None
    s = str(s).strip()
    m = re.fullmatch(r'(\d{4})-?Q([1-4])', s)
    if m:
        return f'{m.group(1)}-{(int(m.group(2)) - 1) * 3 + 1:02d}-01'
    if re.fullmatch(r'\d{4}', s):
        return f'{s}-01-01'
    if re.fullmatch(r'\d{4}-\d{2}', s):
        return f'{s}-01'
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}.*', s):
        return s[:10]
    return None


def _points(rows, date_key='date', value_key='value'):
    out = []
    for r in rows or []:
        d = norm_date(r.get(date_key))
        v = r.get(value_key)
        if d is None or v is None:
            continue
        try:
            out.append((d, float(v)))
        except (TypeError, ValueError):
            continue
    out.sort()
    return out


_COUNTRIES = None


def countries():
    """[(iso3, name, region)] from static/data/country_codes.json."""
    global _COUNTRIES
    if _COUNTRIES is None:
        try:
            with open(os.path.join(_ROOT, 'static', 'data', 'country_codes.json')) as f:
                rows = json.load(f)
            _COUNTRIES = [(r['alpha-3'], r['name'], r.get('region') or '') for r in rows if r.get('alpha-3')]
        except Exception as e:  # noqa: BLE001
            logger.warning(f'country_codes.json unreadable: {e}')
            _COUNTRIES = []
    return _COUNTRIES


def _meta(id_, name, source, region, region_code, category, frequency, unit, tags=(), priority=50, note=''):
    """priority: lower sorts first among equally good search matches
    (headline series ahead of their components). note: shown with the
    series, e.g. limits on how much history the source provides."""
    return {
        'id': id_, 'name': name, 'source': source, 'region': region,
        'region_code': region_code, 'category': category, 'frequency': frequency,
        'unit': unit, 'tags': list(tags), 'priority': priority, 'note': note,
    }


# ── IMF World Economic Outlook (indicator x country, annual) ──────────────

WEO_INDICATORS = {
    # code: (name, category, unit)
    'NGDP_RPCH':   ('Real GDP growth', 'Growth', '% y/y'),
    'NGDPD':       ('GDP, current prices', 'Growth', 'USD bn'),
    'PPPGDP':      ('GDP, PPP', 'Growth', 'Intl $ bn'),
    'PPPPC':       ('GDP per capita, PPP', 'Growth', 'Intl $'),
    'PCPIPCH':     ('Inflation, average consumer prices', 'Prices', '% y/y'),
    'LUR':         ('Unemployment rate', 'Labor', '%'),
    'BCA_NGDPD':   ('Current account balance', 'Trade', '% of GDP'),
    'BCA':         ('Current account balance', 'Trade', 'USD bn'),
    'TX_RPCH':     ('Export volumes, goods & services', 'Trade', '% y/y'),
    'TM_RPCH':     ('Import volumes, goods & services', 'Trade', '% y/y'),
    'GGXWDG_NGDP': ('General government gross debt', 'Fiscal', '% of GDP'),
    'GGXCNL_NGDP': ('General government net lending/borrowing', 'Fiscal', '% of GDP'),
}


class WeoProvider:
    key = 'weo'
    source = 'IMF WEO'

    def list_series(self):
        for rank, (code, (name, cat, unit)) in enumerate(WEO_INDICATORS.items()):
            for iso, cname, region in countries():
                yield _meta(f'weo:{code}:{iso}', f'{cname}: {name}', self.source, cname, iso,
                            cat, 'A', unit, (code, region, 'IMF', 'forecast', 'annual'), rank)

    def fetch(self, key):
        code, iso = key.split(':', 1)
        from backend.data_sources.imf_weo import get_weo_data
        data = get_weo_data(code) or {}
        values = ((data.get('countries') or {}).get(iso) or {}).get('values') or {}
        pts = _points([{'date': y, 'value': v} for y, v in values.items()])
        fy = data.get('forecast_start_year')
        return {'points': pts, 'forecast_from': f'{fy}-01-01' if fy else None}


# ── World Bank WDI (indicator x country, annual) ──────────────────────────

WB_INDICATORS = {
    'NY.GDP.MKTP.KD.ZG':    ('GDP growth', 'Growth', '% y/y'),
    'FP.CPI.TOTL.ZG':       ('Inflation, consumer prices', 'Prices', '% y/y'),
    'SL.UEM.TOTL.ZS':       ('Unemployment rate (ILO)', 'Labor', '%'),
    'NE.EXP.GNFS.ZS':       ('Exports of goods & services', 'Trade', '% of GDP'),
    'NE.IMP.GNFS.ZS':       ('Imports of goods & services', 'Trade', '% of GDP'),
    'NE.TRD.GNFS.ZS':       ('Trade openness', 'Trade', '% of GDP'),
    'BX.KLT.DINV.WD.GD.ZS': ('FDI net inflows', 'Trade', '% of GDP'),
    'FI.RES.TOTL.MO':       ('Total reserves', 'Trade', 'months of imports'),
    'GC.DOD.TOTL.GD.ZS':    ('Central government debt', 'Fiscal', '% of GDP'),
    'SP.POP.TOTL':          ('Population', 'Demographics', 'persons'),
}


class WorldBankProvider:
    key = 'wb'
    source = 'World Bank'

    def list_series(self):
        for rank, (code, (name, cat, unit)) in enumerate(WB_INDICATORS.items()):
            for iso, cname, region in countries():
                yield _meta(f'wb:{code}:{iso}', f'{cname}: {name}', self.source, cname, iso,
                            cat, 'A', unit, (code, region, 'WDI', 'annual'), rank, 'World Bank data from 2000.')

    def fetch(self, key):
        code, iso = key.rsplit(':', 1)
        from backend.data_sources.world_bank import get_wb_data
        data = get_wb_data(code) or {}
        values = ((data.get('countries') or {}).get(iso) or {}).get('values') or {}
        return {'points': _points([{'date': y, 'value': v} for y, v in values.items()]),
                'forecast_from': None}


# ── National CPI releases (BLS / ONS / Eurostat) ──────────────────────────

class CpiProvider:
    """US CPI (BLS index levels), UK CPI (ONS annual rates), euro area
    HICP (Eurostat annual rates): headline aggregates + components."""
    key = 'cpi'

    def _defs(self):
        from backend.data_sources import bls_cpi, ons_cpi, eurostat_hicp
        bls_detail = {k: v for k, v in bls_cpi.BLS_DETAIL_COMPONENTS.items()}
        return [
            # (country code, region, source, overview dict, components dict, unit, getters)
            ('us', 'United States', 'USA', 'BLS', bls_cpi.BLS_SERIES,
             {**bls_cpi.BLS_COMPONENTS, **bls_detail}, 'index, NSA',
             bls_cpi.get_bls_cpi_data, (bls_cpi.get_bls_components, bls_cpi.get_bls_cpi_detail)),
            ('uk', 'United Kingdom', 'GBR', 'ONS', ons_cpi.ONS_SERIES,
             ons_cpi.ONS_COMPONENTS, '% y/y',
             ons_cpi.get_ons_cpi_data, (ons_cpi.get_ons_components,)),
            ('ea', 'Euro area', 'EA', 'Eurostat', eurostat_hicp.EUROSTAT_SERIES,
             eurostat_hicp.EUROSTAT_COMPONENTS, '% y/y',
             eurostat_hicp.get_eurostat_cpi_data, (eurostat_hicp.get_eurostat_components,)),
        ]

    def list_series(self):
        for cc, region, rcode, source, overview, comps, unit, _o, _c in self._defs():
            label = 'HICP' if cc == 'ea' else 'CPI'
            for rank, (k, v) in enumerate(overview.items()):
                yield _meta(f'cpi:{cc}:{k}', f'{region} {label}: {v["label"]}', source, region, rcode,
                            'Prices', 'M', unit, ('inflation', 'consumer prices', 'headline', label, k), rank)
            for k, v in comps.items():
                # e.g. ONS "food" exists as both headline and COICOP
                # component; give the component its own id.
                cid = f'comp.{k}' if k in overview else k
                yield _meta(f'cpi:{cc}:{cid}', f'{region} {label}: {v["label"]}', source, region, rcode,
                            'Prices', 'M', unit, ('inflation', 'component', label, v.get('group') or k), 20)

    def fetch(self, key):
        cc, k = key.split(':', 1)
        is_comp = k.startswith('comp.')
        k = k[5:] if is_comp else k
        for code, _r, _rc, _s, overview, comps, _u, get_overview, comp_getters in self._defs():
            if code != cc:
                continue
            getters = comp_getters if (is_comp or k not in overview) else (get_overview,)
            for g in getters:
                pts = ((g() or {}).get('series') or {}).get(k)
                if pts:
                    return {'points': _points(pts), 'forecast_from': None}
        return {'points': [], 'forecast_from': None}


# ── US labor market (BLS Employment Situation) ────────────────────────────

class LaborProvider:
    key = 'labor'
    source = 'BLS'

    def list_series(self):
        from backend.data_sources.bls_employment import BLS_SERIES
        for rank, (k, v) in enumerate(BLS_SERIES.items()):
            unit = v.get('units') or ('thousands' if 'payroll' in k or v.get('kind') == 'level' else '')
            yield _meta(f'labor:us:{k}', f'United States: {v["label"]}', self.source, 'United States', 'USA',
                        'Labor', 'M', unit, ('jobs', 'employment', 'payrolls' if 'payroll' in k else k), rank)

    def fetch(self, key):
        k = key.split(':', 1)[1]
        from backend.data_sources.bls_employment import get_bls_employment_data
        pts = ((get_bls_employment_data() or {}).get('series') or {}).get(k)
        return {'points': _points(pts), 'forecast_from': None}


# ── Markets (Yahoo Finance) ───────────────────────────────────────────────

_MARKET_CATEGORY = {'equity': 'Markets', 'commodity': 'Commodities', 'bond': 'Rates',
                    'fx': 'FX', 'indicator': 'Markets'}


class MarketProvider:
    key = 'mkt'
    source = 'Yahoo Finance'

    def list_series(self):
        from backend.data_sources.market_data import SYMBOLS
        extra_tags = {'CL=F': ('oil', 'wti'), 'BZ=F': ('oil', 'brent'), 'NG=F': ('gas', 'energy'),
                      '^TNX': ('10y', 'yield'), '^TYX': ('30y', 'yield'), '^FVX': ('5y', 'yield'),
                      '^IRX': ('3m', 'bill'), 'DX-Y.NYB': ('dxy', 'dollar'), '^VIX': ('volatility',)}
        for rank, (sym, info) in enumerate(SYMBOLS.items()):
            unit = '%' if info['type'] == 'bond' else ('index' if info['type'] in ('equity', 'indicator') else '')
            region = 'United States' if sym.startswith('^') and sym not in ('^N225',) else 'World'
            yield _meta(f'mkt:{sym}', info['name'], self.source, region, 'USA' if region == 'United States' else 'WLD',
                        _MARKET_CATEGORY.get(info['type'], 'Markets'), 'M', unit,
                        (sym, info['type'], info.get('group') or '') + extra_tags.get(sym, ()), rank,
                        'Monthly closes, last 10 years.')

    def fetch(self, key):
        from backend.data_sources.market_data import get_market_history
        h = get_market_history(key, '10y') or {}
        rows = [{'date': d, 'value': v} for d, v in zip(h.get('dates') or [], h.get('closes') or [])]
        return {'points': _points(rows), 'forecast_from': None}


# ── Emerging markets: CPI inflation (% y/y), policy rates, 10Y yields ─────

class EmProvider:
    key = 'em'
    source = 'Central banks (BIS / IMF)'

    def list_series(self):
        from backend.rates import em_config
        names = {**em_config._LATAM, **em_config._ASIA}
        for iso in em_config.ALL_ISO3:
            name = names[iso].get('name', iso)
            yield _meta(f'em:policy:{iso}', f'{name}: policy rate', self.source, name, iso,
                        'Rates', 'M', '%', ('central bank', 'interest rate', 'EM'))
            yield _meta(f'em:cpi:{iso}', f'{name}: consumer price inflation', self.source, name, iso,
                        'Prices', 'M', '% y/y', ('inflation', 'cpi', 'EM'))
            yield _meta(f'em:yield10:{iso}', f'{name}: 10-year government bond yield', 'Yahoo Finance / central banks',
                        name, iso, 'Rates', 'D', '%', ('bond', 'yield', '10Y', 'EM'), 50,
                        'About the last year of daily data.')

    def fetch(self, key):
        kind, iso = key.split(':', 1)
        from backend.data_sources import em_policy_rates
        if kind == 'policy':
            return {'points': _points(em_policy_rates.get_policy_rate_history(iso)), 'forecast_from': None}
        if kind == 'cpi':
            return {'points': _points(em_policy_rates.get_cpi_history(iso)), 'forecast_from': None}
        if kind == 'yield10':
            from backend.data_sources.em_yields import get_yield
            return {'points': _points((get_yield(iso) or {}).get('history')), 'forecast_from': None}
        return {'points': [], 'forecast_from': None}


# ── FRED: curated core list + live search over all of FRED ────────────────

FRED_CORE = {
    # id: (name, category, frequency, unit)
    'GDPC1':       ('Real GDP', 'Growth', 'Q', 'USD bn, chained 2017'),
    'A191RL1Q225SBEA': ('Real GDP growth', 'Growth', 'Q', '% q/q saar'),
    'GDPNOW':      ('Atlanta Fed GDPNow nowcast', 'Growth', 'Q', '% q/q saar'),
    'INDPRO':      ('Industrial production index', 'Growth', 'M', 'index 2017=100'),
    'RSAFS':       ('Retail sales', 'Growth', 'M', 'USD mn'),
    'UMCSENT':     ('University of Michigan consumer sentiment', 'Growth', 'M', 'index'),
    'HOUST':       ('Housing starts', 'Growth', 'M', 'thousands, saar'),
    'CPIAUCSL':    ('CPI, all items (SA)', 'Prices', 'M', 'index 1982-84=100'),
    'CPILFESL':    ('Core CPI (SA)', 'Prices', 'M', 'index 1982-84=100'),
    'PCEPI':       ('PCE price index', 'Prices', 'M', 'index 2017=100'),
    'PCEPILFE':    ('Core PCE price index', 'Prices', 'M', 'index 2017=100'),
    'T10YIE':      ('10-year breakeven inflation', 'Prices', 'D', '%'),
    'UNRATE':      ('Unemployment rate', 'Labor', 'M', '%'),
    'PAYEMS':      ('Nonfarm payrolls', 'Labor', 'M', 'thousands'),
    'ICSA':        ('Initial jobless claims', 'Labor', 'W', 'persons'),
    'JTSJOL':      ('Job openings (JOLTS)', 'Labor', 'M', 'thousands'),
    'FEDFUNDS':    ('Effective federal funds rate', 'Rates', 'M', '%'),
    'DFEDTARU':    ('Fed funds target range, upper', 'Rates', 'D', '%'),
    'DGS2':        ('2-year Treasury yield', 'Rates', 'D', '%'),
    'DGS10':       ('10-year Treasury yield', 'Rates', 'D', '%'),
    'T10Y2Y':      ('10Y–2Y Treasury spread', 'Rates', 'D', 'pp'),
    'T10Y3M':      ('10Y–3M Treasury spread', 'Rates', 'D', 'pp'),
    'MORTGAGE30US': ('30-year mortgage rate', 'Rates', 'W', '%'),
    'BAMLH0A0HYM2': ('US high-yield OAS', 'Credit', 'D', '%'),
    'BAMLC0A0CM':  ('US investment-grade OAS', 'Credit', 'D', '%'),
    'M2SL':        ('M2 money stock', 'Money', 'M', 'USD bn'),
    'WALCL':       ('Fed balance sheet, total assets', 'Money', 'W', 'USD mn'),
    'DTWEXBGS':    ('Trade-weighted US dollar (broad)', 'FX', 'D', 'index'),
    'DEXUSEU':     ('USD per EUR', 'FX', 'D', 'USD'),
    'DCOILWTICO':  ('WTI crude oil spot', 'Commodities', 'D', 'USD/bbl'),
    'GFDEGDQ188S': ('Federal debt', 'Fiscal', 'Q', '% of GDP'),
    'FYFSGDA188S': ('Federal surplus/deficit', 'Fiscal', 'A', '% of GDP'),
}

_FREQ_SHORT = {'Daily': 'D', 'Weekly': 'W', 'Biweekly': 'W', 'Monthly': 'M', 'Quarterly': 'Q',
               'Semiannual': 'A', 'Annual': 'A'}


def fred_api_key():
    try:
        from backend.data_sources.fred_client import _get_api_key
        return _get_api_key() or None
    except Exception:  # noqa: BLE001
        return None


class FredProvider:
    key = 'fred'
    source = 'FRED'

    def list_series(self):
        oil = {'DCOILWTICO': ('crude', 'wti', 'oil')}
        for rank, (sid, (name, cat, freq, unit)) in enumerate(FRED_CORE.items()):
            yield _meta(f'fred:{sid}', f'United States: {name}', self.source, 'United States', 'USA',
                        cat, freq, unit, (sid, 'Federal Reserve', 'St. Louis Fed') + oil.get(sid, ()), rank)

    def fetch(self, sid):
        """API when a key is configured; otherwise FRED's public CSV download."""
        if not FRED_ID.fullmatch(sid):
            raise KeyError(sid)
        from backend.data_sources import fred_client
        pts = []
        if fred_api_key():
            pts = _points(fred_client.fetch_series(sid, start_date='1900-01-01'))
        if not pts:
            pts = _fred_csv(sid)
        if not pts and sid not in FRED_CORE:
            raise KeyError(sid)       # not a FRED series (or FRED unreachable)
        return {'points': pts, 'forecast_from': None}

    def series_info(self, sid):
        """Title/units/frequency for a FRED id outside the core list (needs
        FRED_API_KEY; None otherwise). Cached for the life of the process."""
        if sid in _INFO_CACHE:
            return _INFO_CACHE[sid]
        key = fred_api_key()
        info = None
        if key and FRED_ID.fullmatch(sid):
            import requests
            try:
                r = requests.get('https://api.stlouisfed.org/fred/series', timeout=10, params={
                    'series_id': sid, 'api_key': key, 'file_type': 'json'})
                if r.ok and r.json().get('seriess'):
                    x = r.json()['seriess'][0]
                    info = {'name': x.get('title') or sid, 'unit': x.get('units_short') or x.get('units') or '',
                            'frequency': _FREQ_SHORT.get(x.get('frequency'), '')}
            except Exception as e:  # noqa: BLE001
                logger.warning(f'FRED series info failed for {sid}: {e}')
        _INFO_CACHE[sid] = info
        return info

    def search_remote(self, q, limit=25):
        """Search all of FRED (needs FRED_API_KEY). Returns meta dicts."""
        key = fred_api_key()
        if not key or not q:
            return []
        import requests
        try:
            r = requests.get('https://api.stlouisfed.org/fred/series/search', timeout=10, params={
                'search_text': q, 'api_key': key, 'file_type': 'json',
                'limit': limit, 'order_by': 'popularity', 'sort_order': 'desc',
            })
            r.raise_for_status()
            rows = r.json().get('seriess') or []
        except Exception as e:  # noqa: BLE001
            logger.warning(f'FRED search failed: {e}')
            return []
        out = []
        for s in rows:
            out.append(_meta(f'fred:{s["id"]}', s.get('title') or s['id'], self.source, '', '',
                             'FRED (all series)', _FREQ_SHORT.get(s.get('frequency'), 'M'),
                             s.get('units_short') or s.get('units') or '', (s['id'],)))
            out[-1]['remote'] = True
            out[-1]['last_updated'] = s.get('last_updated')
        return out


FRED_ID = re.compile(r'[A-Za-z0-9_.]{1,40}')
_CSV_CACHE = {}
_INFO_CACHE = {}


def _fred_csv(sid):
    import time
    import requests
    hit = _CSV_CACHE.get(sid)
    if hit and time.time() - hit[0] < (6 * 3600 if hit[1] else 3600):
        return hit[1]
    try:
        r = requests.get('https://fred.stlouisfed.org/graph/fredgraph.csv', params={'id': sid}, timeout=20)
        r.raise_for_status()
        rows = list(csv.reader(io.StringIO(r.text)))
        pts = []
        for row in rows[1:]:
            if len(row) >= 2 and row[1] not in ('', '.'):
                try:
                    pts.append((norm_date(row[0]), float(row[1])))
                except ValueError:
                    pass
        pts = [p for p in pts if p[0]]
    except Exception as e:  # noqa: BLE001
        logger.warning(f'FRED CSV fetch failed for {sid}: {e}')
        pts = []
    if pts or sid not in FRED_CORE:
        _CSV_CACHE[sid] = (time.time(), pts)    # misses (bad ids) cached for an hour
    return pts


PROVIDERS = {p.key: p for p in (
    FredProvider(), CpiProvider(), LaborProvider(), MarketProvider(), EmProvider(),
    WeoProvider(), WorldBankProvider(),
)}
