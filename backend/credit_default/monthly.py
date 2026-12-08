"""
Monthly feature helpers for the credit-default model.

Composition over new code — each helper here wraps an existing
data-source module so a future quarterly refit can use monthly-
granularity inputs for the features where that cadence is
available.

Public API — each function returns a dict keyed by (iso3, 'YYYY-MM'):

    get_monthly_cpi_yoy()                 -> {('BRA','2026-09'): 4.2, ...}
    get_monthly_policy_rate()             -> {('BRA','2026-09'): 10.75, ...}
    get_monthly_reserves_to_imports(iso3) -> {('BRA','2026-09'): months, ...}

CPI YoY and policy rate reuse ``backend.data_sources.em_policy_rates``
which already exposes these series monthly for the 13 EM central banks
`/em-rates` tracks. Reserves-to-imports fetches from IMF IFS via
``imf_ifs.get_ifs_data`` and computes trailing-12m import cover per
sovereign. All three functions are cheap after first warm — the
underlying fetchers are `@cached`.

Used by:
- `data.py::get_panel_quarterly` (planned next PR) to overlay
  monthly-resolution values at end-of-quarter snapshots.
- Any ad-hoc diagnostic / /api/credit-default/monthly/<iso3> route.
"""

from __future__ import annotations

import logging
from typing import Dict, Optional

logger = logging.getLogger(__name__)


# ── CPI YoY ────────────────────────────────────────────────────────────

def get_monthly_cpi_yoy(iso3: Optional[str] = None) -> Dict[tuple, float]:
    """Return monthly CPI YoY (%) keyed by (iso3, 'YYYY-MM').

    If ``iso3`` is given, returns just that country. Else iterates
    every ISO3 in `em_config.ALL_ISO3` (13 EM central banks today;
    expand later if we add coverage).

    Reuses ``em_policy_rates.get_cpi_history`` which is already
    @cached(6h, disk).
    """
    from backend.data_sources import em_policy_rates
    from backend.rates import em_config

    isos = [iso3.upper()] if iso3 else list(em_config.ALL_ISO3)
    out: Dict[tuple, float] = {}
    for iso in isos:
        try:
            series = em_policy_rates.get_cpi_history(iso) or []
        except Exception as e:  # noqa: BLE001
            logger.debug(f'cpi history fetch failed for {iso}: {e}')
            continue
        for rec in series:
            date = rec.get('date', '')
            val = rec.get('value')
            if val is None or len(date) < 7:
                continue
            out[(iso, date[:7])] = float(val)
    return out


# ── Policy rate ────────────────────────────────────────────────────────

def get_monthly_policy_rate(iso3: Optional[str] = None) -> Dict[tuple, float]:
    """Return monthly central-bank policy rate (%) keyed by (iso3, 'YYYY-MM')."""
    from backend.data_sources import em_policy_rates
    from backend.rates import em_config

    isos = [iso3.upper()] if iso3 else list(em_config.ALL_ISO3)
    out: Dict[tuple, float] = {}
    for iso in isos:
        try:
            series = em_policy_rates.get_policy_rate_history(iso) or []
        except Exception as e:  # noqa: BLE001
            logger.debug(f'policy rate fetch failed for {iso}: {e}')
            continue
        for rec in series:
            date = rec.get('date', '')
            val = rec.get('value')
            if val is None or len(date) < 7:
                continue
            out[(iso, date[:7])] = float(val)
    return out


# ── Reserves-to-imports (months of cover) ────────────────────────────

# IMF IFS indicators (DBnomics naming):
#   RAFA_USD    — Total reserves ex gold, USD, monthly
#   TMG_CIF_USD — Goods imports CIF, USD, monthly
_IFS_RESERVES = 'RAFA_USD'
_IFS_IMPORTS = 'TMG_CIF_USD'


def get_monthly_reserves_to_imports(iso3: Optional[str] = None,
                                    trailing_months: int = 12
                                    ) -> Dict[tuple, float]:
    """Return monthly reserves-to-imports coverage (months) keyed by
    (iso3, 'YYYY-MM').

    Formula: ``reserves_at_t / (mean of trailing N months of imports)``.
    Default trailing window = 12 months (the Greenspan-Guidotti style
    "months of import cover" the IMF reports).

    Pulls IMF IFS monthly: RAFA_USD (reserves) + TMG_CIF_USD (goods
    imports). Both go through ``imf_ifs.get_ifs_data(..., freq='M')``
    which is itself cached. Returns partial if either series is
    missing for a country.
    """
    from backend.data_sources import imf_ifs

    try:
        res = imf_ifs.get_ifs_data(_IFS_RESERVES, freq='M') or {}
        imp = imf_ifs.get_ifs_data(_IFS_IMPORTS, freq='M') or {}
    except Exception as e:  # noqa: BLE001
        logger.warning(f'imf_ifs fetch failed: {e}')
        return {}

    res_countries = (res.get('countries') or {})
    imp_countries = (imp.get('countries') or {})

    isos = [iso3.upper()] if iso3 else sorted(set(res_countries) & set(imp_countries))

    out: Dict[tuple, float] = {}
    for iso in isos:
        r_series = res_countries.get(iso) or {}
        i_series = imp_countries.get(iso) or {}
        if not r_series or not i_series:
            continue
        periods = sorted(set(r_series) & set(i_series))
        if len(periods) < trailing_months + 1:
            continue
        for i, p in enumerate(periods):
            if i < trailing_months - 1:
                continue
            window = periods[i - trailing_months + 1: i + 1]
            imports_window = [i_series[q] for q in window if i_series.get(q) is not None]
            if len(imports_window) < trailing_months // 2:
                continue
            mean_imports = sum(imports_window) / len(imports_window)
            reserves = r_series.get(p)
            if reserves is None or mean_imports <= 0:
                continue
            out[(iso, p)] = float(reserves) / float(mean_imports)
    return out


# ── CLI smoke-test ────────────────────────────────────────────────────

if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    cpi = get_monthly_cpi_yoy()
    print(f'CPI YoY: {len(cpi)} (iso3, month) rows')
    rates = get_monthly_policy_rate()
    print(f'Policy rate: {len(rates)} rows')
    reserves = get_monthly_reserves_to_imports()
    print(f'Reserves-to-imports: {len(reserves)} rows')
    for key_set, label in [
        (cpi, 'CPI'), (rates, 'policy rate'), (reserves, 'reserves-to-imports'),
    ]:
        if key_set:
            sample = next(iter(key_set))
            print(f'  {label} sample: {sample} → {key_set[sample]:.3f}')
