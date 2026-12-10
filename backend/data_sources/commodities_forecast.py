"""
Commodities Forecast data source.

Dynamic, date-aware forecast engine:
  - Detects today's date to determine completed/current quarters
  - Fetches YTD actual prices from yfinance (live data)
  - Computes current quarter-end estimate from partial data
  - Forecasts next 4 quarters using absolute price targets (rolling into next year)
  - Calculates FY weighted averages for current and next calendar year
  - Per-group scenario frameworks (geopolitical, supply/weather, speculative)
  - Thread-safe cache with 24-hour TTL

Groups & Scenarios:
  Oil & Gas — Geopolitical: Base Case 70% | Severe Case 20% | Worst Case 10%
  Agriculture — Supply/Weather: Bear 25% | Base 50% | Bull 25%
  Metals — Speculative/Macro: Bear 25% | Base 50% | Bull 25%
"""

import threading
import time
import logging
import calendar
from datetime import datetime, date, timedelta

logger = logging.getLogger(__name__)

CACHE_TTL = 86400   # 24 hours
RETRY_BACKOFF = 3600  # 1 hour after failure
HISTORY_YEARS = 10   # years of historical quarterly data

# ── Per-Group Scenario Configuration ───────────────────────────────────────
# Each group has its own scenario names, weights, labels, and colors.

GROUP_SCENARIOS = {
    'Oil & Gas': {
        'weights': {
            'Worst Case': 0.10,
            'Severe Case': 0.20,
            'Base Case': 0.70,
        },
        'labels': {
            'Base Case':   'Gradual de-escalation · OPEC+ holds discipline · Brent eases to $76-82, WTI to $71-77 by late-2027 (FY avg ~$80 Brent / $75 WTI)',
            'Severe Case': 'Strait of Hormuz disruption persists · No ceasefire · Brent $98-108, WTI $93-103 sustained into 2027 (FY avg ~$103 Brent / $98 WTI)',
            'Worst Case':  'Iran targets critical ME production · Brent spikes to $135 Q1 then settles $108-112, WTI $130 spike to $103-107 settlement (FY avg ~$120 Brent / $115 WTI)',
        },
        'colors': {
            'Actual':       '#94a3b8',
            'Base Case':    '#3b82f6',
            'Severe Case':  '#f59e0b',
            'Worst Case':   '#ef4444',
        },
        'scenario_order': ['Actual', 'Base Case', 'Severe Case', 'Worst Case'],
    },
    'Agriculture': {
        'weights': {
            'Bear': 0.25,
            'Base': 0.50,
            'Bull': 0.25,
        },
        'labels': {
            'Bear':  'Favourable weather globally · Bumper harvests · Ample supply depresses prices through 2027',
            'Base':  'Normal seasonal patterns · Trend-line yields · Steady demand · Gradual recovery',
            'Bull':  'El Niño drought in key growing regions · Supply shock · Export restrictions tighten',
        },
        'colors': {
            'Actual':       '#94a3b8',
            'Bear':         '#3b82f6',
            'Base':         '#10b981',
            'Bull':         '#ef4444',
        },
        'scenario_order': ['Actual', 'Bear', 'Base', 'Bull'],
    },
    'Metals': {
        'weights': {
            'Bear': 0.25,
            'Base': 0.50,
            'Bull': 0.25,
        },
        'labels': {
            'Bear':  'Risk-off pivot · Dollar strength · Demand slowdown · De-leveraging into 2027',
            'Base':  'Steady macro · Moderate central bank buying · Gradual industrial recovery',
            'Bull':  'Flight to safety · Speculative inflows · Central bank accumulation accelerates',
        },
        'colors': {
            'Actual':       '#94a3b8',
            'Bear':         '#3b82f6',
            'Base':         '#10b981',
            'Bull':         '#ef4444',
        },
        'scenario_order': ['Actual', 'Bear', 'Base', 'Bull'],
    },
}

# (display_name, yfinance_ticker, unit, group)
COMMODITIES = {
    'WTI Crude':        ('CL=F',  '$/bbl',     'Oil & Gas'),
    'Brent Crude':      ('BZ=F',  '$/bbl',     'Oil & Gas'),
    'Natural Gas (HH)': ('NG=F',  '$/MMBtu',   'Oil & Gas'),
    'TTF Gas':          ('TTF=F', '\u20ac/MWh', 'Oil & Gas'),
    'Cocoa':            ('CC=F',  '$/MT',       'Agriculture'),
    'Wheat':            ('ZW=F',  '\u00a2/bu',  'Agriculture'),
    'Soybeans':         ('ZS=F',  '\u00a2/bu',  'Agriculture'),
    'Coffee':           ('KC=F',  '\u00a2/lb',  'Agriculture'),
    'Copper':           ('HG=F',  '\u00a2/lb',  'Metals'),
    'Gold':             ('GC=F',  '$/troy oz',  'Metals'),
    'Silver':           ('SI=F',  '$/troy oz',  'Metals'),
    'Platinum':         ('PL=F',  '$/troy oz',  'Metals'),
    'Aluminum':         ('ALI=F', '$/MT',       'Metals'),
}

# ── Scenario Price Targets ──────────────────────────────────────────────────
# Absolute quarterly price targets per scenario.
# Q1 values: None = use live YTD actual (current quarter only);
#            number = used for next-year Q1 forecasts.
# When Q1 is the current quarter the engine auto-fills from live data.
# Scenario NAMES must match the keys in GROUP_SCENARIOS[group]['weights'].

SCENARIO_TARGETS = {
    # ═══════════════════════════════════════════════════════════════════════════
    # OIL & GAS — Geopolitical scenarios (Dec 2026 vintage)
    # Each ladder aligned to its GROUP_SCENARIOS narrative so the FY avg a
    # user reads on the card matches the price range the narrative promises.
    #   Base  → gradual de-escalation, Brent $76-86 Q1-Q4 (FY ~$80)
    #   Severe → Hormuz persists, Brent $98-108 (FY ~$103)
    #   Worst  → Iran strikes ME production, Brent spikes $135 then $108 (FY ~$120)
    # WTI = Brent - $5-7 spread; HH + TTF parallel the same regime map.
    # ═══════════════════════════════════════════════════════════════════════════
    'WTI Crude': {
        'Base Case':   {'Q1': 81,  'Q2': 77,  'Q3': 73,  'Q4': 71},
        'Severe Case': {'Q1': 93,  'Q2': 100, 'Q3': 103, 'Q4': 97},
        'Worst Case':  {'Q1': 130, 'Q2': 120, 'Q3': 107, 'Q4': 103},
    },
    'Brent Crude': {
        'Base Case':   {'Q1': 86,  'Q2': 82,  'Q3': 78,  'Q4': 76},
        'Severe Case': {'Q1': 98,  'Q2': 105, 'Q3': 108, 'Q4': 102},
        'Worst Case':  {'Q1': 135, 'Q2': 125, 'Q3': 112, 'Q4': 108},
    },
    'Natural Gas (HH)': {
        'Base Case':   {'Q1': 3.60, 'Q2': 3.20, 'Q3': 3.40, 'Q4': 3.70},
        'Severe Case': {'Q1': 4.80, 'Q2': 4.10, 'Q3': 4.50, 'Q4': 4.60},
        'Worst Case':  {'Q1': 6.20, 'Q2': 5.20, 'Q3': 5.80, 'Q4': 6.00},
    },
    'TTF Gas': {
        # Base: gradual winter de-escalation; Severe: Qatar strain persists;
        # Worst: Hormuz closure + Norwegian pipeline outage into cold winter.
        'Base Case':   {'Q1': 78,  'Q2': 72,  'Q3': 68,  'Q4': 70},
        'Severe Case': {'Q1': 95,  'Q2': 105, 'Q3': 110, 'Q4': 95},
        'Worst Case':  {'Q1': 140, 'Q2': 160, 'Q3': 135, 'Q4': 115},
    },
    # ═══════════════════════════════════════════════════════════════════════════
    # AGRICULTURE — Supply / Weather scenarios
    # Bear = bumper harvest, oversupply depresses prices
    # Bull = drought in key regions, supply shock, export restrictions
    # ═══════════════════════════════════════════════════════════════════════════
    # El Niño-adjusted ladder (Dec 2026 vintage). CPC had El Niño at ~81%
    # probability for Q1-Q2 2027; Ivory Coast + Ghana (~60% of world supply)
    # harvest through March, so an ENSO shock in Q1 feeds Q2/Q3 tightness
    # before the next crop. Base holds the recent $5-6K range into 2027
    # rather than mean-reverting to pre-2024 levels; Bull captures a
    # repeat of the 2024 black-pod + Harmattan drought regime.
    'Cocoa': {
        'Bear':  {'Q1': 4100, 'Q2': 3850, 'Q3': 3600, 'Q4': 3400},
        'Base':  {'Q1': 5300, 'Q2': 5450, 'Q3': 5200, 'Q4': 4900},
        'Bull':  {'Q1': 7200, 'Q2': 7800, 'Q3': 8400, 'Q4': 7900},
    },
    'Wheat': {
        'Bear':  {'Q1': 535, 'Q2': 555, 'Q3': 530, 'Q4': 545},
        'Base':  {'Q1': 620, 'Q2': 615, 'Q3': 622, 'Q4': 628},
        'Bull':  {'Q1': 700, 'Q2': 676, 'Q3': 736, 'Q4': 712},
    },
    'Soybeans': {
        'Bear':  {'Q1': 1055, 'Q2': 1090, 'Q3': 1045, 'Q4': 1070},
        'Base':  {'Q1': 1200, 'Q2': 1185, 'Q3': 1195, 'Q4': 1207},
        'Bull':  {'Q1': 1320, 'Q2': 1277, 'Q3': 1370, 'Q4': 1335},
    },
    'Coffee': {
        'Bear':  {'Q1': 265, 'Q2': 277, 'Q3': 259, 'Q4': 271},
        'Base':  {'Q1': 305, 'Q2': 307, 'Q3': 304, 'Q4': 310},
        'Bull':  {'Q1': 400, 'Q2': 346, 'Q3': 376, 'Q4': 391},
    },
    # ═══════════════════════════════════════════════════════════════════════════
    # METALS — Speculative / Macro scenarios
    # Bear = risk-off, dollar strength, demand slowdown
    # Bull = flight to safety, speculative inflows, CB accumulation
    # Gold Base: $5600 year-end, Bull: $6200 year-end
    # ═══════════════════════════════════════════════════════════════════════════
    'Copper': {
        'Bear':  {'Q1': 4.85, 'Q2': 5.03, 'Q3': 4.81, 'Q4': 4.92},
        'Base':  {'Q1': 5.75, 'Q2': 5.63, 'Q3': 5.74, 'Q4': 5.80},
        'Bull':  {'Q1': 6.80, 'Q2': 6.02, 'Q3': 6.45, 'Q4': 6.67},
    },
    'Gold': {
        'Bear':  {'Q1': 4400, 'Q2': 4550, 'Q3': 4380, 'Q4': 4500},
        'Base':  {'Q1': 5700, 'Q2': 5100, 'Q3': 5350, 'Q4': 5600},
        'Bull':  {'Q1': 6400, 'Q2': 5450, 'Q3': 5800, 'Q4': 6200},
    },
    # ── PLACEHOLDER TARGETS ────────────────────────────────────────────────
    # Silver / Platinum / Aluminum were added in Phase 1. The quarterly
    # numbers below are hand-picked anchors to make the UI render sensibly
    # until the SARIMAX + GARCH model (Phase 4) replaces them with real
    # posterior p2.5 / p50 / p97.5 draws. Do NOT cite these externally.
    # Spot reference (Apr 2026): Silver ~$52/oz, Platinum ~$1300/oz,
    # Aluminum ~$2600/MT.
    'Silver': {
        'Bear':  {'Q1': 42, 'Q2': 44, 'Q3': 41, 'Q4': 43},
        'Base':  {'Q1': 52, 'Q2': 54, 'Q3': 56, 'Q4': 58},
        'Bull':  {'Q1': 65, 'Q2': 68, 'Q3': 72, 'Q4': 75},
    },
    'Platinum': {
        'Bear':  {'Q1': 1080, 'Q2': 1120, 'Q3': 1060, 'Q4': 1100},
        'Base':  {'Q1': 1300, 'Q2': 1330, 'Q3': 1360, 'Q4': 1400},
        'Bull':  {'Q1': 1580, 'Q2': 1640, 'Q3': 1690, 'Q4': 1750},
    },
    'Aluminum': {
        'Bear':  {'Q1': 2250, 'Q2': 2320, 'Q3': 2210, 'Q4': 2280},
        'Base':  {'Q1': 2600, 'Q2': 2650, 'Q3': 2680, 'Q4': 2720},
        'Bull':  {'Q1': 3100, 'Q2': 3220, 'Q3': 3300, 'Q4': 3400},
    },
}

# Group colors for commodity lines in group overview
GROUP_COMMODITY_COLORS = {
    'Oil & Gas': {
        'WTI Crude':        '#3b82f6',
        'Brent Crude':      '#10b981',
        'Natural Gas (HH)': '#f59e0b',
        'TTF Gas':          '#ef4444',
    },
    'Agriculture': {
        'Cocoa':    '#f59e0b',
        'Wheat':    '#10b981',
        'Soybeans': '#3b82f6',
        'Coffee':   '#ef4444',
    },
    'Metals': {
        'Copper':   '#f97316',
        'Gold':     '#eab308',
        'Silver':   '#94a3b8',
        'Platinum': '#a78bfa',
        'Aluminum': '#06b6d4',
    },
}


# ── Time Context ────────────────────────────────────────────────────────────

def _get_time_context():
    """Determine current quarter, completed quarters, and rolling forecast quarters."""
    today = date.today()
    year = today.year
    current_month = today.month
    current_quarter = (current_month - 1) // 3 + 1  # 1-4

    # Build quarter date ranges for current year
    quarters = {}
    for q in range(1, 5):
        q_start = date(year, (q - 1) * 3 + 1, 1)
        if q < 4:
            q_end_month = q * 3
            q_end_day = calendar.monthrange(year, q_end_month)[1]
            q_end = date(year, q_end_month, q_end_day)
        else:
            q_end = date(year, 12, 31)
        quarters[f'Q{q}'] = (q_start, q_end)

    # Completed quarters: Q1..Q(current-1)
    completed = [f'Q{q}' for q in range(1, current_quarter)]

    # Current quarter label
    current_q_label = f'Q{current_quarter}'

    # Rolling forecast: next 4 quarters after current (wraps into next year).
    # Labels are always year-explicit ("Q2 2027") so the UI never leaves a
    # viewer guessing whether a quarter is this year or next.
    forecast_quarters = []  # list of (year, quarter_num, display_label)
    for i in range(1, 5):
        fq = current_quarter + i
        fy = year
        if fq > 4:
            fq -= 4
            fy += 1
        label = f'Q{fq} {fy}'
        forecast_quarters.append((fy, fq, label))

    # Determine which years are covered → build FY labels
    forecast_years = sorted({fy for fy, _, _ in forecast_quarters})
    all_years = sorted({year} | set(forecast_years))
    next_year = year + 1

    # Build labels array for the API response
    labels = []
    label_types = []

    # Completed quarters in current year (before current)
    for q_label in completed:
        labels.append(q_label)
        label_types.append('actual')

    # Current quarter (with asterisk to indicate estimate)
    labels.append(current_q_label + '*')
    label_types.append('current_q')

    # Next 4 forecast quarters
    for (fy, fq, display_label) in forecast_quarters:
        labels.append(display_label)
        label_types.append('forecast')

    # Year-end labels (one per year covered)
    year_end_labels = [f'FY {y}' for y in all_years]

    return {
        'year': year,
        'next_year': next_year,
        'today': today,
        'quarters': quarters,
        'completed_quarters': completed,
        'current_quarter': current_q_label,
        'current_quarter_num': current_quarter,
        'forecast_quarters': forecast_quarters,
        'labels': labels,
        'label_types': label_types,
        'year_end_labels': year_end_labels,
    }


# ── Cache ────────────────────────────────────────────────────────────────────

class ForecastCache:
    """Thread-safe cache for commodity forecast data."""

    def __init__(self):
        self._lock = threading.RLock()
        self._data = None
        self._last_fetch = 0
        self._last_fail = 0

    def get(self):
        with self._lock:
            if self._data and (time.time() - self._last_fetch) < CACHE_TTL:
                return self._data
            if self._last_fail and (time.time() - self._last_fail) < RETRY_BACKOFF:
                return self._data or _empty_result()
        data = _fetch_forecasts()
        if data:
            with self._lock:
                self._data = data
                self._last_fetch = time.time()
                self._last_fail = 0
            return data
        with self._lock:
            self._last_fail = time.time()
            return self._data or _empty_result()

    def clear(self):
        with self._lock:
            self._data = None
            self._last_fetch = 0
            self._last_fail = 0


_cache = ForecastCache()


def _empty_result():
    ctx = _get_time_context()
    return {
        'forecast_year': ctx['year'],
        'time_context': {
            'today': ctx['today'].isoformat(),
            'current_quarter': ctx['current_quarter'],
            'labels': ctx['labels'],
            'label_types': ctx['label_types'],
            'year_end_label': f"FY {ctx['year']}",
        },
        'groups': {},
        'meta': {
            'source': 'ParraMacro Commodities Forecast',
            'error': 'No data available',
        }
    }


# ── Core Fetch Logic ─────────────────────────────────────────────────────────

# When the batch yf.download misses a commodity (yfinance is flaky on some
# agri / metals futures and periodically drops entire columns), fall back
# to these alternate tickers via a per-ticker Ticker().history() call.
FALLBACK_TICKERS = {
    'KC=F':  ['KC=F', 'JO'],          # Coffee: ICE Coffee C → iPath Bloomberg Coffee ETN
    'ALI=F': ['ALI=F', 'JJU'],        # Aluminum: CME LH Alum → iPath Aluminum ETN
    'ZW=F':  ['ZW=F', 'WEAT'],        # Wheat: CBOT → Teucrium Wheat Fund
    'ZS=F':  ['ZS=F', 'SOYB'],        # Soybeans: CBOT → Teucrium Soybean Fund
    'CC=F':  ['CC=F', 'NIB'],         # Cocoa: ICE → iPath Cocoa ETN
    'TTF=F': ['TTF=F'],               # TTF Gas: no good ETN equivalent
}


def _extract_series(data, ticker, num_tickers):
    """Extract a single ticker's Close series from yfinance multi-download."""
    try:
        if num_tickers == 1:
            series = data['Close'].dropna()
        else:
            series = data['Close'][ticker].dropna()
        return series if len(series) > 0 else None
    except Exception:
        return None


def _fetch_fallback_series(primary_ticker, start, end):
    """Single-ticker retry when the batch call returned no data for a commodity.

    Tries each fallback ticker in order (primary first) via
    ``yf.Ticker(t).history(...)``, which has a different code path than
    ``yf.download`` and sometimes succeeds when the batch didn't.
    """
    import yfinance as yf

    candidates = FALLBACK_TICKERS.get(primary_ticker, [primary_ticker])
    for cand in candidates:
        try:
            df = yf.Ticker(cand).history(
                start=start.isoformat(),
                end=end.isoformat(),
                auto_adjust=True,
            )
            if df is None or df.empty or 'Close' not in df.columns:
                continue
            series = df['Close'].dropna()
            if len(series) > 0:
                if cand != primary_ticker:
                    logger.warning(
                        f"Coffee-style fallback hit for {primary_ticker}: "
                        f"using {cand} instead ({len(series)} points)"
                    )
                return series
        except Exception as e:
            logger.debug(f"fallback {cand} for {primary_ticker} crashed: {e}")
    return None


def _fetch_all_data(time_ctx):
    """
    Fetch historical + YTD data in a single yfinance call.

    Returns:
        (historical, actuals) tuple where:
        - historical: {commodity_name: [{year, quarter, label, avg_price}, ...]}
        - actuals: {commodity_name: {completed, latest_close, current_q_avg}}
    """
    import yfinance as yf

    year = time_ctx['year']
    quarters = time_ctx['quarters']
    today = time_ctx['today']

    # Fetch from 10 years ago through today
    hist_start = date(year - HISTORY_YEARS, 1, 1)
    tickers = list(set(t for t, _, _ in COMMODITIES.values()))

    logger.info(
        f"Fetching data ({hist_start} to {today}) for "
        f"{len(tickers)} tickers from yfinance"
    )

    try:
        data = yf.download(
            tickers,
            start=hist_start.isoformat(),
            end=(today + timedelta(days=1)).isoformat(),
            auto_adjust=True,
            progress=False,
        )
    except Exception as e:
        logger.error(f"yfinance download failed: {e}")
        return {}, {}

    historical = {}
    actuals = {}

    # Pre-compute shared timing info — applies to every commodity even when
    # yfinance stalls on its ticker, so the builder can still populate the
    # current-quarter column.
    cq = time_ctx['current_quarter']
    cq_start, cq_end = quarters[cq]
    shared_qtd_elapsed  = max(0, (today - cq_start).days)
    shared_qtd_in_q     = max(1, (cq_end - cq_start).days + 1)

    for name, (ticker, unit, group) in COMMODITIES.items():
        series = _extract_series(data, ticker, len(tickers))

        # Before giving up, try a per-ticker Ticker().history() call with
        # alternate ETN tickers. yfinance's batch download periodically
        # drops individual commodity columns (Coffee especially); the
        # single-ticker code path has different retry/caching behaviour
        # and often succeeds when the batch didn't.
        if series is None:
            series = _fetch_fallback_series(
                ticker, hist_start, today + timedelta(days=1)
            )

        # Resilient path: if yfinance returned nothing for this ticker
        # (common for newer / thinly traded contracts like ALI=F),
        # keep the commodity in the response with an empty actuals dict
        # so the frontend subview can still render scenario targets +
        # the placeholder targets table. The scenario rows will fall
        # back to hardcoded values.
        if series is None:
            logger.warning(f"No data for {name} ({ticker}) — keeping with empty actuals")
            historical[name] = []
            actuals[name] = {
                'completed': {},
                'latest_close': None,
                'current_q_avg': None,
                'qtd_days_elapsed': shared_qtd_elapsed,
                'qtd_days_in_quarter': shared_qtd_in_q,
            }
            continue

        # ── Historical quarterly averages (past 10 years) ──
        hist_records = []
        for y in range(year - HISTORY_YEARS, year):
            for q in range(1, 5):
                q_start = date(y, (q - 1) * 3 + 1, 1)
                q_end_month = q * 3
                q_end_day = calendar.monthrange(y, q_end_month)[1]
                q_end = date(y, q_end_month, q_end_day)

                q_data = series[q_start.isoformat():q_end.isoformat()]
                if len(q_data) > 0:
                    hist_records.append({
                        'year': y,
                        'quarter': q,
                        'label': f"{y} Q{q}",
                        'avg_price': round(float(q_data.mean()), 2),
                    })

        historical[name] = hist_records

        # ── Current year actuals ──
        ytd_series = series[date(year, 1, 1).isoformat():]
        if len(ytd_series) == 0:
            logger.warning(f"No YTD data for {name} ({ticker}) — keeping with empty actuals")
            actuals[name] = {
                'completed': {},
                'latest_close': None,
                'current_q_avg': None,
                'qtd_days_elapsed': shared_qtd_elapsed,
                'qtd_days_in_quarter': shared_qtd_in_q,
            }
            continue

        result = {
            'completed': {},
            'latest_close': round(float(ytd_series.iloc[-1]), 2),
        }

        # Completed quarter averages
        for q_label in time_ctx['completed_quarters']:
            q_start, q_end = quarters[q_label]
            q_data = ytd_series[q_start.isoformat():q_end.isoformat()]
            if len(q_data) > 0:
                result['completed'][q_label] = round(float(q_data.mean()), 2)

        # Current quarter partial average (raw mean of QTD closes)
        cq_data = ytd_series[cq_start.isoformat():]
        if len(cq_data) > 0:
            result['current_q_avg'] = round(float(cq_data.mean()), 2)

        # Days-elapsed / days-in-quarter — shared across commodities but stored
        # per-commodity so the builder has everything it needs in one dict.
        result['qtd_days_elapsed'] = shared_qtd_elapsed
        result['qtd_days_in_quarter'] = shared_qtd_in_q

        actuals[name] = result
        logger.info(
            f"  {name}: latest={result['latest_close']} {unit}, "
            f"current_q_avg={result.get('current_q_avg', 'N/A')}, "
            f"hist_quarters={len(hist_records)}"
        )

    return historical, actuals


# Mapping from group scenario name → percentile field returned by the
# SARIMAX + GARCH model in commodity_models.get_model_forecast.
# Oil & Gas: 3-tier disruption gradient (higher price = worse for consumers).
# Agriculture / Metals: symmetric Bear/Base/Bull around the median.
_SCENARIO_TO_PERCENTILE = {
    'Oil & Gas':   {'Base Case': 'median', 'Severe Case': 'p90', 'Worst Case': 'p97_5'},
    'Agriculture': {'Bear': 'p2_5', 'Base': 'median', 'Bull': 'p97_5'},
    'Metals':      {'Bear': 'p2_5', 'Base': 'median', 'Bull': 'p97_5'},
}


# Commodities where the SARIMAX+GARCH output is known to under-weight an
# ongoing structural shift (e.g. an active ENSO regime) that our hardcoded
# SCENARIO_TARGETS block already encodes by hand. For these we skip the
# model and let the operator-maintained ladder take over directly.
FORCE_HARDCODED = {
    # Dec 2026: El Niño ~81% CPC probability through Q1-Q2 2027. The model
    # was reverting Cocoa toward pre-2024 means, missing the ENSO drought
    # premium Ivory Coast + Ghana will feed into the 2026/27 harvest.
    'Cocoa',
    # Oil & Gas scenarios encode discrete geopolitical regimes (Hormuz
    # closure, Iran strikes, Qatar disruption). The SARIMAX+GARCH bootstrap
    # produces statistical quantiles (p50/p90/p97.5) that only diverge when
    # realized vol is high — leaving Severe collapsed toward Base during
    # calm periods and breaking the narrative<->number alignment. Pin to
    # the analyst-authored ladder so Severe always expresses the
    # Hormuz-persists regime, Worst always expresses the Iran-strike tail.
    'WTI Crude',
    'Brent Crude',
    'Natural Gas (HH)',
    'TTF Gas',
}


def _model_targets_for_commodity(name, group_name, forecast_quarters,
                                  qtd_mean=None, days_elapsed=0, days_in_quarter=90):
    """
    Build a dict shaped like SCENARIO_TARGETS[name] populated from the
    SARIMAX + GARCH model. Also returns the model's blended nowcast for
    the current quarter. Returns (None, None) on any failure so the caller
    can fall back to the hardcoded targets.

    Returns:
        (targets_dict, nowcast_value, forward_curve_dict) — any element may
        be None independently. forward_curve_dict is keyed by calendar
        quarter (``'Q3'`` etc.) so the API can plot it alongside the
        scenario rows without further translation.
    """
    # Short-circuit: analyst-pinned commodities skip the model entirely.
    if name in FORCE_HARDCODED:
        return None, None, None, None

    try:
        from backend.data_sources import commodity_models
    except Exception as e:
        logger.debug(f'commodity_models import failed ({e}); using hardcoded targets')
        return None, None, None

    scenario_map = _SCENARIO_TO_PERCENTILE.get(group_name)
    if not scenario_map:
        return None, None, None

    try:
        result = commodity_models.get_model_forecast(
            name,
            qtd_mean=qtd_mean,
            days_elapsed=days_elapsed,
            days_in_quarter=days_in_quarter,
        )
    except Exception as e:
        logger.warning(f'{name}: model forecast crashed: {e}')
        return None, None, None, None
    if not result or not result.get('forecast'):
        return None, None, None, None

    fc = result['forecast']  # {'Q+1': {median, p2_5, p10, p90, p97_5, label}, ...}
    nowcast_val = result.get('nowcast')

    # Re-key anchor quarters from Q+i → calendar Q{fq_num} so the frontend
    # can align them with the scenario rows directly.
    def _rekey(raw: dict) -> dict[str, float]:
        out: dict[str, float] = {}
        for i, (_fy, fq_num, _label) in enumerate(forecast_quarters):
            cv = raw.get(f'Q+{i + 1}')
            if cv and 'mean_price' in cv:
                out[f'Q{fq_num}'] = round(float(cv['mean_price']), 2)
        return out

    forward_curve  = _rekey(result.get('forward_curve') or {})
    long_run_trend = _rekey(result.get('long_run_trend') or {})

    # Map forecast index to calendar-quarter key used by SCENARIO_TARGETS
    # (lookup in _build_scenario_forecasts is by `Q{fq_num}` where fq_num ∈ 1..4).
    targets = {scenario: {} for scenario in scenario_map}
    for i, (_fy, fq_num, _label) in enumerate(forecast_quarters):
        bucket = fc.get(f'Q+{i + 1}')
        if not bucket:
            continue
        q_key = f'Q{fq_num}'
        for scenario, percentile in scenario_map.items():
            val = bucket.get(percentile)
            if val is not None:
                targets[scenario][q_key] = round(float(val), 2)

    # If the model produced no usable numbers, signal fallback
    if not any(q for q in targets.values()):
        return None, nowcast_val, forward_curve or None, long_run_trend or None
    return (targets, nowcast_val,
            (forward_curve or None), (long_run_trend or None))


def _build_scenario_forecasts(name, actual_data, time_ctx, group_name):
    """
    Build scenario-based forecasts for a single commodity.

    Tries the SARIMAX + GARCH model (commodity_models.get_model_forecast)
    first; falls back to the hardcoded SCENARIO_TARGETS if the model fails,
    is stale, or does not cover this commodity. For actual / current_q
    columns always uses live data.

    Returns a dict of scenario -> {label: price} for all time labels + FY,
    plus a `_source` marker ('model' or 'hardcoded') used by the meta block.
    """
    targets_cfg, nowcast_val, forward_curve, long_run_trend = _model_targets_for_commodity(
        name, group_name, time_ctx['forecast_quarters'],
        qtd_mean=actual_data.get('current_q_avg'),
        days_elapsed=actual_data.get('qtd_days_elapsed', 0),
        days_in_quarter=actual_data.get('qtd_days_in_quarter', 90),
    )
    source = 'model'
    if not targets_cfg:
        targets_cfg = SCENARIO_TARGETS.get(name)
        source = 'hardcoded'
    if not targets_cfg:
        return None

    group_cfg = GROUP_SCENARIOS.get(group_name, {})
    weights = group_cfg.get('weights', {})

    labels = time_ctx['labels']
    label_types = time_ctx['label_types']
    forecast_quarters = time_ctx['forecast_quarters']
    completed = actual_data.get('completed', {})
    current_q_avg = actual_data.get('current_q_avg')
    year = time_ctx['year']
    next_year = time_ctx.get('next_year', year + 1)

    scenarios = {}

    # ── Actual row: only has values for actual/current_q columns ──
    actual_row = {}
    for label, ltype in zip(labels, label_types):
        if ltype == 'actual':
            actual_row[label] = completed.get(label)
        elif ltype == 'current_q':
            actual_row[label] = current_q_avg
        else:
            actual_row[label] = None
    actual_row['FY'] = None
    actual_row['FY2'] = None
    scenarios['Actual'] = actual_row

    # ── Scenario rows (using group-specific scenario names) ──
    for scenario in targets_cfg.keys():
        row = {}
        fy_parts = []    # current year
        fy2_parts = []   # next year

        for i, (label, ltype) in enumerate(zip(labels, label_types)):
            if ltype == 'actual':
                val = completed.get(label)
                row[label] = val
                if val is not None:
                    fy_parts.append(val)

            elif ltype == 'current_q':
                # Blended nowcast (QTD mean × elapsed_weight + model Q+0 ×
                # remaining_weight) for scenario rows. Falls back to raw
                # QTD mean if the model path didn't yield a nowcast.
                cq_val = nowcast_val if nowcast_val is not None else current_q_avg
                row[label] = round(float(cq_val), 2) if cq_val is not None else None
                if cq_val is not None:
                    fy_parts.append(cq_val)

            elif ltype == 'forecast':
                fc_idx = sum(1 for lt in label_types[:i] if lt == 'forecast')
                if fc_idx < len(forecast_quarters):
                    fy_q, fq_num, _ = forecast_quarters[fc_idx]
                    # Direct absolute price target lookup
                    target = targets_cfg.get(scenario, {}).get(f'Q{fq_num}')
                    if target is not None:
                        val = round(float(target), 2)
                    else:
                        val = current_q_avg  # fallback for None targets
                    row[label] = val
                    # Bucket into current year or next year FY
                    if val is not None:
                        if fy_q == year:
                            fy_parts.append(val)
                        elif fy_q == next_year:
                            fy2_parts.append(val)
                else:
                    row[label] = None

        row['FY'] = round(sum(fy_parts) / len(fy_parts), 2) if fy_parts else None
        row['FY2'] = round(sum(fy2_parts) / len(fy2_parts), 2) if fy2_parts else None

        scenarios[scenario] = row

    return scenarios, source, forward_curve, long_run_trend


# Historical Brent-WTI spread has averaged ~$2-5/bbl since 2015 (ranges
# $-3 to $10 during 2020-24). We enforce a $2 floor as a conservative
# "Brent is at least as expensive as WTI" constraint; the forward curve
# supplies the actual market premium when it's larger than that.
BRENT_WTI_MIN_PREMIUM = 2.0


def _enforce_brent_wti_spread(groups: dict) -> None:
    """Ensure Brent >= WTI + BRENT_WTI_MIN_PREMIUM on every scenario/horizon.

    Independent SARIMAX fits on WTI and Brent can produce an unphysical
    Brent-below-WTI sign when the SARIMAX noise is larger than the
    curve-side correction. This post-pass lifts any offending Brent value
    to the floor. Operates in-place on the groups dict.
    """
    oil_group = groups.get('Oil & Gas')
    if not oil_group:
        return
    commodities = oil_group.get('commodities') or {}
    wti = commodities.get('WTI Crude') or {}
    brent = commodities.get('Brent Crude') or {}
    wti_scenarios = wti.get('scenarios') or {}
    brent_scenarios = brent.get('scenarios') or {}
    if not wti_scenarios or not brent_scenarios:
        return

    corrections = 0
    for scenario, brent_row in brent_scenarios.items():
        if scenario == 'Actual':
            continue
        wti_row = wti_scenarios.get(scenario) or {}
        for label, brent_v in list(brent_row.items()):
            wti_v = wti_row.get(label)
            if not isinstance(brent_v, (int, float)) or not isinstance(wti_v, (int, float)):
                continue
            floor = wti_v + BRENT_WTI_MIN_PREMIUM
            if brent_v < floor:
                brent_row[label] = round(float(floor), 2)
                corrections += 1
    if corrections:
        logger.info(
            f'Brent-WTI spread floor applied to {corrections} cell(s) '
            f'(floor = WTI + ${BRENT_WTI_MIN_PREMIUM}/bbl)'
        )


def _fetch_forecasts():
    """Build complete dynamic forecast dataset."""
    try:
        time_ctx = _get_time_context()
        historical, actuals = _fetch_all_data(time_ctx)

        if not actuals:
            logger.error("No actuals available")
            return None

        # Pull market consensus once (24h-cached inside the tracker).
        try:
            from backend.data_sources import consensus_tracker
            consensus_data = consensus_tracker.get_consensus_data()
        except Exception as e:
            logger.warning(f'consensus fetch failed: {e}')
            consensus_data = {}

        # Organize by group
        groups = {}
        source_counts = {'model': 0, 'hardcoded': 0}
        for name, (ticker, unit, group) in COMMODITIES.items():
            if name not in actuals:
                continue

            built = _build_scenario_forecasts(
                name, actuals[name], time_ctx, group
            )
            if not built:
                continue
            scenarios, forecast_source, forward_curve, long_run_trend = built
            source_counts[forecast_source] = source_counts.get(forecast_source, 0) + 1

            if group not in groups:
                group_cfg = GROUP_SCENARIOS.get(group, {})
                groups[group] = {
                    'commodities': {},
                    'scenario_weights': group_cfg.get('weights', {}),
                    'scenario_labels': group_cfg.get('labels', {}),
                    'scenario_colors': group_cfg.get('colors', {}),
                    'scenario_order': group_cfg.get('scenario_order', []),
                }

            groups[group]['commodities'][name] = {
                'ticker': ticker,
                'unit': unit,
                'latest_close': actuals[name]['latest_close'],
                'scenarios': scenarios,
                'historical': historical.get(name, []),
                'forecast_source': forecast_source,
                'forward_curve': forward_curve,
                'long_run_trend': long_run_trend,
                'consensus': consensus_data.get(name, []),
            }

        if not groups:
            return None

        # Enforce Brent >= WTI + minimum premium across every scenario and
        # horizon. Independent per-commodity SARIMAX fits can produce the
        # unphysical "Brent < WTI" sign (Brent is lighter and sweeter than
        # WTI's benchmark, and trades at a premium historically). The
        # forward curve carries the actual market spread, but when model
        # noise on the WTI side dominates near-term, Brent can end up
        # below. We lift Brent to WTI + BRENT_WTI_MIN_PREMIUM whenever
        # that happens, keeping the scenario rank intact.
        _enforce_brent_wti_spread(groups)

        # Add group commodity colors
        for group_name, group_data in groups.items():
            group_data['colors'] = GROUP_COMMODITY_COLORS.get(group_name, {})

        now = datetime.utcnow()
        commodities_count = sum(
            len(g['commodities']) for g in groups.values()
        )

        logger.info(
            f"Built dynamic forecasts for {commodities_count} commodities "
            f"across {len(groups)} groups (as of {time_ctx['today']})"
        )

        return {
            'forecast_year': time_ctx['year'],
            'time_context': {
                'today': time_ctx['today'].isoformat(),
                'current_quarter': time_ctx['current_quarter'],
                'labels': time_ctx['labels'],
                'label_types': time_ctx['label_types'],
                'year_end_label': f"FY {time_ctx['year']}",
                'year_end_labels': time_ctx.get('year_end_labels', [f"FY {time_ctx['year']}"]),
            },
            'groups': groups,
            'meta': {
                'source': 'ParraMacro Commodities Forecast',
                'data_source': f'yfinance ({HISTORY_YEARS}yr history + YTD {time_ctx["year"]})',
                'method': (
                    'Hybrid SARIMAX(1,0,1) + GARCH(1,1) with 95% CI bootstrap · '
                    '4-quarter rolling forecast · hardcoded scenario targets as fallback'
                ),
                'baseline': 'Live YTD close prices via yfinance',
                'commodities_count': commodities_count,
                'forecast_sources': source_counts,
                'consensus_sources': sorted({
                    entry['source']
                    for entries in consensus_data.values()
                    for entry in entries
                }),
                'last_updated': now.isoformat(),
            }
        }

    except Exception as e:
        logger.error(f"Forecast fetch failed: {e}")
        return None


# ── Public API ───────────────────────────────────────────────────────────────

def get_forecast_data():
    """Public API: returns cached commodity forecast data."""
    return _cache.get()
