from io import BytesIO
from datetime import datetime
from flask import Blueprint, jsonify, send_file, request, current_app
from backend.cache.store import store
from backend.data_sources.market_data import get_market_data, get_market_history
from backend.data_sources.imf_cofer import (
    get_cofer_data,
    refresh_cache as refresh_cofer_cache,
    diagnose_fetch as diagnose_cofer_fetch,
)
from backend.data_sources.reserves_nowcast import get_nowcast_data
from backend.data_sources.bls_cpi import (
    get_bls_cpi_data, get_bls_components, clear_bls_caches,
    get_bls_cpi_detail,
)
from backend.data_sources import bls_release_calendar
from backend.data_sources.ons_cpi import get_ons_cpi_data, get_ons_components
from backend.data_sources.eurostat_hicp import get_eurostat_cpi_data, get_eurostat_components
from backend.data_sources.substack_feed import get_substack_posts
from backend.data_sources.commodities_forecast import get_forecast_data
from backend.data_sources.gdp_nowcast import get_gdp_nowcast
from backend.data_sources.bls_employment import (
    get_bls_employment_data, clear_bls_employment_cache,
)
from backend.data_sources.labor_nowcast import (
    get_labor_nowcast, clear_cache as clear_labor_nowcast_cache,
)
from backend.data_sources.imf_weo import get_weo_data
from backend.data_sources.world_bank import get_wb_data
from backend.data_sources.trade_quarterly import get_us_trade_quarterly
from backend.data_sources.currency_debt import get_currency_debt
from backend.data_sources.sovereign_debt import get_sovereign_debt_data
from backend.data_sources.fertilizer_em_inflation import get_fertilizer_em_data
from backend.data_sources.yale_tariff import get_yale_tariff_data
from backend.data_sources.insurance_inflation import (
    get_insurance_inflation_data,
    diagnose_fetch as diagnose_insurance_fetch,
)
from backend.data_sources.em_vulnerability import get_em_vulnerability_data
from backend.data_sources.em_reserves import get_em_reserves_data, refresh_cache as refresh_em_reserves
from backend.data_sources.em_fx_rates import (
    get_em_fx_rates, clear_cache as clear_em_fx_rates_cache,
)
from flask_login import login_required, current_user
from functools import wraps
from backend.cache.database import get_country_history, get_all_history, detect_anomalies, get_score_count
from config import Config

api_bp = Blueprint('api', __name__)


def insurance_access_required(f):
    """Decorator: requires verified @aig.com email or admin-granted access."""
    @wraps(f)
    def decorated(*args, **kwargs):
        if not current_user.is_authenticated:
            return jsonify({'error': 'Authentication required', 'login_url': '/auth/login'}), 401
        if not current_user.email_verified:
            return jsonify({'error': 'Please verify your email address first. Check your inbox for the verification link.'}), 403
        if not current_user.has_insurance_access():
            return jsonify({'error': 'Insurance data access requires an @aig.com email address. Contact the administrator for access.'}), 403
        return f(*args, **kwargs)
    return decorated


@api_bp.route('/scores')
def get_all_scores():
    """Return risk scores for all countries."""
    all_scores = store.get_all_scores()
    result = {}
    for code, risk in all_scores.items():
        result[code] = risk.to_dict()
    return jsonify(result)


@api_bp.route('/scores/<country_code>')
def get_country_score(country_code):
    """Return detailed score for a single country."""
    code = country_code.upper()
    risk = store.get_country(code)
    if not risk:
        return jsonify({'error': 'Country not found'}), 404
    return jsonify(risk.to_dict())


@api_bp.route('/headlines/<country_code>')
def get_country_headlines(country_code):
    """Return recent headlines for a country."""
    code = country_code.upper()
    if code == 'GLOBAL':
        articles = store.get_global_headlines()
    else:
        articles = store.get_headlines(code)
    return jsonify({
        'articles': [a.to_dict() for a in articles]
    })


@api_bp.route('/headlines/global')
def get_global_headlines():
    """Return global geopolitical headlines."""
    articles = store.get_global_headlines()
    return jsonify({
        'articles': [a.to_dict() for a in articles]
    })


@api_bp.route('/hotspots')
def get_hotspots():
    """Return countries with risk score above threshold."""
    threshold = Config.HOTSPOT_THRESHOLD
    hotspots = store.get_hotspots(threshold)
    hotspots.sort(key=lambda x: x.composite_score, reverse=True)
    return jsonify({
        'hotspots': [h.to_dict() for h in hotspots]
    })


@api_bp.route('/export')
def export_excel():
    """Generate and return an Excel file with all country risk scores."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    all_scores = store.get_all_scores()
    rows = sorted(all_scores.values(), key=lambda r: r.composite_score, reverse=True)

    wb = Workbook()
    ws = wb.active
    ws.title = 'GeoRisk Scores'

    # Header row
    headers = [
        'Country', 'Code', 'Composite Score',
        'Political Stability', 'Military Conflict', 'Economic Sanctions',
        'Protests/Civil Unrest', 'Terrorism', 'Diplomatic Tensions',
        'Avg Tone', 'GDELT Events', 'Updated At'
    ]
    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    thin_border = Border(
        bottom=Side(style='thin', color='374151')
    )

    for col, header in enumerate(headers, 1):
        cell = ws.cell(row=1, column=col, value=header)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')

    # Data rows
    for row_idx, risk in enumerate(rows, 2):
        ind = risk.indicators
        ws.cell(row=row_idx, column=1, value=risk.country_name)
        ws.cell(row=row_idx, column=2, value=risk.country_code)
        ws.cell(row=row_idx, column=3, value=round(risk.composite_score, 1))
        ws.cell(row=row_idx, column=4, value=round(ind.political_stability, 1))
        ws.cell(row=row_idx, column=5, value=round(ind.military_conflict, 1))
        ws.cell(row=row_idx, column=6, value=round(ind.economic_sanctions, 1))
        ws.cell(row=row_idx, column=7, value=round(ind.protests_civil_unrest, 1))
        ws.cell(row=row_idx, column=8, value=round(ind.terrorism, 1))
        ws.cell(row=row_idx, column=9, value=round(ind.diplomatic_tensions, 1))
        ws.cell(row=row_idx, column=10, value=round(risk.avg_tone, 2))
        ws.cell(row=row_idx, column=11, value=risk.gdelt_event_count)
        ws.cell(row=row_idx, column=12, value=risk.updated_at.strftime('%Y-%m-%d %H:%M') if risk.updated_at else '')

        # Color composite score cell based on risk level
        score = risk.composite_score
        if score >= 70:
            ws.cell(row=row_idx, column=3).fill = PatternFill(start_color='FEE2E2', end_color='FEE2E2', fill_type='solid')
        elif score >= 40:
            ws.cell(row=row_idx, column=3).fill = PatternFill(start_color='FEF3C7', end_color='FEF3C7', fill_type='solid')

    # Auto-width columns
    for col in range(1, len(headers) + 1):
        max_len = len(headers[col - 1])
        for row in range(2, min(len(rows) + 2, 50)):
            val = ws.cell(row=row, column=col).value
            if val:
                max_len = max(max_len, len(str(val)))
        ws.column_dimensions[ws.cell(row=1, column=col).column_letter].width = max_len + 3

    # Freeze header row
    ws.freeze_panes = 'A2'

    # Write to bytes
    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'georisk_scores_{today}.xlsx'
    )


@api_bp.route('/markets')
def get_markets():
    """Return live market data (cached 5 minutes)."""
    data = get_market_data()
    return jsonify(data)


@api_bp.route('/markets/history')
def get_markets_history():
    """Return historical price data for a symbol and time period."""
    symbol = request.args.get('symbol', '')
    period = request.args.get('period', '1mo')

    if not symbol:
        return jsonify({'error': 'symbol parameter required'}), 400

    valid_periods = ['1d', '5d', '1mo', '1y', '5y', '10y']
    if period not in valid_periods:
        return jsonify({'error': f'Invalid period. Use: {", ".join(valid_periods)}'}), 400

    data = get_market_history(symbol, period)
    if data is None:
        return jsonify({'error': 'No data available'}), 404

    return jsonify(data)


@api_bp.route('/cofer')
def get_cofer():
    """Return central bank reserves data (cached 24 hours)."""
    data = get_cofer_data()
    return jsonify(data)


@api_bp.route('/cofer/refresh', methods=['POST', 'GET'])
def refresh_cofer():
    """Force-clear the reserves cache and return a detailed diagnostic.

    Runs the full fetch chain (IMF Data API → DBnomics → World Bank)
    with per-attempt logging, stores the result in the cache, and
    returns a JSON diagnostic so you can see exactly which endpoint
    served the data (and why the others failed). Useful when the
    upstream data provider releases a new period and you don't want
    to wait for the 24-hour TTL to expire.
    """
    diagnostic = diagnose_cofer_fetch()
    return jsonify({'ok': bool(diagnostic.get('source')), **diagnostic})


@api_bp.route('/cofer/nowcast')
def get_cofer_nowcast():
    """Return reserves nowcast — real-time currency composition estimates."""
    data = get_nowcast_data()
    return jsonify(data)


@api_bp.route('/cofer/gold-treasury')
def get_gold_treasury():
    """Gold vs US-Treasurys share-of-reserves crossover (Sløk/Crescat)."""
    from backend.data_sources.reserve_composition import get_gold_treasury_crossover
    return jsonify(get_gold_treasury_crossover())


@api_bp.route('/cofer/gold-treasury/refresh', methods=['POST', 'GET'])
def refresh_gold_treasury():
    """Force-rebuild the crossover and return a verification diagnostic."""
    from backend.data_sources.reserve_composition import diagnose_crossover
    diag = diagnose_crossover()
    return jsonify({'ok': not diag.get('meta', {}).get('error'), **diag})


@api_bp.route('/cpi/us')
def get_us_cpi():
    """Return US CPI data from BLS (cached 24 hours)."""
    data = get_bls_cpi_data()
    return jsonify(data)


@api_bp.route('/cpi/uk')
def get_uk_cpi():
    """Return UK CPI data from ONS (cached 24 hours)."""
    data = get_ons_cpi_data()
    return jsonify(data)


@api_bp.route('/cpi/us/components')
def get_us_cpi_components():
    """Return US CPI component breakdown from BLS (cached 24 hours)."""
    data = get_bls_components()
    return jsonify(data)


@api_bp.route('/cpi/uk/components')
def get_uk_cpi_components():
    """Return UK CPI component breakdown from ONS (cached 24 hours)."""
    data = get_ons_components()
    return jsonify(data)


@api_bp.route('/cpi/us/refresh', methods=['POST'])
def refresh_us_cpi():
    """Clear BLS caches and force re-fetch on next request."""
    clear_bls_caches()
    return jsonify({'status': 'ok', 'message': 'BLS CPI caches cleared'})


@api_bp.route('/cpi/us/export')
def export_us_cpi_excel():
    """Generate Excel file with US CPI overview data."""
    return _export_cpi_excel(get_bls_cpi_data(), 'US CPI', 'us_cpi_data')


@api_bp.route('/cpi/uk/export')
def export_uk_cpi_excel():
    """Generate Excel file with UK CPI overview data."""
    return _export_cpi_excel(get_ons_cpi_data(), 'UK CPI', 'uk_cpi_data')


@api_bp.route('/cpi/us/components/export')
def export_us_components_excel():
    """Generate Excel file with US CPI component breakdown."""
    return _export_cpi_excel(get_bls_components(), 'US CPI Components', 'us_cpi_components')


@api_bp.route('/cpi/uk/components/export')
def export_uk_components_excel():
    """Generate Excel file with UK CPI component breakdown."""
    return _export_cpi_excel(get_ons_components(), 'UK CPI Components', 'uk_cpi_components')


@api_bp.route('/cpi/eu')
def get_eu_cpi():
    """Return EU HICP data from Eurostat (cached 24 hours)."""
    data = get_eurostat_cpi_data()
    return jsonify(data)


@api_bp.route('/cpi/eu/components')
def get_eu_cpi_components():
    """Return EU HICP component breakdown from Eurostat (cached 24 hours)."""
    data = get_eurostat_components()
    return jsonify(data)


@api_bp.route('/cpi/eu/export')
def export_eu_cpi_excel():
    """Generate Excel file with EU HICP overview data."""
    return _export_cpi_excel(get_eurostat_cpi_data(), 'EU HICP', 'eu_hicp_data')


@api_bp.route('/cpi/eu/components/export')
def export_eu_components_excel():
    """Generate Excel file with EU HICP component breakdown."""
    return _export_cpi_excel(get_eurostat_components(), 'EU HICP Components', 'eu_hicp_components')


def _export_cpi_excel(data, title, filename_prefix):
    """Shared helper: export CPI data (overview or components) to Excel."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    series = data.get('series', {})
    categories = data.get('categories', {})
    meta = data.get('meta', {})

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    thin_border = Border(
        left=Side(style='thin', color='D1D5DB'),
        right=Side(style='thin', color='D1D5DB'),
        top=Side(style='thin', color='D1D5DB'),
        bottom=Side(style='thin', color='D1D5DB'),
    )

    wb = Workbook()
    first_sheet = True

    for key, label in categories.items():
        points = series.get(key, [])
        if not points:
            continue

        if first_sheet:
            ws = wb.active
            ws.title = label[:31]
            first_sheet = False
        else:
            ws = wb.create_sheet(label[:31])

        # Title row
        ws.cell(row=1, column=1, value=f'{title}: {label}')
        ws.cell(row=1, column=1).font = Font(bold=True, size=13)
        if meta.get('source'):
            ws.cell(row=2, column=1, value=meta['source'])
            ws.cell(row=2, column=1).font = Font(italic=True, size=9, color='6B7280')

        # Header row
        row = 4
        headers = ['Date', 'Index Value', 'YoY Change (%)']
        for col, h in enumerate(headers, 1):
            cell = ws.cell(row=row, column=col, value=h)
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = Alignment(horizontal='center')
            cell.border = thin_border

        # Data rows (most recent first)
        for pt in reversed(points):
            row += 1
            ws.cell(row=row, column=1, value=pt.get('date', '')).border = thin_border
            cell_val = ws.cell(row=row, column=2, value=pt.get('value'))
            cell_val.number_format = '#,##0.000'
            cell_val.alignment = Alignment(horizontal='center')
            cell_val.border = thin_border
            yoy = pt.get('yoy_change')
            cell_yoy = ws.cell(row=row, column=3, value=yoy)
            cell_yoy.number_format = '0.00'
            cell_yoy.alignment = Alignment(horizontal='center')
            cell_yoy.border = thin_border

        # Auto-width
        ws.column_dimensions['A'].width = 12
        ws.column_dimensions['B'].width = 14
        ws.column_dimensions['C'].width = 16
        ws.freeze_panes = 'A5'

    if first_sheet:
        # No data at all — create empty sheet with message
        ws = wb.active
        ws.title = 'No Data'
        ws.cell(row=1, column=1, value='No data available. Check API key configuration.')

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'{filename_prefix}_{today}.xlsx'
    )


@api_bp.route('/markets/export')
def export_markets_excel():
    """Generate Excel file with current market data snapshot."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    data = get_market_data()
    markets = data.get('markets', [])

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    green_font = Font(color='10B981')
    red_font = Font(color='EF4444')
    thin_border = Border(
        left=Side(style='thin', color='D1D5DB'),
        right=Side(style='thin', color='D1D5DB'),
        top=Side(style='thin', color='D1D5DB'),
        bottom=Side(style='thin', color='D1D5DB'),
    )

    wb = Workbook()
    ws = wb.active
    ws.title = 'Market Data'

    # Title
    ws.cell(row=1, column=1, value='Parra Macro — Market Data Snapshot')
    ws.cell(row=1, column=1).font = Font(bold=True, size=13)
    ws.cell(row=2, column=1, value=f'Generated: {datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")}')
    ws.cell(row=2, column=1).font = Font(italic=True, size=9, color='6B7280')

    # Headers
    headers = ['Name', 'Symbol', 'Type', 'Price', 'Change', 'Change %']
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=4, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')
        cell.border = thin_border

    # Data rows
    for i, m in enumerate(markets):
        row = 5 + i
        ws.cell(row=row, column=1, value=m.get('name', '')).border = thin_border
        ws.cell(row=row, column=2, value=m.get('symbol', '')).border = thin_border
        ws.cell(row=row, column=3, value=m.get('type', '')).border = thin_border

        price_cell = ws.cell(row=row, column=4, value=m.get('price'))
        price_cell.number_format = '#,##0.00'
        price_cell.alignment = Alignment(horizontal='center')
        price_cell.border = thin_border

        change = m.get('change')
        change_cell = ws.cell(row=row, column=5, value=change)
        change_cell.number_format = '+#,##0.00;-#,##0.00;0.00'
        change_cell.alignment = Alignment(horizontal='center')
        change_cell.border = thin_border
        if change is not None:
            change_cell.font = green_font if change >= 0 else red_font

        pct = m.get('change_pct')
        pct_cell = ws.cell(row=row, column=6, value=pct)
        pct_cell.number_format = '+0.00%;-0.00%;0.00%'
        pct_cell.alignment = Alignment(horizontal='center')
        pct_cell.border = thin_border
        if pct is not None:
            pct_cell.font = green_font if pct >= 0 else red_font
            # Store as decimal for Excel percentage format
            pct_cell.value = pct / 100.0

    # Auto-width
    ws.column_dimensions['A'].width = 24
    ws.column_dimensions['B'].width = 14
    ws.column_dimensions['C'].width = 12
    ws.column_dimensions['D'].width = 14
    ws.column_dimensions['E'].width = 12
    ws.column_dimensions['F'].width = 12
    ws.freeze_panes = 'A5'

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'market_data_{today}.xlsx'
    )


@api_bp.route('/forecasts')
def get_forecasts():
    """Return commodities forecast data (cached 24 hours)."""
    data = get_forecast_data()
    return jsonify(data)


@api_bp.route('/forecasts/commentary', defaults={'commodity': None})
@api_bp.route('/forecasts/commentary/<path:commodity>')
def get_forecast_commentary(commodity):
    """Return AI-generated commentary for one commodity, or all commodities.

    Serves whatever is currently cached under
    ``data/cache/commodity_commentary/<slug>.json``. The scheduler regenerates
    these daily at 08:15 UTC and on every monthly model refit; a request for
    a commodity with no cached entry triggers a synchronous generation.
    """
    try:
        from backend import commodity_commentary
    except Exception as e:
        return jsonify({'error': f'commentary module unavailable: {e}'}), 503

    if commodity:
        entry = commodity_commentary.get_commentary(commodity)
        if not entry:
            return jsonify({'error': f'No commentary available for {commodity}'}), 404
        return jsonify(entry)

    data = commodity_commentary.get_all_commentary()
    return jsonify({
        'commentary': data,
        'count': len(data),
        'has_api_key': bool(Config.ANTHROPIC_API_KEY),
    })


@api_bp.route('/forecasts/commentary/<path:commodity>/refresh', methods=['POST'])
def refresh_forecast_commentary(commodity):
    """Force-regenerate commentary for one commodity."""
    try:
        from backend import commodity_commentary
    except Exception as e:
        return jsonify({'error': f'commentary module unavailable: {e}'}), 503
    entry = commodity_commentary.generate_commentary(commodity, force=True)
    if not entry:
        return jsonify({'error': f'No forecast data for {commodity}'}), 404
    return jsonify(entry)


@api_bp.route('/consensus', defaults={'commodity': None})
@api_bp.route('/consensus/<path:commodity>')
def get_consensus(commodity):
    """Return market consensus forecasts from the consensus tracker.

    Without a commodity → ``{all: {commodity_name: [...entries]}, sources,
    count}``. With a commodity name → ``{commodity, entries}``. Entries
    carry ``{source, as_of, published, note, unit, quarters, fy}`` per
    the consensus_tracker schema.
    """
    try:
        from backend.data_sources import consensus_tracker
    except Exception as e:
        return jsonify({'error': f'consensus tracker unavailable: {e}'}), 503

    try:
        all_data = consensus_tracker.get_consensus_data() or {}
    except Exception as e:
        return jsonify({'error': f'consensus fetch failed: {e}'}), 500

    if commodity:
        entries = all_data.get(commodity, [])
        return jsonify({
            'commodity': commodity,
            'entries': entries,
            'count': len(entries),
            'sources': sorted({e.get('source', '') for e in entries if e.get('source')}),
        })

    total = sum(len(v) for v in all_data.values())
    all_sources = set()
    for entries in all_data.values():
        for e in entries:
            if e.get('source'):
                all_sources.add(e['source'])
    return jsonify({
        'all': all_data,
        'sources': sorted(all_sources),
        'commodities_count': len(all_data),
        'entries_count': total,
    })


# Map commodity display names → methodology markdown file names.
_METHODOLOGY_FILES = {
    'WTI Crude':        'wti_crude.md',
    'Brent Crude':      'brent_crude.md',
    'Natural Gas (HH)': 'natural_gas_hh.md',
    'TTF Gas':          'ttf_gas.md',
    'Gold':             'gold.md',
    'Silver':           'silver.md',
    'Platinum':         'platinum.md',
    'Copper':           'copper.md',
    'Aluminum':         'aluminum.md',
    'Cocoa':            'cocoa.md',
    'Wheat':            'wheat.md',
    'Soybeans':         'soybeans.md',
    'Coffee':           'coffee.md',
    'overview':         'README.md',
}

# Slug → display name so the /commodities cards (which use slugs like
# 'wti_crude') don't have to know the display spelling.
_METHODOLOGY_SLUGS = {
    'wti_crude': 'WTI Crude',
    'brent_crude': 'Brent Crude',
    'natural_gas_hh': 'Natural Gas (HH)',
    'natural_gas': 'Natural Gas (HH)',
    'ttf_gas': 'TTF Gas',
    'gold': 'Gold',
    'silver': 'Silver',
    'platinum': 'Platinum',
    'copper': 'Copper',
    'aluminum': 'Aluminum',
    'aluminium': 'Aluminum',
    'cocoa': 'Cocoa',
    'wheat': 'Wheat',
    'soybeans': 'Soybeans',
    'coffee': 'Coffee',
}


@api_bp.route('/forecasts/methodology/<path:commodity>')
def get_methodology(commodity):
    """Serve the per-commodity methodology markdown as plain text JSON.

    Frontend renders client-side via marked.js in a modal. ``commodity``
    may be either the display name used in commodities_forecast.COMMODITIES
    (``"WTI Crude"``) or a slug the ``/commodities`` cards generate
    (``"wti_crude"``), or the literal string ``"overview"`` for the index.
    """
    # Normalize slugs (lowercase, underscore) to display names
    if commodity not in _METHODOLOGY_FILES:
        key = commodity.lower().replace('-', '_')
        mapped = _METHODOLOGY_SLUGS.get(key)
        if mapped:
            commodity = mapped
    import os
    fname = _METHODOLOGY_FILES.get(commodity)
    if not fname:
        return jsonify({'error': f'Unknown commodity: {commodity}'}), 404
    docs_dir = os.path.join(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__))), 'docs', 'commodities')
    path = os.path.join(docs_dir, fname)
    if not os.path.exists(path):
        return jsonify({'error': f'Methodology file missing: {fname}'}), 404
    try:
        with open(path) as f:
            markdown = f.read()
    except Exception as e:
        return jsonify({'error': f'Failed to read {fname}: {e}'}), 500
    return jsonify({
        'commodity': commodity,
        'markdown': markdown,
        'file': fname,
    })


@api_bp.route('/forecasts/shocks', defaults={'commodity': None})
@api_bp.route('/forecasts/shocks/<path:commodity>')
def get_shocks(commodity):
    """Return the scenario-shock catalogue.

    Without a commodity → ``{all: {commodity_name: [shocks...]}}`` for the
    full catalogue. With one → ``{commodity, shocks}``. Used by the
    frontend scenario builder to render sliders.
    """
    from backend.data_sources import commodity_models
    return jsonify(commodity_models.get_shocks_catalogue(commodity))


@api_bp.route('/forecasts/scenario', methods=['POST'])
def post_scenario_forecast():
    """Run a scenario-modified forecast for a single commodity.

    Body::

        {
            "commodity": "WTI Crude",
            "shocks": [{"id": "opec_production", "magnitude": -2.0}],
            "driver_shifts": {"yf:^GSPC": -0.01}
        }

    Both ``shocks`` and ``driver_shifts`` are optional — pass an empty
    dict to retrieve the unmodified base forecast (same as
    ``/api/forecasts`` per-commodity output).
    """
    from backend.data_sources import commodity_models
    payload = request.get_json(silent=True) or {}
    commodity = payload.get('commodity')
    if not commodity or commodity not in commodity_models.TICKERS:
        return jsonify({'error': f'Unknown or missing commodity: {commodity!r}'}), 400

    shocks = payload.get('shocks') or []
    driver_shifts = payload.get('driver_shifts') or {}
    if not isinstance(shocks, list) or not isinstance(driver_shifts, dict):
        return jsonify({'error': 'shocks must be a list, driver_shifts a dict'}), 400

    try:
        result = commodity_models.get_model_forecast(
            commodity,
            driver_shifts=driver_shifts,
            shocks=shocks,
        )
    except Exception as exc:
        return jsonify({'error': f'Forecast failed: {exc}'}), 500
    if result is None:
        return jsonify({'error': f'Model unavailable for {commodity}'}), 503

    return jsonify({
        'commodity': commodity,
        'forecast': result.get('forecast'),
        'summary': result.get('summary'),
        'exog_columns': result.get('exog_columns', []),
        'shocks_applied': shocks,
        'driver_shifts_applied': driver_shifts,
        'shocks_catalogue': commodity_models.SHOCKS.get(commodity, []),
    })


@api_bp.route('/gdp-nowcast')
def gdp_nowcast():
    """Return US GDP nowcast estimate (cached 6 hours)."""
    data = get_gdp_nowcast()
    return jsonify(data)


@api_bp.route('/gdp-nowcast/refresh')
def gdp_nowcast_refresh():
    """Force-refresh the GDP nowcast (clears FRED + nowcast caches)."""
    from backend.data_sources.fred_client import clear_cache as clear_fred
    from backend.data_sources.gdp_nowcast import compute_nowcast
    import backend.data_sources.gdp_nowcast as gnmod
    import time as _time
    clear_fred()
    data = compute_nowcast()
    with gnmod._lock:
        gnmod._cached_result = data
        gnmod._cached_at = _time.time()
    return jsonify(data)


# ── Labor Market (BLS actuals + in-house nowcast) ──────────────────────

@api_bp.route('/labor-market/us')
def labor_market_us():
    """Combined payload: BLS payrolls + unemployment + bridge-model nowcast."""
    bls = get_bls_employment_data()
    nowcast = get_labor_nowcast()
    next_rel = bls_release_calendar.next_release('employment_situation')
    return jsonify({
        'bls': bls,
        'nowcast': nowcast,
        'next_release': next_rel,
        'upcoming_releases': bls_release_calendar.upcoming_releases(limit=6),
    })


@api_bp.route('/releases/us')
def us_releases_summary():
    """Headline numbers from the latest jobs report and CPI release.

    A light payload for the homepage; the figures are computed the same
    way as the KPI strips on /labor-market and /cpi-release.
    """
    def last(series, n=1):
        return series[-n] if series and len(series) >= n else None

    emp = (get_bls_employment_data() or {}).get('series') or {}
    payrolls = last(emp.get('payrolls'))
    unrate, unrate_prev = last(emp.get('unemployment')), last(emp.get('unemployment'), 2)
    ahe = last(emp.get('avg_hourly_earnings'))
    jobs = None
    if payrolls or unrate:
        jobs = {
            'month': (payrolls or unrate).get('date'),
            'payrolls_change': payrolls.get('mom_change') if payrolls else None,
            'unemployment': unrate.get('value') if unrate else None,
            'unemployment_change': (round(unrate['value'] - unrate_prev['value'], 2)
                                    if unrate and unrate_prev else None),
            'wages_yoy': ahe.get('yoy_change') if ahe else None,
            'next_release': bls_release_calendar.next_release('employment_situation'),
        }

    ov = (get_bls_cpi_data() or {}).get('series') or {}

    def mom(key):
        cur, prev = last(ov.get(key)), last(ov.get(key), 2)
        if not cur or not prev or not prev.get('value'):
            return None
        return round((cur['value'] - prev['value']) / prev['value'] * 100, 2)

    headline, core = last(ov.get('all_items')), last(ov.get('core'))
    cpi = None
    if headline or core:
        cpi = {
            'month': (headline or core).get('date'),
            'headline_yoy': headline.get('yoy_change') if headline else None,
            'core_yoy': core.get('yoy_change') if core else None,
            'headline_mom': mom('all_items'),
            'core_mom': mom('core'),
            'next_release': bls_release_calendar.next_release('cpi'),
        }

    return jsonify({'jobs': jobs, 'cpi': cpi})


@api_bp.route('/macro/vitals')
def macro_vitals():
    """Growth and inflation reads for the homepage headline strip.

    gdpnow: the Atlanta Fed's latest GDPNow estimate (FRED GDPNOW, real
            GDP growth, % annualized) for the quarter it covers.
    inflation: latest 12-month CPI rate for the US (BLS), UK (ONS) and
            euro area (Eurostat HICP). ONS and Eurostat series are
            published as annual rates; BLS carries yoy_change.
    """
    from backend.data_sources.fred_client import fetch_series

    gdpnow = None
    try:
        obs = fetch_series('GDPNOW')
        if obs:
            o = obs[-1]
            y, m = int(o['date'][:4]), int(o['date'][5:7])
            gdpnow = {'quarter': f'Q{(m - 1) // 3 + 1} {y}', 'date': o['date'], 'value': o['value']}
    except Exception as e:  # noqa: BLE001
        current_app.logger.warning(f'GDPNow fetch failed: {e}')

    def latest(data, field):
        pts = ((data or {}).get('series') or {}).get('all_items') or []
        for p in reversed(pts):
            if p.get(field) is not None:
                return {'month': p['date'][:7], 'yoy': round(p[field], 2)}
        return None

    inflation = {}
    for key, getter, field in (('us', get_bls_cpi_data, 'yoy_change'),
                               ('uk', get_ons_cpi_data, 'value'),
                               ('ea', get_eurostat_cpi_data, 'value')):
        try:
            inflation[key] = latest(getter(), field)
        except Exception as e:  # noqa: BLE001
            current_app.logger.warning(f'{key} inflation fetch failed: {e}')
            inflation[key] = None

    return jsonify({'gdpnow': gdpnow, 'inflation': inflation})


@api_bp.route('/home/export')
def export_home_excel():
    """Everything on the homepage as one workbook.

    Calls the same endpoints the homepage reads, so the numbers match what
    visitors see. Each sheet is built independently; a source that is down
    shows as "unavailable" without blocking the rest.
    """
    from openpyxl import Workbook
    from openpyxl.styles import Font
    from openpyxl.utils import get_column_letter
    from backend.rates.routes import fedwatch as fedwatch_view, compute_edge, peek_current_target_mid
    from backend.credit_default.bond_trades import get_bond_trades
    from backend.data_sources._cache import cache_peek
    from backend.data_sources.rates_futures import get_fed_funds_curve

    def call(view, path, qs=None):
        with current_app.test_request_context(path, query_string=qs or {}):
            resp = view()
            return resp.get_json() if hasattr(resp, 'get_json') else None

    def safe(fn):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            current_app.logger.warning(f'home export section failed: {e}')
            return None

    # The Fed and calls sections build models when their caches are cold
    # (minutes, not seconds), so like the homepage's server render they are
    # only included when already cached; the refresh workflow keeps them warm.
    curve_hit, _ = safe(lambda: cache_peek(get_fed_funds_curve)) or (False, None)
    mid_hit, _ = safe(peek_current_target_mid) or (False, None)
    _, trades = safe(lambda: cache_peek(get_bond_trades, top_n=3, min_edge_pct=0.5)) or (False, None)

    vitals = safe(lambda: call(macro_vitals, '/api/macro/vitals')) or {}
    releases = safe(lambda: call(us_releases_summary, '/api/releases/us')) or {}
    fw = (safe(lambda: call(fedwatch_view, '/api/us-rates/fedwatch')) if curve_hit else None) or {}
    edge = (safe(lambda: compute_edge(top_n=1)) if curve_hit and mid_hit else None) or {}
    markets = (safe(get_market_data) or {}).get('markets') or []
    trades = trades or {}

    bold, title_font = Font(bold=True), Font(bold=True, size=13)
    muted = Font(italic=True, color='666666')
    wb = Workbook()

    def sheet(name, title, widths):
        ws = wb.active if wb.active.title == 'Sheet' else wb.create_sheet()
        ws.title = name
        ws.cell(1, 1, title).font = title_font
        ws.cell(2, 1, f'parramacro.com · generated {datetime.utcnow():%Y-%m-%d %H:%M} UTC').font = muted
        for i, w in enumerate(widths, 1):
            ws.column_dimensions[get_column_letter(i)].width = w
        return ws

    def rows(ws, start, header, data):
        for c, h in enumerate(header, 1):
            ws.cell(start, c, h).font = bold
        for r, vals in enumerate(data, start + 1):
            for c, v in enumerate(vals, 1):
                ws.cell(r, c, v)
        if not data:
            ws.cell(start + 1, 1, 'unavailable').font = muted
        return start + max(len(data), 1) + 2

    # Summary: headline numbers, US releases, Fed outlook
    ws = sheet('Summary', 'Parra Macro: homepage data', [34, 22, 16, 30])
    g = vitals.get('gdpnow') or {}
    infl = vitals.get('inflation') or {}
    head = []
    if g:
        head.append(['Atlanta Fed GDPNow (real GDP, % saar)', g.get('quarter'), g.get('value'), 'FRED GDPNOW'])
    for key, label, src in (('us', 'US CPI, % y/y', 'BLS'), ('uk', 'UK CPI, % y/y', 'ONS'),
                            ('ea', 'Euro area HICP, % y/y', 'Eurostat')):
        if infl.get(key):
            head.append([label, infl[key]['month'], infl[key]['yoy'], src])
    r = rows(ws, 4, ['Headline', 'Period', 'Value', 'Source'], head)

    jobs, cpi = releases.get('jobs') or {}, releases.get('cpi') or {}
    rel = []
    if jobs:
        rel += [['Nonfarm payrolls, change (k)', jobs.get('month'), jobs.get('payrolls_change'), 'BLS'],
                ['Unemployment rate, %', jobs.get('month'), jobs.get('unemployment'), 'BLS'],
                ['Unemployment rate, change (pp)', jobs.get('month'), jobs.get('unemployment_change'), 'BLS'],
                ['Average hourly earnings, % y/y', jobs.get('month'), jobs.get('wages_yoy'), 'BLS'],
                ['Next jobs report', (jobs.get('next_release') or {}).get('release_date'), None, 'BLS']]
    if cpi:
        rel += [['CPI headline, % y/y', cpi.get('month'), cpi.get('headline_yoy'), 'BLS'],
                ['CPI headline, % m/m', cpi.get('month'), cpi.get('headline_mom'), 'BLS'],
                ['CPI core, % y/y', cpi.get('month'), cpi.get('core_yoy'), 'BLS'],
                ['CPI core, % m/m', cpi.get('month'), cpi.get('core_mom'), 'BLS'],
                ['Next CPI release', (cpi.get('next_release') or {}).get('release_date'), None, 'BLS']]
    r = rows(ws, r, ['Latest US releases', 'Period', 'Value', 'Source'], rel)

    fed = []
    mid = fw.get('target_mid')
    if mid is not None:
        fed.append(['Fed funds target range', f'{mid - 0.125:.2f}–{mid + 0.125:.2f}%', mid, 'midpoint'])
    grid = [g_ for g_ in (fw.get('grid') or []) if g_.get('probs')]
    if grid:
        nxt = grid[0]
        top = max(nxt['probs'].items(), key=lambda kv: kv[1])
        fed.append(['Next FOMC meeting', nxt.get('meeting_date'), None, ''])
        fed.append(['Market implies (most likely)', top[0], round(top[1] * 100, 1), '% probability'])
        model = next((e for e in (edge.get('edges') or []) if e.get('meeting_date') == nxt.get('meeting_date')), None)
        if model and model.get('model_post_rate') is not None and nxt.get('pre_rate') is not None:
            fed.append(['Model implies (post-meeting rate)', nxt.get('meeting_date'),
                        round(model['model_post_rate'], 3), f'pre-meeting {nxt["pre_rate"]:.3f}%'])
    rows(ws, r, ['Fed outlook', 'Detail', 'Value', 'Note'], fed)

    # Fed outlook: full probability grid
    buckets = sorted({k for g_ in grid for k in g_['probs']},
                     key=lambda k: 0 if k == 'hold' else float(k.replace('bp', '')))
    ws = sheet('Fed outlook', 'FOMC meeting probabilities (fed funds futures)', [14, 12, 12, 12] + [10] * len(buckets))
    rows(ws, 4, ['Meeting', 'Pre-rate %', 'Post-rate %', 'Δ bp'] + [f'P({b})' for b in buckets],
         [[g_.get('meeting_date'), g_.get('pre_rate'), g_.get('post_rate'), g_.get('delta_bp')]
          + [round(g_['probs'].get(b, 0) * 100, 1) for b in buckets] for g_ in grid])

    # Market indicators (same feed as the homepage tables)
    ws = sheet('Markets', 'Market indicators (Yahoo Finance)', [24, 12, 12, 12, 12, 10])
    rows(ws, 4, ['Name', 'Symbol', 'Group', 'Last', 'Change', 'Change %'],
         [[m.get('name'), m.get('symbol'), m.get('group'), m.get('price'), m.get('change'), m.get('change_pct')]
          for m in markets])

    # This week's calls
    ws = sheet("This week's calls", 'Sovereign bond calls: model vs market default probability',
               [8, 22, 10, 12, 12, 12, 10, 12])
    calls = [('LONG', t) for t in (trades.get('longs') or [])] + [('SHORT', t) for t in (trades.get('shorts') or [])]
    rows(ws, 4, ['Side', 'Country', 'Rating', 'Model PD %', 'Market PD %', 'Spread bp', 'Edge pp', 'Yield as of'],
         [[side, t.get('name') or t.get('iso3'), t.get('pm_notch'),
           round(t['model_pd'] * 100, 2) if t.get('model_pd') is not None else None,
           round(t['market_pd'] * 100, 2) if t.get('market_pd') is not None else None,
           t.get('spread_bps'), t.get('edge_pp'), t.get('as_of')] for side, t in calls])

    buf = BytesIO()
    wb.save(buf)
    buf.seek(0)
    return send_file(buf, as_attachment=True,
                     download_name=f'parramacro-homepage-{datetime.utcnow():%Y%m%d}.xlsx',
                     mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')


@api_bp.route('/labor-market/us/refresh', methods=['POST'])
def labor_market_us_refresh():
    """Clear BLS + FRED + bridge-model caches and recompute on next request."""
    clear_bls_employment_cache()
    clear_labor_nowcast_cache()
    # Drop FRED so the bridge model picks up the latest indicator vintage.
    from backend.data_sources.fred_client import clear_cache as clear_fred
    clear_fred()
    return jsonify({'status': 'ok', 'message': 'Labor market caches cleared'})




@api_bp.route('/labor-market/us/export')
def labor_market_us_export():
    """Excel export of BLS series + the bridge-model track record."""
    return _export_labor_market_excel(get_bls_employment_data(), get_labor_nowcast())


# ── CPI Release dashboard endpoints ────────────────────────────────────

@api_bp.route('/cpi/us/detail')
def cpi_us_detail():
    """Detail-level CPI components + MoM/YoY rankings + next release."""
    detail = get_bls_cpi_detail()
    overview = get_bls_cpi_data()
    next_rel = bls_release_calendar.next_release('cpi')
    return jsonify({
        'detail': detail,
        'overview': overview,
        'next_release': next_rel,
        'upcoming_releases': bls_release_calendar.upcoming_releases(limit=6),
    })


@api_bp.route('/release-calendar')
def release_calendar():
    """All known BLS releases in our schedule."""
    return jsonify({
        'next': {
            'employment_situation': bls_release_calendar.next_release('employment_situation'),
            'cpi': bls_release_calendar.next_release('cpi'),
        },
        'upcoming': bls_release_calendar.upcoming_releases(limit=12),
    })


# ── BLS Diagnostics ───────────────────────────────────────────────────
#
# These force a fresh BLS API call (bypassing the cache) and return the
# raw API status + per-series latest month + api-key state so we can
# see *why* the dashboards might be showing old data — without needing
# to access Render logs.  Examples:
#
#   - bls_api_status: REQUEST_NOT_PROCESSED → BLS rejected the call
#   - bls_api_message: "Daily threshold for…" → quota exhausted
#   - has_api_key: false on prod → key not set in env
#   - latest_month_per_series: shows which series are dragging the
#     overall latest_month down

@api_bp.route('/labor-market/us/diagnostics')
def labor_market_diagnostics():
    """Combined diagnostic across the three layers feeding /labor-market:
    BLS direct (sectoral + headline rates), FRED (PAYEMS + the leading
    indicators the bridge model consumes), and the labor-nowcast cache.
    """
    from backend.data_sources.bls_employment import run_diagnostic as run_bls
    from backend.data_sources.labor_nowcast import run_fred_diagnostic as run_fred
    return jsonify({
        'bls': run_bls(),
        'fred': run_fred(),
    })


@api_bp.route('/cpi/us/diagnostics')
def cpi_diagnostics():
    from backend.data_sources.bls_cpi import run_cpi_detail_diagnostic
    return jsonify(run_cpi_detail_diagnostic())


# ── EM FX & Rates tracker ──────────────────────────────────────────────

@api_bp.route('/em-fx-rates')
def em_fx_rates():
    """FX moves, rates/curve backdrop, and drivers for the major EMs."""
    return jsonify(get_em_fx_rates())


@api_bp.route('/em-fx-rates/refresh', methods=['POST'])
def em_fx_rates_refresh():
    """Clear the EM FX/rates cache (and FRED) and recompute on next request."""
    clear_em_fx_rates_cache()
    return jsonify({'status': 'ok', 'message': 'EM FX & rates cache cleared'})


@api_bp.route('/em-fx-rates/export')
def em_fx_rates_export():
    """Excel export: FX moves, US curve, EM bond ETFs, EM 10Y yields, drivers."""
    return _export_em_fx_rates_excel(get_em_fx_rates())


def _export_em_fx_rates_excel(data):
    from io import BytesIO
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    green = Font(color='10B981')
    red = Font(color='EF4444')
    thin = Side(style='thin', color='D1D5DB')
    box = Border(left=thin, right=thin, top=thin, bottom=thin)

    def style_header(ws, row, headers):
        for col, h in enumerate(headers, 1):
            c = ws.cell(row=row, column=col, value=h)
            c.font = header_font
            c.fill = header_fill
            c.alignment = Alignment(horizontal='center')
            c.border = box

    def signed(ws, row, col, val, fmt='+0.00;-0.00;0.00'):
        c = ws.cell(row=row, column=col, value=val)
        c.number_format = fmt
        c.alignment = Alignment(horizontal='center')
        c.border = box
        if val is not None:
            c.font = green if val >= 0 else red
        return c

    wb = Workbook()

    # ── Sheet 1: FX ──
    ws = wb.active
    ws.title = 'EM FX'
    ws.cell(row=1, column=1, value='EM FX — moves vs USD (positive = currency stronger)').font = Font(bold=True, size=13)
    ws.cell(row=2, column=1, value=data.get('meta', {}).get('source', '')).font = Font(italic=True, size=9, color='6B7280')
    style_header(ws, 4, ['Currency', 'Code', 'Spot (USD/CCY)', '1D %', '1W %', '1M %', 'YTD %', '1Y %',
                         'β to DXY', 'corr DXY', 'corr Brent'])
    r = 5
    for fx in data.get('fx', []):
        ch = fx.get('chg', {})
        dr = fx.get('drivers', {})
        ws.cell(row=r, column=1, value=fx.get('name')).border = box
        ws.cell(row=r, column=2, value=fx.get('code')).border = box
        ws.cell(row=r, column=3, value=fx.get('spot')).border = box
        ws.cell(row=r, column=3).number_format = '#,##0.0000'
        signed(ws, r, 4, ch.get('d1'))
        signed(ws, r, 5, ch.get('w1'))
        signed(ws, r, 6, ch.get('m1'))
        signed(ws, r, 7, ch.get('ytd'))
        signed(ws, r, 8, ch.get('y1'))
        ws.cell(row=r, column=9, value=dr.get('dxy_beta')).border = box
        ws.cell(row=r, column=10, value=dr.get('dxy_corr')).border = box
        ws.cell(row=r, column=11, value=dr.get('oil_corr')).border = box
        r += 1
    for col, w in zip('ABCDEFGHIJK', [20, 8, 16, 9, 9, 9, 9, 9, 10, 10, 11]):
        ws.column_dimensions[col].width = w
    ws.freeze_panes = 'A5'

    # ── Sheet 2: Rates ──
    ws2 = wb.create_sheet('Rates')
    ws2.cell(row=1, column=1, value='US Treasury curve').font = Font(bold=True, size=12)
    style_header(ws2, 2, ['Tenor', 'Yield %', '1D bp', '1M bp', 'YTD bp'])
    r = 3
    for leg in data.get('rates', {}).get('us_curve', []):
        ch = leg.get('chg_bp', {})
        ws2.cell(row=r, column=1, value=leg.get('tenor')).border = box
        ws2.cell(row=r, column=2, value=leg.get('yield')).border = box
        ws2.cell(row=r, column=2).number_format = '0.00'
        signed(ws2, r, 3, ch.get('d1'), '+0;-0;0')
        signed(ws2, r, 4, ch.get('m1'), '+0;-0;0')
        signed(ws2, r, 5, ch.get('ytd'), '+0;-0;0')
        r += 1

    r += 1
    ws2.cell(row=r, column=1, value='EM 10Y govt yields (FRED / OECD)').font = Font(bold=True, size=12)
    r += 1
    style_header(ws2, r, ['Country', 'Yield %', 'As of', 'Δ3M bp', 'Δ12M bp'])
    r += 1
    for row in data.get('rates', {}).get('em_10y', []):
        ws2.cell(row=r, column=1, value=row.get('name')).border = box
        ws2.cell(row=r, column=2, value=row.get('yield')).border = box
        ws2.cell(row=r, column=2).number_format = '0.00'
        ws2.cell(row=r, column=3, value=row.get('asof')).border = box
        signed(ws2, r, 4, row.get('chg_3m_bp'), '+0;-0;0')
        signed(ws2, r, 5, row.get('chg_12m_bp'), '+0;-0;0')
        r += 1
    for col, w in zip('ABCDE', [22, 10, 12, 10, 10]):
        ws2.column_dimensions[col].width = w

    # ── Sheet 3: Duration ──
    ws3 = wb.create_sheet('Duration')
    dur = data.get('duration', {})
    ws3.cell(row=1, column=1, value='Duration (rates-beta) opportunities').font = Font(bold=True, size=13)
    etf_txt = '  '.join(f"{e.get('code')}: {e.get('duration')}y eff. dur"
                        for e in dur.get('etfs', []) if e.get('duration') is not None)
    ws3.cell(row=2, column=1, value=etf_txt or 'ETF durations unavailable').font = Font(italic=True, size=9, color='6B7280')
    style_header(ws3, 4, ['Rank', 'Country', 'Stance', '10Y %', 'Δ3M bp', 'Δ12M bp', 'Score'])
    r = 5
    for row in dur.get('rows', []):
        ws3.cell(row=r, column=1, value=row.get('rank')).border = box
        ws3.cell(row=r, column=2, value=row.get('name')).border = box
        ws3.cell(row=r, column=3, value=row.get('stance')).border = box
        ws3.cell(row=r, column=4, value=row.get('yield')).border = box
        ws3.cell(row=r, column=4).number_format = '0.00'
        signed(ws3, r, 5, row.get('chg_3m_bp'), '+0;-0;0')
        signed(ws3, r, 6, row.get('chg_12m_bp'), '+0;-0;0')
        ws3.cell(row=r, column=7, value=row.get('score')).border = box
        r += 1
    for col, w in zip('ABCDEFG', [6, 20, 24, 9, 9, 9, 8]):
        ws3.column_dimensions[col].width = w
    ws3.freeze_panes = 'A5'

    # ── Sheet 4: Convexity ──
    ws4 = wb.create_sheet('Convexity')
    cvx = data.get('convexity', {})
    ws4.cell(row=1, column=1, value='Convexity (gamma) — realized proxies').font = Font(bold=True, size=13)
    style_header(ws4, 3, ['Currency', 'Signal', 'Vol 1m %', 'Vol 1y %', 'Compression', 'Skew', 'Excess Kurt'])
    r = 4
    for row in cvx.get('rows', []):
        ws4.cell(row=r, column=1, value=row.get('name')).border = box
        ws4.cell(row=r, column=2, value=row.get('label')).border = box
        ws4.cell(row=r, column=3, value=row.get('vol_1m')).border = box
        ws4.cell(row=r, column=4, value=row.get('vol_1y')).border = box
        ws4.cell(row=r, column=5, value=row.get('compression')).border = box
        ws4.cell(row=r, column=6, value=row.get('skew')).border = box
        ws4.cell(row=r, column=7, value=row.get('exkurt')).border = box
        r += 1
    for col, w in zip('ABCDEFG', [20, 30, 10, 10, 12, 8, 11]):
        ws4.column_dimensions[col].width = w
    ws4.freeze_panes = 'A4'

    output = BytesIO()
    wb.save(output)
    output.seek(0)
    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'em_fx_rates_{today}.xlsx',
    )


def _export_labor_market_excel(bls_data, nowcast_data):
    """Generate a multi-sheet Excel: payrolls, unemployment, track record."""
    from io import BytesIO
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    thin = Side(style='thin', color='D1D5DB')
    box = Border(left=thin, right=thin, top=thin, bottom=thin)

    wb = Workbook()
    first = True

    series = (bls_data or {}).get('series', {})
    categories = (bls_data or {}).get('categories', {})
    units = (bls_data or {}).get('units', {})
    meta = (bls_data or {}).get('meta', {})

    # ── BLS payrolls + unemployment sheets ──────────────────────────
    for key in ('payrolls', 'unemployment'):
        points = series.get(key, [])
        label = categories.get(key, key)
        unit = units.get(key, '')
        if not points:
            continue
        if first:
            ws = wb.active
            ws.title = label[:31]
            first = False
        else:
            ws = wb.create_sheet(label[:31])

        ws.cell(row=1, column=1, value=f'US Labor Market: {label}').font = Font(bold=True, size=13)
        if meta.get('source'):
            ws.cell(row=2, column=1, value=meta['source']).font = Font(italic=True, size=9, color='6B7280')

        headers = ['Date', f'Value ({unit})', 'MoM Δ', 'YoY %']
        for col, h in enumerate(headers, 1):
            c = ws.cell(row=4, column=col, value=h)
            c.font = header_font
            c.fill = header_fill
            c.alignment = Alignment(horizontal='center')
            c.border = box

        row = 5
        for pt in reversed(points):
            ws.cell(row=row, column=1, value=pt.get('date', '')).border = box
            ws.cell(row=row, column=2, value=pt.get('value')).number_format = '#,##0.000'
            ws.cell(row=row, column=3, value=pt.get('mom_change')).number_format = '#,##0.0;[Red]-#,##0.0'
            ws.cell(row=row, column=4, value=pt.get('yoy_change')).number_format = '0.00'
            for col in range(1, 5):
                ws.cell(row=row, column=col).border = box
                ws.cell(row=row, column=col).alignment = Alignment(horizontal='center')
            row += 1
        ws.column_dimensions['A'].width = 12
        ws.column_dimensions['B'].width = 18
        ws.column_dimensions['C'].width = 14
        ws.column_dimensions['D'].width = 12
        ws.freeze_panes = 'A5'

    # ── Track record (BLS vs in-house estimate) ─────────────────────
    track = (nowcast_data or {}).get('payroll_track_full') or []
    ur_track = (nowcast_data or {}).get('unrate_track_full') or []

    if track:
        ws = wb.create_sheet('Payroll Track Record') if not first else wb.active
        if first:
            ws.title = 'Payroll Track Record'
            first = False
        ws.cell(row=1, column=1, value='Monthly Payroll Change — BLS Actual vs Bridge-Model Estimate').font = Font(bold=True, size=13)
        ws.cell(row=2, column=1, value='Units: thousands of jobs').font = Font(italic=True, size=9, color='6B7280')
        for col, h in enumerate(['Month', 'BLS Actual', 'Estimate', 'Error'], 1):
            c = ws.cell(row=4, column=col, value=h)
            c.font = header_font
            c.fill = header_fill
            c.alignment = Alignment(horizontal='center')
            c.border = box
        for i, r in enumerate(reversed(track)):
            row = 5 + i
            ws.cell(row=row, column=1, value=r.get('month'))
            ws.cell(row=row, column=2, value=r.get('actual_change')).number_format = '#,##0.0;[Red]-#,##0.0'
            ws.cell(row=row, column=3, value=r.get('estimate_change')).number_format = '#,##0.0;[Red]-#,##0.0'
            ws.cell(row=row, column=4, value=r.get('error')).number_format = '#,##0.0;[Red]-#,##0.0'
            for col in range(1, 5):
                ws.cell(row=row, column=col).border = box
                ws.cell(row=row, column=col).alignment = Alignment(horizontal='center')
        for col in 'ABCD':
            ws.column_dimensions[col].width = 14
        ws.freeze_panes = 'A5'

    if ur_track:
        ws = wb.create_sheet('Unemployment Track Record') if not first else wb.active
        if first:
            ws.title = 'Unemployment Track Record'
            first = False
        ws.cell(row=1, column=1, value='Monthly Δ Unemployment Rate — BLS Actual vs Bridge-Model Estimate').font = Font(bold=True, size=13)
        ws.cell(row=2, column=1, value='Units: percentage points').font = Font(italic=True, size=9, color='6B7280')
        for col, h in enumerate(['Month', 'BLS Actual', 'Estimate', 'Error'], 1):
            c = ws.cell(row=4, column=col, value=h)
            c.font = header_font
            c.fill = header_fill
            c.alignment = Alignment(horizontal='center')
            c.border = box
        for i, r in enumerate(reversed(ur_track)):
            row = 5 + i
            ws.cell(row=row, column=1, value=r.get('month'))
            ws.cell(row=row, column=2, value=r.get('actual_change')).number_format = '0.00;[Red]-0.00'
            ws.cell(row=row, column=3, value=r.get('estimate_change')).number_format = '0.00;[Red]-0.00'
            ws.cell(row=row, column=4, value=r.get('error')).number_format = '0.00;[Red]-0.00'
            for col in range(1, 5):
                ws.cell(row=row, column=col).border = box
                ws.cell(row=row, column=col).alignment = Alignment(horizontal='center')
        for col in 'ABCD':
            ws.column_dimensions[col].width = 14
        ws.freeze_panes = 'A5'

    if first:
        ws = wb.active
        ws.title = 'No Data'
        ws.cell(row=1, column=1, value='No labor-market data available.')

    output = BytesIO()
    wb.save(output)
    output.seek(0)
    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'us_labor_market_{today}.xlsx',
    )


@api_bp.route('/forecasts/export')
def export_forecasts_excel():
    """Generate Excel file with commodity forecast + historical data."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    data = get_forecast_data()
    groups = data.get('groups', {})
    time_ctx = data.get('time_context', {})
    labels = time_ctx.get('labels', [])
    label_types = time_ctx.get('label_types', [])
    year_end_labels = time_ctx.get('year_end_labels', [time_ctx.get('year_end_label', 'FY Avg')])
    fy_keys = ['FY'] + [f'FY{i+2}' for i in range(len(year_end_labels) - 1)]
    # Per-group scenario config — extracted per group below

    # Styles
    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    section_font = Font(bold=True, color='FFFFFF', size=11)
    section_fill = PatternFill(start_color='374151', end_color='374151', fill_type='solid')
    forecast_fill = PatternFill(start_color='EFF6FF', end_color='EFF6FF', fill_type='solid')
    current_fill = PatternFill(start_color='FEF3C7', end_color='FEF3C7', fill_type='solid')
    num_fmt = '#,##0.00'
    thin_border = Border(
        left=Side(style='thin', color='D1D5DB'),
        right=Side(style='thin', color='D1D5DB'),
        top=Side(style='thin', color='D1D5DB'),
        bottom=Side(style='thin', color='D1D5DB'),
    )

    wb = Workbook()
    first_sheet = True

    for group_name in ['Oil & Gas', 'Agriculture', 'Metals']:
        group = groups.get(group_name)
        if not group:
            continue

        # Per-group scenario config
        scenario_order = group.get('scenario_order', ['Actual'])
        scenario_weights = group.get('scenario_weights', {})
        scenario_labels = group.get('scenario_labels', {})
        commodities = group.get('commodities', {})

        for comm_name, comm_data in commodities.items():
            # Create a sheet per commodity
            if first_sheet:
                ws = wb.active
                ws.title = comm_name[:31]
                first_sheet = False
            else:
                ws = wb.create_sheet(comm_name[:31])

            unit = comm_data.get('unit', '')
            scenarios = comm_data.get('scenarios', {})
            historical = comm_data.get('historical', [])
            latest = comm_data.get('latest_close')

            row = 1

            # ── Title ──
            ws.cell(row=row, column=1, value=f'{comm_name} — {unit}')
            ws.cell(row=row, column=1).font = Font(bold=True, size=14)
            row += 1
            ws.cell(row=row, column=1, value=f'Group: {group_name}')
            row += 1
            if latest:
                ws.cell(row=row, column=1, value=f'Latest Close: {latest} {unit}')
            row += 1
            ws.cell(row=row, column=1, value=f'As of: {time_ctx.get("today", "")}')
            row += 2

            # ── Scenario Forecast Table ──
            ws.cell(row=row, column=1, value='SCENARIO FORECASTS')
            ws.cell(row=row, column=1).font = section_font
            ws.cell(row=row, column=1).fill = section_fill
            total_cols = len(labels) + len(year_end_labels) + 1
            for ci in range(2, total_cols + 1):
                ws.cell(row=row, column=ci).fill = section_fill
            row += 1

            # Header row
            fc_headers = ['Scenario'] + labels + year_end_labels
            for ci, h in enumerate(fc_headers, 1):
                cell = ws.cell(row=row, column=ci, value=h)
                cell.font = header_font
                cell.fill = header_fill
                cell.alignment = Alignment(horizontal='center')
                cell.border = thin_border
            row += 1

            # Data rows
            for sc in scenario_order:
                sc_data = scenarios.get(sc)
                if not sc_data:
                    continue
                ws.cell(row=row, column=1, value=sc).border = thin_border
                weight = scenario_weights.get(sc)
                if weight:
                    ws.cell(row=row, column=1, value=f'{sc} ({weight*100:.0f}%)')
                ws.cell(row=row, column=1).border = thin_border

                for ci, lbl in enumerate(labels, 2):
                    val = sc_data.get(lbl)
                    cell = ws.cell(row=row, column=ci, value=val)
                    cell.number_format = num_fmt
                    cell.alignment = Alignment(horizontal='center')
                    cell.border = thin_border
                    lt = label_types[ci - 2] if (ci - 2) < len(label_types) else ''
                    if lt == 'forecast':
                        cell.fill = forecast_fill
                    elif lt == 'current_q':
                        cell.fill = current_fill

                # FY columns (FY, FY2, ...)
                for fi, fy_key in enumerate(fy_keys):
                    fy_val = sc_data.get(fy_key)
                    cell = ws.cell(row=row, column=len(labels) + 2 + fi, value=fy_val)
                    cell.number_format = num_fmt
                    cell.alignment = Alignment(horizontal='center')
                    cell.border = thin_border
                row += 1

            row += 1

            # ── Scenario Descriptions ──
            for sc in scenario_order:
                if sc == 'Actual':
                    continue
                desc = scenario_labels.get(sc, '')
                w = scenario_weights.get(sc)
                w_str = f' ({w*100:.0f}%)' if w else ''
                ws.cell(row=row, column=1, value=f'{sc}{w_str}: {desc}')
                ws.cell(row=row, column=1).font = Font(italic=True, size=9, color='6B7280')
                row += 1

            row += 2

            # ── Historical Quarterly Data ──
            if historical:
                ws.cell(row=row, column=1, value='HISTORICAL QUARTERLY AVERAGES')
                ws.cell(row=row, column=1).font = section_font
                ws.cell(row=row, column=1).fill = section_fill
                for ci in range(2, 4):
                    ws.cell(row=row, column=ci).fill = section_fill
                row += 1

                hist_headers = ['Period', f'Avg Price ({unit})']
                for ci, h in enumerate(hist_headers, 1):
                    cell = ws.cell(row=row, column=ci, value=h)
                    cell.font = header_font
                    cell.fill = header_fill
                    cell.alignment = Alignment(horizontal='center')
                    cell.border = thin_border
                row += 1

                # Reverse so most recent is first
                for rec in reversed(historical):
                    ws.cell(row=row, column=1, value=rec['label']).border = thin_border
                    cell = ws.cell(row=row, column=2, value=rec['avg_price'])
                    cell.number_format = num_fmt
                    cell.alignment = Alignment(horizontal='center')
                    cell.border = thin_border
                    row += 1

            # Auto-width columns
            for col in ws.columns:
                max_len = 0
                col_letter = col[0].column_letter
                for cell in col:
                    try:
                        if cell.value:
                            max_len = max(max_len, len(str(cell.value)))
                    except Exception:
                        pass
                ws.column_dimensions[col_letter].width = min(max_len + 3, 30)

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'parramacro_commodity_forecasts_{today}.xlsx'
    )


# ── Power BI flat-table endpoints ─────────────────────────────────────────

def _build_powerbi_tables(data):
    """Flatten nested forecast data into Power BI star-schema tables."""
    groups = data.get('groups', {})
    time_ctx = data.get('time_context', {})
    meta = data.get('meta', {})
    labels = time_ctx.get('labels', [])
    label_types = time_ctx.get('label_types', [])
    year_end_labels = time_ctx.get('year_end_labels', [])
    fy_keys = ['FY'] + [f'FY{i+2}' for i in range(len(year_end_labels) - 1)]

    fact_prices = []
    dim_scenarios = []
    dim_commodities = []
    seen_scenarios = set()

    for group_name, group in groups.items():
        scenario_weights = group.get('scenario_weights', {})
        scenario_labels = group.get('scenario_labels', {})
        scenario_colors = group.get('scenario_colors', {})
        scenario_order = group.get('scenario_order', [])
        group_colors = group.get('colors', {})

        # Build dim_scenarios for this group
        for idx, sc in enumerate(scenario_order):
            key = (group_name, sc)
            if key not in seen_scenarios:
                seen_scenarios.add(key)
                dim_scenarios.append({
                    'Group': group_name,
                    'Scenario': sc,
                    'Weight': scenario_weights.get(sc),
                    'Description': scenario_labels.get(sc, ''),
                    'Color_Hex': scenario_colors.get(sc, ''),
                    'Sort_Order': idx,
                })

        for comm_name, info in group.get('commodities', {}).items():
            # dim_commodities
            dim_commodities.append({
                'Commodity': comm_name,
                'Group': group_name,
                'Unit': info.get('unit', ''),
                'Ticker': info.get('ticker', ''),
                'Latest_Close': info.get('latest_close'),
                'Color_Hex': group_colors.get(comm_name, ''),
            })

            # Historical rows → fact_prices (scenario = "Actual")
            for h in info.get('historical', []):
                year_val = h.get('year')
                quarter_val = h.get('quarter')
                fact_prices.append({
                    'Commodity': comm_name,
                    'Group': group_name,
                    'Scenario': 'Actual',
                    'Period': h.get('label', ''),
                    'Period_Type': 'historical',
                    'Year': year_val,
                    'Quarter': quarter_val,
                    'Price': h.get('avg_price'),
                    'Is_FY': False,
                })

            # Forecast rows → fact_prices (all scenarios)
            scenarios = info.get('scenarios', {})
            for sc_name, sc_data in scenarios.items():
                # Quarter-level rows
                for i, lbl in enumerate(labels):
                    price = sc_data.get(lbl)
                    if price is None:
                        continue
                    lt = label_types[i] if i < len(label_types) else 'forecast'
                    # Parse year/quarter from label
                    yr, qtr = _parse_period_label(lbl, time_ctx)
                    fact_prices.append({
                        'Commodity': comm_name,
                        'Group': group_name,
                        'Scenario': sc_name,
                        'Period': lbl,
                        'Period_Type': lt,
                        'Year': yr,
                        'Quarter': qtr,
                        'Price': price,
                        'Is_FY': False,
                    })

                # FY rows
                for fi, fy_key in enumerate(fy_keys):
                    fy_val = sc_data.get(fy_key)
                    if fy_val is None:
                        continue
                    fy_label = year_end_labels[fi] if fi < len(year_end_labels) else fy_key
                    # Extract year from "FY 2026"
                    fy_year = None
                    try:
                        fy_year = int(fy_label.split()[-1])
                    except (ValueError, IndexError):
                        pass
                    fact_prices.append({
                        'Commodity': comm_name,
                        'Group': group_name,
                        'Scenario': sc_name,
                        'Period': fy_label,
                        'Period_Type': 'fy',
                        'Year': fy_year,
                        'Quarter': None,
                        'Price': fy_val,
                        'Is_FY': True,
                    })

    return {
        'fact_prices': fact_prices,
        'dim_scenarios': dim_scenarios,
        'dim_commodities': dim_commodities,
        'meta': {
            'source': meta.get('source', 'ParraMacro'),
            'last_updated': meta.get('last_updated', ''),
            'method': meta.get('method', ''),
            'commodities_count': meta.get('commodities_count', 0),
            'fact_rows': len(fact_prices),
            'forecast_labels': labels,
            'year_end_labels': year_end_labels,
        },
    }


def _parse_period_label(lbl, time_ctx):
    """Extract (year, quarter) from labels like 'Q1*', 'Q2', \"Q1'27\", '2024 Q3'."""
    forecast_year = time_ctx.get('year', datetime.utcnow().year)
    # Historical: "2024 Q3"
    if ' Q' in lbl:
        parts = lbl.split(' Q')
        return int(parts[0]), int(parts[1])
    # Next-year shorthand: "Q1'27"
    if "'" in lbl:
        q_part = lbl.split("'")
        qtr = int(q_part[0].replace('Q', ''))
        yr = 2000 + int(q_part[1])
        return yr, qtr
    # Current year: "Q1*", "Q2", "Q3", "Q4"
    clean = lbl.replace('*', '').replace('Q', '')
    try:
        return forecast_year, int(clean)
    except ValueError:
        return None, None


@api_bp.route('/forecasts/powerbi')
def get_forecasts_powerbi():
    """Return flat Power BI-optimized tables (fact + dimensions) as JSON."""
    data = get_forecast_data()
    if not data:
        return jsonify({'error': 'Forecast data unavailable'}), 503
    return jsonify(_build_powerbi_tables(data))


@api_bp.route('/forecasts/powerbi/export')
def export_forecasts_powerbi_excel():
    """Generate flat Power BI-optimized Excel with Fact_Prices, Dim_Scenarios, Dim_Commodities sheets."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    data = get_forecast_data()
    if not data:
        return jsonify({'error': 'Forecast data unavailable'}), 503

    tables = _build_powerbi_tables(data)
    wb = Workbook()

    header_font = Font(bold=True, size=11, color='FFFFFF')
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    thin_border = Border(
        left=Side(style='thin', color='D1D5DB'),
        right=Side(style='thin', color='D1D5DB'),
        top=Side(style='thin', color='D1D5DB'),
        bottom=Side(style='thin', color='D1D5DB'),
    )
    num_fmt = '#,##0.00'

    # ── Sheet 1: Fact_Prices ──
    ws = wb.active
    ws.title = 'Fact_Prices'
    fact_cols = ['Commodity', 'Group', 'Scenario', 'Period', 'Period_Type', 'Year', 'Quarter', 'Price', 'Is_FY']
    for ci, col_name in enumerate(fact_cols, 1):
        cell = ws.cell(row=1, column=ci, value=col_name)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')
        cell.border = thin_border

    for ri, row_data in enumerate(tables['fact_prices'], 2):
        for ci, col_name in enumerate(fact_cols, 1):
            val = row_data.get(col_name)
            cell = ws.cell(row=ri, column=ci, value=val)
            cell.border = thin_border
            if col_name == 'Price' and val is not None:
                cell.number_format = num_fmt
                cell.alignment = Alignment(horizontal='right')

    # ── Sheet 2: Dim_Scenarios ──
    ws2 = wb.create_sheet('Dim_Scenarios')
    scen_cols = ['Group', 'Scenario', 'Weight', 'Description', 'Color_Hex', 'Sort_Order']
    for ci, col_name in enumerate(scen_cols, 1):
        cell = ws2.cell(row=1, column=ci, value=col_name)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')
        cell.border = thin_border

    for ri, row_data in enumerate(tables['dim_scenarios'], 2):
        for ci, col_name in enumerate(scen_cols, 1):
            val = row_data.get(col_name)
            cell = ws2.cell(row=ri, column=ci, value=val)
            cell.border = thin_border

    # ── Sheet 3: Dim_Commodities ──
    ws3 = wb.create_sheet('Dim_Commodities')
    comm_cols = ['Commodity', 'Group', 'Unit', 'Ticker', 'Latest_Close', 'Color_Hex']
    for ci, col_name in enumerate(comm_cols, 1):
        cell = ws3.cell(row=1, column=ci, value=col_name)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')
        cell.border = thin_border

    for ri, row_data in enumerate(tables['dim_commodities'], 2):
        for ci, col_name in enumerate(comm_cols, 1):
            val = row_data.get(col_name)
            cell = ws3.cell(row=ri, column=ci, value=val)
            cell.border = thin_border
            if col_name == 'Latest_Close' and val is not None:
                cell.number_format = num_fmt

    # Auto-width all sheets
    for sheet in wb.worksheets:
        for col in sheet.columns:
            max_len = 0
            col_letter = col[0].column_letter
            for cell in col:
                try:
                    if cell.value:
                        max_len = max(max_len, len(str(cell.value)))
                except Exception:
                    pass
            sheet.column_dimensions[col_letter].width = min(max_len + 3, 50)

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'parramacro_powerbi_commodities_{today}.xlsx'
    )


@api_bp.route('/weo/<indicator>')
def get_weo(indicator):
    """Return IMF WEO data for the given indicator (cached 24 hours)."""
    data = get_weo_data(indicator)
    return jsonify(data)


@api_bp.route('/weo/<indicator>/export')
def export_weo_excel(indicator):
    """Generate Excel file with WEO indicator data."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    data = get_weo_data(indicator)
    countries = data.get('countries', {})
    years = data.get('years', [])
    forecast_start = data.get('forecast_start_year')
    meta = data.get('meta', {})

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    forecast_fill = PatternFill(start_color='EFF6FF', end_color='EFF6FF', fill_type='solid')
    thin_border = Border(
        left=Side(style='thin', color='D1D5DB'),
        right=Side(style='thin', color='D1D5DB'),
        top=Side(style='thin', color='D1D5DB'),
        bottom=Side(style='thin', color='D1D5DB'),
    )

    wb = Workbook()
    ws = wb.active
    ws.title = meta.get('indicator_name', indicator)[:31]

    # Title
    ws.cell(row=1, column=1, value=meta.get('indicator_name', indicator))
    ws.cell(row=1, column=1).font = Font(bold=True, size=13)
    ws.cell(row=2, column=1, value=meta.get('source', 'IMF WEO'))
    ws.cell(row=2, column=1).font = Font(italic=True, size=9, color='6B7280')

    # Headers
    headers = ['Country', 'ISO3'] + [str(y) for y in years]
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=4, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')
        cell.border = thin_border
        if forecast_start and col > 2:
            yr = years[col - 3]
            if yr >= forecast_start:
                cell.fill = PatternFill(start_color='374151', end_color='374151', fill_type='solid')

    # Data rows sorted by country name
    sorted_countries = sorted(countries.items(), key=lambda x: x[1].get('name', x[0]))
    for row_idx, (iso, cdata) in enumerate(sorted_countries, 5):
        ws.cell(row=row_idx, column=1, value=cdata.get('name', iso)).border = thin_border
        ws.cell(row=row_idx, column=2, value=iso).border = thin_border
        for i, yr in enumerate(years):
            val = cdata['values'].get(str(yr))
            cell = ws.cell(row=row_idx, column=3 + i, value=val)
            cell.number_format = '0.00'
            cell.alignment = Alignment(horizontal='center')
            cell.border = thin_border
            if forecast_start and yr >= forecast_start and val is not None:
                cell.fill = forecast_fill

    # Auto-width
    ws.column_dimensions['A'].width = 24
    ws.column_dimensions['B'].width = 8
    for i in range(len(years)):
        col_letter = ws.cell(row=4, column=3 + i).column_letter
        ws.column_dimensions[col_letter].width = 10
    ws.freeze_panes = 'C5'

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'weo_{indicator}_{today}.xlsx'
    )


@api_bp.route('/wb/<path:indicator>')
def get_world_bank(indicator):
    """Return World Bank data for the given indicator (cached 24 hours)."""
    data = get_wb_data(indicator)
    return jsonify(data)


@api_bp.route('/em-vulnerability')
def get_em_vulnerability():
    """Return EM external vulnerability bubble-chart dataset (cached 24 hours)."""
    data = get_em_vulnerability_data()
    return jsonify(data)


@api_bp.route('/em-vulnerability/country/<iso3>')
def em_country_detail(iso3):
    """Return the full EM Vulnerability record for one ISO-3 code so the
    underlying data can be verified directly (e.g. Argentina's reserves).
    """
    data = get_em_vulnerability_data()
    countries = data.get('countries', {})
    iso = iso3.upper()
    if iso not in countries:
        return jsonify({'error': f'{iso} not in dataset',
                        'available_sample': sorted(list(countries.keys()))[:20]}), 404
    return jsonify(countries[iso])


@api_bp.route('/em-vulnerability/missing')
def list_em_missing_st_debt():
    """Return which EMs are currently missing ST-debt data, grouped by
    whether they'd drop into the default Top 40 view. Drives the targeted
    data-source hunt for the holdouts.
    """
    data = get_em_vulnerability_data()
    countries = data.get('countries', {})
    missing_em = []
    missing_non_em = []
    for iso, r in countries.items():
        if r.get('reserves_to_st_debt_pct') is not None:
            continue
        row = {
            'iso3': iso,
            'name': r.get('name'),
            'gdp_usd': r.get('gdp_usd'),
            'em_rank': r.get('em_rank'),
            'gdp_rank': r.get('gdp_rank'),
            'basic_balance_pct_gdp': r.get('basic_balance_pct_gdp'),
            'reserves_usd': r.get('reserves_usd'),
            'reserves_source': r.get('reserves_source'),
            'st_debt_usd': r.get('st_debt_usd'),
            'st_debt_year': r.get('st_debt_year'),
            'st_debt_source': r.get('st_debt_source'),
        }
        if r.get('is_em'):
            missing_em.append(row)
        else:
            missing_non_em.append(row)
    missing_em.sort(key=lambda x: -(x.get('gdp_usd') or 0))
    missing_non_em.sort(key=lambda x: -(x.get('gdp_usd') or 0))
    return jsonify({
        'missing_em_count': len(missing_em),
        'missing_em': missing_em,
        'missing_non_em_count': len(missing_non_em),
        'missing_non_em_sample': missing_non_em[:20],
    })


@api_bp.route('/em-vulnerability/diagnose')
def diagnose_em_vulnerability():
    """Temporary diagnostic — probes WB API for the right QEDS source + indicator.

    Run this on prod (where api.worldbank.org is reachable) and paste the
    output; the dev sandbox is behind an allowlist that blocks WB, so this
    has to execute server-side. Remove once the right (source, indicator)
    pair is confirmed.
    """
    import requests

    result = {
        'step1_sources': None,
        'step2_indicators_with_short': {},
        'step3_chile_sample': {},
    }

    # Step 1: list all sources, look for anything with "Debt" or "QEDS".
    try:
        r = requests.get(
            'https://api.worldbank.org/v2/sources?format=json&per_page=100',
            timeout=30,
        )
        r.raise_for_status()
        doc = r.json()
        sources = doc[1] if isinstance(doc, list) and len(doc) > 1 else []
        result['step1_sources'] = [
            {'id': s.get('id'), 'name': s.get('name'), 'code': s.get('code')}
            for s in sources
            if 'debt' in (s.get('name', '') or '').lower()
            or 'qeds' in (s.get('name', '') or '').lower()
        ]
    except Exception as e:
        result['step1_sources'] = {'error': str(e)}

    # Step 2: for candidate source IDs, list short-term debt indicators.
    # Source 22 (QEDS SDDS) has many granular breakdowns; narrow to the ones
    # that look like the "all sectors, all instruments" aggregate.
    # Added source 54 = JEDH (Joint External Debt Hub) which combines
    # SDDS/GDDS/BIS/OECD and likely carries the cleanest aggregate.
    for source_id in ('6', '22', '23', '54', '81'):
        try:
            r = requests.get(
                f'https://api.worldbank.org/v2/sources/{source_id}/indicators'
                f'?format=json&per_page=5000',
                timeout=60,
            )
            r.raise_for_status()
            doc = r.json()
            indicators = doc[1] if isinstance(doc, list) and len(doc) > 1 else []
            # Only the aggregates: "All Sectors" + "Short-term" + (all
            # instruments OR no sub-qualifier). Exclude per-instrument
            # (Currency, Loans, Debt Securities, Trade) and per-sector
            # (Public, Private) breakdowns.
            aggregate_matches = []
            for i in indicators:
                if not isinstance(i, dict):
                    continue
                name = (i.get('name', '') or '').lower()
                if 'short-term' not in name:
                    continue
                if 'all sectors' not in name:
                    continue
                # Avoid partial-instrument or sector-specific ones
                skips = ['currency', 'loan', 'trade credit', 'debt securities',
                         'public sector', 'private sector', 'central bank',
                         'deposit-taking', 'beginning', 'market value',
                         'nominal value', 'diff.', 'other sector']
                if any(s in name for s in skips):
                    continue
                aggregate_matches.append({
                    'id': i.get('id'), 'name': i.get('name', '')[:120],
                })
            result['step2_indicators_with_short'][source_id] = aggregate_matches[:20]
        except Exception as e:
            result['step2_indicators_with_short'][source_id] = {'error': str(e)}

    # Step 3: probe the aggregate "all sectors, short-term, all instruments"
    # across QEDS SDDS, QEDS GDDS, and JEDH. For each, report how many
    # records have *non-null values* for each of the stranded EMs and the
    # most recent period+value found.
    result['step3_chile_sample'] = {}
    STRANDED_EMS = ['ARE', 'QAT', 'GTM', 'IRN', 'ISR', 'KWT', 'BHR', 'OMN',
                    'CHL', 'LBN', 'LBY']
    for source_id, ind in (
        # QEDS SDDS — correct aggregate
        ('22', 'DT.DOD.DSTC.CD.US'),
        # QEDS GDDS — correct aggregate
        ('23', 'DT.DOD.DECT.CD.ST.US'),
        # JEDH — try both known aggregates + WDI code
        ('54', 'DT.DOD.DSTC.CD'),
        ('54', 'DT.DOD.DSTC.CD.US'),
        ('54', 'DT.DOD.DECT.CD.ST.US'),
        # IDS DSSI — last resort for low-income / small-state EMs
        ('81', 'DT.DOD.DSTC.CD'),
        # QEDS SDDS granular (debt securities only) as partial fallback
        ('22', 'DT.DOD.DECT.CD.ST.TD.NV.US'),
    ):
        try:
            r = requests.get(
                f'https://api.worldbank.org/v2/country/all/indicator/{ind}'
                f'?format=json&mrv=20&source={source_id}&per_page=20000',
                timeout=60,
            )
            doc = r.json() if r.ok else None
            records = doc[1] if isinstance(doc, list) and len(doc) > 1 and doc[1] else []
            # Count records with a non-null value
            populated = [rec for rec in records
                         if isinstance(rec, dict) and rec.get('value') is not None]
            populated_isos = {
                (rec.get('country') or {}).get('id') for rec in populated
            }
            per_country = {}
            for iso in STRANDED_EMS:
                iso_records = [rec for rec in populated
                               if (rec.get('country') or {}).get('id') == iso]
                if iso_records:
                    # Most recent period+value
                    latest = sorted(iso_records,
                                    key=lambda r: r.get('date', ''),
                                    reverse=True)[0]
                    per_country[iso] = {
                        'period': latest.get('date'),
                        'value': latest.get('value'),
                    }
                else:
                    per_country[iso] = None
            result['step3_chile_sample'][f'{source_id}/{ind}'] = {
                'http': r.status_code,
                'total_records': len(records),
                'populated_records': len(populated),
                'unique_populated_isos': len(populated_isos),
                'populated_iso_sample': sorted(iso for iso in populated_isos if iso)[:20],
                'stranded_em_coverage': per_country,
            }
        except Exception as e:
            result['step3_chile_sample'][f'{source_id}/{ind}'] = {'error': str(e)}

    # Step 4: Enumerate IMF datasets on DBnomics for external debt.
    # Source 54 (JEDH) may or may not cover the stranded EMs — if not, a
    # direct IMF external debt dataset might.
    result['step4_dbnomics_imf'] = {}
    try:
        r = requests.get(
            'https://api.db.nomics.world/v22/providers/IMF',
            timeout=30,
        )
        if r.ok:
            doc = r.json()
            ds_list = (doc.get('category_tree') or [])
            flat = []
            def _walk(nodes):
                for n in nodes or []:
                    if n.get('code'):
                        flat.append((n.get('code'), n.get('name', '')))
                    _walk(n.get('children') or [])
            _walk(ds_list)
            debt_like = [(c, n) for c, n in flat
                         if 'debt' in (n or '').lower()
                         or 'sdds' in (n or '').lower()
                         or 'external' in (n or '').lower()]
            result['step4_dbnomics_imf']['imf_datasets_debt_related'] = debt_like[:30]
    except Exception as e:
        result['step4_dbnomics_imf']['enumerate_error'] = str(e)

    return jsonify(result)


@api_bp.route('/em-vulnerability/export')
def export_em_vulnerability_excel():
    """Generate Excel file with EM external vulnerability metrics.

    Two sheets:
      1. "Bubble Chart" — clean X / Y / Size / Label layout with an
         embedded Excel bubble chart already configured. Users can re-create
         or restyle the chart natively without touching column references.
      2. "Full Metrics" — all per-country fields including data-source
         provenance for the current account series.
    """
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
    from openpyxl.chart import BubbleChart, Reference, Series
    from openpyxl.chart.label import DataLabelList
    from openpyxl.chart.series import SeriesLabel
    from openpyxl.chart.data_source import StrRef
    from openpyxl.chart.shapes import GraphicalProperties

    data = get_em_vulnerability_data()
    countries = data.get('countries', {})
    meta = data.get('meta', {})

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    em_fill = PatternFill(start_color='FEE2E2', end_color='FEE2E2', fill_type='solid')
    thin_border = Border(
        left=Side(style='thin', color='D1D5DB'),
        right=Side(style='thin', color='D1D5DB'),
        top=Side(style='thin', color='D1D5DB'),
        bottom=Side(style='thin', color='D1D5DB'),
    )

    # Curated default view — mirror exactly what the website plots by
    # default: the Top-EM set from default_em_countries (GCC creditors,
    # euro-area members, Ukraine, Iraq, Algeria, etc. already filtered out
    # upstream), each with a plottable basic balance AND ratio.
    VISUAL_MAX_RATIO = 1500  # same clip the web chart uses

    default_isos = data.get('default_em_countries') or []
    chart_rows = [
        countries[iso] for iso in default_isos
        if iso in countries
        and countries[iso].get('basic_balance_pct_gdp') is not None
        and countries[iso].get('reserves_to_st_debt_pct') is not None
    ]
    # Largest exposure first so big bubbles draw behind small ones.
    chart_rows.sort(key=lambda r: -(r.get('gdp_usd') or 0))

    wb = Workbook()

    # ── Sheet 1: Bubble Chart (chart-data layout + embedded chart) ──────────
    chart_ws = wb.active
    chart_ws.title = 'Bubble Chart'

    chart_ws.cell(row=1, column=1, value='EM External Vulnerability — Bubble Chart')
    chart_ws.cell(row=1, column=1).font = Font(bold=True, size=13)
    chart_ws.cell(row=2, column=1, value=meta.get('source', 'World Bank'))
    chart_ws.cell(row=2, column=1).font = Font(italic=True, size=9, color='6B7280')
    chart_ws.cell(
        row=3, column=1,
        value=(
            'Default Top-EM view.  X = Reserves / Short-Term External Debt '
            f'(%, clipped at {VISUAL_MAX_RATIO}%)  ·  Y = Basic Balance '
            '(Current Account + Net FDI, % GDP)  ·  Bubble size = Nominal GDP '
            '($B).  Full universe (incl. excluded outliers) on the '
            '"Full Metrics" sheet.'
        ),
    )
    chart_ws.cell(row=3, column=1).font = Font(italic=True, size=9, color='6B7280')

    chart_headers = [
        'Country', 'ISO3',
        'X · Reserves / ST Debt (%, clipped)',
        'Y · Basic Balance (% GDP)',
        'Size · GDP ($B)',
        'Raw Ratio (%)', 'Reserves Period',
    ]
    HEADER_ROW = 5
    for col, h in enumerate(chart_headers, 1):
        cell = chart_ws.cell(row=HEADER_ROW, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center', wrap_text=True)
        cell.border = thin_border

    DATA_START = HEADER_ROW + 1
    for i, r in enumerate(chart_rows):
        row = DATA_START + i
        raw_ratio = r.get('reserves_to_st_debt_pct')
        x_plot = min(raw_ratio, VISUAL_MAX_RATIO) if raw_ratio is not None else None
        values = [
            r.get('name', ''),
            r.get('iso3', ''),
            x_plot,                             # X — clipped for the chart axis
            r.get('basic_balance_pct_gdp'),     # Y
            (r.get('gdp_usd') or 0) / 1e9,      # Size in $B for legibility
            raw_ratio,                          # unclipped, for reference
            r.get('reserves_period', ''),
        ]
        for col, v in enumerate(values, 1):
            cell = chart_ws.cell(row=row, column=col, value=v)
            cell.border = thin_border
            if col in (3, 4, 6):
                cell.number_format = '0.00'
                cell.alignment = Alignment(horizontal='right')
            elif col == 5:
                cell.number_format = '#,##0'
                cell.alignment = Alignment(horizontal='right')
            elif col == 7:
                cell.alignment = Alignment(horizontal='center')

    chart_ws.column_dimensions['A'].width = 26
    chart_ws.column_dimensions['B'].width = 7
    chart_ws.column_dimensions['C'].width = 20
    chart_ws.column_dimensions['D'].width = 18
    chart_ws.column_dimensions['E'].width = 14
    chart_ws.column_dimensions['F'].width = 13
    chart_ws.column_dimensions['G'].width = 15
    chart_ws.row_dimensions[HEADER_ROW].height = 32
    chart_ws.freeze_panes = f'A{DATA_START}'

    # ── Embedded bubble chart ─────────────────────────────────────────────
    # One single-point series per country so every bubble can carry its ISO3
    # label (openpyxl has no way to attach free-text point labels otherwise);
    # all share one EM colour so they still read as a single group. The X
    # axis is capped at the same 1500% clip so a couple of extreme ratios
    # can't compress every normal bubble against the left edge.
    if chart_rows:
        bubble = BubbleChart()
        bubble.style = 18
        bubble.title = 'EM External Vulnerability'
        bubble.x_axis.title = 'Foreign Reserves / Short-Term External Debt (%)'
        bubble.y_axis.title = 'Basic Balance (Current Account + Net FDI, % GDP)'
        bubble.x_axis.delete = False
        bubble.y_axis.delete = False
        bubble.x_axis.scaling.min = 0
        bubble.x_axis.scaling.max = VISUAL_MAX_RATIO
        bubble.height = 15
        bubble.width = 26
        bubble.legend = None  # 1 series/country would make a 40-row legend

        sheet = chart_ws.title
        for i in range(len(chart_rows)):
            row = DATA_START + i
            ser = Series(
                values=Reference(chart_ws, min_col=4, min_row=row, max_row=row),
                xvalues=Reference(chart_ws, min_col=3, min_row=row, max_row=row),
                zvalues=Reference(chart_ws, min_col=5, min_row=row, max_row=row),
            )
            # Series name → the ISO3 cell, which is what showSerName renders
            # as the on-bubble label.
            ser.tx = SeriesLabel(strRef=StrRef(f"'{sheet}'!$B${row}"))
            gp = GraphicalProperties()
            gp.solidFill = '2563EB'
            ser.graphicalProperties = gp
            dl = DataLabelList()
            dl.showSerName = True
            dl.showVal = False
            dl.showCatName = False
            dl.showBubbleSize = False
            dl.showLegendKey = False
            dl.showPercent = False
            ser.dLbls = dl
            bubble.series.append(ser)

        # Anchor the chart to the right of the data, top-aligned with headers.
        chart_ws.add_chart(bubble, 'I5')

    # ── Sheet 2: Full Metrics (everything we have) ────────────────────────
    ws = wb.create_sheet(title='Full Metrics')

    ws.cell(row=1, column=1, value='EM External Vulnerability — Full Metrics')
    ws.cell(row=1, column=1).font = Font(bold=True, size=13)
    ws.cell(row=2, column=1, value=meta.get('source', 'World Bank'))
    ws.cell(row=2, column=1).font = Font(italic=True, size=9, color='6B7280')

    headers = [
        'Country', 'ISO3', 'EM', 'As-Of Year',
        'GDP (USD)', 'GDP Source', 'GDP Year', 'GDP Rank', 'EM Rank',
        'Current Account (% GDP)', 'CA Source', 'CA Year',
        'FDI Net (% GDP)', 'Basic Balance (% GDP)',
        'Reserves (USD)', 'Reserves Source', 'Reserves Period',
        'Short-Term External Debt (USD)', 'ST Debt Year', 'ST Debt Source',
        'Reserves / ST Debt (%)',
    ]
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=4, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center', wrap_text=True)
        cell.border = thin_border
    ws.row_dimensions[4].height = 30

    sorted_rows = sorted(
        countries.values(),
        key=lambda r: (-(r.get('gdp_usd') or 0), r.get('name', '')),
    )
    for row_idx, r in enumerate(sorted_rows, 5):
        values = [
            r.get('name', ''),
            r.get('iso3', ''),
            'Yes' if r.get('is_em') else 'No',
            r.get('year', ''),
            r.get('gdp_usd'),
            r.get('gdp_source', ''),
            r.get('gdp_year', ''),
            r.get('gdp_rank'),
            r.get('em_rank'),
            r.get('ca_pct_gdp'),
            r.get('ca_source', ''),
            r.get('ca_year', ''),
            r.get('fdi_pct_gdp'),
            r.get('basic_balance_pct_gdp'),
            r.get('reserves_usd'),
            r.get('reserves_source', ''),
            r.get('reserves_period', ''),
            r.get('st_debt_usd'),
            r.get('st_debt_year', ''),
            r.get('st_debt_source', ''),
            r.get('reserves_to_st_debt_pct'),
        ]
        for col, v in enumerate(values, 1):
            cell = ws.cell(row=row_idx, column=col, value=v)
            cell.border = thin_border
            if col >= 4:
                cell.alignment = Alignment(horizontal='right')
                if col in (5, 15, 18):
                    cell.number_format = '#,##0'
                elif col in (10, 13, 14, 21):
                    cell.number_format = '0.00'

    ws.column_dimensions['A'].width = 28
    ws.column_dimensions['B'].width = 7
    ws.column_dimensions['C'].width = 5
    ws.column_dimensions['D'].width = 10
    ws.column_dimensions['F'].width = 18
    ws.column_dimensions['G'].width = 10
    ws.column_dimensions['K'].width = 18
    ws.column_dimensions['P'].width = 16
    ws.column_dimensions['Q'].width = 14
    ws.column_dimensions['S'].width = 10
    ws.column_dimensions['T'].width = 22
    for col_letter in ('E', 'H', 'I', 'J', 'L', 'M', 'N', 'O', 'R', 'U'):
        ws.column_dimensions[col_letter].width = 16
    ws.freeze_panes = 'A5'

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'em_external_vulnerability_{today}.xlsx'
    )


# ── EM Monthly Reserves database ───────────────────────────────────────────

@api_bp.route('/em-reserves')
def get_em_reserves():
    """Return the EM monthly reserves database (cached 24 hours).

    Hybrid source: IMF monthly reserves template (central-bank submissions)
    plus direct central-bank feeds for Brazil / Mexico / Türkiye. Values in
    USD billions, keyed by ISO-3, with a monthly ``series`` per country plus
    latest / MoM / YoY convenience fields.
    """
    data = get_em_reserves_data()
    return jsonify(data)


@api_bp.route('/em-reserves/refresh')
def refresh_em_reserves_route():
    """Force an immediate rebuild of the monthly reserves database and return
    a short summary (used to verify a fresh fetch on production)."""
    data = refresh_em_reserves()
    meta = data.get('meta', {})
    return jsonify({
        'ok': True,
        'country_count': meta.get('country_count'),
        'latest_period': meta.get('latest_period'),
        'direct_cb_countries': meta.get('direct_cb_countries'),
        'source': meta.get('source'),
    })


@api_bp.route('/em-reserves/export')
def export_em_reserves_excel():
    """Excel export of the EM monthly reserves database — the direct
    replacement for the old Haver-fed reserves table.

    One sheet: countries down the rows, months across the columns (most
    recent last), values in USD billions, with a Latest / MoM% / YoY% /
    Source block. Formatted so it can be pasted straight into the External
    Vulnerability workbook.
    """
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    data = get_em_reserves_data()
    countries = data.get('countries', {})
    meta = data.get('meta', {})
    all_periods = data.get('periods', [])
    order = data.get('order') or sorted(countries.keys())

    # Show the most recent 24 months of columns to keep the sheet legible;
    # the JSON API still carries the full retained history.
    months = all_periods[-24:]

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    latest_fill = PatternFill(start_color='DBEAFE', end_color='DBEAFE', fill_type='solid')
    thin = Side(style='thin', color='D1D5DB')
    border = Border(left=thin, right=thin, top=thin, bottom=thin)

    wb = Workbook()
    ws = wb.active
    ws.title = 'EM Monthly Reserves'

    ws.cell(row=1, column=1, value='EM Monthly International Reserves (USD billion)')
    ws.cell(row=1, column=1).font = Font(bold=True, size=13)
    ws.cell(row=2, column=1, value=meta.get('source', ''))
    ws.cell(row=2, column=1).font = Font(italic=True, size=9, color='6B7280')
    ws.cell(row=3, column=1,
            value=f"{meta.get('measure', '')} · latest month: {meta.get('latest_period', '—')}")
    ws.cell(row=3, column=1).font = Font(italic=True, size=9, color='6B7280')

    HEADER_ROW = 5
    fixed_headers = ['Country', 'ISO3']
    tail_headers = ['Latest', 'MoM %', 'YoY %', 'Source']
    headers = fixed_headers + list(months) + tail_headers
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=HEADER_ROW, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center', wrap_text=True)
        cell.border = border

    n_month_cols = len(months)
    for i, iso in enumerate(order):
        r = countries.get(iso)
        if not r:
            continue
        row = HEADER_ROW + 1 + i
        series = r.get('series', {})
        ws.cell(row=row, column=1, value=r.get('name', iso)).border = border
        ws.cell(row=row, column=2, value=iso).border = border
        for j, p in enumerate(months):
            c = ws.cell(row=row, column=3 + j, value=series.get(p))
            c.border = border
            c.number_format = '#,##0.0'
            c.alignment = Alignment(horizontal='right')
        base_col = 3 + n_month_cols
        latest_cell = ws.cell(row=row, column=base_col, value=r.get('latest_usd_bn'))
        latest_cell.number_format = '#,##0.0'
        latest_cell.fill = latest_fill
        mom_cell = ws.cell(row=row, column=base_col + 1, value=r.get('mom_pct'))
        yoy_cell = ws.cell(row=row, column=base_col + 2, value=r.get('yoy_pct'))
        for cc in (mom_cell, yoy_cell):
            cc.number_format = '0.0'
            cc.alignment = Alignment(horizontal='right')
        ws.cell(row=row, column=base_col + 3, value=r.get('source', ''))
        for col in range(1, len(headers) + 1):
            ws.cell(row=row, column=col).border = border

    ws.column_dimensions['A'].width = 22
    ws.column_dimensions['B'].width = 7
    ws.freeze_panes = ws.cell(row=HEADER_ROW + 1, column=3).coordinate
    ws.row_dimensions[HEADER_ROW].height = 24

    output = BytesIO()
    wb.save(output)
    output.seek(0)
    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'em_monthly_reserves_{today}.xlsx'
    )


@api_bp.route('/wb/<path:indicator>/export')
def export_wb_excel(indicator):
    """Generate Excel file with World Bank indicator data."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    data = get_wb_data(indicator)
    countries = data.get('countries', {})
    years = data.get('years', [])
    meta = data.get('meta', {})

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    thin_border = Border(
        left=Side(style='thin', color='D1D5DB'),
        right=Side(style='thin', color='D1D5DB'),
        top=Side(style='thin', color='D1D5DB'),
        bottom=Side(style='thin', color='D1D5DB'),
    )

    wb = Workbook()
    ws = wb.active
    ws.title = meta.get('indicator_name', indicator)[:31]

    # Title
    ws.cell(row=1, column=1, value=meta.get('indicator_name', indicator))
    ws.cell(row=1, column=1).font = Font(bold=True, size=13)
    ws.cell(row=2, column=1, value='World Bank · World Development Indicators')
    ws.cell(row=2, column=1).font = Font(italic=True, size=9, color='6B7280')

    # Headers
    headers = ['Country', 'ISO3'] + [str(y) for y in years]
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=4, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')
        cell.border = thin_border

    # Data rows sorted by country name
    sorted_countries = sorted(countries.items(), key=lambda x: x[1].get('name', x[0]))
    for row_idx, (iso, cdata) in enumerate(sorted_countries, 5):
        ws.cell(row=row_idx, column=1, value=cdata.get('name', iso)).border = thin_border
        ws.cell(row=row_idx, column=2, value=iso).border = thin_border
        for i, yr in enumerate(years):
            val = cdata['values'].get(str(yr))
            cell = ws.cell(row=row_idx, column=3 + i, value=val)
            cell.number_format = '0.00'
            cell.alignment = Alignment(horizontal='center')
            cell.border = thin_border

    # Auto-width
    ws.column_dimensions['A'].width = 24
    ws.column_dimensions['B'].width = 8
    for i in range(len(years)):
        col_letter = ws.cell(row=4, column=3 + i).column_letter
        ws.column_dimensions[col_letter].width = 10
    ws.freeze_panes = 'C5'

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    safe_name = indicator.replace('.', '_').replace('/', '_')
    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'worldbank_{safe_name}_{today}.xlsx'
    )


@api_bp.route('/trade/us-quarterly')
def get_trade_us_quarterly():
    """Return US quarterly trade data (FRED / BEA NIPA, cached 6h)."""
    return jsonify(get_us_trade_quarterly())


@api_bp.route('/trade/us-quarterly/export')
def export_trade_us_quarterly():
    """Excel export of US quarterly trade series."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    data = get_us_trade_quarterly()
    series = data.get('series', {})
    meta = data.get('meta', {})

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    thin_border = Border(
        left=Side(style='thin', color='D1D5DB'),
        right=Side(style='thin', color='D1D5DB'),
        top=Side(style='thin', color='D1D5DB'),
        bottom=Side(style='thin', color='D1D5DB'),
    )

    wb = Workbook()
    ws = wb.active
    ws.title = 'US Quarterly Trade'

    ws.cell(row=1, column=1, value='US Quarterly Imports & Exports').font = Font(bold=True, size=13)
    ws.cell(row=2, column=1, value=f"{meta.get('source', '')} · Latest: {meta.get('latest_quarter', '')}").font = Font(italic=True, size=9, color='6B7280')

    # Collect union of quarters across every series for a merged table
    all_quarters = set()
    for s in series.values():
        for p in s.get('points', []):
            all_quarters.add(p['date'])
    sorted_quarters = sorted(all_quarters, key=lambda q: (int(q.split('-Q')[0]), int(q.split('-Q')[1])))

    headers = ['Quarter'] + [s['label'] + ' (' + s['unit'] + ')' for s in series.values()]
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=4, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')
        cell.border = thin_border

    # Build per-quarter lookup: {quarter: {key: value}}
    lookup = {}
    for key, s in series.items():
        for p in s.get('points', []):
            lookup.setdefault(p['date'], {})[key] = p['value']

    for row_idx, q in enumerate(sorted_quarters, 5):
        ws.cell(row=row_idx, column=1, value=q).border = thin_border
        for col_idx, key in enumerate(series.keys(), 2):
            val = lookup.get(q, {}).get(key)
            cell = ws.cell(row=row_idx, column=col_idx, value=val)
            cell.number_format = '0.00'
            cell.alignment = Alignment(horizontal='center')
            cell.border = thin_border

    ws.column_dimensions['A'].width = 10
    for col_idx in range(2, len(headers) + 1):
        col_letter = ws.cell(row=4, column=col_idx).column_letter
        ws.column_dimensions[col_letter].width = 28
    ws.freeze_panes = 'B5'

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'us_trade_quarterly_{today}.xlsx'
    )


@api_bp.route('/currency-debt')
def get_currency_debt_route():
    """Currency composition of long-term external debt (WB IDS, cached 24h)."""
    return jsonify(get_currency_debt())


@api_bp.route('/currency-debt/diag/series')
def diag_currency_debt_series():
    """List WB IDS series whose name mentions 'currency' or '%'.

    Lets us see whether the currency-composition indicators exist for
    Short-term, Total external, or Domestic debt — not just Long-term PPG.
    Query: ?q=currency  (case-insensitive substring match on name)
    """
    import requests
    q = request.args.get('q', 'currency').lower()
    url = 'https://api.worldbank.org/v2/sources/6/series?format=json&per_page=3000'
    try:
        resp = requests.get(url, timeout=30)
        payload = resp.json()
    except Exception as e:
        return jsonify({'error': str(e), 'url': url})

    items = []
    if isinstance(payload, dict):
        src = payload.get('source')
        if isinstance(src, list):
            for s in src:
                if isinstance(s, dict) and isinstance(s.get('concept'), list):
                    for c in s['concept']:
                        items = c.get('variable') or items
        elif isinstance(src, dict) and isinstance(src.get('concept'), list):
            for c in src['concept']:
                items = c.get('variable') or items
    matches = []
    for it in items if isinstance(items, list) else []:
        if not isinstance(it, dict):
            continue
        name = (it.get('value') or '').strip()
        code = (it.get('id') or '').strip()
        if q in name.lower() or q in code.lower():
            matches.append({'id': code, 'name': name})
    return jsonify({
        'q': q,
        'url': url,
        'total_series_in_ids': len(items) if isinstance(items, list) else 0,
        'match_count': len(matches),
        'matches': matches,
    })


@api_bp.route('/currency-debt/diag/counterparts')
def diag_currency_debt_counterparts():
    """List the counterpart-area codes valid for WB IDS source=6.

    Each entry has {id, value} — we want the one labelled "World" or
    "All Counterparts" or similar to use as the totals aggregate.
    """
    import requests
    url = 'https://api.worldbank.org/v2/sources/6/counterpart-area?format=json&per_page=500'
    try:
        resp = requests.get(url, timeout=30)
        payload = resp.json()
    except Exception as e:
        return jsonify({'error': str(e), 'url': url})
    # Same source-prefixed wrapper shape: {source: {data: [...]}} or similar
    items = []
    if isinstance(payload, dict):
        src = payload.get('source')
        if isinstance(src, dict):
            items = src.get('concept', [{}])[0].get('variable', []) if isinstance(src.get('concept'), list) else (src.get('data') or [])
        if not items and isinstance(payload.get('source'), list):
            for s in payload['source']:
                if isinstance(s, dict) and isinstance(s.get('concept'), list):
                    for c in s['concept']:
                        items = c.get('variable') or items
    elif isinstance(payload, list) and len(payload) >= 2:
        items = payload[1] if isinstance(payload[1], list) else []

    # Look for likely "All" / "World" labels
    candidates = []
    for it in items if isinstance(items, list) else []:
        if not isinstance(it, dict):
            continue
        name = (it.get('value') or it.get('name') or '').lower()
        if 'world' in name or 'all' in name or 'total' in name or 'aggreg' in name:
            candidates.append({'id': it.get('id'), 'value': it.get('value') or it.get('name')})
    return jsonify({
        'url': url,
        'item_count': len(items) if isinstance(items, list) else 0,
        'aggregate_candidates': candidates,
        'first_20_items': items[:20] if isinstance(items, list) else None,
        'raw_preview': str(payload)[:1500],
    })


@api_bp.route('/currency-debt/diag')
def diag_currency_debt():
    """Show raw WB IDS API response for one indicator. Debug-only.

    Query params: indicator=DT.CUR.USDL.ZS, counterpart=907
    """
    from backend.data_sources.currency_debt import _fetch_ids_series_raw, _extract_data_rows
    indicator = request.args.get('indicator', 'DT.CUR.USDL.ZS')
    counterpart = request.args.get('counterpart', 'WLD')
    url, status, payload = _fetch_ids_series_raw(indicator, counterpart=counterpart)
    rows = _extract_data_rows(payload)
    sample = rows[:3] if isinstance(rows, list) else []
    if isinstance(payload, dict):
        shape = {'type': 'dict', 'keys': list(payload.keys())}
        src = payload.get('source')
        if isinstance(src, dict):
            shape['source_keys'] = list(src.keys())
            shape['source_data_len'] = len(src.get('data') or []) if isinstance(src.get('data'), list) else None
        elif isinstance(src, list):
            shape['source_list_len'] = len(src)
    elif isinstance(payload, list):
        shape = {'type': 'list', 'len': len(payload),
                 'item_types': [type(x).__name__ for x in payload[:3]]}
    else:
        shape = {'type': type(payload).__name__}

    # Count rows that have a non-null value (the ones we actually use)
    nonnull = 0
    if isinstance(rows, list):
        for r in rows:
            v = r.get('value') if isinstance(r, dict) else None
            if v is not None and v != '':
                nonnull += 1

    return jsonify({
        'indicator': indicator,
        'counterpart': counterpart,
        'url': url,
        'status': status,
        'payload_shape': shape,
        'row_count': len(rows) if isinstance(rows, list) else 0,
        'nonnull_value_count': nonnull,
        'sample_rows': sample,
        'payload_preview': str(payload)[:1500] if not nonnull else None,
    })


@api_bp.route('/currency-debt/export')
def export_currency_debt_excel():
    """Excel export of currency composition data — one sheet per country."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    data = get_currency_debt()
    countries = data.get('countries', {})
    currencies = data.get('currencies', [])
    meta = data.get('meta', {})

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    thin_border = Border(
        left=Side(style='thin', color='D1D5DB'),
        right=Side(style='thin', color='D1D5DB'),
        top=Side(style='thin', color='D1D5DB'),
        bottom=Side(style='thin', color='D1D5DB'),
    )

    wb = Workbook()
    ws = wb.active
    ws.title = 'Latest Snapshot'

    ws.cell(row=1, column=1, value='Currency Composition of Long-Term External Debt (% share)').font = Font(bold=True, size=13)
    ws.cell(row=2, column=1, value=f"{meta.get('source', '')} · Year range: {meta.get('year_range', '')}").font = Font(italic=True, size=9, color='6B7280')

    headers = ['Country', 'ISO3', 'Latest Year'] + [c['label'] for c in currencies]
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=4, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')
        cell.border = thin_border

    sorted_countries = sorted(countries.items(), key=lambda x: x[1].get('name', x[0]))
    for row_idx, (iso3, cdata) in enumerate(sorted_countries, 5):
        ws.cell(row=row_idx, column=1, value=cdata.get('name', iso3)).border = thin_border
        ws.cell(row=row_idx, column=2, value=iso3).border = thin_border
        ws.cell(row=row_idx, column=3, value=cdata.get('latest_year', '')).border = thin_border
        latest = cdata.get('latest', {})
        for col_idx, ccy in enumerate(currencies, 4):
            val = latest.get(ccy['key'])
            cell = ws.cell(row=row_idx, column=col_idx, value=val)
            cell.number_format = '0.00'
            cell.alignment = Alignment(horizontal='center')
            cell.border = thin_border

    ws.column_dimensions['A'].width = 26
    ws.column_dimensions['B'].width = 8
    ws.column_dimensions['C'].width = 12
    for col_idx in range(4, len(headers) + 1):
        col_letter = ws.cell(row=4, column=col_idx).column_letter
        ws.column_dimensions[col_letter].width = 16
    ws.freeze_panes = 'D5'

    # Second sheet: full history (long format)
    ws2 = wb.create_sheet('History (long)')
    long_headers = ['Country', 'ISO3', 'Year'] + [c['label'] for c in currencies]
    for col, h in enumerate(long_headers, 1):
        cell = ws2.cell(row=1, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')

    row = 2
    for iso3, cdata in sorted_countries:
        history = cdata.get('history', {})
        for year in sorted(history.keys()):
            vals = history[year]
            ws2.cell(row=row, column=1, value=cdata.get('name', iso3))
            ws2.cell(row=row, column=2, value=iso3)
            ws2.cell(row=row, column=3, value=year)
            for col_idx, ccy in enumerate(currencies, 4):
                v = vals.get(ccy['key'])
                cell = ws2.cell(row=row, column=col_idx, value=v)
                cell.number_format = '0.00'
            row += 1
    ws2.freeze_panes = 'D2'

    output = BytesIO()
    wb.save(output)
    output.seek(0)
    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'currency_debt_composition_{today}.xlsx'
    )


@api_bp.route('/cofer/export')
def export_reserves_excel():
    """Generate Excel file with all reserves data."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment

    data = get_cofer_data()
    years = data.get('years', [])
    countries = data.get('countries', [])

    wb = Workbook()

    # Sheet 1: Total Reserves
    ws1 = wb.active
    ws1.title = 'Total Reserves'
    _write_reserves_sheet(ws1, years, countries, 'total_reserves')

    # Sheet 2: FX Reserves
    ws2 = wb.create_sheet('FX Reserves')
    _write_reserves_sheet(ws2, years, countries, 'fx_reserves')

    # Sheet 3: Gold Reserves (USD market value)
    ws3 = wb.create_sheet('Gold Reserves ($B)')
    _write_reserves_sheet(ws3, years, countries, 'gold_reserves')

    # Sheet 4: Gold Reserves (tonnes) — direct IMF/WGC volume series
    ws4 = wb.create_sheet('Gold Reserves (tonnes)')
    _write_reserves_sheet(ws4, years, countries, 'gold_tonnes')

    # Sheet 5: Gold % of Reserves — gold market value / total reserves
    ws5 = wb.create_sheet('Gold % of Reserves')
    _write_gold_pct_sheet(ws5, years, countries)

    # Sheet 6: Gold vs US Treasurys (share-of-reserves crossover)
    try:
        from backend.data_sources.reserve_composition import get_gold_treasury_crossover
        cx = get_gold_treasury_crossover() or {}
        if cx.get('periods') and not cx.get('meta', {}).get('error'):
            ws6 = wb.create_sheet('Gold vs Treasurys')
            _write_crossover_sheet(ws6, cx)
    except Exception:
        pass

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'central_bank_reserves_{today}.xlsx'
    )


def _write_reserves_sheet(ws, years, countries, field):
    """Write a reserves sheet with header + data rows."""
    from openpyxl.styles import Font, PatternFill, Alignment

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')

    # Header
    headers = ['Country', 'ISO3'] + years
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=1, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')

    # Data
    for row_idx, c in enumerate(countries, 2):
        ws.cell(row=row_idx, column=1, value=c['name'])
        ws.cell(row=row_idx, column=2, value=c['iso3'])
        values = c.get(field, [])
        for i, val in enumerate(values):
            if val is not None:
                ws.cell(row=row_idx, column=3 + i, value=val)

    # Auto-width first two columns
    ws.column_dimensions['A'].width = 22
    ws.column_dimensions['B'].width = 8
    for i in range(len(years)):
        col_letter = ws.cell(row=1, column=3 + i).column_letter
        ws.column_dimensions[col_letter].width = 12

    ws.freeze_panes = 'C2'


def _write_gold_pct_sheet(ws, years, countries):
    """Gold as % of total reserves = gold market value / total reserves."""
    from openpyxl.styles import Font, PatternFill, Alignment

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    headers = ['Country', 'ISO3'] + years
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=1, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')

    for row_idx, c in enumerate(countries, 2):
        ws.cell(row=row_idx, column=1, value=c['name'])
        ws.cell(row=row_idx, column=2, value=c['iso3'])
        gr = c.get('gold_reserves') or []
        tr = c.get('total_reserves') or []
        for i in range(len(years)):
            g = gr[i] if i < len(gr) else None
            t = tr[i] if i < len(tr) else None
            if g is not None and t and t > 0:
                pct = round(g / t * 100, 1)
                if 0 <= pct <= 100:
                    ws.cell(row=row_idx, column=3 + i, value=pct)

    ws.column_dimensions['A'].width = 22
    ws.column_dimensions['B'].width = 8
    for i in range(len(years)):
        ws.column_dimensions[ws.cell(row=1, column=3 + i).column_letter].width = 12
    ws.freeze_panes = 'C2'


def _write_crossover_sheet(ws, cx):
    """Gold vs US-Treasurys share-of-reserves crossover (one row per period)."""
    from openpyxl.styles import Font, PatternFill, Alignment

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F2937', end_color='1F2937', fill_type='solid')
    headers = ['Period', 'Gold (% of reserves)', 'US Treasurys (% of reserves)']
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=1, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')

    periods = cx.get('periods') or []
    gs = cx.get('gold_share') or []
    ts = cx.get('treasury_share') or []
    for row_idx, p in enumerate(periods, 2):
        ws.cell(row=row_idx, column=1, value=p)
        i = row_idx - 2
        if i < len(gs) and gs[i] is not None:
            ws.cell(row=row_idx, column=2, value=gs[i])
        if i < len(ts) and ts[i] is not None:
            ws.cell(row=row_idx, column=3, value=ts[i])

    ws.column_dimensions['A'].width = 12
    ws.column_dimensions['B'].width = 22
    ws.column_dimensions['C'].width = 26
    ws.freeze_panes = 'A2'


@api_bp.route('/substack')
def get_substack():
    """Return Substack posts from RSS feed (cached 1 hour)."""
    posts = get_substack_posts()
    return jsonify({'posts': posts})


@api_bp.route('/history')
def get_history():
    """Return daily historical snapshots of country scores (from SQLite).
    Optional query params: country=US, days=30
    """
    country_filter = request.args.get('country', '').upper()
    days_limit = int(request.args.get('days', 90))

    if country_filter:
        series = get_country_history(country_filter, days=days_limit)
        return jsonify({'country': country_filter, 'series': series})
    else:
        history = get_all_history(days=days_limit)
        sorted_dates = sorted(history.keys())
        return jsonify({'dates': sorted_dates, 'snapshots': history})


@api_bp.route('/history/<country_code>')
def get_country_history_endpoint(country_code):
    """Return full time series for a single country with all indicators."""
    code = country_code.upper()
    days = int(request.args.get('days', 90))
    series = get_country_history(code, days=days)
    if not series:
        return jsonify({'country': code, 'days': days, 'data_points': 0, 'series': []})
    return jsonify({
        'country': code,
        'days': days,
        'data_points': len(series),
        'series': series
    })


@api_bp.route('/anomalies')
def get_anomalies():
    """Return countries with significant score changes (>10 points)."""
    threshold = float(request.args.get('threshold', 10.0))
    anomalies = detect_anomalies(threshold_delta=threshold)
    return jsonify({'anomalies': anomalies})


@api_bp.route('/status')
def get_status():
    """Return system health info."""
    import os
    from backend.cache.database import get_history_dates
    last_refresh = store.get_last_refresh()
    scores_file_exists = os.path.exists(Config.SCORES_FILE)
    db_exists = os.path.exists(Config.DB_FILE)

    history_days = 0
    try:
        history_days = len(get_history_dates())
    except Exception:
        pass

    return jsonify({
        'status': 'ok',
        'last_refresh': last_refresh.isoformat() if last_refresh else None,
        'countries_tracked': store.country_count(),
        'hotspot_count': len(store.get_hotspots(Config.HOTSPOT_THRESHOLD)),
        'persistence': {
            'scores_file': scores_file_exists,
            'database': db_exists,
            'history_days': history_days,
            'total_score_rows': get_score_count(),
        }
    })


# ══════════════════════════════════════════════════════════════════════════════
# SOVEREIGN DEBT INDICATOR
# ══════════════════════════════════════════════════════════════════════════════

@api_bp.route('/sovereign-debt')
def get_sovereign_debt():
    """Return sovereign debt estimates for all countries."""
    data = get_sovereign_debt_data()
    return jsonify(data)


@api_bp.route('/sovereign-debt/export')
def export_sovereign_debt_excel():
    """Generate Excel file with sovereign debt indicator data."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    data = get_sovereign_debt_data()
    countries = data.get('countries', {})

    if not countries:
        return jsonify({'error': 'No sovereign debt data available'}), 404

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F3864', end_color='1F3864', fill_type='solid')
    thin_border = Border(
        left=Side(style='thin', color='D1D5DB'),
        right=Side(style='thin', color='D1D5DB'),
        top=Side(style='thin', color='D1D5DB'),
        bottom=Side(style='thin', color='D1D5DB'),
    )

    tier_fills = {
        'Critical': PatternFill(start_color='FFCCCC', end_color='FFCCCC', fill_type='solid'),
        'High': PatternFill(start_color='FCE4D6', end_color='FCE4D6', fill_type='solid'),
        'Elevated': PatternFill(start_color='FFF2CC', end_color='FFF2CC', fill_type='solid'),
        'Moderate': PatternFill(start_color='E2EFDA', end_color='E2EFDA', fill_type='solid'),
        'Low': PatternFill(start_color='DDEBF7', end_color='DDEBF7', fill_type='solid'),
    }

    wb = Workbook()
    ws = wb.active
    ws.title = 'Sovereign Debt Indicator'

    # Title
    ws.cell(row=1, column=1, value='ParraMacro Sovereign Debt Indicator')
    ws.cell(row=1, column=1).font = Font(bold=True, size=14, color='1F3864')
    ws.cell(row=2, column=1, value='Estimated Actual Debt Including Shadow/Hidden Components')
    ws.cell(row=2, column=1).font = Font(italic=True, size=10, color='6B7280')
    summary = data.get('summary', {})
    ws.cell(row=3, column=1,
            value=f'{summary.get("total_countries", 0)} countries  |  '
                  f'Avg official: {summary.get("avg_official", "N/A")}%  |  '
                  f'Avg estimated: {summary.get("avg_estimated", "N/A")}%  |  '
                  f'Avg gap: {summary.get("avg_gap", "N/A")}pp')
    ws.cell(row=3, column=1).font = Font(size=9, color='6B7280')

    # Headers
    headers = [
        'Country', 'ISO3', 'Region',
        'Official Debt (% GDP)', 'Est. Actual Debt (% GDP)', 'Debt Gap (pp)',
        'Floor (% GDP)', 'Ceiling (% GDP)',
        'GDP ($B)', 'External Debt ($B)', 'BIS Claims ($B)', 'Chinese Lending ($B)',
        'Governance Score', 'Risk Tier',
        'ST Debt ($B)', 'LT Debt ($B)', 'ST Share %',
        'Svc/Exports %', 'Int/Revenue %', 'Reserve Coverage %',
    ]
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=5, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center', wrap_text=True)
        cell.border = thin_border

    # Data rows — sorted by estimated debt descending
    sorted_items = sorted(countries.items(),
                          key=lambda x: x[1].get('estimated_debt_gdp') or 0,
                          reverse=True)

    for row_idx, (iso3, c) in enumerate(sorted_items, 6):
        vals = [
            c.get('name', iso3),
            iso3,
            c.get('region', ''),
            c.get('official_debt_gdp'),
            c.get('estimated_debt_gdp'),
            c.get('debt_gap_pp'),
            c.get('confidence_floor_gdp'),
            c.get('confidence_ceiling_gdp'),
            c.get('gdp_usd_bn'),
            c.get('external_debt_usd_bn'),
            c.get('bis_claims_usd_bn'),
            c.get('chinese_lending_usd_bn'),
            c.get('wgi_avg'),
            c.get('risk_tier', ''),
            c.get('short_term_debt_usd_bn'),
            c.get('long_term_debt_usd_bn'),
            c.get('short_term_pct'),
            c.get('debt_service_pct_exports'),
            c.get('interest_pct_revenue'),
            c.get('reserve_coverage_pct'),
        ]
        for col, val in enumerate(vals, 1):
            cell = ws.cell(row=row_idx, column=col, value=val)
            cell.border = thin_border
            if col >= 4 and col <= 13 and val is not None:
                cell.number_format = '#,##0.0'
                cell.alignment = Alignment(horizontal='center')

        # Color risk tier cell
        tier = c.get('risk_tier', '')
        tier_fill = tier_fills.get(tier)
        if tier_fill:
            ws.cell(row=row_idx, column=14).fill = tier_fill
            # Also highlight estimated debt column for Critical/High
            if tier in ('Critical', 'High'):
                ws.cell(row=row_idx, column=5).fill = tier_fill

    # Column widths
    widths = [22, 6, 20, 14, 16, 10, 10, 10, 10, 12, 12, 14, 12, 10]
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[ws.cell(row=5, column=i).column_letter].width = w

    ws.freeze_panes = 'A6'

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'sovereign_debt_indicator_{today}.xlsx'
    )


# ══════════════════════════════════════════════════════════════════════════════
# FERTILIZER & EM INFLATION IMPACT
# ══════════════════════════════════════════════════════════════════════════════

@api_bp.route('/fertilizer-em-inflation')
def get_fertilizer_em_inflation():
    """Return fertilizer price forecasts and EM inflation impact estimates."""
    data = get_fertilizer_em_data()
    return jsonify(data)


# ══════════════════════════════════════════════════════════════════════════════
# YALE BUDGET LAB — AVERAGE EFFECTIVE TARIFF RATE
# ══════════════════════════════════════════════════════════════════════════════

@api_bp.route('/yale-tariff')
def get_yale_tariff():
    """Return Yale Budget Lab average effective US tariff rate series."""
    data = get_yale_tariff_data()
    return jsonify(data)


@api_bp.route('/yale-tariff/export')
def export_yale_tariff_excel():
    """Excel export mirroring the tariff chart (Apollo / Slok effective rate + Yale statutory)."""
    import calendar
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
    from openpyxl.chart import LineChart, Reference
    from openpyxl.chart.axis import DateAxis
    from openpyxl.chart.shapes import GraphicalProperties
    from openpyxl.drawing.line import LineProperties

    data = get_yale_tariff_data()
    stat_points = sorted(
        (p for p in data.get('points', []) if p.get('date') and p.get('value') is not None),
        key=lambda p: p['date'],
    )
    collected = data.get('collected_series') or {}
    coll_points = sorted(
        (p for p in collected.get('points') or [] if p.get('date') and p.get('value') is not None),
        key=lambda p: p['date'],
    )
    if not stat_points and not coll_points:
        return jsonify({'error': 'No tariff data available'}), 404

    def _d(s):
        return datetime.strptime(s[:10], '%Y-%m-%d')

    def _r(v, n=2):
        return None if v is None else round(v, n)

    def _next_month(ym):
        y, m = int(ym[:4]), int(ym[5:7]) + 1
        return f'{y + (m > 12)}-{(m - 1) % 12 + 1:02d}'

    def _month_name(ym):
        return datetime.strptime(ym[:7], '%Y-%m').strftime('%b %Y')

    stat_first = stat_points[0]['date'][:10] if stat_points else None

    def _stat_avg(ym):
        """Time-weighted monthly average of Yale's step function (matches the chart)."""
        if not stat_points or ym < stat_first[:7]:
            return None
        y, m = int(ym[:4]), int(ym[5:7])
        total, n = 0.0, 0
        for day in range(1, calendar.monthrange(y, m)[1] + 1):
            ds = f'{ym}-{day:02d}'
            if ds < stat_first:
                continue
            v = None
            for p in stat_points:
                if p['date'][:10] <= ds:
                    v = p['value']
                else:
                    break
            if v is not None:
                total += v
                n += 1
        return round(total / n, 2) if n else None

    # ── Palette & styles (shared with the web chart) ────────────────────
    GREEN, INK, MUTED, RULE, BAND = '2F6F5E', '111827', '6B7280', 'D1D5DB', 'F6F8F7'
    title_font = Font(name='Georgia', size=16, color=INK)
    h2_font = Font(name='Calibri', size=12, bold=True, color=INK)
    body_font = Font(name='Calibri', size=11, color=INK)
    note_font = Font(name='Calibri', size=9, italic=True, color=MUTED)
    head_font = Font(name='Calibri', size=10, bold=True, color='FFFFFF')
    head_fill = PatternFill(start_color=GREEN, end_color=GREEN, fill_type='solid')
    band_fill = PatternFill(start_color=BAND, end_color=BAND, fill_type='solid')
    rule = Border(bottom=Side(style='thin', color=RULE))
    wrap_top = Alignment(wrap_text=True, vertical='top')

    def _table_header(ws, row, headers, widths):
        for c, (h, w) in enumerate(zip(headers, widths), 1):
            cell = ws.cell(row=row, column=c, value=h)
            cell.font = head_font
            cell.fill = head_fill
            cell.alignment = Alignment(horizontal='center' if c > 1 else 'left', vertical='center', wrap_text=True)
            ws.column_dimensions[cell.column_letter].width = w
        ws.row_dimensions[row].height = 32

    def _body_row(ws, row, ncols, banded):
        for c in range(1, ncols + 1):
            cell = ws.cell(row=row, column=c)
            cell.font = body_font
            cell.border = rule
            if banded:
                cell.fill = band_fill
            if c > 1 and cell.alignment.horizontal is None:
                cell.alignment = Alignment(horizontal='right', vertical='top')

    def _delta_font(delta):
        if delta is None or abs(delta) < 0.005:
            return body_font
        return Font(name='Calibri', size=11, color='B91C1C' if delta > 0 else '047857')

    # Headline in the chart's style (same rule as the web chart)
    headline = 'US effective tariff rate'
    if coll_points:
        recent = [p['value'] for p in coll_points[-4:]]
        lo, hi = min(recent), max(recent)
        if hi - lo <= 1.0:
            a, b = int(lo // 1), -int(-hi // 1)
            headline = f'US effective tariff rate has stabilized between {a}% and {b if b > a else a + 1}%'
        else:
            prior = coll_points[max(0, len(coll_points) - 7)]['value']
            verb = 'risen' if coll_points[-1]['value'] > prior else 'declined'
            headline = f'US effective tariff rate has {verb} to {coll_points[-1]["value"]:.1f}%'

    note = collected.get('note') or (
        'Note: Calculated as monthly Census "Calculated Duty" divided by total US goods imports, '
        'multiplied by 100. Sources: US Census Bureau, Apollo Chief Economist (Torsten Slok) methodology.'
    )
    is_estimate = not collected.get('origin')

    coll_by_month = {p['date'][:7]: p for p in coll_points}
    if coll_points:
        first_ym = max('2021-01', coll_points[0]['date'][:7])
        last_coll_ym = coll_points[-1]['date'][:7]
    else:
        first_ym = last_coll_ym = stat_points[0]['date'][:7]
    last_ym = last_coll_ym
    if stat_points and stat_points[-1]['date'][:7] > last_ym:
        last_ym = stat_points[-1]['date'][:7]

    wb = Workbook()

    # ── Sheet 2 first (data), so the chart can reference it ─────────────
    ws_d = wb.active
    ws_d.title = 'Monthly Data'
    ws_d.sheet_view.showGridLines = False
    ws_d['A1'] = 'US effective tariff rate — monthly data'
    ws_d['A1'].font = h2_font
    ws_d['A2'] = note
    ws_d['A2'].font = note_font
    ws_d['A2'].alignment = wrap_top
    ws_d.merge_cells('A2:F2')
    ws_d.row_dimensions[2].height = 28
    headers = ['Month', 'Effective tariff rate (%)', 'Calculated duty ($bn)', 'General imports ($bn)',
               'Change vs. prior month (pp)', 'Yale statutory, monthly avg (%)']
    _table_header(ws_d, 4, headers, [12, 15, 15, 15, 15, 17])

    row, ym, prior_v, i = 5, first_ym, None, 0
    while ym <= last_ym:
        p = coll_by_month.get(ym)
        v = p['value'] if p else None
        duty = p.get('duty') if p else None
        imps = p.get('gen_imports') if p else None
        delta = (v - prior_v) if (v is not None and prior_v is not None) else None

        c = ws_d.cell(row=row, column=1, value=_d(ym + '-01'))
        c.number_format = 'mmm yyyy'
        c.alignment = Alignment(horizontal='left', vertical='top')
        ws_d.cell(row=row, column=2, value=_r(v)).number_format = '0.00'
        ws_d.cell(row=row, column=3, value=_r(duty / 1e9, 1) if duty is not None else None).number_format = '#,##0.0'
        ws_d.cell(row=row, column=4, value=_r(imps / 1e9, 1) if imps is not None else None).number_format = '#,##0.0'
        ws_d.cell(row=row, column=5, value=_r(delta)).number_format = '+0.00;-0.00;0.00'
        ws_d.cell(row=row, column=6, value=_stat_avg(ym)).number_format = '0.00'
        _body_row(ws_d, row, 6, banded=(i % 2 == 1))
        ws_d.cell(row=row, column=5).font = _delta_font(delta)
        if v is not None:
            prior_v = v
        row += 1
        i += 1
        ym = _next_month(ym)
    data_last = row - 1
    ws_d.freeze_panes = 'B5'
    ws_d.auto_filter.ref = f'A4:F{data_last}'

    # ── Sheet 1: Chart (a clean figure, like Slok's) ────────────────────
    ws_c = wb.create_sheet('Chart', 0)
    ws_c.sheet_view.showGridLines = False
    for col, w in zip('ABCDEFGHIJKLMN', [3] + [12] * 13):
        ws_c.column_dimensions[col].width = w
    ws_c['B2'] = headline
    ws_c['B2'].font = title_font
    ws_c['B3'] = 'US effective tariff rate, % of goods imports, monthly'
    ws_c['B3'].font = Font(name='Calibri', size=10, color=MUTED)
    if coll_points:
        latest = coll_points[-1]
        ws_c['B4'] = f"Latest: {latest['value']:.2f}% ({_month_name(latest['date'])})"
        ws_c['B4'].font = Font(name='Calibri', size=11, bold=True, color=GREEN)
    if is_estimate:
        ws_c['H4'] = 'Census feed not connected: values are estimates.'
        ws_c['H4'].font = Font(name='Calibri', size=10, italic=True, color='B45309')

    # Both series on one chart, like the web chart's default view. Either
    # can be hidden in Excel (Chart Filters, or select the line → delete).
    chart = LineChart()
    chart.title = None
    chart.legend.position = 'b'
    chart.width = 30
    chart.height = 13
    chart.y_axis.title = '%'
    chart.y_axis.majorGridlines = None
    chart.y_axis.number_format = '0'
    chart.y_axis.delete = False
    chart.y_axis.crossAx = 500
    chart.x_axis = DateAxis(crossAx=100)
    chart.x_axis.number_format = 'mmm yy'
    chart.x_axis.majorTimeUnit = 'months'
    chart.x_axis.majorUnit = 6
    chart.x_axis.delete = False
    chart.x_axis.title = None

    plotted = [ws_d.cell(row=r, column=c).value for r in range(5, data_last + 1) for c in (2, 6)]
    plotted = [v for v in plotted if isinstance(v, (int, float))]
    if plotted:
        lo, hi = min(plotted), max(plotted)
        if hi - min(lo, 0) > 14:
            chart.y_axis.scaling.min = 0
            chart.y_axis.scaling.max = -int(-hi // 5) * 5
            chart.y_axis.majorUnit = 5
        else:
            chart.y_axis.scaling.min = int(lo // 1)
            chart.y_axis.scaling.max = -int(-hi // 1)
            chart.y_axis.majorUnit = 1

    chart.add_data(Reference(ws_d, min_col=2, min_row=4, max_row=data_last), titles_from_data=True)
    has_stat = any(isinstance(ws_d.cell(row=r, column=6).value, (int, float)) for r in range(5, data_last + 1))
    if has_stat:
        chart.add_data(Reference(ws_d, min_col=6, min_row=4, max_row=data_last), titles_from_data=True)
    chart.set_categories(Reference(ws_d, min_col=1, min_row=5, max_row=data_last))

    s = chart.series[0]
    s.smooth = False
    s.marker.symbol = 'none'
    s.graphicalProperties.line.solidFill = GREEN
    s.graphicalProperties.line.width = 28000
    if has_stat:
        s2 = chart.series[1]
        s2.smooth = False
        s2.marker.symbol = 'none'
        s2.graphicalProperties.line.solidFill = '8A94A6'
        s2.graphicalProperties.line.width = 19000
        s2.graphicalProperties.line.dashStyle = 'dash'
    chart.graphical_properties = GraphicalProperties(ln=LineProperties(noFill=True))
    ws_c.add_chart(chart, 'B6')

    ws_c['B33'] = note
    ws_c['B33'].font = note_font
    ws_c['B33'].alignment = wrap_top
    ws_c.merge_cells('B33:N34')
    ws_c['B36'] = 'Data: see "Monthly Data". Statutory comparison and policy events: see "Yale Policy Events".'
    ws_c['B36'].font = Font(name='Calibri', size=9, color=MUTED)

    # ── Sheet 3: Yale policy events ─────────────────────────────────────
    ws_s = wb.create_sheet('Yale Policy Events')
    ws_s.sheet_view.showGridLines = False
    ws_s['A1'] = 'Yale Budget Lab — statutory effective tariff rate (pre-substitution)'
    ws_s['A1'].font = h2_font
    ws_s['A2'] = 'Rate in effect from each date until the next event. Policy-set rate before any change in import behaviour.'
    ws_s['A2'].font = note_font
    _table_header(ws_s, 4, ['Date', 'Statutory rate (%)', 'Change (pp)', 'Policy event', 'Source'],
                  [12, 12, 11, 72, 42])
    prior = None
    for i, p in enumerate(stat_points):
        r = 5 + i
        delta = (p['value'] - prior) if prior is not None else None
        c = ws_s.cell(row=r, column=1, value=_d(p['date']))
        c.number_format = 'yyyy-mm-dd'
        c.alignment = Alignment(horizontal='left', vertical='top')
        ws_s.cell(row=r, column=2, value=_r(p['value'])).number_format = '0.00'
        ws_s.cell(row=r, column=3, value=_r(delta)).number_format = '+0.00;-0.00;0.00'
        ws_s.cell(row=r, column=4, value=p.get('note', '')).alignment = wrap_top
        ws_s.cell(row=r, column=5, value=p.get('source', '')).alignment = wrap_top
        _body_row(ws_s, r, 5, banded=(i % 2 == 1))
        ws_s.cell(row=r, column=3).font = _delta_font(delta)
        ws_s.cell(row=r, column=5).font = Font(name='Calibri', size=10, color=MUTED)
        prior = p['value']
    ws_s.freeze_panes = 'A5'

    # ── Sheet 4: Methodology ────────────────────────────────────────────
    ws_m = wb.create_sheet('Methodology')
    ws_m.sheet_view.showGridLines = False
    ws_m.column_dimensions['A'].width = 3
    ws_m.column_dimensions['B'].width = 24
    ws_m.column_dimensions['C'].width = 100
    ws_m['B2'] = 'Methodology & sources'
    ws_m['B2'].font = title_font
    r = 4

    def _section(title):
        nonlocal r
        ws_m.cell(row=r, column=2, value=title).font = h2_font
        r += 1

    def _kv(label, value, lines=1):
        nonlocal r
        ws_m.cell(row=r, column=2, value=label).font = Font(name='Calibri', size=11, bold=True, color=MUTED)
        ws_m.cell(row=r, column=2).alignment = wrap_top
        cell = ws_m.cell(row=r, column=3, value=value)
        cell.font = body_font
        cell.alignment = wrap_top
        ws_m.row_dimensions[r].height = 15 * max(1, lines)
        r += 1

    _section('Effective tariff rate (chart)')
    _kv('Source', collected.get('source', ''))
    _kv('Definition', collected.get('source_detail', ''))
    _kv('Frequency', collected.get('frequency') or 'Monthly')
    _kv('Last updated', collected.get('last_updated') or data.get('last_updated', ''))
    if coll_points:
        peak = max((p for p in coll_points if p['date'][:7] >= first_ym), key=lambda p: p['value'])
        _kv('Latest', f"{coll_points[-1]['value']:.2f}% ({_month_name(coll_points[-1]['date'])})")
        _kv(f'Peak since {_month_name(first_ym)}', f"{peak['value']:.2f}% ({_month_name(peak['date'])})")
    if collected.get('methodology'):
        _kv('Method', collected['methodology'], lines=4)
    r += 1

    _section('Statutory rate (comparison)')
    _kv('Source', data.get('source', ''))
    _kv('Source URL', data.get('source_url', ''))
    if stat_points:
        _kv('Latest', f"{stat_points[-1]['value']:.2f}% ({stat_points[-1]['date'][:10]})")
        if coll_points:
            _kv('Statutory − effective', f"{stat_points[-1]['value'] - coll_points[-1]['value']:.2f} pp")
    if data.get('methodology'):
        _kv('Method', data['methodology'], lines=8)

    # Print setup: landscape, one page wide, header row repeated.
    for ws in wb.worksheets:
        ws.page_setup.orientation = 'landscape'
        ws.page_setup.fitToWidth = 1
        ws.page_setup.fitToHeight = 0
        ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws_d.print_title_rows = '4:4'
    ws_s.print_title_rows = '4:4'

    output = BytesIO()
    wb.save(output)
    output.seek(0)
    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'us_effective_tariff_rate_{today}.xlsx',
    )


@api_bp.route('/fertilizer-em-inflation/export')
def export_fertilizer_em_inflation_excel():
    """Generate Excel file with fertilizer forecast and EM inflation impact data."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    data = get_fertilizer_em_data()
    countries = data.get('countries', {})

    if not countries:
        return jsonify({'error': 'No fertilizer/EM inflation data available'}), 404

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F3864', end_color='1F3864', fill_type='solid')
    tier_fills = {
        'Tier 1': PatternFill(start_color='FECACA', end_color='FECACA', fill_type='solid'),
        'Tier 2': PatternFill(start_color='FED7AA', end_color='FED7AA', fill_type='solid'),
        'Tier 3': PatternFill(start_color='FEF3C7', end_color='FEF3C7', fill_type='solid'),
        'Tier 4': PatternFill(start_color='D1FAE5', end_color='D1FAE5', fill_type='solid'),
    }

    wb = Workbook()

    # ── Sheet 1: EM Inflation Impact ─────────────────────────────────────
    ws = wb.active
    ws.title = 'EM Inflation Impact'

    ws.cell(row=1, column=1, value='ParraMacro — Fertilizer & EM Inflation Impact')
    ws.cell(row=1, column=1).font = Font(bold=True, size=14, color='1F3864')

    headers = ['Rank', 'Country', 'Region', 'Impact Tier',
               'Energy Impact (pp)', 'Food/Fert Impact (pp)', 'FX Multiplier',
               'Total Add\'l CPI (pp)', 'Current CPI (%)', 'New Est. CPI (%)',
               'Food CPI Weight', 'Fert Import Dep.']
    for c, h in enumerate(headers, 1):
        cell = ws.cell(row=3, column=c, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal='center')

    # Sort by total impact descending
    sorted_countries = sorted(countries.items(),
                              key=lambda x: x[1].get('total_addl_cpi_pp', 0),
                              reverse=True)

    for rank, (name, c) in enumerate(sorted_countries, 1):
        row = rank + 3
        tier_key = c.get('impact_tier', '').split(' — ')[0]
        fill = tier_fills.get(tier_key)

        vals = [rank, name, c.get('region', ''), c.get('impact_tier', ''),
                c.get('energy_impact_pp'), c.get('food_fert_impact_pp'),
                c.get('fx_multiplier'), c.get('total_addl_cpi_pp'),
                c.get('current_cpi'), c.get('new_est_cpi'),
                c.get('food_cpi_wt'), c.get('fert_import_dep')]
        for col, v in enumerate(vals, 1):
            cell = ws.cell(row=row, column=col, value=v)
            if fill:
                cell.fill = fill
            cell.alignment = Alignment(horizontal='center' if col >= 4 else 'left')

    for col in range(1, 13):
        ws.column_dimensions[chr(64 + col)].width = 16
    ws.column_dimensions['B'].width = 18
    ws.column_dimensions['D'].width = 26

    # ── Sheet 2: Fertilizer Forecasts ────────────────────────────────────
    ws2 = wb.create_sheet('Fertilizer Forecasts')
    ws2.cell(row=1, column=1, value='Fertilizer Price Forecasts ($/ton)')
    ws2.cell(row=1, column=1).font = Font(bold=True, size=14, color='1F3864')

    row_num = 3
    fert_data = data.get('fertilizer_forecasts', {})
    for fert_name in ['Urea', 'DAP', 'Potash']:
        fert = fert_data.get(fert_name, {})
        ws2.cell(row=row_num, column=1, value=fert_name)
        ws2.cell(row=row_num, column=1).font = Font(bold=True, size=12)
        row_num += 1

        fert_headers = ['Scenario', 'Q1', 'Q2', 'Q3', 'Q4', 'FY 2026', 'YoY vs 2025']
        for c, h in enumerate(fert_headers, 1):
            cell = ws2.cell(row=row_num, column=c, value=h)
            cell.font = header_font
            cell.fill = header_fill
        row_num += 1

        scenarios = fert.get('scenarios', {})
        for scenario_name in ['Base Case', 'Severe Case', 'Worst Case', 'Weighted Avg']:
            prices = scenarios.get(scenario_name, {})
            ws2.cell(row=row_num, column=1, value=scenario_name)
            ws2.cell(row=row_num, column=2, value=prices.get('Q1'))
            ws2.cell(row=row_num, column=3, value=prices.get('Q2'))
            ws2.cell(row=row_num, column=4, value=prices.get('Q3'))
            ws2.cell(row=row_num, column=5, value=prices.get('Q4'))
            ws2.cell(row=row_num, column=6, value=prices.get('FY 2026'))
            if scenario_name == 'Weighted Avg':
                yoy = fert.get('yoy_pct')
                if yoy:
                    ws2.cell(row=row_num, column=7, value=f'+{yoy}%')
            row_num += 1
        row_num += 1

    for col in range(1, 8):
        ws2.column_dimensions[chr(64 + col)].width = 14

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'fertilizer_em_inflation_{today}.xlsx'
    )


# ══════════════════════════════════════════════════════════════════════════════
# INSURANCE / REINSURANCE INFLATION (VERIFIED @AIG.COM OR ADMIN GRANT)
# ══════════════════════════════════════════════════════════════════════════════

@api_bp.route('/insurance-inflation')
@insurance_access_required
def get_insurance_inflation():
    """Return insurance/reinsurance inflation data (verified @aig.com or admin grant)."""
    data = get_insurance_inflation_data()
    return jsonify(data)


@api_bp.route('/insurance-inflation/refresh', methods=['POST', 'GET'])
@insurance_access_required
def refresh_insurance_inflation():
    """Force-refresh insurance inflation cache and return per-source diagnostic."""
    diagnostic = diagnose_insurance_fetch()
    return jsonify(diagnostic)


@api_bp.route('/insurance-inflation/export')
@insurance_access_required
def export_insurance_inflation_excel():
    """Generate Excel file with insurance inflation data (verified @aig.com or admin grant)."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment

    from backend.data_sources.insurance_inflation import compute_qoq, aggregate_monthly_to_quarterly

    freq = request.args.get('freq', 'quarterly')       # 'monthly' | 'quarterly'
    comparison = request.args.get('comparison', 'yoy')  # 'yoy' | 'qoq'
    region = request.args.get('region', 'all')           # 'all' | 'us' | 'uk' | 'eu'

    data = get_insurance_inflation_data()
    series = data.get('series', {})
    series_raw = data.get('series_raw', {})
    categories = data.get('categories', {})
    meta = data.get('series_meta', {})

    if not series:
        return jsonify({'error': 'No insurance inflation data available'}), 404

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill(start_color='1F3864', end_color='1F3864', fill_type='solid')
    alt_fill = PatternFill(start_color='F2F2F2', end_color='F2F2F2', fill_type='solid')

    comp_label = 'QoQ % Change' if comparison == 'qoq' else 'YoY % Change'
    freq_label = 'Quarterly' if freq == 'quarterly' else 'Monthly'

    wb = Workbook()
    first = True

    for cat_key, cat_info in categories.items():
        cat_series = cat_info.get('series', [])
        if not cat_series:
            continue

        # Filter to series that actually have data + region filter
        active_series = [(k, meta.get(k, {})) for k in cat_series if series.get(k)]
        if region != 'all':
            prefix_map = {'us': ('us_',), 'uk': ('uk_',), 'eu': ('eu_', 'nl_', 'it_')}
            prefixes = prefix_map.get(region, ())
            active_series = [(k, m) for k, m in active_series if any(k.startswith(p) for p in prefixes)]
        if not active_series:
            continue

        if first:
            ws = wb.active
            ws.title = cat_info['label']
            first = False
        else:
            ws = wb.create_sheet(cat_info['label'])

        # Title
        ws.cell(row=1, column=1, value=f'{cat_info["label"]} — Insurance Inflation Indicators')
        ws.cell(row=1, column=1).font = Font(bold=True, size=14, color='1F3864')
        ws.cell(row=2, column=1, value=f'{comp_label}, {freq_label}. Source: ONS, Eurostat. Auto-refreshes every 24h.')
        ws.cell(row=2, column=1).font = Font(italic=True, size=10, color='6B7280')

        # Transform data based on freq/comparison params
        transformed = {}
        for s_key, s_meta in active_series:
            is_quarterly = s_meta.get('freq') == 'Q'

            if comparison == 'qoq':
                raw = series_raw.get(s_key, [])
                if raw:
                    transformed[s_key] = compute_qoq(raw, is_quarterly)
                else:
                    transformed[s_key] = []
            else:
                pts = series.get(s_key, [])
                if freq == 'quarterly' and not is_quarterly:
                    transformed[s_key] = aggregate_monthly_to_quarterly(pts)
                else:
                    transformed[s_key] = pts

        # Collect all unique dates
        all_dates = set()
        for s_key, _ in active_series:
            for pt in transformed.get(s_key, []):
                all_dates.add(pt['date'])
        sorted_dates = sorted(all_dates)

        # Build lookup: {series_key: {date: value}}
        lookups = {}
        for s_key, _ in active_series:
            lookups[s_key] = {pt['date']: pt['value'] for pt in transformed.get(s_key, [])}

        # Header row: Date | Series1 | Series2 | ...
        row_num = 4
        ws.cell(row=row_num, column=1, value='Date').font = header_font
        ws.cell(row=row_num, column=1).fill = header_fill
        for col, (s_key, s_meta) in enumerate(active_series, 2):
            approx = ' *' if s_meta.get('approximate') else ''
            cell = ws.cell(row=row_num, column=col, value=f'{s_meta.get("label", s_key)}{approx}')
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = Alignment(horizontal='center', wrap_text=True)

        # Source row
        row_num += 1
        ws.cell(row=row_num, column=1, value='Source').font = Font(italic=True, size=9, color='6B7280')
        for col, (s_key, s_meta) in enumerate(active_series, 2):
            display_freq = 'Q' if freq == 'quarterly' or comparison == 'qoq' else s_meta.get('freq', 'M')
            ws.cell(row=row_num, column=col, value=f'{s_meta.get("source", "")} ({display_freq})').font = Font(italic=True, size=9, color='6B7280')

        # Data rows: one row per date, all series as columns
        row_num += 1
        for i, date_str in enumerate(sorted_dates):
            ws.cell(row=row_num, column=1, value=date_str)
            fill = alt_fill if i % 2 == 0 else None
            if fill:
                ws.cell(row=row_num, column=1).fill = fill
            for col, (s_key, _) in enumerate(active_series, 2):
                val = lookups[s_key].get(date_str)
                cell = ws.cell(row=row_num, column=col)
                if val is not None:
                    cell.value = val
                    cell.number_format = '0.00'
                if fill:
                    cell.fill = fill
            row_num += 1

        # Column widths
        ws.column_dimensions['A'].width = 12
        from openpyxl.utils import get_column_letter
        for col in range(2, len(active_series) + 2):
            ws.column_dimensions[get_column_letter(col)].width = 22

        # Footnote for approximate series
        has_approx = any(m.get('approximate') for _, m in active_series)
        if has_approx:
            row_num += 1
            ws.cell(row=row_num, column=1, value='* Approximate proxy (nearest available COICOP code)').font = Font(italic=True, size=9, color='6B7280')

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    today = datetime.utcnow().strftime('%Y-%m-%d')
    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name=f'insurance_inflation_{region}_{freq}_{comparison}_{today}.xlsx'
    )
