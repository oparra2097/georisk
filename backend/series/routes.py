"""HTTP API for the data engine.

GET /api/series/search  ?q=&source=&region=&category=&frequency=&limit=&offset=
GET /api/series/data    ?ids=a,b&t=pct_yoy,level&freq=Q&how=mean&start=&end=
GET /api/series/export  same params as /data, plus format=xlsx|csv
GET /api/series/meta    ?ids=a,b   names/units without loading data
GET /api/series/options transforms and frequencies for the UI
"""
import csv
import io
from datetime import datetime

from flask import Blueprint, jsonify, request, send_file

from backend.series import engine

series_bp = Blueprint('series', __name__, url_prefix='/api/series')

MAX_SERIES = 12


@series_bp.route('/search')
def search():
    filters = {f: request.args.get(f, '').strip() for f in engine.FACETS}
    try:
        limit = max(1, min(int(request.args.get('limit', 50)), 200))
        offset = max(0, int(request.args.get('offset', 0)))
    except ValueError:
        return jsonify({'error': 'limit/offset must be integers'}), 400
    return jsonify(engine.search(request.args.get('q', ''), filters, limit, offset))


def _requested():
    ids = [i.strip() for i in request.args.get('ids', '').split(',') if i.strip()][:MAX_SERIES]
    ts = [t.strip() for t in request.args.get('t', '').split(',')]
    freq = request.args.get('freq', '').strip().upper() or None
    if freq and freq not in engine.FREQ_PANDAS:
        freq = None
    how = request.args.get('how', 'mean') if request.args.get('how') in ('mean', 'last', 'sum') else 'mean'
    start = request.args.get('start') or None
    end = request.args.get('end') or None
    out, errors = [], []
    for i, sid in enumerate(ids):
        t = ts[i] if i < len(ts) and ts[i] else (ts[0] if len(ts) == 1 and ts[0] else 'level')
        if t not in engine.TRANSFORMS:
            t = 'level'
        try:
            out.append(engine.get_series(sid, t, freq, how, start, end))
        except KeyError:
            errors.append({'id': sid, 'error': 'unknown series'})
        except Exception as e:  # noqa: BLE001
            errors.append({'id': sid, 'error': f'could not load: {e}'})
    return ids, out, errors


@series_bp.route('/data')
def data():
    ids, out, errors = _requested()
    if not ids:
        return jsonify({'error': 'ids parameter required'}), 400
    return jsonify({'series': out, 'errors': errors})


@series_bp.route('/export')
def export():
    ids, out, errors = _requested()
    if not out:
        return jsonify({'error': 'no series to export', 'errors': errors}), 400
    stamp = datetime.utcnow().strftime('%Y%m%d')
    if request.args.get('format') == 'csv':
        dates = sorted({d for s in out for d, _ in s['points']})
        lookup = [dict((d, v) for d, v in s['points']) for s in out]
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(['date'] + [f"{s['meta']['name']} ({s['transform_label']})" for s in out])
        for d in dates:
            w.writerow([d] + [lk.get(d, '') for lk in lookup])
        return send_file(io.BytesIO(buf.getvalue().encode('utf-8')), mimetype='text/csv',
                         as_attachment=True, download_name=f'parramacro-series-{stamp}.csv')
    wb = engine.export_xlsx(out)
    bio = io.BytesIO()
    wb.save(bio)
    bio.seek(0)
    return send_file(bio, as_attachment=True, download_name=f'parramacro-series-{stamp}.xlsx',
                     mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')


@series_bp.route('/meta')
def meta():
    ids = [i.strip() for i in request.args.get('ids', '').split(',') if i.strip()][:MAX_SERIES]
    return jsonify({'series': [m for m in (engine.get_meta(i) for i in ids) if m]})


@series_bp.route('/options')
def options():
    return jsonify({
        'transforms': [{'id': k, 'label': v} for k, v in engine.TRANSFORMS.items()],
        'frequencies': [{'id': '', 'label': 'Native'}, {'id': 'W', 'label': 'Weekly'},
                        {'id': 'M', 'label': 'Monthly'}, {'id': 'Q', 'label': 'Quarterly'},
                        {'id': 'A', 'label': 'Annual'}],
    })
