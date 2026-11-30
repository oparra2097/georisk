#!/usr/bin/env python3
"""
Head-to-head: our model vs Tellimer's extension PDs.

Inputs
------
- data/benchmarks/tellimer_extension_pds.csv    — produced by
  scripts/ingest_tellimer_extension.py from Tellimer's uploaded xlsx.
- data/cache/backtest/backtest_predictions_<h>y.json — produced by
  scripts/backtest_credit_default.py --emit-predictions.
- data/sovereign_defaults.csv                   — ground-truth
  default events (iso3, start_year, end_year, ...).

Output
------
- data/benchmarks/vs_tellimer_report.json  — machine-readable
- data/benchmarks/vs_tellimer_<YYYY-MM-DD>.md — human-readable

Alignment
---------
- Our backtest produces (iso3, year, pd) at calendar-year cadence.
- Tellimer's file is monthly. We take the Dec-31 snapshot per
  (iso3, year) so both models are evaluated at the same as-of.
- A row is scored iff both models have a PD for that (iso3, year).
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from collections import defaultdict
from datetime import date


# ── IO helpers ────────────────────────────────────────────────────────

def load_tellimer_pds(path: str) -> dict:
    """Return { (iso3, year): {'pd_1y': ..., 'pd_3y': ..., 'pd_5y': ...} }
    using the December month of each year (end-of-year snapshot)."""
    by_month = defaultdict(dict)
    with open(path, newline='') as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            iso3 = row['iso3']
            date_str = row['date']
            y = int(date_str[:4])
            m = int(date_str[5:7])
            by_month[(iso3, y)][m] = {
                'pd_1y': float(row['pd_1y']) if row.get('pd_1y') else None,
                'pd_3y': float(row['pd_3y']) if row.get('pd_3y') else None,
                'pd_5y': float(row['pd_5y']) if row.get('pd_5y') else None,
            }
    result = {}
    for (iso3, y), months in by_month.items():
        pick_m = 12 if 12 in months else max(months)
        result[(iso3, y)] = months[pick_m]
    return result


def load_our_predictions(path: str) -> list:
    with open(path) as fh:
        return json.load(fh).get('predictions', [])


def load_defaults(path: str, event_types: set | None = None) -> dict:
    """Return { iso3: [(start_year, end_year_or_None), ...] }. Schema-flex.
    Skips leading `#` comment lines (CRAG CSV header convention).

    ``event_types`` optional set filter on the ``event_type`` column.
    Default None keeps every row. Pass e.g. {'default','restructuring'}
    to exclude Paris Club minor-arrears events that bias AUC on frontier
    sovereigns where every year has some technical arrears.
    """
    spells = defaultdict(list)
    with open(path, newline='') as fh:
        lines = [ln for ln in fh if not ln.lstrip().startswith('#')]
    reader = csv.DictReader(lines)
    for row in reader:
        iso3 = (row.get('iso3') or row.get('ISO3') or '').strip()
        if not iso3:
            continue
        if event_types is not None:
            et = (row.get('event_type') or '').strip().lower()
            if et not in event_types:
                continue
        start = (row.get('start_year') or row.get('year') or
                 row.get('default_year') or '').strip()
        end = (row.get('end_year') or row.get('resolution_year') or '').strip()
        try:
            start_y = int(start) if start else None
        except ValueError:
            start_y = None
        try:
            end_y = int(end) if end else None
        except ValueError:
            end_y = None
        if start_y:
            spells[iso3].append((start_y, end_y))
    return dict(spells)


# ── Labelling + metrics ───────────────────────────────────────────────

def label_for_horizon(iso3, obs_year, horizon, defaults):
    """1 = default starts in (obs_year, obs_year+horizon].
    0 = no default in window.
    None = observation itself during an existing spell (can't predict)."""
    spells = defaults.get(iso3, [])
    for start, end in spells:
        end_eff = end if end else start
        if start <= obs_year <= end_eff:
            return None
    for start, end in spells:
        if obs_year < start <= obs_year + horizon:
            return 1
    return 0


def auc(labels, scores):
    pos = sum(labels)
    neg = len(labels) - pos
    if pos == 0 or neg == 0:
        return None
    order = sorted(range(len(scores)), key=lambda i: -scores[i])
    tp = fp = 0
    prev_score = None
    tpr_fpr = [(0.0, 0.0)]
    for i in order:
        if prev_score is not None and scores[i] != prev_score:
            tpr_fpr.append((tp / pos, fp / neg))
        if labels[i] == 1:
            tp += 1
        else:
            fp += 1
        prev_score = scores[i]
    tpr_fpr.append((tp / pos, fp / neg))
    area = 0.0
    for i in range(1, len(tpr_fpr)):
        x1, x2 = tpr_fpr[i - 1][1], tpr_fpr[i][1]
        y1, y2 = tpr_fpr[i - 1][0], tpr_fpr[i][0]
        area += (x2 - x1) * (y1 + y2) / 2.0
    return area


def brier(labels, scores):
    return sum((s - l) ** 2 for s, l in zip(scores, labels)) / max(1, len(labels))


def calibration_bins(labels, scores):
    bins = [(0.0, 0.02), (0.02, 0.05), (0.05, 0.10),
            (0.10, 0.20), (0.20, 0.50), (0.50, 1.01)]
    out = []
    for lo, hi in bins:
        in_bin = [(s, l) for s, l in zip(scores, labels) if lo <= s < hi]
        n = len(in_bin)
        if n:
            mean_pd = sum(s for s, _ in in_bin) / n
            event = sum(l for _, l in in_bin) / n
        else:
            mean_pd = event = None
        out.append({
            'bin': f'[{int(lo*100)}%, {int(hi*100) if hi <= 1 else 100}%)',
            'n': n,
            'mean_pd': round(mean_pd, 4) if mean_pd is not None else None,
            'observed_default_rate': round(event, 4) if event is not None else None,
        })
    return out


def event_time_at_threshold(labels, scores, threshold):
    tp = fp = fn = tn = 0
    for s, l in zip(scores, labels):
        pred = 1 if s >= threshold else 0
        if pred == 1 and l == 1: tp += 1
        elif pred == 1 and l == 0: fp += 1
        elif pred == 0 and l == 1: fn += 1
        else: tn += 1
    pos = tp + fn
    neg = fp + tn
    return {
        'threshold': threshold, 'n': len(labels),
        'tp': tp, 'fp': fp, 'fn': fn, 'tn': tn,
        'true_signal_rate': round(tp / pos, 4) if pos else None,
        'false_alarm_rate': round(fp / neg, 4) if neg else None,
        'precision':        round(tp / (tp + fp), 4) if (tp + fp) else None,
    }


# ── Pipeline ───────────────────────────────────────────────────────────

def score_one_horizon(h, predictions_dir, tellimer_pds, defaults):
    path = os.path.join(predictions_dir, f'backtest_predictions_{h}y.json')
    if not os.path.exists(path):
        return {'horizon_years': h, 'error': f'missing {path}'}

    our_preds = load_our_predictions(path)
    our_by_iy = {(p['iso3'], int(p['year'])): float(p['pd']) for p in our_preds}

    overlap = []
    for (iso3, year), tel in tellimer_pds.items():
        tel_pd = tel.get(f'pd_{h}y')
        if tel_pd is None:
            continue
        our_pd = our_by_iy.get((iso3, year))
        if our_pd is None:
            continue
        label = label_for_horizon(iso3, year, h, defaults)
        if label is None:
            continue
        overlap.append({'iso3': iso3, 'year': year,
                        'our_pd': our_pd, 'tel_pd': tel_pd, 'label': label})

    n = len(overlap)
    if n == 0:
        return {'horizon_years': h, 'error': 'no overlap rows', 'n_overlap': 0}

    our_scores = [r['our_pd'] for r in overlap]
    tel_scores = [r['tel_pd'] for r in overlap]
    labels = [r['label'] for r in overlap]
    positives = sum(labels)

    return {
        'horizon_years': h,
        'n_overlap': n,
        'n_positives': positives,
        'base_rate': round(positives / n, 4),
        'countries': sorted(set(r['iso3'] for r in overlap)),
        'our_model': {
            'auc': auc(labels, our_scores),
            'brier': round(brier(labels, our_scores), 4),
            'calibration': calibration_bins(labels, our_scores),
            'threshold_30': event_time_at_threshold(labels, our_scores, 0.30),
        },
        'tellimer': {
            'auc': auc(labels, tel_scores),
            'brier': round(brier(labels, tel_scores), 4),
            'calibration': calibration_bins(labels, tel_scores),
            'threshold_30': event_time_at_threshold(labels, tel_scores, 0.30),
        },
    }


def write_markdown_report(report, path):
    lines = [
        '# Head-to-head: our sovereign-default model vs Tellimer extension',
        '',
        f'_As of {report["as_of"]} · {report["n_countries_evaluated"]} '
        f'sovereigns · method={report["method"]}_',
        '',
        '## Headline',
        '',
        '| Horizon | n obs | base rate | Our AUC | Tellimer AUC | Our Brier | Tellimer Brier |',
        '|---:|---:|---:|---:|---:|---:|---:|',
    ]
    for h in report['horizons']:
        if 'error' in h:
            lines.append(f'| {h["horizon_years"]}y | — | — | — | — | — | error: {h["error"]} |')
            continue
        auc_our = f'{h["our_model"]["auc"]:.3f}' if h['our_model']['auc'] is not None else '—'
        auc_tel = f'{h["tellimer"]["auc"]:.3f}' if h['tellimer']['auc'] is not None else '—'
        lines.append(
            f'| {h["horizon_years"]}y | {h["n_overlap"]} | '
            f'{h["base_rate"]*100:.2f}% | {auc_our} | {auc_tel} | '
            f'{h["our_model"]["brier"]:.4f} | {h["tellimer"]["brier"]:.4f} |'
        )

    for h in report['horizons']:
        if 'error' in h:
            continue
        lines += [
            '', '', f'## Horizon {h["horizon_years"]}y — detail', '',
            f'**Countries evaluated:** {len(h["countries"])} '
            f'({", ".join(h["countries"][:12])}…)',
            '',
            '### Calibration (our model)', '',
            '| Bin | n | Mean PD | Observed default rate |',
            '|:---|---:|---:|---:|',
        ]
        for cb in h['our_model']['calibration']:
            mp = f'{cb["mean_pd"]*100:.2f}%' if cb['mean_pd'] is not None else '—'
            rr = f'{cb["observed_default_rate"]*100:.2f}%' if cb['observed_default_rate'] is not None else '—'
            lines.append(f'| {cb["bin"]} | {cb["n"]} | {mp} | {rr} |')
        lines += ['',
                  '### Calibration (Tellimer)', '',
                  '| Bin | n | Mean PD | Observed default rate |',
                  '|:---|---:|---:|---:|']
        for cb in h['tellimer']['calibration']:
            mp = f'{cb["mean_pd"]*100:.2f}%' if cb['mean_pd'] is not None else '—'
            rr = f'{cb["observed_default_rate"]*100:.2f}%' if cb['observed_default_rate'] is not None else '—'
            lines.append(f'| {cb["bin"]} | {cb["n"]} | {mp} | {rr} |')
        lines += ['',
                  '### At PD ≥ 30% threshold', '',
                  '| Model | TP | FP | FN | TN | True-signal | False-alarm | Precision |',
                  '|:---|---:|---:|---:|---:|---:|---:|---:|']
        for name, blk in (('Our model', h['our_model']['threshold_30']),
                          ('Tellimer', h['tellimer']['threshold_30'])):
            lines.append(
                f'| {name} | {blk["tp"]} | {blk["fp"]} | {blk["fn"]} | {blk["tn"]} | '
                f'{(blk["true_signal_rate"] or 0)*100:.1f}% | '
                f'{(blk["false_alarm_rate"] or 0)*100:.2f}% | '
                f'{(blk["precision"] or 0)*100:.1f}% |'
            )

    lines += [
        '', '', '## Honest caveat', '',
        "Tellimer's extension-universe PDs come from a proprietary fit on a",
        "panel tuned for sovereigns with no agency rating. Our model was built",
        "mostly to track agency-rated sovereigns. On these 42 extension",
        "countries we may underperform Tellimer on AUC but catch different",
        "events (the Niger / Malawi tails our feature set targets). Read AUC",
        "*and* the per-event hit rate side-by-side.",
        '',
    ]

    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as fh:
        fh.write('\n'.join(lines) + '\n')
    print(f'Wrote {path}')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--horizons', default='1,3,5')
    ap.add_argument('--predictions-dir', default='data/cache/backtest')
    ap.add_argument('--tellimer-csv', default='data/benchmarks/tellimer_extension_pds.csv')
    ap.add_argument('--defaults-csv', default='data/sovereign_defaults.csv')
    ap.add_argument('--event-types',
                    default='default,restructuring',
                    help='Comma list of event_type values to keep from the '
                         'defaults CSV. Default excludes paris_club + arrears '
                         'minor events that noise-flood frontier-sovereign '
                         'labels. Pass "all" to keep everything.')
    ap.add_argument('--out-json', default='data/benchmarks/vs_tellimer_report.json')
    ap.add_argument('--out-md', default='')
    args = ap.parse_args()

    today = date.today().isoformat()
    out_md = args.out_md or f'data/benchmarks/vs_tellimer_{today}.md'

    tellimer_pds = load_tellimer_pds(args.tellimer_csv)
    event_types = (None if args.event_types.strip().lower() == 'all'
                   else set(x.strip().lower() for x in args.event_types.split(',') if x.strip()))
    defaults = load_defaults(args.defaults_csv, event_types=event_types)

    horizons = [int(h) for h in args.horizons.split(',')]
    horizon_reports = [
        score_one_horizon(h, args.predictions_dir, tellimer_pds, defaults)
        for h in horizons
    ]

    all_countries = set()
    for hr in horizon_reports:
        all_countries.update(hr.get('countries', []))

    method = 'unknown'
    for h in horizons:
        pp = os.path.join(args.predictions_dir, f'backtest_predictions_{h}y.json')
        if os.path.exists(pp):
            with open(pp) as fh:
                method = json.load(fh).get('method', 'unknown')
            break

    report = {
        'as_of': today,
        'method': method,
        'n_countries_evaluated': len(all_countries),
        'horizons': horizon_reports,
    }

    os.makedirs(os.path.dirname(args.out_json), exist_ok=True)
    with open(args.out_json, 'w') as fh:
        json.dump(report, fh, indent=2)
    print(f'Wrote {args.out_json}')

    write_markdown_report(report, out_md)

    print(f'\nHead-to-head on {len(all_countries)} sovereigns:')
    for h in horizon_reports:
        if 'error' in h:
            print(f'  {h["horizon_years"]}y: {h["error"]}')
            continue
        ours = h['our_model']['auc']
        tel = h['tellimer']['auc']
        auc_cmp = (f'OUR {ours:.3f} vs TEL {tel:.3f}'
                   if (ours is not None and tel is not None) else 'n/a')
        print(f'  {h["horizon_years"]}y  n={h["n_overlap"]:>4}  '
              f'base_rate={h["base_rate"]*100:.2f}%   AUC: {auc_cmp}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
