#!/usr/bin/env python3
"""
Ingest Tellimer's extension-universe PD backtest xlsx into a
repo-committed CSV our own backtest can join against.

Input:  user-provided xlsx (default path points at the sandbox
        upload; pass --in to point at your copy).
Output: data/benchmarks/tellimer_extension_pds.csv with columns
        iso3, country, date (YYYY-MM-DD), pd_1y, pd_3y, pd_5y.

The source xlsx uses English country names; we map those to ISO3
via a small hand-curated table below. The 42 countries in the
Extension universe are stable (same list as Tellimer's published
universe); if Tellimer ever adds a country, append it here.

Run locally:
    python scripts/ingest_tellimer_extension.py \\
        --in /root/.claude/uploads/.../extension_backtest_1yr_3yr_5yr.xlsx

Or just:
    python scripts/ingest_tellimer_extension.py
and it'll look in the default location.
"""

from __future__ import annotations

import argparse
import csv
import os
import sys

try:
    import openpyxl
except ImportError:
    sys.stderr.write("openpyxl missing; `pip install openpyxl` first\n")
    sys.exit(1)


# 42 Tellimer-extension-universe countries, English name → ISO3.
# Verified against the uploaded file's country list.
COUNTRY_TO_ISO3 = {
    'Algeria': 'DZA',
    'Bangladesh': 'BGD',
    'Bhutan': 'BTN',
    'Bosnia and Herzegovina': 'BIH',
    'Botswana': 'BWA',
    'Burkina Faso': 'BFA',
    'Burundi': 'BDI',
    'Cabo Verde': 'CPV',
    'Cambodia': 'KHM',
    'Chad': 'TCD',
    'Comoros': 'COM',
    'Djibouti': 'DJI',
    'Eritrea': 'ERI',
    'Eswatini': 'SWZ',
    'Fiji': 'FJI',
    'Guinea': 'GIN',
    'Guinea-Bissau': 'GNB',
    'Guyana': 'GUY',
    'Haiti': 'HTI',
    'India': 'IND',
    'Iran': 'IRN',
    'Lesotho': 'LSO',
    'Liberia': 'LBR',
    'Madagascar': 'MDG',
    'Malawi': 'MWI',
    'Mali': 'MLI',
    'Mauritania': 'MRT',
    'Mauritius': 'MUS',
    'Moldova': 'MDA',
    'Nepal': 'NPL',
    'Nicaragua': 'NIC',
    'Niger': 'NER',
    'São Tomé and Príncipe': 'STP',
    'Sierra Leone': 'SLE',
    'Tanzania': 'TZA',
    'Thailand': 'THA',
    'The Gambia': 'GMB',
    'Timor-Leste': 'TLS',
    'Turkmenistan': 'TKM',
    'Uganda': 'UGA',
    'Yemen': 'YEM',
    'Zimbabwe': 'ZWE',
}


DEFAULT_IN = '/root/.claude/uploads/63e67795-8361-52e0-9200-cd64ec2b1256/b9ff1643-extension_backtest_1yr_3yr_5yr.xlsx'
DEFAULT_OUT = 'data/benchmarks/tellimer_extension_pds.csv'


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--in', dest='in_path', default=DEFAULT_IN,
                    help='Input xlsx path')
    ap.add_argument('--out', default=DEFAULT_OUT,
                    help='Output CSV path (repo-relative)')
    args = ap.parse_args()

    if not os.path.exists(args.in_path):
        sys.stderr.write(f'Input not found: {args.in_path}\n')
        return 1

    wb = openpyxl.load_workbook(args.in_path, data_only=True, read_only=True)
    if 'Extension backtest' not in wb.sheetnames:
        sys.stderr.write(f'Expected sheet "Extension backtest", got {wb.sheetnames}\n')
        return 2
    ws = wb['Extension backtest']
    rows = list(ws.iter_rows(values_only=True))
    header = rows[0]
    if tuple(header) != ('Sovereign', 'Date', '1yr PD', '3yr PD', '5yr PD'):
        sys.stderr.write(f'Unexpected header: {header}\n')
        return 3

    os.makedirs(os.path.dirname(args.out), exist_ok=True)

    unmapped: set[str] = set()
    n_written = 0
    n_skipped = 0
    with open(args.out, 'w', newline='') as fh:
        writer = csv.writer(fh)
        writer.writerow(['iso3', 'country', 'date', 'pd_1y', 'pd_3y', 'pd_5y'])
        for sovereign, date, p1, p3, p5 in rows[1:]:
            if not sovereign or not date or p1 is None:
                n_skipped += 1
                continue
            iso3 = COUNTRY_TO_ISO3.get(sovereign)
            if not iso3:
                unmapped.add(sovereign)
                n_skipped += 1
                continue
            date_str = date.strftime('%Y-%m-%d') if hasattr(date, 'strftime') else str(date)
            writer.writerow([
                iso3,
                sovereign,
                date_str,
                f'{float(p1):.6f}',
                f'{float(p3):.6f}' if p3 is not None else '',
                f'{float(p5):.6f}' if p5 is not None else '',
            ])
            n_written += 1

    print(f'Wrote {n_written} rows → {args.out}')
    if n_skipped:
        print(f'Skipped {n_skipped} rows (missing PD or sovereign)')
    if unmapped:
        print(f'UNMAPPED sovereigns (add to COUNTRY_TO_ISO3): {sorted(unmapped)}')
        return 4
    return 0


if __name__ == '__main__':
    sys.exit(main())
