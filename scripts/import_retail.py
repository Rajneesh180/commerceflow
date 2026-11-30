"""Normalize the official UCI workbook, retaining source row identity."""
import argparse
import base64
from collections import Counter
from datetime import datetime
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import shutil
import urllib.request
import zipfile
from openpyxl import load_workbook

URL = 'https://archive.ics.uci.edu/static/public/502/online%2Bretail%2Bii.zip'

def text(value):
    if value is None:
        raise ValueError('missing identifier')
    value = str(value).strip()
    if not value or len(value) > 256 or '\0' in value:
        raise ValueError('invalid identifier')
    return value

def normalize(row, source, sheet, line):
    invoice, sku, _, qty, when, price, *_ = row
    invoice, sku = text(invoice), text(sku)
    qty, price = Decimal(str(qty)), Decimal(str(price))
    if not qty.is_finite() or qty != qty.to_integral_value() or not -(2**63) <= qty < 2**63:
        raise ValueError('invalid quantity')
    if not price.is_finite() or not isinstance(when, datetime) or when.tzinfo is not None:
        raise ValueError('invalid price or timestamp')
    event = hashlib.sha256(f'{source}\0{sheet}\0{line}'.encode()).hexdigest()
    return [event, base64.b64encode(invoice.encode()).decode(),
            base64.b64encode(sku.encode()).decode(), when.isoformat(), str(int(qty)), format(price, 'f')]

def sha256(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()

def main():
    p = argparse.ArgumentParser()
    p.add_argument('--workbook', type=Path, default=Path('data/online_retail_II.xlsx'))
    p.add_argument('--download', action='store_true')
    p.add_argument('--output', type=Path, default=Path('data/events.tsv'))
    p.add_argument('--limit', type=int, default=0, help='accepted rows; zero means full workbook')
    args = p.parse_args()
    if args.limit < 0:
        p.error('limit must be nonnegative')
    args.workbook.parent.mkdir(parents=True, exist_ok=True)
    if args.download and not args.workbook.exists():
        archive = args.workbook.with_suffix('.zip')
        urllib.request.urlretrieve(URL, archive)
        with zipfile.ZipFile(archive) as z:
            member = next(n for n in z.namelist() if n.lower().endswith('online_retail_ii.xlsx'))
            with z.open(member) as src, args.workbook.open('wb') as dst:
                shutil.copyfileobj(src, dst)
    digest = sha256(args.workbook)
    workbook = load_workbook(args.workbook, read_only=True, data_only=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    accepted = rejected = units = cancellations = 0
    reasons = Counter()
    value = Decimal(0)
    with args.output.open('w', encoding='utf-8', newline='') as out:
        for sheet in workbook:
            rows = iter(sheet.values)
            header = next(rows)
            actual = [str(x).lower().replace(' ', '') for x in header[:6]]
            if actual not in [['invoice','stockcode','description','quantity','invoicedate','price'], ['invoiceno','stockcode','description','quantity','invoicedate','unitprice']]:
                raise ValueError(f'unexpected workbook columns: {header}')
            for line, row in enumerate(rows, 2):
                try:
                    fields = normalize(row, digest, sheet.title, line)
                except (ValueError, TypeError, InvalidOperation) as err:
                    rejected += 1
                    reasons[type(err).__name__] += 1
                    continue
                out.write('\t'.join(fields) + '\n')
                accepted += 1
                units += int(fields[4])
                value += Decimal(fields[4]) * Decimal(fields[5])
                cancellations += str(row[0]).strip().lower().startswith('c')
                if args.limit and accepted >= args.limit:
                    break
            if args.limit and accepted >= args.limit:
                break
    workbook.close()
    if not accepted:
        raise RuntimeError('No valid source rows')
    manifest = {'source': URL, 'workbook_sha256': digest, 'accepted': accepted,
                'rejected': rejected, 'rejected_reasons': dict(reasons),
                'net_units': units, 'net_line_value_gbp': str(value), 'cancellation_lines': cancellations,
                'limit': args.limit, 'events_sha256': sha256(args.output)}
    args.output.with_suffix('.manifest.json').write_text(json.dumps(manifest, indent=2)+'\n')
    print(json.dumps(manifest, indent=2))

if __name__ == '__main__':
    main()
