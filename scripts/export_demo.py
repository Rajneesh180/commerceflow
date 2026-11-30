"""Publish a bounded, customer-ID-free sample from the verified UCI workbook."""
import base64
from decimal import Decimal
import hashlib
import json
from pathlib import Path

source = Path("data/events.tsv")
manifest = json.loads(source.with_suffix(".manifest.json").read_text())
expected = "bcbe73b35f5b7babf197fb0cb983a11f5d9ff929078d4aa53d171b1f2df2e980"
assert manifest["workbook_sha256"] == expected
assert hashlib.sha256(source.read_bytes()).hexdigest() == manifest["events_sha256"]
rows = []
for line in source.read_text().splitlines():
    event_id, invoice, sku, when, quantity, price = line.split("\t")
    invoice = base64.b64decode(invoice).decode()
    sku = base64.b64decode(sku).decode()
    quantity = int(quantity)
    value = Decimal(price) * quantity
    rows.append([event_id, invoice, sku, when, quantity, price, format(value, "f"), invoice.lower().startswith("c")])
assert len(rows) == manifest["accepted"] == 1000
assert len({r[0] for r in rows}) == len(rows)
assert sum(Decimal(r[6]) for r in rows) == Decimal(manifest["net_line_value_gbp"])
scale = max(0, max(-Decimal(r[6]).as_tuple().exponent for r in rows))
meta = {"workbook_sha256": expected, "source": manifest["source"], "records": len(rows),
        "net_line_value_gbp": manifest["net_line_value_gbp"], "scale": scale,
        "events_sha256": manifest["events_sha256"], "columns": ["event_id","invoice","sku","timestamp","quantity","unit_price_gbp","line_value_gbp","cancellation"]}
sample = {"meta": meta, "rows": rows}
Path("demo/replay-data.json").write_text(json.dumps(sample, ensure_ascii=True, separators=(",", ":")) + "\n")
# Log compact JSON records so a connector can verify and transfer this exact sample.
print("SAMPLE_META " + json.dumps(meta, separators=(",", ":")))
for row in rows:
    print("SAMPLE_ROW " + json.dumps(row, ensure_ascii=True, separators=(",", ":")))
print("SAMPLE_COMPLETE " + str(len(rows)))
