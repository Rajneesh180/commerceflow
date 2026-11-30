import json, sys
from decimal import Decimal
with open(sys.argv[1]) as f:
    manifest = json.load(f)
with open(sys.argv[2]) as f:
    actual = json.load(f)
assert actual['ledger_lines'] == actual['outbox_events'] == manifest['accepted']
assert actual['mismatched_days'] == 0
assert actual['net_units'] == manifest['net_units']
assert actual['cancellation_lines'] == manifest['cancellation_lines']
assert Decimal(actual['net_line_value_gbp']) == Decimal(manifest['net_line_value_gbp'])
print('Source manifest and database reconciled')
