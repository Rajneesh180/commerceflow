"""Verify the HTTP session contract against an actual PostgreSQL ledger and Kafka broker."""
import json
import sys
import time
import urllib.request
import uuid
from decimal import Decimal

origin = sys.argv[1].rstrip("/")
token = str(uuid.uuid4())
def api(path, method="GET", session=token):
    req = urllib.request.Request(origin+path, method=method, headers={"Authorization":"Bearer "+session})
    with urllib.request.urlopen(req, timeout=30) as res:
        if path == "/metrics":
            return res.read().decode()
        return json.load(res)

assert api("/session")["entries"] == []
for offset in range(0, 1000, 25):
    mode = "row" if offset % 50 == 0 else "bulk"
    fault = {0:"rollback",25:"ack",50:"duplicate"}.get(offset, "none")
    api(f"/batch?offset={offset}&count=25&mode={mode}&fault={fault}", "POST")
assert not api("/session", session=str(uuid.uuid4()))["entries"]
for i in range(90):
    state=api("/session")
    if state["receipts"] == 1000 and state["pending"] == 0:
        break
    time.sleep(1)
assert len(dict(state["entries"])) == 1000 and Decimal(state["net"]) == Decimal("21462.73"), state.keys()
assert state["receipts"] == 1000 and state["pending"] == 0, (state["receipts"],state["pending"])
assert state["retries"] == 2 and sum(n-1 for _,n in state["entries"]) == 50
assert "commerceflow_consumer_receipts 1000" in api("/metrics")
print("1000 source lines reconciled after both ingestion modes and three isolated faults; 1000 Kafka receipts")
assert state["mismatches"] == 0
assert state["projectionMismatches"] == state["payloadMismatches"] == 0
print("Independent Kafka daily aggregates and all receipt payloads match the source ledger")
api("/reset", "POST")
assert api("/session")["entries"] == []
