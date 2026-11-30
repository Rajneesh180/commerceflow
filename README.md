# CommerceFlow — Retail Transaction Replay & Reconciliation

Java 21 and PostgreSQL transaction processing lab using actual retail records. Work in progress; no production traffic or throughput claims.

## Source

[UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) (Chen, D., 2012; DOI 10.24432/C5CG6D; CC BY 4.0) reports 1,067,371 historical retail transaction lines from 2009–2011. The importer retains signed quantities, decimal GBP prices and source invoice timestamps, drops customer identifiers, hashes the workbook and normalized input, and reports rejected rows. Event identity is derived from the exact workbook hash, sheet and row; identical-looking source rows are preserved. A different workbook revision is a different source, not a replay. Net line value is not necessarily settled revenue. No fabricated business records or stock balances.

## Current architecture

Source workbook → bounded concurrent Java replay → PostgreSQL immutable event ledger + daily aggregates + transactional outbox, committed atomically.

Unique event IDs prevent duplicate business effects. A different payload under an existing ID fails the batch. PostgreSQL row locking serializes competing aggregate changes. Bounded batches and retries protect against transient connection failures and deadlocks. The durable outbox is not yet connected to a message broker.

## Reproduce

Requires Java 21, Maven, Python 3.12 and Docker Compose.

```sh
export DB_PASSWORD="$(openssl rand -hex 24)"
docker compose up -d --wait
python -m pip install openpyxl==3.1.5
python scripts/import_retail.py --download --limit 10000
mvn -q package dependency:copy-dependencies
java -cp 'target/classes:target/dependency/*' commerceflow.Main replay data/events.tsv 4
java -cp 'target/classes:target/dependency/*' commerceflow.Main replay data/events.tsv 4
java -cp 'target/classes:target/dependency/*' commerceflow.Main verify > data/verification.json
python scripts/reconcile.py data/events.manifest.json data/verification.json
```

Omit the limit for full replay. Use a fresh disposable database for each benchmark. Repeating the same source should add zero events. Reconciliation compares source counts, signed quantities, cancellation counts and exact decimal value with the database, and recomputes daily aggregates from immutable events. CLI throughput includes input parsing, database connections and commits; it is not request latency.

## Verification and next milestones

[CI](https://github.com/Rajneesh180/commerceflow/actions) is configured to fetch and replay 10,000 actual records twice and publish measured evidence. Results are pending. Next: full data workload and baseline comparison, broker delivery and consumer deduplication, crash recovery, and a read-only operations console. Inventory reservation requires actual stock data and is not implemented. No live deployment yet.
