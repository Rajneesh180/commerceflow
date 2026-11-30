# CommerceFlow — Retail Transaction Replay & Reconciliation

Java 21 and PostgreSQL transaction processing lab using actual retail records. Work in progress; no production traffic or throughput claims.

## Source

[UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) (Chen, D., 2012; DOI 10.24432/C5CG6D; CC BY 4.0) reports 1,067,371 historical retail transaction lines from 2009–2011. The importer retains signed quantities, decimal GBP prices and source invoice timestamps, drops customer identifiers, hashes the workbook and normalized input, and reports rejected rows. Event identity is derived from the exact workbook hash, sheet and row; identical-looking source rows are preserved. A different workbook revision is a different source, not a replay. Net line value is not necessarily settled revenue. No fabricated business records or stock balances.

## Current architecture

Source workbook → bounded concurrent Java replay → PostgreSQL immutable event ledger + daily aggregates + transactional outbox, committed atomically.

Unique event IDs prevent duplicate business effects. A different payload under an existing ID fails the batch. PostgreSQL row locking serializes competing aggregate changes. Bounded batches and retries protect against transient connection failures and deadlocks. The outbox publisher claims rows with PostgreSQL SKIP LOCKED, waits for Kafka acknowledgement and then marks delivery. A consumer commits an idempotent receipt and separate daily projection before committing Kafka offsets. Delivery is at least once; duplicate business effects are prevented by the receipt primary key. The broker is optional in Compose and uses one node, not a high-availability cluster.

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

[CI](https://github.com/Rajneesh180/commerceflow/actions) is configured to fetch and replay 10,000 actual records twice and publish measured evidence. The [10,000-record run](https://github.com/Rajneesh180/commerceflow/actions/runs/46395564137) passed: 1,962.396 lines/s, 0 new entries on repeat, 0 mismatched days, GBP 193,145.08 net line value. The full benchmark is a separate workflow. Kafka crash tests are implemented but their latest CI results are pending. Next: measured recovery and performance, and a read-only operations console. Inventory reservation requires actual stock data and is not implemented. No live deployment yet.

## Kafka recovery experiment

Run against a fresh local database after replaying the real dataset:

```sh
docker compose --profile broker up -d --wait
java -cp 'target/classes:target/dependency/*' commerceflow.Broker publish
java -cp 'target/classes:target/dependency/*' commerceflow.Broker consume
java -cp 'target/classes:target/dependency/*' commerceflow.Broker verify
```

CI injects actual process exits after broker acknowledgement but before outbox acknowledgement, and after the consumer database commit but before offset commit. The next process invocation resends or reconsumes the affected records. The verification checks every payload and daily aggregate, not just message counts. These are controlled process crashes, not simulated retail transactions. The commands drain a finite replay, rather than run a continuous service. Use disposable volumes for experiments; schema additions must be applied explicitly to an existing database. Local plaintext Kafka is not intended for public exposure.

## Set-based replay optimization

The default `row` mode preserves the original baseline. Add `bulk` after the worker count to use set-based SQL: insert the whole batch, aggregate only new rows by day, and write outbox entries in one statement. A second statement validates all event identities and payload hashes before committing. A conflicting ID rolls back the complete transaction. This reduces round trips and repeated daily-row updates without weakening deduplication.

CI compares both modes on the same 10,000 source lines and resets tables between initial runs. The timings include queueing, connection setup, retries and database commits for each batch (up to 128 lines). Reported p50/p95/p99 are batch completion times using nearest-rank percentiles, not HTTP request latency. Initial CI timings are exploratory single trials; the optimization requires successful reconciliation and repeated full-workload trials before claiming a speedup.
