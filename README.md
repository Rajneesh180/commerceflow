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

[CI](https://github.com/Rajneesh180/commerceflow/actions) is configured to fetch and replay 10,000 actual records twice and publish measured evidence. The [10,000-record run](https://github.com/Rajneesh180/commerceflow/actions/runs/46395564137) passed: 1,962.396 lines/s, 0 new entries on repeat, 0 mismatched days, GBP 193,145.08 net line value. The full benchmark is a separate workflow. The [full baseline benchmark](https://github.com/Rajneesh180/commerceflow/actions/runs/46395680518) passed all four trials: 1,067,371 accepted source rows, zero rejected, zero mismatched days, GBP 19,287,250.568 net line value, zero new entries on full repeat. The [optimization and broker recovery run](https://github.com/Rajneesh180/commerceflow/actions/runs/46398933515) passed on 10,000 rows; 173 duplicate deliveries after crash recovery, 10,000 receipts, zero pending outbox rows and zero mismatched payloads or days. Inventory reservation requires actual stock data and is not implemented.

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

## Measured results

| Experiment | Observed |
|---|---:|
| Full row replay, one worker, two trials | 3,324.312 / 3,914.273 lines/s |
| Full row replay, four workers, two trials | 3,657.865 / 4,031.873 lines/s |
| Full duplicate replay, four workers | 8,245.077 lines/s; zero new rows |
| 10k row versus bulk (four workers) | 1,950.607 → 4,310.290 lines/s |
| 10k p99 batch completion, row versus bulk | 1,143.722 → 576.144 ms |

The 2.21x improvement is a single paired 10k trial, not a demonstrated full-data speedup. The full optimization workflow repeats both modes twice with four workers against empty tables on the same runner.

## Local operations console

After importing and replaying data, run:

```sh
java -cp 'target/classes:target/dependency/*' commerceflow.Console
```

Open http://127.0.0.1:8080. The snapshot is queried from PostgreSQL, including independent ledger/day reconciliation, outbox progress, downstream receipt counts, and the latest 60 source transaction dates. The console binds to localhost and exposes no mutation or crash controls. The frontend uses native JavaScript, not React. API smoke testing is configured in CI; browser rendering has not yet been independently verified. The snapshot scans the ledger and is intended for on-demand diagnostics rather than high-frequency monitoring.

## Infrastructure failure experiments

CI stops Kafka before publication, verifies that publication does not report success while the broker is unavailable, and checks that all 10,000 outbox records remain pending. It restarts Kafka and runs the existing publisher/consumer crash recovery experiment. A PostgreSQL container restart is followed by source and broker reconciliation to verify persistence. The rollback test uses two deliberately altered fault inputs derived from a real event to exercise conflicts in both ingestion modes; it verifies that none of those inputs persists and that aggregates and outbox counts remain unchanged. These are controlled failure experiments, not production incident measurements. The [resilience run](https://github.com/Rajneesh180/commerceflow/actions/runs/46401626945) passed, including both rollback modes, 10,000 pending events retained during broker outage, and reconciliation after PostgreSQL restart.

## Observability

The local console exposes Prometheus text format at http://127.0.0.1:8080/metrics. Metrics are current database gauges (not monotonic counters): committed lines, pending outbox count, unique consumer receipts, oldest pending age, and database query health. A database error returns only `commerceflow_database_up 0`, rather than misleading zero business counts. Scrape at a modest interval because exact receipt counts scan the table. The replay JSON also includes retry attempts and batch percentiles.

The replay engine creates OpenTelemetry spans for each batch, with mode, batch size, newly acknowledged rows, retries, and errors. No customer identifiers, invoice data or credentials are exported in these attributes. The default OpenTelemetry API is no-op unless an SDK or Java agent is configured. CI verifies the span via an in-memory SDK exporter on a real duplicate event. A persistent Prometheus server or OTLP collector is not provisioned; local operators can configure a scraper for the loopback endpoint and an OpenTelemetry Java agent with their own collector. The [observability run](https://github.com/Rajneesh180/commerceflow/actions/runs/46402248175) passed the OpenTelemetry span and Prometheus metric assertions.

## Full-source optimization results (verified)

[CI run 46400714113](https://github.com/Rajneesh180/commerceflow/actions/runs/46400714113) — 1,067,371 real lines per trial, four workers, row/bulk/bulk/row order, fresh tables for each trial.

| Metric | Row median (2 trials) | Bulk median (2 trials) |
|---|---:|---:|
| Lines/s | 6,319.173 | 20,073.216 |
| Replay seconds | 168.944 | 53.188 |
| p99 batch completion (ms) | 289.467 | 86.046 |

3.18x median throughput and 70.3% lower median p99 batch completion. All trials reconciled. Full duplicate replay: 27,605.634 lines/s, zero new rows. These are finite local CI database experiments, not service request latency or live production transactions.

## Public replay control center

[Open CommerceFlow](https://commerceflow-nine.vercel.app/) or inspect the [archived Java CI evidence](https://commerceflow-nine.vercel.app/evidence.html). The historical sample contains the first 1,000 accepted UCI workbook lines. The browser verifies its SHA-256 before opening a session. Regenerate it with the importer (`--limit 1000`) and `python scripts/export_demo.py`.

For local, frontend-only use, the browser runtime uses dedicated Web Workers and IndexedDB. Original mode commits individual rows, optimized mode commits a batch in one transaction. All rates and batch timings in this workspace measure local browser work. Arming a failure rolls back a transaction, repeats a delivery, or drops an acknowledgement and retries the committed write. Event identity and payload checks prevent duplicate financial effects. Financial reconciliation uses scaled integers. Reloading restores committed rows, while timing samples and retry counts cover the current page lifetime. A new tab receives an isolated workspace. The public browser ledger does not publish to Kafka. The archived evidence viewer contains the independently measured Java/PostgreSQL/Kafka experiments.

For local frontend development, run `npm ci --prefix demo/web && npm run build --prefix demo/web`, then `python -m http.server 8000 --directory demo`.

## Java control-center service

The [hosted replay service](service/README.md) exposes the original Java row and bulk engines through a bounded, session-scoped API and delivers the outbox to Apache Kafka. The public Vercel gateway connects to the [Render service](https://commerceflow-0edo.onrender.com/health). Java and a single-node Kafka broker share a free container in Oregon. Neon PostgreSQL stores the durable ledger and receipts. After a container restart the outbox republishes retained events. Cold starts can delay the first request. Inspect the runtime label when interpreting measurements.
