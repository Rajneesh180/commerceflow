# Hosted replay

Build the root Dockerfile to run the Java 21 HTTP service. The included TSV is the checksum-pinned, customer-ID-free export of the first 1,000 accepted UCI Online Retail II rows. Its SHA-256 is in the frontend sample manifest. Rebuild it using the importer with `--limit 1000`.

By default the container runs a real single-node Apache Kafka 3.9.1 KRaft broker on loopback. PostgreSQL is external and durable. On container startup, retained outboxes are requeued and projection receipts deduplicate re-delivery. The broker log is ephemeral. The Java service and broker share one failure domain. This deployment targets small historical samples.

To use a separately managed broker, set KAFKA_BOOTSTRAP and use an Apache Kafka topic named `commerceflow-replay` with two partitions. Run one Java service instance. The HTTP workers run the original Ledger.apply and Ledger.applyBulk SQL. Each session has its own PostgreSQL schema. A shared publisher commits outbox acknowledgements after Kafka delivery. A consumer checks each payload against the immutable source event before committing its projection, then commits offsets. An expired session's messages are skipped. The service drains on startup and after ingestion. Each drained session can retain at most 1,000 source records. Admission caps the database at 12 sessions. When admitting a session, schemas idle for 24 hours are reclaimed.

Configure these variables in the container host's secret settings.

| Variable | Value |
| --- | --- |
| JDBC_URL | PostgreSQL JDBC endpoint, e.g. jdbc:postgresql://HOST/commerceflow?sslmode=verify-full |
| DB_USER, DB_PASSWORD | Dedicated database role and password |
| KAFKA_BOOTSTRAP | External TLS broker host and port. Leave unset for bundled Kafka |
| KAFKA_CLIENT_PROPERTIES | Java properties for the provider TLS/SASL method, including trust configuration |
| KAFKA_TOPIC | Optional topic override |
| PORT | Host-provided HTTP port, default 8080 |

For Aiven, use the service's Kafka connection information and CA. Java Kafka PEM settings accept embedded PEM strings with escaped newlines in the properties value. Keep certificate validation and hostname verification enabled. Provide the topic permissions required for a producer and a consumer group. Do not place connection strings, certificates with private keys, or passwords in frontend variables.

On the **existing** Vercel project, set `COMMERCEFLOW_API_ORIGIN` to the HTTPS origin of the Java service. Redeploy that project. Its same-origin gateway selects the Java runtime after a successful health response. When that environment variable is absent the UI explicitly identifies the browser workspace. A configured but unreachable backend produces an error.

The client schedules bounded batches and pauses after in-flight writes finish. Reload resumes from persisted event identities. The capability token is private to the browser session. Reset discards only that session. Browser-observed latency includes the gateway round trip. Service metrics are available with the session bearer token at `GET /metrics`. Hosted batch spans are emitted by the OpenTelemetry SDK logging exporter into the Java host logs. The original command-line benchmark retains its existing instrumentation settings.

Run `python scripts/test_hosted.py http://localhost:8080` on the dedicated service to verify both engines, session isolation, all three faults, exact finance, Kafka delivery, and metrics. The historical benchmark and standalone broker recovery workflows remain reproducible against fresh databases.
