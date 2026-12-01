#!/usr/bin/env bash
set -euo pipefail
app_opts=(-Xms24m -Xmx80m -XX:+UseSerialGC -XX:ActiveProcessorCount=2 -Xss512k)
if [[ -n "${KAFKA_BOOTSTRAP:-}" || "${KAFKA_ENABLED:-true}" == false ]]; then
  exec java "${app_opts[@]}" -cp 'classes:lib/*' commerceflow.HostedReplay
fi

# Rebuild a disposable single-node broker from the durable PostgreSQL outbox.
export KAFKA_BUNDLED=true
broker_opts=(-Xms48m -Xmx120m -XX:+UseSerialGC -XX:ActiveProcessorCount=2 -XX:MaxDirectMemorySize=32m -Xss512k)
if [[ ! -f /tmp/commerceflow-kraft/meta.properties ]]; then
  cluster_id=$(java "${broker_opts[@]}" -cp 'broker/*' kafka.tools.StorageTool random-uuid)
  java "${broker_opts[@]}" -cp 'broker/*' kafka.tools.StorageTool format -t "$cluster_id" -c service/kafka.properties
fi
java "${broker_opts[@]}" -cp 'broker/*' kafka.Kafka service/kafka.properties &
broker_pid=$!
java "${app_opts[@]}" -cp 'classes:lib/*' commerceflow.HostedReplay &
app_pid=$!
trap 'kill "$broker_pid" "$app_pid" 2>/dev/null || true' EXIT
trap 'exit 0' TERM INT
wait -n "$broker_pid" "$app_pid"
exit 1
