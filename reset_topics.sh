#!/usr/bin/env bash
# Kafka topic'lerini silip yeniden oluşturur: flows (8 partition), alerts, alerts_spark.
# Her deney koşusu temiz topic'lerle başlar ki önceki koşunun kayıtları ölçümü kirletmesin.
#   ./reset_topics.sh
set -euo pipefail
cd "$(dirname "$0")"
KT="docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"

for t in flows alerts alerts_spark; do
  $KT --delete --topic "$t" --if-exists >/dev/null 2>&1 || true
done
# Silme asenkron; topic'ler gerçekten gidene kadar bekle
for _ in $(seq 1 30); do
  kalan=$($KT --list | grep -Ec '^(flows|alerts|alerts_spark)$' || true)
  [ "$kalan" = "0" ] && break
  sleep 1
done
$KT --create --topic flows        --partitions 8 --replication-factor 1 >/dev/null
$KT --create --topic alerts       --partitions 1 --replication-factor 1 >/dev/null
$KT --create --topic alerts_spark --partitions 1 --replication-factor 1 >/dev/null
echo "topic'ler hazır: flows(8) alerts(1) alerts_spark(1)"
