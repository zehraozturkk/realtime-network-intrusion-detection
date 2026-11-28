#!/usr/bin/env bash
# Flink 2.2 için Kafka SQL bağlayıcısını Maven Central'dan indirir.
#   ./jars/indir.sh
set -euo pipefail
cd "$(dirname "$0")"
JAR=flink-sql-connector-kafka-5.0.0-2.2.jar
[ -f "$JAR" ] && { echo "$JAR zaten var"; exit 0; }
curl -fL -o "$JAR" \
  "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/$JAR"
echo "indirildi: jars/$JAR"
