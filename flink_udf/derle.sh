#!/usr/bin/env bash
# Flink ML UDF'ini (flink_udf/src/ml/*.java) derleyip jars/ml-udf.jar üretir. jars/ Flink'in classpath'ine bağlı
# (docker-compose.yml: ./jars → /opt/flink/lib/ek); jar değişince Flink container'ları yeniden başlatılmalı.
# Gerekenler: JDK 17 (javac, jar), ./jars/indir.sh (onnxruntime jar'ı), Docker (Flink API jar'ları imajdan alınır).
#   ./flink_udf/derle.sh
set -euo pipefail
cd "$(dirname "$0")/.."
IMAJ=proje-flink:2.2.1-pyflink
GECICI=$(mktemp -d)
trap 'rm -rf "$GECICI"' EXIT
mkdir -p "$GECICI/lib" "$GECICI/sinif"
# Derleme için Flink Table API (çalışırken zaten Flink'in classpath'inde, jar'a konmaz)
docker run --rm -v "$GECICI/lib:/out" --entrypoint bash "$IMAJ" \
  -c 'cp /opt/flink/lib/flink-table-api-java-uber-*.jar /opt/flink/lib/flink-dist-*.jar /out/'
CP="$(ls "$GECICI"/lib/*.jar | paste -sd: -):jars/onnxruntime-1.23.2.jar"
javac --release 17 -encoding UTF-8 -cp "$CP" -d "$GECICI/sinif" flink_udf/src/ml/*.java
jar --create --file jars/ml-udf.jar -C "$GECICI/sinif" .
echo "derlendi: jars/ml-udf.jar"
