#!/usr/bin/env bash
# Flink 2.2 için Kafka SQL bağlayıcısını Maven Central'dan indirir.
#   ./jars/indir.sh
set -euo pipefail
cd "$(dirname "$0")"
JAR=flink-sql-connector-kafka-5.0.0-2.2.jar
if [ -f "$JAR" ]; then echo "$JAR zaten var"; else
  curl -fL -o "$JAR" "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/$JAR"
  echo "indirildi: jars/$JAR"
fi

# Spark Structured Streaming'in Kafka bağlayıcısı (Docker'daki Spark kümesi için; container internete çıkmasın diye)
mkdir -p spark
M=https://repo1.maven.org/maven2
for yol in org/apache/spark/spark-sql-kafka-0-10_2.13/4.2.0/spark-sql-kafka-0-10_2.13-4.2.0.jar \
           org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.2.0/spark-token-provider-kafka-0-10_2.13-4.2.0.jar \
           org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar \
           org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar; do
  [ -f "spark/$(basename "$yol")" ] || curl -fL -o "spark/$(basename "$yol")" "$M/$yol"
done
echo "Spark Kafka jar'ları: jars/spark/"

# ONNX Runtime (Java): Flink'teki ML UDF'i (flink_udf/) modeli bununla çalıştırır.
# Jar, linux-aarch64 / linux-x64 / macOS yerel kütüphanelerini içinde taşır.
ORT=onnxruntime-1.23.2.jar
[ -f "$ORT" ] || curl -fL -o "$ORT" "$M/com/microsoft/onnxruntime/onnxruntime/1.23.2/$ORT"
echo "ONNX Runtime: jars/$ORT"
