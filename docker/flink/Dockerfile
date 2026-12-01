# Flink 2.2.1 + PyFlink + onnxruntime: Flink SQL job'ı modeli ONNX dosyasından yükleyen bir Python UDF çağırır
# (flink_jobs/ml_udf.py). docker compose build ile üretilir.
#
# Apple Silicon (arm64) için PyFlink'in hazır Linux paketi (wheel) yok: apache-flink ve pemja burada kaynak
# koddan derlenir (gcc + python3-dev + JAVA_HOME gerekir). İlk derleme birkaç dakika sürer.
FROM flink:2.2.1

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip python3-dev build-essential \
 && ln -sf /usr/bin/python3 /usr/bin/python \
 && rm -rf /var/lib/apt/lists/*

# Ubuntu 24.04 sistem Python'una pip ile kurmayı engeller (PEP 668); container tek amaçlı olduğu için serbest
ENV PIP_BREAK_SYSTEM_PACKAGES=1
# PyFlink sürümü Flink sürümüyle AYNI olmalı (Java tarafı ile Python işçisi arasındaki protokol)
RUN pip3 install --no-cache-dir "apache-flink==2.2.1" "onnxruntime==1.23.2"

# Python UDF'leri çalıştıran operatör: flink-python jar'ı varsayılan olarak opt/ altında, lib/'e alınır
RUN cp /opt/flink/opt/flink-python-2.2.1.jar /opt/flink/lib/

USER flink
