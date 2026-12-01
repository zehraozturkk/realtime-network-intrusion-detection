# Spark 4.2.0 + numpy: driver'daki pyspark.ml (PipelineModel.load) numpy ister, resmî imajda yok.
# Executor'lar modeli JVM'de çalıştırır (MLlib Scala kodu), onlarda Python paketi gerekmez.
FROM apache/spark:4.2.0-python3

USER root
RUN pip3 install --no-cache-dir "numpy==2.2.6"
USER spark
