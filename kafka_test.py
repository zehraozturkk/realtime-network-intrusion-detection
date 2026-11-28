from kafka import KafkaProducer, KafkaConsumer
import json, time

TOPIC = "test"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode(),
)
for i in range(10):
    producer.send(TOPIC, {"id": i, "mesaj": f"merhaba {i}", "zaman": time.time()})
producer.flush()
print("10 mesaj gönderildi\n")

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    consumer_timeout_ms=5000,
    value_deserializer=lambda v: json.loads(v),
)
for m in consumer:
    print(f"partition={m.partition}  {m.value}")