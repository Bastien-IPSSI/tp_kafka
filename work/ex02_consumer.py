import sys
from kafka import KafkaConsumer
from common import KAFKA

topic = sys.argv[1]
consumer = KafkaConsumer(topic, bootstrap_servers=KAFKA, auto_offset_reset="earliest")

print(f"Lecture du topic {topic} (Ctrl+C pour arrêter)")
for msg in consumer:
    print(f"[partition {msg.partition} | offset {msg.offset}] {msg.value.decode()}")
