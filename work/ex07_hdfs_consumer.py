import json
from kafka import KafkaConsumer
from common import KAFKA, hdfs, hdfs_append

client = hdfs()
consumer = KafkaConsumer("weather_transformed", bootstrap_servers=KAFKA,
                         group_id="hdfs_writer", auto_offset_reset="earliest",
                         value_deserializer=lambda v: json.loads(v))

for msg in consumer:
    alert = msg.value
    if not alert.get("city") or not alert.get("country"):
        continue
    path = f"/hdfs-data/{alert['country']}/{alert['city']}/alerts.json"
    hdfs_append(client, path, [alert])
    print(path, alert)
