from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from common import KAFKA, producer

admin = KafkaAdminClient(bootstrap_servers=KAFKA)
try:
    admin.create_topics([NewTopic("weather_stream", num_partitions=3, replication_factor=1)])
    print("Topic weather_stream créé")
except TopicAlreadyExistsError:
    print("Topic weather_stream déjà existant")

p = producer()
p.send("weather_stream", {"msg": "Hello Kafka"})
p.flush()
print("Message envoyé")
