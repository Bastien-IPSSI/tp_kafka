import json
import requests
from kafka import KafkaProducer
from hdfs import InsecureClient

KAFKA = "kafka:9092"
HDFS_URL = "http://namenode:9870"
HDFS_FS = "hdfs://namenode:9000"


def producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA,
        key_serializer=lambda k: k.encode() if k else None,
        value_serializer=lambda v: json.dumps(v).encode(),
    )


def hdfs():
    return InsecureClient(HDFS_URL, user="root")


def hdfs_append(client, path, rows):
    old = ""
    if client.status(path, strict=False):
        with client.read(path, encoding="utf-8") as f:
            old = f.read()
    data = old + "".join(json.dumps(r) + "\n" for r in rows)
    client.write(path, data, encoding="utf-8", overwrite=True)


def hdfs_write(client, path, rows):
    data = "".join(json.dumps(r) + "\n" for r in rows)
    client.write(path, data, encoding="utf-8", overwrite=True)


def geocode(city, country):
    r = requests.get("https://geocoding-api.open-meteo.com/v1/search",
                     params={"name": city, "count": 20, "language": "fr"}).json()
    for res in r.get("results", []):
        if country.lower() in (res.get("country", "").lower(), res.get("country_code", "").lower()):
            return res["latitude"], res["longitude"], res["name"], res["country"]
    raise SystemExit(f"Ville introuvable : {city} ({country})")


def wind_level(v):
    return "level_0" if v < 10 else "level_1" if v <= 20 else "level_2"


def heat_level(t):
    return "level_0" if t < 25 else "level_1" if t <= 35 else "level_2"
