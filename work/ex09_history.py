import sys
import requests
from common import producer, hdfs, hdfs_write, geocode

city, country = sys.argv[1], sys.argv[2]
lat, lon, city, country = geocode(city, country)

variables = ["temperature_2m_max", "temperature_2m_min", "temperature_2m_mean",
             "wind_speed_10m_max", "wind_speed_10m_mean", "wind_gusts_10m_max",
             "precipitation_sum", "weather_code"]
data = requests.get("https://archive-api.open-meteo.com/v1/archive", params={
    "latitude": lat, "longitude": lon,
    "start_date": "2015-01-01", "end_date": "2024-12-31",
    "daily": ",".join(variables),
    "wind_speed_unit": "ms", "timezone": "auto",
}).json()["daily"]

rows = []
for i, day in enumerate(data["time"]):
    row = {"city": city, "country": country, "date": day}
    for v in variables:
        row[v] = data[v][i]
    rows.append(row)

p = producer()
for row in rows:
    p.send("weather_history_raw", key=f"{country}/{city}", value=row)
p.flush()

path = f"/hdfs-data/{country}/{city}/weather_history_raw/history.json"
hdfs_write(hdfs(), path, rows)
print(f"{len(rows)} jours envoyés dans Kafka (weather_history_raw) et écrits dans {path}")
