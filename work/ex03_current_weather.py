import sys
import time
from datetime import datetime, timezone
import requests
from common import producer

lat, lon = float(sys.argv[1]), float(sys.argv[2])
interval = int(sys.argv[3]) if len(sys.argv) > 3 else 60

p = producer()
while True:
    current = requests.get("https://api.open-meteo.com/v1/forecast", params={
        "latitude": lat, "longitude": lon,
        "current": "temperature_2m,wind_speed_10m,weather_code",
        "wind_speed_unit": "ms",
    }).json()["current"]

    msg = {
        "latitude": lat,
        "longitude": lon,
        "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "temperature": current["temperature_2m"],
        "windspeed": current["wind_speed_10m"],
        "weathercode": current["weather_code"],
    }
    p.send("weather_stream", msg)
    p.flush()
    print(msg)
    time.sleep(interval)
