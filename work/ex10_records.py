from pyspark.sql import SparkSession, functions as F, Window
from common import producer, hdfs, hdfs_write

spark = SparkSession.builder.appName("ex10_records").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.json("hdfs://namenode:9000/hdfs-data/*/*/weather_history_raw/*.json")
by_city = Window.partitionBy("country", "city")


def record(data, period, col, name, ascending=False):
    order = F.col(col).asc() if ascending else F.col(col).desc()
    return (data.withColumn("r", F.row_number().over(by_city.orderBy(order)))
            .filter("r = 1")
            .select("country", "city", F.lit(name).alias("record"),
                    F.col(period).alias("periode"), F.col(col).cast("double").alias("valeur")))


days = df.select("country", "city", "date", "temperature_2m_max", "temperature_2m_min", "wind_gusts_10m_max")
months = (df.groupBy("country", "city", F.substring("date", 1, 7).alias("mois"))
          .agg(F.round(F.sum("precipitation_sum"), 1).alias("pluie_mm")))

records = (record(days, "date", "temperature_2m_max", "jour_le_plus_chaud")
           .union(record(days, "date", "temperature_2m_min", "jour_le_plus_froid", ascending=True))
           .union(record(days, "date", "wind_gusts_10m_max", "rafale_la_plus_forte"))
           .union(record(months, "mois", "pluie_mm", "mois_le_plus_pluvieux")))
records.show(truncate=False)

p = producer()
client = hdfs()
rows = [r.asDict() for r in records.collect()]
for (country, city) in {(r["country"], r["city"]) for r in rows}:
    city_rows = [r for r in rows if r["city"] == city and r["country"] == country]
    for r in city_rows:
        p.send("weather_records", key=f"{country}/{city}", value=r)
    hdfs_write(client, f"/hdfs-data/{country}/{city}/weather_records/records.json", city_rows)
p.flush()
print("Records envoyés dans Kafka (weather_records) et HDFS")
