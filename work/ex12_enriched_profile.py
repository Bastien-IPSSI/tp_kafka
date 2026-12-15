from datetime import date
from pyspark.sql import SparkSession, functions as F
from common import hdfs, hdfs_write

spark = SparkSession.builder.appName("ex12_enriched_profile").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
HDFS = "hdfs://namenode:9000/hdfs-data"

profile = spark.read.json(f"{HDFS}/*/*/seasonal_profile/*.json")
days = (spark.read.json(f"{HDFS}/*/*/weather_history_raw/*.json")
        .withColumn("month", F.month("date")))

print("== Validation ==")
months = profile.groupBy("country", "city").agg(F.countDistinct("month").alias("nb_mois"))
months.withColumn("complet", F.col("nb_mois") == 12).show()

missing = profile.filter(F.col("temp_mean").isNull() | F.col("wind_mean").isNull()
                         | F.col("alert_probability").isNull())
print(f"Mois avec valeurs manquantes : {missing.count()}")
missing.show()

realistic = (F.col("temperature_2m_mean").between(-50, 60)
             & F.col("wind_speed_10m_mean").between(0, 60))
print(f"Jours avec valeurs irréalistes ou manquantes (exclus) : {days.filter(~realistic | realistic.isNull()).count()}")
days = days.filter(realistic)


def stats(col, name):
    q = F.percentile_approx(col, [0.25, 0.5, 0.75])
    return [F.round(F.stddev(col), 2).alias(f"{name}_std"),
            F.min(col).alias(f"{name}_min"),
            F.max(col).alias(f"{name}_max"),
            q[0].alias(f"{name}_q25"),
            q[1].alias(f"{name}_median"),
            q[2].alias(f"{name}_q75")]


enriched = (days.groupBy("country", "city", "month")
            .agg(*stats("temperature_2m_mean", "temp"), *stats("wind_speed_10m_mean", "wind"))
            .join(profile, ["country", "city", "month"])
            .join(months, ["country", "city"])
            .withColumn("complete", F.col("nb_mois") == 12)
            .drop("nb_mois")
            .orderBy("country", "city", "month"))
enriched.show(50)

year = date.today().year
client = hdfs()
rows = [r.asDict() for r in enriched.collect()]
for (country, city) in {(r["country"], r["city"]) for r in rows}:
    city_rows = [r for r in rows if r["country"] == country and r["city"] == city]
    path = f"/hdfs-data/{country}/{city}/seasonal_profile_enriched/{year}/profile.json"
    hdfs_write(client, path, city_rows)
    print(f"Écrit : {path}")
