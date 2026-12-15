import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession, functions as F, Window

spark = SparkSession.builder.appName("ex08_visualisation").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
OUT = "/home/jovyan/work/figures"
os.makedirs(OUT, exist_ok=True)

df = (spark.read.json("hdfs://namenode:9000/hdfs-data/*/*/alerts.json")
      .withColumn("event_time", F.to_timestamp("event_time")))
pdf = df.orderBy("event_time").toPandas()

for col, label, name in [("temperature", "Température (°C)", "temperature"),
                         ("windspeed", "Vent (m/s)", "vent")]:
    plt.figure(figsize=(10, 4))
    for city, g in pdf.groupby("city"):
        plt.plot(g["event_time"], g[col], marker=".", label=city)
    plt.title(f"Évolution : {label}")
    plt.ylabel(label)
    plt.legend()
    plt.tight_layout()
    plt.savefig(f"{OUT}/ex08_{name}.png")

wind = df.groupBy(F.col("wind_alert_level").alias("level")).count().withColumnRenamed("count", "vent")
heat = df.groupBy(F.col("heat_alert_level").alias("level")).count().withColumnRenamed("count", "chaleur")
alerts = wind.join(heat, "level", "outer").fillna(0).orderBy("level").toPandas()
print(alerts)
alerts.set_index("level").plot.bar(figsize=(6, 4), title="Nombre d'alertes par niveau")
plt.tight_layout()
plt.savefig(f"{OUT}/ex08_alertes.png")

w = Window.partitionBy("country").orderBy(F.desc("count"))
codes = (df.groupBy("country", "weathercode").count()
         .withColumn("rang", F.row_number().over(w))
         .filter("rang = 1").drop("rang"))
codes.show()
pcodes = codes.toPandas()
plt.figure(figsize=(6, 4))
plt.bar(pcodes["country"], pcodes["count"])
for i, row in pcodes.iterrows():
    plt.text(i, row["count"], f"code {row['weathercode']}", ha="center", va="bottom")
plt.title("Code météo le plus fréquent par pays")
plt.ylabel("Occurrences")
plt.tight_layout()
plt.savefig(f"{OUT}/ex08_codes_meteo.png")

print(f"Graphiques enregistrés dans {OUT}")
