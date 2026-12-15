from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("ex11_seasonal_profile").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
HDFS = "hdfs://namenode:9000/hdfs-data"

df = (spark.read.json(f"{HDFS}/*/*/weather_history_raw/*.json")
      .withColumn("month", F.month("date"))
      .withColumn("alert", (F.col("wind_speed_10m_max") >= 10) | (F.col("temperature_2m_max") >= 25)))

profile = (df.groupBy("country", "city", "month")
           .agg(F.round(F.avg("temperature_2m_mean"), 2).alias("temp_mean"),
                F.round(F.avg("wind_speed_10m_mean"), 2).alias("wind_mean"),
                F.round(F.avg(F.col("alert").cast("int")), 3).alias("alert_probability"))
           .orderBy("country", "city", "month"))
profile.show(50)

for row in profile.select("country", "city").distinct().collect():
    (profile.filter((F.col("country") == row.country) & (F.col("city") == row.city))
     .coalesce(1).write.mode("overwrite")
     .json(f"{HDFS}/{row.country}/{row.city}/seasonal_profile/"))
print("Profils saisonniers écrits dans HDFS")
