from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StringType, DoubleType, TimestampType

spark = SparkSession.builder.appName("ex05_aggregates").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = (StructType()
          .add("city", StringType())
          .add("country", StringType())
          .add("event_time", TimestampType())
          .add("temperature", DoubleType())
          .add("windspeed", DoubleType())
          .add("wind_alert_level", StringType())
          .add("heat_alert_level", StringType()))

df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "kafka:9092")
      .option("subscribe", "weather_transformed")
      .option("startingOffsets", "earliest")
      .load()
      .select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
      .select("d.*"))

wind_alert = F.col("wind_alert_level").isin("level_1", "level_2").cast("int")
heat_alert = F.col("heat_alert_level").isin("level_1", "level_2").cast("int")

agg = (df.withWatermark("event_time", "10 minutes")
       .groupBy(F.window("event_time", "5 minutes", "1 minute"), "country", "city")
       .agg(F.count("*").alias("nb_mesures"),
            F.sum(wind_alert).alias("alertes_vent"),
            F.sum(heat_alert).alias("alertes_chaleur"),
            F.sum(wind_alert + heat_alert).alias("total_alertes"),
            F.round(F.avg("temperature"), 2).alias("temp_moy"),
            F.min("temperature").alias("temp_min"),
            F.max("temperature").alias("temp_max"))
       .orderBy("window", "country", "city"))

query = (agg.writeStream
         .outputMode("complete")
         .format("console")
         .option("truncate", False)
         .trigger(processingTime="30 seconds")
         .start())

query.awaitTermination()
