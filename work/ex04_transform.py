from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType

spark = SparkSession.builder.appName("ex04_transform").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = (StructType()
          .add("city", StringType())
          .add("country", StringType())
          .add("latitude", DoubleType())
          .add("longitude", DoubleType())
          .add("event_time", StringType())
          .add("temperature", DoubleType())
          .add("windspeed", DoubleType())
          .add("weathercode", IntegerType()))

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "weather_stream")
       .option("startingOffsets", "earliest")
       .load())

df = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
      .select("d.*")
      .filter(F.col("temperature").isNotNull() & F.col("windspeed").isNotNull()))

df = (df
      .withColumn("event_time", F.to_timestamp("event_time"))
      .withColumn("temperature", F.round("temperature", 1))
      .withColumn("windspeed", F.round("windspeed", 1))
      .withColumn("wind_alert_level",
                  F.when(F.col("windspeed") < 10, "level_0")
                   .when(F.col("windspeed") <= 20, "level_1")
                   .otherwise("level_2"))
      .withColumn("heat_alert_level",
                  F.when(F.col("temperature") < 25, "level_0")
                   .when(F.col("temperature") <= 35, "level_1")
                   .otherwise("level_2")))

query = (df.select(F.concat_ws("/", "country", "city").alias("key"),
                   F.to_json(F.struct("*")).alias("value"))
         .writeStream.format("kafka")
         .option("kafka.bootstrap.servers", "kafka:9092")
         .option("topic", "weather_transformed")
         .option("checkpointLocation", "/home/jovyan/work/checkpoints/ex04")
         .start())

query.awaitTermination()
