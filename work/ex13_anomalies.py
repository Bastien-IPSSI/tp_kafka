from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StringType, DoubleType, TimestampType
from common import hdfs, hdfs_append

spark = SparkSession.builder.appName("ex13_anomalies").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
client = hdfs()

schema = (StructType()
          .add("city", StringType())
          .add("country", StringType())
          .add("event_time", TimestampType())
          .add("temperature", DoubleType())
          .add("windspeed", DoubleType())
          .add("wind_alert_level", StringType())
          .add("heat_alert_level", StringType()))

realtime = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", "weather_transformed")
            .option("startingOffsets", "earliest")
            .load()
            .select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
            .select("d.*")
            .withColumn("month", F.month("event_time")))

profile = (spark.read.json("hdfs://namenode:9000/hdfs-data/*/*/seasonal_profile_enriched/*/profile.json")
           .select("country", "city", "month", "temp_mean", "wind_mean", "wind_std", "alert_probability"))

df = realtime.join(profile, ["country", "city", "month"])

temp_diff = F.col("temperature") - F.col("temp_mean")
observed_alert = (F.col("wind_alert_level") != "level_0") | (F.col("heat_alert_level") != "level_0")


def check(variable, observed, expected, is_anomaly, anomaly_type):
    return F.struct(F.lit(variable).alias("variable"),
                    F.round(observed.cast("double"), 2).alias("observed_value"),
                    F.round(expected.cast("double"), 2).alias("expected_value"),
                    is_anomaly.alias("is_anomaly"),
                    F.when(is_anomaly, anomaly_type).alias("anomaly_type"))


checks = F.array(
    check("temperature", F.col("temperature"), F.col("temp_mean"),
          F.abs(temp_diff) > 5,
          F.when(temp_diff > 0, "heat_wave").otherwise("cold_wave")),
    check("windspeed", F.col("windspeed"), F.col("wind_mean"),
          F.col("windspeed") > F.col("wind_mean") + 2 * F.col("wind_std"),
          F.lit("wind_storm")),
    check("alert", observed_alert.cast("int"), F.col("alert_probability"),
          (observed_alert & (F.col("alert_probability") < 0.1))
          | (~observed_alert & (F.col("alert_probability") > 0.9)),
          F.when(observed_alert, "unexpected_alert").otherwise("missing_alert")),
)

anomalies = (df.select("city", "country", "event_time", F.explode(checks).alias("c"))
             .select("city", "country", "event_time", "c.*")
             .filter("is_anomaly"))


def save(batch, batch_id):
    batch = batch.withColumn("event_time", F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    rows = batch.collect()
    if not rows:
        return
    (batch.select(F.concat_ws("/", "country", "city").alias("key"), F.to_json(F.struct("*")).alias("value"))
     .write.format("kafka")
     .option("kafka.bootstrap.servers", "kafka:9092")
     .option("topic", "weather_anomalies")
     .save())
    for r in rows:
        a = r.asDict()
        year, month = a["event_time"][:4], a["event_time"][5:7]
        hdfs_append(client, f"/hdfs-data/{a['country']}/{a['city']}/anomalies/{year}/{month}/anomalies.json", [a])
        print(a)


query = (anomalies.writeStream
         .foreachBatch(save)
         .option("checkpointLocation", "/home/jovyan/work/checkpoints/ex13")
         .start())

query.awaitTermination()
