import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# ✅ Forcer les chemins
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.17.10-hotspot"
os.environ["HADOOP_HOME"] = r"C:\hadoop"

print(f"✅ JAVA_HOME = {os.environ['JAVA_HOME']}")
print(f"✅ HADOOP_HOME = {os.environ['HADOOP_HOME']}")

# 🚀 Spark Session
spark = SparkSession.builder \
    .appName("Streaming-IoT") \
    .config("spark.sql.streaming.checkpointLocation", "output/checkpoints") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 🧩 Lecture socket
df_stream = spark.readStream.format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load()

# 🧩 Schéma JSON
schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temp", DoubleType()),
    StructField("timestamp", TimestampType())
])

# 🧩 Parsing JSON
df_parsed = df_stream.select(from_json(col("value"), schema).alias("data")).select("data.*")

# 🕒 Fenêtrage glissant + watermark
df_agg = df_parsed \
    .withWatermark("timestamp", "10 minutes") \
    .groupBy(
        window(col("timestamp"), "5 minutes", "1 minute"),
        col("sensor_id")
    ).agg(avg("temp").alias("avg_temp"))

# 📊 Sortie console
query_console = df_agg.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

# 💾 Sauvegarde parquet
query_parquet = df_agg.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "output/streaming_temp.parquet") \
    .option("checkpointLocation", "output/checkpoints/parquet") \
    .start()

query_console.awaitTermination()
