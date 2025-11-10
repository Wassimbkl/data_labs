# ==========================================================
# LAB 2 — Pipeline batch distribué (logs web)
# ==========================================================
import os, subprocess

from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col, hour, count, desc

# 🧩 Configuration environnement Windows / Java / Hadoop
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.17.10-hotspot"
os.environ["PATH"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.17.10-hotspot\bin;" + os.environ["PATH"]
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"

print("✅ JAVA_HOME =", os.environ["JAVA_HOME"])
subprocess.run([r"C:\Program Files\Eclipse Adoptium\jdk-17.0.17.10-hotspot\bin\java.exe", "-version"])

# 1️⃣ Initialiser Spark
spark = SparkSession.builder.appName("Pipeline-Logs").getOrCreate()
print("✅ Spark utilise Java :", spark.sparkContext._jvm.java.lang.System.getProperty("java.version"))

# 2️⃣ Charger les logs web
df_logs = spark.read.option("header", True).csv("data/logs_web.csv")
print("=== Aperçu des logs ===")
df_logs.show(5)

# 3️⃣ Extraire les champs utiles (ex: URL et navigateur)
df_logs = df_logs.withColumn("url_path", split(col("url"), "/").getItem(1))
print("=== Champs extraits ===")
df_logs.select("timestamp", "url_path", "user_agent").show(5)

# 4️⃣ Agrégation par heure
df_stats = df_logs.groupBy(hour(col("timestamp")).alias("hour")) \
    .agg(count("*").alias("visits")) \
    .orderBy("hour")

print("=== Nombre de visites par heure ===")
df_stats.show()

# 5️⃣ Agrégation par navigateur
df_browser = df_logs.groupBy("user_agent").agg(count("*").alias("visits")) \
    .orderBy(desc("visits"))
print("=== Nombre de visites par navigateur ===")
df_browser.show()

# 6️⃣ Top 10 des pages les plus vues
df_top_pages = df_logs.groupBy("url_path").agg(count("*").alias("views")) \
    .orderBy(desc("views")) \
    .limit(10)
print("=== Top 10 des pages les plus vues ===")
df_top_pages.show()

# 7️⃣ Sauvegarder en Parquet partitionné
output_path = "data/output/logs_hourly/"
df_stats.write.mode("overwrite").parquet(output_path)
print(f"✅ Données sauvegardées dans : {output_path}")

# 8️⃣ Infos de performance
print(f"Nombre total de lignes : {df_logs.count()}")
print(f"Nombre de partitions RDD : {df_logs.rdd.getNumPartitions()}")

# 9️⃣ Stopper Spark
spark.stop()
