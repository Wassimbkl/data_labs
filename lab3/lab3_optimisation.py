from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast
import time
import os

# 🧩 Force les chemins pour Spark et Hadoop
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.17.10-hotspot"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += os.pathsep + os.path.join(os.environ["JAVA_HOME"], "bin")
os.environ["PATH"] += os.pathsep + os.path.join(os.environ["HADOOP_HOME"], "bin")

print("✅ JAVA_HOME =", os.environ["JAVA_HOME"])
print("✅ HADOOP_HOME =", os.environ["HADOOP_HOME"])


# 🚀 Initialisation Spark
spark = SparkSession.builder \
    .appName("Lab3_Optimisation_Spark") \
    .config("spark.driver.memory", "4g") \
    .getOrCreate()

# 🧠 Lecture des données Parquet générées au Lab 2
df_logs = spark.read.parquet("data/output/logs_hourly/")
df_logs.show(5)
df_logs.explain(True)

# ⚙️ Tests de performance avec plusieurs niveaux de partitionnement
for p in [2, 4, 8]:
    print(f"\n=== Test avec {p} partitions ===")
    df_opt = df_logs.repartition(p)
    df_opt.cache()
    
    start = time.time()
    count = df_opt.count()
    duration = time.time() - start
    
    print(f"Partitions: {p} → {count} lignes traitées en {duration:.2f} secondes")

# 🔗 Lecture du dataset utilisateurs + jointure optimisée
df_users = spark.read.csv("data/users.csv", header=True, inferSchema=True)
df_joined = df_opt.join(broadcast(df_users), df_opt.user_id == df_users.id)
df_joined.show(5)

# 💾 Checkpoint pour tolérance aux pannes
spark.sparkContext.setCheckpointDir("data/checkpoints")
df_checkpoint = df_joined.checkpoint()
print(f"Checkpoint OK : {df_checkpoint.count()} lignes")

spark.stop()
