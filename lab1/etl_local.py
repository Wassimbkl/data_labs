# ==========================================================
# LAB 1 — Fondations du traitement distribué (ETL local PySpark)
# ==========================================================
import os, subprocess

# 🧩 Configuration Java (chemin réel)
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.17.10-hotspot"
os.environ["PATH"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.17.10-hotspot\bin;" + os.environ["PATH"]

# Vérification Java
print("✅ JAVA_HOME =", os.environ["JAVA_HOME"])
print("✅ Java version :")
subprocess.run([r"C:\Program Files\Eclipse Adoptium\jdk-17.0.17.10-hotspot\bin\java.exe", "-version"])

from pyspark.sql import SparkSession
from pyspark.sql.functions import when, col, avg

# 1️⃣ Initialiser la session Spark
spark = SparkSession.builder \
    .appName("ETL-local") \
    .getOrCreate()

# Vérification : afficher la version de Java utilisée par Spark
print("✅ Spark utilise Java :", spark.sparkContext._jvm.java.lang.System.getProperty("java.version"))

# 2️⃣ Charger un dataset local
df = spark.read.csv("data/users.csv", header=True, inferSchema=True)
print("=== Aperçu initial du dataset ===")
df.show(5)

# 3️⃣ Nettoyer les données
df_clean = df.filter(df.age.isNotNull()).filter(df.country != "Unknown")
print("=== Après nettoyage ===")
df_clean.show(5)

# 4️⃣ Ajouter une colonne de catégorie d'âge
df_age = df_clean.withColumn(
    "age_category",
    when(col("age") < 30, "jeune")
    .when(col("age") < 45, "adulte")
    .otherwise("senior")
)
print("=== Ajout de la colonne 'age_category' ===")
df_age.select("name", "age", "age_category").show(5)

# 5️⃣ Calculer les moyennes par pays et par catégorie d'âge
df_grouped = df_age.groupBy("country", "age_category") \
    .agg(
        avg("salary").alias("avg_salary"),
        avg("age").alias("avg_age")
    ) \
    .orderBy("country", "age_category")
print("=== Moyenne salaire et âge par pays et catégorie ===")
df_grouped.show()

# 6️⃣ Sauvegarder en Parquet
output_path = "data/output/country_stats.parquet"
df_grouped.write.mode("overwrite").parquet(output_path)
print(f"✅ Données sauvegardées en Parquet dans : {output_path}")

# 7️⃣ Visualiser sous Pandas
print("=== Visualisation avec Pandas ===")
df_pandas = df_grouped.toPandas()
print(df_pandas.head())

# 8️⃣ Arrêter la session Spark
spark.stop()
