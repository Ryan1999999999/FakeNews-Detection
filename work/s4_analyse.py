from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import numpy as np

spark = (SparkSession.builder
    .appName("analyse_resultats")
    .master("local[2]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
    .config("spark.sql.hive.metastore.version", "2.3.9")
    .config("spark.sql.hive.metastore.jars", "builtin")
    .config("spark.sql.shuffle.partitions", "4")
    .enableHiveSupport()
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

p = spark.table("liar_db.predictions_modele")
n = p.count()
print("\n=== 1. VOLUME ===")
print("Declarations evaluees :", n)
p.groupBy("verite").count().show()

print("=== 2. MATRICE DE CONFUSION (seuil 0.5) ===")
p.groupBy("verite", "prediction").count().orderBy("verite", "prediction").show()

pdf = p.select("verite", "score_risque").toPandas()
pos = pdf[pdf.verite == "douteux"].score_risque.values
neg = pdf[pdf.verite == "fiable"].score_risque.values

print("=== 3. MESURES (douteux = classe positive) ===")
auc = (pos[:, None] > neg[None, :]).mean() + 0.5 * (pos[:, None] == neg[None, :]).mean()
print("AUC :", round(float(auc), 3), "(0.5 = hasard, 1.0 = parfait)")
print("Base de reference (toujours la classe majoritaire) :",
      round(max(len(pos), len(neg)) / n, 3))
print("Score moyen des douteux :", round(float(pos.mean()), 3),
      "| des fiables :", round(float(neg.mean()), 3))

print("=== 4. SCORE MOYEN PAR VRAI LABEL ===")
p.groupBy("label").agg(F.count("*").alias("nb"),
    F.round(F.avg("score_risque"), 3).alias("score_moyen")).orderBy("score_moyen").show()

print("=== 5. EFFET DU SEUIL DE DECISION ===")
print("seuil | rappel_douteux | rappel_fiable | exactitude_equilibree")
for s in [0.2, 0.3, 0.4, 0.5, 0.6, 0.7]:
    rd = float((pos >= s).mean()); rf = float((neg < s).mean())
    print(f"{s:.1f}   | {rd:.3f}          | {rf:.3f}         | {(rd + rf) / 2:.3f}")

print("\n=== 6. SCORE MOYEN PAR PARTI (au moins 30 declarations) ===")
ps = spark.table("liar_db.political_statements_analysis").select("id", "party_affiliation")
(p.join(ps, "id").groupBy("party_affiliation")
  .agg(F.count("*").alias("nb"), F.round(F.avg("score_risque"), 3).alias("score_moyen"))
  .filter("nb >= 30").orderBy(F.desc("nb")).show())