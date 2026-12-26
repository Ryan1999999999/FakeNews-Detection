import sys
from typing import Iterator
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf

N = int(sys.argv[1]) if len(sys.argv) > 1 else 100
MODELE = "MoritzLaurer/deberta-v3-base-zeroshot-v2.0"

spark = (SparkSession.builder
    .appName("inference_liar")
    .master("local[3]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
    .config("spark.sql.hive.metastore.version", "2.3.9")
    .config("spark.sql.hive.metastore.jars", "builtin")
    .config("spark.sql.shuffle.partitions", "3")
    .enableHiveSupport()
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

df = spark.sql("SELECT id, statement, label FROM liar_db.political_statements_analysis")
df = df.filter(F.col("label") != "half-true")
df = df.withColumn("verite",
    F.when(F.col("label").isin("true", "mostly-true"), "fiable").otherwise("douteux"))
df = df.limit(N).repartition(3)

@pandas_udf("double")
def score_risque(textes: Iterator[pd.Series]) -> Iterator[pd.Series]:
    import torch
    from transformers import pipeline
    torch.set_num_threads(4)
    clf = pipeline("zero-shot-classification", model=MODELE)
    labels = ["true and factual", "false and misleading"]
    for serie in textes:
        scores = []
        for i in range(0, len(serie), 8):
            out = clf(list(serie.iloc[i:i+8]), labels,
                      hypothesis_template="This statement is {}.")
            if isinstance(out, dict):
                out = [out]
            for o in out:
                scores.append(dict(zip(o["labels"], o["scores"]))["false and misleading"])
        yield pd.Series(scores)

res = df.withColumn("score_risque", score_risque(F.col("statement")))
res = res.withColumn("prediction",
    F.when(F.col("score_risque") >= 0.5, "douteux").otherwise("fiable"))

res.write.mode("overwrite").saveAsTable("liar_db.predictions_modele")

p = spark.table("liar_db.predictions_modele")
print("NB PREDICTIONS:", p.count())
p.groupBy("verite", "prediction").count().orderBy("verite", "prediction").show()
p.select(F.round(F.avg((F.col("verite") == F.col("prediction")).cast("int")), 3).alias("exactitude")).show()
p.select("id", "label", F.round("score_risque", 3).alias("score"), "prediction").show(5, truncate=False)