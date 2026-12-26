import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

DUREE = int(sys.argv[1]) if len(sys.argv) > 1 else 180
MODELE = "MoritzLaurer/deberta-v3-base-zeroshot-v2.0"

spark = (SparkSession.builder.appName("debat_temps_reel").master("local[2]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
    .config("spark.sql.hive.metastore.version", "2.3.9")
    .config("spark.sql.hive.metastore.jars", "builtin")
    .config("spark.sql.shuffle.partitions", "1")
    .enableHiveSupport().getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Le modele est charge UNE fois (inference seulement, aucun entrainement)
from transformers import pipeline
clf = pipeline("zero-shot-classification", model=MODELE)
LABELS = ["true and factual", "false and misleading"]
print(">>> Modele charge. En attente du debat sur le sujet Kafka 'debat'...", flush=True)

schema = StructType([
    StructField("tour", IntegerType()), StructField("orateur", StringType()),
    StructField("id", StringType()), StructField("statement", StringType()),
    StructField("label", StringType())])

flux = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "debat")
    .option("startingOffsets", "latest")
    .load()
    .select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
    .select("m.*"))


def traiter(batch_df, batch_id):
    sorties = []
    for r in batch_df.orderBy("tour").collect():
        # Seul le texte est donne au modele
        res = clf(r["statement"], LABELS, hypothesis_template="This statement is {}.")
        score = dict(zip(res["labels"], res["scores"]))["false and misleading"]
        prediction = "douteux" if score >= 0.5 else "fiable"
        print(f"tour {r['tour']:2d} | {r['orateur']:16s} | {prediction.upper():7s} | {r['statement'][:80]}",
              flush=True)
        sorties.append((r["tour"], r["orateur"], r["id"], r["statement"], r["label"],
                        float(score), prediction))
    if sorties:
        (spark.createDataFrame(sorties, "tour int, orateur string, id string, statement string, label string, score_risque double, prediction string")
              .write.mode("append").saveAsTable("liar_db.debat_resultats"))


requete = (flux.writeStream.foreachBatch(traiter)
    .option("checkpointLocation", "/tmp/ckpt_debat_" + str(abs(hash(str(spark.sparkContext.startTime)))))
    .trigger(processingTime="3 seconds").start())
requete.awaitTermination(DUREE)
requete.stop()
print(">>> Fin du flux.")
