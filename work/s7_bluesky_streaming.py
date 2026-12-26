import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

DUREE = int(sys.argv[1]) if len(sys.argv) > 1 else 180
MODELE = "MoritzLaurer/deberta-v3-base-zeroshot-v2.0"
TOPIC = "bluesky"

spark = (SparkSession.builder.appName("bluesky_temps_reel").master("local[2]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
    .config("spark.sql.hive.metastore.version", "2.3.9")
    .config("spark.sql.hive.metastore.jars", "builtin")
    .config("spark.sql.shuffle.partitions", "1")
    .enableHiveSupport().getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Meme modele que pour le debat : charge UNE fois, inference seulement
from transformers import pipeline
clf = pipeline("zero-shot-classification", model=MODELE)
LABELS = ["true and factual", "false and misleading"]
print(">>> Modele charge. En attente des posts Bluesky sur le sujet Kafka 'bluesky'...", flush=True)

# Format des messages envoyes par bluesky/bluesky_producer.py
schema = StructType([
    StructField("uri", StringType()), StructField("author", StringType()),
    StructField("keyword", StringType()), StructField("text", StringType()),
    StructField("created_at", StringType()), StructField("seq", LongType()),
    StructField("sent_at", DoubleType())])

flux = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", "10")      # le modele CPU traite environ 1 texte/s
    .load()
    .select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
    .select("m.*"))


def sur_console(texte, n=80):
    # evite un plantage d'affichage avec les emojis des posts
    return texte[:n].replace("\n", " ").encode("ascii", "replace").decode()


def traiter(batch_df, batch_id):
    sorties = []
    for r in batch_df.collect():
        if not r["text"] or not r["text"].strip():
            continue
        # Seul le texte du post est donne au modele
        res = clf(r["text"], LABELS, hypothesis_template="This statement is {}.")
        score = dict(zip(res["labels"], res["scores"]))["false and misleading"]
        prediction = "douteux" if score >= 0.5 else "fiable"
        print(f"{r['keyword']:<10} | {prediction.upper():7s} | {score:.2f} | {sur_console(r['text'])}",
              flush=True)
        sorties.append((r["uri"], r["keyword"], r["text"], r["created_at"],
                        float(score), prediction))
    if sorties:
        (spark.createDataFrame(sorties, "uri string, keyword string, text string, created_at string, score_risque double, prediction string")
              .write.mode("append").saveAsTable("liar_db.bluesky_resultats"))


requete = (flux.writeStream.foreachBatch(traiter)
    .option("checkpointLocation", "/tmp/ckpt_bluesky_" + str(abs(hash(str(spark.sparkContext.startTime)))))
    .trigger(processingTime="3 seconds").start())
requete.awaitTermination(DUREE)
requete.stop()
print(">>> Fin du flux.")
