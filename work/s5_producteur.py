import sys, json, time
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ORATEUR_A = "donald-trump"
ORATEUR_B = "hillary-clinton"
NB_TOURS = int(sys.argv[1]) if len(sys.argv) > 1 else 10
PAUSE = float(sys.argv[2]) if len(sys.argv) > 2 else 2.0
TOPIC = "debat"

spark = (SparkSession.builder.appName("producteur_debat").master("local[1]")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
    .config("spark.sql.hive.metastore.version", "2.3.9")
    .config("spark.sql.hive.metastore.jars", "builtin")
    .enableHiveSupport().getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

df = spark.sql("SELECT id, speaker, statement, label FROM liar_db.political_statements_analysis")
def tirer(nom):
    return (df.filter((F.col("speaker") == nom) & (F.col("label") != "half-true"))
              .orderBy("id").limit(NB_TOURS).collect())
a, b = tirer(ORATEUR_A), tirer(ORATEUR_B)
spark.stop()

producteur = KafkaProducer(bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"))
tour = 0
for ra, rb in zip(a, b):
    for r in (ra, rb):
        tour += 1
        msg = {"tour": tour, "orateur": r["speaker"], "id": r["id"],
               "statement": r["statement"], "label": r["label"]}
        producteur.send(TOPIC, msg)
        print(f"tour {tour:2d} | {r['speaker']:16s} | {r['statement'][:70]}")
        time.sleep(PAUSE)
producteur.flush()
print("Debat termine :", tour, "messages envoyes")