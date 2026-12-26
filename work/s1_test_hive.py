from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("test_hive")
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
    .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
    .config("spark.sql.hive.metastore.version", "2.3.9")
    .config("spark.sql.hive.metastore.jars", "builtin")
    .enableHiveSupport()
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

spark.sql("SHOW DATABASES").show()
spark.sql("SHOW TABLES IN liar_db").show(truncate=False)
df = spark.sql("SELECT id, label, speaker FROM liar_db.political_statements_analysis")
print("NB LIGNES:", df.count())
df.show(3, truncate=False)