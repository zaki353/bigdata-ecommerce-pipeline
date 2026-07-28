import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

PROJECT_DIR = os.path.abspath(os.path.dirname(__file__))
IVY_DIR = os.path.join(PROJECT_DIR, "ivy_cache")
SPARK_LOCAL_DIR = os.path.join(PROJECT_DIR, "spark_tmp")
os.makedirs(IVY_DIR, exist_ok=True)
os.makedirs(SPARK_LOCAL_DIR, exist_ok=True)

# Ensure Hadoop home on Windows so Spark can find winutils.exe
if sys.platform.startswith("win"):
    HADOOP_DIR = os.path.join(PROJECT_DIR, "hadoop-env")
    os.environ["HADOOP_HOME"] = HADOOP_DIR
    os.environ["HADOOP_COMMON_LIB_NATIVE_DIR"] = os.path.join(HADOOP_DIR, "bin")
    os.environ["PATH"] = os.path.join(HADOOP_DIR, "bin") + os.pathsep + os.environ.get("PATH", "")
    winutils_path = os.path.join(HADOOP_DIR, "bin", "winutils.exe")
    if not os.path.exists(winutils_path):
        print(f"Warning: winutils.exe not found at {winutils_path}")

spark = SparkSession.builder \
    .master("local[1]") \
    .appName("KafkaReadOnce") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2") \
    .config("spark.jars.ivy", IVY_DIR) \
    .config("spark.local.dir", SPARK_LOCAL_DIR) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

kdf = spark.read.format("kafka") \
    .option("kafka.bootstrap.servers", "127.0.0.1:9092") \
    .option("subscribe", "ecommerce-clicks") \
    .option("startingOffsets", "earliest") \
    .load()

kdf.selectExpr("CAST(value AS STRING) as json_payload").show(truncate=False)

print('count:', kdf.count())

spark.stop()
