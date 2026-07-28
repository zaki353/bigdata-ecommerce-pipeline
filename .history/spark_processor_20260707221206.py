import os
import shutil
import subprocess
import sys
import time
import urllib.request

# --- TRICK CORE: DOWNLOAD & LOCK REKAYASA HADOOP HOME ---
PROJECT_DIR = os.path.abspath(os.path.dirname(__file__))
HADOOP_DIR = os.path.join(PROJECT_DIR, "hadoop-env")
HADOOP_BIN = os.path.join(HADOOP_DIR, "bin")

if not os.path.exists(HADOOP_BIN):
    os.makedirs(HADOOP_BIN)

WINUTILS_EXE = os.path.join(HADOOP_BIN, "winutils.exe")
HADOOP_DLL = os.path.join(HADOOP_BIN, "hadoop.dll")

def download_file(urls, destination):
    for url in urls:
        try:
            print(f"[SYSTEM] Mencoba unduh {os.path.basename(destination)} dari {url}")
            urllib.request.urlretrieve(url, destination)
            print(f"[SYSTEM] Berhasil mengunduh {os.path.basename(destination)}")
            return True
        except Exception as e:
            print(f"[SYSTEM] Gagal mengunduh dari {url}: {e}")
    return False

if not os.path.exists(WINUTILS_EXE):
    download_file([
        "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe",
        "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/winutils.exe"
    ], WINUTILS_EXE)

if not os.path.exists(HADOOP_DLL):
    download_file([
        "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll",
        "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/hadoop.dll"
    ], HADOOP_DLL)

os.environ["HADOOP_HOME"] = HADOOP_DIR
os.environ["HADOOP_COMMON_LIB_NATIVE_DIR"] = HADOOP_BIN
sys.path.append(HADOOP_BIN)
os.environ["PATH"] = HADOOP_BIN + os.pathsep + os.environ.get("PATH", "")
os.environ["JAVA_LIBRARY_PATH"] = HADOOP_BIN + os.pathsep + os.environ.get("JAVA_LIBRARY_PATH", "")

def ensure_project_python():
    if os.name == "nt":
        candidate = os.path.join(PROJECT_DIR, ".venv311", "Scripts", "python.exe")
    else:
        candidate = os.path.join(PROJECT_DIR, ".venv311", "bin", "python")

    if os.path.exists(candidate) and os.path.abspath(sys.executable) != os.path.abspath(candidate):
        print(f"[SYSTEM] Menjalankan ulang skrip dengan interpreter proyek: {candidate}")
        os.execv(candidate, [candidate, __file__] + sys.argv[1:])

ensure_project_python()

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["_JAVA_OPTIONS"] = "-Xms512m -Xmx1024m"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, count, sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

def ensure_local_services():
    compose_file = os.path.join(PROJECT_DIR, "docker-compose.yml")
    if not os.path.exists(compose_file):
        return

    if shutil.which("docker") is None:
        print("[WARN] Docker CLI tidak ditemukan, melewati startup layanan Kafka/PostgreSQL")
        return

    print("[SYSTEM] Menyiapkan layanan Kafka dan PostgreSQL lewat Docker...")
    subprocess.run(
        ["docker", "compose", "-f", compose_file, "up", "-d"],
        cwd=PROJECT_DIR,
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    time.sleep(8)

def write_aggregated_to_postgres(df, batch_id):
    print(f"[BATCH {batch_id}] Menyimpan ringkasan data per menit...")
    try:
        df.write \
            .format("jdbc") \
            .option("url", "jdbc:postgresql://127.0.0.1:5432/ecommerce_db") \
            .option("driver", "org.postgresql.Driver") \
            .option("dbtable", "aggregated_premium_clicks") \
            .option("user", "de_user") \
            .option("password", "de_password") \
            .mode("append") \
            .save()
        print(f"[OK] Batch {batch_id} tersimpan ke PostgreSQL")
    except Exception as exc:
        print(f"[WARN] Gagal menulis ke PostgreSQL: {exc}")
        output_dir = os.path.join(PROJECT_DIR, "output", f"batch_{batch_id}")
        os.makedirs(output_dir, exist_ok=True)
        df.coalesce(1).write.mode("append").parquet(output_dir)
        print(f"[OK] Batch {batch_id} tersimpan ke folder lokal: {output_dir}")

def main():
    print("\n==========================================================")
    print("Menginisialisasi Sesi Spark (Engine Pemroses Data)...")
    print("==========================================================")
    
    IVY_DIR = os.path.join(PROJECT_DIR, "ivy_cache")
    os.makedirs(IVY_DIR, exist_ok=True)
    os.makedirs("C:/temp/spark_local", exist_ok=True)
    os.makedirs("C:/temp/spark_warehouse", exist_ok=True)
    os.makedirs("C:/temp/spark_tmp", exist_ok=True)

    checkpoint_dir = os.path.join(PROJECT_DIR, "checkpoint_agg")
    if os.path.exists(checkpoint_dir):
        try:
            shutil.rmtree(checkpoint_dir)
        except Exception:
            pass

    ensure_local_services()

    # Inisialisasi Spark Session menggunakan metode tuple kurung (Aman dari SyntaxError)
    spark = (SparkSession.builder
        .master("local[2]")
        .appName("EcommerceStreamProcessor")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2,org.postgresql:postgresql:42.7.3")
        .config("spark.jars.ivy", IVY_DIR)
        .config("spark.local.dir", "C:/temp/spark_local")
        .config("spark.sql.warehouse.dir", "file:///C:/temp/spark_warehouse")
        .config("spark.driver.extraJavaOptions", "-Djava.io.tmpdir=C:/temp/spark_tmp")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.streaming.metricsEnabled", "false")
        .getOrCreate())

    spark.sparkContext.setLogLevel("WARN")

    # Meredam tumpukan pesan eror kegagalan hapus folder sampah di Windows saat program berhenti
    try:
        log4jLogger = spark._jvm.org.apache.log4j
        log4jLogger.LogManager.getLogger("org.apache.spark.util.ShutdownHookManager").setLevel(log4jLogger.Level.OFF)
        log4jLogger.LogManager.getLogger("org.apache.spark.SparkEnv").setLevel(log4jLogger.Level.OFF)
    except Exception:
        pass

    print("\n[OK] Menghubungkan ke Kafka Broker di 127.0.0.1:9092...")

    kafka_df = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "127.0.0.1:9092")
        .option("subscribe", "ecommerce-clicks")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("kafka.security.protocol", "PLAINTEXT")
        .load())

    schema = StructType([
        StructField("timestamp", StringType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", IntegerType(), True),
        StructField("action", StringType(), True),
        StructField("device", StringType(), True)
    ])

    converted_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*") \
        .withColumn("event_time", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))

    aggregated_df = converted_df \
        .filter(col("price") > 100000) \
        .groupBy(
            window(col("event_time"), "1 minute"),
            col("product_name")
        ) \
        .agg(
            count("*").alias("total_klik"),
            sum("price").alias("total_pendapatan")
        ) \
        .select(
            col("window.start").cast("string").alias("window_start"),
            col("window.end").cast("string").alias("window_end"),
            col("product_name").alias("nama_produk"),
            col("total_klik"),
            col("total_pendapatan")
        )

    print("[SYSTEM] Engine Agregasi Windowing Aktif! Menunggu data...\n")
    
    # PERBAIKAN UTAMA: Mengubah trigger menjadi interval 5 detik agar engine standby terus menerus
    query = (aggregated_df.writeStream
        .foreachBatch(write_aggregated_to_postgres)
        .outputMode("update")
        .option("checkpointLocation", "./checkpoint_agg")
        .trigger(processingTime="5 seconds")
        .start())

    try:
        query.awaitTermination()
    except Exception as exc:
        print(f"[WARN] Aliran streaming terhenti: {exc}")
    finally:
        query.stop()

if __name__ == "__main__":
    main()