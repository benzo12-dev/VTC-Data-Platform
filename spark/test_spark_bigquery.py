
import os
import sys

from pathlib import Path
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ==========================================
# 1. CONFIGURATION
# ==========================================

ROOT_DIR = Path(__file__).resolve().parents[1]

load_dotenv(ROOT_DIR / ".env")

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
DATASET = os.getenv("BIGQUERY_DATASET", "vtc_raw")

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

# Identifiants Google Cloud

credentials = os.getenv(
    "GOOGLE_APPLICATION_CREDENTIALS"
)

if not credentials or not Path(credentials).is_file():

    raise FileNotFoundError(
        "Identifiants Google Cloud ADC introuvables"
    )

# Connecteur BigQuery

JAR_PATH = (
    ROOT_DIR
    / "spark"
    / "jars"
    / "spark-3.5-bigquery-0.46.1.jar"
)

if not JAR_PATH.is_file():

    raise FileNotFoundError(
        f"Connecteur introuvable : {JAR_PATH}"
    )


# ==========================================
# 2. INITIALISATION SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("VTC Data Platform - BigQuery Test")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.jars", str(JAR_PATH))
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# ==========================================
# 3. LECTURE BIGQUERY
# ==========================================

def read_bigquery(table):

    return (
        spark.read
        .format("bigquery")
        .option(
            "table",
            f"{PROJECT_ID}.{DATASET}.{table}"
        )
        .option("parentProject", PROJECT_ID)
        .load()
    )


# ==========================================
# 4. PROGRAMME PRINCIPAL
# ==========================================

try:

    print("=== SPARK BIGQUERY TEST ===")
    print(f"Spark : {spark.version}")
    print(f"Projet : {PROJECT_ID}")
    print(f"Dataset : {DATASET}")

    gps_history = read_bigquery("gps_history")

    gps_events = read_bigquery("gps_events")

    print("\n=== VOLUMETRIE ===")

    print(
        f"GPS historique : {gps_history.count()}"
    )

    print(
        f"GPS Kafka : {gps_events.count()}"
    )

    print("\n=== SCHEMA GPS HISTORIQUE ===")

    gps_history.printSchema()

    print("\n=== SCHEMA GPS KAFKA ===")

    gps_events.printSchema()

    columns = [
        "event_id",
        "ride_id",
        "driver_id",
        "event_time",
        "latitude",
        "longitude"
    ]

    gps = (
        gps_history.select(*columns)
        .withColumn("source", F.lit("history"))
        .unionByName(
            gps_events.select(*columns)
            .withColumn("source", F.lit("kafka"))
        )
    )

    print("\n=== GPS FUSIONNES ===")

    gps.show(5, truncate=False)

    print("\n=== STATISTIQUES ===")

    gps.agg(
        F.count("*").alias("total_gps_points"),

        F.countDistinct("event_id")
        .alias("unique_events"),

        F.countDistinct("ride_id")
        .alias("total_rides"),

        F.countDistinct("driver_id")
        .alias("total_drivers")

    ).show()

    print("\n=== REPARTITION PAR SOURCE ===")

    gps.groupBy("source").count().show()

    print(
        "\n[OK] Connexion Spark BigQuery reussie !"
    )

finally:

    spark.stop()
