
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Utiliser le Python de notre environnement virtuel
os.environ["PYSPARK_PYTHON"] = sys.executable

# 1. Initialiser Spark
spark = (
    SparkSession.builder
    .appName("VTC Data Platform - Test Spark")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:

    print("=== TEST APACHE SPARK ===")
    print(f"Version Spark : {spark.version}")

    # 2. Creer des donnees de test
    data = [
        ("r_001", 12.50),
        ("r_002", 25.00),
        ("r_003", 18.50),
        ("r_004", 14.00),
        ("r_005", 30.00)
    ]

    # 3. Creer un DataFrame
    df = spark.createDataFrame(
        data,
        ["ride_id", "fare_amount"]
    )

    print("\n=== COURSES ===")
    df.show()

    # 4. Calculer des indicateurs
    print("\n=== KPI ===")

    df.agg(
        F.count("*").alias("total_rides"),
        F.sum("fare_amount").alias("total_revenue"),
        F.avg("fare_amount").alias("average_fare")
    ).show()

    print("[OK] Apache Spark operationnel !")

finally:

    # 5. Arreter Spark
    spark.stop()
