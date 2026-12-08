import os
import sys
import argparse
import uuid
from datetime import timedelta
from google.cloud import bigquery
from pyspark import StorageLevel

from pathlib import Path
from dotenv import load_dotenv
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


# ==========================================
# 1. CONFIGURATION
# ==========================================

ROOT_DIR = Path(__file__).resolve().parents[1]

load_dotenv(ROOT_DIR / ".env")

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
RAW_DATASET = os.getenv("BIGQUERY_DATASET", "vtc_raw")
PROCESSED_DATASET = "vtc_processed"

JAR_PATH = (
    ROOT_DIR
    / "spark"
    / "jars"
    / "spark-3.5-bigquery-0.46.1.jar"
)

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

MAX_SPEED_KMH = 130
MAX_DELAY_SECONDS = 120


# ==========================================
# 2. INITIALISATION SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("VTC - GPS Processing")
    .master("local[2]")
    .config("spark.driver.memory", "3g")
    .config("spark.sql.shuffle.partitions", "32")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
   
    .config("spark.jars", str(JAR_PATH))
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

LOCATION = os.getenv("BIGQUERY_LOCATION", "US")
STATE = f"{PROJECT_ID}.{PROCESSED_DATASET}.gps_processing_state"
TARGETS = ("gps_cleaned", "gps_anomalies", "ride_trajectories")
LOOKBACK_MINUTES = 10
client = None


# ==========================================
# 3. LECTURE ET ECRITURE BIGQUERY
# ==========================================

def read_bigquery(table):

    return (
        spark.read
        .format("bigquery")
        .option(
            "table",
            f"{PROJECT_ID}.{RAW_DATASET}.{table}"
        )
        .option("parentProject", PROJECT_ID)
        .load()
    )


def write_stage(df, destination, count, target):
    # Une table vide doit aussi exister pour la transaction finale.
    if count == 0:
        query(f"CREATE TABLE `{destination}` LIKE `{target}`")
    else:
        (df.write.format("bigquery")
         .option("writeMethod", "direct")
         .option("parentProject", PROJECT_ID)
         .mode("append").save(destination))
    query(f"ALTER TABLE `{destination}` SET OPTIONS("
          "expiration_timestamp=TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 DAY))")


# ==========================================
# 4. FORMULE DE HAVERSINE
# ==========================================

def haversine(lat1, lon1, lat2, lon2):

    lat1 = F.radians(lat1)
    lon1 = F.radians(lon1)

    lat2 = F.radians(lat2)
    lon2 = F.radians(lon2)

    delta_lat = lat2 - lat1
    delta_lon = lon2 - lon1

    a = (
        F.pow(F.sin(delta_lat / 2), 2)
        + F.cos(lat1)
        * F.cos(lat2)
        * F.pow(F.sin(delta_lon / 2), 2)
    )

    safe_a = F.when(
        a.isNotNull(),
        F.greatest(
            F.lit(0.0),
            F.least(F.lit(1.0), a)
        )
    )

    return (
        F.lit(6371.0088)
        * 2
        * F.asin(F.sqrt(safe_a))
    )


# ==========================================
# 5. FUSION DES SOURCES GPS
# ==========================================

def load_gps(input_table):
    gps = (spark.read.format("bigquery")
           .option("table", input_table)
           .option("parentProject", PROJECT_ID).load())

    # Conserver la version la plus recente
    dedup_window = (
        Window.partitionBy("event_id")
        .orderBy(
            F.col("ingested_at").desc_nulls_last(),
            F.col("gps_source")
        )
    )

    return (
        gps.withColumn(
            "row_number",
            F.row_number().over(dedup_window)
        )
        .filter(F.col("row_number") == 1)
        .drop("row_number")
    )


# ==========================================
# 6. VALIDATION DES COORDONNEES
# ==========================================

def validate_coordinates(gps):

    missing_data = (
        F.col("event_id").isNull()
        | F.col("ride_id").isNull()
        | F.col("driver_id").isNull()
        | F.col("event_time").isNull()
        | F.col("latitude").isNull()
        | F.col("longitude").isNull()
    )

    invalid_coordinates = (
        ~F.col("latitude").between(-90, 90)
        | ~F.col("longitude").between(-180, 180)
        | F.isnan("latitude")
        | F.isnan("longitude")
    )

    return gps.withColumn(
        "anomaly_type",

        F.when(
            missing_data,
            F.lit("MISSING_DATA")
        )

        .when(
            invalid_coordinates,
            F.lit("INVALID_COORDINATES")
        )

        .otherwise(
            F.lit(None).cast("string")
        )
    )


# ==========================================
# 7. DISTANCES ET VITESSES
# ==========================================

def calculate_movements(gps):

    ride_window = (
        Window.partitionBy("ride_id")
        .orderBy(
            "event_time",
            "sequence_number",
            "event_id"
        )
    )

    gps = (
        gps

        .withColumn(
            "previous_latitude",
            F.lag("latitude").over(ride_window)
        )

        .withColumn(
            "previous_longitude",
            F.lag("longitude").over(ride_window)
        )

        .withColumn(
            "previous_time",
            F.lag("event_time").over(ride_window)
        )

        .withColumn(
            "elapsed_seconds",
            F.col("event_time").cast("double")
            - F.col("previous_time").cast("double")
        )

        .withColumn(
            "segment_distance_km",
            haversine(
                F.col("previous_latitude"),
                F.col("previous_longitude"),
                F.col("latitude"),
                F.col("longitude")
            )
        )

        .withColumn(
            "speed_kmh",

            F.when(
                F.col("elapsed_seconds") > 0,

                F.col("segment_distance_km")
                * 3600
                / F.col("elapsed_seconds")
            )
        )

        .withColumn(
            "production_delay_seconds",

            F.col("produced_at").cast("double")
            - F.col("event_time").cast("double")
        )
    )

    return gps


# ==========================================
# 8. DETECTION DES ANOMALIES
# ==========================================

def detect_anomalies(gps):

    return gps.withColumn(
        "anomaly_type",

        F.when(
            F.col("elapsed_seconds") <= 0,
            F.lit("INVALID_TIME_INTERVAL")
        )

        .when(
            F.col("speed_kmh") > MAX_SPEED_KMH,
            F.lit("EXCESSIVE_SPEED")
        )

        .when(
            F.col("production_delay_seconds")
            > MAX_DELAY_SECONDS,

            F.lit("LATE_PRODUCTION")
        )

        .when(
            F.col("production_delay_seconds") < 0,
            F.lit("INVALID_PRODUCTION_TIME")
        )

        .otherwise(
            F.lit(None).cast("string")
        )
    )


# ==========================================
# 9. IDENTIFICATION DES ZONES
# ==========================================

def assign_zones(gps):

    zones = (
        read_bigquery("zones")
        .select(
            "zone_id",
            "zone_name",

            F.col("latitude")
            .alias("zone_latitude"),

            F.col("longitude")
            .alias("zone_longitude"),

            "radius_m"
        )
    )

    candidates = gps.select("event_id", "latitude", "longitude").crossJoin(F.broadcast(zones))

    candidates = candidates.withColumn(
        "distance_to_zone_m",

        haversine(
            F.col("latitude"),
            F.col("longitude"),
            F.col("zone_latitude"),
            F.col("zone_longitude")
        ) * 1000
    )

    candidates = candidates.filter(
        F.col("distance_to_zone_m") <= F.col("radius_m")
    )

    zone_window = (
        Window.partitionBy("event_id")
        .orderBy("distance_to_zone_m", "zone_id")
    )

    nearest_zones = (
        candidates

        .withColumn(
            "zone_rank",
            F.row_number().over(zone_window)
        )

        .filter(F.col("zone_rank") == 1)

        .select(
            "event_id",
            "zone_id",
            "zone_name",
            "distance_to_zone_m"
        )
    )

    return gps.join(
        nearest_zones,
        on="event_id",
        how="left"
    )


# ==========================================
# 10. RECONSTITUTION DES TRAJETS
# ==========================================

def build_trajectories(gps):

    return (

        gps.groupBy("ride_id", "driver_id")

        .agg(

            F.count("*").alias("gps_points"),

            F.min("event_time")
            .alias("trajectory_start"),

            F.max("event_time")
            .alias("trajectory_end"),

            F.sum(
                F.coalesce(
                    F.col("segment_distance_km"),
                    F.lit(0.0)
                )
            ).alias("total_distance_km"),

            F.sum(
                F.coalesce(
                    F.col("elapsed_seconds"),
                    F.lit(0.0)
                )
            ).alias("observed_seconds"),

            F.max("speed_kmh")
            .alias("max_speed_kmh"),

            F.countDistinct("zone_id")
            .alias("visited_zones")
        )

        .withColumn(
            "duration_seconds",

            F.col("trajectory_end").cast("double")
            - F.col("trajectory_start").cast("double")
        )

        .withColumn(
            "average_speed_kmh",

            F.when(
                F.col("observed_seconds") > 0,

                F.col("total_distance_km")
                * 3600
                / F.col("observed_seconds")
            )
        )

        .withColumn(
            "total_distance_km",
            F.round("total_distance_km", 3)
        )

        .withColumn(
            "average_speed_kmh",
            F.round("average_speed_kmh", 2)
        )
    )


# ==========================================
# 11. PROGRAMME PRINCIPAL
# ==========================================

def query(sql, parameters=None):
    config = bigquery.QueryJobConfig(query_parameters=parameters or [])
    return client.query(sql, job_config=config, location=LOCATION).result()


def table_name(name):
    return f"{PROJECT_ID}.{PROCESSED_DATASET}.{name}"


def prepare_input(mode, destination):
    query(f"CREATE TABLE IF NOT EXISTS `{STATE}` (watermark TIMESTAMP)")
    state = list(query(f"SELECT MAX(watermark) AS watermark FROM `{STATE}`"))[0]
    previous = state.watermark
    if mode == "incremental" and previous is None:
        raise RuntimeError("Initialiser avec --mode full avant le mode incremental.")
    upper = list(query("SELECT CURRENT_TIMESTAMP() AS cutoff"))[0].cutoff
    params = [bigquery.ScalarQueryParameter("upper", "TIMESTAMP", upper)]
    columns = ("event_id, ride_id, driver_id, event_time, produced_at, "
               "ingested_at, latitude, longitude, sequence_number")
    raw = f"{PROJECT_ID}.{RAW_DATASET}"
    union = f"""SELECT {columns}, 'history' AS gps_source FROM `{raw}.gps_history`
        UNION ALL SELECT {columns}, 'kafka' AS gps_source FROM `{raw}.gps_events`"""
    condition = "TRUE"
    if mode == "incremental":
        params.append(bigquery.ScalarQueryParameter(
            "lower", "TIMESTAMP", previous - timedelta(minutes=LOOKBACK_MINUTES)))
        condition = "(ingested_at IS NULL OR ingested_at >= @lower)"
    # Materialiser une seule image des sources avant de lancer Spark.
    # Toutes les positions des courses touchees sont relues, meme anciennes.
    sql = f"""CREATE TABLE `{destination}`
      OPTIONS(expiration_timestamp=TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)) AS
      WITH raw_gps AS ({union}),
      snapshot AS (SELECT * FROM raw_gps
                   WHERE ingested_at IS NULL OR ingested_at <= @upper),
      affected AS (SELECT DISTINCT ride_id FROM snapshot WHERE {condition})
      SELECT s.* FROM snapshot s
      JOIN affected a ON s.ride_id IS NOT DISTINCT FROM a.ride_id"""
    query(sql, params)
    return upper


def publish(mode, input_table, stages, upper):
    # Les trois sorties et le watermark sont publies ensemble.
    # Le remplacement par course elimine aussi les anciennes anomalies
    # qui deviennent valides (et inversement).
    statements = ["BEGIN TRANSACTION;"]
    for target, stage, df in stages:
        names = ", ".join(f"`{c}`" for c in df.columns)
        if mode == "full":
            predicate = "TRUE"
        else:
            # IN uses an ordinary equality semi-join supported by BigQuery.
            predicate = (f"t.ride_id IN (SELECT DISTINCT ride_id FROM `{input_table}` "
                         "WHERE ride_id IS NOT NULL)")
            # NULL ride IDs are handled separately, without a correlated join.
            statements.append(
                f"IF EXISTS (SELECT 1 FROM `{input_table}` WHERE ride_id IS NULL) THEN "
                f"DELETE FROM `{target}` WHERE ride_id IS NULL; END IF;"
            )
        statements.append(f"DELETE FROM `{target}` AS t WHERE {predicate};")
        statements.append(f"INSERT INTO `{target}` ({names}) SELECT {names} FROM `{stage}`;")
    statements.extend([f"DELETE FROM `{STATE}` WHERE TRUE;",
                       f"INSERT INTO `{STATE}` (watermark) VALUES (@upper);",
                       "COMMIT TRANSACTION;"])
    query("\n".join(statements), [bigquery.ScalarQueryParameter("upper", "TIMESTAMP", upper)])


def main():
    global client
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["full", "incremental"], default="incremental")
    args = parser.parse_args()
    if not PROJECT_ID:
        raise ValueError("GCP_PROJECT_ID manquant")
    client = bigquery.Client(project=PROJECT_ID, location=LOCATION)
    # Cette migration reutilise les trois tables deja validees dans le projet.
    for name in TARGETS:
        client.get_table(table_name(name))
    run_id = uuid.uuid4().hex[:16]
    input_table = table_name(f"_gps_work_{run_id}_input")
    temporary = [input_table]
    print(f"=== VTC GPS PROCESSING | {args.mode.upper()} ===")
    try:
        upper = prepare_input(args.mode, input_table)
        gps = load_gps(input_table).persist(StorageLevel.DISK_ONLY)
        total = gps.count()
        print(f"Positions GPS uniques a traiter : {total}")
        if total == 0:
            if args.mode == "full":
                raise RuntimeError("Source vide : full refresh annule par securite.")
            query(f"BEGIN TRANSACTION; DELETE FROM `{STATE}` WHERE TRUE; "
                  f"INSERT INTO `{STATE}` (watermark) VALUES (@upper); COMMIT TRANSACTION;",
                  [bigquery.ScalarQueryParameter("upper", "TIMESTAMP", upper)])
            print("[OK] Aucun nouveau GPS a traiter.")
            return
        validated = validate_coordinates(gps)
        invalid = validated.filter(F.col("anomaly_type").isNotNull())
        valid = validated.filter(F.col("anomaly_type").isNull()).drop("anomaly_type")
        analyzed = detect_anomalies(calculate_movements(valid)).persist(StorageLevel.DISK_ONLY)
        anomalies = invalid.unionByName(
            analyzed.filter(F.col("anomaly_type").isNotNull()),
            allowMissingColumns=True).persist(StorageLevel.DISK_ONLY)
        cleaned = analyzed.filter(F.col("anomaly_type").isNull())
        enriched = assign_zones(cleaned).persist(StorageLevel.DISK_ONLY)
        trajectories = build_trajectories(enriched).persist(StorageLevel.DISK_ONLY)
        counts = [enriched.count(), anomalies.count(), trajectories.count()]
        print(f"GPS nettoyes : {counts[0]}")
        print(f"GPS anomalies : {counts[1]}")
        print(f"Trajectoires : {counts[2]}")
        if counts[0] + counts[1] != total:
            raise RuntimeError("Controle de conservation GPS en echec")
        anomalies.groupBy("anomaly_type").count().show()
        stages = []
        for name, df, count in zip(TARGETS, (enriched, anomalies, trajectories), counts):
            target = table_name(name)
            stage = table_name(f"_gps_work_{run_id}_{name}")
            temporary.append(stage)
            write_stage(df, stage, count, target)
            stages.append((target, stage, df))
            print(f"[OK] Staging : {name}")
        publish(args.mode, input_table, stages, upper)
        print(f"[OK] Watermark : {upper.isoformat()}")
        print("[OK] Traitement GPS termine !")
    finally:
        for name in temporary:
            try:
                client.delete_table(name, not_found_ok=True)
            except Exception as exc:
                print(f"[WARN] Nettoyage {name}: {exc}")


if __name__ == "__main__":
    try:
        main()
    finally:
        spark.stop()
