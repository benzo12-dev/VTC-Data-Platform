
import os
import dlt
import psycopg

from pathlib import Path
from datetime import datetime, timezone
from psycopg import sql
from psycopg.rows import dict_row
from dotenv import load_dotenv


# ==========================================
# 1. CONFIGURATION
# ==========================================

ROOT_DIR = Path(__file__).resolve().parents[1]

load_dotenv(ROOT_DIR / ".env")

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
DATASET = os.getenv("BIGQUERY_DATASET", "vtc_raw")
LOCATION = os.getenv("BIGQUERY_LOCATION", "US")

BATCH_SIZE = 5000


# ==========================================
# 2. CONNEXION POSTGRESQL
# ==========================================

def get_connection():

    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST"),
        port=os.getenv("POSTGRES_PORT"),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        connect_timeout=10
    )


# ==========================================
# 3. EXTRACTION DES DONNEES
# ==========================================

def extract_rows(table, since=None):

    query = sql.SQL(
        "SELECT * FROM {}"
    ).format(sql.Identifier(table))

    params = ()

    if since is not None:

        query += sql.SQL(
            " WHERE updated_at >= %s "
            " ORDER BY updated_at"
        )

        params = (since,)

    total = 0

    with get_connection() as conn:

        with conn.cursor(
            name=f"cursor_{table}",
            row_factory=dict_row
        ) as cur:

            cur.execute(query, params)

            while True:

                rows = cur.fetchmany(BATCH_SIZE)

                if not rows:
                    break

                total += len(rows)

                yield rows

    print(f"[EXTRACT] {table}: {total} lignes")


# ==========================================
# 4. TABLES DE REFERENCE
# ==========================================

@dlt.resource(
    name="customers",
    primary_key="customer_id",
    write_disposition="merge"
)
def customers():

    yield from extract_rows("customers")


@dlt.resource(
    name="vehicles",
    primary_key="vehicle_id",
    write_disposition="merge"
)
def vehicles():

    yield from extract_rows("vehicles")


@dlt.resource(
    name="zones",
    primary_key="zone_id",
    write_disposition="merge"
)
def zones():

    yield from extract_rows("zones")


# ==========================================
# 5. TABLES INCREMENTALES
# ==========================================

INITIAL_DATE = datetime(
    2000, 1, 1,
    tzinfo=timezone.utc
)


@dlt.resource(
    name="drivers",
    primary_key="driver_id",
    write_disposition="merge"
)
def drivers(
    updated_at=dlt.sources.incremental(
        "updated_at",
        initial_value=INITIAL_DATE
    )
):

    yield from extract_rows(
        "drivers",
        updated_at.start_value
    )


@dlt.resource(
    name="rides",
    primary_key="ride_id",
    write_disposition="merge"
)
def rides(
    updated_at=dlt.sources.incremental(
        "updated_at",
        initial_value=INITIAL_DATE
    )
):

    yield from extract_rows(
        "rides",
        updated_at.start_value
    )


@dlt.resource(
    name="payments",
    primary_key="payment_id",
    write_disposition="merge"
)
def payments(
    updated_at=dlt.sources.incremental(
        "updated_at",
        initial_value=INITIAL_DATE
    )
):

    yield from extract_rows(
        "payments",
        updated_at.start_value
    )


# ==========================================
# 6. SOURCE DLT
# ==========================================

@dlt.source(name="vtc_postgres")
def postgres_source():

    return [
        customers(),
        drivers(),
        vehicles(),
        zones(),
        rides(),
        payments()
    ]


# ==========================================
# 7. PIPELINE PRINCIPAL
# ==========================================

def main():

    print("=== VTC DATA PLATFORM ===")
    print("PostgreSQL -> dlt -> BigQuery\n")

    print(f"Projet : {PROJECT_ID}")
    print(f"Dataset : {DATASET}")
    print(f"Localisation : {LOCATION}\n")

    pipeline = dlt.pipeline(
        pipeline_name="vtc_postgres_pipeline",
        destination=dlt.destinations.bigquery(
            project_id=PROJECT_ID,
            location=LOCATION
        ),
        dataset_name=DATASET,
        progress="log"
    )

    load_info = pipeline.run(
        postgres_source()
    )

    load_info.raise_on_failed_jobs()

    print("\n=== RESULTAT DU CHARGEMENT ===")

    print(load_info)

    print("\n[OK] Ingestion PostgreSQL terminee !")


if __name__ == "__main__":
    main()
