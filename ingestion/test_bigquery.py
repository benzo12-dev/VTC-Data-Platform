
import os
import google.auth

from dotenv import load_dotenv
from google.cloud import bigquery

load_dotenv()


def test_bigquery():

    print("=== TEST BIGQUERY ===\n")

    project_id = os.getenv("GCP_PROJECT_ID")
    location = os.getenv("BIGQUERY_LOCATION")
    dataset = os.getenv("BIGQUERY_DATASET")

    # 1. Recuperer les identifiants ADC
    credentials, detected_project = google.auth.default()

    print("[OK] Authentification ADC")
    print(f"Projet detecte : {detected_project}")

    # 2. Creer le client BigQuery
    client = bigquery.Client(
        project=project_id,
        credentials=credentials,
        location=location
    )

    # 3. Verifier le dataset
    dataset_id = f"{project_id}.{dataset}"

    info = client.get_dataset(dataset_id)

    print(f"[OK] Dataset : {info.dataset_id}")
    print(f"Localisation : {info.location}")

    if info.location.upper() != location.upper():
        raise RuntimeError(
            "La localisation du dataset est incorrecte"
        )

    # 4. Tester une requete SQL
    query = """
        SELECT
            'VTC Data Platform' AS project_name,
            CURRENT_TIMESTAMP() AS connected_at,
            1 AS connection_ok
    """

    results = client.query(query).result()

    for row in results:
        print("\n=== RESULTAT SQL ===")
        print(f"Projet : {row.project_name}")
        print(f"Connexion : {row.connection_ok}")
        print(f"Date : {row.connected_at}")

    # 5. Afficher les tables existantes
    tables = list(client.list_tables(dataset_id))

    print(f"\nNombre de tables : {len(tables)}")

    for table in tables:
        print(f" - {table.table_id}")

    print("\n[OK] BigQuery operationnel !")


if __name__ == "__main__":
    test_bigquery()
