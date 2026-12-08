
import os
import psycopg

from dotenv import load_dotenv
from confluent_kafka.admin import AdminClient

# Charger les variables du fichier .env
load_dotenv()


def test_postgres():
    """Tester la connexion a PostgreSQL."""

    try:
        with psycopg.connect(
            host=os.getenv("POSTGRES_HOST"),
            port=os.getenv("POSTGRES_PORT"),
            dbname=os.getenv("POSTGRES_DB"),
            user=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD"),
            connect_timeout=5
        ) as conn:

            with conn.cursor() as cur:
                cur.execute("SELECT current_database();")
                database = cur.fetchone()[0]

                print("[OK] PostgreSQL connecte")
                print(f"Base de donnees : {database}")

        return True

    except Exception as error:
        print(f"[ERREUR] PostgreSQL : {error}")
        return False


def test_kafka():
    """Tester la connexion au broker Kafka."""

    try:
        admin = AdminClient({
            "bootstrap.servers": os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS"
            )
        })

        metadata = admin.list_topics(timeout=10)

        print("[OK] Kafka connecte")
        print(f"Nombre de brokers : {len(metadata.brokers)}")
        print(f"Topics : {list(metadata.topics.keys())}")

        return True

    except Exception as error:
        print(f"[ERREUR] Kafka : {error}")
        return False


if __name__ == "__main__":

    print("=== VTC DATA PLATFORM ===")
    print("Test des connexions\n")

    postgres_ok = test_postgres()
    kafka_ok = test_kafka()

    if postgres_ok and kafka_ok:
        print("\nTous les services sont operationnels.")
    else:
        print("\nCertains services sont indisponibles.")
        raise SystemExit(1)
