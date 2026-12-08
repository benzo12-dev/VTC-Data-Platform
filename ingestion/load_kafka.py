
import os
import json
import time
import dlt

from pathlib import Path
from datetime import datetime, timezone
from dotenv import load_dotenv
from confluent_kafka import Consumer, TopicPartition


# ==========================================
# 1. CONFIGURATION
# ==========================================

ROOT_DIR = Path(__file__).resolve().parents[1]

load_dotenv(ROOT_DIR / ".env")

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
DATASET = os.getenv("BIGQUERY_DATASET", "vtc_raw")
LOCATION = os.getenv("BIGQUERY_LOCATION", "US")

KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS"
)

GROUP_ID = "vtc-bigquery-ingestion-v1"

MAX_MESSAGES = 10000
MAX_POLL_SECONDS = 30
IDLE_TIMEOUT = 8

TOPIC_TABLES = {
    "vtc.rides": "ride_events",
    "vtc.gps": "gps_events",
    "vtc.payments": "payment_events",
    "vtc.drivers": "driver_events"
}


# ==========================================
# 2. CONFIGURATION DU CONSOMMATEUR
# ==========================================

def create_consumer():

    return Consumer({
        "bootstrap.servers": KAFKA_SERVER,
        "group.id": GROUP_ID,

        # Lire les anciens messages au premier lancement
        "auto.offset.reset": "earliest",

        # Confirmation manuelle des offsets
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,

        # Autoriser un chargement BigQuery assez long
        "max.poll.interval.ms": 900000
    })


# ==========================================
# 3. EXTRACTION DES EVENEMENTS
# ==========================================

def consume_events(consumer):

    batches = {
        table: []
        for table in TOPIC_TABLES.values()
    }

    offsets = {}

    total = 0

    start_time = time.monotonic()
    last_message = start_time

    consumer.subscribe(
        list(TOPIC_TABLES.keys())
    )

    print("Lecture des evenements Kafka...\n")

    while total < MAX_MESSAGES:

        current_time = time.monotonic()

        if current_time - start_time >= MAX_POLL_SECONDS:
            break

        message = consumer.poll(timeout=1.0)

        if message is None:

            if (
                time.monotonic() - last_message
                >= IDLE_TIMEOUT
            ):
                break

            continue

        if message.error():
            raise RuntimeError(
                str(message.error())
            )

        last_message = time.monotonic()

        topic = message.topic()
        table = TOPIC_TABLES[topic]

        # Convertir le message JSON
        event = json.loads(
            message.value().decode("utf-8")
        )

        if not event.get("event_id"):
            raise ValueError(
                "Evenement sans event_id"
            )

        # Ajouter les metadonnees Kafka
        event["kafka_topic"] = topic

        event["kafka_partition"] = (
            message.partition()
        )

        event["kafka_offset"] = (
            message.offset()
        )

        event["ingested_at"] = datetime.now(
            timezone.utc
        ).isoformat()

        # Ajouter au lot
        batches[table].append(event)

        total += 1

        # Memoriser le prochain offset a lire
        key = (
            topic,
            message.partition()
        )

        offsets[key] = max(
            offsets.get(key, 0),
            message.offset() + 1
        )

    print("=== EVENEMENTS EXTRAITS ===")

    for table, events in batches.items():

        print(
            f"{table}: {len(events)} messages"
        )

    print(f"Total: {total} messages")

    return batches, offsets, total


# ==========================================
# 4. RESSOURCES DLT
# ==========================================

def create_resources(batches):

    resources = []

    for table, events in batches.items():

        if not events:
            continue

        resource = dlt.resource(
            events,
            name=table,
            primary_key="event_id",
            write_disposition="merge",
            columns={
                "event_time": {
                    "data_type": "timestamp"
                },
                "produced_at": {
                    "data_type": "timestamp"
                },
                "ingested_at": {
                    "data_type": "timestamp"
                }
            }
        )

        resources.append(resource)

    return resources


# ==========================================
# 5. CHARGEMENT BIGQUERY
# ==========================================

def load_bigquery(batches):

    pipeline = dlt.pipeline(
        pipeline_name="vtc_kafka_pipeline",

        destination=dlt.destinations.bigquery(
            project_id=PROJECT_ID,
            location=LOCATION
        ),

        dataset_name=DATASET,
        progress="log"
    )

    resources = create_resources(batches)

    load_info = pipeline.run(resources)

    # Interrompre le programme si un job a echoue
    load_info.raise_on_failed_jobs()

    print("\n=== CHARGEMENT BIGQUERY ===")
    print(load_info)


# ==========================================
# 6. CONFIRMATION DES OFFSETS
# ==========================================

def commit_offsets(consumer, offsets):

    partitions = [
        TopicPartition(
            topic,
            partition,
            offset
        )

        for (topic, partition), offset
        in offsets.items()
    ]

    committed = consumer.commit(
        offsets=partitions,
        asynchronous=False
    )

    for partition in committed or []:

        if partition.error:
            raise RuntimeError(
                str(partition.error)
            )

    print("[OK] Offsets Kafka confirmes")


# ==========================================
# 7. PROGRAMME PRINCIPAL
# ==========================================

def main():

    print("=== VTC DATA PLATFORM ===")
    print("Kafka -> dlt -> BigQuery\n")

    consumer = create_consumer()

    try:

        batches, offsets, total = consume_events(
            consumer
        )

        if total == 0:

            print(
                "\nAucun nouvel evenement disponible."
            )

            return

        load_bigquery(batches)

        # Confirmer les offsets uniquement
        # apres un chargement reussi
        commit_offsets(consumer, offsets)

        print(
            "\n[OK] Ingestion Kafka terminee !"
        )

    finally:

        consumer.close()


if __name__ == "__main__":
    main()
