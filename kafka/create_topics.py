
import os

from dotenv import load_dotenv
from confluent_kafka.admin import AdminClient, NewTopic

load_dotenv()

# Connexion au broker Kafka
admin = AdminClient({
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS"
    )
})

# Configuration des topics
TOPICS = {
    "vtc.rides": 3,
    "vtc.gps": 6,
    "vtc.payments": 3,
    "vtc.drivers": 3
}


def create_topics():

    print("=== CREATION DES TOPICS KAFKA ===\n")

    # Recuperer les topics existants
    metadata = admin.list_topics(timeout=10)
    existing_topics = metadata.topics

    new_topics = []

    for name, partitions in TOPICS.items():

        if name in existing_topics:
            print(f"[INFO] {name} existe deja")
            continue

        topic = NewTopic(
            topic=name,
            num_partitions=partitions,
            replication_factor=1
        )

        new_topics.append(topic)

    # Creer uniquement les topics manquants
    if new_topics:

        futures = admin.create_topics(
            new_topics,
            request_timeout=15
        )

        for name, future in futures.items():
            future.result()
            print(f"[OK] Topic {name} cree")

    # Verification finale
    metadata = admin.list_topics(timeout=10)

    print("\n=== TOPICS DISPONIBLES ===")

    for name, expected in TOPICS.items():

        topic = metadata.topics[name]
        actual = len(topic.partitions)

        print(f"{name} : {actual} partitions")

        if actual != expected:
            raise RuntimeError(
                f"{name}: nombre de partitions incorrect"
            )

    print("\nConfiguration Kafka terminee !")


if __name__ == "__main__":
    create_topics()
