
import os
import json
import uuid
import random
import time
import math

from decimal import Decimal
from datetime import datetime, timezone

from dotenv import load_dotenv
from confluent_kafka import Producer
from seed_data import get_connection

load_dotenv()

producer = Producer({
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS"
    ),
    "enable.idempotence": True,
    "acks": "all"
})


# ==========================================
# 1. FONCTIONS UTILITAIRES
# ==========================================

def now():
    return datetime.now(timezone.utc)


def generate_id(prefix):
    return f"{prefix}_{uuid.uuid4().hex[:24]}"


# ==========================================
# 2. PUBLICATION DES EVENEMENTS KAFKA
# ==========================================

def publish_event(topic, event_type, key, data):

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "schema_version": 1,
        "event_time": now().isoformat(),
        "produced_at": now().isoformat(),
        **data
    }

    errors = []

    def delivery_report(err, msg):
        if err is not None:
            errors.append(str(err))

    producer.produce(
        topic=topic,
        key=key,
        value=json.dumps(event),
        callback=delivery_report
    )

    remaining = producer.flush(10)

    if remaining or errors:
        raise RuntimeError(
            f"Echec Kafka : {errors}, "
            f"messages restants : {remaining}"
        )

    print(f"[KAFKA] {event_type}")


# ==========================================
# 3. CALCUL DE LA DISTANCE
# ==========================================

def calculate_distance(lat1, lon1, lat2, lon2):

    radius = 6371

    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)

    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(dlon / 2) ** 2
    )

    return radius * 2 * math.asin(
        min(1, math.sqrt(a))
    )


# ==========================================
# 4. GENERATION DES POSITIONS GPS
# ==========================================

def simulate_gps(ride_id, driver_id, pickup, dropoff):

    print("\n--- Simulation GPS ---")

    number_of_points = 10

    for i in range(number_of_points):

        progress = i / (number_of_points - 1)

        latitude = (
            pickup[1]
            + (dropoff[1] - pickup[1]) * progress
        )

        longitude = (
            pickup[2]
            + (dropoff[2] - pickup[2]) * progress
        )

        publish_event(
            "vtc.gps",
            "gps.position",
            ride_id,
            {
                "ride_id": ride_id,
                "driver_id": driver_id,
                "latitude": round(latitude, 6),
                "longitude": round(longitude, 6),
                "sequence_number": i + 1
            }
        )

        time.sleep(0.5)


# ==========================================
# 5. SIMULATION D'UNE COURSE
# ==========================================

def simulate_ride():

    ride_id = generate_id("r")

    with get_connection() as conn:

        with conn.cursor() as cur:

            # ----------------------------------
            # Selection d'un client
            # ----------------------------------

            cur.execute("""
                SELECT customer_id
                FROM customers
                ORDER BY RANDOM()
                LIMIT 1
            """)

            customer_id = cur.fetchone()[0]

            # ----------------------------------
            # Selection des zones
            # ----------------------------------

            cur.execute("""
                SELECT zone_id, latitude, longitude
                FROM zones
                WHERE latitude IS NOT NULL
                  AND longitude IS NOT NULL
                ORDER BY RANDOM()
                LIMIT 2
            """)

            pickup, dropoff = cur.fetchall()

            # ----------------------------------
            # Creation de la course
            # ----------------------------------

            cur.execute("""
                INSERT INTO rides (
                    ride_id,
                    customer_id,
                    pickup_zone_id,
                    dropoff_zone_id,
                    status,
                    requested_at
                )
                VALUES (%s, %s, %s, %s, 'REQUESTED', %s)
            """, (
                ride_id,
                customer_id,
                pickup[0],
                dropoff[0],
                now()
            ))

            conn.commit()

            print(f"\nCourse : {ride_id}")
            print(f"Client : {customer_id}")
            print(f"Depart : {pickup[0]}")
            print(f"Destination : {dropoff[0]}")

            print("[POSTGRES] Course REQUESTED")

            publish_event(
                "vtc.rides",
                "ride.requested",
                ride_id,
                {
                    "ride_id": ride_id,
                    "customer_id": customer_id,
                    "pickup_zone_id": pickup[0],
                    "dropoff_zone_id": dropoff[0]
                }
            )

            time.sleep(1)

            # ----------------------------------
            # Selection d'un chauffeur disponible
            # ----------------------------------

            cur.execute("""
                SELECT d.driver_id, v.vehicle_id
                FROM drivers d
                JOIN vehicles v
                  ON d.driver_id = v.driver_id
                WHERE d.status = 'AVAILABLE'
                ORDER BY RANDOM()
                LIMIT 1
                FOR UPDATE OF d SKIP LOCKED
            """)

            driver = cur.fetchone()

            if driver is None:

                cur.execute("""
                    UPDATE rides
                    SET status = 'CANCELLED',
                        cancelled_at = NOW(),
                        cancellation_reason =
                            'NO_DRIVER_AVAILABLE',
                        updated_at = NOW()
                    WHERE ride_id = %s
                """, (ride_id,))

                conn.commit()

                publish_event(
                    "vtc.rides",
                    "ride.cancelled",
                    ride_id,
                    {
                        "ride_id": ride_id,
                        "reason": "NO_DRIVER_AVAILABLE"
                    }
                )

                return

            driver_id, vehicle_id = driver

            # ----------------------------------
            # Acceptation de la course
            # ----------------------------------

            cur.execute("""
                UPDATE rides
                SET driver_id = %s,
                    vehicle_id = %s,
                    status = 'ACCEPTED',
                    accepted_at = NOW(),
                    updated_at = NOW()
                WHERE ride_id = %s
            """, (
                driver_id,
                vehicle_id,
                ride_id
            ))

            cur.execute("""
                UPDATE drivers
                SET status = 'BUSY',
                    updated_at = NOW()
                WHERE driver_id = %s
            """, (driver_id,))

            conn.commit()

            print(f"\nChauffeur : {driver_id}")
            print("[POSTGRES] Course ACCEPTED")

            publish_event(
                "vtc.rides",
                "ride.accepted",
                ride_id,
                {
                    "ride_id": ride_id,
                    "driver_id": driver_id,
                    "vehicle_id": vehicle_id
                }
            )

            publish_event(
                "vtc.drivers",
                "driver.status_changed",
                driver_id,
                {
                    "driver_id": driver_id,
                    "status": "BUSY",
                    "ride_id": ride_id
                }
            )

            time.sleep(1)

            # ----------------------------------
            # Demarrage de la course
            # ----------------------------------

            cur.execute("""
                UPDATE rides
                SET status = 'IN_PROGRESS',
                    started_at = NOW(),
                    updated_at = NOW()
                WHERE ride_id = %s
            """, (ride_id,))

            conn.commit()

            print("\n[POSTGRES] Course IN_PROGRESS")

            publish_event(
                "vtc.rides",
                "ride.started",
                ride_id,
                {
                    "ride_id": ride_id,
                    "driver_id": driver_id
                }
            )

            # ----------------------------------
            # Positions GPS
            # ----------------------------------

            simulate_gps(
                ride_id,
                driver_id,
                pickup,
                dropoff
            )

            # ----------------------------------
            # Calcul du prix
            # ----------------------------------

            distance = round(
                calculate_distance(
                    pickup[1],
                    pickup[2],
                    dropoff[1],
                    dropoff[2]
                ),
                2
            )

            fare = (
                Decimal("4.50")
                + Decimal(str(distance))
                * Decimal("1.75")
            ).quantize(Decimal("0.01"))

            earnings = (
                fare * Decimal("0.75")
            ).quantize(Decimal("0.01"))

            # ----------------------------------
            # Fin de la course
            # ----------------------------------

            cur.execute("""
                UPDATE rides
                SET status = 'COMPLETED',
                    completed_at = NOW(),
                    distance_km = %s,
                    fare_amount = %s,
                    driver_earnings = %s,
                    updated_at = NOW()
                WHERE ride_id = %s
            """, (
                distance,
                fare,
                earnings,
                ride_id
            ))

            cur.execute("""
                UPDATE drivers
                SET status = 'AVAILABLE',
                    updated_at = NOW()
                WHERE driver_id = %s
            """, (driver_id,))

            conn.commit()

            print("\n[POSTGRES] Course COMPLETED")

            publish_event(
                "vtc.rides",
                "ride.completed",
                ride_id,
                {
                    "ride_id": ride_id,
                    "driver_id": driver_id,
                    "distance_km": distance,
                    "fare_amount": float(fare),
                    "driver_earnings": float(earnings),
                    "currency": "CAD"
                }
            )

            publish_event(
                "vtc.drivers",
                "driver.status_changed",
                driver_id,
                {
                    "driver_id": driver_id,
                    "status": "AVAILABLE",
                    "ride_id": ride_id
                }
            )

            # ----------------------------------
            # Paiement
            # ----------------------------------

            payment_id = generate_id("p")

            payment_method = random.choice(
                ["CARD", "CASH", "WALLET"]
            )

            payment_status = random.choices(
                ["CAPTURED", "FAILED"],
                weights=[95, 5],
                k=1
            )[0]

            paid_at = (
                now()
                if payment_status == "CAPTURED"
                else None
            )

            cur.execute("""
                INSERT INTO payments (
                    payment_id,
                    ride_id,
                    amount,
                    payment_method,
                    status,
                    paid_at
                )
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (
                payment_id,
                ride_id,
                fare,
                payment_method,
                payment_status,
                paid_at
            ))

            conn.commit()

            print(
                f"[POSTGRES] Paiement {payment_status}"
            )

            publish_event(
                "vtc.payments",
                f"payment.{payment_status.lower()}",
                ride_id,
                {
                    "payment_id": payment_id,
                    "ride_id": ride_id,
                    "amount": float(fare),
                    "currency": "CAD",
                    "payment_method": payment_method,
                    "status": payment_status
                }
            )

            # ----------------------------------
            # Resume final
            # ----------------------------------

            print("\n=== RESUME DE LA COURSE ===")
            print(f"Course : {ride_id}")
            print(f"Distance : {distance} km")
            print(f"Prix : {fare} CAD")
            print(f"Revenu chauffeur : {earnings} CAD")
            print(f"Paiement : {payment_status}")
            print("Simulation terminee !")


if __name__ == "__main__":

    print("=== VTC DATA PLATFORM ===")

    simulate_ride()
