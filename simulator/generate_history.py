import argparse
import json
import math
import random
import uuid

from pathlib import Path
from decimal import Decimal
from datetime import datetime, timedelta, timezone

from seed_data import get_connection


# ==========================================
# 1. CONFIGURATION
# ==========================================

HOUR_WEIGHTS = [
    6, 4, 3, 2, 2, 4,
    10, 18, 21, 16, 12, 12,
    14, 14, 13, 16, 22, 24,
    21, 17, 13, 11, 9, 7
]

OUTPUT_DIR = (
    Path(__file__).resolve().parents[1]
    / "data" / "history" / "gps"
)


# ==========================================
# 2. FONCTIONS UTILITAIRES
# ==========================================

def calculate_distance(lat1, lon1, lat2, lon2):

    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)

    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(dlon / 2) ** 2
    )

    return 6371 * 2 * math.asin(
        min(1, math.sqrt(a))
    )


def money(value):

    return Decimal(str(value)).quantize(
        Decimal("0.01")
    )


# ==========================================
# 3. CHARGEMENT DES REFERENCES
# ==========================================

def load_references(cur):

    cur.execute("""
        SELECT customer_id
        FROM customers
        ORDER BY customer_id
    """)

    customers = [
        row[0] for row in cur.fetchall()
    ]

    cur.execute("""
        SELECT d.driver_id, v.vehicle_id
        FROM drivers d
        JOIN vehicles v
          ON d.driver_id = v.driver_id
        ORDER BY d.driver_id, v.vehicle_id
    """)

    drivers = cur.fetchall()

    cur.execute("""
        SELECT zone_id, latitude, longitude
        FROM zones
        WHERE latitude IS NOT NULL
          AND longitude IS NOT NULL
        ORDER BY zone_id
    """)

    zones = cur.fetchall()

    return customers, drivers, zones


# ==========================================
# 4. INSERTION PAR LOTS
# ==========================================

def insert_batch(cur, rides, payments):

    cur.executemany("""
        INSERT INTO rides (
            ride_id, customer_id,
            driver_id, vehicle_id,
            pickup_zone_id, dropoff_zone_id,
            status, requested_at,
            accepted_at, started_at,
            completed_at, cancelled_at,
            distance_km, fare_amount,
            driver_earnings,
            cancellation_reason
        )
        VALUES (
            %s, %s, %s, %s,
            %s, %s, %s, %s,
            %s, %s, %s, %s,
            %s, %s, %s, %s
        )
    """, rides)

    cur.executemany("""
        INSERT INTO payments (
            payment_id, ride_id,
            amount, payment_method,
            status, created_at, paid_at
        )
        VALUES (
            %s, %s, %s, %s,
            %s, %s, %s
        )
    """, payments)


# ==========================================
# 5. GENERATION DES POSITIONS GPS
# ==========================================

def write_gps(
    file, ride_id, driver_id,
    pickup, dropoff, started_at,
    duration_seconds, interval
):

    count = math.ceil(
        duration_seconds / interval
    ) + 1

    for i in range(count):

        elapsed = min(
            i * interval,
            duration_seconds
        )

        progress = elapsed / duration_seconds

        latitude = (
            pickup[1]
            + (dropoff[1] - pickup[1]) * progress
        )

        longitude = (
            pickup[2]
            + (dropoff[2] - pickup[2]) * progress
        )

        event_time = started_at + timedelta(
            seconds=elapsed
        )

        event_id = uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"{ride_id}:gps:{i}"
        )

        event = {
            "event_id": str(event_id),
            "event_type": "gps.position",
            "schema_version": 1,
            "event_time": event_time.isoformat(),
            "produced_at": event_time.isoformat(),
            "ride_id": ride_id,
            "driver_id": driver_id,
            "latitude": round(latitude, 6),
            "longitude": round(longitude, 6),
            "sequence_number": i + 1
        }

        file.write(
            json.dumps(event) + "\n"
        )

    return count


# ==========================================
# 6. GENERATION D'UNE JOURNEE
# ==========================================

def check_existing_day(conn, day):
    prefix = f"rh_{day:%Y%m%d}_"
    filename = OUTPUT_DIR / f"gps_{day}.jsonl"
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM rides WHERE LEFT(ride_id, %s) = %s", (len(prefix), prefix))
        existing = cur.fetchone()[0]
    if existing or filename.exists() or filename.with_suffix(".tmp").exists():
        raise RuntimeError(f"Journee {day} deja presente ou incomplete : generation bloquee.")


def load_driver_bookings(conn, day, local_tz):
    start = datetime.combine(day, datetime.min.time(), tzinfo=local_tz).astimezone(timezone.utc)
    end = datetime.combine(day + timedelta(days=2), datetime.min.time(), tzinfo=local_tz).astimezone(timezone.utc)
    bookings = {}
    with conn.cursor() as cur:
        cur.execute("""
            SELECT driver_id, COALESCE(accepted_at, started_at), completed_at
            FROM rides
            WHERE status = 'COMPLETED' AND driver_id IS NOT NULL
              AND completed_at > %s
              AND COALESCE(accepted_at, started_at) < %s
        """, (start, end))
        for driver_id, begin, finish in cur.fetchall():
            bookings.setdefault(driver_id, []).append((begin, finish))
    return bookings


def select_available_driver(rng, drivers, bookings, start, end):
    # Try drivers in random order; reserve the first conflict-free interval.
    candidates = list(drivers)
    rng.shuffle(candidates)
    for driver_id, vehicle_id in candidates:
        intervals = bookings.setdefault(driver_id, [])
        if not any(start < finish and end > begin for begin, finish in intervals):
            intervals.append((start, end))
            return driver_id, vehicle_id
    return None


def generate_day(
    conn, day, rides_per_day,
    gps_interval, references, local_tz
):

    customers, drivers, zones = references

    check_existing_day(conn, day)
    bookings = load_driver_bookings(conn, day, local_tz)

    # Seed reproductible pour chaque jour
    rng = random.Random(
        int(day.strftime("%Y%m%d")) + 42
    )

    rides = []
    payments = []

    completed = 0
    cancelled = 0
    failed = 0
    gps_count = 0

    filename = OUTPUT_DIR / f"gps_{day}.jsonl"
    temp_file = filename.with_suffix(".tmp")

    with temp_file.open(
        "w", encoding="utf-8"
    ) as gps_file:

        for i in range(1, rides_per_day + 1):

            date_id = day.strftime("%Y%m%d")

            ride_id = f"rh_{date_id}_{i:06d}"
            payment_id = f"ph_{date_id}_{i:06d}"

            customer_id = rng.choice(customers)

            pickup, dropoff = rng.sample(zones, 2)

            hour = rng.choices(
                range(24),
                weights=HOUR_WEIGHTS,
                k=1
            )[0]

            requested = datetime.combine(
                day,
                datetime.min.time(),
                tzinfo=local_tz
            ) + timedelta(
                hours=hour,
                minutes=rng.randint(0, 59),
                seconds=rng.randint(0, 59)
            )

            requested = requested.astimezone(
                timezone.utc
            )

            # ------------------------------
            # Course annulee
            # ------------------------------

            if rng.random() < 0.15:

                cancelled += 1

                reason = rng.choice([
                    "CUSTOMER_CANCELLED",
                    "NO_DRIVER_AVAILABLE",
                    "WAIT_TOO_LONG"
                ])

                cancelled_at = (
                    requested + timedelta(
                        minutes=rng.randint(1, 8)
                    )
                )

                rides.append((
                    ride_id, customer_id,
                    None, None,
                    pickup[0], dropoff[0],
                    "CANCELLED", requested,
                    None, None, None,
                    cancelled_at,
                    None, None, None,
                    reason
                ))

                continue

            # ------------------------------
            # Course terminee
            # ------------------------------



            accepted = requested + timedelta(
                seconds=rng.randint(15, 90)
            )

            started = accepted + timedelta(
                minutes=rng.randint(2, 12)
            )

            distance = round(
                calculate_distance(
                    pickup[1], pickup[2],
                    dropoff[1], dropoff[2]
                ) * 1.25,
                2
            )

            speed = rng.uniform(18, 40)

            duration = max(
                300,
                int(distance / speed * 3600)
            )

            finished = started + timedelta(
                seconds=duration
            )

            selected_driver = select_available_driver(
                rng, drivers, bookings, accepted, finished
            )

            if selected_driver is None:
                cancelled += 1
                rides.append((
                    ride_id, customer_id, None, None,
                    pickup[0], dropoff[0],
                    "CANCELLED", requested,
                    None, None, None,
                    requested + timedelta(minutes=5),
                    None, None, None, "NO_DRIVER_AVAILABLE"
                ))
                continue

            driver_id, vehicle_id = selected_driver
            completed += 1


            fare = money(
                4.50 + distance * 1.75
            )

            earnings = money(
                fare * Decimal("0.75")
            )

            rides.append((
                ride_id, customer_id,
                driver_id, vehicle_id,
                pickup[0], dropoff[0],
                "COMPLETED", requested,
                accepted, started, finished,
                None,
                distance, fare, earnings,
                None
            ))

            # ------------------------------
            # Paiement
            # ------------------------------

            payment_time = finished + timedelta(
                seconds=rng.randint(5, 60)
            )

            status = rng.choices(
                ["CAPTURED", "FAILED"],
                weights=[95, 5],
                k=1
            )[0]

            if status == "FAILED":
                failed += 1

            payments.append((
                payment_id,
                ride_id,
                fare,
                rng.choice([
                    "CARD", "CASH", "WALLET"
                ]),
                status,
                payment_time,
                payment_time
                if status == "CAPTURED"
                else None
            ))

            # ------------------------------
            # Positions GPS
            # ------------------------------

            gps_count += write_gps(
                gps_file,
                ride_id,
                driver_id,
                pickup,
                dropoff,
                started,
                duration,
                gps_interval
            )

        # Inserer les donnees de la journee
        with conn.cursor() as cur:
            insert_batch(cur, rides, payments)

        conn.commit()

    # Publier le fichier apres validation SQL
    temp_file.replace(filename)

    print(
        f"[OK] {day} | "
        f"Courses: {rides_per_day} | "
        f"Terminees: {completed} | "
        f"Annulees: {cancelled} | "
        f"Paiements echoues: {failed} | "
        f"GPS: {gps_count}"
    )

    return completed, cancelled, failed, gps_count


# ==========================================
# 7. PROGRAMME PRINCIPAL
# ==========================================

def main():

    from zoneinfo import ZoneInfo

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--days", type=int, default=1
    )

    parser.add_argument(
        "--rides-per-day",
        type=int, default=500
    )

    parser.add_argument(
        "--gps-interval",
        type=int, default=60
    )

    parser.add_argument(
        "--end-date",
        type=str,
        default="2026-12-03"
    )

    args = parser.parse_args()

    if min(
        args.days,
        args.rides_per_day,
        args.gps_interval
    ) <= 0:
        parser.error(
            "Les parametres doivent etre positifs"
        )

    local_tz = ZoneInfo("America/Toronto")

    end_date = datetime.strptime(
        args.end_date, "%Y-%m-%d"
    ).date()

    start_date = end_date - timedelta(
        days=args.days - 1
    )

    OUTPUT_DIR.mkdir(
        parents=True, exist_ok=True
    )

    totals = [0, 0, 0, 0]

    print("=== GENERATION HISTORIQUE ===")
    print(f"Debut : {start_date}")
    print(f"Fin : {end_date}")
    print(f"Courses par jour : {args.rides_per_day}")
    print()

    with get_connection() as conn:

        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(74201931)")
            references = load_references(cur)

        for offset in range(args.days):

            day = start_date + timedelta(
                days=offset
            )

            result = generate_day(
                conn,
                day,
                args.rides_per_day,
                args.gps_interval,
                references,
                local_tz
            )

            for i, value in enumerate(result):
                totals[i] += value

    print("\n=== BILAN ===")
    print(
        f"Courses : "
        f"{args.days * args.rides_per_day}"
    )
    print(f"Terminees : {totals[0]}")
    print(f"Annulees : {totals[1]}")
    print(f"Paiements echoues : {totals[2]}")
    print(f"Positions GPS : {totals[3]}")
    print(f"Fichiers GPS : {OUTPUT_DIR}")


if __name__ == "__main__":
    main()
