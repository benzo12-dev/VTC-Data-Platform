"""Reparation ciblee du 3 decembre 2026. Par defaut: simulation sans ecriture."""
import argparse
import hashlib
import io
import json
import os
import random
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo
from generate_history import (get_connection, load_references, insert_batch,
    select_available_driver, calculate_distance, money, write_gps, HOUR_WEIGHTS, OUTPUT_DIR)

DAY = date(2026, 12, 3)
PREFIX = "rh_20261203_"
TZ = ZoneInfo("America/Toronto")
ROOT = Path(__file__).resolve().parents[1]
ORIGINAL = OUTPUT_DIR / "gps_2026-12-03.jsonl"
PATCH = OUTPUT_DIR / "gps_2026-12-03_repair_v1.jsonl"
TEMP = PATCH.with_suffix(".pending")

def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def generate_extra(references, bookings, gps_file):
    customers, drivers, zones = references
    day, local_tz, gps_interval = DAY, TZ, 60
    rng = random.Random(20261203 + 42 + 1000000)
    rides, payments = [], []
    completed = cancelled = failed = gps_count = 0
    for i in range(501, 5001):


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


    return rides, payments, completed, cancelled, failed, gps_count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="Appliquer la correction")
    args = parser.parse_args()
    if PATCH.exists() or TEMP.exists():
        raise RuntimeError("Correction deja presente ou interrompue. Ne pas relancer automatiquement.")
    backup = ROOT / "backups"
    for name in (ORIGINAL.name, "gps_ingestion_state.json", "vtc_before_repair.dump"):
        if not (backup / name).is_file() or not (backup / name).stat().st_size:
            raise RuntimeError(f"Sauvegarde manquante: {name}")
    if digest(ORIGINAL) != digest(backup / ORIGINAL.name):
        raise RuntimeError("Original different de la sauvegarde")
    state = json.loads((OUTPUT_DIR.parent / "gps_ingestion_state.json").read_text(encoding="utf-8"))
    if state["files"][ORIGINAL.name]["sha256"] != digest(ORIGINAL):
        raise RuntimeError("Original different du registre d'ingestion")
    print("=== REPARATION 2026-12-03 | " + ("APPLY" if args.apply else "DRY RUN") + " ===")
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(74201931)")
            # Empêche les modifications concurrentes pendant la planification et l'application.
            cur.execute("LOCK TABLE rides, payments IN SHARE ROW EXCLUSIVE MODE")
            references = load_references(cur)
            cur.execute("SELECT ride_id, driver_id, vehicle_id, status, accepted_at, completed_at FROM rides WHERE LEFT(ride_id, %s) = %s ORDER BY accepted_at, ride_id", (len(PREFIX), PREFIX))
            old = cur.fetchall()
            if {r[0] for r in old} != {f"{PREFIX}{i:06d}" for i in range(1,501)}:
                raise RuntimeError("Les 500 identifiants attendus ne correspondent pas a PostgreSQL")
            start = datetime.combine(DAY, datetime.min.time(), tzinfo=TZ).astimezone(timezone.utc)
            end = datetime.combine(DAY + timedelta(days=2), datetime.min.time(), tzinfo=TZ).astimezone(timezone.utc)
            cur.execute("""SELECT driver_id, COALESCE(accepted_at, started_at), completed_at
                FROM rides WHERE status='COMPLETED' AND driver_id IS NOT NULL
                AND completed_at > %s AND COALESCE(accepted_at, started_at) < %s
                AND LEFT(ride_id, %s) <> %s""", (start,end,len(PREFIX),PREFIX))
            bookings = {}
            for driver, begin, finish in cur.fetchall():
                bookings.setdefault(driver, []).append((begin,finish))
            changes = {}
            rng = random.Random(20261203)
            completed_old = {r[0]:r[1] for r in old if r[3]=='COMPLETED'}
            if len(completed_old) != 415:
                raise RuntimeError("Nombre de courses terminees initiales inattendu")
            for ride, driver, vehicle, status, begin, finish in old:
                if status != 'COMPLETED':
                    continue
                if not driver or not vehicle or not begin or not finish or begin >= finish:
                    raise RuntimeError(f"Course initiale invalide: {ride}")
                intervals = bookings.setdefault(driver, [])
                if any(begin < b and finish > a for a,b in intervals):
                    selected = select_available_driver(rng, references[1], bookings, begin, finish)
                    if selected is None:
                        raise RuntimeError(f"Aucun chauffeur disponible pour {ride}")
                    changes[ride] = selected
                else:
                    intervals.append((begin,finish))
            gps_file = io.StringIO()
            seen, seen_rides = set(), set()
            corrected_gps = 0
            with ORIGINAL.open(encoding='utf-8') as original:
                for line in original:
                    event = json.loads(line)
                    ride, event_id = event['ride_id'], event['event_id']
                    if event_id in seen or ride not in completed_old or event['driver_id'] != completed_old[ride]:
                        raise RuntimeError("Incoherence du GPS original")
                    seen.add(event_id)
                    seen_rides.add(ride)
                    if ride in changes:
                        event['driver_id'] = changes[ride][0]
                        gps_file.write(json.dumps(event) + '\n')
                        corrected_gps += 1
            if len(seen) != 10017 or seen_rides != set(completed_old):
                raise RuntimeError("Couverture GPS originale inattendue")
            rides, payments, completed, cancelled, failed, gps_count = generate_extra(references, bookings, gps_file)
            print(f"Courses reattribuees : {len(changes)}")
            for ride, (driver, vehicle) in changes.items():
                print(f"  {ride}: {completed_old[ride]} -> {driver} ({vehicle})")
            print(f"GPS corriges (memes event_id) : {corrected_gps}")
            print(f"Nouvelles courses : {len(rides)} | Terminees : {completed} | Annulees : {cancelled} | Paiements echoues : {failed}")
            print(f"Nouveaux GPS : {gps_count} | Lignes du fichier complementaire : {gps_count+corrected_gps}")
            if not args.apply:
                conn.rollback()
                print("[OK] Simulation terminee. Aucune donnee modifiee.")
                return
            for ride,(driver,vehicle) in changes.items():
                cur.execute("UPDATE rides SET driver_id=%s, vehicle_id=%s, updated_at=clock_timestamp() WHERE ride_id=%s", (driver,vehicle,ride))
                if cur.rowcount != 1:
                    raise RuntimeError("Mise a jour inattendue")
            insert_batch(cur, rides, payments)
            cur.execute("""WITH intervals AS (SELECT ride_id, accepted_at,
                MAX(completed_at) OVER (PARTITION BY driver_id ORDER BY accepted_at, ride_id
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS previous_end
                FROM rides WHERE status='COMPLETED' AND accepted_at IS NOT NULL AND completed_at IS NOT NULL)
                SELECT COUNT(*) FROM intervals WHERE accepted_at < previous_end""")
            if cur.fetchone()[0] != 0:
                raise RuntimeError("Chevauchements persistants: transaction annulee")
            with TEMP.open('x',encoding='utf-8') as out:
                out.write(gps_file.getvalue())
                out.flush()
                os.fsync(out.fileno())
            # Si commit ou renommage echoue, garder .pending pour reconciliation manuelle.
            conn.commit()
            TEMP.replace(PATCH)
            print(f"[OK] Correction locale terminee: {PATCH}")
            print("Synchronisation BigQuery encore necessaire.")

if __name__ == '__main__':
    main()
