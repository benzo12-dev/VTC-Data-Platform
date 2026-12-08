"""VTC continuous simulator. Accelerated test arrivals, real-time GPS movement."""
import argparse
import json
import math
import os
import random
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from confluent_kafka import Producer
from seed_data import get_connection

load_dotenv(Path(__file__).resolve().parents[1] / '.env')
HOUR_WEIGHTS = [6,4,3,2,2,4,10,18,21,16,12,12,14,14,13,16,22,24,21,17,13,11,9,7]
STOP = threading.Event()
LOCK = threading.Lock()
PRODUCER = None


def now():
    return datetime.now(timezone.utc)


def ident(prefix):
    return f'{prefix}_{uuid.uuid4().hex[:24]}'


def log(message):
    with LOCK:
        print(message, flush=True)


def publish(topic, kind, key, **data):
    # Serialize delivery confirmation so callbacks cannot be confused across workers.
    with LOCK:
        stamp = now().isoformat()
        event = dict(event_id=str(uuid.uuid4()), event_type=kind, schema_version=1,
                     event_time=stamp, produced_at=stamp, **data)
        errors = []
        def callback(err, msg):
            if err is not None:
                errors.append(str(err))
        PRODUCER.produce(topic, key=key, value=json.dumps(event), callback=callback)
        remaining = PRODUCER.flush(10)
        if remaining or errors:
            raise RuntimeError(f'Kafka delivery uncertain: {errors}, pending={remaining}')


def distance(a, b):
    lat1, lon1, lat2, lon2 = map(math.radians, (a[1], a[2], b[1], b[2]))
    h = math.sin((lat2-lat1)/2)**2 + math.cos(lat1)*math.cos(lat2)*math.sin((lon2-lon1)/2)**2
    return 6371 * 2 * math.asin(math.sqrt(min(1, max(0, h))))


def pause(seconds):
    if STOP.wait(seconds):
        raise InterruptedError('SIMULATOR_STOPPED')


def cancel(ride, reason):
    # Release only the driver belonging to a ride that is still active.
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute('''UPDATE rides SET status='CANCELLED', cancelled_at=NOW(),
            cancellation_reason=%s, updated_at=NOW() WHERE ride_id=%s
            AND status IN ('REQUESTED','ACCEPTED','IN_PROGRESS') RETURNING driver_id''', (reason, ride))
        row = cur.fetchone()
        if row and row[0]:
            cur.execute("UPDATE drivers SET status='AVAILABLE', updated_at=NOW() WHERE driver_id=%s AND status='BUSY'", (row[0],))
        conn.commit()
    if row:
        publish('vtc.rides','ride.cancelled',ride,ride_id=ride,reason=reason)
        if row[0]:
            publish('vtc.drivers','driver.status_changed',row[0],driver_id=row[0],status='AVAILABLE',ride_id=ride)
        log(f'[CANCELLED] {ride} {reason}')


def ride_task(customers, zones, interval):
    if STOP.is_set():
        return
    ride = ident('r')
    customer = random.choice(customers)
    pickup, dropoff = random.sample(zones, 2)
    created = False
    try:
        with get_connection() as conn, conn.cursor() as cur:
            cur.execute('''INSERT INTO rides (ride_id,customer_id,pickup_zone_id,dropoff_zone_id,status,requested_at)
                VALUES (%s,%s,%s,%s,'REQUESTED',NOW())''', (ride,customer,pickup[0],dropoff[0]))
            conn.commit()
        created = True
        publish('vtc.rides','ride.requested',ride,ride_id=ride,customer_id=customer,pickup_zone_id=pickup[0],dropoff_zone_id=dropoff[0])
        pause(random.uniform(1,3))
        if random.random() < .15:
            cancel(ride, random.choice(['CUSTOMER_CANCELLED','WAIT_TOO_LONG']))
            return
        with get_connection() as conn, conn.cursor() as cur:
            cur.execute('''SELECT d.driver_id,v.vehicle_id FROM drivers d JOIN vehicles v ON d.driver_id=v.driver_id
                WHERE d.status='AVAILABLE' ORDER BY RANDOM() LIMIT 1 FOR UPDATE OF d SKIP LOCKED''')
            row = cur.fetchone()
            if row:
                driver, vehicle = row
                cur.execute("UPDATE drivers SET status='BUSY',updated_at=NOW() WHERE driver_id=%s", (driver,))
                cur.execute('''UPDATE rides SET driver_id=%s,vehicle_id=%s,status='ACCEPTED',accepted_at=NOW(),updated_at=NOW()
                    WHERE ride_id=%s''', (driver,vehicle,ride))
            conn.commit()
        if not row:
            cancel(ride,'NO_DRIVER_AVAILABLE')
            return
        publish('vtc.rides','ride.accepted',ride,ride_id=ride,driver_id=driver,vehicle_id=vehicle)
        publish('vtc.drivers','driver.status_changed',driver,driver_id=driver,status='BUSY',ride_id=ride)
        pause(random.uniform(2,5))
        with get_connection() as conn, conn.cursor() as cur:
            cur.execute("UPDATE rides SET status='IN_PROGRESS',started_at=NOW(),updated_at=NOW() WHERE ride_id=%s",(ride,))
            conn.commit()
        publish('vtc.rides','ride.started',ride,ride_id=ride,driver_id=driver)
        log(f'[IN_PROGRESS] {ride} {driver}')
        km = round(distance(pickup,dropoff)*1.25,2)
        duration = max(300, math.ceil(km / random.uniform(18,40)*3600))
        start = time.monotonic()
        seq = 0
        while True:
            elapsed = min(duration,time.monotonic()-start)
            fraction = elapsed/duration
            seq += 1
            publish('vtc.gps','gps.position',ride,ride_id=ride,driver_id=driver,
                    latitude=round(pickup[1]+(dropoff[1]-pickup[1])*fraction,6),
                    longitude=round(pickup[2]+(dropoff[2]-pickup[2])*fraction,6),sequence_number=seq)
            if elapsed >= duration:
                break
            pause(min(interval,duration-elapsed))
        fare = (Decimal('4.50')+Decimal(str(km))*Decimal('1.75')).quantize(Decimal('.01'))
        earnings = (fare*Decimal('.75')).quantize(Decimal('.01'))
        payment = ident('p')
        method = random.choice(['CARD','CASH','WALLET'])
        status = random.choices(['CAPTURED','FAILED'],weights=[95,5])[0]
        with get_connection() as conn, conn.cursor() as cur:
            cur.execute('''UPDATE rides SET status='COMPLETED',completed_at=NOW(),distance_km=%s,fare_amount=%s,
                driver_earnings=%s,updated_at=NOW() WHERE ride_id=%s''',(km,fare,earnings,ride))
            cur.execute('''INSERT INTO payments (payment_id,ride_id,amount,payment_method,status,paid_at)
                VALUES (%s,%s,%s,%s,%s,%s)''',(payment,ride,fare,method,status,now() if status=='CAPTURED' else None))
            cur.execute("UPDATE drivers SET status='AVAILABLE',updated_at=NOW() WHERE driver_id=%s",(driver,))
            conn.commit()
        publish('vtc.rides','ride.completed',ride,ride_id=ride,driver_id=driver,distance_km=km,fare_amount=float(fare),driver_earnings=float(earnings),currency='CAD')
        publish('vtc.drivers','driver.status_changed',driver,driver_id=driver,status='AVAILABLE',ride_id=ride)
        publish('vtc.payments',f'payment.{status.lower()}',ride,payment_id=payment,ride_id=ride,amount=float(fare),currency='CAD',payment_method=method,status=status)
        log(f'[COMPLETED] {ride} {km} km {fare} CAD {status}')
    except Exception as exc:
        if created:
            try:
                cancel(ride,'SIMULATOR_STOPPED' if isinstance(exc,InterruptedError) else 'SIMULATOR_ERROR')
            except Exception as cleanup_error:
                log(f'[ERROR] cleanup {ride}: {cleanup_error}')
        if not isinstance(exc,InterruptedError):
            raise


def main():
    global PRODUCER
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rides-per-day',type=int,default=5000)
    parser.add_argument('--gps-interval',type=float,default=60)
    parser.add_argument('--max-workers',type=int,default=200)
    parser.add_argument('--max-rides',type=int,default=0,help='0 = unlimited')
    parser.add_argument('--test',action='store_true',help='Requests every 2 seconds; GPS still real time')
    args = parser.parse_args()
    if min(args.rides_per_day,args.gps_interval,args.max_workers)<=0 or args.max_rides<0:
        parser.error('Invalid parameters')
    if args.test and not args.max_rides:
        args.max_rides=3
    PRODUCER=Producer({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP_SERVERS','localhost:9092'),'enable.idempotence':True,'acks':'all'})
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute('SELECT customer_id FROM customers ORDER BY customer_id')
        customers=[r[0] for r in cur.fetchall()]
        cur.execute('SELECT zone_id,latitude,longitude FROM zones WHERE latitude IS NOT NULL AND longitude IS NOT NULL ORDER BY zone_id')
        zones=cur.fetchall()
    if not customers or len(zones)<2:
        raise RuntimeError('Missing reference data')
    tz=ZoneInfo('America/Toronto')
    pool=ThreadPoolExecutor(max_workers=args.max_workers)
    pending=set()
    submitted=0
    log(f'=== VTC CONTINUOUS | {"TEST" if args.test else "REAL TIME"} ===')
    try:
        while not STOP.is_set() and (not args.max_rides or submitted<args.max_rides):
            for f in list(pending):
                if f.done():
                    pending.remove(f)
                    f.result()
            if len(pending)>=args.max_workers:
                wait(pending,timeout=1,return_when=FIRST_COMPLETED)
                continue
            pending.add(pool.submit(ride_task,customers,zones,args.gps_interval))
            submitted+=1
            if args.max_rides and submitted>=args.max_rides:
                break
            rate=args.rides_per_day*HOUR_WEIGHTS[datetime.now(tz).hour]/sum(HOUR_WEIGHTS)/3600
            STOP.wait(2 if args.test else min(random.expovariate(rate),3600))
        while pending:
            done,pending=wait(pending,timeout=1,return_when=FIRST_COMPLETED)
            for f in done:
                f.result()
    except KeyboardInterrupt:
        log('[STOP] Cancelling active rides and releasing drivers...')
    finally:
        STOP.set()
        pool.shutdown(wait=True,cancel_futures=True)
        PRODUCER.flush(10)
    log(f'[OK] Simulator stopped. Requests submitted: {submitted}')


if __name__=='__main__':
    main()
