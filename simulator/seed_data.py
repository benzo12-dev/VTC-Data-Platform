
import os
import random
import psycopg

from datetime import datetime, timedelta, timezone
from faker import Faker
from dotenv import load_dotenv

# Charger les variables d'environnement
load_dotenv()

# Configuration
NB_CUSTOMERS = 20000
NB_DRIVERS = 500
SEED = int(os.getenv("SIMULATION_SEED", 42))

fake = Faker("fr_CA")
Faker.seed(SEED)
random.seed(SEED)

# Date de reference pour l'historique
NOW = datetime.now(timezone.utc)


# ==========================================
# 1. CONNEXION A POSTGRESQL
# ==========================================

def get_connection():
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST"),
        port=os.getenv("POSTGRES_PORT"),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD")
    )


# ==========================================
# 2. GENERATION DES CLIENTS
# ==========================================

def seed_customers(cur):

    customers = []

    for i in range(1, NB_CUSTOMERS + 1):

        customer_id = f"c_{i:05d}"
        first_name = fake.first_name()
        last_name = fake.last_name()

        email = f"{customer_id}@example.com"

        created_at = NOW - timedelta(
            days=random.randint(181, 730)
        )

        customers.append((
            customer_id,
            first_name,
            last_name,
            email,
            created_at
        ))

    cur.executemany("""
        INSERT INTO customers (
            customer_id,
            first_name,
            last_name,
            email,
            created_at
        )
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (customer_id) DO NOTHING
    """, customers)

    print(f"[OK] {cur.rowcount} clients inseres")


# ==========================================
# 3. GENERATION DES CHAUFFEURS
# ==========================================

def seed_drivers(cur):

    drivers = []

    for i in range(1, NB_DRIVERS + 1):

        driver_id = f"d_{i:04d}"

        first_name = fake.first_name()
        last_name = fake.last_name()

        rating = round(
            random.uniform(3.5, 5.0), 2
        )

        status = random.choices(
            ["AVAILABLE", "OFFLINE"],
            weights=[70, 30],
            k=1
        )[0]

        created_at = NOW - timedelta(
            days=random.randint(181, 1000)
        )

        drivers.append((
            driver_id,
            first_name,
            last_name,
            rating,
            status,
            created_at
        ))

    cur.executemany("""
        INSERT INTO drivers (
            driver_id,
            first_name,
            last_name,
            rating,
            status,
            created_at
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (driver_id) DO NOTHING
    """, drivers)

    print(f"[OK] {cur.rowcount} chauffeurs inseres")


# ==========================================
# 4. GENERATION DES VEHICULES
# ==========================================

def seed_vehicles(cur):

    vehicles = []

    car_models = [
        ("Toyota", "Corolla", "STANDARD"),
        ("Honda", "Civic", "STANDARD"),
        ("Hyundai", "Elantra", "STANDARD"),
        ("Toyota", "Camry", "COMFORT"),
        ("Honda", "Accord", "COMFORT"),
        ("Tesla", "Model 3", "PREMIUM"),
        ("BMW", "Serie 3", "PREMIUM")
    ]

    for i in range(1, NB_DRIVERS + 1):

        vehicle_id = f"v_{i:04d}"
        driver_id = f"d_{i:04d}"

        brand, model, category = random.choice(
            car_models
        )

        production_year = random.randint(
            2018, NOW.year
        )

        license_plate = f"SIM-{i:04d}"

        vehicles.append((
            vehicle_id,
            driver_id,
            brand,
            model,
            production_year,
            license_plate,
            category
        ))

    cur.executemany("""
        INSERT INTO vehicles (
            vehicle_id,
            driver_id,
            brand,
            model,
            production_year,
            license_plate,
            category
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (vehicle_id) DO NOTHING
    """, vehicles)

    print(f"[OK] {cur.rowcount} vehicules inseres")


# ==========================================
# 5. GENERATION DES ZONES
# ==========================================

def seed_zones(cur):

    zones = [
        ("z_01", "Centre-ville", "Montreal",
         45.5017, -73.5673, 1500),

        ("z_02", "Plateau Mont-Royal", "Montreal",
         45.5270, -73.5740, 1500),

        ("z_03", "Vieux-Montreal", "Montreal",
         45.5075, -73.5540, 1000),

        ("z_04", "Rosemont", "Montreal",
         45.5500, -73.5800, 2000),

        ("z_05", "Hochelaga", "Montreal",
         45.5550, -73.5390, 2000),

        ("z_06", "Verdun", "Montreal",
         45.4600, -73.5700, 2000),

        ("z_07", "Saint-Laurent", "Montreal",
         45.5080, -73.7000, 2500),

        ("z_08", "Ahuntsic", "Montreal",
         45.5500, -73.6600, 2000),

        ("z_09", "Cote-des-Neiges", "Montreal",
         45.4950, -73.6250, 2000),

        ("z_10", "Aeroport YUL", "Dorval",
         45.4706, -73.7408, 2500)
    ]

    cur.executemany("""
        INSERT INTO zones (
            zone_id,
            zone_name,
            city,
            latitude,
            longitude,
            radius_m
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (zone_id) DO NOTHING
    """, zones)

    print(f"[OK] {cur.rowcount} zones inserees")


# ==========================================
# 6. VERIFICATION DES DONNEES
# ==========================================

def verify_data(cur):

    cur.execute("""
        SELECT 'customers', COUNT(*) FROM customers
        UNION ALL
        SELECT 'drivers', COUNT(*) FROM drivers
        UNION ALL
        SELECT 'vehicles', COUNT(*) FROM vehicles
        UNION ALL
        SELECT 'zones', COUNT(*) FROM zones
    """)

    print("\n=== CONTENU DE LA BASE ===")

    for table, count in cur.fetchall():
        print(f"{table}: {count}")


# ==========================================
# 7. PROGRAMME PRINCIPAL
# ==========================================

def main():

    print("=== VTC DATA PLATFORM ===")
    print("Generation des donnees de reference\n")

    with get_connection() as conn:

        with conn.cursor() as cur:

            seed_customers(cur)
            seed_drivers(cur)
            seed_vehicles(cur)
            seed_zones(cur)

            verify_data(cur)

        conn.commit()

    print("\nGeneration terminee avec succes !")


if __name__ == "__main__":
    main()
