"""
Orchestration du simulateur :
 1. insère clients & marchands dans Postgres (bank) -> capturés par Debezium (CDC)
 2. backfill : publie l'historique (BACKFILL_EVENTS sur BACKFILL_DAYS jours) dans Kafka
 3. live : publie LIVE_RATE transactions/s + quelques UPDATE clients (CDC) en continu
"""
import json
import os
import random
import time
from datetime import datetime, timezone

import psycopg2
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from fraudsim import CITIES, TransactionSimulator, gen_customers, gen_merchants, iter_backfill

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = "transactions"
STATE = "/state/backfill.done"
PG = dict(host=os.getenv("PG_HOST", "localhost"), dbname="bank", user="postgres",
          password=os.getenv("POSTGRES_PASSWORD", "postgres"))


def wait_pg():
    for _ in range(60):
        try:
            return psycopg2.connect(**PG)
        except psycopg2.OperationalError:
            print("attente Postgres..."); time.sleep(3)
    raise SystemExit("Postgres indisponible")


def seed(conn, customers, merchants):
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM customers")
    if cur.fetchone()[0] > 0:
        print("source déjà alimentée"); return
    cur.executemany("""INSERT INTO customers(customer_id,first_name,last_name,email,phone,iban,birth_date,
                       city,home_lat,home_lon,segment,consent_marketing)
                       VALUES (%(customer_id)s,%(first_name)s,%(last_name)s,%(email)s,%(phone)s,%(iban)s,
                       %(birth_date)s,%(city)s,%(home_lat)s,%(home_lon)s,%(segment)s,%(consent_marketing)s)""",
                    customers)
    cur.executemany("""INSERT INTO merchants(merchant_id,name,mcc_category,city,country,risk_level)
                       VALUES (%(merchant_id)s,%(name)s,%(mcc_category)s,%(city)s,%(country)s,%(risk_level)s)""",
                    merchants)
    conn.commit()
    print(f"{len(customers)} clients et {len(merchants)} marchands insérés (CDC)")


def ensure_topic():
    admin = AdminClient({"bootstrap.servers": KAFKA})
    if TOPIC not in admin.list_topics(timeout=10).topics:
        admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1,
                                      config={"retention.ms": str(30 * 24 * 3600 * 1000)})])
        time.sleep(3)


def send(producer, e):
    key = str(e.get("card_id", "")).encode()
    producer.produce(TOPIC, key=key, value=json.dumps(e).encode())


def cdc_update(conn, n_customers):
    """Simule un changement de référentiel (déménagement / changement de segment)."""
    cid = random.randint(1, n_customers)
    city = random.choice(list(CITIES))
    lat, lon = CITIES[city]
    cur = conn.cursor()
    cur.execute("UPDATE customers SET city=%s, home_lat=%s, home_lon=%s, updated_at=now() WHERE customer_id=%s",
                (city, lat, lon, cid))
    conn.commit()


def main():
    n_c, n_m = int(os.getenv("N_CUSTOMERS", 5000)), int(os.getenv("N_MERCHANTS", 800))
    customers, merchants = gen_customers(n_c), gen_merchants(n_m)
    conn = wait_pg()
    seed(conn, customers, merchants)
    ensure_topic()
    sim = TransactionSimulator(customers, merchants, float(os.getenv("FRAUD_RATE", 0.015)))
    producer = Producer({"bootstrap.servers": KAFKA, "linger.ms": 50, "batch.num.messages": 10000,
                         "compression.type": "lz4"})

    if not os.path.exists(STATE):
        n = int(os.getenv("BACKFILL_EVENTS", 500000))
        print(f"Backfill de {n} transactions historiques...")
        for i, e in enumerate(iter_backfill(sim, n, int(os.getenv("BACKFILL_DAYS", 30)))):
            while True:
                try:
                    send(producer, e); break
                except BufferError:
                    producer.poll(0.5)
            if i % 50000 == 0:
                producer.poll(0); print(f"  {i} envoyés")
        producer.flush()
        open(STATE, "w").write(datetime.now().isoformat())
        print("Backfill terminé")

    rate = float(os.getenv("LIVE_RATE", 20))
    print(f"Mode live : {rate} tx/s")
    tick = 0
    while True:
        now = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
        for _ in range(int(rate)):
            for e in sim.next_events(now):
                e["event_ts"] = now.isoformat()  # temps réel
                send(producer, e)
        producer.poll(0)
        tick += 1
        if tick % 15 == 0:
            cdc_update(conn, n_c)
        time.sleep(1)


if __name__ == "__main__":
    main()
