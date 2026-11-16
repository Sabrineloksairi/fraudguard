"""
Simulateur réaliste de transactions par carte bancaire (Maroc).

Comportement normal : chaque client a une ville, un panier moyen (log-normal),
1-2 appareils habituels et des canaux préférés.
Fraude (~1,5 %) selon 3 scénarios réalistes :
  - card_testing     : rafale de petits paiements e-commerce, nouvel appareil
  - account_takeover : gros montant e-commerce la nuit, nouvel appareil, IP étrangère
  - skimming         : retrait/paiement physique à l'étranger, loin du domicile
Bruit de qualité volontaire : doublons (~0,3 %) et enregistrements invalides (~0,2 %)
pour démontrer la déduplication et Great Expectations.
"""
import json
import math
import random
import uuid
from datetime import datetime, timedelta, timezone

from faker import Faker

CITIES = {
    "Casablanca": (33.5731, -7.5898), "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811), "Fès": (34.0181, -5.0078),
    "Tanger": (35.7595, -5.8340), "Agadir": (30.4278, -9.5981),
    "Meknès": (33.8935, -5.5473), "Oujda": (34.6814, -1.9086),
    "Kénitra": (34.2610, -6.5802), "Tétouan": (35.5889, -5.3626),
}
FOREIGN = {"FR": (48.8566, 2.3522), "ES": (40.4168, -3.7038), "AE": (25.2048, 55.2708),
           "US": (40.7128, -74.0060), "NG": (6.5244, 3.3792), "RU": (55.7558, 37.6173)}
MCC = {  # catégorie : (montant moyen MAD, risque)
    "grocery": (250, "low"), "restaurant": (180, "low"), "fuel": (400, "low"),
    "pharmacy": (150, "low"), "clothing": (600, "medium"), "electronics": (3500, "high"),
    "travel": (4000, "medium"), "online_gaming": (300, "high"), "jewelry": (5000, "high"),
    "telecom": (200, "medium"),
}
SEGMENTS = ["standard", "standard", "standard", "premium", "business", "student"]
CHANNELS = ["POS", "ECOM", "ATM"]

fake = Faker("fr_FR")


def gen_customers(n, seed=42):
    rnd = random.Random(seed)
    Faker.seed(seed)
    rows = []
    for cid in range(1, n + 1):
        city = rnd.choice(list(CITIES))
        lat, lon = CITIES[city]
        seg = rnd.choice(SEGMENTS)
        rows.append({
            "customer_id": cid, "first_name": fake.first_name(), "last_name": fake.last_name(),
            "email": fake.email(), "phone": fake.phone_number(), "iban": fake.iban(),
            "birth_date": fake.date_of_birth(minimum_age=18, maximum_age=80).isoformat(),
            "city": city, "home_lat": lat + rnd.uniform(-0.05, 0.05),
            "home_lon": lon + rnd.uniform(-0.05, 0.05), "segment": seg,
            "consent_marketing": rnd.random() < 0.4,
        })
    return rows


def gen_merchants(n, seed=7):
    rnd = random.Random(seed)
    rows = []
    for mid in range(1, n + 1):
        cat = rnd.choice(list(MCC))
        foreign = rnd.random() < 0.08
        if foreign:
            country = rnd.choice(list(FOREIGN)); city = country
        else:
            country = "MA"; city = rnd.choice(list(CITIES))
        rows.append({"merchant_id": mid, "name": fake.company()[:120], "mcc_category": cat,
                     "city": city, "country": country, "risk_level": MCC[cat][1]})
    return rows


class TransactionSimulator:
    def __init__(self, customers, merchants, fraud_rate=0.015, seed=123):
        self.rnd = random.Random(seed)
        self.fraud_rate = fraud_rate
        self.customers = customers
        self.merchants = merchants
        self.local_merchants = {}
        for m in merchants:
            if m["country"] == "MA":
                self.local_merchants.setdefault(m["city"], []).append(m)
        self.foreign_merchants = [m for m in merchants if m["country"] != "MA"] or merchants
        self.profiles = {}
        for c in customers:
            mult = {"premium": 2.5, "business": 3.0, "student": 0.5}.get(c["segment"], 1.0)
            self.profiles[c["customer_id"]] = {
                "card_id": f"CARD-{c['customer_id']:06d}",
                "spend_mult": mult * self.rnd.lognormvariate(0, 0.4),
                "devices": [uuid.uuid4().hex[:12] for _ in range(self.rnd.randint(1, 2))],
                "channels": self.rnd.choices(CHANNELS, weights=[6, 3, 1], k=3),
            }

    # ------------------------------------------------------------------
    def _event(self, c, m, ts, amount, channel, country, lat, lon, device, fraud, scenario):
        return {
            "transaction_id": uuid.uuid4().hex, "card_id": self.profiles[c["customer_id"]]["card_id"],
            "customer_id": c["customer_id"], "merchant_id": m["merchant_id"],
            "amount": round(amount, 2), "currency": "MAD", "event_ts": ts.isoformat(),
            "channel": channel, "country": country, "lat": round(lat, 5), "lon": round(lon, 5),
            "device_id": device, "ip_country": country if channel == "ECOM" else None,
            "is_fraud": int(fraud), "fraud_scenario": scenario,
        }

    def _normal(self, ts):
        r = self.rnd
        c = r.choice(self.customers); p = self.profiles[c["customer_id"]]
        channel = r.choice(p["channels"])
        travelling = r.random() < 0.02             # vrai voyage légitime -> rend le problème non trivial
        if travelling:
            m = r.choice(self.foreign_merchants); country = m["country"]; lat, lon = FOREIGN[country]
        else:
            city = c["city"] if r.random() < 0.85 else r.choice(list(CITIES))
            m = r.choice(self.local_merchants.get(city) or self.merchants)
            country = "MA"; lat, lon = CITIES.get(m["city"], (c["home_lat"], c["home_lon"]))
        base = MCC[m["mcc_category"]][0] * p["spend_mult"]
        amount = max(5, r.lognormvariate(math.log(base), 0.6))
        if channel == "ATM":
            amount = r.choice([200, 300, 500, 1000, 2000])
        # heure réaliste : surtout 8h-22h
        ts = ts.replace(hour=r.choices(range(24), weights=[1,1,1,1,1,2,3,5,7,8,8,9,10,9,8,8,8,9,10,10,9,7,4,2])[0])
        device = r.choice(p["devices"]) if r.random() < 0.97 else uuid.uuid4().hex[:12]
        return [self._event(c, m, ts, amount, channel, country, lat + r.uniform(-.02, .02),
                            lon + r.uniform(-.02, .02), device, False, None)]

    def _fraud(self, ts):
        r = self.rnd
        c = r.choice(self.customers)
        scenario = r.choices(["card_testing", "account_takeover", "skimming"], weights=[4, 3, 3])[0]
        new_device = uuid.uuid4().hex[:12]
        events = []
        if scenario == "card_testing":
            m = r.choice([x for x in self.merchants if x["mcc_category"] in ("online_gaming", "telecom")] or self.merchants)
            t = ts
            for _ in range(r.randint(4, 9)):
                t += timedelta(seconds=r.randint(10, 120))
                events.append(self._event(c, m, t, r.uniform(1, 30), "ECOM", m["country"],
                                          c["home_lat"], c["home_lon"], new_device, True, scenario))
        elif scenario == "account_takeover":
            m = r.choice([x for x in self.merchants if x["mcc_category"] in ("electronics", "jewelry", "travel")])
            country = r.choice(list(FOREIGN)); lat, lon = FOREIGN[country]
            t = ts.replace(hour=r.choice([0, 1, 2, 3, 4, 23]))
            events.append(self._event(c, m, t, r.uniform(4000, 25000), "ECOM", country, lat, lon,
                                      new_device, True, scenario))
        else:
            m = r.choice(self.foreign_merchants); country = m["country"]; lat, lon = FOREIGN[country]
            ch = r.choice(["ATM", "POS"])
            amt = r.choice([2000, 3000, 5000]) if ch == "ATM" else r.uniform(2000, 12000)
            events.append(self._event(c, m, ts, amt, ch, country, lat, lon,
                                      self.profiles[c["customer_id"]]["devices"][0], True, scenario))
        return events

    def next_events(self, ts):
        evts = self._fraud(ts) if self.rnd.random() < self.fraud_rate / 3 else self._normal(ts)
        out = []
        for e in evts:
            x = self.rnd.random()
            if x < 0.002:          # enregistrement invalide (qualité)
                bad = dict(e)
                k = self.rnd.choice(["amount", "customer_id", "currency"])
                bad[k] = {"amount": -abs(bad["amount"]), "customer_id": None, "currency": "XXX"}[k]
                out.append(bad)
            else:
                out.append(e)
                if x < 0.005:      # doublon (ré-émission)
                    out.append(dict(e))
        return out


def iter_backfill(sim, n_events, days, now=None):
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    start = now - timedelta(days=days)
    span = days * 86400
    produced = 0
    while produced < n_events:
        ts = start + timedelta(seconds=sim.rnd.uniform(0, span))
        ts = ts.replace(microsecond=0)
        for e in sim.next_events(ts):
            produced += 1
            yield e


if __name__ == "__main__":   # test : export JSONL
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="transactions.jsonl")
    ap.add_argument("--n", type=int, default=50000)
    ap.add_argument("--customers", type=int, default=2000)
    a = ap.parse_args()
    cs, ms = gen_customers(a.customers), gen_merchants(400)
    sim = TransactionSimulator(cs, ms)
    with open(a.out, "w") as f:
        for e in iter_backfill(sim, a.n, 30):
            f.write(json.dumps(e) + "\n")
    json.dump(cs, open(a.out.replace(".jsonl", "_customers.json"), "w"))
    json.dump(ms, open(a.out.replace(".jsonl", "_merchants.json"), "w"))
    print("ok", a.out)
