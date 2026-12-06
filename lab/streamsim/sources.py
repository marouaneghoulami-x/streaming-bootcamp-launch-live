"""Event generators: what the systems of each company would publish. Simulated, with injectable incidents.

Each source has tick(now) -> [(key, event)], called a few times per second, and inject(now) to start an incident.
Every event carries its event_time (when it happened), which can differ from when it is processed.
"""
import random

rnd = random.Random(2026)
MA_CITIES = ["Casablanca", "Rabat", "Marrakech", "Tanger", "Fès", "Agadir", "Meknès", "Oujda"]


class CardTransactions:
    """Crédit du Maroc: card payments. Incident = a stolen card: small tests online, then cash-out abroad."""
    MERCHANTS = {"POS": ["Marjane", "Carrefour", "Total", "Pharmacie", "Café", "Zara", "Decathlon", "Restaurant"],
                 "ECOM": ["Jumia", "Glovo", "ONCF.ma", "Amazon", "Booking", "Netflix"], "ATM": ["ATM"]}

    def __init__(self, rate=18):
        self.rate, self.incidents, self.n = rate, [], 0

    def inject(self, now):
        card = f"5{rnd.randint(10**14, 10**15 - 1)}"
        plan = [(now + 3 * i, "ECOM", rnd.choice(["Online store FR", "Gaming site", "Online store ES"]),
                 round(rnd.uniform(5, 25), 2), "FR") for i in range(5)]
        plan += [(now + 16 + 7 * i, "ATM", "ATM Paris" if i % 2 else "ATM Madrid", rnd.choice([2000, 3000, 4000]),
                  "FR" if i % 2 else "ES") for i in range(6)]
        plan += [(now + 60 + 6 * i, "ECOM", "Electronics FR", round(rnd.uniform(4000, 9000), 2), "FR")
                 for i in range(4)]
        self.incidents.append({"card": card, "plan": plan, "first": now})

    def tick(self, now, dt):
        out = []
        for _ in range(int(self.rate * dt + rnd.random())):
            self.n += 1
            channel = rnd.choices(["POS", "ECOM", "ATM"], [60, 30, 10])[0]
            card = f"5{rnd.randint(10**14, 10**14 + 200_000)}"  # 200,000 cards
            amount = round(min(rnd.lognormvariate(5.6, 0.9), 15000), 2) if channel != "ATM" else rnd.choice(
                [200, 500, 1000, 2000])
            # card-present payments happen in Morocco; 8% of online payments go to foreign websites
            country = rnd.choice(["FR", "ES"]) if channel == "ECOM" and rnd.random() < 0.08 else "MA"
            # 1% of the events arrive late (a terminal that was offline): their event_time is 20-60 s in the past
            late = rnd.uniform(20, 60) if rnd.random() < 0.01 else rnd.uniform(0, 1.5)
            out.append((card, {"type": "card_tx", "event_time": now - late, "card": card,
                               "amount_mad": amount, "merchant": rnd.choice(self.MERCHANTS[channel]),
                               "channel": channel, "country": country, "city": rnd.choice(MA_CITIES),
                               "_truth": "legit"}))
        for inc in self.incidents:
            due = [s for s in inc["plan"] if s[0] <= now]
            inc["plan"] = [s for s in inc["plan"] if s[0] > now]
            for t, channel, merchant, amount, country in due:
                out.append((inc["card"], {"type": "card_tx", "event_time": t, "card": inc["card"], "amount_mad": amount,
                                          "merchant": merchant, "channel": channel, "country": country,
                                          "city": "Paris" if country == "FR" else "Madrid", "_truth": "fraud",
                                          "_incident_start": inc["first"]}))
        self.incidents = [i for i in self.incidents if i["plan"]]
        return out


class CellKPIs:
    """Orange Maroc: every cell reports its KPIs every 5 s. Incident = a cluster of cells degrades in one city."""

    def __init__(self):
        self.cells = []
        for city, n in [("Casablanca", 14), ("Rabat", 8), ("Marrakech", 8), ("Tanger", 6), ("Fès", 6), ("Agadir", 6)]:
            for i in range(n):
                self.cells.append({"cell": f"{city[:3].upper()}-{i + 1:03d}", "city": city,
                                   "tech": "5G" if i % 4 == 0 else "4G", "users": rnd.randint(300, 1800)})
        self.next = {}  # cell -> time of its next report
        self.degraded = {}  # cell -> (start, end)

    def inject(self, now):
        city = rnd.choice(["Marrakech", "Rabat", "Tanger", "Fès"])
        for c in [c for c in self.cells if c["city"] == city][:5]:
            self.degraded[c["cell"]] = (now + rnd.uniform(0, 6), now + 75)

    def tick(self, now, dt):
        out = []
        for c in self.cells:
            if self.next.setdefault(c["cell"], now + rnd.uniform(0, 5)) > now:
                continue
            self.next[c["cell"]] += 5
            win = self.degraded.get(c["cell"])
            bad = win is not None and win[0] <= now <= win[1]
            if win and now > win[1]:
                del self.degraded[c["cell"]]
            base = 180 if c["tech"] == "5G" else 45
            out.append((c["cell"], {
                "type": "cell_kpi", "event_time": now, "cell": c["cell"], "city": c["city"], "tech": c["tech"],
                "users": max(0, int(c["users"] * rnd.uniform(0.9, 1.1))),
                "drop_rate_pct": round(rnd.uniform(9, 18) if bad else rnd.uniform(0.2, 1.2), 2),
                "throughput_mbps": round(base * (rnd.uniform(0.05, 0.2) if bad else rnd.uniform(0.7, 1.1)), 1),
                "_truth": "outage" if bad else "ok"}))
        return out


class PlantSensors:
    """OCP: vibration / temperature / pressure of pumps and conveyors every 2 s. Incident = a bearing degrades."""
    ASSETS = [("Jorf Lasfar", "Slurry pump P-101"), ("Jorf Lasfar", "Slurry pump P-102"),
              ("Jorf Lasfar", "Sulfuric acid pump A-201"), ("Khouribga", "Conveyor belt C-12"),
              ("Khouribga", "Conveyor belt C-14"), ("Khouribga", "Crusher K-3"), ("Safi", "Dryer fan F-7"),
              ("Benguerir", "Conveyor belt C-21")]

    def __init__(self):
        self.next = {}  # asset -> time of its next reading
        self.wear = {}  # asset -> start time of the degradation

    def inject(self, now):
        free = [a[1] for a in self.ASSETS if a[1] not in self.wear]
        if free:
            self.wear[rnd.choice(free)] = now

    def tick(self, now, dt):
        out = []
        for site, asset in self.ASSETS:
            if self.next.setdefault(asset, now + rnd.uniform(0, 2)) > now:
                continue
            self.next[asset] += 2
            vib, temp = rnd.gauss(2.6, 0.25), rnd.gauss(58, 1.5)
            truth = "ok"
            if asset in self.wear:
                age = now - self.wear[asset]
                if age > 150:  # repaired (or broke): back to normal for the demo
                    del self.wear[asset]
                else:
                    vib += 0.075 * age + 0.0004 * age ** 2
                    temp += 0.12 * age
                    truth = "degrading"
            out.append((asset, {"type": "sensor", "event_time": now, "site": site, "asset": asset,
                                "vibration_mm_s": round(max(vib, 0.3), 2), "temperature_c": round(temp, 1),
                                "pressure_bar": round(rnd.gauss(6.0, 0.15), 2), "_truth": truth}))
        return out


class TrainPositions:
    """ONCF: every train reports its position and delay every 5 s. Incident = a signal failure on one line."""
    LINES = {"Al Boraq Tanger–Casablanca": ["Tanger", "Kénitra", "Rabat Agdal", "Casa Voyageurs"],
             "Casablanca–Marrakech": ["Casa Voyageurs", "Settat", "Benguerir", "Marrakech"],
             "Casablanca–Fès": ["Casa Voyageurs", "Rabat Ville", "Kénitra", "Meknès", "Fès"],
             "Kénitra–Casablanca (TNR)": ["Kénitra", "Salé", "Rabat Ville", "Mohammedia", "Casa Port"]}

    def __init__(self):
        self.trains = []
        n = 0
        for line, stations in self.LINES.items():
            for _ in range(6):
                n += 1
                kind = "Al Boraq" if line.startswith("Al Boraq") else ("TNR" if "TNR" in line else "TLR")
                self.trains.append({"train": f"{kind} {100 + n * 7}", "line": line, "stations": stations,
                                    "delay": max(0.0, rnd.gauss(1.5, 2)), "pax": rnd.randint(180, 520),
                                    "next": None, "stop": rnd.randint(1, len(stations) - 1)})
        self.incident = None  # (line, start, end)

    def inject(self, now):
        self.incident = (rnd.choice(list(self.LINES)), now, now + 90)

    def tick(self, now, dt):
        out = []
        if self.incident and now > self.incident[2]:
            self.incident = None
        for t in self.trains:
            if t["next"] is None:
                t["next"] = now + rnd.uniform(0, 5)
            if t["next"] > now:
                continue
            t["next"] += 5
            hit = self.incident and t["line"] == self.incident[0] and now >= self.incident[1]
            if hit:
                t["delay"] += rnd.uniform(1.0, 2.5)
            else:
                t["delay"] = max(0.0, t["delay"] - rnd.uniform(0, 0.8) + rnd.gauss(0, 0.3))
            if rnd.random() < 0.05:
                t["stop"] = t["stop"] % (len(t["stations"]) - 1) + 1
            out.append((t["train"], {"type": "train", "event_time": now, "train": t["train"], "line": t["line"],
                                     "next_station": t["stations"][t["stop"]], "delay_min": round(t["delay"], 1),
                                     "passengers": t["pax"], "_truth": "incident" if hit else "ok"}))
        return out


class PosSales:
    """Marjane: checkout lines and stock counts. Incident = a flash promotion empties one product in one store."""
    STORES = ["Casablanca Californie", "Casablanca Ain Sebaa", "Rabat Hay Riad", "Marrakech Menara", "Tanger",
              "Agadir", "Fès Saiss"]
    PRODUCTS = [("Lait 1L", 7.5), ("Pain de mie", 12.0), ("Huile de table 5L", 89.0), ("Sucre 2kg", 18.5),
                ("Thé vert 200g", 24.0), ("Couscous 1kg", 14.0), ("Eau minérale 1,5L", 6.0), ("Café 250g", 32.0),
                ("Yaourt x8", 22.0), ("Lessive 3kg", 65.0), ("Tomates 1kg", 8.0), ("Poulet 1kg", 21.0)]

    def __init__(self, rate=16):
        self.rate, self.promo = rate, None
        self.next_count = {}  # (store, product) -> time of the next stock count (deliveries, inventory)

    def inject(self, now):
        self.promo = (rnd.choice(self.STORES), rnd.choice(self.PRODUCTS[:10])[0], now, now + 110)

    def tick(self, now, dt):
        out = []
        for s in self.STORES:  # the opening stock count, then a delivery + recount every ~10 minutes
            for p, _ in self.PRODUCTS:
                if self.next_count.get((s, p), 0) <= now:
                    self.next_count[(s, p)] = now + rnd.uniform(480, 720)
                    out.append((f"{s}|{p}", {"type": "stock_count", "event_time": now, "store": s, "product": p,
                                             "units": rnd.randint(900, 1600)}))
        if self.promo and now > self.promo[3]:
            s, p = self.promo[0], self.promo[1]
            out.append((f"{s}|{p}", {"type": "stock_count", "event_time": now, "store": s, "product": p,
                                     "units": rnd.randint(900, 1400)}))  # the store restocked after the promo
            self.promo = None
        for _ in range(int(self.rate * dt + rnd.random())):
            s = rnd.choice(self.STORES)
            p, price = rnd.choice(self.PRODUCTS)
            out.append((f"{s}|{p}", {"type": "sale", "event_time": now - rnd.uniform(0, 2), "store": s, "product": p,
                                     "qty": rnd.choice([1, 1, 1, 2, 2, 3]), "unit_price": price}))
        if self.promo and now >= self.promo[2]:
            s, p = self.promo[0], self.promo[1]
            price = dict(self.PRODUCTS)[p] * 0.7
            for _ in range(int(4 * dt + rnd.random())):
                out.append((f"{s}|{p}", {"type": "sale", "event_time": now, "store": s, "product": p,
                                         "qty": rnd.choice([2, 3, 4, 6]), "unit_price": round(price, 2),
                                         "promo": True}))
        return out


def make_sources():
    return {"cdm": CardTransactions(), "orange": CellKPIs(), "ocp": PlantSensors(), "oncf": TrainPositions(),
            "marjane": PosSales()}
