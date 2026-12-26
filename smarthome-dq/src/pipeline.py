"""Three ingestion strategies for smart-home IoT readings into MongoDB.

A  Baseline   : schema-less insert (how the SmartHome1 Atlas cluster is configured today:
                no validator, only the default _id index).
B  Native     : MongoDB $jsonSchema validator + unique index on Reading_ID (DBMS-only).
C  Proposed   : application-layer Validation-and-Cleaning Ingestion Layer (VCIL) in front of
                MongoDB: canonicalise -> deduplicate -> rule checks (completeness, validity,
                timeliness, referential integrity, cross-field consistency) -> repair/impute
                -> route to `readings` (validator kept as defence-in-depth) or `quarantine`.
                C-strict quarantines every value it cannot repair exactly;
                C-impute replaces lost sensor values with a room-type rolling median.
"""
import hashlib, json, math, time
from collections import defaultdict, deque
from datetime import datetime, timezone
from statistics import median
from pymongo import MongoClient, ASCENDING
from pymongo.errors import BulkWriteError

ROOMS = ["Bedroom", "Bathroom", "Living Room", "Kitchen"]
MOTION = ["Active", "Inactive"]
SENSOR_NUM = {"Temperature_C": (-10.0, 50.0), "Humidity_%": (0.0, 100.0), "Light_Lux": (0, 100000)}
ENERGY = ["Appliance_Usage_kWh", "HVAC_Usage_kWh", "Water_Heater_kWh"]
EN_MAX = 50.0
TS_MIN = datetime(2020, 1, 1, tzinfo=timezone.utc)
TS_MAX = datetime(2026, 12, 31, tzinfo=timezone.utc)      # "now" for the experiment window
REQUIRED = ["Reading_ID", "DateTime", "Temperature_C", "Humidity_%", "Light_Lux",
            "Motion_Sensor", "Room", "Room_ID", "energy"]
NUM = ["double", "int", "long", "decimal"]

JSON_SCHEMA = {"$jsonSchema": {
    "bsonType": "object", "required": REQUIRED,
    "properties": {
        "Reading_ID": {"bsonType": "string", "pattern": "^RD[0-9]+$"},
        "DateTime": {"bsonType": "date"},
        "Temperature_C": {"bsonType": NUM, "minimum": -10, "maximum": 50},
        "Humidity_%": {"bsonType": NUM, "minimum": 0, "maximum": 100},
        "Light_Lux": {"bsonType": NUM, "minimum": 0, "maximum": 100000},
        "Motion_Sensor": {"enum": MOTION},
        "Room": {"enum": ROOMS},
        "Room_ID": {"bsonType": "string", "pattern": "^R[0-9]+$"},
        "energy": {"bsonType": "object",
                   "required": ENERGY + ["Total_Energy_kWh", "Energy_ID"],
                   "properties": {**{k: {"bsonType": NUM, "minimum": 0, "maximum": EN_MAX} for k in ENERGY},
                                  "Total_Energy_kWh": {"bsonType": NUM, "minimum": 0, "maximum": 3 * EN_MAX}}},
    }}}


def fresh(db, name, validator=False, unique=False):
    db[name].drop()
    if validator:
        db.create_collection(name, validator=JSON_SCHEMA, validationLevel="strict", validationAction="error")
    else:
        db.create_collection(name)
    if unique:
        db[name].create_index([("Reading_ID", ASCENDING)], unique=True)
    return db[name]


def _batches(seq, n):
    for i in range(0, len(seq), n):
        yield i, seq[i:i + n]


# ---------------------------------------------------------------- A: baseline
def ingest_baseline(db, stream, batch=100):
    col = fresh(db, "readings")
    t = time.perf_counter()
    for _, b in _batches(stream, batch):
        col.insert_many([dict(x) for x in b], ordered=False)
    return time.perf_counter() - t, ["stored"] * len(stream)


# ---------------------------------------------------------------- B: native
def ingest_native(db, stream, batch=100):
    col = fresh(db, "readings", validator=True, unique=True)
    out = ["stored"] * len(stream)
    t = time.perf_counter()
    for off, b in _batches(stream, batch):
        try:
            col.insert_many([dict(x) for x in b], ordered=False)
        except BulkWriteError as e:
            for err in e.details["writeErrors"]:
                out[off + err["index"]] = "rejected"
    return time.perf_counter() - t, out


# ---------------------------------------------------------------- C: proposed VCIL
def _num(v):
    if isinstance(v, bool) or v is None:
        return None, v is not None
    if isinstance(v, (int, float)):
        return (None, True) if isinstance(v, float) and not math.isfinite(v) else (v, False)
    if isinstance(v, str):
        try:
            f = float(v.strip())
            return (None, True) if not math.isfinite(f) else (f, False)
        except ValueError:
            return None, True
    return None, True


def _ts(v):
    if isinstance(v, datetime):
        return (v if v.tzinfo else v.replace(tzinfo=timezone.utc)), False
    if isinstance(v, str):
        for fmt in ("%d/%m/%Y %H:%M:%S.%f", "%d/%m/%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z"):
            try:
                d = datetime.strptime(v.strip(), fmt)
                return (d if d.tzinfo else d.replace(tzinfo=timezone.utc)), True
            except ValueError:
                pass
    return None, False


def _canon(v, vocab):
    if not isinstance(v, str):
        return None, False
    key = " ".join(v.split()).casefold()
    for c in vocab:
        if c.casefold() == key:
            return c, c != v
    return None, False


def _fingerprint(x):
    return hashlib.sha1(json.dumps(x, sort_keys=True, default=str).encode()).hexdigest()


class VCIL:
    def __init__(self, db, mode="impute", window=5, batch=100):
        self.db, self.mode, self.batch = db, mode, batch
        self.valid_rooms = set(db["Room"].distinct("Room_ID"))       # reference data cache
        self.hist = defaultdict(lambda: deque(maxlen=window))         # (room, field) -> recent values
        self.seen = {}                                                 # Reading_ID -> fingerprint

    def process(self, raw):
        """Return (decision, doc_or_raw, reasons). decision in stored|repaired|imputed|quarantined|dropped"""
        reasons, repaired, imputed = [], False, False
        rid = raw.get("Reading_ID")
        if not isinstance(rid, str):
            return "quarantined", raw, ["missing_id"]
        fp = _fingerprint(raw)
        if rid in self.seen:                                          # uniqueness
            if self.seen[rid] == fp:
                return "dropped", raw, ["duplicate_exact"]
            return "quarantined", raw, ["duplicate_conflict"]
        self.seen[rid] = fp
        doc = {"Reading_ID": rid}
        # timeliness / format
        ts, fixed = _ts(raw.get("DateTime"))
        if ts is None:
            return "quarantined", raw, ["missing_or_bad_timestamp"]
        if not (TS_MIN <= ts <= TS_MAX):
            return "quarantined", raw, ["timestamp_out_of_window"]
        repaired |= fixed
        if fixed: reasons.append("timestamp_parsed")
        doc["DateTime"] = ts
        # categorical canonicalisation
        room, fx = _canon(raw.get("Room"), ROOMS)
        mot, fy = _canon(raw.get("Motion_Sensor"), MOTION)
        if room is None or mot is None:
            return "quarantined", raw, ["bad_category"]
        if fx or fy: repaired = True; reasons.append("category_normalised")
        doc["Room"], doc["Motion_Sensor"] = room, mot
        # referential integrity
        rmid = raw.get("Room_ID")
        if rmid is None:
            return "quarantined", raw, ["missing_room_id"]
        if rmid not in self.valid_rooms:
            return "quarantined", raw, ["orphan_room_id"]
        doc["Room_ID"] = rmid
        # numeric sensor values: type coercion, completeness, validity
        lost = []
        for f, (lo, hi) in SENSOR_NUM.items():
            v, bad_type = _num(raw.get(f))
            if v is not None and isinstance(raw.get(f), str):
                repaired = True; reasons.append(f"type_coerced:{f}")
            if v is None:
                lost.append(f); reasons.append(f"{'type_error' if bad_type else 'missing'}:{f}")
            elif not (lo <= v <= hi):
                lost.append(f); reasons.append(f"out_of_range:{f}")
            else:
                doc[f] = float(v)
        if lost:
            if self.mode == "strict":
                return "quarantined", raw, reasons
            for f in lost:
                h = self.hist[(room, f)]
                if not h:
                    return "quarantined", raw, reasons + ["no_history_for_imputation"]
                m = median(h)
                doc[f] = float(round(m)) if f == "Light_Lux" else round(m, 1)
            imputed = True
        # energy: validity + cross-field consistency
        en = raw.get("energy")
        if not isinstance(en, dict):
            return "quarantined", raw, reasons + ["missing_energy"]
        e = {}
        for k in ENERGY:
            v, _ = _num(en.get(k))
            if v is None or not (0 <= v <= EN_MAX):
                return "quarantined", raw, reasons + [f"energy_invalid:{k}"]
            e[k] = float(v)
        tot = round(sum(e.values()), 2)
        v, _ = _num(en.get("Total_Energy_kWh"))
        if v is None or abs(v - tot) > 0.011:
            repaired = True; reasons.append("energy_total_recomputed")
            e["Total_Energy_kWh"] = tot
        else:
            e["Total_Energy_kWh"] = float(v)
        e["Energy_ID"] = en.get("Energy_ID")
        doc["energy"] = e
        for f in SENSOR_NUM:                                           # update history with trusted values
            if f not in lost:
                self.hist[(room, f)].append(doc[f])
        status = "imputed" if imputed else ("repaired" if repaired else "stored")
        doc["dq"] = {"status": status, "rules": reasons}
        return status, doc, reasons

    def ingest(self, stream):
        col = fresh(self.db, "readings", validator=True, unique=True)   # defence in depth
        q = self.db["quarantine"]; q.drop()
        out = [None] * len(stream)
        t = time.perf_counter()
        for off, b in _batches(stream, self.batch):
            good, gidx, bad = [], [], []
            for i, raw in enumerate(b):
                dec, doc, rs = self.process(raw)
                out[off + i] = dec
                if dec in ("stored", "repaired", "imputed"):
                    good.append(doc); gidx.append(off + i)
                elif dec == "quarantined":
                    bad.append({"raw": {k: v for k, v in raw.items()}, "reasons": rs,
                                "received": datetime.now(timezone.utc)})
            if good:
                try:
                    col.insert_many(good, ordered=False)
                except BulkWriteError as e:                               # backstop (cross-batch dups)
                    for err in e.details["writeErrors"]:
                        out[gidx[err["index"]]] = "rejected"
            if bad:
                q.insert_many(bad, ordered=False)
        return time.perf_counter() - t, out


def ingest_proposed(db, stream, mode="impute", batch=100):
    return VCIL(db, mode=mode, batch=batch).ingest(stream)
