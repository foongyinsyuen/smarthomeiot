"""Controlled fault injection on the real SmartHome2you readings.

An ingestion *event* is one sensor reading joined with its energy record (1:1 on Reading_ID),
which is how a smart-home gateway would push data. The captured Atlas data is clean, so
faults typical of smart-home / IoT streams (Leonardi et al., Kasaraneni et al., Teh et al.)
are injected at a controlled rate with ground-truth labels.
"""
import copy, random
from datetime import datetime, timedelta, timezone

NUM_FIELDS = ["Temperature_C", "Humidity_%", "Light_Lux"]
ENERGY_FIELDS = ["Appliance_Usage_kWh", "HVAC_Usage_kWh", "Water_Heater_kWh"]

# fault type -> is it repairable without losing the true value?
FAULT_TYPES = {
    "missing_value": False,      # field absent or null
    "out_of_range": False,       # physically implausible reading (sensor glitch)
    "type_string_num": True,     # "23.4" instead of 23.4
    "type_garbage": False,       # "ERR" / "NaN" in a numeric field
    "ts_string": True,           # DateTime sent as text "dd/mm/yyyy HH:MM:SS"
    "ts_future": False,          # clock fault -> timestamp years ahead
    "energy_inconsistent": True, # Total != sum(components)
    "orphan_room": False,        # Room_ID that does not exist (referential integrity)
    "category_variant": True,    # "KITCHEN", "active", "living room"
    "duplicate_exact": True,     # same event re-sent (network retry)
    "duplicate_conflict": False, # same Reading_ID re-sent with different values
}


def make_events(col):
    energy = {e["Reading_ID"]: e for e in col["EnergyConsumption"]}
    ev = []
    for s in col["SensorReadings"]:
        e = energy[s["Reading_ID"]]
        d = dict(s)
        d["energy"] = {k: e[k] for k in ENERGY_FIELDS + ["Total_Energy_kWh", "Energy_ID"]}
        ev.append(d)
    return ev


def scale_events(events, factor):
    """Replicate the real events with new IDs and shifted time (for scalability runs)."""
    if factor == 1:
        return copy.deepcopy(events)
    # extra blocks represent additional homes reporting concurrently: same time base, +k*7 s offset
    out = []
    for k in range(factor):
        for x in events:
            y = copy.deepcopy(x)
            n = int(x["Reading_ID"][2:]) + k * len(events)
            y["Reading_ID"] = f"RD{n:06d}"
            y["energy"]["Energy_ID"] = f"E{n:06d}"
            y["DateTime"] = x["DateTime"] + timedelta(seconds=7 * k)
            out.append(y)
    return out


def inject(events, rate, seed, valid_room_ids):
    """Return (stream, truth) where truth maps stream index -> label dict."""
    rng = random.Random(seed)
    clean = copy.deepcopy(events)
    stream, labels = [], []
    n_faulty = int(round(rate * len(clean)))
    faulty_idx = set(rng.sample(range(len(clean)), n_faulty))
    types = list(FAULT_TYPES)
    dup_tail = []
    for i, ev in enumerate(clean):
        x = copy.deepcopy(ev)
        if i not in faulty_idx:
            stream.append(x); labels.append({"fault": None, "rid": ev["Reading_ID"]}); continue
        f = types[rng.randrange(len(types))]
        lab = {"fault": f, "rid": ev["Reading_ID"]}
        if f == "missing_value":
            fld = rng.choice(NUM_FIELDS + ["DateTime", "Room_ID"])
            if rng.random() < .5: x.pop(fld)
            else: x[fld] = None
            lab["field"] = fld
        elif f == "out_of_range":
            fld = rng.choice(NUM_FIELDS + ["energy"])
            bad = {"Temperature_C": rng.choice([-40.0, 85.0, 999.9]), "Humidity_%": rng.choice([-5.0, 140.0]),
                   "Light_Lux": rng.choice([-50, 250000])}
            if fld == "energy": x["energy"]["HVAC_Usage_kWh"] = -abs(x["energy"]["HVAC_Usage_kWh"]); fld = "energy.HVAC_Usage_kWh"
            else: x[fld] = bad[fld]
            lab["field"] = fld
        elif f == "type_string_num":
            fld = rng.choice(NUM_FIELDS); x[fld] = str(x[fld]); lab["field"] = fld
        elif f == "type_garbage":
            fld = rng.choice(NUM_FIELDS); x[fld] = rng.choice(["ERR", "NaN", "--"]); lab["field"] = fld
        elif f == "ts_string":
            x["DateTime"] = x["DateTime"].strftime("%d/%m/%Y %H:%M:%S.%f")[:-3]
        elif f == "ts_future":
            x["DateTime"] = x["DateTime"] + timedelta(days=6 * 365)  # clock fault, ~6 years ahead
        elif f == "energy_inconsistent":
            x["energy"]["Total_Energy_kWh"] = round(x["energy"]["Total_Energy_kWh"] + rng.choice([-3.5, 2.75, 10.0]), 2)
        elif f == "orphan_room":
            x["Room_ID"] = "R" + str(9000 + rng.randrange(999))
        elif f == "category_variant":
            if rng.random() < .5: x["Room"] = rng.choice([x["Room"].upper(), x["Room"].lower(), " " + x["Room"] + " "])
            else: x["Motion_Sensor"] = rng.choice([x["Motion_Sensor"].lower(), x["Motion_Sensor"].upper()])
        elif f == "duplicate_exact":
            dup_tail.append((rng.randrange(len(clean)), copy.deepcopy(x), {"fault": "duplicate_exact", "rid": ev["Reading_ID"]}))
            lab = {"fault": None, "rid": ev["Reading_ID"]}       # the original stays clean
        elif f == "duplicate_conflict":
            y = copy.deepcopy(x); y["Temperature_C"] = round(y["Temperature_C"] + rng.choice([-4.2, 3.1, 6.6]), 1)
            dup_tail.append((rng.randrange(len(clean)), y, {"fault": "duplicate_conflict", "rid": ev["Reading_ID"]}))
            lab = {"fault": None, "rid": ev["Reading_ID"]}
        stream.append(x); labels.append(lab)
    # re-sent copies arrive later in the stream (after the original)
    for pos, y, lab in sorted(dup_tail, key=lambda t: t[0]):
        orig = next(k for k, l in enumerate(labels) if l["rid"] == lab["rid"])
        p = max(pos, orig + 1)
        stream.insert(p, y); labels.insert(p, lab)
    return stream, labels, {e["Reading_ID"]: e for e in clean}
