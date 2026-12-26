"""Rebuild the SmartHome2you collections (as captured from MongoDB Atlas cluster SmartHome1)
into Extended-JSON-like files and load them into a local MongoDB instance.

Captured 14 Dec 2026 via Atlas Data Explorer: 4 collections x 500 documents.
Checksums verified against the live data (see README).
"""
import json, os, sys
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "..", "data")
ROOM = {"B": "Bedroom", "T": "Bathroom", "L": "Living Room", "K": "Kitchen"}


def load():
    d = json.load(open(os.path.join(DATA, "compact_capture.json")))
    t0 = datetime(2024, 12, 31, 16, 0, tzinfo=timezone.utc)
    tN = datetime(2025, 2, 28, 16, 0, tzinfo=timezone.utc)
    step_ms = (tN - t0).total_seconds() * 1000 / 499   # readings are evenly spaced
    S = [r.split(",") for r in d["S"].split(";")]
    E = [r.split(",") for r in d["E"].split(";")]
    R = [int(x) for x in d["R"].split(",")]
    sensor, energy, rooms, homes = [], [], [], []
    for i in range(500):
        n = f"{i + 1:03d}"
        ms = int(i * step_ms)                       # Atlas stored values truncated to ms
        t, h, lux, act, rc = S[i]
        sensor.append({"Reading_ID": f"RD{n}", "DateTime": t0 + timedelta(milliseconds=ms),
                       "Temperature_C": float(t), "Humidity_%": float(h), "Light_Lux": float(lux),
                       "Motion_Sensor": "Active" if act == "1" else "Inactive",
                       "Room": ROOM[rc], "Room_ID": f"R{n}"})
        a, hv, w, tot = map(float, E[i])
        energy.append({"Appliance_Usage_kWh": a, "HVAC_Usage_kWh": hv, "Water_Heater_kWh": w,
                       "Total_Energy_kWh": tot, "Energy_ID": f"E{n}", "Reading_ID": f"RD{n}"})
        rooms.append({"Home_ID": f"H{R[i]:03d}", "Room": ROOM[rc], "Room_ID": f"R{n}"})
        homes.append({"Home_ID": f"H{R[i]:03d}"})   # Home collection mirrors Room.Home_ID order
    return {"SensorReadings": sensor, "EnergyConsumption": energy, "Room": rooms, "Home": homes}


def to_db(db_name="SmartHome2you", uri="mongodb://127.0.0.1:27017"):
    cols = load()
    db = MongoClient(uri)[db_name]
    for name, docs in cols.items():
        db[name].drop()
        db[name].insert_many([dict(x) for x in docs])
    return db


def export_json():
    cols = load()
    os.makedirs(os.path.join(DATA, "export"), exist_ok=True)
    for name, docs in cols.items():
        with open(os.path.join(DATA, "export", f"{name}.json"), "w") as f:
            json.dump(docs, f, default=lambda o: {"$date": o.strftime("%Y-%m-%dT%H:%M:%S.") + f"{o.microsecond // 1000:03d}Z"}, indent=1)


if __name__ == "__main__":
    export_json()
    db = to_db()
    print({c: db[c].count_documents({}) for c in db.list_collection_names()})
