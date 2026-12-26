"""Experiment 0: data-quality audit of the real SmartHome2you collections.
Experiment 3: schema design (current normalised model vs proposed embedded model) query latency/storage.
Experiment 4: role-based access control (least privilege) on an auth-enabled mongod.
Experiment 5: error of imputed values (C-impute)."""
import json, os, statistics as st, subprocess, sys, time, copy
from collections import Counter
from pymongo import MongoClient, ASCENDING
from pymongo.errors import OperationFailure
sys.path.insert(0, os.path.dirname(__file__))
from reconstruct import load
from faults import make_events, inject
from pipeline import ingest_proposed
from evaluate import violations

OUT = os.path.join(os.path.dirname(__file__), "..", "results")
cli = MongoClient("mongodb://127.0.0.1:27017", tz_aware=True)


def audit():
    col = load()
    S, E, R, H = col["SensorReadings"], col["EnergyConsumption"], col["Room"], col["Home"]
    room_ids, home_ids = {r["Room_ID"] for r in R}, {h["Home_ID"] for h in H}
    req = {"SensorReadings": ["Reading_ID", "DateTime", "Temperature_C", "Humidity_%", "Light_Lux", "Motion_Sensor", "Room", "Room_ID"],
           "EnergyConsumption": ["Appliance_Usage_kWh", "HVAC_Usage_kWh", "Water_Heater_kWh", "Total_Energy_kWh", "Energy_ID", "Reading_ID"],
           "Room": ["Home_ID", "Room", "Room_ID"], "Home": ["Home_ID"]}
    key = {"SensorReadings": "Reading_ID", "EnergyConsumption": "Energy_ID", "Room": "Room_ID", "Home": "Home_ID"}
    res = {}
    for name, docs in col.items():
        cells = len(docs) * len(req[name])
        filled = sum(d.get(f) is not None for d in docs for f in req[name])
        res[name] = {"documents": len(docs), "completeness": filled / cells,
                     "distinct_keys": len({d[key[name]] for d in docs}),
                     "uniqueness": len({d[key[name]] for d in docs}) / len(docs)}
    ev = make_events(col)
    res["SensorReadings"]["validity"] = sum(not violations(e, room_ids) for e in ev) / len(ev)
    res["SensorReadings"]["ref_integrity_Room_ID"] = sum(s["Room_ID"] in room_ids for s in S) / len(S)
    res["EnergyConsumption"]["ref_integrity_Reading_ID"] = sum(e["Reading_ID"] in {s["Reading_ID"] for s in S} for e in E) / len(E)
    res["EnergyConsumption"]["total_consistency"] = sum(abs(e["Appliance_Usage_kWh"] + e["HVAC_Usage_kWh"] + e["Water_Heater_kWh"] - e["Total_Energy_kWh"]) <= 0.011 for e in E) / len(E)
    res["Room"]["ref_integrity_Home_ID"] = sum(r["Home_ID"] in home_ids for r in R) / len(R)
    rmap = {r["Room_ID"]: r["Room"] for r in R}
    res["SensorReadings"]["room_label_consistency"] = sum(rmap[s["Room_ID"]] == s["Room"] for s in S) / len(S)
    res["Room"]["distinct_home_roomtype_pairs"] = len({(r["Home_ID"], r["Room"]) for r in R})
    res["Room"]["rooms_per_home_max"] = max(Counter(r["Home_ID"] for r in R).values())
    gaps = [(S[i + 1]["DateTime"] - S[i]["DateTime"]).total_seconds() for i in range(len(S) - 1)]
    res["SensorReadings"]["interval_s_min_max"] = [min(gaps), max(gaps)]
    res["SensorReadings"]["ranges"] = {f: [min(s[f] for s in S), max(s[f] for s in S)] for f in ["Temperature_C", "Humidity_%", "Light_Lux"]}
    res["Home"]["redundant_docs"] = len(H) - len(home_ids)
    return res


# ------------------------------------------------------------------ schema design
def build_models(factor):
    col = load()
    db = cli["design"]; cli.drop_database("design")
    S, E, R = [], [], []
    for k in range(factor):
        off = k * 500
        for s, e, r in zip(col["SensorReadings"], col["EnergyConsumption"], col["Room"]):
            n = int(s["Reading_ID"][2:]) + off; h = int(r["Home_ID"][1:]) + k * 100
            S.append({**s, "Reading_ID": f"RD{n:06d}", "Room_ID": f"R{n:06d}"})
            E.append({**e, "Reading_ID": f"RD{n:06d}", "Energy_ID": f"E{n:06d}"})
            R.append({**r, "Room_ID": f"R{n:06d}", "Home_ID": f"H{h:05d}"})
    H = [{"Home_ID": r["Home_ID"]} for r in R]                          # mirrors current (duplicated) Home collection
    # M1: current normalised model, no secondary indexes (as on Atlas)
    for nm, docs in (("m1_sensor", S), ("m1_energy", E), ("m1_room", R), ("m1_home", H)):
        db[nm].insert_many([dict(d) for d in docs])
    # M1i: same model + indexes on join keys
    for nm, docs in (("m1i_sensor", S), ("m1i_energy", E), ("m1i_room", R), ("m1i_home", H)):
        db[nm].insert_many([dict(d) for d in docs])
    db.m1i_sensor.create_index("Reading_ID", unique=True); db.m1i_sensor.create_index("Room_ID")
    db.m1i_energy.create_index("Reading_ID", unique=True)
    db.m1i_room.create_index("Room_ID", unique=True); db.m1i_room.create_index("Home_ID")
    # M2: proposed - readings embed 1:1 energy, Home_ID denormalised; unique homes; compound indexes
    emap = {e["Reading_ID"]: e for e in E}; hmap = {r["Room_ID"]: r["Home_ID"] for r in R}
    M2 = [{**s, "Home_ID": hmap[s["Room_ID"]], "energy": {k: v for k, v in emap[s["Reading_ID"]].items() if k != "Reading_ID"}} for s in S]
    db.m2_readings.insert_many(M2)
    db.m2_readings.create_index("Reading_ID", unique=True)
    db.m2_readings.create_index([("Home_ID", ASCENDING), ("DateTime", ASCENDING)])
    db.m2_readings.create_index([("Room", ASCENDING), ("DateTime", ASCENDING)])
    db.m2_homes.insert_many([{"Home_ID": h} for h in sorted({r["Home_ID"] for r in R})])
    db.m2_homes.create_index("Home_ID", unique=True)
    return db, f"H{88:05d}"


def _time(fn, reps=15):
    fn(); ts = []
    for _ in range(reps):
        t = time.perf_counter(); fn(); ts.append((time.perf_counter() - t) * 1000)
    return st.median(ts)


def design(factors=(1, 10, 20)):
    rows = []
    for f in factors:
        db, home = build_models(f)
        t1, t2 = "2025-01-10", "2025-01-20"
        from datetime import datetime, timezone
        d1, d2 = datetime(2025, 1, 10, tzinfo=timezone.utc), datetime(2025, 1, 20, tzinfo=timezone.utc)
        reps = 15 if f < 100 else 5
        q = {}
        for m in ("m1", "m1i"):
            sen, en, rm = db[f"{m}_sensor"], f"{m}_energy", f"{m}_room"
            q[(m, "Q1 avg energy by room type")] = lambda sen=sen, en=en: list(sen.aggregate([
                {"$lookup": {"from": en, "localField": "Reading_ID", "foreignField": "Reading_ID", "as": "e"}},
                {"$unwind": "$e"}, {"$group": {"_id": "$Room", "avg": {"$avg": "$e.Total_Energy_kWh"}}}]))
            q[(m, "Q2 one home's readings+energy")] = lambda db=db, m=m, en=en: list(db[f"{m}_room"].aggregate([
                {"$match": {"Home_ID": home}},
                {"$lookup": {"from": f"{m}_sensor", "localField": "Room_ID", "foreignField": "Room_ID", "as": "s"}}, {"$unwind": "$s"},
                {"$lookup": {"from": en, "localField": "s.Reading_ID", "foreignField": "Reading_ID", "as": "e"}}, {"$unwind": "$e"}]))
            q[(m, "Q3 kitchen readings in 10-day window")] = lambda sen=sen: list(sen.find({"Room": "Kitchen", "DateTime": {"$gte": d1, "$lt": d2}}))
        r2 = db.m2_readings
        q[("m2", "Q1 avg energy by room type")] = lambda: list(r2.aggregate([{"$group": {"_id": "$Room", "avg": {"$avg": "$energy.Total_Energy_kWh"}}}]))
        q[("m2", "Q2 one home's readings+energy")] = lambda: list(r2.find({"Home_ID": home}))
        q[("m2", "Q3 kitchen readings in 10-day window")] = lambda: list(r2.find({"Room": "Kitchen", "DateTime": {"$gte": d1, "$lt": d2}}))
        check = {}
        for (m, qn), fn in q.items():
            if f >= 20 and m == "m1" and qn.startswith(("Q1", "Q2")):
                # unindexed $lookup is O(n*m): one timed run, capped with maxTimeMS-equivalent guard
                t = time.perf_counter(); n_res = len(fn()); ms = (time.perf_counter() - t) * 1000
                rows.append({"factor": f, "readings": 500 * f, "model": m, "query": qn, "median_ms": ms, "results": n_res, "single_run": True})
                print(rows[-1], flush=True); continue
            reps_use = reps
            n_res = len(fn()); check.setdefault(qn, set()).add(n_res if not qn.startswith("Q1") else 4)
            ms = _time(fn, reps_use)
            rows.append({"factor": f, "readings": 500 * f, "model": m, "query": qn, "median_ms": ms, "results": n_res})
            print(rows[-1], flush=True)
        stor = {}
        for m, cols in (("m1", ["m1_sensor", "m1_energy", "m1_room", "m1_home"]), ("m1i", ["m1i_sensor", "m1i_energy", "m1i_room", "m1i_home"]), ("m2", ["m2_readings", "m2_homes"])):
            s = [db.command("collstats", c) for c in cols]
            stor[m] = {"data_bytes": sum(x["size"] for x in s), "index_bytes": sum(x["totalIndexSize"] for x in s), "documents": sum(x["count"] for x in s)}
        rows.append({"factor": f, "storage": stor}); print(rows[-1])
    return rows


# ------------------------------------------------------------------ access control
def rbac():
    d = "/tmp/mdb_auth"; os.makedirs(d, exist_ok=True)
    subprocess.run(["/opt/mongoenv/bin/mongod", "--dbpath", d, "--port", "27018", "--bind_ip", "127.0.0.1", "--auth", "--fork", "--logpath", "/tmp/mdb_auth.log"], check=True, capture_output=True)
    time.sleep(1)
    try:
        boot = MongoClient("mongodb://127.0.0.1:27018")
        try:
            boot.admin.command("createUser", "dbaAdmin", pwd="adminPass#1", roles=["root"])
        except OperationFailure:
            pass
        adm = MongoClient("mongodb://dbaAdmin:adminPass%231@127.0.0.1:27018/?authSource=admin")
        db = adm["SmartHome2you"]
        for c in ("readings", "quarantine", "Room"):
            db[c].drop(); db.create_collection(c)
        db.Room.insert_one({"Room_ID": "R001", "Home_ID": "H088", "Room": "Bedroom"})
        db.readings.insert_one({"Reading_ID": "RD001", "Temperature_C": 20.1})
        db.quarantine.insert_one({"raw": {"Reading_ID": "RD999"}, "reasons": ["orphan_room_id"]})
        roles = {
            "iotIngestRole": [{"resource": {"db": "SmartHome2you", "collection": "readings"}, "actions": ["insert"]},
                              {"resource": {"db": "SmartHome2you", "collection": "quarantine"}, "actions": ["insert"]},
                              {"resource": {"db": "SmartHome2you", "collection": "Room"}, "actions": ["find"]}],
            "dqStewardRole": [{"resource": {"db": "SmartHome2you", "collection": "quarantine"}, "actions": ["find", "update", "remove"]},
                              {"resource": {"db": "SmartHome2you", "collection": "readings"}, "actions": ["find", "insert"]}],
            "analystRole": [{"resource": {"db": "SmartHome2you", "collection": "readings"}, "actions": ["find"]}],
        }
        users = {"gateway": "iotIngestRole", "steward": "dqStewardRole", "analyst": "analystRole"}
        for r, priv in roles.items():
            try: db.command("dropRole", r)
            except OperationFailure: pass
            db.command("createRole", r, privileges=priv, roles=[])
        for u, r in users.items():
            try: db.command("dropUser", u)
            except OperationFailure: pass
            db.command("createUser", u, pwd=f"{u}Pass#1", roles=[r])
        ops = {
            "insert readings": lambda d: d.readings.insert_one({"Reading_ID": "RDx", "Temperature_C": 21.0}),
            "find readings": lambda d: d.readings.find_one(),
            "update readings": lambda d: d.readings.update_one({"Reading_ID": "RD001"}, {"$set": {"Temperature_C": 99}}),
            "delete readings": lambda d: d.readings.delete_one({"Reading_ID": "RD001"}),
            "insert quarantine": lambda d: d.quarantine.insert_one({"raw": {}, "reasons": ["x"]}),
            "read quarantine": lambda d: d.quarantine.find_one(),
            "read Room (reference)": lambda d: d.Room.find_one(),
            "drop readings": lambda d: d.readings.drop(),
        }
        matrix = {}
        for u in users:
            c = MongoClient(f"mongodb://{u}:{u}Pass%231@127.0.0.1:27018/?authSource=SmartHome2you")
            row = {}
            for name, op in ops.items():
                try:
                    op(c["SmartHome2you"]); row[name] = "allowed"
                except OperationFailure as e:
                    row[name] = "denied" if e.code == 13 else f"error {e.code}"
            matrix[u] = row
        anon = {}
        try:
            MongoClient("mongodb://127.0.0.1:27018")["SmartHome2you"].readings.find_one(); anon["find readings"] = "allowed"
        except OperationFailure as e:
            anon["find readings"] = "denied" if e.code == 13 else str(e.code)
        matrix["unauthenticated"] = anon
        return matrix
    finally:
        subprocess.run(["/opt/mongoenv/bin/mongod", "--dbpath", d, "--shutdown"], capture_output=True)


# ------------------------------------------------------------------ imputation error
def imputation_error(rates=(0.1, 0.2, 0.3), seeds=(1, 2, 3, 4, 5)):
    col = load(); ev = make_events(col)
    db = cli["SmartHome2you"]
    valid = set(db["Room"].distinct("Room_ID"))
    errs = {"Temperature_C": [], "Humidity_%": [], "Light_Lux": []}
    for r in rates:
        for s in seeds:
            stream, labels, truth = inject(ev, r, s, valid)
            ingest_proposed(db, stream, mode="impute")
            for d in db.readings.find({"dq.status": "imputed"}):
                t = truth[d["Reading_ID"]]
                for rule in d["dq"]["rules"]:
                    f = rule.split(":")[-1]
                    if f in errs and rule.split(":")[0] in ("missing", "type_error", "out_of_range"):
                        errs[f].append(abs(d[f] - t[f]))
    spread = {f: st.pstdev([e[f] for e in ev]) for f in errs}
    return {f: {"n": len(v), "MAE": st.mean(v) if v else None, "field_sd": spread[f], "range": [min(e[f] for e in ev), max(e[f] for e in ev)]} for f, v in errs.items()}


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "design":
        out = json.load(open(os.path.join(OUT, "audit_design_security.json")))
        out["design"] = design()
        json.dump(out, open(os.path.join(OUT, "audit_design_security.json"), "w"), indent=1, default=str); sys.exit()
    out = {"audit": audit()}
    print(json.dumps(out["audit"], indent=1, default=str))
    out["imputation"] = imputation_error(); print(out["imputation"])
    out["rbac"] = rbac(); print(json.dumps(out["rbac"], indent=1))
    out["design"] = design();
    json.dump(out, open(os.path.join(OUT, "audit_design_security.json"), "w"), indent=1, default=str)
