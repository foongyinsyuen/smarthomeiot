"""Experiment 1 (data quality vs fault rate) and Experiment 2 (ingestion scalability)."""
import json, os, statistics as st, sys
from pymongo import MongoClient
sys.path.insert(0, os.path.dirname(__file__))
from reconstruct import load
from faults import make_events, inject, scale_events
from pipeline import ingest_baseline, ingest_native, ingest_proposed
from evaluate import score

OUT = os.path.join(os.path.dirname(__file__), "..", "results")
os.makedirs(OUT, exist_ok=True)
client = MongoClient("mongodb://127.0.0.1:27017", tz_aware=True)
db = client["SmartHome2you"]

APPROACHES = {
    "A_baseline": lambda s: ingest_baseline(db, s),
    "B_native": lambda s: ingest_native(db, s),
    "C_strict": lambda s: ingest_proposed(db, s, mode="strict"),
    "C_impute": lambda s: ingest_proposed(db, s, mode="impute"),
}


def ensure_reference(col, factor=1):
    db["Room"].drop()
    rooms = col["Room"]
    if factor > 1:
        rooms = [{"Home_ID": r["Home_ID"], "Room": r["Room"], "Room_ID": f"R{k * 500 + int(r['Room_ID'][1:]):06d}" if k else r["Room_ID"]}
                 for k in range(factor) for r in col["Room"]]
    db["Room"].insert_many([dict(r) for r in rooms])
    return set(r["Room_ID"] for r in rooms)


def run_quality(rates=(0.0, 0.05, 0.10, 0.20, 0.30), seeds=(1, 2, 3, 4, 5)):
    col = load()
    valid = ensure_reference(col)
    events = make_events(col)
    rows = []
    for r in rates:
        for s in seeds:
            stream, labels, truth = inject(events, r, s, valid)
            for name, fn in APPROACHES.items():
                el, out = fn(stream)
                stored = list(db["readings"].find({}, {"_id": 0}))
                m = score(stored, labels, out, truth, valid, el)
                m.update(approach=name, rate=r, seed=s)
                rows.append(m)
                print(f"rate={r:.2f} seed={s} {name:10s} det={m['detection_rate']:.3f} inv={m['invalid_stored_rate']:.3f} "
                      f"comp={m['completeness']:.3f} acc={m['accuracy']:.4f} eps={m['throughput_eps']:.0f}", flush=True)
    json.dump(rows, open(os.path.join(OUT, "quality_runs.json"), "w"), indent=1, default=str)
    return rows


def run_scale(factors=(1, 10, 50, 100), reps=3, rate=0.10):
    col = load()
    rows = []
    for f in factors:
        ev = scale_events(make_events(col), f)
        # scaled Room_IDs follow scale_events numbering: rebuild consistently
        for k, x in enumerate(ev):
            base = int(x["Room_ID"][1:]); blk = k // 500
            x["Room_ID"] = x["Room_ID"] if blk == 0 else f"R{blk * 500 + base:06d}"
        valid = ensure_reference(col, f)
        stream, labels, truth = inject(ev, rate, 7, valid)
        for name in ["A_baseline", "B_native", "C_impute"]:
            times = []
            for _ in range(reps):
                el, out = APPROACHES[name](stream)
                times.append(len(stream) / el)
            client.admin.command("fsync")
            stats = db.command("collstats", "readings")
            rows.append({"approach": name, "factor": f, "events": len(stream), "stored": db["readings"].count_documents({}),
                         "eps_mean": st.mean(times), "eps_sd": st.stdev(times) if reps > 1 else 0,
                         "storage_bytes": stats["storageSize"], "data_bytes": stats["size"],
                         "index_bytes": stats["totalIndexSize"]})
            print(rows[-1], flush=True)
    json.dump(rows, open(os.path.join(OUT, "scale_runs.json"), "w"), indent=1)
    ensure_reference(col)
    return rows


if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    if which in ("quality", "all"): run_quality()
    if which in ("scale", "all"): run_scale()
