"""Truth-based and rule-based data-quality metrics for a populated `readings` collection."""
import math
from collections import Counter
from datetime import timezone
from pipeline import ROOMS, MOTION, SENSOR_NUM, ENERGY, EN_MAX, TS_MIN, TS_MAX

CMP_FIELDS = ["DateTime", "Temperature_C", "Humidity_%", "Light_Lux", "Motion_Sensor", "Room", "Room_ID"]


def _isnum(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def violations(d, valid_rooms):
    """Rule-based check of a stored document (independent of ground truth)."""
    v = []
    for f in ["Reading_ID", "DateTime", "Motion_Sensor", "Room", "Room_ID", "energy"] + list(SENSOR_NUM):
        if d.get(f) is None: v.append("incomplete")
    for f, (lo, hi) in SENSOR_NUM.items():
        x = d.get(f)
        if x is not None and (not _isnum(x) or not lo <= x <= hi): v.append("invalid_value")
    ts = d.get("DateTime")
    if ts is not None:
        if not hasattr(ts, "year"): v.append("invalid_timestamp")
        else:
            t = ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
            if not TS_MIN <= t <= TS_MAX: v.append("invalid_timestamp")
    if d.get("Room") is not None and d.get("Room") not in ROOMS: v.append("inconsistent_category")
    if d.get("Motion_Sensor") is not None and d.get("Motion_Sensor") not in MOTION: v.append("inconsistent_category")
    if d.get("Room_ID") is not None and d.get("Room_ID") not in valid_rooms: v.append("referential")
    e = d.get("energy") or {}
    comps = [e.get(k) for k in ENERGY]
    if not all(_isnum(c) and 0 <= c <= EN_MAX for c in comps): v.append("invalid_value")
    elif not _isnum(e.get("Total_Energy_kWh")) or abs(sum(comps) - e["Total_Energy_kWh"]) > 0.011: v.append("inconsistent_total")
    return sorted(set(v))


def _eq(a, b, f):
    if f == "DateTime":
        if not hasattr(a, "year"): return False
        a = a if a.tzinfo else a.replace(tzinfo=timezone.utc)
        return abs((a - b).total_seconds()) < 0.002
    if _isnum(a) and _isnum(b): return abs(a - b) < 1e-6
    return a == b


def score(stored, labels, outcomes, truth, valid_rooms, elapsed):
    n_truth = len(truth)
    faulty = [i for i, l in enumerate(labels) if l["fault"]]
    clean = [i for i, l in enumerate(labels) if not l["fault"]]
    handled = lambda o: o != "stored"
    det = sum(handled(outcomes[i]) for i in faulty) / max(1, len(faulty))
    fp = sum(outcomes[i] in ("rejected", "quarantined", "dropped") for i in clean) / max(1, len(clean))
    dups = [i for i in faulty if labels[i]["fault"].startswith("duplicate")]
    ids = Counter(d.get("Reading_ID") for d in stored)
    dup_extra = sum(c - 1 for c in ids.values() if c > 1)
    dup_removal = 1 - dup_extra / max(1, len(dups)) if dups else 1.0
    viol = [violations(d, valid_rooms) for d in stored]
    invalid_stored = sum(bool(v) for v in viol) + dup_extra
    # completeness: share of the true readings present once with every required field valid
    ok_ids = {d["Reading_ID"] for d, v in zip(stored, viol) if not v and d.get("Reading_ID") in truth}
    completeness = len(ok_ids) / n_truth
    # accuracy: share of stored field values equal to the ground truth
    tot = eq = exact = 0
    for d in stored:
        t = truth.get(d.get("Reading_ID"))
        if t is None: tot += len(CMP_FIELDS) + 4; continue
        flags = [_eq(d.get(f), t[f], f) for f in CMP_FIELDS]
        de, te = d.get("energy") or {}, t["energy"]
        flags += [_eq(de.get(k), te[k], k) for k in ENERGY + ["Total_Energy_kWh"]]
        tot += len(flags); eq += sum(flags); exact += all(flags)
    per_type = {}
    for i in faulty:
        f = labels[i]["fault"]; a = per_type.setdefault(f, [0, 0]); a[1] += 1; a[0] += handled(outcomes[i])
    return {
        "events": len(labels), "faulty": len(faulty), "stored_docs": len(stored),
        "detection_rate": det, "false_positive_rate": fp, "duplicate_removal_rate": dup_removal,
        "invalid_stored_rate": invalid_stored / max(1, len(stored)),
        "completeness": completeness, "accuracy": eq / max(1, tot),
        "exact_record_rate": exact / n_truth,
        "throughput_eps": len(labels) / elapsed, "elapsed_s": elapsed,
        "outcomes": dict(Counter(outcomes)), "per_type": per_type,
    }
