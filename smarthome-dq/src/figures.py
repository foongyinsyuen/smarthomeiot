"""Generate report figures (300 dpi, sized for one IEEE column, 3.45 in)."""
import json, os, statistics as st
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

R = os.path.join(os.path.dirname(__file__), "..", "results")
F = os.path.join(os.path.dirname(__file__), "..", "figures"); os.makedirs(F, exist_ok=True)
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 7, "axes.titlesize": 7.5, "axes.labelsize": 7,
                     "xtick.labelsize": 6.5, "ytick.labelsize": 6.5, "legend.fontsize": 6.5,
                     "axes.spines.top": False, "axes.spines.right": False, "axes.edgecolor": "#666666",
                     "axes.linewidth": .6, "xtick.color": "#666666", "ytick.color": "#666666",
                     "axes.grid": True, "grid.color": "#e6e6e6", "grid.linewidth": .5, "axes.axisbelow": True,
                     "text.color": "#191919", "axes.labelcolor": "#191919"})
COL = {"A_baseline": "#257de0", "B_native": "#f47230", "C_strict": "#00b894", "C_impute": "#f2a600"}
MK = {"A_baseline": "o", "B_native": "s", "C_strict": "^", "C_impute": "D"}
LAB = {"A_baseline": "A: Baseline (no validation)", "B_native": "B: Native $jsonSchema + unique index",
       "C_strict": "C-strict: VCIL (quarantine)", "C_impute": "C-impute: VCIL (repair + impute)"}

rows = json.load(open(os.path.join(R, "quality_runs.json")))
g = defaultdict(list)
for r in rows: g[(r["approach"], r["rate"])].append(r)
rates = sorted({r["rate"] for r in rows})


def line_fig(metric, ylabel, fname, pct=True, ylim=None, note=None):
    fig, ax = plt.subplots(figsize=(3.45, 2.25))
    for a in COL:
        m = [st.mean(x[metric] for x in g[(a, r)]) * (100 if pct else 1) for r in rates]
        s = [st.stdev(x[metric] for x in g[(a, r)]) * (100 if pct else 1) for r in rates]
        ax.errorbar([r * 100 for r in rates], m, yerr=s, color=COL[a], marker=MK[a], ms=3.5, lw=1.4,
                    capsize=1.5, elinewidth=.6, label=LAB[a], mec="white", mew=.5)
    ax.set_xlabel("Injected fault rate (% of events)"); ax.set_ylabel(ylabel)
    ax.set_xticks([r * 100 for r in rates])
    if ylim: ax.set_ylim(*ylim)
    ax.legend(frameon=False, loc="best", handlelength=1.8)
    if note: ax.text(30, note[1], note[0], ha="right", va="bottom", fontsize=6, color="#444444")
    fig.tight_layout(pad=.3); fig.savefig(os.path.join(F, fname), dpi=300); plt.close(fig)


line_fig("invalid_stored_rate", "Invalid documents stored (%)", "fig3_invalid_stored.png", ylim=(-1, 30), note=("C-strict and C-impute overlap at 0%", 1.0))
line_fig("completeness", "Completeness of valid readings (%)", "fig4_completeness.png", ylim=(74, 101))

# per-fault-type detection, B vs C
qs = json.load(open(os.path.join(R, "quality_summary.json")))["per_type"]
types = sorted(qs["C_impute"], key=lambda t: qs["B_native"][t][0] / qs["B_native"][t][1])
nice = {"category_variant": "Category variant", "duplicate_conflict": "Conflicting duplicate", "duplicate_exact": "Exact duplicate",
        "energy_inconsistent": "Energy total mismatch", "missing_value": "Missing value", "orphan_room": "Orphan Room_ID",
        "out_of_range": "Out-of-range value", "ts_future": "Future timestamp", "ts_string": "Timestamp as text",
        "type_garbage": "Non-numeric text", "type_string_num": "Number as text"}
fig, ax = plt.subplots(figsize=(3.45, 2.6))
y = range(len(types)); h = .38
bv = [100 * qs["B_native"][t][0] / qs["B_native"][t][1] for t in types]
cv = [100 * qs["C_impute"][t][0] / qs["C_impute"][t][1] for t in types]
ax.barh([i + h / 2 + .02 for i in y], bv, h, color=COL["B_native"], label="B: Native")
ax.barh([i - h / 2 - .02 for i in y], cv, h, color=COL["C_strict"], label="C: VCIL (strict and impute)")
for i, v_ in zip(y, bv):
    if v_ < 50: ax.text(v_ + 1.5, i + h / 2 + .02, f"B: {v_:.0f}%", va="center", fontsize=5.5, color="#c0501f")
ax.set_yticks(list(y)); ax.set_yticklabels([nice[t] for t in types]); ax.set_xlim(0, 105)
ax.set_xlabel("Faulty events detected (%, all runs pooled)"); ax.grid(axis="y", visible=False)
ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(.45, 1.0), ncol=2)
fig.tight_layout(pad=.3); fig.savefig(os.path.join(F, "fig5_detection_by_type.png"), dpi=300); plt.close(fig)

# scalability
sc = json.load(open(os.path.join(R, "scale_runs.json")))
fig, ax = plt.subplots(figsize=(3.45, 2.2))
for a in ["A_baseline", "B_native", "C_impute"]:
    pts = sorted([x for x in sc if x["approach"] == a], key=lambda x: x["events"])
    ax.errorbar([p["events"] for p in pts], [p["eps_mean"] / 1000 for p in pts], yerr=[p["eps_sd"] / 1000 for p in pts],
                color=COL[a], marker=MK[a], ms=3.5, lw=1.4, capsize=1.5, elinewidth=.6, label=LAB[a].split(" (")[0] if a != "B_native" else "B: Native", mec="white", mew=.5)
ax.set_xscale("log"); ax.set_xlabel("Events ingested (log scale)"); ax.set_ylabel("Throughput (thousand events/s)")
ax.set_ylim(0, 110); ax.legend(frameon=False, loc="upper center", bbox_to_anchor=(.5, 1.13), ncol=3, handlelength=1.5)
fig.tight_layout(pad=.3); fig.savefig(os.path.join(F, "fig6_throughput.png"), dpi=300); plt.close(fig)

# schema design query latency at 10k readings
ds = [x for x in json.load(open(os.path.join(R, "audit_design_security.json")))["design"] if "query" in x and x["factor"] == 20]
qn = ["Q1 avg energy by room type", "Q2 one home's readings+energy", "Q3 kitchen readings in 10-day window"]
ql = ["Q1: avg energy\nby room type", "Q2: one home's\nreadings + energy", "Q3: kitchen readings,\n10-day window"]
mc = {"m1": ("#257de0", "M1: current model (no join indexes)"), "m1i": ("#f47230", "M1i: current model + join indexes"),
      "m2": ("#00b894", "M2: proposed embedded model")}
fig, ax = plt.subplots(figsize=(3.45, 2.3)); w = .26
for k, m in enumerate(["m1", "m1i", "m2"]):
    v = [next(x["median_ms"] for x in ds if x["model"] == m and x["query"] == q) for q in qn]
    xs = [i + (k - 1) * (w + .02) for i in range(3)]
    ax.bar(xs, v, w, color=mc[m][0], label=mc[m][1])
    for xx, vv in zip(xs, v):
        ax.text(xx, vv * 1.15, f"{vv:,.0f}" if vv >= 10 else f"{vv:.1f}", ha="center", va="bottom", fontsize=5.5, color="#444444")
ax.set_yscale("log"); ax.set_ylim(.1, 3e5); ax.set_ylabel("Median latency (ms, log scale)")
ax.set_xticks(range(3)); ax.set_xticklabels(ql); ax.grid(axis="x", visible=False)
ax.legend(frameon=False, loc="upper right", fontsize=5.8)
fig.tight_layout(pad=.3); fig.savefig(os.path.join(F, "fig7_query_latency.png"), dpi=300); plt.close(fig)
print("ok")

# simple summary at a 20% fault rate (one figure replacing the trend lines in Section V-F)
sm = json.load(open(os.path.join(R, "quality_summary.json")))["summary"]
mets = [("detection_rate", "Faults\ndetected"), ("invalid_stored_rate", "Invalid documents\nstored"),
        ("completeness", "Readings\ncomplete")]
short = {"A_baseline": "A: Baseline", "B_native": "B: Native", "C_strict": "C-strict: VCIL", "C_impute": "C-impute: VCIL"}
fig, ax = plt.subplots(figsize=(3.45, 2.35)); w = .2
for k, a in enumerate(COL):
    xs = [i + (k - 1.5) * (w + .01) for i in range(len(mets))]
    v = [100 * sm[f"{a}|0.2"][m][0] for m, _ in mets]
    e = [100 * sm[f"{a}|0.2"][m][1] for m, _ in mets]
    ax.bar(xs, v, w, yerr=e, color=COL[a], label=short[a], error_kw={"elinewidth": .6, "capsize": 1.2, "ecolor": "#555555"})
    for xx, vv, ee in zip(xs, v, e):
        ax.text(xx, vv + ee + 2, f"{vv:.0f}" if vv >= 99.5 or vv < 0.5 else f"{vv:.1f}", ha="center", va="bottom",
                fontsize=5.2, color="#444444")
ax.set_xticks(range(len(mets))); ax.set_xticklabels([l for _, l in mets]); ax.set_ylim(0, 118)
ax.set_yticks(range(0, 101, 20)); ax.set_ylabel("Percent (%)"); ax.grid(axis="x", visible=False)
ax.legend(frameon=False, loc="upper center", bbox_to_anchor=(.5, 1.16), ncol=4, fontsize=5.8, handlelength=1.2, columnspacing=.9)
fig.tight_layout(pad=.3); fig.savefig(os.path.join(F, "fig_summary20.png"), dpi=300); plt.close(fig)
print("summary ok")
