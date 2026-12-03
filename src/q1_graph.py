r"""Q1 figure: driver pay per minute and trip volume by hour, one line per license.

usage: python src\plot_q1.py [path_to_q1_output]   (default: data/out/q1_fixed2_all)
writes: report/figures/q1_pay_by_hour.png
"""
import sys
from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

src = Path(sys.argv[1] if len(sys.argv) > 1 else "data/out/q1_fixed2_all")
df = pd.read_parquet(src).sort_values(["hvfhs_license_num", "hour"])

COLORS = {"HV0003": "#1b6ca8", "HV0005": "#d1731f"}
LABELS = {"HV0003": "HV0003", "HV0005": "HV0005"}

fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(9, 7), sharex=True,
                               gridspec_kw={"height_ratios": [3, 2], "hspace": 0.12})

for lic, g in df.groupby("hvfhs_license_num"):
    c = COLORS.get(lic, "#555555")
    ax1.plot(g["hour"], g["avg_pay_per_min"], color=c, lw=2.4, marker="o", ms=4)
    ax2.plot(g["hour"], g["trips"] / 1e6, color=c, lw=2.4, marker="o", ms=4)

    last = g.iloc[-1]
    ax1.annotate(LABELS.get(lic, lic), (last["hour"], last["avg_pay_per_min"]),
                 xytext=(6, 0), textcoords="offset points", color=c,
                 va="center", fontsize=10, fontweight="bold")
    ax2.annotate(LABELS.get(lic, lic), (last["hour"], last["trips"] / 1e6),
                 xytext=(6, 0), textcoords="offset points", color=c,
                 va="center", fontsize=10, fontweight="bold")

pooled = df.groupby("hour").apply(
    lambda g: (g["avg_pay_per_min"] * g["trips"]).sum() / g["trips"].sum(),
    include_groups=False)
hi, lo = int(pooled.idxmax()), int(pooled.idxmin())
ax1.set_ylim(0.88, 1.30)
tr = ax1.get_xaxis_transform()  
ax1.axvline(hi, color="#999999", lw=1, ls=":", zorder=0)
ax1.axvline(lo, color="#999999", lw=1, ls=":", zorder=0)

ax1.set_ylabel("Driver pay per minute ($)")
ax2.set_ylabel("Trips (millions, 24 months)")
ax2.set_xlabel("Pickup hour of day")
ax2.set_xticks(range(0, 24, 2))
ax2.set_xlim(-0.5, 25.5)

for ax in (ax1, ax2):
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", color="#e5e5e5", lw=0.8)
    ax.set_axisbelow(True)

out = Path("report/figures"); out.mkdir(parents=True, exist_ok=True)
fig.savefig(out / "q1_pay_by_hour.png", dpi=200, bbox_inches="tight", facecolor="white")
print("wrote", out / "q1_pay_by_hour.png")