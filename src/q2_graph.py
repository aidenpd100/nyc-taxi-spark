r"""Q2 figure: year-over-year change in trips, into the congestion zone vs elsewhere.

Compares February-December 2025 with the same months of 2024 (January 2025 is the
transition month and is excluded).

usage: python src\plot_q2.py [path_to_q2_output]   (default: data/out/q2_all)
writes: report/figures/q2_yoy_trips.png
"""
import sys
from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

src = Path(sys.argv[1] if len(sys.argv) > 1 else "data/out/q2_all")
df = pd.read_parquet(src)
df["month"] = pd.to_datetime(df["month"])
df = df[df["month"].dt.month >= 2] 
df["year"] = df["month"].dt.year

t = (df.groupby(["service", "into_cbd", "year"])["trips"].sum()
       .unstack("year"))
t["change"] = (t[2025] / t[2024] - 1) * 100
print(t.round(2))

services = ["yellow", "fhvhv"]
names = {"yellow": "Yellow taxi", "fhvhv": "High-volume for-hire (HVFHV)"}
GROUPS = [(True, "Into the zone", "#1b6ca8"), (False, "Elsewhere", "#9aa5b1")]

fig, ax = plt.subplots(figsize=(8, 5))
w = 0.34
for j, (flag, label, color) in enumerate(GROUPS):
    xs, vals = [], []
    for i, s in enumerate(services):
        xs.append(i + (j - 0.5) * w)
        vals.append(t.loc[(s, flag), "change"])
    bars = ax.bar(xs, vals, width=w, color=color, label=label)
    for b, v in zip(bars, vals):
        ax.annotate(f"{v:+.1f}%", (b.get_x() + b.get_width() / 2, v),
                    xytext=(0, 4 if v >= 0 else -4), textcoords="offset points",
                    ha="center", va="bottom" if v >= 0 else "top",
                    fontsize=11, fontweight="bold")

ax.axhline(0, color="#333333", lw=1)
ax.set_xticks(range(len(services)))
ax.set_xticklabels([names[s] for s in services], fontsize=11)
ax.set_ylabel("Change in trips, Feb-Dec 2025 vs Feb-Dec 2024 (%)")
lo, hi = ax.get_ylim()
ax.set_ylim(min(lo, -3) - 4, max(hi, 3) + 3)
ax.legend(frameon=False, loc="upper right")
ax.spines[["top", "right"]].set_visible(False)
ax.grid(axis="y", color="#e5e5e5", lw=0.8)
ax.set_axisbelow(True)

out = Path("report/figures"); out.mkdir(parents=True, exist_ok=True)
fig.savefig(out / "q2_yoy_trips.png", dpi=200, bbox_inches="tight", facecolor="white")
print("wrote", out / "q2_yoy_trips.png")