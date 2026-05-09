"""
compare_metrics.py — Ray vs Spark benchmark visualization
"""

import json
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import numpy as np

# ─────────────────────────────────────────
# LOAD
# ─────────────────────────────────────────
with open("ray_metrics.json") as f:
    ray = json.load(f)
with open("spark_metrics.json") as f:
    spark = json.load(f)

ray_phases  = ray["phase_durations"]
spark_phases = spark["phase_durations"]
ray_snaps   = ray["snapshots"]
spark_snaps = spark["snapshots"]

PHASES = ["ingestion_sec", "cleaning_sec", "joining_sec", "transformation_sec", "writing_sec"]
LABELS = ["Ingest", "Clean", "Join", "Transform", "Write"]

ray_vals   = [ray_phases[p]   for p in PHASES]
spark_vals = [spark_phases[p] for p in PHASES]

snap_labels    = [s["stage"] for s in ray_snaps]
ray_cpu        = [s["cpu_utilization_pct"] for s in ray_snaps]
spark_cpu      = [s["cpu_utilization_pct"] for s in spark_snaps]
ray_mem        = [s["memory_used_gb"]      for s in ray_snaps]
spark_mem      = [s["memory_used_gb"]      for s in spark_snaps]
mem_cap        = ray_snaps[0]["memory_capacity_gb"]

# ─────────────────────────────────────────
# STYLE
# ─────────────────────────────────────────
C_RAY   = "#00C2FF"
C_SPARK = "#FF6B35"
C_BG    = "#0D0D0D"
C_PANEL = "#141414"
C_GRID  = "#222222"
C_TEXT  = "#E0E0E0"
C_SUB   = "#666666"

plt.rcParams.update({
    "figure.facecolor":  C_BG,
    "axes.facecolor":    C_PANEL,
    "axes.edgecolor":    C_GRID,
    "axes.labelcolor":   C_TEXT,
    "axes.titlecolor":   C_TEXT,
    "xtick.color":       C_SUB,
    "ytick.color":       C_SUB,
    "grid.color":        C_GRID,
    "grid.linewidth":    0.6,
    "text.color":        C_TEXT,
    "font.family":       "monospace",
    "font.size":         9,
})

fig = plt.figure(figsize=(16, 10), facecolor=C_BG)
fig.suptitle(
    "RAY  vs  SPARK  —  NYC Taxi Pipeline Benchmark",
    fontsize=16, fontweight="bold", color=C_TEXT, y=0.97,
    fontfamily="monospace"
)

gs = fig.add_gridspec(2, 3, hspace=0.45, wspace=0.35,
                      left=0.07, right=0.97, top=0.91, bottom=0.08)

ax1 = fig.add_subplot(gs[0, 0])
ax2 = fig.add_subplot(gs[0, 1])
ax3 = fig.add_subplot(gs[0, 2])
ax4 = fig.add_subplot(gs[1, 0])
ax5 = fig.add_subplot(gs[1, 1])
ax6 = fig.add_subplot(gs[1, 2])

x = np.arange(len(LABELS))
w = 0.35

# ── 1. Phase duration grouped bar ──────────────────────────────
ax1.bar(x - w/2, ray_vals,   w, color=C_RAY,   alpha=0.85, label="Ray")
ax1.bar(x + w/2, spark_vals, w, color=C_SPARK, alpha=0.85, label="Spark")
ax1.set_xticks(x); ax1.set_xticklabels(LABELS, fontsize=8)
ax1.set_ylabel("seconds"); ax1.set_title("Phase Duration")
ax1.yaxis.grid(True); ax1.set_axisbelow(True)
ax1.legend(fontsize=8)

# ── 2. Total elapsed horizontal bar ────────────────────────────
totals = [ray_phases["elapsed_sec"], spark_phases["elapsed_sec"]]
engines = ["Ray", "Spark"]
colors  = [C_RAY, C_SPARK]
bars = ax2.barh(engines, totals, color=colors, alpha=0.85, height=0.45)
for bar, val in zip(bars, totals):
    ax2.text(bar.get_width() + 8, bar.get_y() + bar.get_height()/2,
             f"{val:.1f}s", va="center", fontsize=9, color=C_TEXT)
ax2.set_xlabel("seconds"); ax2.set_title("Total Elapsed Time")
ax2.xaxis.grid(True); ax2.set_axisbelow(True)
ax2.set_xlim(0, max(totals) * 1.18)

# ── 3. Stacked phase breakdown (% of total) ─────────────────────
phase_colors = ["#4FC3F7","#29B6F6","#039BE5","#0277BD","#01579B"]
ray_pcts   = [v / ray_phases["elapsed_sec"]   * 100 for v in ray_vals]
spark_pcts = [v / spark_phases["elapsed_sec"] * 100 for v in spark_vals]
left_r = left_s = 0
for i, (lbl, rp, sp, pc) in enumerate(zip(LABELS, ray_pcts, spark_pcts, phase_colors)):
    ax3.barh(["Ray"],   [rp], left=left_r, color=pc, alpha=0.9)
    ax3.barh(["Spark"], [sp], left=left_s, color=pc, alpha=0.9)
    left_r += rp; left_s += sp
ax3.set_xlabel("% of total"); ax3.set_title("Phase Share (%)")
ax3.xaxis.grid(True); ax3.set_axisbelow(True)
patches = [mpatches.Patch(color=phase_colors[i], label=LABELS[i]) for i in range(len(LABELS))]
ax3.legend(handles=patches, fontsize=7, loc="lower right")

# ── 4. CPU utilization per stage ───────────────────────────────
xs = np.arange(len(snap_labels))
ax4.plot(xs, ray_cpu,   "o-", color=C_RAY,   lw=1.8, ms=5, label="Ray")
ax4.plot(xs, spark_cpu, "s-", color=C_SPARK, lw=1.8, ms=5, label="Spark")
ax4.set_xticks(xs)
ax4.set_xticklabels([s.replace("_", "\n") for s in snap_labels], fontsize=6.5)
ax4.set_ylabel("CPU %"); ax4.set_title("CPU Utilization per Stage")
ax4.yaxis.grid(True); ax4.set_axisbelow(True)
ax4.legend(fontsize=8)

# ── 5. Memory usage per stage ──────────────────────────────────
ax5.plot(xs, ray_mem,   "o-", color=C_RAY,   lw=1.8, ms=5, label="Ray")
ax5.plot(xs, spark_mem, "s-", color=C_SPARK, lw=1.8, ms=5, label="Spark")
ax5.axhline(mem_cap, color="#FF4444", lw=1, ls="--", alpha=0.6, label=f"Capacity {mem_cap}GB")
ax5.set_xticks(xs)
ax5.set_xticklabels([s.replace("_", "\n") for s in snap_labels], fontsize=6.5)
ax5.set_ylabel("GB"); ax5.set_title("Memory Usage per Stage")
ax5.yaxis.grid(True); ax5.set_axisbelow(True)
ax5.legend(fontsize=7)

# ── 6. Summary stats table ─────────────────────────────────────
ax6.axis("off")
rows = [
    ["Metric",               "Ray",                        "Spark"],
    ["Total time (s)",       f"{ray_phases['elapsed_sec']}", f"{spark_phases['elapsed_sec']}"],
    ["Ingest (s)",           f"{ray_phases['ingestion_sec']}", f"{spark_phases['ingestion_sec']}"],
    ["Clean (s)",            f"{ray_phases['cleaning_sec']}",  f"{spark_phases['cleaning_sec']}"],
    ["Join (s)",             f"{ray_phases['joining_sec']}",   f"{spark_phases['joining_sec']}"],
    ["Transform (s)",        f"{ray_phases['transformation_sec']}", f"{spark_phases['transformation_sec']}"],
    ["Write (s)",            f"{ray_phases['writing_sec']}",   f"{spark_phases['writing_sec']}"],
    ["Output rows",          f"{ray['output_row_count']:,}",   f"{spark['output_row_count']:,}"],
    ["Peak RAM (GB)",        f"{max(ray_mem):.2f}",            f"{max(spark_mem):.2f}"],
    ["Peak CPU (%)",         f"{max(ray_cpu)}",                f"{max(spark_cpu)}"],
]
tbl = ax6.table(cellText=rows[1:], colLabels=rows[0],
                loc="center", cellLoc="center")
tbl.auto_set_font_size(False)
tbl.set_fontsize(8)
tbl.scale(1, 1.38)
for (r, c), cell in tbl.get_celld().items():
    cell.set_edgecolor(C_GRID)
    if r == 0:
        cell.set_facecolor("#1A1A2E")
        cell.set_text_props(color=C_TEXT, fontweight="bold")
    elif c == 1:
        cell.set_facecolor("#001820")
        cell.set_text_props(color=C_RAY)
    elif c == 2:
        cell.set_facecolor("#1A0A00")
        cell.set_text_props(color=C_SPARK)
    else:
        cell.set_facecolor(C_PANEL)
        cell.set_text_props(color=C_SUB)
ax6.set_title("Summary", pad=8)

out = "ray_vs_spark_comparison.png"
plt.savefig(out, dpi=150, bbox_inches="tight", facecolor=C_BG)
print(f"Saved → {out}")
