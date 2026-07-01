"""
Raft KV Benchmark Plots
Generates 4 charts from benchmarks/results.csv
"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import numpy as np

# ── colours ──────────────────────────────────────────────────────────────────
C_BLUE   = "#2563EB"
C_GREEN  = "#16A34A"
C_ORANGE = "#EA580C"
C_RED    = "#DC2626"
C_GRAY   = "#6B7280"
BG       = "#F8FAFC"

plt.rcParams.update({
    "figure.facecolor": BG,
    "axes.facecolor":   BG,
    "axes.grid":        True,
    "grid.alpha":       0.4,
    "grid.linestyle":   "--",
    "font.family":      "DejaVu Sans",
    "axes.spines.top":  False,
    "axes.spines.right":False,
})


# ═══════════════════════════════════════════════════════════════════════════
# PART A — Throughput vs live-node count
# ═══════════════════════════════════════════════════════════════════════════
fig, axes = plt.subplots(1, 2, figsize=(13, 5))
fig.suptitle("Part A — Throughput & Latency vs Live-Node Count\n"
             "(threads=100, totalOps=10 000, fsync=on)", fontsize=13, fontweight="bold")

nodes   = [3, 4, 5]
thr     = [66.7, 70.8, 49.1]
p50     = [609,  323,  320]
p95     = [2586, 1093, 3722]
p99     = [20196,30462,30547]

colors_a = [C_GREEN, C_ORANGE, C_BLUE]
labels_a = ["3 live", "4 live", "5 live"]

ax = axes[0]
bars = ax.bar(labels_a, thr, color=colors_a, width=0.5, zorder=3)
for b, v in zip(bars, thr):
    ax.text(b.get_x() + b.get_width()/2, v + 0.8, f"{v}", ha="center",
            fontsize=11, fontweight="bold")
ax.set_title("Throughput (ops/s)", fontsize=11)
ax.set_ylabel("ops/s")
ax.set_ylim(0, 90)

ax = axes[1]
x = np.arange(3)
w = 0.22
ax.bar(x - w, p50,  width=w, label="p50",  color=C_BLUE,   zorder=3)
ax.bar(x,     p95,  width=w, label="p95",  color=C_ORANGE, zorder=3)
ax.bar(x + w, p99,  width=w, label="p99",  color=C_RED,    zorder=3, alpha=0.7)
ax.set_xticks(x)
ax.set_xticklabels(labels_a)
ax.set_title("Latency percentiles (ms)", fontsize=11)
ax.set_ylabel("ms")
ax.legend(loc="upper right")

plt.tight_layout()
plt.savefig("benchmarks/part_a.png", dpi=140, bbox_inches="tight")
plt.close()
print("Saved benchmarks/part_a.png")


# ═══════════════════════════════════════════════════════════════════════════
# PART B — Failover time vs election timeout
# ═══════════════════════════════════════════════════════════════════════════
fig, ax = plt.subplots(figsize=(7, 5))
fig.suptitle("Part B — Failover Time vs Election Timeout\n"
             "(avg of 3 runs, 5 nodes, fsync=on)", fontsize=13, fontweight="bold")

labels_b = ["150–300 ms\nelection timeout", "500–1000 ms\nelection timeout"]
failover  = [333, 654]

bars = ax.bar(labels_b, failover, color=[C_BLUE, C_ORANGE], width=0.4, zorder=3)
for b, v in zip(bars, failover):
    ax.text(b.get_x() + b.get_width()/2, v + 8, f"{v} ms",
            ha="center", fontsize=12, fontweight="bold")

ax.set_ylabel("Failover time (ms)")
ax.set_ylim(0, 800)

# reference lines
ax.axhline(300,  color=C_BLUE,   linestyle=":", alpha=0.7, label="max 150-300 timeout")
ax.axhline(1000, color=C_ORANGE, linestyle=":", alpha=0.7, label="max 500-1000 timeout")
ax.legend(fontsize=9)

ax.set_title("Lower = faster recovery after leader failure", fontsize=10, color=C_GRAY)

plt.tight_layout()
plt.savefig("benchmarks/part_b.png", dpi=140, bbox_inches="tight")
plt.close()
print("Saved benchmarks/part_b.png")


# ═══════════════════════════════════════════════════════════════════════════
# PART C — fsync=on vs fsync=off
# ═══════════════════════════════════════════════════════════════════════════
fig, axes = plt.subplots(1, 2, figsize=(13, 5))
fig.suptitle("Part C — Durability Cost: fsync=on vs fsync=off\n"
             "(threads=100, totalOps=10 000, 5 nodes)", fontsize=13, fontweight="bold")

labels_c    = ["fsync=on", "fsync=off"]
thr_c       = [57.7, 60.6]
latencies_c = {
    "p50":  [115,  42],
    "p95":  [1011, 3514],
    "p99":  [31352, 23920],
}
colors_c = [C_BLUE, C_GREEN]

ax = axes[0]
bars = ax.bar(labels_c, thr_c, color=colors_c, width=0.4, zorder=3)
for b, v in zip(bars, thr_c):
    ax.text(b.get_x() + b.get_width()/2, v + 0.5, f"{v}", ha="center",
            fontsize=12, fontweight="bold")
ax.set_title("Throughput (ops/s)", fontsize=11)
ax.set_ylabel("ops/s")
ax.set_ylim(0, 80)
ratio = thr_c[1] / thr_c[0]
ax.text(0.98, 0.95, f"ratio: {ratio:.1f}×",
        transform=ax.transAxes, ha="right", va="top",
        fontsize=10, color=C_GRAY)

ax = axes[1]
x = np.arange(2)
w = 0.22
ax.bar(x - w, latencies_c["p50"], width=w, label="p50",  color=C_BLUE,   zorder=3)
ax.bar(x,     latencies_c["p95"], width=w, label="p95",  color=C_ORANGE, zorder=3)
ax.bar(x + w, latencies_c["p99"], width=w, label="p99",  color=C_RED,    zorder=3, alpha=0.7)
ax.set_xticks(x)
ax.set_xticklabels(labels_c)
ax.set_title("Latency percentiles (ms)", fontsize=11)
ax.set_ylabel("ms (log scale)")
ax.set_yscale("log")
ax.legend(loc="upper right")

# annotate p50
for i, v in enumerate(latencies_c["p50"]):
    ax.text(i - w, v * 1.3, f"{v}ms", ha="center", fontsize=9, color=C_BLUE, fontweight="bold")

plt.tight_layout()
plt.savefig("benchmarks/part_c.png", dpi=140, bbox_inches="tight")
plt.close()
print("Saved benchmarks/part_c.png")


# ═══════════════════════════════════════════════════════════════════════════
# COMBINED SUMMARY — all 3 parts on one figure
# ═══════════════════════════════════════════════════════════════════════════
fig, axes = plt.subplots(1, 3, figsize=(18, 5))
fig.suptitle("Raft KV Store — Benchmark Summary  (threads=100, totalOps=10 000)",
             fontsize=14, fontweight="bold")

# A — throughput
ax = axes[0]
bars = ax.bar(labels_a, thr, color=colors_a, width=0.5, zorder=3)
for b, v in zip(bars, thr):
    ax.text(b.get_x() + b.get_width()/2, v + 0.5, f"{v}", ha="center", fontsize=10, fontweight="bold")
ax.set_title("A: Throughput vs Live Nodes\n(fsync=on)", fontsize=10)
ax.set_ylabel("ops/s"); ax.set_ylim(0, 90)

# B — failover
ax = axes[1]
bars = ax.bar(["150–300 ms", "500–1000 ms"], failover, color=[C_BLUE, C_ORANGE], width=0.4, zorder=3)
for b, v in zip(bars, failover):
    ax.text(b.get_x() + b.get_width()/2, v + 5, f"{v} ms", ha="center", fontsize=10, fontweight="bold")
ax.set_title("B: Failover Time vs Election Timeout\n(avg of 3 kills)", fontsize=10)
ax.set_ylabel("ms"); ax.set_ylim(0, 800)
ax.set_xlabel("Election timeout range")

# C — p50 latency fsync
ax = axes[2]
bars = ax.bar(labels_c, latencies_c["p50"], color=colors_c, width=0.4, zorder=3)
for b, v in zip(bars, latencies_c["p50"]):
    ax.text(b.get_x() + b.get_width()/2, v + 1, f"{v} ms", ha="center", fontsize=10, fontweight="bold")
ax.set_title("C: p50 Latency — fsync Cost\n(5 nodes)", fontsize=10)
ax.set_ylabel("p50 latency (ms)"); ax.set_ylim(0, 170)

patch_ratio = mpatches.Patch(color="none",
    label=f"p50 ratio: {latencies_c['p50'][0]/latencies_c['p50'][1]:.1f}× slower with fsync")
ax.legend(handles=[patch_ratio], fontsize=9, loc="upper right")

plt.tight_layout()
plt.savefig("benchmarks/summary.png", dpi=140, bbox_inches="tight")
plt.close()
print("Saved benchmarks/summary.png")

print("\nAll charts generated successfully.")
