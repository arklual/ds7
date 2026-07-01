import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent
CSV = ROOT / "benchmarks" / "results.csv"
OUT = ROOT / "benchmarks" / "figures"
OUT.mkdir(parents=True, exist_ok=True)


def load():
    with open(CSV) as f:
        return list(csv.DictReader(f))


def by_part(rows, part):
    return [r for r in rows if r["part"] == part]


def style():
    plt.rcParams.update({
        "axes.grid": True,
        "grid.alpha": 0.3,
        "axes.titleweight": "bold",
        "font.size": 11,
    })


def plot_part_a(rows):
    a = sorted(by_part(rows, "A"), key=lambda r: -int(r["liveNodes"]))
    live = [int(r["liveNodes"]) for r in a]
    thr = [float(r["throughputOpsSec"]) for r in a]
    avg = [float(r["avgMs"]) for r in a]
    p95 = [float(r["p95Ms"]) for r in a]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.5))
    ax1.plot(live, thr, "o-", color="#1f77b4", linewidth=2, markersize=10)
    ax1.set_xlabel("Live nodes")
    ax1.set_ylabel("Throughput (put/s)")
    ax1.set_title("Throughput vs live nodes")
    ax1.set_xticks(live)
    for x, y in zip(live, thr):
        ax1.annotate(f"{y:.0f}", (x, y), textcoords="offset points", xytext=(0, 8), ha="center")

    ax2.plot(live, avg, "o-", label="avg", color="#2ca02c", linewidth=2, markersize=8)
    ax2.plot(live, p95, "s-", label="p95", color="#d62728", linewidth=2, markersize=8)
    ax2.set_xlabel("Live nodes")
    ax2.set_ylabel("Latency (ms)")
    ax2.set_title("Put latency vs live nodes")
    ax2.set_xticks(live)
    ax2.legend()

    fig.suptitle("Part A — Throughput / latency vs cluster size (100% put, threads=100)", fontsize=13)
    fig.tight_layout()
    fig.savefig(OUT / "part-a-throughput.png", dpi=120)
    plt.close(fig)


def plot_part_b(rows):
    groups = {}
    for r in by_part(rows, "B"):
        groups.setdefault(r["electionTimeoutMs"], []).append(float(r["failoverMs"]))
    labels = sorted(groups, key=lambda s: int(s.split("-")[0]))
    means = [sum(groups[l]) / len(groups[l]) for l in labels]

    fig, ax = plt.subplots(figsize=(8, 5))
    x = list(range(len(labels)))
    bars = ax.bar(x, means, color=["#2ca02c", "#d62728"][: len(x)], width=0.5, zorder=2)
    for i, l in enumerate(labels):  # individual runs as points
        ys = groups[l]
        ax.scatter([i] * len(ys), ys, color="black", zorder=3, s=30)
    ax.set_xticks(x)
    ax.set_xticklabels([f"{l} ms" for l in labels])
    ax.set_xlabel("Election timeout range")
    ax.set_ylabel("Failover time (ms)")
    ax.set_title("Part B — Failover time vs election timeout (mean of 3 runs + points)")
    for rect, v in zip(bars, means):
        ax.text(rect.get_x() + rect.get_width() / 2, v, f"mean {v:.0f} ms",
                ha="center", va="bottom", fontsize=11)
    fig.tight_layout()
    fig.savefig(OUT / "part-b-failover.png", dpi=120)
    plt.close(fig)


def plot_part_c(rows):
    c = by_part(rows, "C")
    order = {"on": 0, "off": 1}
    c = sorted(c, key=lambda r: order.get(r["fsync"], 9))
    labels = [f"fsync {r['fsync']}" for r in c]
    thr = [float(r["throughputOpsSec"]) for r in c]
    avg = [float(r["avgMs"]) for r in c]
    p95 = [float(r["p95Ms"]) for r in c]
    p99 = [float(r["p99Ms"]) for r in c]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.5))
    colors = ["#d62728", "#2ca02c"]
    ax1.bar(labels, thr, color=colors[: len(labels)], width=0.5)
    ax1.set_ylabel("Throughput (put/s)")
    ax1.set_title("Throughput: fsync on vs off")
    for i, t in enumerate(thr):
        ax1.text(i, t, f"{t:.0f}", ha="center", va="bottom", fontsize=10)

    x = list(range(len(labels)))
    width = 0.27
    ax2.bar([i - width for i in x], avg, width, label="avg", color="#1f77b4")
    ax2.bar(x, p95, width, label="p95", color="#ff7f0e")
    ax2.bar([i + width for i in x], p99, width, label="p99", color="#d62728")
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.set_ylabel("Latency (ms)")
    ax2.set_title("Put latency: fsync on vs off")
    ax2.legend()

    fig.suptitle("Part C — Cost of durability (fsync force() per write)", fontsize=13)
    fig.tight_layout()
    fig.savefig(OUT / "part-c-fsync.png", dpi=120)
    plt.close(fig)


def main():
    rows = load()
    style()
    plot_part_a(rows)
    plot_part_b(rows)
    plot_part_c(rows)
    print(f"Wrote {len(list(OUT.glob('*.png')))} figures to {OUT}")


if __name__ == "__main__":
    main()
