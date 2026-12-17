"""Plot slot-relative arrival CDFs from one PULP node CSV per slot or run."""
import csv
import sys
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np

SLOT_MS = 12_000
DEADLINE_MS = 4_000
COLUMNS = {
    "Seed part arrivals": "Seed Part Arrival Times",
    "Sample reply arrivals": "Sample Arrival Times",
}


def slot_cdfs(path):
    counts = {label: np.zeros(SLOT_MS + 1, dtype=np.int64) for label in COLUMNS}
    with path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        for column in COLUMNS.values():
            if column not in (reader.fieldnames or []):
                raise ValueError(f"{path}: missing column {column}")
        for row in reader:
            for label, column in COLUMNS.items():
                values = row[column].strip().strip("[]")
                for value in values.split(";"):
                    if value.strip():
                        t = int(value)
                        if not 0 <= t <= SLOT_MS:
                            raise ValueError(f"{path}: expected slot-relative ms, got {t}")
                        counts[label][t] += 1
    for label, bins in counts.items():
        if bins.sum() == 0:
            raise ValueError(f"{path}: no recorded {label.lower()}")
    return {label: bins.cumsum() / bins.sum() for label, bins in counts.items()}


def main(paths):
    curves = [slot_cdfs(path) for path in paths]
    time = np.arange(SLOT_MS + 1)
    fig, ax = plt.subplots(figsize=(11, 5.5), constrained_layout=True)
    for label in COLUMNS:
        median = np.median([curve[label] for curve in curves], axis=0)
        ax.step(time, median, where="post", linewidth=2, label=label)
    ax.axvline(DEADLINE_MS, color="red", linestyle=":", linewidth=2,
               label="Deadline 4000 ms")
    title = "PULP seed and sample arrivals"
    if len(paths) > 1:
        title += f" (median across {len(paths)} files)"
    ax.set(title=title, xlabel="Time since block proposal (ms)",
           ylabel="CDF of recorded arrivals", xlim=(0, SLOT_MS), ylim=(0, 1.05))
    ax.grid(alpha=0.35)
    ax.legend(loc="lower right")
    output = paths[0].with_name(paths[0].stem + "_seed_vs_sample.png")
    fig.savefig(output, dpi=200)
    print(output)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("Usage: python plot_pulp_cdf.py pulp-nodes.csv [another-slot.csv ...]")
    main([Path(arg) for arg in sys.argv[1:]])
