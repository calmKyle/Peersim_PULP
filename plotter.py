#!/usr/bin/env python3
"""
build_cdf.py -- empirical CDFs of seed / sample arrival times from the node CSV.

Usage:  python build_cdf.py node_stats.csv [out_prefix]

Outputs:
  <prefix>_cdf.png     2 stacked step-CDF plots (seed, sample)
  <prefix>_cdf.csv     every CDF point (machine readable)
  <prefix>_summary.txt per-node first/last table + aggregate stats
"""
import csv, sys, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

csv.field_size_limit(10**9)

DEADLINE_BATCH_MS = 4000.0    # 1 batch  = 4 s
DEADLINE_MAX_MS   = 12000.0   # max slot window = 12 s

# candidate column names, first non-empty one wins
SEED_CANDS   = ["Seed Arrival Times", "Seed Part Arrival Times", "Seed Arrival"]
SAMPLE_CANDS = ["Sample Arrival Times", "Sample Arrival"]


def parse_list(raw):
    """'1;2; 3;4' or '[]' or '' -> [1.0,2.0,3.0,4.0]  (ms floats)"""
    if raw is None:
        return []
    raw = raw.strip()
    if not raw or raw in ("[]", "{}", "nan", "None", "null"):
        return []
    out = []
    for tok in raw.split(";"):          # ';' is the list separator inside the field
        tok = tok.strip()
        if not tok:
            continue
        try:
            out.append(float(tok))
        except ValueError:
            pass
    return out


def pick_col(fieldnames, candidates):
    for c in candidates:
        if c in fieldnames:
            return c
    return None


def ecdf(values):
    """return (x_sorted, y) empirical CDF points, y = i/n"""
    v = sorted(values)
    n = len(v)
    if n == 0:
        return [], []
    xs = [t / 1000.0 for t in v]              # ms -> seconds for the plot
    ys = [(i + 1) / n for i in range(n)]
    return xs, ys


def pct_under(values, thr):
    if not values:
        return float("nan")
    return 100.0 * sum(1 for t in values if t <= thr) / len(values)


def stats(values):
    if not values:
        return None
    v = sorted(values)
    n = len(v)
    return {
        "n": n, "min": v[0], "max": v[-1],
        "median": v[n // 2] if n % 2 else 0.5 * (v[n // 2 - 1] + v[n // 2]),
        "p95": v[min(n - 1, int(math.ceil(0.95 * n)) - 1)],
        "pct_4s": pct_under(v, DEADLINE_BATCH_MS),
        "pct_12s": pct_under(v, DEADLINE_MAX_MS),
    }

import math


def main():
    if len(sys.argv) < 2:
        print(__doc__); sys.exit(1)
    path = sys.argv[1]
    prefix = sys.argv[2] if len(sys.argv) > 2 else os.path.splitext(path)[0]


    seed_first, seed_last, samp_first, samp_last = [], [], [], []
    rows = []

    with open(path, newline="", encoding="utf-8-sig") as f:
        rdr = csv.DictReader(f)
        fields = rdr.fieldnames or []
        seed_col   = pick_col(fields, SEED_CANDS)
        sample_col = pick_col(fields, SAMPLE_CANDS)
        if sample_col is None:
            sys.exit("No sample-arrival column found. Header was: %s" % fields)

        for r in rdr:
            node = (r.get("Node ID") or r.get("node") or "").strip()

            s = parse_list(r.get(seed_col))   if seed_col   else []
            p = parse_list(r.get(sample_col)) if sample_col else []

            if s:
                seed_first.append(min(s)); seed_last.append(max(s))
            if p:
                samp_first.append(min(p)); samp_last.append(max(p))

            rows.append({
                "node": node,
                "seed_first_ms": min(s) if s else "", "seed_last_ms": max(s) if s else "",
                "sample_first_ms": min(p) if p else "", "sample_last_ms": max(p) if p else "",
                "reconstructed_ms": r.get("reconstructed_ms", ""),
                "distinct_samples_complete_ms": r.get("distinct_samples_complete_ms", ""),
            })

    series = [
        ("Seed  - first arrival per node", seed_first,  "C0"),
        ("Seed  - last  arrival per node", seed_last,   "C1"),
        ("Sample- first arrival per node", samp_first,  "C2"),
        ("Sample- last  arrival per node", samp_last,   "C3"),
    ]

    # ---------------- plot ----------------
    fig, axes = plt.subplots(2, 1, figsize=(9, 8), sharex=True)
    all_pts = []

    for ax, (title, data, color) in zip(axes, series):
        xs, ys = ecdf(data)
        ax.step(xs, ys, where="post", color=color, lw=1.8,
                label=f"{title}  (n={len(xs)})")
        ax.axvline(DEADLINE_BATCH_MS / 1000.0, color="red",    ls="--", lw=1.2,
                   label="4 s batch deadline")
        ax.axvline(DEADLINE_MAX_MS / 1000.0,   color="black",  ls=":",  lw=1.2,
                   label="12 s max deadline")
        ax.set_title(title)
        ax.set_ylabel("CDF  F(t) = fraction of nodes")
        ax.set_ylim(0, 1.02)
        ax.grid(alpha=0.3)
        ax.legend(loc="upper left", fontsize=8)
        for x, y in zip(xs, ys):
            all_pts.append((title, x, y))

    axes[1].set_xlabel("time (s, ms/1000)")
    fig.suptitle("Empirical CDF of seed / sample arrival times (Ethereum consensus deadlines)")
    fig.tight_layout()
    fig.savefig(prefix + "_cdf.png", dpi=150)

    # ---------------- machine readable CDF ----------------
    with open(prefix + "_cdf.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["series", "t_seconds", "F_t"])
        w.writerows(all_pts)

    # ---------------- per-node table + summary ----------------
    with open(prefix + "_summary.txt", "w") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()) if rows else ["empty"])
        w.writeheader(); w.writerows(rows)
        f.write("\n# aggregate stats (ms)\n")
        for title, data, _ in series:
            st = stats(data)
            if st:
                f.write(f"{title}: n={st['n']} min={st['min']:.0f} median={st['median']:.0f} "
                        f"p95={st['p95']:.0f} max={st['max']:.0f} "
                        f"%<=4s={st['pct_4s']:.1f}% %<=12s={st['pct_12s']:.1f}%\n")
            else:
                f.write(f"{title}: no data (column empty in this file)\n")

    print("wrote:", prefix + "_cdf.png", prefix + "_cdf.csv", prefix + "_summary.txt")


if __name__ == "__main__":
    main()


    #!/usr/bin/env python3
"""
build_phase_cdf.py -- phase-aware CDFs: isolates the SAMPLING PHASE.
Keeps build_cdf.py untouched.

Usage: python3 build_phase_cdf.py node_stats.csv [out_prefix]
"""
import csv, sys, math, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

csv.field_size_limit(10**9)
BATCH_MS, MAX_MS = 4000.0, 12000.0


def parse_list(raw):
    if not raw: return []
    raw = raw.strip()
    if raw in ("", "[]", "{}", "nan", "None", "null"): return []
    out = []
    for t in raw.split(";"):
        t = t.strip()
        if t:
            try: out.append(float(t))
            except ValueError: pass
    return out


def pick(fields, cands):
    for c in cands:
        if c in fields: return c
    return None


def ecdf(vals):
    v = sorted(vals); n = len(v)
    if n == 0: return [], []
    return [t/1000.0 for t in v], [(i+1)/n for i in range(n)]


def num(row, key):
    try: return float(row.get(key, "") or "nan")
    except ValueError: return float("nan")


def main():
    if len(sys.argv) < 2:
        print(__doc__); sys.exit(1)
    path = sys.argv[1]
    prefix = sys.argv[2] if len(sys.argv) > 2 else os.path.splitext(path)[0]

    seed_first, seed_last, samp_first, samp_last = [], [], [], []
    durations, gaps, aligned = [], [], []
    cum_curves = []
    per_node = []

    with open(path, newline="", encoding="utf-8-sig") as f:
        rdr = csv.DictReader(f)
        fl = rdr.fieldnames or []
        seed_col   = pick(fl, ["Seed Arrival Times", "Seed Part Arrival Times"])
        sample_col = pick(fl, ["Sample Arrival Times", "Sample Arrival"])
        if sample_col is None:
            sys.exit("no Sample Arrival Times column; header=%s" % fl)

        for r in rdr:
            node = (r.get("Node ID") or r.get("node") or "").strip()
            s = parse_list(r.get(seed_col)) if seed_col else []
            p = sorted(parse_list(r.get(sample_col)))

            # fallbacks straight from the scalar columns
            smin = num(r, "Min Sample Arrival"); smax = num(r, "Max Sample Arrival")
            if not p:
                if not math.isnan(smin): p = [smin]
                if not math.isnan(smax) and smax != smin: p = p + [smax]
            if s:
                seed_first.append(min(s)); seed_last.append(max(s))
            if p:
                samp_first.append(min(p)); samp_last.append(max(p))
                dur = max(p) - min(p)
                durations.append(dur)
                aligned += [t - min(p) for t in p]
                gaps += [p[i+1] - p[i] for i in range(len(p)-1)]
                cum_curves.append((node, [(t - min(p))/1000.0 for t in p]))
            else:
                dur = float("nan")

            per_node.append({
                "node": node,
                "phase_start_ms": min(p) if p else "",
                "phase_end_ms": max(p) if p else "",
                "sampling_duration_ms": dur if p else "",
                "n_samples": len(p),
                "median_gap_ms": (sorted([p[i+1]-p[i] for i in range(len(p)-1)])[len(p)//2] if len(p) > 1 else ""),
                "by_deadline": r.get("by_deadline", ""),
                "distinct_samples_complete_ms": r.get("distinct_samples_complete_ms", ""),
            })

    panels = [
        ("Seed phase CDF (first / last)", [(seed_first, "seed first"), (seed_last, "seed last")]),
        ("Sample arrival CDF - absolute t (s)", [(samp_first, "first sample"), (samp_last, "last sample")]),
        ("SAMPLING PHASE duration CDF  (last-first)", [(durations, "duration per node")]),
        ("SAMPLING PHASE aligned CDF  (t - phase start)", [(aligned, "all samples, phase-relative")]),
    ]

    fig, axes = plt.subplots(4, 1, figsize=(9, 13))
    pts = []
    for ax, (title, curves) in zip(axes, panels):
        for data, lbl in curves:
            xs, ys = ecdf(data)
            ax.step(xs, ys, where="post", lw=1.8, label=f"{lbl} (n={len(xs)})")
            pts += [(title, lbl, x, y) for x, y in zip(xs, ys)]
        ax.axvline(BATCH_MS/1000.0, color="red", ls="--", lw=1.2, label="4 s batch")
        ax.axvline(MAX_MS/1000.0, color="black", ls=":", lw=1.2, label="12 s max")
        ax.set_title(title); ax.set_ylim(0, 1.02); ax.grid(alpha=0.3)
        ax.set_ylabel("CDF F(t)"); ax.legend(loc="upper left", fontsize=7)
    axes[-1].set_xlabel("time (s)")
    fig.suptitle("Phase CDFs: custody -> sampling phase (Ethereum 4 s batch / 12 s max)")
    fig.tight_layout()
    fig.savefig(prefix + "_phase_cdf.png", dpi=150)

    # cumulative samples-per-second curve (mean across nodes)
    if cum_curves:
        fig2, ax2 = plt.subplots(figsize=(9, 4))
        for node, xs in cum_curves:
            ys = [(i+1)/len(xs) for i in range(len(xs))]
            ax2.plot(xs, ys, lw=0.8, alpha=0.5)
        ax2.axvline(BATCH_MS/1000.0, color="red", ls="--", label="4 s batch")
        ax2.axvline(MAX_MS/1000.0, color="black", ls=":", label="12 s max")
        ax2.set_xlabel("time since phase start (s)"); ax2.set_ylabel("fraction of 73 samples received")
        ax2.set_title("Sampling phase progress (one curve per node)"); ax2.grid(alpha=0.3); ax2.legend()
        fig2.tight_layout(); fig2.savefig(prefix + "_sampling_progress.png", dpi=150)

    with open(prefix + "_phase_cdf.csv", "w", newline="") as f:
        w = csv.writer(f); w.writerow(["panel", "series", "t_seconds", "F_t"]); w.writerows(pts)
    with open(prefix + "_phase_summary.txt", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(per_node[0].keys())); w.writeheader(); w.writerows(per_node)
        for name, data in [("duration_ms", durations), ("gap_ms", gaps)]:
            v = sorted(data)
            if v:
                n = len(v)
                f.write(f"{name}: n={n} min={v[0]:.0f} median={v[n//2]:.0f} "
                        f"p95={v[min(n-1, int(math.ceil(0.95*n))-1)]:.0f} max={v[-1]:.0f} "
                        f"%<=4000ms={100.0*sum(1 for x in v if x<=4000)/n:.1f}%\n")
    print("wrote:", prefix + "_phase_cdf.png", prefix + "_sampling_progress.png",
          prefix + "_phase_cdf.csv", prefix + "_phase_summary.txt")


if __name__ == "__main__":
    main()

