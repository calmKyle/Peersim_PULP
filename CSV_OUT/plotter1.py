import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
from pathlib import Path

df = pd.read_csv("pulp_observer.csv")

# Build CDF for first sample arrival per node
def parse_first_time(series):
    times = []
    for x in series.dropna():
        toks = [t.strip() for t in str(x).split(";") if t.strip()!=""]
        if toks:
            try:
                vals = [int(t) for t in toks]
                times.append(min(vals))
            except ValueError:
                pass
    return np.array(times, dtype=int)

sample_first = parse_first_time(df["Sample Arrival Times"])
seed_first = parse_first_time(df["Seed Part Arrival Times"])

# Exclude nodes that have zero received in totals as well (safety)
sample_first = sample_first[df.loc[df["Sample Arrival Times"].notna(),"Total Sample Received"].values>0]
seed_first = seed_first[df.loc[df["Seed Part Arrival Times"].notna(),"Total Seed Parts Received"].values>0]

def cdf_data(arr):
    arr_sorted = np.sort(arr)
    y = np.arange(1, len(arr_sorted)+1)
    return arr_sorted, y

x_s, y_s = cdf_data(sample_first)
x_p, y_p = cdf_data(seed_first)

plt.figure(figsize=(10,5))
plt.plot(x_s, y_s, label="First Sample Arrival (nodes)")
plt.plot(x_p, y_p, label="First Seed-Part Arrival (nodes)")
plt.axvline(4000, linestyle="--", label="Threshold 4000 ms")
plt.xlabel("Time (ms)")
plt.ylabel("Cumulative nodes")
plt.title("CDF of first arrivals (exclude nodes with zero arrivals)")
plt.legend()
out = "cdf_first_arrivals.png"
plt.tight_layout()
plt.savefig(out)
plt.show()

