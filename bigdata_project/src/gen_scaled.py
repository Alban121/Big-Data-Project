"""
Build a bigger copy of the bronze CSV to answer "what if the dataset were N times larger?".

Each copy of the file gets a suffix on id_mutation, so the copies are new sales and not duplicates.
The medians per municipality must stay the same as with the real file (each copy has the same
distribution), only the counts are multiplied: this is a simple check that the result is still right.

Usage: python gen_scaled.py data/dvf_2024_23.csv data/dvf_x100.csv 100
"""
import csv
import sys

src, dst, factor = sys.argv[1], sys.argv[2], int(sys.argv[3])

with open(src, newline="", encoding="utf-8") as f:
    reader = csv.reader(f)
    header = next(reader)
    rows = list(reader)

i = header.index("id_mutation")
with open(dst, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(header)
    for k in range(factor):
        for r in rows:
            r2 = list(r)
            r2[i] = f"{r[i]}-{k}"
            w.writerow(r2)

print(f"{dst}: {factor} x {len(rows)} = {factor * len(rows)} rows")
