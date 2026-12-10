#!/usr/bin/env python3
"""
Compare the 7 session_analytics outputs of the Python baseline and a Spark run.

    compare_outputs.py <python_dir> <spark_dir>

python_dir holds <name>.csv; spark_dir holds <name>/part-*.csv. Header and every row must match exactly,
in written order (CSV-parsed, so line-terminator and quoting differences don't matter). Exit 1 on mismatch.
"""
import csv
import glob
import os
import sys

NAMES = ["hourly_dow", "filetype_status", "sessions_per_day", "session_duration_hist",
         "pages_hist", "top_sessions_by_bytes", "totals"]


def read(path):
    with open(path, newline="", encoding="utf-8", errors="replace") as fh:
        return list(csv.reader(fh))


def main():
    py_dir, sp_dir = sys.argv[1], sys.argv[2]
    bad = 0
    for name in NAMES:
        p = os.path.join(py_dir, name + ".csv")
        parts = sorted(glob.glob(os.path.join(sp_dir, name, "part-*.csv")))
        if not os.path.exists(p) or not parts:
            print("MISSING  %s (python=%s, spark parts=%d)" % (name, os.path.exists(p), len(parts)))
            bad += 1
            continue
        a = read(p)
        b = [r for part in parts for r in read(part)]
        if a == b:
            print("OK       %-24s %d rows" % (name, len(a) - 1))
            continue
        bad += 1
        print("MISMATCH %-24s python=%d rows, spark=%d rows" % (name, len(a), len(b)))
        shown = 0
        for i in range(max(len(a), len(b))):
            ra = a[i] if i < len(a) else None
            rb = b[i] if i < len(b) else None
            if ra != rb:
                print("   row %d: python=%s spark=%s" % (i, ra, rb))
                shown += 1
                if shown == 5:
                    break
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
