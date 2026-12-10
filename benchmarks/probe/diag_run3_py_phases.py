"""
E7 - sequential pure-Python baseline for the session_analytics workload (Set 2, Phase 9b).

Spec: Phase 9b plan, section 3. Must produce byte-identical outputs to
coding/benchmarks/spark_job/bench_session_analytics.py (checked by harness/compare_outputs.py).

Per line: split-based parse (no regex), timestamp -> epoch (hand-optimised: per-day cache + integer
slicing; --ts-parser strptime is the slow "idiomatic Python" side measurement only), derived columns
(dow, hour, file_type, status_class), then per-host sessionisation (30 min gap) after the pass.
Timing span = open + read + parse + aggregate + sessionise + write (process start-up excluded).

    python3 sequential_session_analytics.py --dataset 1x --runs 5 --warmup 1 \
        --results-csv .../benchmarks/results/E7.csv
"""
import argparse
import calendar
import csv
import heapq
import os
import shutil
import time
from array import array
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta

DATASETS = "/shared/datasets"
OUT_ROOT = "/shared/results/_bench/out"
GAP = 1800
MON = {m: i for i, m in enumerate(
    ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"], 1)}
HTML = {"html", "htm"}
IMAGE = {"gif", "jpg", "jpeg", "xbm", "png", "bmp"}
MEDIA = {"mpg", "mpeg", "wav", "au", "avi", "mov", "qt"}
DOC = {"txt", "pdf", "ps", "doc"}
DUR_LABELS = {1: "0", 2: "1-60", 3: "61-300", 4: "301-1800", 5: "1801+"}
PAGE_LABELS = {1: "1", 2: "2-5", 3: "6-20", 4: "21-100", 5: "101+"}


def dur_bucket(d):
    return 1 if d == 0 else 2 if d <= 60 else 3 if d <= 300 else 4 if d <= 1800 else 5


def page_bucket(p):
    return 1 if p == 1 else 2 if p <= 5 else 3 if p <= 20 else 4 if p <= 100 else 5


def file_type(url):
    path = url.split("?", 1)[0]
    seg = path.rsplit("/", 1)[-1]
    ext = seg.rsplit(".", 1)[1].lower() if "." in seg else ""
    if ext in HTML:
        return "html"
    if ext in IMAGE:
        return "image"
    if ext in MEDIA:
        return "media"
    if ext in DOC:
        return "doc"
    if ext == "" and path.endswith("/"):
        return "dir"
    return "other"


def run_once(path, out_dir, ts_parser):
    t0 = time.perf_counter()
    hourly = {}        # dow*24+hour -> [requests, bytes]
    ft_status = Counter()
    per_host = defaultdict(lambda: array("q"))
    day_cache = {}     # "dd/Mon/yyyy" -> (utc midnight of that local date as epoch, dow)
    tz_cache = {}
    total = 0
    strptime = ts_parser == "strptime"
    with open(path, "r", encoding="latin-1") as fh:
        for line in fh:
            parts = line.split('"')
            if len(parts) < 3:
                continue
            prefix = parts[0]
            b = prefix.find("[")
            if b == -1:
                continue
            req_tok = parts[1].split(" ")
            if len(req_tok) < 2:
                continue
            url = req_tok[1]
            if not url:
                continue
            host = prefix.split(" ", 1)[0]
            tail_tok = parts[2].strip().split(" ")
            status = tail_tok[0]
            br = tail_tok[1] if len(tail_tok) > 1 else "0"
            nbytes = int(br) if br.isdigit() else 0
            ts = prefix[b + 1:b + 27]

            dkey = ts[:11]
            di = day_cache.get(dkey)
            if di is None:
                base = calendar.timegm((int(dkey[7:11]), MON[dkey[3:6]], int(dkey[0:2]), 0, 0, 0))
                dow = date(int(dkey[7:11]), MON[dkey[3:6]], int(dkey[0:2])).isoweekday() % 7 + 1
                di = day_cache[dkey] = (base, dow)
            base, dow = di
            hour = int(ts[12:14])
            if strptime:
                epoch = int(datetime.strptime(ts, "%d/%b/%Y:%H:%M:%S %z").timestamp())
            else:
                tz = ts[21:26]
                off = tz_cache.get(tz)
                if off is None:
                    off = (int(tz[1:3]) * 3600 + int(tz[3:5]) * 60) * (1 if tz[0] == "-" else -1)
                    tz_cache[tz] = off
                epoch = base + hour * 3600 + int(ts[15:17]) * 60 + int(ts[18:20]) + off

            hk = dow * 24 + hour
            h = hourly.get(hk)
            if h is None:
                hourly[hk] = [1, nbytes]
            else:
                h[0] += 1
                h[1] += nbytes
            ft_status[(file_type(url), status[:1] + "xx")] += 1
            if nbytes >= 4294967296:
                raise ValueError("bytes field does not fit the 32-bit pack")
            per_host[host].append((epoch << 32) | nbytes)
            total += 1

    sess_day = {}      # day string -> [sessions, pages, bytes]
    dur_hist = Counter()
    page_hist = Counter()
    top_all = []
    sessions = total_duration = total_pages = 0
    t_pass = time.perf_counter()
    sort_s = 0.0
    presorted = 0
    for host, arr in per_host.items():
        ts0 = time.perf_counter()
        s = sorted(arr)
        sort_s += time.perf_counter() - ts0
        v = s[0]
        start = end = v >> 32
        pages = 1
        sbytes = v & 0xFFFFFFFF
        for v in s[1:]:
            ep = v >> 32
            if ep - end > GAP:
                sessions += 1
                dd = start // 86400
                dkey = date(1970, 1, 1) + timedelta(days=dd)
                rec = sess_day.get(dkey)
                if rec is None:
                    sess_day[dkey] = [1, pages, sbytes]
                else:
                    rec[0] += 1
                    rec[1] += pages
                    rec[2] += sbytes
                d = end - start
                dur_hist[dur_bucket(d)] += 1
                page_hist[page_bucket(pages)] += 1
                total_duration += d
                total_pages += pages
                top_all.append((-sbytes, host, start, pages))
                start = end = ep
                pages = 1
                sbytes = v & 0xFFFFFFFF
            else:
                end = ep
                pages += 1
                sbytes += v & 0xFFFFFFFF
        sessions += 1
        dd = start // 86400
        dkey = date(1970, 1, 1) + timedelta(days=dd)
        rec = sess_day.get(dkey)
        if rec is None:
            sess_day[dkey] = [1, pages, sbytes]
        else:
            rec[0] += 1
            rec[1] += pages
            rec[2] += sbytes
        d = end - start
        dur_hist[dur_bucket(d)] += 1
        page_hist[page_bucket(pages)] += 1
        total_duration += d
        total_pages += pages
        top_all.append((-sbytes, host, start, pages))

    top = heapq.nsmallest(20, top_all)
    t_sess = time.perf_counter()
    for arr in per_host.values():
        presorted += sum(1 for i in range(len(arr) - 1) if arr[i] > arr[i + 1])
    print("[phase] read+parse+aggregate pass %8.2f s" % (t_pass - t0), flush=True)
    print("[phase] sessionize (sort+scan)    %8.2f s  of which sorted() %.2f s; hosts=%d order-breaks(descents) in input=%d"
          % (t_sess - t_pass, sort_s, len(per_host), presorted), flush=True)

    os.makedirs(out_dir, exist_ok=True)

    def write(name, header, rows):
        with open(os.path.join(out_dir, name + ".csv"), "w", newline="") as fh:
            w = csv.writer(fh, lineterminator="\n")
            w.writerow(header)
            w.writerows(rows)

    write("hourly_dow", ["dow", "hour", "requests", "bytes"],
          [(k // 24, k % 24, v[0], v[1]) for k, v in sorted(hourly.items())])
    write("filetype_status", ["file_type", "status_class", "requests"],
          [(k[0], k[1], v) for k, v in sorted(ft_status.items())])
    write("sessions_per_day", ["day", "sessions", "pages", "bytes"],
          [(k.isoformat(), v[0], v[1], v[2]) for k, v in sorted(sess_day.items())])
    write("session_duration_hist", ["bucket_id", "bucket", "sessions"],
          [(k, DUR_LABELS[k], v) for k, v in sorted(dur_hist.items())])
    write("pages_hist", ["bucket_id", "bucket", "sessions"],
          [(k, PAGE_LABELS[k], v) for k, v in sorted(page_hist.items())])
    write("top_sessions_by_bytes", ["host", "start", "pages", "bytes"],
          [(h, st, pg, -nb) for nb, h, st, pg in top])
    write("totals", ["rows", "sessions", "total_duration", "total_pages"],
          [(total, sessions, total_duration, total_pages)])
    print("[phase] write 7 outputs (+presort check) %8.2f s" % (time.perf_counter() - t_sess), flush=True)
    return time.perf_counter() - t0, total


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=["1x", "2x", "4x", "8x", "16x", "32x"])
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--results-csv", required=True)
    ap.add_argument("--experiment", default="E7")
    ap.add_argument("--ts-parser", choices=["fast", "strptime"], default="fast")
    ap.add_argument("--keep-output", action="store_true")
    a = ap.parse_args()

    path = os.path.join(DATASETS, a.dataset + ".log")
    new = not os.path.exists(a.results_csv)
    with open(a.results_csv, "a", newline="") as fh:
        w = csv.writer(fh)
        if new:
            w.writerow(["experiment", "dataset", "run_idx", "elapsed_sec",
                        "status", "records", "timestamp"])
        for i in range(a.warmup + a.runs):
            warm = i < a.warmup
            idx = 0 if warm else i - a.warmup + 1
            out = os.path.join(OUT_ROOT, "%s_%s_%d" % (a.experiment, a.dataset, idx))
            el, n = run_once(path, out, a.ts_parser)
            w.writerow([a.experiment, a.dataset, idx, "%.3f" % el,
                        "warmup" if warm else "ok", n,
                        time.strftime("%Y-%m-%dT%H:%M:%S")])
            fh.flush()
            print("%s %s run=%d elapsed=%.2fs rows=%d" % (a.experiment, a.dataset, idx, el, n), flush=True)
            if not a.keep_output:
                shutil.rmtree(out, ignore_errors=True)


if __name__ == "__main__":
    main()
