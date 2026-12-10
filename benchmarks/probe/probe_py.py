import calendar
import re
import resource
import sys
import time
from array import array
from collections import Counter, defaultdict
from datetime import datetime

MON = {m: i for i, m in enumerate(["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug",
                                     "Sep", "Oct", "Nov", "Dec"], 1)}
CLF = re.compile(r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+)[^"]*" (\d{3}) (\S+)')
GAP = 1800


def parse(line):
    parts = line.split('"')
    if len(parts) < 3:
        return None
    prefix, req, tail = parts[0], parts[1], parts[2]
    pre_tok = prefix.split(" ")
    host = pre_tok[0]
    b = prefix.find("[")
    if b == -1:
        return None
    req_tok = req.split(" ")
    if len(req_tok) < 2 or not req_tok[1]:
        return None
    tail_tok = tail.strip().split(" ")
    status = tail_tok[0] if tail_tok else ""
    br = tail_tok[1] if len(tail_tok) > 1 else "0"
    nbytes = int(br) if br.isdigit() else 0
    return host, prefix, b, req_tok[0], req_tok[1], status, nbytes


day_cache = {}


def epoch_fast(prefix, b):
    d = prefix[b + 1:b + 12]
    base = day_cache.get(d)
    if base is None:
        base = calendar.timegm((int(d[7:11]), MON[d[3:6]], int(d[0:2]), 0, 0, 0))
        day_cache[d] = base
    tz = prefix[b + 22:b + 27]
    off = (int(tz[1:3]) * 3600 + int(tz[3:5]) * 60) * (1 if tz[0] == "-" else -1)
    return base + int(prefix[b + 13:b + 15]) * 3600 + int(prefix[b + 16:b + 18]) * 60 \
        + int(prefix[b + 19:b + 21]) + off


def run(variant, path):
    c = [Counter() for _ in range(5)]
    acc = 0
    n = 0
    per_host = defaultdict(list) if variant == "sess_list" else defaultdict(lambda: array("q"))
    t0 = time.perf_counter()
    with open(path, "r", encoding="latin-1") as fh:
        for line in fh:
            if variant == "loop":
                n += 1
                continue
            if variant == "regex":
                m = CLF.match(line)
                if not m:
                    continue
                host, ts, method, url, status, br = m.groups()
                nbytes = int(br) if br.isdigit() else 0
                hour = ts[12:14]
            else:
                p = parse(line)
                if p is None:
                    continue
                host, prefix, b, method, url, status, nbytes = p
                hour = prefix[b + 13:b + 15]
                if variant == "ts_strptime":
                    acc += int(datetime.strptime(prefix[b + 1:b + 27], "%d/%b/%Y:%H:%M:%S %z").timestamp())
                elif variant == "ts_fast":
                    acc += epoch_fast(prefix, b)
                elif variant in ("sess_list", "sess_array"):
                    per_host[host].append(epoch_fast(prefix, b))
            c[0][hour] += 1
            c[1][hour] += nbytes
            c[2][status] += 1
            c[3][url] += 1
            c[4][host] += 1
            n += 1
    sessions = 0
    if variant in ("sess_list", "sess_array"):
        for evs in per_host.values():
            s = sorted(evs)
            sessions += 1
            prev = s[0]
            for t in s[1:]:
                if t - prev > GAP:
                    sessions += 1
                prev = t
    el = time.perf_counter() - t0
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print("PY variant=%-11s rows=%d elapsed=%.2f rows_per_s=%.0f us_per_row=%.3f maxrss_mb=%.0f sessions=%d"
          % (variant, n, el, n / el, el / n * 1e6, rss, sessions), flush=True)


if __name__ == "__main__":
    run(sys.argv[1], sys.argv[2])
