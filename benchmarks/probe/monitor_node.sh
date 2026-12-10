#!/usr/bin/env bash
# Run 4: per-VM resource monitor (USE method), 1 s samples, ISO 24 h timestamps (VM clock = UTC).
#   monitor_node.sh start <dir>   -> mpstat (per vCPU: usr/sys/iowait/steal/idle), vmstat (run queue,
#                                    swap, memory), iostat -x (disk util/await), sar -n DEV (network)
#   monitor_node.sh stop
export LC_ALL=C S_TIME_FORMAT=ISO
case "${1:?start|stop}" in
  start)
    d=${2:?dir}; mkdir -p "$d"
    date -u +%FT%T > "$d/started_utc.txt"
    nohup mpstat -P ALL 1      > "$d/mpstat.txt" 2>&1 < /dev/null &
    nohup vmstat -t -w 1       > "$d/vmstat.txt" 2>&1 < /dev/null &
    nohup iostat -x -t 1       > "$d/iostat.txt" 2>&1 < /dev/null &
    nohup sar -n DEV 1         > "$d/sar_net.txt" 2>&1 < /dev/null &
    ;;
  stop)
    pkill -f "^mpstat -P ALL 1" ; pkill -f "^vmstat -t -w 1" ; pkill -f "^iostat -x -t 1" ; pkill -f "^sar -n DEV 1"
    true ;;
esac
