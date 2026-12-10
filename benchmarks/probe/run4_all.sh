#!/usr/bin/env bash
# Re-run all Run 4 tests under one laptop power configuration, into results/run4_monitoring/$TAG/.
#   TAG=extreme_mode bash probe/run4_all.sh
# Order: Step A (storage control) -> Step C (contention control) -> Step B (monitored 8x sweep) -> analysis.
set -u
TAG=${TAG:?set TAG}
cd "$(dirname "$0")/.." || exit 1
R=results/run4_monitoring/$TAG; mkdir -p "$R"
{
  echo "date: $(date)"
  powershell -NoProfile -Command "powercfg /getactivescheme; 'overlay: ' + (Get-ItemProperty 'HKLM:\SYSTEM\CurrentControlSet\Control\Power\User\PowerSchemes').ActiveOverlayAcPowerScheme; \$b=Get-CimInstance Win32_Battery; 'battery status ' + \$b.BatteryStatus + ' (2=AC), charge ' + \$b.EstimatedChargeRemaining + '%'"
  echo "idle laptop clock (% of 2.3 GHz base), 10 samples:"
  typeperf "\\Processor Information(_Total)\\% Processor Performance" -sc 10 2>/dev/null | sed -n 3,12p
} > "$R/host_config.txt" 2>&1

echo "[$(date +%T)] STEP A start"
bash probe/run_stepA_storage.sh > "$R/stepA_console.log" 2>&1
mkdir -p "$R/stepA_storage" && scp -q "k3s-master:/shared/results/_bench/stepA/*.csv" "$R/stepA_storage/"
mv "$R/stepA_console.log" "$R/stepA_storage/"

echo "[$(date +%T)] STEP C start"
TAG=$TAG bash probe/run4_contention.sh > "$R/stepC_run.log" 2>&1
mv "$R/stepC_run.log" "$R/stepC_contention/"

echo "[$(date +%T)] STEP B start"
TAG=$TAG DS=8x RUNS=3 bash probe/run4_sweep.sh > "$R/stepB_run.log" 2>&1

echo "[$(date +%T)] analysis"
python probe/analyze_run4.py "$R/sweep_8x" > "$R/sweep_8x/analysis_print.txt" 2>&1
echo "[$(date +%T)] RUN4_ALL_DONE"
