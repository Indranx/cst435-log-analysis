#!/usr/bin/env bash
# data/replicate.sh — build 1x/2x/4x/8x replicas of the NASA access log for benchmarks.
#
# Run ON THE MASTER VM (where NFS /shared/datasets is backed by local disk).
# The 8x file is ~3 GB; do not run this on a laptop over the NFS mount.
#
# Inputs (expected in /shared/datasets/original/):
#   NASA_access_log_Jul95
#   NASA_access_log_Aug95
#
# Outputs (in /shared/datasets/):
#   1x.log  = Jul+Aug concatenated
#   2x.log  = 1x.log twice
#   4x.log  = 2x.log twice
#   8x.log  = 4x.log twice
#
# All outputs are owned by UID 185 (Spark's user), mode 0644.

set -euo pipefail

SRC_DIR="/shared/datasets/original"
OUT_DIR="/shared/datasets"
SPARK_UID=185

for f in NASA_access_log_Jul95 NASA_access_log_Aug95; do
  if [[ ! -f "${SRC_DIR}/${f}" ]]; then
    echo "Missing input: ${SRC_DIR}/${f}" >&2
    echo "Hint: copy the raw logs from the repo's data/original/ to ${SRC_DIR}/ first." >&2
    exit 1
  fi
done

echo "Building 1x (Jul + Aug)..."
cat "${SRC_DIR}/NASA_access_log_Jul95" "${SRC_DIR}/NASA_access_log_Aug95" > "${OUT_DIR}/1x.log"

echo "Building 2x..."
cat "${OUT_DIR}/1x.log" "${OUT_DIR}/1x.log" > "${OUT_DIR}/2x.log"

echo "Building 4x..."
cat "${OUT_DIR}/2x.log" "${OUT_DIR}/2x.log" > "${OUT_DIR}/4x.log"

echo "Building 8x..."
cat "${OUT_DIR}/4x.log" "${OUT_DIR}/4x.log" > "${OUT_DIR}/8x.log"

echo "Setting ownership to UID ${SPARK_UID} and mode 0644..."
sudo chown "${SPARK_UID}:${SPARK_UID}" "${OUT_DIR}"/{1x,2x,4x,8x}.log
sudo chmod 0644                        "${OUT_DIR}"/{1x,2x,4x,8x}.log

echo
echo "Line counts:"
wc -l "${OUT_DIR}"/{1x,2x,4x,8x}.log

echo
echo "Sizes:"
ls -lh "${OUT_DIR}"/{1x,2x,4x,8x}.log

echo
echo "Done. Replicas live in ${OUT_DIR}/."
