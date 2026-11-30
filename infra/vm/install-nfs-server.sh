#!/usr/bin/env bash
# Phase 1, step 7: NFS server on k3s-master.
# Shares /shared/datasets (read-only) and /shared/results (read-write) to the LAN.
# Run ON THE MASTER VM.
#
# Never add no_root_squash (security rule). Default root_squash stays on.
set -euo pipefail

LAN_NET="192.168.50.0/24"

sudo apt-get update
sudo apt-get install -y nfs-kernel-server

sudo mkdir -p /shared/datasets /shared/results
sudo chown 185:185 /shared/results     # UID 185 = Spark's user
sudo chmod 775 /shared/results
sudo chmod 755 /shared/datasets

# Add an export line only if it isn't already in /etc/exports
add_export() {
  local line="$1"
  grep -qxF "$line" /etc/exports || echo "$line" | sudo tee -a /etc/exports > /dev/null
}
add_export "/shared/datasets ${LAN_NET}(ro,sync,no_subtree_check)"
add_export "/shared/results ${LAN_NET}(rw,sync,no_subtree_check)"

sudo exportfs -ra
sudo exportfs -v
