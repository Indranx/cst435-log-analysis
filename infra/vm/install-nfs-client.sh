#!/usr/bin/env bash
# Phase 1, step 7: mount the master's NFS shares on a worker VM.
# Run ON EACH WORKER VM.
set -euo pipefail

MASTER_IP="192.168.50.10"

sudo apt-get update
sudo apt-get install -y nfs-common
sudo mkdir -p /shared/datasets /shared/results

# Add mounts to /etc/fstab so they come back after a reboot (skip if already there)
for share in datasets results; do
  line="${MASTER_IP}:/shared/${share} /shared/${share} nfs4 defaults,_netdev 0 0"
  grep -qxF "$line" /etc/fstab || echo "$line" | sudo tee -a /etc/fstab > /dev/null
done

sudo mount -a
df -h | grep shared
