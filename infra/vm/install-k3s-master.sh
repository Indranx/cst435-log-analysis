#!/usr/bin/env bash
# Phase 1, steps 4 + 6: install the K3s server on k3s-master and taint it so
# ordinary workloads stay off the master.
# Run ON THE MASTER VM as a normal user (sudo is used internally).
set -euo pipefail

K3S_VERSION="${INSTALL_K3S_VERSION:-v1.30.6+k3s1}"
MASTER_IP="192.168.50.10"   # LAN Segment address
LAN_IF="ens34"              # LAN NIC name on this VM

curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="$K3S_VERSION" sh -s - server \
  --node-ip "$MASTER_IP" \
  --flannel-iface "$LAN_IF" \
  --tls-san "$MASTER_IP" \
  --write-kubeconfig-mode 644

# Step 6: keep ordinary workloads off the master
sudo k3s kubectl taint nodes k3s-master node-role.kubernetes.io/control-plane=:NoSchedule --overwrite

sudo k3s kubectl get nodes
echo "Join token is at /var/lib/rancher/k3s/server/node-token (do NOT commit it)."
