#!/usr/bin/env bash
# Phase 1, step 5: join a worker VM to the K3s master.
# Run ON EACH WORKER VM.
#
# Usage:
#   K3S_TOKEN=<node-token> ./install-k3s-worker.sh <this-node-LAN-IP> <LAN-NIC-name>
#
# Worker 1: K3S_TOKEN=... ./install-k3s-worker.sh 192.168.50.11 ens34
# Worker 2: K3S_TOKEN=... ./install-k3s-worker.sh 192.168.50.12 ens37
set -euo pipefail

: "${K3S_TOKEN:?Set K3S_TOKEN to the master node-token}"
NODE_IP="${1:?Usage: $0 <node-LAN-IP> <LAN-NIC>}"
LAN_IF="${2:?Usage: $0 <node-LAN-IP> <LAN-NIC>}"
MASTER_IP="192.168.50.10"
K3S_VERSION="${INSTALL_K3S_VERSION:-v1.30.6+k3s1}"

curl -sfL https://get.k3s.io | K3S_URL="https://${MASTER_IP}:6443" K3S_TOKEN="$K3S_TOKEN" \
  INSTALL_K3S_VERSION="$K3S_VERSION" sh -s - agent \
  --node-ip "$NODE_IP" \
  --flannel-iface "$LAN_IF"
