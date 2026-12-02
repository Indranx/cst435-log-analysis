# VM setup record (Phase 1, P1's host)

Passwords and the K3s join token are in `credentials.local.md` (git-ignored).

**Sharing:** the VM disks contain the passwords, join token, and cluster settings. **Do NOT share VM folders or export OVFs.** Teammates access this cluster via Tailscale SSH into `k3s-master` instead (decision 2026-12-01 in `../../../report/anchors/decisions.md`). VM files stay on P1's host only.

## Host and OS
- Hypervisor: VMware Workstation on Windows 11
- Guest OS: Ubuntu Server 24.04.5 LTS (all three VMs)

## Network
- LAN Segment: `<segment name>`, subnet `192.168.50.0/24`, no gateway
- NAT NIC (ens33): DHCP from VMware NAT, used for internet and SSH from the Windows host. NAT addresses come from DHCP and can change.
- The Windows host is not on the LAN Segment, so it reaches VMs only through their NAT address.

## VMs

| VM | Hostname | Login user | LAN NIC | LAN IP | NAT IP at setup | vCPU / RAM / Disk |
|---|---|---|---|---|---|---|
| Master | k3s-master | k3sadmin | ens34 | 192.168.50.10/24 | 192.168.231.133 | 4 / 10 GB / 40 GB |
| Worker 1 | k3s-worker-1 | k3sworker1admin | ens34 | 192.168.50.11/24 | 192.168.231.134 | 4 / 7 GB / 30 GB |
| Worker 2 | k3s-worker-2 | k3sworkeradmin2 | ens37 | 192.168.50.12/24 | 192.168.231.135 | 4 / 7 GB / 30 GB |

Worker 2's login user differs from the planned name (`k3sworker2admin`). This record shows the name in use.

## Netplan (all VMs)
File: `/etc/netplan/50-cloud-init.yaml`, permissions 600.
- NAT NIC: `dhcp4: true`
- LAN NIC: `dhcp4: false`, static address, no gateway

## Verified
- Master: ens34 at 192.168.50.10
- Worker 1: ens34 at 192.168.50.11; pings to master (.10) and worker 2 (.12) succeed
- Worker 2: ens37 at 192.168.50.12; pings to master (.10) succeed
- Pings between all three LAN addresses succeed

## K3s (done)
- Version: v1.30.6+k3s1
- Master flags: `--node-ip 192.168.50.10 --flannel-iface ens34 --tls-san 192.168.50.10 --write-kubeconfig-mode 644`
- Worker 1 flags: `agent --node-ip 192.168.50.11 --flannel-iface ens34`
- Worker 2 flags: `agent --node-ip 192.168.50.12 --flannel-iface ens37`
- Master tainted: `node-role.kubernetes.io/control-plane=:NoSchedule`
- Nodes: k3s-master, k3s-worker-1, k3s-worker-2 all Ready

## NFS (done)
- Master exports `/shared/datasets` (ro) and `/shared/results` (rw) to 192.168.50.0/24, root_squash on
- Both workers mount both exports at the same paths, persisted in `/etc/fstab`
- Results folder owned by UID 185 (Spark's user)
- Shared-file test passed: a file written on worker 1 is visible on master and worker 2

## Metrics Server (done)
- Deployed from upstream `components.yaml` with `--kubelet-insecure-tls`; `kubectl top nodes` returns values

## Scripts
- Saved: `install-k3s-master.sh`, `install-k3s-worker.sh`, `install-nfs-server.sh`, `install-nfs-client.sh` (in this folder), and `../manifests/install-metrics-server.sh`.
- They were run by hand during setup. Re-running them from their files on a fresh VM was skipped by decision.
