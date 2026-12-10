# infra — current state

**Owns:** VM bootstrap scripts (P1's host) + teammate access (Tailscale; k3d dropped 2026-12-01) + NFS install.
**Key files:** `../infra/vm/*.sh` (VM bootstrap, done), `../infra/vm/README.md` (setup record), `../infra/vm/credentials.local.md` (local only, git-ignored), `../infra/k3d/{bootstrap.sh,k3d-config.yaml}` (not yet created), `../../report/anchors/specs.md`.

## How it works now

### VM bootstrap (P1's host) — DONE (Phase 1)
Three Ubuntu Server 24.04.5 VMs on VMware Workstation. Each VM has two NICs: NAT (ens33, DHCP, internet and SSH from the host) and a LAN Segment NIC (static, cluster traffic). Scripts in `../infra/vm/`:
- `install-k3s-master.sh` — K3s server on master (`192.168.50.10`, ens34), applies the master taint
- `install-k3s-worker.sh` — joins a worker to the master; takes the node LAN IP and LAN NIC name as arguments, and the token as `K3S_TOKEN`
- `install-nfs-server.sh` — master; exports `/shared/datasets` (ro) and `/shared/results` (rw) to `192.168.50.0/24`
- `install-nfs-client.sh` — workers; mounts both exports at the same paths and persists them in `/etc/fstab`

Metrics Server is installed by `../manifests/install-metrics-server.sh` (see `kubernetes.md`).

| VM | Hostname | LAN NIC | LAN IP | Login user |
|---|---|---|---|---|
| Master | k3s-master | ens34 | 192.168.50.10 | k3sadmin |
| Worker 1 | k3s-worker-1 | ens34 | 192.168.50.11 | k3sworker1admin |
| Worker 2 | k3s-worker-2 | ens37 | 192.168.50.12 | k3sworkeradmin2 |

### k3d bootstrap — DROPPED (2026-12-01)
Replaced by one shared cluster reached over Tailscale + SSH (decision in `../../report/anchors/decisions.md`). The `infra/k3d/` placeholder was removed in Phase 9f. Original plan kept below for the record.

k3d 3-node cluster inside Docker Desktop on each team member's laptop. Planned scripts in `../infra/k3d/`:
- `bootstrap.sh` — creates the cluster via `k3d cluster create`, applies manifests, prints next steps
- `k3d-config.yaml` — the k3d declarative config (1 server + 2 agents)
- `teardown.sh` — deletes the cluster

## Contracts / invariants

- **Cluster network is the VMware LAN Segment (192.168.50.0/24), not bridged.** The LAN NIC has no gateway. Internet comes from the NAT NIC.
- **Each node must use its own LAN NIC name** in `--flannel-iface` and `--node-ip`: ens34 on master and worker 1, ens37 on worker 2.
- **The Windows host is not on the LAN Segment.** It reaches VMs only through their NAT (ens33) addresses.
- **Cluster admin commands run on the master only.** Workers don't have the admin kubeconfig, so `kubectl` there fails with `localhost:8080 connection refused`.
- **Master is tainted** `node-role.kubernetes.io/control-plane=:NoSchedule`. Only pods with a toleration land there.
- **NFS exports use root_squash (default). Never use `no_root_squash`** (security). Spark's UID 185 owns `/shared/results`.
- **The K3s join token and VM passwords are never committed.** They live in `credentials.local.md`, which `.gitignore` excludes.
- **K3s is pinned to v1.30.6+k3s1** on every node.
- **k3d's embedded Docker network is bridge; no host networking.** Keep manifests portable between P1's VM cluster and k3d.
- **P4's k3d uses reduced executor sizes** (800m memory, 1 core, max 2 executors) per `../../report/anchors/specs.md`.

## Host-side SSH / sudo (added Phase 2)

- Windows host has `~/.ssh/config` aliases `k3s-master` (NAT 192.168.231.133), `k3s-worker-1` (192.168.231.134), `k3s-worker-2` (192.168.231.135) using `C:\Users\User\.ssh\id_ed25519`.
- Key auth works for all three VMs; the ed25519 public key is appended to each VM's `~/.ssh/authorized_keys`.
- NOPASSWD sudo set on all three VMs via `/etc/sudoers.d/<user>` (lab-only decision). Removes the interactive password wall for automation.
- Docker CE 29.10.1 installed on master alongside K3s's containerd; `k3sadmin` is in the `docker` group. Image builds and `docker login` (PAT) happen on master.

## Known issues / watch items

- **NAT IPs come from DHCP and can change.** If SSH from the host stops working, check `ip -br a` on the VM and update the SSH address + `~/.ssh/config`.
- **Worker 2's login user is `k3sworkeradmin2`**, not the originally planned `k3sworker2admin`. Scripts and docs use the name in use.
- **Install scripts were run by hand during Phase 1 and have not been re-run from their files.** Re-running on a fresh VM was skipped by decision.
- **VM passwords are kept out of this repo; NOPASSWD sudo is set on all three VMs** (school project). Any process reaching one of these accounts is root; the VM disks contain the passwords and the join token, so share VM folders only with the team.
- **Master root volume was expanded to 38 GB** on 2026-11-30 (`lvextend -l +100%FREE -r`; Ubuntu's installer only allocates half the disk by default). Workers likely have the same half-size default (not checked or expanded).
- **VMware's memory reservation** must cover 24 GB of VMs (see `report/anchors/pending.md`).
- **P4's `.wslconfig`** must cap WSL2 memory at 7 GB before Docker Desktop launches, else WSL2 will grab 8 GB by default and starve the host.
- **k3d pulls images into its own containerd**, so the Docker Hub images P1 publishes must be public (no authentication).
