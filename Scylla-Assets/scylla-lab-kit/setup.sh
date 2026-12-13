#!/bin/bash
# setup.sh - one-shot local ScyllaDB lab on macOS (Apple Silicon or Intel)
#
# Builds everything from scratch, and is safe to re-run:
#   - Homebrew on PATH, plus bash 5, git and Go
#   - Docker Desktop (installed and started if missing)
#   - AIO limit raised inside Docker's VM (Scylla needs it for 3 nodes)
#   - Docker network scylla-net (172.30.0.0/16)
#   - 3-node ScyllaDB cluster, CQL published to the Mac:
#       scylla-1 172.30.0.2 -> 127.0.0.1:9042
#       scylla-2 172.30.0.3 -> 127.0.0.1:9043
#       scylla-3 172.30.0.4 -> 127.0.0.1:9044
#     nodes are added one at a time, each waits for UN before the next starts
#   - node_exporter sidecars (OS panels in Grafana)
#   - ScyllaDB Monitoring Stack (Prometheus + Grafana) on scylla-net, amd64 images
#   - scylladb/cassandra-stress image
#   - Go load generator in ./scylla-go-lab, built natively
#
# Usage:
#   ./setup.sh            create whatever is missing
#   ./setup.sh --reset    delete and recreate the Scylla nodes (wipes all data)
#   ./setup.sh --status   only print the current state

set -euo pipefail

# ---------------------------------------------------------------- settings
NET=scylla-net
SUBNET=172.30.0.0/16
NODE_NAMES="scylla-1 scylla-2 scylla-3"
SCYLLA_IMAGE=scylladb/scylla
SCYLLA_ARGS="--smp 1 --memory 1G --overprovisioned 1 --developer-mode 1"
MON_DIR="$HOME/scylla-monitoring"
PROM_DATA="$HOME/scylla-prom-data"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
GO_LAB_DIR="$SCRIPT_DIR/scylla-go-lab"
NODE_WAIT_SECS=300

RESET=0
STATUS_ONLY=0
for arg in "$@"; do
  case "$arg" in
    --reset) RESET=1 ;;
    --status) STATUS_ONLY=1 ;;
    -h|--help) sed -n '2,25p' "$0"; exit 0 ;;
    *) echo "Unknown option: $arg (try --help)"; exit 2 ;;
  esac
done

# ---------------------------------------------------------------- helpers
step() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
ok()   { printf '    \033[32mok\033[0m  %s\n' "$*"; }
warn() { printf '    \033[33m!!\033[0m  %s\n' "$*"; }
die()  { printf '\n\033[31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

node_ip()   { case "$1" in scylla-1) echo 172.30.0.2 ;; scylla-2) echo 172.30.0.3 ;; scylla-3) echo 172.30.0.4 ;; esac; }
node_port() { case "$1" in scylla-1) echo 9042 ;; scylla-2) echo 9043 ;; scylla-3) echo 9044 ;; esac; }

container_exists()  { docker inspect "$1" >/dev/null 2>&1; }
container_running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null || echo false)" = "true" ]; }

# number of nodes scylla-1 reports as Up/Normal
un_count() { docker exec scylla-1 nodetool status 2>/dev/null | grep -c '^UN' || true; }

raise_aio() {
  docker run --rm --privileged alpine sysctl -w fs.aio-max-nr=1048576 >/dev/null
  ok "fs.aio-max-nr=$(docker run --rm alpine cat /proc/sys/fs/aio-max-nr) in Docker's VM"
}

print_status() {
  step "Status"
  docker ps -a --filter name=scylla- --filter name=node-exporter- \
    --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}' 2>/dev/null || true
  echo
  docker exec scylla-1 nodetool status 2>/dev/null || warn "scylla-1 not answering nodetool"
  for n in $NODE_NAMES; do
    p=$(node_port "$n")
    if nc -z 127.0.0.1 "$p" 2>/dev/null; then ok "$n CQL reachable at 127.0.0.1:$p"; else warn "$n CQL NOT reachable at 127.0.0.1:$p"; fi
  done
  if curl -fs http://localhost:9090/-/ready >/dev/null 2>&1; then ok "Prometheus http://localhost:9090"; else warn "Prometheus not ready"; fi
  if curl -fs http://localhost:3000/api/health >/dev/null 2>&1; then ok "Grafana    http://localhost:3000"; else warn "Grafana not ready"; fi
}

[ "$(uname -s)" = "Darwin" ] || die "This script is for macOS."

if [ "$STATUS_ONLY" = 1 ]; then print_status; exit 0; fi

# ---------------------------------------------------------------- 1. Homebrew
step "Homebrew"
if ! command -v brew >/dev/null 2>&1; then
  for b in /opt/homebrew/bin/brew /usr/local/bin/brew; do
    [ -x "$b" ] && eval "$("$b" shellenv)" && break
  done
fi
if ! command -v brew >/dev/null 2>&1; then
  warn "Homebrew not found, installing (it may ask for your password)"
  NONINTERACTIVE=1 /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
  for b in /opt/homebrew/bin/brew /usr/local/bin/brew; do
    [ -x "$b" ] && eval "$("$b" shellenv)" && break
  done
fi
command -v brew >/dev/null 2>&1 || die "Homebrew installation failed."
BREW_PREFIX="$(brew --prefix)"
if ! grep -q 'brew shellenv' "$HOME/.zprofile" 2>/dev/null; then
  echo "eval \"\$($BREW_PREFIX/bin/brew shellenv)\"" >> "$HOME/.zprofile"
  ok "added Homebrew to ~/.zprofile (new terminals will find brew)"
fi
ok "$(brew --version | head -1)"

# ---------------------------------------------------------------- 2. CLI tools
step "Tools: bash 5 (needed by start-all.sh), git, Go"
for pkg in bash git go; do
  if brew list --formula "$pkg" >/dev/null 2>&1; then ok "$pkg already installed"; else brew install "$pkg"; fi
done
BASH5="$BREW_PREFIX/bin/bash"
# shellcheck disable=SC2016  # expanded by the child bash on purpose
"$BASH5" -c '[ "${BASH_VERSINFO[0]}" -ge 4 ]' || die "$BASH5 is not bash 4+."
GO_MINOR=$(go env GOVERSION | sed -E 's/go1\.([0-9]+).*/\1/')
[ "$GO_MINOR" -ge 25 ] || brew upgrade go
ok "$("$BASH5" --version | head -1)"
ok "$(go version)"

# ---------------------------------------------------------------- 3. Docker
step "Docker Desktop"
if ! command -v docker >/dev/null 2>&1; then
  warn "Docker not found, installing Docker Desktop"
  brew install --cask docker
fi
if ! docker info >/dev/null 2>&1; then
  open -a Docker || die "Could not start Docker Desktop."
  printf '    waiting for Docker to start'
  for _ in $(seq 1 90); do docker info >/dev/null 2>&1 && break; printf '.'; sleep 2; done
  echo
fi
docker info >/dev/null 2>&1 || die "Docker is not running. Open Docker Desktop, finish its first-run setup, then re-run this script."
MEM_GB=$(( $(docker info --format '{{.MemTotal}}') / 1024 / 1024 / 1024 ))
if [ "$MEM_GB" -lt 7 ]; then
  warn "Docker has ${MEM_GB} GB RAM. 3 nodes + monitoring need about 8 GB: Docker Desktop > Settings > Resources."
else
  ok "Docker has ${MEM_GB} GB RAM"
fi
if [ "$(uname -m)" = "arm64" ]; then
  if docker run --rm --platform linux/amd64 alpine uname -m 2>/dev/null | grep -q x86_64; then
    ok "amd64 emulation works (needed for Grafana's Scylla plugin)"
  else
    die "amd64 containers don't run. Docker Desktop > Settings > General > enable 'Use Rosetta for x86_64/amd64 emulation', then re-run."
  fi
fi

# ---------------------------------------------------------------- 4. AIO limit + network
step "Docker VM: AIO limit (resets on every Docker restart)"
raise_aio

step "Docker network $NET"
if docker network inspect "$NET" >/dev/null 2>&1; then
  ok "$NET exists"
else
  docker network create --subnet="$SUBNET" "$NET" >/dev/null
  ok "created $NET ($SUBNET)"
fi

# ---------------------------------------------------------------- 5. ScyllaDB nodes
step "ScyllaDB cluster (3 nodes, added one at a time)"
docker pull -q "$SCYLLA_IMAGE" >/dev/null && ok "image $SCYLLA_IMAGE up to date"

if [ "$RESET" = 1 ]; then
  warn "--reset: removing nodes and their data"
  docker rm -f scylla-3 scylla-2 scylla-1 node-exporter-1 node-exporter-2 node-exporter-3 >/dev/null 2>&1 || true
fi

expected=0
for n in $NODE_NAMES; do
  expected=$((expected + 1))
  ip=$(node_ip "$n"); port=$(node_port "$n")

  if container_exists "$n"; then
    if [ -z "$(docker port "$n" 9042 2>/dev/null)" ]; then
      die "$n exists but has no published CQL port (old setup). Re-run with --reset to recreate the cluster."
    fi
    if ! container_running "$n"; then docker start "$n" >/dev/null; ok "started existing $n"; else ok "$n already running"; fi
  else
    seeds=""
    [ "$n" != "scylla-1" ] && seeds="--seeds 172.30.0.2"
    # shellcheck disable=SC2086
    docker run -d --name "$n" --hostname "$n" --net "$NET" --ip "$ip" -p "$port:9042" \
      "$SCYLLA_IMAGE" $SCYLLA_ARGS $seeds >/dev/null
    ok "created $n ($ip, CQL on 127.0.0.1:$port)"
  fi

  printf '    waiting for %d node(s) UN' "$expected"
  waited=0
  while [ "$(un_count)" -lt "$expected" ]; do
    if [ "$waited" -ge "$NODE_WAIT_SECS" ]; then
      echo
      docker logs "$n" 2>&1 | tail -15
      die "$n did not reach UN within ${NODE_WAIT_SECS}s (log above). If it shows the AIO error, run this script again."
    fi
    printf '.'; sleep 5; waited=$((waited + 5))
  done
  echo
  ok "$expected node(s) UN"
done

step "node_exporter sidecars (OS metrics on :9100 of each node)"
i=0
for n in $NODE_NAMES; do
  i=$((i + 1))
  ne="node-exporter-$i"
  if container_exists "$ne"; then
    container_running "$ne" || docker start "$ne" >/dev/null
    ok "$ne running"
  else
    docker run -d --name "$ne" --net "container:$n" prom/node-exporter:latest >/dev/null
    ok "created $ne"
  fi
done

# ---------------------------------------------------------------- 6. Monitoring
step "ScyllaDB Monitoring Stack"
if [ -d "$MON_DIR/.git" ]; then
  git -C "$MON_DIR" pull -q --ff-only || warn "could not update $MON_DIR (local changes?), using it as is"
  ok "updated $MON_DIR"
else
  git clone -q https://github.com/scylladb/scylla-monitoring.git "$MON_DIR"
  ok "cloned to $MON_DIR"
fi

cat > "$MON_DIR/prometheus/scylla_servers.yml" <<'EOF'
- targets:
    - 172.30.0.2
    - 172.30.0.3
    - 172.30.0.4
  labels:
    cluster: local-cluster
    dc: datacenter1
EOF
ok "wrote prometheus/scylla_servers.yml (3 targets)"

SCYLLA_FULL_VER=$(docker exec scylla-1 scylla --version 2>/dev/null | head -1)
SCYLLA_VER=$(echo "$SCYLLA_FULL_VER" | grep -oE '^[0-9]+\.[0-9]+' || true)
[ -n "$SCYLLA_VER" ] || die "Could not read the Scylla version from scylla-1 (got '$SCYLLA_FULL_VER')."
ok "Scylla $SCYLLA_FULL_VER -> dashboards -v $SCYLLA_VER"

mkdir -p "$PROM_DATA"
cd "$MON_DIR"
"$BASH5" ./kill-all.sh >/dev/null 2>&1 || true
PLATFORM_ARG=""
[ "$(uname -m)" = "arm64" ] && PLATFORM_ARG=" --platform linux/amd64"
"$BASH5" ./start-all.sh -v "$SCYLLA_VER" -d "$PROM_DATA" -D "--net=$NET$PLATFORM_ARG"
cd "$SCRIPT_DIR"

printf '    waiting for Grafana'
for _ in $(seq 1 60); do curl -fs http://localhost:3000/api/health >/dev/null 2>&1 && break; printf '.'; sleep 2; done
echo

# ---------------------------------------------------------------- 7. Load tools
step "cassandra-stress image"
docker pull -q scylladb/cassandra-stress >/dev/null 2>&1 \
  || docker pull -q --platform linux/amd64 scylladb/cassandra-stress >/dev/null
ok "scylladb/cassandra-stress ready"

step "Go load generator"
if [ -f "$GO_LAB_DIR/main.go" ] && [ -f "$GO_LAB_DIR/go.mod" ]; then
  (cd "$GO_LAB_DIR" && go mod tidy && go build -o scylla-lab .)
  ok "built $GO_LAB_DIR/scylla-lab"
else
  warn "no $GO_LAB_DIR/main.go + go.mod next to this script, skipped"
fi

# ---------------------------------------------------------------- 8. Summary
print_status

cat <<EOF

Done. Next:
  Grafana     http://localhost:3000   (Overview dashboard; set range to Last 15 minutes)
  Prometheus  http://localhost:9090/targets   (scylla job should be 3/3 UP)

  cd "$GO_LAB_DIR"
  ./scylla-lab -mode setup -rf 1
  ./scylla-lab -mode load
  ./scylla-lab -mode balanced

  cassandra-stress:
  docker run --rm --net $NET scylladb/cassandra-stress write n=100000 cl=QUORUM \\
    -schema "replication(strategy=NetworkTopologyStrategy,datacenter1=3)" -node 172.30.0.2,172.30.0.3,172.30.0.4

After restarting Docker or the Mac, run ./setup.sh again: it re-raises the AIO limit and
restarts stopped nodes and monitoring without touching data.
EOF
