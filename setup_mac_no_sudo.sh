#!/usr/bin/env bash
# Installs Docker on a Mac where you have no admin rights (no sudo, no Homebrew, no Docker Desktop).
#
# It uses Colima, which runs Docker inside a small Linux VM using macOS's built-in
# virtualization. Everything goes in your home folder:
#   ~/.local/bin                 colima, docker
#   ~/.local/lima                lima (the VM manager colima uses)
#   ~/.docker/cli-plugins        docker compose
#
#   Run with:  bash setup_mac_no_sudo.sh
#   Then add this line to ~/.bash_profile (or ~/.zshrc) so new terminals find the tools:
#     export PATH="$HOME/.local/lima/bin:$HOME/.local/bin:$PATH"
#
# After that, the normal steps in the README (docker compose up, setup.sh) work unchanged.
# After a reboot, run `colima start` before `docker compose up -d`.
set -e

LIMA_VERSION=2.3.1
COLIMA_VERSION=0.10.3
DOCKER_VERSION=29.10.1
COMPOSE_VERSION=5.8.1

# VM size. Kafka + Flink need at least 4 GB; more CPUs leave room for higher Flink parallelism.
VM_CPUS=${VM_CPUS:-6}
VM_MEMORY_GB=${VM_MEMORY_GB:-8}
VM_DISK_GB=${VM_DISK_GB:-40}

[ "$(uname -s)" = "Darwin" ] || { echo "This script is for macOS."; exit 1; }
[ "$(uname -m)" = "arm64" ] || { echo "This script downloads Apple Silicon (arm64) builds."; exit 1; }
[ "$(sysctl -n kern.hv_support)" = "1" ] || { echo "This Mac doesn't allow virtualization."; exit 1; }

BIN="$HOME/.local/bin"
mkdir -p "$BIN" "$HOME/.local/lima" "$HOME/.docker/cli-plugins"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

echo "==> Downloading Lima, Colima, Docker CLI and Docker Compose..."
curl -fsSL -o "$TMP/lima.tgz" \
  "https://github.com/lima-vm/lima/releases/download/v${LIMA_VERSION}/lima-${LIMA_VERSION}-Darwin-arm64.tar.gz"
curl -fsSL -o "$TMP/colima" \
  "https://github.com/abiosoft/colima/releases/download/v${COLIMA_VERSION}/colima-Darwin-arm64"
curl -fsSL -o "$TMP/docker.tgz" \
  "https://download.docker.com/mac/static/stable/aarch64/docker-${DOCKER_VERSION}.tgz"
curl -fsSL -o "$TMP/docker-compose" \
  "https://github.com/docker/compose/releases/download/v${COMPOSE_VERSION}/docker-compose-darwin-aarch64"

echo "==> Installing into your home folder..."
tar -xzf "$TMP/lima.tgz" -C "$HOME/.local/lima"
tar -xzf "$TMP/docker.tgz" -C "$TMP"
install -m 755 "$TMP/colima" "$BIN/colima"
install -m 755 "$TMP/docker/docker" "$BIN/docker"
install -m 755 "$TMP/docker-compose" "$HOME/.docker/cli-plugins/docker-compose"
# Files downloaded with curl aren't quarantined, but clear the flag in case they were copied in another way.
xattr -dr com.apple.quarantine "$BIN" "$HOME/.local/lima" "$HOME/.docker/cli-plugins" 2>/dev/null || true

export PATH="$HOME/.local/lima/bin:$BIN:$PATH"
limactl --version
colima version | head -n 1
docker --version
docker compose version

echo "==> Starting the Docker VM (${VM_CPUS} CPUs, ${VM_MEMORY_GB} GB memory)..."
colima status > /dev/null 2>&1 || \
  colima start --vm-type vz --cpu "$VM_CPUS" --memory "$VM_MEMORY_GB" --disk "$VM_DISK_GB"
docker info --format 'Docker {{.ServerVersion}} running with {{.NCPU}} CPUs'

echo
echo "Done. Add this line to ~/.bash_profile (or ~/.zshrc), then open a new terminal:"
echo '  export PATH="$HOME/.local/lima/bin:$HOME/.local/bin:$PATH"'
echo "Then run: bash setup.sh"
