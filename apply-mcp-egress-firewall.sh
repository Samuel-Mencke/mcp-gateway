#!/usr/bin/env bash
set -euo pipefail

NETWORK="samuel-mcp-egress"
for _ in $(seq 1 60); do
  if docker network inspect "$NETWORK" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

if ! docker network inspect "$NETWORK" >/dev/null 2>&1; then
  echo "Docker network $NETWORK is unavailable" >&2
  exit 1
fi

network_id="$(docker network inspect "$NETWORK" --format '{{.Id}}')"
bridge="br-${network_id:0:12}"

for _ in $(seq 1 30); do
  if ip link show "$bridge" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

if ! ip link show "$bridge" >/dev/null 2>&1; then
  echo "Bridge $bridge is unavailable" >&2
  exit 1
fi

private_ranges=(
  10.0.0.0/8
  100.64.0.0/10
  127.0.0.0/8
  169.254.0.0/16
  172.16.0.0/12
  192.168.0.0/16
)

for cidr in "${private_ranges[@]}"; do
  sudo -n iptables -C DOCKER-USER -i "$bridge" -d "$cidr" -j REJECT 2>/dev/null || \
    sudo -n iptables -I DOCKER-USER 1 -i "$bridge" -d "$cidr" -j REJECT
done

echo "Applied MCP egress restrictions to $bridge"
