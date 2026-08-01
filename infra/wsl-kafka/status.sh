#!/bin/bash
# Quick health check for the systemd-managed Kafka broker.
# Usage: wsl -d Ubuntu -- bash infra/wsl-kafka/status.sh
systemctl --user status wikistream-kafka.service --no-pager
echo
echo "--- linger (must be 'yes' for the service to survive without a login session) ---"
loginctl show-user "$(whoami)" -p Linger
echo
echo "--- listening on 9092? ---"
ss -tlnp 2>/dev/null | grep 9092 || echo "not listening"
