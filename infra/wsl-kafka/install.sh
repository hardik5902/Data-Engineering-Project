#!/bin/bash
# One-time setup: portable JDK 17 + Apache Kafka (KRaft mode) under $HOME/wikistream-kafka
# inside WSL, run as a systemd --user service so it survives independent of any attached
# shell/session. No root, no apt, no Docker. Run this INSIDE the WSL distro:
#   wsl -d Ubuntu -- bash infra/wsl-kafka/install.sh
#
# Requires: WSL2 with systemd enabled (Ubuntu on WSL ships this by default — check with
# `systemctl --version`; if PID 1 isn't systemd, this script's service step won't work
# and you're back to running setup_and_run.sh manually in a held-open terminal).
set -e

ROOT="$HOME/wikistream-kafka"
mkdir -p "$ROOT"
cd "$ROOT"

if [ ! -d jdk17 ]; then
  echo "Downloading Temurin JDK 17..."
  curl -sL -o jdk.tar.gz 'https://api.adoptium.net/v3/binary/latest/17/ga/linux/x64/jdk/hotspot/normal/eclipse?project=jdk'
  tar xzf jdk.tar.gz
  rm jdk.tar.gz
  mv jdk-17* jdk17
fi

if [ ! -d kafka ]; then
  echo "Downloading Apache Kafka 3.9.2..."
  curl -sL -o kafka.tgz 'https://archive.apache.org/dist/kafka/3.9.2/kafka_2.13-3.9.2.tgz'
  tar xzf kafka.tgz
  rm kafka.tgz
  mv kafka_2.13-3.9.2 kafka
fi

PROPS="$ROOT/kafka/config/kraft/server.properties"
DATA_DIR="$ROOT/data"
# /tmp is tmpfs and gets wiped on VM restart — point log.dirs somewhere persistent instead.
sed -i "s|^log.dirs=.*|log.dirs=$DATA_DIR|" "$PROPS"

if [ ! -f "$ROOT/cluster_id.txt" ]; then
  echo "Formatting KRaft storage..."
  CLUSTER_ID=$("$ROOT/kafka/bin/kafka-storage.sh" random-uuid)
  echo "$CLUSTER_ID" > "$ROOT/cluster_id.txt"
  "$ROOT/kafka/bin/kafka-storage.sh" format -t "$CLUSTER_ID" -c "$PROPS"
fi

echo "Installing systemd user service..."
mkdir -p "$HOME/.config/systemd/user"
cp "$(dirname "$0")/systemd/wikistream-kafka.service" "$HOME/.config/systemd/user/wikistream-kafka.service"
systemctl --user daemon-reload
systemctl --user enable --now wikistream-kafka.service

# Without lingering, systemd --user (and everything in it) stops when your last login
# session ends — which for a WSL invocation from Windows is basically immediately.
# Lingering keeps it running detached, independent of any attached shell.
loginctl enable-linger "$(whoami)"

sleep 3
systemctl --user status wikistream-kafka.service --no-pager
echo
echo "Kafka running, advertised as localhost:9092 (reachable directly from Windows)."
