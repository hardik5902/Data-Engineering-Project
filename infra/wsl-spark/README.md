# Local Spark via WSL (no Docker)

Same rationale as `infra/wsl-kafka/`: no Docker available, so Spark runs natively
inside WSL2 Ubuntu instead of a container. Separate `uv`-managed Python environment
from both the Windows-side producer venv (different OS, can't share binaries) and the
Kafka install (different concern) — reuses the same JDK 17 that Kafka uses.

Iceberg tables are stored on a **Hadoop catalog** (plain filesystem, no metastore) at
`~/wikistream-spark/warehouse` inside WSL. Fine for single-writer local dev; a shared
metastore (Glue, Nessie, Hive) would be needed for anything multi-writer later.

## One-time setup

```bash
wsl -d Ubuntu -- bash infra/wsl-kafka/install.sh   # if not already done — Spark needs its JDK
wsl -d Ubuntu -- bash infra/wsl-spark/install.sh
```

## Running the streaming jobs

Both are long-running streams (micro-batch every 10-15s) — run them the same way the
Kafka broker's foreground process was run: as a backgrounded tool call, or in a
dedicated terminal you keep open. Unlike the Kafka broker, these don't (yet) run as a
systemd service — they're jobs you start when developing/backfilling, not something
that needs to survive a WSL restart on its own. (Revisit if/when this needs to run
unattended for hours — same systemd + linger pattern as `wikistream-kafka.service`
would apply.)

```bash
wsl -d Ubuntu -- bash infra/wsl-spark/run_bronze.sh    # Kafka -> bronze.events_raw
wsl -d Ubuntu -- bash infra/wsl-spark/run_silver.sh    # bronze -> silver.edits + silver.revision_tags
```

Stop with Ctrl+C (or kill the process) — checkpoints are in
`~/wikistream-spark/checkpoints/`, so restarting resumes from the last committed offset,
same idea as the producer's `lastEventId` checkpoint.

## Ad-hoc queries

```bash
wsl -d Ubuntu -- bash infra/wsl-spark/run_query.sh "SELECT COUNT(*) FROM local.bronze.events_raw"
```

## Compaction

```bash
wsl -d Ubuntu -- bash infra/wsl-spark/run_compact.sh                          # all tables
wsl -d Ubuntu -- bash infra/wsl-spark/run_compact.sh local.bronze.events_raw  # one table
```

One-shot, not scheduled yet — run manually for now. Automate once this needs to run
unattended (see `plan.md`'s Dagster mention for compaction/backfill/expiry).

## First-run note

`spark.jars.packages` (Iceberg + the Kafka connector) resolves via Maven on first run —
takes a minute or two to download and cache under `~/.ivy2/`. Subsequent runs reuse the
cache and start fast.
