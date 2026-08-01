# Local Kafka via WSL (no Docker)

`docker-compose.yml` (Redpanda) is the documented "official" path per `plan.md`, and is
worth switching to once Docker is available — it comes with Schema Registry and a
console UI for free. Until then, this is the primary local broker for day-to-day
development: a native Apache Kafka broker (KRaft mode, no ZooKeeper) running inside
WSL2 Ubuntu as a proper systemd user service — installed without root/apt/Docker, just
a portable JDK + the Kafka tarball, managed by systemd so it survives reboots and
doesn't need a held-open terminal.

## One-time setup

```bash
wsl -d Ubuntu -- bash infra/wsl-kafka/install.sh
```

This downloads Temurin JDK 17 and Kafka 3.9.2 into `~/wikistream-kafka/{jdk17,kafka}`
inside the WSL filesystem (not `/mnt/c/...` — deliberately, for I/O performance and to
avoid the Windows path-mangling issues below), formats KRaft storage against a
persistent data directory, installs `systemd/wikistream-kafka.service` as a
`systemctl --user` service, and enables lingering so the service keeps running even
with no active login session attached.

Re-running `install.sh` is safe/idempotent — it skips the download and format steps if
they've already happened, and just re-installs+restarts the service.

## Day to day

It's just running — nothing to start. Kafka comes up automatically whenever WSL boots
(first `wsl` command from Windows, opening a WSL terminal, etc.) and keeps running
after that command exits, because it's a systemd service with lingering enabled, not a
foreground process someone has to keep alive.

```bash
wsl -d Ubuntu -- bash infra/wsl-kafka/status.sh          # health check
wsl -d Ubuntu -- bash infra/wsl-kafka/check_topics.sh    # topics + per-partition offsets
wsl -d Ubuntu -- systemctl --user restart wikistream-kafka.service
wsl -d Ubuntu -- systemctl --user stop wikistream-kafka.service
```

The broker listens on `0.0.0.0:9092` inside WSL, advertised as `localhost:9092` — WSL2's
localhost forwarding makes this directly reachable from Windows as `localhost:9092`, no
port mapping needed. `.env` should have `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`.

## Persistence: what's actually proven, and the real gap

The systemd service + lingering (above) means Kafka's **state and enabled-status**
always survive correctly, and it comes back up instantly and correctly whenever WSL is
touched — that part is solid and verified.

What's *not* fully solved: **WSL2 still puts its VM to sleep when idle from Windows'
side, and that breaks broker reachability.** Tested directly — ran the real producer
against the real broker, then made zero `wsl.exe` calls for a few minutes while it kept
retrying its Kafka connection. Result: `wsl -l -v` showed `Stopped`, and the producer's
logs showed repeated `Connect to ipv4#127.0.0.1:9092 failed` errors — an actively
retrying TCP client is *not* enough to keep the VM resident, only an attached `wsl.exe`
client counts. This happened despite `C:\Users\<you>\.wslconfig` having
`[wsl2]\nvmIdleTimeout=-1` set (system-wide, affects all WSL distros on the machine) —
that setting did not prevent the dormancy observed here.

The good news: no data was lost. The producer buffers in librdkafka's local queue while
Kafka is unreachable, and flushed through the moment WSL woke back up (one `wsl.exe`
touch later). At this project's event rate (tens of events/sec), that buffer would
comfortably absorb several minutes of an outage before overflowing — but a truly
unattended multi-hour run needs something to keep waking WSL up periodically.

**The fix:** `install-keepalive-task.ps1` registers a Windows Scheduled Task that runs
`wsl.exe -d Ubuntu -- true` every 3 minutes — well under the dormancy window observed
(which took roughly 10+ minutes to kick in). Run it once from PowerShell:

```powershell
.\infra\wsl-kafka\install-keepalive-task.ps1
```

This is the actual mechanism Phase 1's unattended-run acceptance criterion depends on
without Docker — not `vmIdleTimeout` alone.

## Gotchas hit building this (kept for the record — mostly resolved by the systemd move)

- **`nohup ... &` from a one-shot `wsl -d Ubuntu -- bash -c '...'` does not survive.**
  Each `wsl` invocation appears to tear down the process group it spawned once the
  invoking command returns, regardless of `nohup`/`disown` — this isn't about the VM
  shutting down (that's what `vmIdleTimeout` controls), it's the per-invocation session
  being cleaned up. The fix isn't fighting this — it's not backgrounding a raw process
  at all; a systemd user service (with lingering) is managed independently of any
  particular `wsl` invocation's session, which is why it survives.
- **`/tmp` is tmpfs** and gets wiped on VM restart. `install.sh` points `log.dirs` at
  `~/wikistream-kafka/data` instead, which persists on the WSL virtual disk.
- **git-bash mangles POSIX paths passed to `wsl.exe`.** Running
  `wsl -d Ubuntu -- /home/user/foo.sh` from Git Bash on Windows gets the path
  auto-converted by MSYS (`/home/user/foo.sh` → `C:/Program Files/Git/home/user/foo.sh`),
  since MSYS treats it as a POSIX path even though the target is a native Windows exe
  (`wsl.exe`) expecting a literal Linux path. Fix: prefix the command with
  `MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL="*"`.
- **Multi-line scripts passed via `wsl -d Ubuntu -- bash -c "..."` with double quotes
  get expanded by the outer (Windows-side) shell first**, not by WSL's bash — so `$PATH`,
  `$HOME` etc. resolve to the *Windows* environment's values (or nothing) before the
  string ever reaches Linux. Always write multi-line scripts to a file inside WSL (a
  single-quoted heredoc avoids premature expansion) and execute the file, rather than
  inlining a script with variable references as a `bash -c` argument.
