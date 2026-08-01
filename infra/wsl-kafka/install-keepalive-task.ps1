# Registers a Windows Scheduled Task that pings WSL every 3 minutes.
#
# Why this is needed: WSL2 puts its VM to sleep when idle from Windows' perspective —
# confirmed empirically that this happens even with `vmIdleTimeout=-1` set in
# .wslconfig, and even while a process (the producer) is actively retrying a TCP
# connection into it. An open/retrying socket does not count as activity; only an
# attached `wsl.exe` client does. Once asleep, the forwarded Kafka port becomes
# unreachable until something touches WSL again — the systemd service comes back
# correctly (see wikistream-kafka.service + linger), but that only happens once WSL
# wakes up, and nothing wakes it up on its own.
#
# This task is the fix: a periodic external `wsl.exe -d Ubuntu -- true` keeps the VM
# (and therefore the broker's reachability) alive without requiring a held-open
# terminal or babysitting. Required for Phase 1's unattended-run acceptance criterion.
#
# Run once from PowerShell: .\infra\wsl-kafka\install-keepalive-task.ps1

$action = New-ScheduledTaskAction -Execute "wsl.exe" -Argument "-d Ubuntu -- true"
$trigger = New-ScheduledTaskTrigger -Once -At (Get-Date) `
    -RepetitionInterval (New-TimeSpan -Minutes 3) `
    -RepetitionDuration (New-TimeSpan -Days 3650)
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -StartWhenAvailable -MultipleInstances IgnoreNew

Register-ScheduledTask -TaskName "WikistreamWSLKeepalive" `
    -Action $action -Trigger $trigger -Settings $settings `
    -Description "Keeps WSL2 Ubuntu resident so the wikistream Kafka broker stays reachable" `
    -Force

Write-Host "Registered. Check status with:"
Write-Host "  Get-ScheduledTaskInfo -TaskName WikistreamWSLKeepalive"
Write-Host "Remove with:"
Write-Host "  Unregister-ScheduledTask -TaskName WikistreamWSLKeepalive -Confirm:`$false"
