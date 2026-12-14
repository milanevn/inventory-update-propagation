<#
.SYNOPSIS
  Inject a fault into the local cluster started by scripts\run-local.ps1, and undo it.

.DESCRIPTION
  stop-node   Kill the node JVM (like a crash; scripts\stop-local.ps1).
  start-node  Start the node again and wait for READY (scripts\run-local.ps1), then until its startup
              check is done (log line "startup check done"): before that the node answers READY but
              refuses writes and events with UNAVAILABLE (docs/thiet-ke.md section 6).
  stop-db     Stop the node's PostgreSQL instance (scripts\local-pg.ps1 stop).
  start-db    Start it again.
  cut         Cut the network from a node to some peers. Windows Firewall cannot block localhost,
              so the node is restarted with PEER_<peer> pointing at a port nobody listens on
              (-DeadPort): every call the node makes to those peers fails, as on a broken link.
              Calls in the other direction still arrive, unless -GrpcPort moves the node to a port
              the peers and the CLI do not know: then the node is cut off in both directions
              while a client that knows the new port can still reach it.
              The node is restarted, so it runs the startup check again (docs/thiet-ke.md
              section 6): a stored PRIMARY needs at least one peer that still answers.
  heal        Undo cut: restart the node with the normal peers and port.
  cut and heal also wait for the startup check, like start-node.

  Each action prints what it did; the exit code is 0 on success. A cut is written to
  logs\sN.fault before the node is touched and removed only after heal succeeded, so a cut that
  failed half way is still visible on disk and heal can undo it.

.EXAMPLE
  .\scripts\fault.ps1 stop-node -Node S3
  .\scripts\fault.ps1 start-node -Node S3
  .\scripts\fault.ps1 stop-db -Node S2
  .\scripts\fault.ps1 cut -Node S1 -Peers S2            # S1 can no longer send to S2 (T08)
  .\scripts\fault.ps1 cut -Node S1 -Peers S2,S4 -GrpcPort 9111   # old primary isolated except from S3 (T26)
  .\scripts\fault.ps1 heal -Node S1
#>
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('stop-node', 'start-node', 'stop-db', 'start-db', 'cut', 'heal')]
    [string]$Action,
    [Parameter(Mandatory = $true)]
    [ValidateSet('S1', 'S2', 'S3', 'S4')]
    [string]$Node,
    [ValidateSet('S1', 'S2', 'S3', 'S4')]
    [string[]]$Peers,
    [ValidateRange(1, 65535)]
    [int]$GrpcPort,
    [ValidateRange(1, 65535)]
    [int]$DeadPort = 9199,
    [int]$TimeoutSec = 90
)
$ErrorActionPreference = 'Stop'
$scripts = $PSScriptRoot
$logs = Join-Path (Split-Path -Parent $scripts) 'logs'
$n = [int]$Node.Substring(1)
$marker = Join-Path $logs "s$n.fault"

function Test-PortListening([int]$port) {
    return @(Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue).Count -gt 0
}

# Runs another script of this folder with named parameters (a hashtable; an array would bind by position).
function Invoke-Script([string]$name, [hashtable]$parameters, [string]$action) {
    $global:LASTEXITCODE = 0
    if ($action) { & (Join-Path $scripts $name) $action @parameters } else { & (Join-Path $scripts $name) @parameters }
    if ($LASTEXITCODE -ne 0) { throw "$name $action failed (exit $LASTEXITCODE)" }
}

# Waits until the node's log (written anew at each start) says the startup check opened the gate.
function Wait-StartupCheck {
    $log = Join-Path $logs "s$n.log"
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while (-not (Select-String -Path $log -Pattern 'startup check done' -Quiet -ErrorAction SilentlyContinue)) {
        if ((Get-Date) -ge $deadline) {
            throw "$Node is READY but its startup check is not done after $TimeoutSec s (writes get UNAVAILABLE); see logs\s$n.log"
        }
        Start-Sleep -Milliseconds 500
    }
    Write-Host "$Node startup check done: takes writes and events"
}

# Sets an environment variable of this process, or removes it when the value is empty. Not
# [Environment]::SetEnvironmentVariable($name, $null): PowerShell 7 leaves the variable set to an empty
# string, and a node then fails with "Peer address is required".
function Set-EnvValue([string]$name, [string]$value) {
    if ($value) { Set-Item "Env:$name" $value } else { Remove-Item "Env:$name" -ErrorAction SilentlyContinue }
}

# Restarts the node with the given PEER_* overrides (name -> host:port, empty = unset); the console's own
# values are restored afterwards, so nothing leaks into later commands.
function Restart-Node([hashtable]$peerOverrides, [int]$port) {
    Invoke-Script 'stop-local.ps1' @{ Node = $Node }
    $saved = @{}
    foreach ($name in $peerOverrides.Keys) {
        $saved[$name] = [Environment]::GetEnvironmentVariable($name)
        Set-EnvValue $name $peerOverrides[$name]
    }
    try {
        $parameters = @{ Node = $Node; TimeoutSec = $TimeoutSec }
        if ($port) { $parameters.GrpcPort = $port }
        Invoke-Script 'run-local.ps1' $parameters
    } finally {
        foreach ($name in $saved.Keys) { Set-EnvValue $name $saved[$name] }
    }
    Wait-StartupCheck
}

switch ($Action) {
    'stop-node' { Invoke-Script 'stop-local.ps1' @{ Node = $Node } }
    'start-node' {
        Invoke-Script 'run-local.ps1' @{ Node = $Node; TimeoutSec = $TimeoutSec }
        Wait-StartupCheck
    }
    'stop-db' { Invoke-Script 'local-pg.ps1' @{ Node = $Node } 'stop' }
    'start-db' { Invoke-Script 'local-pg.ps1' @{ Node = $Node } 'start' }
    'cut' {
        $targets = @($Peers | Where-Object { $_ -ne $Node })
        if ($targets.Count -eq 0) { throw 'cut needs -Peers with at least one node other than -Node' }
        if (Test-PortListening $DeadPort) { throw "Port $DeadPort is in use; pick another -DeadPort that nobody listens on" }
        if ($GrpcPort -and (Test-PortListening $GrpcPort)) { throw "Port $GrpcPort is in use; pick another -GrpcPort" }
        $overrides = @{}
        foreach ($peer in $targets) { $overrides["PEER_$peer"] = "localhost:$DeadPort" }
        $line = "cut $Node -> $($targets -join ',') via dead port $DeadPort"
        if ($GrpcPort) { $line += "; $Node serves on localhost:$GrpcPort" }
        # Written before the node is stopped: if the restart fails, the marker still says heal is needed.
        Set-Content -Path $marker -Value $line -Encoding ASCII
        Restart-Node $overrides $GrpcPort
        Write-Host $line
    }
    'heal' {
        # Start the node without any PEER_* value, even one set in this console: heal means the default
        # local addresses (localhost:9101..9104).
        $overrides = @{}
        foreach ($peer in 'S1', 'S2', 'S3', 'S4') { $overrides["PEER_$peer"] = $null }
        Restart-Node $overrides 0
        Remove-Item $marker -Force -ErrorAction SilentlyContinue
        Write-Host "healed $Node (normal peers, gRPC localhost:$(9100 + $n))"
    }
}
exit 0
