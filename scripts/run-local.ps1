<#
.SYNOPSIS
  Start node JVMs S1..S4 of the local cluster and wait until they are READY.

.DESCRIPTION
  Each node is an independent java.exe process: S1=PRIMARY, S2..S4=REPLICA,
  gRPC ports 9101..9104, PostgreSQL ports 5541..5544 (see scripts/local-pg.ps1).
  Output goes to logs\sN.log / logs\sN.err.log (UTF-8), the PID to logs\sN.pid.
  By default the script waits until GetStatus of every selected node, including one that was
  already running, answers status=READY (asked through cli-client.jar, like cluster-status.ps1).
  A node that answers RESTORING or QUARANTINED is reported as such and the script keeps waiting.
  Exits with code 1 if a node dies or is not READY before the timeout, printing the cause.
  READY is the status field of GetStatus: while the startup check still waits for peers the node
  answers READY but refuses writes with UNAVAILABLE (log line "startup check done" when finished).
  Stop with scripts\stop-local.ps1.

.EXAMPLE
  .\scripts\run-local.ps1              # all four nodes, wait for READY
  .\scripts\run-local.ps1 -Node S2     # only S2 (e.g. restart after a crash test)
  .\scripts\run-local.ps1 -NoWait      # return immediately
#>
param(
    [ValidateSet('S1', 'S2', 'S3', 'S4', 'All')]
    [string]$Node = 'All',
    [switch]$NoWait,
    [int]$TimeoutSec = 90,
    [ValidateRange(1, 65535)]
    [int]$GrpcPort
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$jar = Join-Path $root 'node-server\target\node-server.jar'
$cliJar = Join-Path $root 'cli-client\target\cli-client.jar'
if (-not (Test-Path $jar)) { throw "Missing $jar. Build first: .\mvnw.cmd -B -ntp clean install" }
if (-not $NoWait -and -not (Test-Path $cliJar)) { throw "Missing $cliJar (needed to ask GetStatus). Build first: .\mvnw.cmd -B -ntp clean install" }
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin\java.exe' } else { 'java' }
# Fast-start JVM settings for node processes, and UTF-8 output (docs/thiet-ke.md, decision 8):
# logging.charset.console is the charset of the log lines (Spring Boot/Logback), stdout/stderr.encoding
# covers text printed outside Logback. Tests and CI keep JVM defaults.
$jvmOpts = @('-XX:TieredStopAtLevel=1', '-XX:+UseSerialGC', '-Xms64m', '-Xmx256m',
    '-Dlogging.charset.console=UTF-8', '-Dstdout.encoding=UTF-8', '-Dstderr.encoding=UTF-8')
$logs = Join-Path $root 'logs'
New-Item -ItemType Directory -Force $logs | Out-Null
$nodes = if ($Node -eq 'All') { 1..4 } else { @([int]$Node.Substring(1)) }
if ($GrpcPort -and $Node -eq 'All') { throw '-GrpcPort needs -Node: every node has its own port.' }
$peerOverrides = @('PEER_S1', 'PEER_S2', 'PEER_S3', 'PEER_S4' | Where-Object { [Environment]::GetEnvironmentVariable($_) } |
    ForEach-Object { '{0}={1}' -f $_, [Environment]::GetEnvironmentVariable($_) })

function Get-NodeProcess([string]$pidFile) {
    if (-not (Test-Path $pidFile)) { return $null }
    $procId = [int](Get-Content $pidFile)
    $cim = Get-CimInstance Win32_Process -Filter "ProcessId=$procId" -ErrorAction SilentlyContinue
    # Guard against PID reuse: only treat it as ours if it is a java process running node-server.
    if ($cim -and $cim.Name -eq 'java.exe' -and "$($cim.CommandLine)" -match 'node-server') { return Get-Process -Id $procId }
    return $null
}

# GetStatus of the given targets in one CLI call. Returns target -> status (READY, RESTORING, QUARANTINED)
# or the error the CLI printed when the node did not answer.
function Get-NodeStatus([string[]]$targets) {
    # The CLI exits with 1 when a target does not answer; that is expected while a node starts.
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { $lines = @(& $java -jar $cliJar status @targets 2>$null) } finally { $ErrorActionPreference = $previous }
    $result = @{}
    foreach ($line in $lines) {
        if ("$line" -match '^(\S+) -> (.*)$') {
            $target = $Matches[1]
            $rest = $Matches[2]
            $result[$target] = if ($rest -match '\bstatus=(\S+)') { $Matches[1] } else { $rest }
        }
    }
    return $result
}

$started = @()
# Shared token of the internal RPCs (docs/thiet-ke.md, section 5), the same for every node. The default is for
# the local cluster only: set the same CLUSTER_TOKEN in the console of every node of a real deployment.
if (-not $env:CLUSTER_TOKEN) { $env:CLUSTER_TOKEN = 'local_only_change_me' }
foreach ($n in $nodes) {
    $id = "S$n"
    $port = if ($GrpcPort) { $GrpcPort } else { 9100 + $n }
    $pidFile = Join-Path $logs "s$n.pid"
    $log = Join-Path $logs "s$n.log"
    $old = Get-NodeProcess $pidFile
    if ($old) {
        # Not started again, but still checked below: a running node may be RESTORING or QUARANTINED.
        Write-Host "$id already running (pid $($old.Id))"
        $started += [pscustomobject]@{
            Id = $id; Proc = $old; Log = $log; Err = Join-Path $logs "s$n.err.log"
            Target = "localhost:$port"; State = 'STARTING'; Status = $null
        }
        continue
    }
    Remove-Item $pidFile -Force -ErrorAction SilentlyContinue
    # Child processes inherit these; values are per node, set right before each start.
    $env:NODE_ID = $id
    # NODE_ROLE only takes effect while the node's database is still new; afterwards the role stored in
    # node_state wins. A new S1 becomes PRIMARY only if every peer is at seq 0 (safe startup).
    $env:NODE_ROLE = if ($n -eq 1) { 'PRIMARY' } else { 'REPLICA' }
    $env:GRPC_PORT = "$port"
    $env:DB_PORT = "$(5540 + $n)"
    $proc = Start-Process -FilePath $java -ArgumentList ($jvmOpts + @('-jar', "`"$jar`"")) -WorkingDirectory $root `
        -RedirectStandardOutput $log -RedirectStandardError (Join-Path $logs "s$n.err.log") `
        -WindowStyle Hidden -PassThru
    Set-Content -Path $pidFile -Value $proc.Id -Encoding ASCII
    Write-Host "Started $id role=$($env:NODE_ROLE) pid=$($proc.Id) gRPC=$($env:GRPC_PORT) postgres=$($env:DB_PORT) log=logs\s$n.log"
    if ($peerOverrides.Count -gt 0) { Write-Host "  peers overridden: $($peerOverrides -join ' ')" }
    $started += [pscustomobject]@{
        Id = $id; Proc = $proc; Log = $log; Err = Join-Path $logs "s$n.err.log"
        Target = "localhost:$port"; State = 'STARTING'; Status = $null
    }
}
Remove-Item Env:NODE_ID, Env:NODE_ROLE, Env:GRPC_PORT, Env:DB_PORT -ErrorAction SilentlyContinue

if ($NoWait) {
    Write-Host 'Check: .\scripts\cluster-status.ps1    Stop: .\scripts\stop-local.ps1'
    exit 0
}

Write-Host "Waiting for GetStatus status=READY (timeout $TimeoutSec s)..."
$deadline = (Get-Date).AddSeconds($TimeoutSec)
while ((Get-Date) -lt $deadline -and @($started | Where-Object State -eq 'STARTING').Count -gt 0) {
    Start-Sleep -Seconds 1
    $ask = @()
    foreach ($s in $started | Where-Object State -eq 'STARTING') {
        if ($s.Proc.HasExited) {
            $s.State = 'FAILED'
        } elseif (Select-String -Path $s.Log -Pattern 'Started InventoryNodeApplication' -Quiet -ErrorAction SilentlyContinue) {
            # The JVM is up; only GetStatus tells whether the node is READY, RESTORING or QUARANTINED.
            $ask += $s
        }
    }
    if ($ask.Count -eq 0) { continue }
    $answers = Get-NodeStatus @($ask | ForEach-Object { $_.Target })
    foreach ($s in $ask) {
        $status = $answers[$s.Target]
        if (-not $status) { $status = 'no answer from GetStatus' }
        if ($status -ne $s.Status -and ($status -eq 'RESTORING' -or $status -eq 'QUARANTINED')) {
            Write-Host ("{0}: status={1}, waiting for READY..." -f $s.Id, $status) -ForegroundColor Yellow
        }
        $s.Status = $status
        if ($status -eq 'READY') { $s.State = 'READY' }
    }
}
$failed = 0
foreach ($s in $started) {
    if ($s.State -eq 'STARTING') { $s.State = 'TIMEOUT' }
    if ($s.State -eq 'READY') { Write-Host ("{0}: READY" -f $s.Id); continue }
    $failed++
    if ($s.State -eq 'TIMEOUT' -and $s.Status) {
        # The JVM started but GetStatus never said READY: report what the node said.
        Write-Host ("{0}: NOT READY - status={1} - see {2}" -f $s.Id, $s.Status, $s.Log) -ForegroundColor Red
        switch ($s.Status) {
            'RESTORING' { Write-Host '    Replaying the operation log; it waits until a primary answers (docs/thiet-ke.md, Phuc hoi du lieu).' }
            'QUARANTINED' { Write-Host '    Invariant check failed or CONFLICT received; a replica replays once a primary answers, a primary needs promote of another node.' }
        }
        continue
    }
    Write-Host ("{0}: {1} - see {2}" -f $s.Id, $s.State, $s.Log) -ForegroundColor Red
    # Show the most useful cause: the last "Caused by" lines, otherwise the tail of the log.
    $causes = @(Select-String -Path $s.Log, $s.Err -Pattern '^Caused by: |APPLICATION FAILED TO START|Description:' -ErrorAction SilentlyContinue | Select-Object -Last 3)
    if ($causes.Count -gt 0) { $causes | ForEach-Object { Write-Host "    $($_.Line)" } }
    else { Get-Content $s.Log -Tail 5 -ErrorAction SilentlyContinue | ForEach-Object { Write-Host "    $_" } }
}
if ($failed -gt 0) {
    Write-Host 'Hint: .\scripts\doctor.ps1 checks Java, PostgreSQL, ports and build output; .\scripts\cluster-status.ps1 shows every node.' -ForegroundColor Yellow
    exit 1
}
Write-Host 'All selected nodes READY. Check: .\scripts\cluster-status.ps1    Stop: .\scripts\stop-local.ps1'
exit 0
