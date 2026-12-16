<#
.SYNOPSIS
  Run ONE node in the foreground (one node per machine in a multi-machine deployment, or a single local node for debugging).

.DESCRIPTION
  Runs node-server in this console. Ctrl+C stops it gracefully (Spring shutdown hooks run),
  unlike scripts\stop-local.ps1 which kills the process.
  Role defaults to PRIMARY for S1 and REPLICA otherwise. Ports default to the local-cluster
  convention (S<n>: gRPC 910<n>, PostgreSQL 554<n>) so scripts\local-pg.ps1 -Node S<n> works
  unchanged on each physical machine.

  Peer addresses are read by the application from PEER_S1..PEER_S4 (host:port). Set them in
  this console before running, e.g. $env:PEER_S2 = '192.168.1.12:9102'.

  With -Ui the script also opens the read-only desktop window of this node (desktop-ui, UI_MODE=node)
  as a separate process and closes it when the node stops. The node never depends on the window.
  Needs a desktop session and desktop-ui built; if the jar is missing the node still starts.

.EXAMPLE
  .\scripts\run-node.ps1 -Id S2
  .\scripts\run-node.ps1 -Id S2 -Ui
  .\scripts\run-node.ps1 -Id S2 -GrpcPort 9100 -DbPort 5432
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('S1', 'S2', 'S3', 'S4')]
    [string]$Id,
    [ValidateSet('PRIMARY', 'REPLICA')]
    [string]$Role,
    [int]$GrpcPort,
    [string]$DbHost = 'localhost',
    [int]$DbPort,
    [switch]$Ui
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$jar = Join-Path $root 'node-server\target\node-server.jar'
if (-not (Test-Path $jar)) { throw "Missing $jar. Build first: .\mvnw.cmd -B -ntp clean install" }
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin\java.exe' } else { 'java' }
# Fast-start JVM settings for node processes, and UTF-8 output (docs/thiet-ke.md, decision 8):
# logging.charset.console is the charset of the log lines (Spring Boot/Logback; with a console it
# would otherwise be the console code page), stdout/stderr.encoding covers text printed outside
# Logback. Tests and CI keep JVM defaults.
$jvmOpts = @('-XX:TieredStopAtLevel=1', '-XX:+UseSerialGC', '-Xms64m', '-Xmx256m',
    '-Dlogging.charset.console=UTF-8', '-Dstdout.encoding=UTF-8', '-Dstderr.encoding=UTF-8')
$n = [int]$Id.Substring(1)
if (-not $Role) { $Role = if ($n -eq 1) { 'PRIMARY' } else { 'REPLICA' } }
if (-not $GrpcPort) { $GrpcPort = 9100 + $n }
if (-not $DbPort) { $DbPort = 5540 + $n }

# Shared token of the internal RPCs (docs/thiet-ke.md, section 5). The default is for the local cluster only:
# set the same CLUSTER_TOKEN in the console of every node of a real deployment.
if (-not $env:CLUSTER_TOKEN) { $env:CLUSTER_TOKEN = 'local_only_change_me' }
$env:NODE_ID = $Id
# Sets or removes a variable of this console. Remove-Item, not [Environment]::SetEnvironmentVariable($name, $null):
# PowerShell 7 passes $null as '' there and leaves an empty variable behind.
function Set-ConsoleVariable([string]$name, [string]$value) {
    if ($value) { Set-Item -Path "Env:$name" -Value $value } else { Remove-Item -Path "Env:$name" -ErrorAction SilentlyContinue }
}
# The node also writes its log to <NODE_LOG_DIR>\s<n>.log (Spring Boot LOGGING_FILE_NAME), the file the node window
# follows to show the replication. NODE_LOG_DIR set in the console wins (default logs\ of the repo); the file name is
# always this node's. Both are restored when the script ends, so a later run-node or run-local in the same console
# does not write to this node's file.
$savedLogDir = $env:NODE_LOG_DIR
$savedLogFile = $env:LOGGING_FILE_NAME
$logDir = if ($savedLogDir) { $savedLogDir } else { Join-Path $root 'logs' }
$env:NODE_LOG_DIR = $logDir
$env:LOGGING_FILE_NAME = Join-Path $logDir ("s{0}.log" -f $n)
# NODE_ROLE only takes effect while the node's database is still new; afterwards the role stored in
# node_state wins. A new PRIMARY keeps that role only if every peer is at seq 0 (safe startup).
$env:NODE_ROLE = $Role
$env:GRPC_PORT = "$GrpcPort"
$env:DB_HOST = $DbHost
$env:DB_PORT = "$DbPort"
Write-Host "Starting $Id role=$Role gRPC=0.0.0.0:$GrpcPort db=${DbHost}:$DbPort (Ctrl+C to stop)"
foreach ($p in 'PEER_S1', 'PEER_S2', 'PEER_S3', 'PEER_S4') {
    $v = [Environment]::GetEnvironmentVariable($p)
    Write-Host ("  {0} = {1}" -f $p, $(if ($v) { $v } else { '(default from application.yml)' }))
}
# Read-only window of this node, as its own process. It reaches the node on localhost:<gRPC port>
# (the port may differ from the PEER_S<n> convention); PEER_S<n> is restored for the node itself.
$uiProc = $null
if ($Ui) {
    $uiJar = Join-Path $root 'desktop-ui\target\desktop-ui.jar'
    $uiLib = Join-Path $root 'desktop-ui\target\lib'
    if (-not (Test-Path $uiJar) -or -not (Test-Path $uiLib)) {
        Write-Warning "Missing $uiJar or ${uiLib}: starting the node without its window. Build first: .\mvnw.cmd -B -ntp clean install"
    } else {
        $peerVar = "PEER_$Id"
        $savedPeer = [Environment]::GetEnvironmentVariable($peerVar)
        $env:UI_MODE = 'node'
        $env:LOCAL_NODE = $Id
        Set-ConsoleVariable $peerVar "localhost:$GrpcPort"
        try {
            $javaw = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin\javaw.exe' } else { 'javaw' }
            $uiProc = Start-Process -FilePath $javaw -ArgumentList @('-cp', "`"$uiJar;$uiLib\*`"", 'edu.inventory.desktop.Launcher') -PassThru
            Write-Host "Opened the window of $Id (pid $($uiProc.Id))"
        } finally {
            Set-ConsoleVariable $peerVar $savedPeer
            Remove-Item Env:UI_MODE, Env:LOCAL_NODE -ErrorAction SilentlyContinue
        }
    }
}
# The JVM writes UTF-8; let this console decode it the same way, then restore the console setting.
# Without a console (output redirected) there is nothing to change.
$consoleEncoding = $null
try {
    $consoleEncoding = [Console]::OutputEncoding
    [Console]::OutputEncoding = [System.Text.Encoding]::UTF8
} catch {
    $consoleEncoding = $null
}
try {
    & $java @jvmOpts -jar $jar
    $code = $LASTEXITCODE
} finally {
    if ($consoleEncoding) { [Console]::OutputEncoding = $consoleEncoding }
    Set-ConsoleVariable 'NODE_LOG_DIR' $savedLogDir
    Set-ConsoleVariable 'LOGGING_FILE_NAME' $savedLogFile
    if ($uiProc -and -not $uiProc.HasExited) { Stop-Process -Id $uiProc.Id -ErrorAction SilentlyContinue }
}
exit $code
