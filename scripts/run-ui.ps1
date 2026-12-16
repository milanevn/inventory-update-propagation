<#
.SYNOPSIS
  Open the desktop window (JavaFX) for the local cluster S1..S4.

.DESCRIPTION
  The window reads PEER_S1..PEER_S4 (default localhost:9101..9104) and CLUSTER_TOKEN from the
  environment, like cli-client.jar. Start the cluster first (scripts\run-local.ps1).
  The window runs until it is closed; the script waits for it and returns its exit code.

  With -Node Sx the window is the read-only window of that one node (it queries only that node),
  the same window run-node.ps1 -Ui opens on a real machine. Without -Node it is the operator window
  over all four nodes (write, policies, Promote).

.EXAMPLE
  .\scripts\run-ui.ps1
  .\scripts\run-ui.ps1 -Node S2
#>
param(
    [ValidateSet('S1', 'S2', 'S3', 'S4')]
    [string]$Node
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$jar = Join-Path $root 'desktop-ui\target\desktop-ui.jar'
$lib = Join-Path $root 'desktop-ui\target\lib'
if (-not (Test-Path $jar) -or -not (Test-Path $lib)) {
    throw "Missing $jar or $lib. Build first: .\mvnw.cmd -B -ntp clean install"
}
# The variables below are for the window only; they are restored when it closes so the console is left as it was.
# Remove-Item, not [Environment]::SetEnvironmentVariable($name, $null), which leaves '' on PowerShell 7.
$saved = @{}
foreach ($name in 'NODE_LOG_DIR', 'UI_MODE', 'LOCAL_NODE') { $saved[$name] = [Environment]::GetEnvironmentVariable($name) }
# Node logs the window follows to show the replication (logs\s1.log .. s4.log of run-local.ps1).
if (-not $env:NODE_LOG_DIR) { $env:NODE_LOG_DIR = Join-Path $root 'logs' }
if ($Node) {
    $env:UI_MODE = 'node'
    $env:LOCAL_NODE = $Node
} else {
    $env:UI_MODE = 'cluster'
    Remove-Item Env:LOCAL_NODE -ErrorAction SilentlyContinue
}
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin\java.exe' } else { 'java' }
$code = 1
try {
    & $java -cp "$jar;$lib\*" edu.inventory.desktop.Launcher
    $code = $LASTEXITCODE
} finally {
    foreach ($name in $saved.Keys) {
        if ($saved[$name]) { Set-Item -Path "Env:$name" -Value $saved[$name] } else { Remove-Item -Path "Env:$name" -ErrorAction SilentlyContinue }
    }
}
exit $code
