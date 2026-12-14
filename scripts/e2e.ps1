<#
.SYNOPSIS
  Run one acceptance scenario end to end on the local cluster, check the expected result and keep
  the output as evidence.

.DESCRIPTION
  Needs the local cluster running with S1 as PRIMARY and S1..S4 READY (scripts\run-local.ps1).
  Each run creates its own product (E2E-<scenario>-<time>), so earlier data does not matter.
  Faults are injected with scripts\fault.ps1 and undone before the script ends, also on failure.
  The script prints role, (epoch, seq) and the product's stock on S1..S4 before and after, one PASS
  or FAIL line per check, and the whole output, including that of scripts\fault.ps1, is saved to
  logs\e2e\<scenario>-<time>.txt.
  Exit code: 0 when every check passed, 1 otherwise, 2 when -ConfirmReset is missing (see below).

  T08  Network loss between S1 and S2: S1 cannot reach S2 while it keeps taking writes; S2 catches
       up after the link is back.
  T09  Crash of S2 after it committed, before S1 got the ACK. The state that crash leaves (S2 has the
       event, S1's cursor for S2 has not moved) is made deterministic instead of hoping to hit that
       moment: the script waits until S2 committed the event and S1 stored the ACK (both read from
       PostgreSQL), stops both nodes and sets S1's cursor for S2 back with psql, checking the new value.
       After the restart it waits until S1's cursor for S2 passes the event again (S1 resent it and got
       the answer), and only then checks the DUPLICATE answer and the quantity.
  T10  S2, the node that sends batches to S4, restarts while a batch is open. A: n-1 events reached S2,
       S2 crashes, S1 takes the n-th; after the restart S2 catches up and sends the n events as one batch.
       B: S4 is down, S2 selected a full batch and retries it; S2 crashes, S1 takes one more event; after
       the restart S2 retries the same seq range (the extra event is not added) and, with S4 back, S4
       applies it in one ApplyEvents with the event_ids read from S2 before the crash. In both parts S4
       stops at the end of the batch, and at the end every node shows the same seq and quantity.
  T12  S3 loses its database: it starts RESTORING, replays the whole log and only then is READY.
       S3 stopped during a replay resumes from last_applied_seq + 1: a replay page (up to 500 events)
       commits in one transaction, too fast to stop the JVM between two pages, so the state such a stop
       leaves is made instead (S3 stopped at seq k, more writes on S1, psql sets status RESTORING).
       Wrong stock on S3 (psql adds 777 to inventory.quantity): the invariant check quarantines S3,
       which replays and matches S1 again.
  T13  S1 crashes while its latest update reached no replica: promote is refused while S1 answers;
       with S1 down writes are refused and replicas still serve reads; promote makes S2 PRIMARY in
       epoch 2, S2 takes writes and S3, S4 follow it.
  T15  As T13, then the old primary S1 comes back with its normal peers: it steps down at its startup
       check, lists the update only it had as lost, replays from S2, matches S2 and refuses writes.
  T16  Four nodes and four databases on one machine: each node, then each database, is stopped on its
       own while the other nodes keep running.
  T21  S3 (or S4 with -Node S4) is down while S1 takes writes; the other nodes keep working and the
       node catches up after it returns, nothing lost and nothing applied twice.
  T22  S1 keeps running cut off (port 9111, cannot reach S2) while S2 is promoted. A write S1 still
       takes right after the promote is held 5 s and reaches S3 after S2's EPOCH_START: S3 refuses it
       with STALE_EPOCH, S1 steps down at once and refuses writes; reconnected, it lists the write as
       lost, replays and, as a READY replica, refuses writes with FAILED_PRECONDITION. If S1's idle
       GetStatus probe of S3 makes it step down before the write comes, the cluster is reset and the
       scenario tried again (at most 3 attempts).
  T24  S1 crashes, S2 (cut from S3, S4) is promoted to epoch 2 and takes a write alone, then crashes;
       S3 is promoted to epoch 3. Never two PRIMARY nodes in one epoch; S2 comes back, steps down,
       lists its epoch-2 write as lost and matches S3; S1 comes back too.
  T25  S1 loses its database and is started with NODE_ROLE=PRIMARY: it is not PRIMARY with seq 0
       (REPLICA, RESTORING), refuses writes and sends nothing, S2..S4 are unchanged; after promote of
       S2 it replays and is a READY replica that matches S2.
  T26  As T22, but S1 takes the write right after the promote, before S3 has anything from S2. First
       set-delay 30 (checked in PostgreSQL of S1 and S2 before S1 is cut off): S3 learns epoch 2 only
       30 s after the promote, so S1, whose idle GetStatus probe of S3 still sees epoch 1, commits the
       write, and its event, held 30 s as well, reaches S3 after S2's EPOCH_START: S3 refuses it with
       STALE_EPOCH, S1 steps down, S3 ends like S2 and S1 lists the write as lost. The script checks
       that S3 is still at epoch 1 right after the commit, then sets delay 5 again on S2 so that the
       catch-up checks (S4 batches count business events only) run with the normal delay.
       With -T26Branch StepDown (default 5 s delay) the script instead waits until S3 knows epoch 2
       and S1's idle GetStatus probe of S3 (every 5 s) has seen it: S1 steps down before any write,
       refuses the write (UNAVAILABLE), S3 gets nothing from S1, and once reconnected S1 replays from
       S2 and matches. The CONFLICT outcome (S3 holds S1's event at start_seq when S2's EPOCH_START
       arrives) is not covered here.

  A promote cannot be undone, so T13, T15, T22, T24, T25 and T26 end by resetting the dev cluster:
  the node logs are copied to logs\e2e\<scenario>-<time>-sN-end.log, S1..S4 are stopped, each database is
  checked to be the one of S1..S4 (port 5541..5544 and data directory s1..s4; TEST on 5549 is never
  touched), recreated with local-pg.ps1 reset -Node Sx, the cluster is started again and a product
  E2E-SEED-<time> is written that reaches every node. RESET lines in the output mark start and end.
  T12 recreates the database of S3 only. Writes to a given node use the CLI option --node.
  These scenarios (T12, T13, T15, T22, T24, T25, T26) refuse to start, exit code 2, unless -ConfirmReset
  is given.

  The first lines of the output give the git commit and the SHA256 of this script. A node writes its log
  anew when it starts, so the log is copied to logs\e2e\<scenario>-<time>-sN-before-<action>.log
  before every fault cut, heal or start-node.

  After every restart scripts\fault.ps1 waits until the node's startup check is done. A write that
  still gets UNAVAILABLE or DEADLINE_EXCEEDED is sent again with the same request_id (the node answers
  a repeat from processed_requests, never applies it twice) until -TimeoutSec.

  S4 receives only whole batches (batchSize, default 3): to check that S4 caught up, the script adds
  stock-in of 1 until the open batch is full. The expected quantity counts those writes.

.EXAMPLE
  .\scripts\e2e.ps1 T08
  .\scripts\e2e.ps1 T10
  .\scripts\e2e.ps1 T21 -Node S4
  .\scripts\e2e.ps1 T15 -ConfirmReset
  .\scripts\e2e.ps1 T26 -T26Branch StepDown -ConfirmReset
#>
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('T08', 'T09', 'T10', 'T12', 'T13', 'T15', 'T16', 'T21', 'T22', 'T24', 'T25', 'T26')]
    [string]$Scenario,
    [ValidateSet('S3', 'S4')]
    [string]$Node = 'S3',
    [ValidateSet('Any', 'StepDown')]
    [string]$T26Branch = 'Any',
    [int]$TimeoutSec = 60,
    [switch]$ConfirmReset
)
$ErrorActionPreference = 'Stop'
# These scenarios delete data of the dev cluster (all of S1..S4, or S3 for T12); refuse before any action
# unless the caller says so.
$resetScenarios = @('T12', 'T13', 'T15', 'T22', 'T24', 'T25', 'T26')
if ($resetScenarios -contains $Scenario -and -not $ConfirmReset) {
    $what = if ($Scenario -eq 'T12') { 'the database of S3' } else { 'the databases of S1..S4 (dev cluster)' }
    Write-Host "$Scenario deletes $what. Run again with -ConfirmReset to go on." -ForegroundColor Yellow
    exit 2
}
$scripts = $PSScriptRoot
$root = Split-Path -Parent $scripts
$cliJar = Join-Path $root 'cli-client\target\cli-client.jar'
if (-not (Test-Path $cliJar)) { throw "Missing $cliJar. Build first: .\mvnw.cmd -B -ntp clean install" }
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin\java.exe' } else { 'java' }
$logs = Join-Path $root 'logs'
$ids = @('S1', 'S2', 'S3', 'S4')

$script:Checks = 0
$script:Failures = 0
$script:Expected = 0
# The node that takes writes; a scenario with promote changes it.
$script:Primary = 'S1'
# Set right before the first promote: a promote cannot be undone, so the end of the run resets the dev
# cluster (Reset-DevCluster) instead of undoing the faults one by one.
$script:NeedsReset = $false
# Faults still in place, key "<node>/<kind>" -> action that undoes it; undone at the end in any case.
$script:Undo = [ordered]@{}

# Prints a line and appends it to the evidence file. Start-Transcript is not used: Windows PowerShell 5.1
# writes some Write-Host lines into the transcript twice.
function Write-Out([string]$Text = '', [string]$Color) {
    if ($Color) { Write-Host $Text -ForegroundColor $Color } else { Write-Host $Text }
    Add-Content -Path $script:Evidence -Value $Text -Encoding UTF8
}

function Write-Step([string]$text) { Write-Out ''; Write-Out "== $text" -Color Cyan }

# Runs the CLI; returns its exit code and output lines (stderr included). Echoes the lines unless -Quiet.
function Invoke-Cli([string[]]$arguments, [switch]$Quiet) {
    if (-not $Quiet) { Write-Out ("  cli {0}" -f ($arguments -join ' ')) }
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { $lines = @(& $java -jar $cliJar @arguments 2>&1 | ForEach-Object { "$_" }) } finally { $ErrorActionPreference = $previous }
    $code = $LASTEXITCODE
    if (-not $Quiet) { $lines | ForEach-Object { Write-Out "    | $_" } }
    return [pscustomobject]@{ Code = $code; Lines = $lines }
}

# GetStatus of S1..S4: id -> object with Answer, Role, Epoch, Issued, Applied, Status (or Error).
function Get-ClusterStatus {
    $result = @{}
    foreach ($id in $ids) { $result[$id] = [pscustomobject]@{ Answer = $false; Error = 'no answer' } }
    foreach ($line in (Invoke-Cli @('status') -Quiet).Lines) {
        if ($line -match '^localhost:910(\d) -> (.*)$') {
            $id = "S$($Matches[1])"
            $rest = $Matches[2]
            if ($rest -match 'role=(\S+) epoch=(\d+) issued=(\d+) applied=(\d+) .*status=(\S+)') {
                $result[$id] = [pscustomobject]@{
                    Answer = $true; Role = $Matches[1]; Epoch = [long]$Matches[2]; Issued = [long]$Matches[3]
                    Applied = [long]$Matches[4]; Status = $Matches[5]
                }
            } else {
                $result[$id] = [pscustomobject]@{ Answer = $false; Error = $rest }
            }
        }
    }
    return $result
}

# Quantity of one product on S1..S4: id -> object with Applied and Quantity, or $null when the node
# did not answer or does not have the product yet.
function Get-Stock([string]$code) {
    $result = @{}
    foreach ($id in $ids) { $result[$id] = $null }
    foreach ($line in (Invoke-Cli @('inventory', $code) -Quiet).Lines) {
        if ($line -match 'node=(S\d) epoch=(\d+) applied=(\d+) product=\S+ quantity=(-?\d+)') {
            $result[$Matches[1]] = [pscustomobject]@{ Applied = [long]$Matches[3]; Quantity = [long]$Matches[4] }
        }
    }
    return $result
}

function Show-Snapshot([string]$title, [string]$code) {
    Write-Step "Snapshot $title (product $code)"
    $status = Get-ClusterStatus
    $stock = Get-Stock $code
    foreach ($id in $ids) {
        $s = $status[$id]
        $q = if ($stock[$id]) { $stock[$id].Quantity } else { '-' }
        if ($s.Answer) {
            Write-Out ("  {0} {1,-7} {2,-11} epoch={3} seq: issued={4} applied={5}  quantity={6}" -f $id, $s.Role, $s.Status, $s.Epoch, $s.Issued, $s.Applied, $q)
        } else {
            Write-Out ("  {0} not answering: {1}" -f $id, $s.Error)
        }
    }
}

function Assert-True([string]$name, [bool]$ok, [string]$detail) {
    $script:Checks++
    if ($ok) {
        Write-Out "  PASS $name" -Color Green
    } else {
        $script:Failures++
        Write-Out "  FAIL $name$(if ($detail) { " - $detail" })" -Color Red
    }
}

function Wait-Until([scriptblock]$condition, [int]$seconds = $TimeoutSec) {
    $deadline = (Get-Date).AddSeconds($seconds)
    while ($true) {
        if (& $condition) { return $true }
        if ((Get-Date) -ge $deadline) { return $false }
        Start-Sleep -Seconds 1
    }
}

# Sends a write that the scenario depends on; returns the committed seq. When the CLI gives up with an
# unknown outcome (UNAVAILABLE or DEADLINE_EXCEEDED, e.g. a node just restarted), the same request is
# sent again with its request_id until -TimeoutSec; any other failure stops the scenario.
function Invoke-Write([string[]]$arguments, [long]$delta) {
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    $send = $arguments
    while ($true) {
        $r = Invoke-Cli $send
        $committed = $r.Lines | Where-Object { $_ -match '^committed: .* seq=(\d+)' } | Select-Object -First 1
        if ($r.Code -eq 0 -and $committed) { break }
        $retry = $r.Lines | Where-Object { $_ -match 'retry later with --request-id (\S+)' } | Select-Object -First 1
        if (-not $retry -or (Get-Date) -ge $deadline) { throw "write failed: cli $($send -join ' ')" }
        $null = $retry -match 'retry later with --request-id (\S+)'
        $send = $arguments + @('--request-id', $Matches[1])
        Write-Out '  outcome unknown: sending the same request again'
        Start-Sleep -Seconds 1
    }
    $script:Expected += $delta
    $null = $committed -match 'seq=(\d+)'
    return [long]$Matches[1]
}

# Nodes among the given ones that have not applied all of the primary's events or do not show the
# expected quantity, from one reading of GetStatus and of the stock (primary not answering as PRIMARY:
# all of them). The primary is $script:Primary (S1 until a scenario runs promote).
function Get-Behind([string[]]$nodes, [string]$code) {
    $status = Get-ClusterStatus
    $primary = $status[$script:Primary]
    if (-not $primary.Answer -or $primary.Role -ne 'PRIMARY') { return $nodes }
    $stock = Get-Stock $code
    return @($nodes | Where-Object {
            $s = $status[$_]
            -not $s.Answer -or $s.Status -ne 'READY' -or $s.Applied -ne $primary.Issued -or
            -not $stock[$_] -or $stock[$_].Quantity -ne $script:Expected
        })
}

# Waits until every given node applied all of the primary's events and shows the expected quantity. When S4 is
# the only one behind, fills its open batch with stock-in of 1 (each counted in the expected quantity).
function Wait-CaughtUp([string[]]$nodes, [string]$code) {
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    $lastPad = Get-Date
    while ((Get-Date) -lt $deadline) {
        $behind = @(Get-Behind $nodes $code)
        if ($behind.Count -eq 0) { return $true }
        if ($behind.Count -eq 1 -and $behind[0] -eq 'S4' -and ((Get-Date) - $lastPad).TotalSeconds -ge 3) {
            Write-Out '  S4 waits for a full batch: one more stock-in of 1'
            $null = Invoke-Write @('stock-in', $code, '1') 1
            $lastPad = Get-Date
        }
        Start-Sleep -Seconds 1
    }
    return $false
}

function Save-NodeLog([string]$id, [string]$tag) {
    $log = Get-LogPath $id
    if (-not (Test-Path $log)) { return }
    $copy = $script:Evidence -replace '\.txt$', ('-s{0}-{1}.log' -f $id.Substring(1), $tag)
    try { Copy-Item -Path $log -Destination $copy -ErrorAction Stop; Write-Out "  node log kept: $copy" } catch { Write-Out "  could not copy the log of ${id}: $_" }
}

function Invoke-Fault([string]$action, [string]$target, [hashtable]$extra) {
    $line = "  fault $action -Node $target"
    if ($extra) { foreach ($k in $extra.Keys) { $line += " -$k $($extra[$k] -join ',')" } }
    Write-Out $line
    $parameters = @{ Node = $target }
    if ($extra) { foreach ($k in $extra.Keys) { $parameters[$k] = $extra[$k] } }
    # The undo is registered before the fault is injected: if fault.ps1 fails half way (node already
    # stopped or restarted with other peers), the finally block at the end still undoes it.
    switch ($action) {
        'stop-node' { $script:Undo["$target/node"] = 'start-node' }
        'cut' { $script:Undo["$target/node"] = 'heal' }
        'stop-db' { $script:Undo["$target/db"] = 'start-db' }
    }
    # These actions start the node again, which writes its log anew: keep the old one next to the evidence.
    if ($action -in @('cut', 'heal', 'start-node')) { Save-NodeLog $target "before-$action" }
    $global:LASTEXITCODE = 0
    # 6>&1 also takes the Write-Host lines of fault.ps1 and the scripts it runs into the evidence.
    & (Join-Path $scripts 'fault.ps1') $action @parameters 6>&1 | ForEach-Object { Write-Out "    | $_" }
    if ($LASTEXITCODE -ne 0) { throw "fault.ps1 $action -Node $target failed (exit $LASTEXITCODE)" }
    # An undo is forgotten only once it succeeded.
    switch ($action) {
        'start-node' { $script:Undo.Remove("$target/node") }
        'heal' { $script:Undo.Remove("$target/node") }
        'start-db' { $script:Undo.Remove("$target/db") }
    }
}

function New-Product {
    $code = 'E2E-{0}-{1}' -f $Scenario, (Get-Date -Format 'MMddHHmmss')
    $null = Invoke-Write @('create', $code, "E2E $Scenario", 'pcs') 0
    $null = Invoke-Write @('stock-in', $code, '10') 10
    return $code
}

function Get-NodePid([string]$id) {
    $file = Join-Path $logs ("s{0}.pid" -f $id.Substring(1))
    if (Test-Path $file) { return [int](Get-Content $file) }
    return $null
}

function Test-PortListening([int]$port) {
    return @(Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue).Count -gt 0
}

function Invoke-Psql([string]$id, [string]$sql) {
    $bin = if ($env:PG_BIN) { Join-Path $env:PG_BIN 'psql.exe' } else { (Get-Command psql.exe -ErrorAction Stop).Source }
    $previous = $env:PGPASSWORD
    $env:PGPASSWORD = if ($env:DB_PASSWORD) { $env:DB_PASSWORD } else { 'local_only_change_me' }
    try {
        $out = @(& $bin -h localhost -p (5540 + [int]$id.Substring(1)) -U inventory -d inventory -At -c $sql)
        if ($LASTEXITCODE -ne 0) { throw "psql on $id failed: $sql" }
    } finally { $env:PGPASSWORD = $previous }
    return $out
}

# ---- helpers of the recovery scenarios (T12, T13, T15, T22, T24, T25, T26) ----------------------------

function Get-LogPath([string]$id) { return Join-Path $logs ("s{0}.log" -f $id.Substring(1)) }

# First line of the node's current log (written anew at each start) matching the pattern, or $null.
function Find-Log([string]$id, [string]$pattern) {
    return Select-String -Path (Get-LogPath $id) -Pattern $pattern -ErrorAction SilentlyContinue | Select-Object -First 1
}

function Get-LogCount([string]$id, [string]$pattern) {
    return @(Select-String -Path (Get-LogPath $id) -Pattern $pattern -ErrorAction SilentlyContinue).Count
}

# Waits for a log line, prints it into the evidence and returns whether it came.
function Wait-Log([string]$id, [string]$pattern, [int]$seconds = $TimeoutSec) {
    $found = Wait-Until { [bool](Find-Log $id $pattern) } $seconds
    if ($found) { Write-Out "    | $id log: $((Find-Log $id $pattern).Line.Trim())" }
    return $found
}

# Every product of one node: code -> quantity, or $null when the node did not answer.
function Get-Products([string]$id) {
    $r = Invoke-Cli @('inventory', '--node', $id) -Quiet
    if ($r.Code -ne 0) { return $null }
    $items = @{}
    foreach ($line in $r.Lines) {
        if ($line -match '^\s+(\S+) quantity=(-?\d+) ') { $items[$Matches[1]] = [long]$Matches[2] }
    }
    return $items
}

# Empty when both nodes hold the same products with the same quantities, else what differs.
function Compare-Products([string]$a, [string]$b) {
    $left = Get-Products $a
    $right = Get-Products $b
    if ($null -eq $left -or $null -eq $right) { return "no answer from $(if ($null -eq $left) { $a } else { $b })" }
    $diff = @()
    foreach ($code in @($left.Keys + $right.Keys | Sort-Object -Unique)) {
        if ($left[$code] -ne $right[$code]) { $diff += "$code $a=$($left[$code]) $b=$($right[$code])" }
    }
    if ($diff.Count -eq 0) { Write-Out "    | $a and $b hold the same $($left.Count) products and quantities" }
    return ($diff -join '; ')
}

# GetStatus never shows two PRIMARY nodes in the same epoch (T24); checked at each snapshot of a promote scenario.
function Assert-OnePrimaryPerEpoch([string]$when) {
    $status = Get-ClusterStatus
    $primaries = @($ids | Where-Object { $status[$_].Answer -and $status[$_].Role -eq 'PRIMARY' })
    $epochs = @($primaries | ForEach-Object { $status[$_].Epoch })
    $same = @($epochs | Group-Object | Where-Object Count -gt 1)
    $list = ($primaries | ForEach-Object { "$_ epoch $($status[$_].Epoch)" }) -join ', '
    Assert-True "no two PRIMARY nodes in the same epoch ($when): $(if ($list) { $list } else { 'none' })" ($same.Count -eq 0) ''
}

# Runs promote through the CLI and checks that the expected node won with the expected epoch.
function Invoke-Promote([string]$expectedNode, [long]$expectedEpoch) {
    # A promote cannot be undone: from here on the run ends with a reset of the dev cluster.
    $script:NeedsReset = $true
    $r = Invoke-Cli @('promote')
    $ok = $r.Code -eq 0 -and ($r.Lines -match "^promoted: node=$expectedNode new_epoch=$expectedEpoch ").Count -gt 0
    Assert-True "promote chooses $expectedNode (most up to date, ties go to S2, S3, S4) with epoch $expectedEpoch" $ok "exit $($r.Code)"
    if (-not $ok) { throw "promote did not make $expectedNode PRIMARY in epoch $expectedEpoch" }
    $script:Primary = $expectedNode
}

# Sends a write to one node with --node, not to the primary; returns the CLI result.
function Invoke-WriteTo([string]$target, [string[]]$arguments) {
    return Invoke-Cli ($arguments + @('--node', $target))
}

function Get-CommittedSeq($result) {
    $line = $result.Lines | Where-Object { $_ -match '^committed: .* epoch=(\d+) seq=(\d+)' } | Select-Object -First 1
    if (-not $line) { return $null }
    $null = $line -match 'epoch=(\d+) seq=(\d+)'
    return [pscustomobject]@{ Epoch = [long]$Matches[1]; Seq = [long]$Matches[2] }
}

# Port and data directory of the PostgreSQL instance of a node, checked before its database is dropped:
# only the dev databases S1..S4 (5541..5544) may be reset, never TEST (5549) used by the integration tests.
function Assert-DevDatabase([string]$id) {
    if ($id -notin $ids) { throw "refusing to reset '$id': only S1..S4 of the dev cluster" }
    $port = 5540 + [int]$id.Substring(1)
    if ($port -eq 5549 -or $port -lt 5541 -or $port -gt 5544) { throw "refusing to reset ${id}: port $port is not one of 5541..5544" }
    $answer = "$(Invoke-Psql $id 'SHOW port')".Trim()
    if ($answer -ne "$port") { throw "refusing to reset ${id}: localhost:$port answers port $answer" }
    $dir = "$(Invoke-Psql $id 'SHOW data_directory')".Trim()
    if ((Split-Path -Leaf $dir) -ne $id.ToLowerInvariant()) { throw "refusing to reset ${id}: data directory $dir is not the one of $id" }
    Write-Out "  checked: $id database on localhost:$port, data directory ...\$(Split-Path -Leaf $dir) (not TEST 5549)"
}

# Drops and recreates the database of one dev node (local-pg.ps1 reset -Node <id>, never All) while its
# JVM is stopped.
function Reset-NodeDatabase([string]$id) {
    Assert-DevDatabase $id
    Write-Out "  RESET database of $id (localhost:$(5540 + [int]$id.Substring(1))) $(Get-Date -Format 's')" -Color Yellow
    $global:LASTEXITCODE = 0
    & (Join-Path $scripts 'local-pg.ps1') 'reset' -Node $id -Force 6>&1 | ForEach-Object { Write-Out "    | $_" }
    if ($LASTEXITCODE -ne 0) { throw "local-pg.ps1 reset -Node $id failed (exit $LASTEXITCODE)" }
}

# Waits until the node's current log says its startup check opened the gate.
function Wait-StartupDone([string]$id) {
    if (-not (Wait-Until { [bool](Find-Log $id 'startup check done') })) { throw "$id startup check not done after $TimeoutSec s" }
}

# Brings the dev cluster back to the state every scenario starts from: empty databases, S1 PRIMARY in
# epoch 1, S2..S4 REPLICA, all READY, then seeds one product (E2E-SEED-<time>) that reached every node.
function Reset-DevCluster {
    Write-Step "RESET of the dev cluster, $(Get-Date -Format 's'): stop S1..S4, recreate the databases on localhost:5541..5544, start, seed"
    Write-Out '  A promote cannot be undone (docs/thiet-ke.md, section 6), so the run ends by resetting the dev cluster.' -Color Yellow
    foreach ($id in $ids) { Assert-DevDatabase $id }
    # The node logs are written anew at each start: keep a copy next to the evidence first.
    foreach ($id in $ids) {
        Save-NodeLog $id 'end'
    }
    $global:LASTEXITCODE = 0
    & (Join-Path $scripts 'stop-local.ps1') 6>&1 | ForEach-Object { Write-Out "    | $_" }
    Get-ChildItem -Path $logs -Filter 's?.fault' -ErrorAction SilentlyContinue | Remove-Item -Force
    foreach ($id in $ids) { Reset-NodeDatabase $id }
    # Start with the default local peers and ports, whatever PEER_* this console holds.
    $saved = @{}
    foreach ($id in $ids) {
        $saved[$id] = [Environment]::GetEnvironmentVariable("PEER_$id")
        Remove-Item "Env:PEER_$id" -ErrorAction SilentlyContinue
    }
    try {
        $global:LASTEXITCODE = 0
        & (Join-Path $scripts 'run-local.ps1') -TimeoutSec $TimeoutSec 6>&1 | ForEach-Object { Write-Out "    | $_" }
        if ($LASTEXITCODE -ne 0) { throw "run-local.ps1 failed after the reset (exit $LASTEXITCODE)" }
    } finally {
        foreach ($id in $ids) { if ($saved[$id]) { Set-Item "Env:PEER_$id" $saved[$id] } }
    }
    foreach ($id in $ids) { Wait-StartupDone $id }
    $script:Undo.Clear()
    $script:Primary = 'S1'
    $status = Get-ClusterStatus
    $fresh = $status['S1'].Role -eq 'PRIMARY' -and $status['S1'].Epoch -eq 1 -and
        @($ids | Where-Object { $status[$_].Status -eq 'READY' }).Count -eq 4 -and
        @('S2', 'S3', 'S4' | Where-Object { $status[$_].Role -eq 'REPLICA' }).Count -eq 3
    if (-not $fresh) { throw 'after the reset the cluster is not S1 PRIMARY in epoch 1 with S2..S4 READY replicas' }
    Write-Out '  seeding: one product that reaches every node'
    $savedExpected = $script:Expected
    $script:Expected = 0
    try {
        $seed = 'E2E-SEED-{0}' -f (Get-Date -Format 'MMddHHmmss')
        $null = Invoke-Write @('create', $seed, 'E2E seed', 'pcs') 0
        $null = Invoke-Write @('stock-in', $seed, '10') 10
        if (-not (Wait-CaughtUp $ids $seed)) { throw "seed product $seed did not reach every node" }
    } finally { $script:Expected = $savedExpected }
    Show-Snapshot 'after the reset' $seed
    Write-Out "  RESET DONE $(Get-Date -Format 's'): S1 PRIMARY epoch 1, S2..S4 READY, seed product $seed" -Color Yellow
}

function Invoke-T08 {
    $code = New-Product
    if (-not (Wait-CaughtUp @('S2', 'S3') $code)) { throw 'S2, S3 did not catch up before the fault' }
    Show-Snapshot 'before' $code

    Write-Step 'Cut the network from S1 to S2, keep writing on S1'
    Invoke-Fault 'cut' 'S1' @{ Peers = @('S2') }
    $before = (Get-ClusterStatus)['S2'].Applied
    $last = Invoke-Write @('stock-in', $code, '5') 5
    $last = Invoke-Write @('stock-in', $code, '5') 5
    Assert-True 'S1 keeps taking writes and S3 still receives them' (Wait-CaughtUp @('S3') $code) "S3 did not reach seq $last"
    $s2 = (Get-ClusterStatus)['S2']
    Assert-True 'S2 receives nothing while the link is cut' ($s2.Applied -eq $before) "S2 applied=$($s2.Applied), before=$before"
    $failed = Select-String -Path (Join-Path $logs 's1.log') -Pattern 'send failed destination=S2' -Quiet
    Assert-True 'S1 logs failed sends to S2 and keeps them for retry' $failed 'no "send failed destination=S2" in logs\s1.log'
    Show-Snapshot 'during the cut' $code

    Write-Step 'Restore the link'
    Invoke-Fault 'heal' 'S1'
    Assert-True 'S2 catches up after the link is back, nothing lost or doubled' (Wait-CaughtUp @('S2', 'S3') $code) "expected quantity $script:Expected"
    Show-Snapshot 'after' $code
}

# S1's cursor for S2 (replication_progress.last_acked_seq), read from S1's database.
function Get-S1CursorForS2 {
    return [long]"$(Invoke-Psql 'S1' "SELECT last_acked_seq FROM replication_progress WHERE peer_id = 'S2'")"
}

function Get-S2Applied { return [long]"$(Invoke-Psql 'S2' 'SELECT last_applied_seq FROM node_state')" }

function Invoke-T09 {
    $code = New-Product
    $seq = Invoke-Write @('stock-in', $code, '7') 7
    if (-not (Wait-CaughtUp @('S2') $code)) { throw 'S2 did not catch up before the fault' }
    # Durable state before the crash, read from PostgreSQL and not from timing: S2 committed seq and S1
    # stored the ACK for it. Only then is setting the cursor back the exact state of a lost ACK.
    if (-not (Wait-Until { (Get-S2Applied) -ge $seq -and (Get-S1CursorForS2) -ge $seq })) {
        throw "S2 last_applied_seq=$(Get-S2Applied), S1 cursor for S2=$(Get-S1CursorForS2); expected both >= $seq"
    }
    Show-Snapshot 'before' $code

    Write-Step "Crash S1 and S2 with seq $seq committed on S2, then put S1's cursor for S2 back to $($seq - 1) (ACK never arrived)"
    Write-Out '  How: the moment between the commit on S2 and the ACK on S1 is too short to hit, so the state it leaves is'
    Write-Out "  made with psql on S1's database while both nodes are down: replication_progress.last_acked_seq for S2 = seq - 1."
    Invoke-Fault 'stop-node' 'S1'
    Invoke-Fault 'stop-node' 'S2'
    Write-Out "  S1 cursor for S2 before: $(Get-S1CursorForS2)"
    $null = Invoke-Psql 'S1' "UPDATE replication_progress SET last_acked_seq = $($seq - 1), retry_count = 0, next_retry_at = NULL, last_error = NULL WHERE peer_id = 'S2'"
    $cursor = Get-S1CursorForS2
    Write-Out "  S1 cursor for S2 now: $cursor"
    if ($cursor -ne $seq - 1) { throw "S1 cursor for S2 is $cursor after the update, expected $($seq - 1)" }
    $applied = Get-S2Applied
    Assert-True "S2 still has seq $seq after the crash (committed before the ACK)" ($applied -ge $seq) "S2 last_applied_seq=$applied"

    Write-Step 'Start S2, then S1; S1 sends the unacknowledged events again'
    Invoke-Fault 'start-node' 'S2'
    Invoke-Fault 'start-node' 'S1'
    # The resend is proven by S1's cursor for S2 passing seq again, not by waiting a fixed time.
    $acked = Wait-Until { (Get-S1CursorForS2) -ge $seq }
    Assert-True "S1 resent seq $seq and stored S2's answer (cursor for S2 >= $seq)" $acked "S1 cursor for S2=$(Get-S1CursorForS2)"
    $pattern = "acked destination=S2 code=DUPLICATE .*seq=$seq\.\."
    $log = Join-Path $logs 's1.log'
    $null = Wait-Until { Select-String -Path $log -Pattern $pattern -Quiet } 10
    $resent = Select-String -Path $log -Pattern $pattern | Select-Object -First 1
    Assert-True "S2 answered DUPLICATE to the resent seq $seq" ([bool]$resent) "no line matching '$pattern' in logs\s1.log"
    if ($resent) { Write-Out "    | $($resent.Line.Trim())" }
    $after = Get-S2Applied
    Assert-True 'S2 applied nothing again: last_applied_seq unchanged' ($after -eq $applied) "before=$applied after=$after"
    Assert-True 'S2 and S3 are caught up and the quantity is not doubled' (Wait-CaughtUp @('S2', 'S3') $code) "expected quantity $script:Expected"
    Show-Snapshot 'after' $code
}

function Get-S2CursorForS4 { return [long]"$(Invoke-Psql 'S2' "SELECT last_acked_seq FROM replication_progress WHERE peer_id = 'S4'")" }

# "seq event_id" of the events in [from..to] of one node's operation_log, in seq order.
function Get-EventIds([string]$id, [long]$from, [long]$to) {
    return @(Invoke-Psql $id "SELECT seq || ' ' || event_id FROM operation_log WHERE seq BETWEEN $from AND $to ORDER BY seq")
}

# Waits until S4 applied the batch [from..to] and checks how it arrived: one ApplyEvents from S2 acked
# with exactly that range, one APPLIED line on S4 for it, the same event_ids as S1, nothing past it.
function Assert-BatchArrived([long]$from, [long]$to, [string[]]$expectedIds, [string]$what) {
    $arrived = Wait-Until { (Get-NodeApplied 'S4') -ge $to }
    Assert-True "S4 received the $what (last_applied_seq reaches $to)" $arrived "S4 last_applied_seq=$(Get-NodeApplied 'S4')"
    $applied = Get-NodeApplied 'S4'
    Assert-True "S4 stops at the end of the batch: last_applied_seq = $to, not part of the next one" ($applied -eq $to) "S4 last_applied_seq=$applied"
    $range = "seq=$from\.\.$to "
    Assert-True "S2 sent the batch seq $from..$to in one ApplyEvents and S4 acked it" (Wait-Log 'S2' "acked destination=S4 code=APPLIED .*$range" 10) "no 'acked destination=S4 code=APPLIED ... $range' in logs\s2.log"
    Assert-True "S4 applied seq $from..$to in one transaction" (Wait-Log 'S4' "APPLIED source=S2 .*$range" 10) "no 'APPLIED source=S2 ... $range' in logs\s4.log"
    $onS4 = Get-EventIds 'S4' $from $to
    Assert-True "the batch members are unchanged: S4 holds the same $($expectedIds.Count) event_ids at seq $from..$to" (($onS4 -join ',') -eq ($expectedIds -join ',')) "expected [$($expectedIds -join ', ')] got [$($onS4 -join ', ')]"
    $onS4 | ForEach-Object { Write-Out "    | S4 $_" }
}

function Invoke-T10 {
    $n = [int]"$(Invoke-Psql 'S2' 'SELECT batch_size FROM replication_policy')"
    if ($n -lt 2) { throw "T10 needs batchSize >= 2 (an open batch S4 waits for); S2 has batch_size=$n" }
    $code = New-Product
    if (-not (Wait-CaughtUp $ids $code)) { throw 'cluster did not catch up before the test' }
    # Every write below is one business event, so a batch is n writes. Wait-CaughtUp left S4 at the end
    # of a batch: S2's cursor for S4 is where the next batch starts.
    $base = Get-NodeApplied 'S1'
    if (-not (Wait-Until { (Get-S2CursorForS4) -eq $base })) { throw "S2 cursor for S4 is $(Get-S2CursorForS4), expected $base" }
    Write-Out "  batchSize=$n, S4 and S2's cursor for S4 at seq $base"
    Show-Snapshot 'before' $code

    Write-Step "A. Restart S2 while S4's batch is still filling: $($n - 1) of $n events before the crash, the last one while S2 is down"
    $last = $base
    for ($i = 1; $i -lt $n; $i++) { $last = Invoke-Write @('stock-in', $code, '1') 1 }
    if (-not (Wait-Until { (Get-NodeApplied 'S2') -ge $last })) { throw "S2 did not apply seq $last" }
    # A batch is sent only when full (docs/thiet-ke.md section 4). S4 must stay at $base for several passes
    # of S2's replication worker (poll interval read from its log), not for a fixed time. A partial send
    # that came later would still fail the checks of Assert-BatchArrived (one ApplyEvents, n members).
    $poll = Find-Log 'S2' 'replication worker started \(poll=(\d+) ms\)'
    $pollMs = if ($poll -and $poll.Line -match 'poll=(\d+) ms') { [int]$Matches[1] } else { 500 }
    $windowMs = [Math]::Max(3000, 10 * $pollMs)
    $sent = Wait-Until { (Get-NodeApplied 'S4') -ne $base -or (Get-S2CursorForS4) -ne $base } ([int][Math]::Ceiling($windowMs / 1000))
    Assert-True "S4 still waits: $($n - 1) events are not a batch (S4 and S2 cursor for S4 stay at $base for $windowMs ms, 10 polls of $pollMs ms)" (-not $sent) "S4=$(Get-NodeApplied 'S4') cursor=$(Get-S2CursorForS4)"
    Invoke-Fault 'stop-node' 'S2'
    $end = Invoke-Write @('stock-in', $code, '1') 1
    Assert-True 'S1 keeps taking writes and S3 receives them while S2 is down' (Wait-CaughtUp @('S3') $code) "expected quantity $script:Expected"
    Assert-True "S4 got nothing while S2 was down (S4 at $base)" ((Get-NodeApplied 'S4') -eq $base) "S4=$(Get-NodeApplied 'S4')"
    $members = Get-EventIds 'S1' ($base + 1) $end
    Invoke-Fault 'start-node' 'S2'
    Assert-True "S2 catches up with S1 after the restart (seq $end)" (Wait-Until { (Get-NodeApplied 'S2') -ge $end }) "S2=$(Get-NodeApplied 'S2')"
    Assert-BatchArrived ($base + 1) $end $members 'batch filled across the restart'
    Show-Snapshot 'after A' $code

    Write-Step "B. Restart S2 while a full batch is selected but not delivered: S4 down, S2 retries it"
    $base = $end
    Invoke-Fault 'stop-node' 'S4'
    for ($i = 1; $i -le $n; $i++) { $end = Invoke-Write @('stock-in', $code, '1') 1 }
    if (-not (Wait-Until { (Get-NodeApplied 'S2') -ge $end })) { throw "S2 did not apply seq $end" }
    $range = "seq=$($base + 1)\.\.$end "
    Assert-True "S2 selected the batch seq $($base + 1)..$end and keeps retrying it" (Wait-Log 'S2' "send failed destination=S4 .*$range") "no 'send failed destination=S4 ... $range' in logs\s2.log"
    $members = Get-EventIds 'S2' ($base + 1) $end
    $members | ForEach-Object { Write-Out "    | S2 batch $_" }
    Assert-True "S2's cursor for S4 did not move (still $base)" ((Get-S2CursorForS4) -eq $base) "cursor=$(Get-S2CursorForS4)"
    Invoke-Fault 'stop-node' 'S2'
    # One more event while S2 is down: after the restart it must start the next batch, not join this one.
    $extra = Invoke-Write @('stock-in', $code, '1') 1
    Invoke-Fault 'start-node' 'S2'
    Assert-True "S2 catches up with S1 after the restart (seq $extra)" (Wait-Until { (Get-NodeApplied 'S2') -ge $extra }) "S2=$(Get-NodeApplied 'S2')"
    Assert-True "after the restart S2 retries the same batch seq $($base + 1)..$end (seq $extra not added)" (Wait-Log 'S2' "send failed destination=S4 .*$range") "no 'send failed destination=S4 ... $range' in the new logs\s2.log"
    Assert-True "S4 got nothing while it was down (S4 at $base)" ((Get-NodeApplied 'S4') -eq $base) "S4=$(Get-NodeApplied 'S4')"
    Invoke-Fault 'start-node' 'S4'
    Assert-BatchArrived ($base + 1) $end $members 'batch selected before the restart'

    Write-Step 'Nothing lost or counted twice: every node catches up with the same quantity'
    Assert-True 'S1..S4 have the same seq and quantity' (Wait-CaughtUp $ids $code) "expected quantity $script:Expected"
    Show-Snapshot 'after' $code
}

function Invoke-T16 {
    $code = New-Product
    if (-not (Wait-CaughtUp $ids $code)) { throw 'cluster did not catch up before the test' }
    Show-Snapshot 'before' $code

    foreach ($id in $ids) {
        Write-Step "Stop node $id alone"
        $others = @($ids | Where-Object { $_ -ne $id })
        $pids = @{}
        foreach ($o in $others) { $pids[$o] = Get-NodePid $o }
        Invoke-Fault 'stop-node' $id
        $status = Get-ClusterStatus
        Assert-True "$id no longer answers" (-not $status[$id].Answer) ''
        $alive = @($others | Where-Object { $status[$_].Answer -and $status[$_].Status -eq 'READY' -and (Get-Process -Id $pids[$_] -ErrorAction SilentlyContinue) })
        Assert-True "$($others -join ', ') keep running in their own processes" ($alive.Count -eq $others.Count) "running: $($alive -join ', ')"
        Invoke-Fault 'start-node' $id
        Assert-True "$id is READY again" ((Get-ClusterStatus)[$id].Status -eq 'READY') ''
    }
    foreach ($id in $ids) {
        Write-Step "Stop the database of $id alone"
        $others = @($ids | Where-Object { $_ -ne $id })
        Invoke-Fault 'stop-db' $id
        $port = 5540 + [int]$id.Substring(1)
        Assert-True "PostgreSQL of $id (port $port) is down" (-not (Test-PortListening $port)) ''
        $dbs = @($others | Where-Object { Test-PortListening (5540 + [int]$_.Substring(1)) })
        Assert-True "databases of $($others -join ', ') keep running" ($dbs.Count -eq $others.Count) "running: $($dbs -join ', ')"
        $status = Get-ClusterStatus
        $ready = @($others | Where-Object { $status[$_].Answer -and $status[$_].Status -eq 'READY' })
        Assert-True "nodes $($others -join ', ') keep answering READY" ($ready.Count -eq $others.Count) "READY: $($ready -join ', ')"
        Write-Out ("  {0} itself: {1}" -f $id, $(if ($status[$id].Answer) { "status=$($status[$id].Status)" } else { $status[$id].Error }))
        Invoke-Fault 'start-db' $id
        Assert-True "$id answers READY after its database is back" (Wait-Until { (Get-ClusterStatus)[$id].Status -eq 'READY' }) ''
    }

    Write-Step 'The cluster still works: one more write reaches every node'
    $null = Invoke-Write @('stock-in', $code, '1') 1
    Assert-True 'every node caught up with the same quantity' (Wait-CaughtUp $ids $code) "expected quantity $script:Expected"
    Show-Snapshot 'after' $code
}

function Invoke-T21 {
    $other = if ($Node -eq 'S3') { 'S4' } else { 'S3' }
    $code = New-Product
    if (-not (Wait-CaughtUp $ids $code)) { throw 'cluster did not catch up before the fault' }
    Show-Snapshot 'before' $code

    Write-Step "Stop $Node, keep writing on S1"
    Invoke-Fault 'stop-node' $Node
    $before = (Get-Stock $code)[$Node]
    foreach ($q in 1, 2, 3) { $null = Invoke-Write @('stock-in', $code, "$q") $q }
    Assert-True "S1, S2 and $other keep working and catch up" (Wait-CaughtUp @('S2', $other) $code) "expected quantity $script:Expected"
    Assert-True "$Node is down" (-not (Get-ClusterStatus)[$Node].Answer) ''
    Show-Snapshot "$Node down" $code

    Write-Step "Start $Node again"
    Invoke-Fault 'start-node' $Node
    Assert-True "$Node catches up: same seq and quantity as S1, nothing lost or doubled" (Wait-CaughtUp $ids $code) "expected quantity $script:Expected, $Node had $($before.Quantity) when stopped"
    Show-Snapshot 'after' $code
}

function Get-NodeApplied([string]$id) { return [long]"$(Invoke-Psql $id 'SELECT last_applied_seq FROM node_state')" }

function Invoke-T12 {
    $code = New-Product
    if (-not (Wait-CaughtUp $ids $code)) { throw 'cluster did not catch up before the fault' }
    Show-Snapshot 'before' $code

    Write-Step 'Part 1, lost database: stop S3, recreate its empty database, keep writing on S1'
    Invoke-Fault 'stop-node' 'S3'
    Reset-NodeDatabase 'S3'
    Assert-True 'the database of S3 is empty (last_applied_seq 0 or no node_state yet)' (-not "$(Invoke-Psql 'S3' "SELECT to_regclass('node_state')")".Trim()) ''
    foreach ($q in 2, 3) { $null = Invoke-Write @('stock-in', $code, "$q") $q }
    Invoke-Fault 'start-node' 'S3'
    Assert-True 'S3 starts as RESTORING: tables cleared, replay begins' (Wait-Log 'S3' 'replica started with last_applied_seq=0; cleared tables and marked RESTORING') ''
    Assert-True 'S3 replays the whole log from seq 1' (Wait-Log 'S3' 'replay applied source=S1 seq=1\.\.') ''
    Assert-True 'S3 becomes READY only after the replay' (Wait-Log 'S3' 'recovery completed RESTORING -> READY') ''
    Assert-True 'S3 caught up with S1: same seq and quantity' (Wait-CaughtUp @('S3') $code) "expected quantity $script:Expected"
    $diff = Compare-Products 'S1' 'S3'
    Assert-True 'every product on S3 matches S1' (-not $diff) $diff
    Show-Snapshot 'after the replay' $code

    Write-Step 'Part 2, S3 stopped during a replay: it resumes from last_applied_seq + 1'
    Write-Out '  How: a replay page of up to 500 events commits in one transaction, too fast to stop the JVM between two'
    Write-Out '  pages on purpose. The state a stop between two pages leaves (RESTORING, last_applied_seq = k, rows of'
    Write-Out '  1..k) is made instead: S3 is stopped at seq k, S1 takes more writes, then psql sets S3 to RESTORING.'
    Invoke-Fault 'stop-node' 'S3'
    $k = Get-NodeApplied 'S3'
    foreach ($q in 4, 5) { $null = Invoke-Write @('stock-in', $code, "$q") $q }
    $null = Invoke-Psql 'S3' "UPDATE node_state SET status = 'RESTORING'"
    $state = "$(Invoke-Psql 'S3' 'SELECT status, last_applied_seq FROM node_state')".Trim()
    Write-Out "  S3 node_state now: $state (S1 issued $((Get-ClusterStatus)['S1'].Issued))"
    if ($state -ne "RESTORING|$k") { throw "S3 node_state is '$state', expected RESTORING|$k" }
    Invoke-Fault 'start-node' 'S3'
    $first = $k + 1
    Assert-True "S3 resumes the replay at seq $first, not from 1" (Wait-Log 'S3' "replay applied source=S1 seq=$first\.\.") ''
    Assert-True 'S3 does not replay from seq 1 again' (-not (Find-Log 'S3' 'replay applied source=S1 seq=1\.\.')) ''
    Assert-True 'S3 becomes READY after the replay' (Wait-Log 'S3' 'recovery completed RESTORING -> READY') ''
    Assert-True 'S3 caught up, nothing applied twice' (Wait-CaughtUp @('S3') $code) "expected quantity $script:Expected"
    $diff = Compare-Products 'S1' 'S3'
    Assert-True 'every product on S3 matches S1' (-not $diff) $diff
    Show-Snapshot 'after the resumed replay' $code

    Write-Step 'Part 3, wrong stock on S3: the invariant check quarantines S3, which replays and matches again'
    $replays = Get-LogCount 'S3' 'recovery completed RESTORING -> READY'
    Write-Out "  How: psql on S3 adds 777 to inventory.quantity of $code (the stock_in/stock_out rows are unchanged)."
    $null = Invoke-Psql 'S3' "UPDATE inventory SET quantity = quantity + 777 WHERE product_code = '$code'"
    Write-Out "  S3 quantity now: $("$(Invoke-Psql 'S3' "SELECT quantity FROM inventory WHERE product_code = '$code'")".Trim()), expected $script:Expected"
    Assert-True 'the invariant check finds the wrong stock and quarantines S3 (checks every 30 s)' (Wait-Log 'S3' 'invariant check failed; quarantined' 45) ''
    Assert-True 'S3 goes from QUARANTINED to RESTORING' (Wait-Log 'S3' 'quarantined replica transitioned QUARANTINED -> RESTORING') ''
    Assert-True 'S3 is READY again after a new replay' (Wait-Until { (Get-LogCount 'S3' 'recovery completed RESTORING -> READY') -gt $replays -and (Get-ClusterStatus)['S3'].Status -eq 'READY' }) ''
    Assert-True 'S3 shows the right quantity again' (Wait-CaughtUp $ids $code) "expected quantity $script:Expected"
    $diff = Compare-Products 'S1' 'S3'
    Assert-True 'every product on S3 matches S1' (-not $diff) $diff
    Show-Snapshot 'after' $code
}

# Common start of T13 and T15: S1 takes an update that reaches no replica, crashes, and S2 is promoted.
# Returns the seq of the update that only S1 has. With -Verify the checks of T13 before promote are made.
function Initialize-PromotedS2([string]$code, [switch]$Verify) {
    if ($Verify) {
        Write-Step 'Promote while S1 still answers GetStatus'
        $r = Invoke-Cli @('promote')
        Assert-True 'promote is refused while the primary is serving' ($r.Code -ne 0 -and ($r.Lines -match 'promote refused').Count -gt 0) "exit $($r.Code)"
        $status = Get-ClusterStatus
        Assert-True 'nothing changed: S1 still PRIMARY in epoch 1' ($status['S1'].Role -eq 'PRIMARY' -and $status['S1'].Epoch -eq 1) ''
    }

    Write-Step 'Latest update reaches no replica: cut S1 from S2 and S3, write, then crash S1'
    Invoke-Fault 'cut' 'S1' @{ Peers = @('S2', 'S3') }
    $last = Invoke-Write @('stock-out', $code, '3') -3
    # S1 has tried to send seq $last to S2 and S3 (S3 after its delay) and failed: from then on, the
    # replicas not having it is the result of the cut, not of a check made too early. S4 gets whole
    # batches only (batchSize 3), so the update waits in its open batch.
    $tried = Wait-Until { @('S2', 'S3' | Where-Object { Find-Log 'S1' "send failed destination=$_ epoch=\d+ seq=\d+\.\.$last " }).Count -eq 2 }
    Assert-True "S1 tried to send seq $last to S2 and S3 and failed" $tried "no 'send failed destination=S2/S3 ... seq=..$last' in logs\s1.log"
    $status = Get-ClusterStatus
    $behind = @('S2', 'S3', 'S4' | Where-Object { $status[$_].Applied -lt $last }).Count -eq 3
    Assert-True "seq $last is only on S1" $behind ''
    Invoke-Fault 'stop-node' 'S1'
    Show-Snapshot 'S1 down' $code

    if ($Verify) {
        Write-Step 'Before promote: writes refused, replicas still serve reads'
        $r = Invoke-Cli @('stock-in', $code, '1')
        Assert-True 'a write is refused while there is no primary' ($r.Code -ne 0) "exit $($r.Code)"
        foreach ($id in 'S2', 'S3', 'S4') {
            $r = Invoke-Cli @('inventory', $code, '--node', $id)
            Assert-True "$id serves reads" ($r.Code -eq 0 -and ($r.Lines -match "node=$id ").Count -gt 0) "exit $($r.Code)"
        }
    }

    Write-Step ('Promote: S2, S3 and S4 stopped at seq {0} (seq {1} waits in the open batch for S4)' -f ($last - 1), $last)
    Invoke-Promote 'S2' 2
    # seq $last existed only on S1: it is lost, the expected quantity no longer counts it.
    $script:Expected += 3
    $status = Get-ClusterStatus
    Assert-True 'S2 is PRIMARY READY in epoch 2' ($status['S2'].Role -eq 'PRIMARY' -and $status['S2'].Epoch -eq 2 -and $status['S2'].Status -eq 'READY') ''
    Assert-OnePrimaryPerEpoch 'after the promote'
    return $last
}

function Invoke-T13 {
    $code = New-Product
    if (-not (Wait-CaughtUp @('S2', 'S3', 'S4') $code)) { throw 'replicas did not catch up before the fault' }
    Show-Snapshot 'before' $code
    $null = Initialize-PromotedS2 $code -Verify

    Write-Step 'After promote: S2 takes writes, S3 and S4 follow S2'
    $r = Invoke-Cli @('stock-in', $code, '4')
    $c = Get-CommittedSeq $r
    Assert-True 'a write is committed by S2 in epoch 2' ($r.Code -eq 0 -and $c -and $c.Epoch -eq 2 -and ($r.Lines -match '^committed: node=localhost:9102 ').Count -gt 0) "exit $($r.Code)"
    if ($r.Code -eq 0) { $script:Expected += 4 }
    Assert-True 'S3 and S4 catch up with S2' (Wait-CaughtUp @('S3', 'S4') $code) "expected quantity $script:Expected"
    $diff = Compare-Products 'S2' 'S3'
    Assert-True 'every product on S3 matches S2' (-not $diff) $diff
    Assert-OnePrimaryPerEpoch 'at the end'
    Show-Snapshot 'after' $code
}

function Invoke-T15 {
    $code = New-Product
    if (-not (Wait-CaughtUp $ids $code)) { throw 'cluster did not catch up before the fault' }
    Show-Snapshot 'before' $code
    $last = Initialize-PromotedS2 $code
    $null = Invoke-Write @('stock-in', $code, '4') 4
    if (-not (Wait-CaughtUp @('S3', 'S4') $code)) { throw 'S3, S4 did not catch up with S2' }
    Show-Snapshot 'S2 primary, S1 down' $code

    Write-Step 'The old primary S1 comes back with its normal peers and port'
    Invoke-Fault 'heal' 'S1'
    Assert-True 'S1 sees epoch 2 at its startup check and steps down' ([bool](Wait-Log 'S1' 'startup check done: STEP_DOWN')) ''
    $s1 = (Get-ClusterStatus)['S1']
    Assert-True "S1 answers as REPLICA, not PRIMARY (role=$($s1.Role) status=$($s1.Status))" ($s1.Answer -and $s1.Role -eq 'REPLICA') ''
    Assert-True 'S1 lists the update it kept alone before discarding it' (Wait-Log 'S1' 'LOST UPDATES report \(old_epoch=1 new_epoch=2 .*\): 1 event\(s\) discarded') ''
    Assert-True "the list names seq $last (stock-out 3)" (Wait-Log 'S1' "LOST UPDATE epoch=1 seq=$last type=STOCK_OUT ") ''
    Assert-True 'S1 replays from S2 and becomes READY' (Wait-Log 'S1' 'recovery completed RESTORING -> READY epoch=2') ''
    Assert-True 'S1 caught up with S2: same seq and quantity' (Wait-CaughtUp @('S1', 'S3', 'S4') $code) "expected quantity $script:Expected"
    $diff = Compare-Products 'S2' 'S1'
    Assert-True 'every product on S1 matches S2' (-not $diff) $diff

    Write-Step 'A write sent to S1 itself is refused'
    $r = Invoke-WriteTo 'S1' @('stock-in', $code, '1')
    Assert-True 'S1 refuses the write with FAILED_PRECONDITION' ($r.Code -ne 0 -and ($r.Lines -match 'FAILED_PRECONDITION').Count -gt 0) "exit $($r.Code)"
    Assert-True 'the refused write changed nothing' (Wait-CaughtUp $ids $code) "expected quantity $script:Expected"
    Assert-OnePrimaryPerEpoch 'at the end'
    Show-Snapshot 'after' $code
}

# Common start of T22 and T26: S1 keeps running as PRIMARY of epoch 1 but on port 9111 with S2 cut, so the
# CLI and S2 cannot reach it while it can still send to S3 and S4; then S2 is promoted.
function Initialize-IsolatedS1([string]$code, [switch]$DeferPrimaryCheck) {
    Write-Step 'Isolate S1: it moves to port 9111 (CLI and peers do not know it) and cannot reach S2; S3, S4 still answer it'
    Invoke-Fault 'cut' 'S1' @{ Peers = @('S2'); GrpcPort = 9111 }
    $status = Get-ClusterStatus
    Assert-True 'S1 no longer answers on localhost:9101' (-not $status['S1'].Answer) ''
    $r = Invoke-Cli @('status', 'localhost:9111')
    Assert-True 'S1 is still PRIMARY of epoch 1 on localhost:9111' (($r.Lines -match 'node=S1 role=PRIMARY epoch=1 ').Count -gt 0) ''
    Write-Step 'Promote: S2, S3, S4 are at the same seq'
    Invoke-Promote 'S2' 2
    # T22 writes to S1 first: each CLI call costs 1-2 s of the window before S3 knows epoch 2.
    if (-not $DeferPrimaryCheck) { Assert-OnePrimaryPerEpoch 'after the promote (S1 on 9111 is not seen by GetStatus of the CLI)' }
}

function Invoke-T22 {
    # S1 learns epoch 2 from its idle GetStatus probe of S3 (every 5 s, docs/thiet-ke.md section 4) about 1 s
    # after S3 does, faster than the script can see S3 at epoch 2 and send a write. So the write goes to S1
    # right after the promote, while S3 is still in epoch 1: S1 holds the event for its 5 s delay to S3 and,
    # with an event pending, does not probe S3 as idle; S2's EPOCH_START (same 5 s delay, sent at the
    # promote) reaches S3 first, so S1's event finds S3 in epoch 2. If S1 still stepped down before the write
    # came (the StepDown outcome of T26), the attempt is not a failure of the node: the cluster is reset and
    # the attempt starts again.
    $maxAttempts = 3
    for ($attempt = 1; $attempt -le $maxAttempts; $attempt++) {
        $checksBefore = $script:Checks
        $failuresBefore = $script:Failures
        $script:Expected = 0
        if ($attempt -gt 1) { Write-Step "T22 attempt $attempt of ${maxAttempts}" }
        $code = New-Product
        if (-not (Wait-CaughtUp $ids $code)) { throw 'cluster did not catch up before the fault' }
        Show-Snapshot 'before' $code
        Initialize-IsolatedS1 $code -DeferPrimaryCheck

        Write-Step 'Right after the promote the old primary S1 still takes a write; its event, held 5 s, reaches S3 after epoch 2 does'
        $r = Invoke-WriteTo 'localhost:9111' @('stock-in', $code, '6')
        $c = Get-CommittedSeq $r
        if ($c) {
            Assert-OnePrimaryPerEpoch 'after the promote (S1 on 9111 is not seen by GetStatus of the CLI)'
            Assert-True 'S3 receives EPOCH_START of epoch 2 from S2 (after its 5 s delay)' (Wait-Until { (Get-ClusterStatus)['S3'].Epoch -eq 2 }) ''
        }
        $probeWon = -not $c -and $script:Failures -eq $failuresBefore -and
            [bool](Find-Log 'S1' 'stepping down PRIMARY -> REPLICA \(QUARANTINED\): observed_epoch=2 > local_epoch=1 peer=S3 via=GetStatus')
        if (-not $probeWon) { break }
        Write-Out "  attempt ${attempt}: S1 stepped down from its idle GetStatus probe of S3 before the write came (race lost, not a node failure)" -Color Yellow
        if ($attempt -eq $maxAttempts) { break }
        Write-Out "  the $($script:Checks - $checksBefore) checks of this attempt are not counted; reset and try again" -Color Yellow
        $script:Checks = $checksBefore
        foreach ($id in $ids) { Save-NodeLog $id "attempt$attempt" }
        Reset-DevCluster
    }
    Assert-True 'S1, cut off, still commits a write in epoch 1 (it will be lost)' ($r.Code -eq 0 -and $c -and $c.Epoch -eq 1) "exit $($r.Code)"
    if (-not $c) { throw 'S1 did not commit the write' }
    Assert-True "S3 refuses S1's event seq $($c.Seq) of epoch 1 with STALE_EPOCH" (Wait-Log 'S3' "STALE_EPOCH source=S1 sender_epoch=1 epoch=2 seq=$($c.Seq)\.\.") ''
    Assert-True 'S1 learns of epoch 2 from that answer and steps down at once' (Wait-Log 'S1' 'stepping down PRIMARY -> REPLICA \(QUARANTINED\): observed_epoch=2 > local_epoch=1 peer=S3') ''
    $r = Invoke-WriteTo 'localhost:9111' @('stock-in', $code, '1')
    Assert-True 'a write sent to S1 is refused (UNAVAILABLE while it is QUARANTINED)' ($r.Code -ne 0 -and ($r.Lines -match 'UNAVAILABLE').Count -gt 0) "exit $($r.Code)"
    $s3 = (Get-Stock $code)['S3']
    Assert-True "S3 did not take S1's write (quantity $($s3.Quantity), expected $script:Expected)" ($s3 -and $s3.Quantity -eq $script:Expected) ''
    Show-Snapshot 'S1 stepped down, still cut off' $code

    Write-Step 'S1 is reconnected: it lists its lost write, replays from S2 and matches'
    Invoke-Fault 'heal' 'S1'
    Assert-True "S1 lists seq $($c.Seq) (stock-in 6) as lost" (Wait-Log 'S1' "LOST UPDATE epoch=1 seq=$($c.Seq) type=STOCK_IN ") ''
    Assert-True 'S1 replays from S2 and becomes READY' (Wait-Log 'S1' 'recovery completed RESTORING -> READY epoch=2') ''
    Assert-True 'every node caught up with S2' (Wait-CaughtUp @('S1', 'S3', 'S4') $code) "expected quantity $script:Expected"
    $diff = Compare-Products 'S2' 'S1'
    Assert-True 'every product on S1 matches S2' (-not $diff) $diff
    $r = Invoke-WriteTo 'S1' @('stock-in', $code, '1')
    Assert-True 'a write sent to the old primary S1, now a READY replica, is refused with FAILED_PRECONDITION' ($r.Code -ne 0 -and ($r.Lines -match 'FAILED_PRECONDITION').Count -gt 0) "exit $($r.Code)"
    Assert-True 'the refused writes changed nothing' (Wait-CaughtUp $ids $code) "expected quantity $script:Expected"
    Assert-OnePrimaryPerEpoch 'at the end'
    Show-Snapshot 'after' $code
}

# T26 forced into the third outcome: S1 learns epoch 2 from its idle GetStatus probe of S3 (every 5 s,
# docs/thiet-ke.md section 4) before it takes any write, so it steps down and the write is refused.
function Invoke-T26StepDown([string]$code) {
    Write-Step 'Forced branch StepDown: wait until S3 knows epoch 2, then for the idle GetStatus probe of S1'
    Assert-True 'S3 receives EPOCH_START of epoch 2 from S2 (after its 5 s delay)' (Wait-Until { (Get-ClusterStatus)['S3'].Epoch -eq 2 }) ''
    Assert-True 'S1 learns epoch 2 from GetStatus of S3 and steps down before any write' (Wait-Log 'S1' 'stepping down PRIMARY -> REPLICA \(QUARANTINED\): observed_epoch=2 > local_epoch=1 peer=S3 via=GetStatus' 30) ''
    Write-Out '  outcome at S1: STEP_DOWN before the write (forced)'
    $r = Invoke-WriteTo 'localhost:9111' @('stock-in', $code, '6')
    Assert-True 'a write sent to S1 is refused (UNAVAILABLE while it is QUARANTINED), nothing committed' ($r.Code -ne 0 -and -not (Get-CommittedSeq $r) -and ($r.Lines -match 'UNAVAILABLE').Count -gt 0) "exit $($r.Code)"
    Assert-True 'S3 got no event from S1 (no STALE_EPOCH, no CONFLICT)' (-not (Find-Log 'S3' 'STALE_EPOCH source=S1 |CONFLICT source=')) ''
    Assert-True 'S3 ends with the same data as S2' (Wait-CaughtUp @('S3') $code) "expected quantity $script:Expected"
    $diff = Compare-Products 'S2' 'S3'
    Assert-True 'every product on S3 matches S2' (-not $diff) $diff
    Show-Snapshot 'S1 stepped down, still cut off' $code

    Write-Step 'S1 is reconnected: nothing was lost, it replays from S2 and matches'
    Invoke-Fault 'heal' 'S1'
    Assert-True 'S1 reports no lost update' (Wait-Log 'S1' 'LOST UPDATES report \(old_epoch=1 new_epoch=2 .*\): 0 lost updates') ''
    Assert-True 'S1 replays from S2 and becomes READY' (Wait-Log 'S1' 'recovery completed RESTORING -> READY epoch=2') ''
    Assert-True 'every node caught up with S2' (Wait-CaughtUp @('S1', 'S3', 'S4') $code) "expected quantity $script:Expected"
    $diff = Compare-Products 'S2' 'S1'
    Assert-True 'every product on S1 matches S2' (-not $diff) $diff
    Assert-OnePrimaryPerEpoch 'at the end'
    Show-Snapshot 'after' $code
}

function Invoke-T26 {
    $code = New-Product
    if (-not (Wait-CaughtUp $ids $code)) { throw 'cluster did not catch up before the fault' }
    Show-Snapshot 'before' $code
    if ($T26Branch -eq 'StepDown') {
        Initialize-IsolatedS1 $code
        Invoke-T26StepDown $code
        return
    }

    # With the default 5 s, S3 learns epoch 2 about 5 s after the promote; a write of S1 that comes later
    # may find S1 already stepped down by its idle GetStatus probe of S3 (the StepDown branch). With 30 s
    # on the S3 route of every node, S3 learns epoch 2 only at promote + 30 s, and S1's event, committed
    # after the promote and held as long, arrives after S2's EPOCH_START: STALE_EPOCH every time.
    Write-Step 'Make the order certain: delaySeconds of the S3 route = 30 s on S1 and S2 before S1 is cut off'
    $script:NeedsReset = $true
    $r = Invoke-Cli @('set-delay', '30')
    Assert-True 'set-delay 30 is accepted by the primary S1' ($r.Code -eq 0 -and ($r.Lines -match '^accepted: ').Count -gt 0) "exit $($r.Code)"
    $policySql = "SELECT (SELECT delay_seconds FROM replication_policy WHERE singleton) || ' ' || COALESCE((SELECT max(seq) FROM operation_log WHERE operation_type = 'POLICY_CHANGE'), 0)"
    $s1Policy = "$(Invoke-Psql 'S1' $policySql)".Trim()
    Write-Out "    | S1 delay_seconds and POLICY_CHANGE seq: $s1Policy"
    Assert-True 'S1 stored delay_seconds = 30 with its POLICY_CHANGE event' ($s1Policy -match '^30 [1-9]\d*$') $s1Policy
    $script:s2Policy = ''
    $same = Wait-Until { $script:s2Policy = "$(Invoke-Psql 'S2' $policySql)".Trim(); $script:s2Policy -eq $s1Policy }
    Write-Out "    | S2 delay_seconds and POLICY_CHANGE seq: $script:s2Policy"
    Assert-True 'S2 applied the same POLICY_CHANGE (delay_seconds = 30) before S1 is cut off' $same "S1: $s1Policy, S2: $script:s2Policy"
    if (-not $same) { throw 'S2 did not apply delay_seconds = 30' }
    Initialize-IsolatedS1 $code

    Write-Step 'After the promote, the isolated S1 takes a write and sends it to S3 30 s later, after S2''s EPOCH_START'
    $r = Invoke-WriteTo 'localhost:9111' @('stock-in', $code, '6')
    $c = Get-CommittedSeq $r
    if (-not $c) {
        $probe = Find-Log 'S1' 'stepping down PRIMARY -> REPLICA .* via=GetStatus'
        if ($probe) {
            Write-Out '  outcome at S1: STEP_DOWN before the write: its idle GetStatus probe saw epoch 2 on S3 first' -Color Yellow
            Write-Out "    | S1 log: $($probe.Line.Trim())"
        }
    }
    Assert-True 'S1, cut off, still commits a write in epoch 1' ($r.Code -eq 0 -and $c -and $c.Epoch -eq 1) "exit $($r.Code)"
    if (-not $c) { throw 'S1 did not commit the write' }
    $s3 = (Get-ClusterStatus)['S3']
    Assert-True "S3 still at epoch 1 after S1's commit: the order is set up (epoch=$($s3.Epoch))" ($s3.Answer -and $s3.Epoch -eq 1) 'the write came more than 30 s after the promote; the run does not show T26'
    $stale = "STALE_EPOCH source=S1 sender_epoch=1 epoch=2 seq=$($c.Seq)\.\."
    $conflict = 'CONFLICT source='
    $seen = Wait-Until { [bool](Find-Log 'S3' $stale) -or [bool](Find-Log 'S3' $conflict) } 90
    $branch = if (Find-Log 'S3' $stale) { 'STALE_EPOCH: S3 refused the event at once' } elseif ($seen) { 'CONFLICT: S3 applied it first (not expected with the 30 s order)' } else { 'none' }
    Write-Out "  outcome at S3: $branch"
    Assert-True "S3 refuses S1's event seq $($c.Seq) of epoch 1 with STALE_EPOCH" ([bool](Find-Log 'S3' $stale)) $branch
    if (Find-Log 'S3' $stale) { Write-Out "    | S3 log: $((Find-Log 'S3' $stale).Line.Trim())" }
    Assert-True 'S1 learns of epoch 2 from that answer and steps down' (Wait-Log 'S1' 'stepping down PRIMARY -> REPLICA \(QUARANTINED\): observed_epoch=2 > local_epoch=1 peer=S3 via=ApplyEvents') ''
    # The 30 s delay only orders S1's event after EPOCH_START on S3. The rest of the run uses 5 s again: an S4
    # batch counts business events only, and with 30 s every stock-in that fills it keeps S3 behind for 30 s,
    # so the catch-up below would not end within -TimeoutSec.
    $r = Invoke-Cli @('set-delay', '5')
    Assert-True 'set-delay 5 is accepted by the new primary S2 (normal delay for the rest of the run)' ($r.Code -eq 0 -and ($r.Lines -match '^accepted: ').Count -gt 0) "exit $($r.Code)"
    Assert-True 'S3 ends with the same data as S2' (Wait-CaughtUp @('S3') $code) "expected quantity $script:Expected"
    $diff = Compare-Products 'S2' 'S3'
    Assert-True 'every product on S3 matches S2' (-not $diff) $diff
    Show-Snapshot 'S1 still cut off' $code

    Write-Step 'S1 is reconnected: the write is listed as lost'
    Invoke-Fault 'heal' 'S1'
    Assert-True "S1 lists seq $($c.Seq) (stock-in 6) as lost" (Wait-Log 'S1' "LOST UPDATE epoch=1 seq=$($c.Seq) type=STOCK_IN ") ''
    Assert-True 'every node caught up with S2' (Wait-CaughtUp @('S1', 'S3', 'S4') $code) "expected quantity $script:Expected"
    $diff = Compare-Products 'S2' 'S1'
    Assert-True 'every product on S1 matches S2' (-not $diff) $diff
    Assert-OnePrimaryPerEpoch 'at the end'
    Show-Snapshot 'after' $code
}

function Invoke-T24 {
    $code = New-Product
    if (-not (Wait-CaughtUp $ids $code)) { throw 'cluster did not catch up before the fault' }
    Show-Snapshot 'before' $code

    Write-Step 'S1 crashes; S2 is cut from S3 and S4 so nothing of its coming epoch reaches them'
    Invoke-Fault 'stop-node' 'S1'
    Invoke-Fault 'cut' 'S2' @{ Peers = @('S3', 'S4') }
    $before = Get-ClusterStatus
    Write-Step 'First promote: S2 becomes PRIMARY of epoch 2 and takes a write alone'
    Invoke-Promote 'S2' 2
    Assert-OnePrimaryPerEpoch 'after the first promote'
    $r = Invoke-Cli @('stock-in', $code, '9')
    $c = Get-CommittedSeq $r
    Assert-True 'S2 commits a write in epoch 2 (it will be lost)' ($r.Code -eq 0 -and $c -and $c.Epoch -eq 2) "exit $($r.Code)"
    if (-not $c) { throw 'S2 did not commit the write' }
    $null = Wait-Until { [bool](Find-Log 'S2' "send failed destination=S3 epoch=2 seq=\d+\.\.$($c.Seq) ") } 15
    $status = Get-ClusterStatus
    $untouched = @('S3', 'S4' | Where-Object { $status[$_].Epoch -eq 1 -and $status[$_].Applied -eq $before[$_].Applied }).Count -eq 2
    Assert-True 'S3 and S4 received no event of epoch 2' $untouched "S3 epoch=$($status['S3'].Epoch) applied=$($status['S3'].Applied), S4 epoch=$($status['S4'].Epoch) applied=$($status['S4'].Applied)"

    Write-Step 'S2 crashes too; second promote: S3 becomes PRIMARY of epoch 3'
    Invoke-Fault 'stop-node' 'S2'
    Invoke-Promote 'S3' 3
    Assert-OnePrimaryPerEpoch 'after the second promote'
    $null = Invoke-Write @('stock-in', $code, '2') 2
    Assert-True 'S4 follows S3' (Wait-CaughtUp @('S4') $code) "expected quantity $script:Expected"
    Show-Snapshot 'S1, S2 down' $code

    Write-Step 'S2 comes back: peers report epoch 3 > 2, so it steps down and lists what it took alone'
    Invoke-Fault 'heal' 'S2'
    Assert-True 'S2 steps down at its startup check' (Wait-Log 'S2' 'startup check done: STEP_DOWN') ''
    $s2 = (Get-ClusterStatus)['S2']
    Assert-True "S2 answers as REPLICA, takes no write (role=$($s2.Role))" ($s2.Answer -and $s2.Role -eq 'REPLICA') ''
    Assert-True 'S2 lists the events of epoch 2 as lost' (Wait-Log 'S2' 'LOST UPDATES report \(old_epoch=2 new_epoch=3 .*\): \d+ event\(s\) discarded') ''
    Assert-True "the list names its write seq $($c.Seq) (stock-in 9)" (Wait-Log 'S2' "LOST UPDATE epoch=2 seq=$($c.Seq) type=STOCK_IN ") ''
    Assert-True 'S2 replays from S3 and matches' (Wait-CaughtUp @('S2', 'S4') $code) "expected quantity $script:Expected"
    $diff = Compare-Products 'S3' 'S2'
    Assert-True 'every product on S2 matches S3' (-not $diff) $diff

    Write-Step 'S1 comes back too'
    Invoke-Fault 'start-node' 'S1'
    Assert-True 'S1 steps down at its startup check' (Wait-Log 'S1' 'startup check done: STEP_DOWN') ''
    Assert-True 'S1 replays from S3 and matches' (Wait-CaughtUp $ids $code) "expected quantity $script:Expected"
    Assert-OnePrimaryPerEpoch 'at the end'
    Show-Snapshot 'after' $code
}

function Invoke-T25 {
    $code = New-Product
    if (-not (Wait-CaughtUp $ids $code)) { throw 'cluster did not catch up before the fault' }
    Show-Snapshot 'before' $code
    $before = Get-ClusterStatus

    Write-Step 'S1 loses its database and is started again with NODE_ROLE=PRIMARY (run-local.ps1)'
    Invoke-Fault 'stop-node' 'S1'
    Reset-NodeDatabase 'S1'
    $script:NeedsReset = $true
    # run-local.ps1 would wait for READY, which S1 only reaches after a promote: start it without waiting.
    $global:LASTEXITCODE = 0
    & (Join-Path $scripts 'run-local.ps1') -Node S1 -NoWait 6>&1 | ForEach-Object { Write-Out "    | $_" }
    if ($LASTEXITCODE -ne 0) { throw "run-local.ps1 -Node S1 failed (exit $LASTEXITCODE)" }
    $script:Undo.Remove('S1/node')
    Wait-StartupDone 'S1'
    Write-Out "    | S1 log: $((Find-Log 'S1' 'startup check done').Line.Trim())"
    $s1 = (Get-ClusterStatus)['S1']
    Assert-True "S1 is not PRIMARY with seq 0: role=$($s1.Role) status=$($s1.Status) applied=$($s1.Applied)" ($s1.Answer -and $s1.Role -eq 'REPLICA' -and $s1.Status -eq 'RESTORING') ''
    $r = Invoke-WriteTo 'S1' @('stock-in', $code, '1')
    Assert-True 'a write sent to S1 is refused' ($r.Code -ne 0) "exit $($r.Code)"
    $r = Invoke-Cli @('stock-in', $code, '1')
    Assert-True 'no node takes writes (no primary)' ($r.Code -ne 0) "exit $($r.Code)"
    $status = Get-ClusterStatus
    $same = @('S2', 'S3', 'S4' | Where-Object { $status[$_].Status -eq 'READY' -and $status[$_].Epoch -eq 1 -and $status[$_].Applied -eq $before[$_].Applied }).Count -eq 3
    Assert-True 'S2..S4 unchanged: READY, epoch 1, same applied seq (no new seq 1, no CONFLICT)' $same ''
    Assert-True 'S1 sent no event' (-not (Find-Log 'S1' 'acked destination=|send failed destination=')) ''
    Show-Snapshot 'S1 restoring, no primary' $code

    Write-Step 'Promote the most up-to-date replica; S1 replays from it'
    Invoke-Promote 'S2' 2
    Assert-True 'S1 replays from S2 and becomes READY' (Wait-Log 'S1' 'recovery completed RESTORING -> READY') ''
    $null = Invoke-Write @('stock-in', $code, '3') 3
    Assert-True 'every node caught up with S2' (Wait-CaughtUp @('S1', 'S3', 'S4') $code) "expected quantity $script:Expected"
    $s1 = (Get-ClusterStatus)['S1']
    Assert-True "S1 is a READY REPLICA (role=$($s1.Role) status=$($s1.Status))" ($s1.Role -eq 'REPLICA' -and $s1.Status -eq 'READY') ''
    $diff = Compare-Products 'S2' 'S1'
    Assert-True 'every product on S1 matches S2' (-not $diff) $diff
    Assert-OnePrimaryPerEpoch 'at the end'
    Show-Snapshot 'after' $code
}

$evidenceDir = Join-Path $logs 'e2e'
New-Item -ItemType Directory -Force $evidenceDir | Out-Null
$script:Evidence = Join-Path $evidenceDir ('{0}-{1}.txt' -f $Scenario, (Get-Date -Format 'yyyyMMdd-HHmmss'))
$aborted = $null
try {
    Write-Step "$Scenario on the local cluster, $(Get-Date -Format 's')"
    Write-Out "  git $(git -C $root rev-parse --short HEAD 2>$null)"
    Write-Out "  e2e.ps1 sha256 $((Get-FileHash -Algorithm SHA256 -Path $PSCommandPath).Hash)"
    $status = Get-ClusterStatus
    $notReady = @($ids | Where-Object { -not $status[$_].Answer -or $status[$_].Status -ne 'READY' })
    if ($notReady.Count -gt 0) { throw "not READY: $($notReady -join ', '). Start the cluster: .\scripts\run-local.ps1" }
    if ($status['S1'].Role -ne 'PRIMARY' -or @($ids | Where-Object { $status[$_].Role -eq 'PRIMARY' }).Count -ne 1) {
        throw 'the scenarios expect S1 as the only PRIMARY (epoch 1 routes); reset the dev cluster first'
    }
    & "Invoke-$Scenario"
} catch {
    $aborted = "$_"
    Write-Out "  ABORTED: $aborted" -Color Red
} finally {
    if ($script:NeedsReset) {
        # After a promote (or a lost database of S1) undoing the faults would not bring back S1 as PRIMARY.
        try { Reset-DevCluster } catch {
            if (-not $aborted) { $aborted = "reset failed: $_" }
            Write-Out "  RESET FAILED: $_" -Color Red
            Write-Out '  Stop the nodes (.\scripts\stop-local.ps1), reset S1..S4 one by one (.\scripts\local-pg.ps1 reset -Node S1 -Force, ... S4), then .\scripts\run-local.ps1' -Color Red
        }
    } else {
        $pending = @($script:Undo.Keys)
        [array]::Reverse($pending)
        foreach ($key in $pending) {
            $target = $key.Split('/')[0]
            try { Invoke-Fault $script:Undo[$key] $target $null } catch { Write-Out "  could not undo $key ($_); run .\scripts\fault.ps1 $($script:Undo[$key]) -Node $target" -Color Red }
        }
    }
}
$ok = -not $aborted -and $script:Failures -eq 0
$suffix = if ($Scenario -eq 'T21') { " (node $Node)" } else { '' }
Write-Out ''
if ($ok) {
    Write-Out "RESULT ${Scenario}${suffix}: PASS ($script:Checks checks)" -Color Green
} else {
    $why = if ($aborted) { "aborted after $script:Checks checks, $script:Failures failed" } else { "$script:Failures of $script:Checks checks failed" }
    Write-Out "RESULT ${Scenario}${suffix}: FAIL ($why)" -Color Red
}
Write-Out "Evidence: $script:Evidence"
exit $(if ($ok) { 0 } else { 1 })
