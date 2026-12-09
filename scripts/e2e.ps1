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
  Exit code: 0 when every check passed, 1 otherwise.

  T08  Network loss between S1 and S2: S1 cannot reach S2 while it keeps taking writes; S2 catches
       up after the link is back.
  T09  Crash of S2 after it committed, before S1 got the ACK. The state that crash leaves (S2 has the
       event, S1's cursor for S2 has not moved) is made deterministic instead of hoping to hit that
       moment: the script waits until S2 committed the event and S1 stored the ACK (both read from
       PostgreSQL), stops both nodes and sets S1's cursor for S2 back with psql, checking the new value.
       After the restart it waits until S1's cursor for S2 passes the event again (S1 resent it and got
       the answer), and only then checks the DUPLICATE answer and the quantity.
  T13  S1 crashes while its latest update reached no replica (part before promote): promote is
       refused while S1 answers; with S1 down writes are refused and replicas still serve reads.
       Promote itself is not run: it cannot be undone on the dev cluster yet. Afterwards S1 is
       started again and the replicas receive the update.
  T16  Four nodes and four databases on one machine: each node, then each database, is stopped on its
       own while the other nodes keep running.
  T21  S3 (or S4 with -Node S4) is down while S1 takes writes; the other nodes keep working and the
       node catches up after it returns, nothing lost and nothing applied twice.

  After every restart scripts\fault.ps1 waits until the node's startup check is done. A write that
  still gets UNAVAILABLE or DEADLINE_EXCEEDED is sent again with the same request_id (the node answers
  a repeat from processed_requests, never applies it twice) until -TimeoutSec.

  S4 receives only whole batches (batchSize, default 3): to check that S4 caught up, the script adds
  stock-in of 1 until the open batch is full. The expected quantity counts those writes.

.EXAMPLE
  .\scripts\e2e.ps1 T08
  .\scripts\e2e.ps1 T21 -Node S4
#>
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('T08', 'T09', 'T13', 'T16', 'T21')]
    [string]$Scenario,
    [ValidateSet('S3', 'S4')]
    [string]$Node = 'S3',
    [int]$TimeoutSec = 60
)
$ErrorActionPreference = 'Stop'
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

# Nodes among the given ones that have not applied all of S1's events or do not show the expected
# quantity, from one reading of GetStatus and of the stock (S1 not answering as PRIMARY: all of them).
function Get-Behind([string[]]$nodes, [string]$code) {
    $status = Get-ClusterStatus
    $primary = $status['S1']
    if (-not $primary.Answer -or $primary.Role -ne 'PRIMARY') { return $nodes }
    $stock = Get-Stock $code
    return @($nodes | Where-Object {
            $s = $status[$_]
            -not $s.Answer -or $s.Status -ne 'READY' -or $s.Applied -ne $primary.Issued -or
            -not $stock[$_] -or $stock[$_].Quantity -ne $script:Expected
        })
}

# Waits until every given node applied all of S1's events and shows the expected quantity. When S4 is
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

function Invoke-T13 {
    $code = New-Product
    if (-not (Wait-CaughtUp @('S2', 'S3', 'S4') $code)) { throw 'replicas did not catch up before the fault' }
    Show-Snapshot 'before' $code

    Write-Step 'Promote while S1 still answers GetStatus'
    $r = Invoke-Cli @('promote')
    Assert-True 'promote is refused while the primary is serving' ($r.Code -ne 0 -and ($r.Lines -match 'promote refused').Count -gt 0) "exit $($r.Code)"
    $status = Get-ClusterStatus
    Assert-True 'nothing changed: S1 still PRIMARY in epoch 1' ($status['S1'].Role -eq 'PRIMARY' -and $status['S1'].Epoch -eq 1) ''

    Write-Step 'Latest update reaches no replica: cut S1 from S2 and S3, write, then crash S1'
    Invoke-Fault 'cut' 'S1' @{ Peers = @('S2', 'S3') }
    $last = Invoke-Write @('stock-out', $code, '3') -3
    # S1 has tried to send seq $last to S2 and S3 (S3 after its delay) and failed: from then on, the
    # replicas not having it is the result of the cut, not of a check made too early.
    $log = Join-Path $logs 's1.log'
    $tried = Wait-Until { @('S2', 'S3' | Where-Object { Select-String -Path $log -Pattern "send failed destination=$_ epoch=\d+ seq=\d+\.\.$last " -Quiet }).Count -eq 2 }
    Assert-True "S1 tried to send seq $last to S2 and S3 and failed" $tried "no 'send failed destination=S2/S3 ... seq=..$last' in logs\s1.log"
    $status = Get-ClusterStatus
    $behind = @('S2', 'S3', 'S4' | Where-Object { $status[$_].Applied -lt $last }).Count -eq 3
    Assert-True "seq $last is only on S1" $behind ''
    Invoke-Fault 'stop-node' 'S1'
    Show-Snapshot 'S1 down' $code

    Write-Step 'Before promote: writes refused, replicas still serve reads'
    $r = Invoke-Cli @('stock-in', $code, '1')
    Assert-True 'a write is refused while there is no primary' ($r.Code -ne 0) "exit $($r.Code)"
    foreach ($id in 'S2', 'S3', 'S4') {
        $r = Invoke-Cli @('inventory', $code, '--node', $id)
        Assert-True "$id serves reads" ($r.Code -eq 0 -and ($r.Lines -match "node=$id ").Count -gt 0) "exit $($r.Code)"
    }
    $status = Get-ClusterStatus
    $candidates = @('S2', 'S3', 'S4' | Where-Object { $status[$_].Answer -and $status[$_].Status -eq 'READY' -and $status[$_].Role -eq 'REPLICA' })
    $best = $candidates | Sort-Object { -$status[$_].Applied }, { $_ } | Select-Object -First 1
    Write-Out "  promote would choose $best (highest applied seq; ties go to S2, S3, S4). Not run here: it cannot be undone on the dev cluster yet."

    Write-Step 'Start S1 again (no promote): the update reaches the replicas'
    Invoke-Fault 'heal' 'S1'
    Assert-True "replicas catch up to seq $last after S1 returns" (Wait-CaughtUp @('S2', 'S3', 'S4') $code) "expected quantity $script:Expected"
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

$evidenceDir = Join-Path $logs 'e2e'
New-Item -ItemType Directory -Force $evidenceDir | Out-Null
$script:Evidence = Join-Path $evidenceDir ('{0}-{1}.txt' -f $Scenario, (Get-Date -Format 'yyyyMMdd-HHmmss'))
$aborted = $null
try {
    Write-Step "$Scenario on the local cluster, $(Get-Date -Format 's')"
    Write-Out "  git $(git -C $root rev-parse --short HEAD 2>$null)"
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
    $pending = @($script:Undo.Keys)
    [array]::Reverse($pending)
    foreach ($key in $pending) {
        $target = $key.Split('/')[0]
        try { Invoke-Fault $script:Undo[$key] $target $null } catch { Write-Out "  could not undo $key ($_); run .\scripts\fault.ps1 $($script:Undo[$key]) -Node $target" -Color Red }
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
