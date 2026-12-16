# demo.ps1: write k1..k200, kill the leader while it runs, then verify no acknowledged write was lost
# Asks nodelab where each running node listens, so this works for processes and containers alike.
function Find-Leader {
    try { $nodes = (Invoke-RestMethod http://127.0.0.1:7070/api/state -TimeoutSec 2).nodes } catch { return $null }
    foreach ($n in $nodes | Where-Object { $_.port }) {
        try {
            $s = Invoke-RestMethod "http://127.0.0.1:$($n.port)/raft/state" -TimeoutSec 1
            if ($s.role -eq "leader") { return $n.port }
        } catch {}
    }
}

$acked = @{}
$port = Find-Leader
for ($i = 1; $i -le 200; $i++) {
    while ($true) {
        try {
            Invoke-RestMethod -Method Put -Uri "http://127.0.0.1:$port/kv/k$i" -Body "v$i" -TimeoutSec 5 | Out-Null
            $acked["k$i"] = "v$i"
            break
        } catch {
            Write-Host "k${i}: $($_.Exception.Message), finding leader..."
            Start-Sleep -Milliseconds 300
            $port = Find-Leader
        }
    }
    Start-Sleep -Milliseconds 50
}

$port = Find-Leader
$lost = 0
foreach ($k in $acked.Keys) {
    if ((Invoke-RestMethod "http://127.0.0.1:$port/kv/$k") -ne $acked[$k]) { Write-Host "LOST $k"; $lost++ }
}
"acknowledged: $($acked.Count), lost: $lost"