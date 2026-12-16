# demo.ps1: write k1..k200, kill the leader while it runs, then verify no acknowledged write was lost
function Find-Leader {
    $ids = (Get-Process raftkv -ErrorAction SilentlyContinue).Id
    if (-not $ids) { return $null }
    foreach ($c in Get-NetTCPConnection -State Listen -OwningProcess $ids -ErrorAction SilentlyContinue) {
        try {
            $s = Invoke-RestMethod "http://127.0.0.1:$($c.LocalPort)/raft/state" -TimeoutSec 1
            if ($s.role -eq "leader") { return $c.LocalPort }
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