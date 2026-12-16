# Adds a raftkv cluster to nodelab: N nodes and every directed edge between them.
# Run it while the lab is stopped.
#   .\cluster.ps1                      3 nodes as local processes (needs raftkv.exe)
#   .\cluster.ps1 -Docker -Count 5     5 nodes as containers (needs: docker build -t raftkv:latest .)
param(
    [int]$Count = 3,
    [switch]$Docker
)

$api = "http://127.0.0.1:7070/api"
$ids = 1..$Count | ForEach-Object { "n$_" }

$i = 0
foreach ($id in $ids) {
    # nodes on a circle, so every edge stays visible
    $angle = 2 * [Math]::PI * $i / $Count - [Math]::PI / 2
    $node = @{ id = $id; x = [int](420 + 220 * [Math]::Cos($angle)); y = [int](300 + 220 * [Math]::Sin($angle)) }
    if ($Docker) {
        # the volume holds data/<id>.json, so the log survives kill and restart
        $node += @{ runtime = "docker"; image = "raftkv:latest"; volume = "/app/data" }
    } else {
        $node += @{ runtime = "process"; command = @("$PSScriptRoot\raftkv.exe") }
    }
    Invoke-RestMethod -Method Post -Uri "$api/nodes" -ContentType "application/json" -Body ($node | ConvertTo-Json)
    $i++
}

foreach ($from in $ids) {
    foreach ($to in $ids) {
        if ($from -ne $to) {
            Invoke-RestMethod -Method Post -Uri "$api/edges" -ContentType "application/json" -Body (@{ from = $from; to = $to } | ConvertTo-Json)
        }
    }
}
