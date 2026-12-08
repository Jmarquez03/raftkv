$api = "http://127.0.0.1:7070/api"
$exe = "C:\SoloProjects\raftkv\raftkv.exe"
$ids = "n1", "n2", "n3"

$x = 150
foreach ($id in $ids) {
    $node = @{ id = $id; runtime = "process"; command = @($exe); x = $x; y = 450 } | ConvertTo-Json
    Invoke-RestMethod -Method Post -Uri "$api/nodes" -ContentType "application/json" -Body $node
    $x += 200
}

foreach ($from in $ids) {
    foreach ($to in $ids) {
        if ($from -ne $to) {
            $edge = @{ from = $from; to = $to } | ConvertTo-Json
            Invoke-RestMethod -Method Post -Uri "$api/edges" -ContentType "application/json" -Body $edge
        }
    }
}