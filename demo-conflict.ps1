# Demonstratie nota 10: UPDATE pe dw1 si DELETE pe dw2 in acelasi timp (retea partitionata),
# apoi refacerea retelei -> toate nodurile ajung la aceleasi date.
# Rulare: pwsh ./demo-conflict.ps1   (sau din Windows PowerShell)

$proxy = "http://localhost:8080"
$nodes = "http://localhost:5001", "http://localhost:5002", "http://localhost:5003"
$dw1, $dw2, $dw3 = $nodes

function Show($title, $id) {
    Write-Host "`n== $title ==" -ForegroundColor Cyan
    foreach ($n in $nodes) {
        $i = Invoke-RestMethod "$n/internal/items/$id"
        "{0}  value={1,-16} deleted={2,-5} version={3}  scris_de={4}" -f $n, $i.value, $i.deleted, $i.version, $i.nodeId
    }
}

function Partition($node, $state) { Invoke-RestMethod -Method Post "$node/internal/partition/$state" | Out-Null }

# 1. Cream un item prin proxy si asteptam replicarea
$item = Invoke-RestMethod -Method Post "$proxy/api/items" -ContentType "application/json" `
    -Body '{"name":"track","value":"original"}'
$id = $item.id
Start-Sleep -Seconds 2
Show "1. Item creat prin proxy si replicat pe toate nodurile" $id

# 2. Izolam dw1 si dw2 -> nu se mai vad unul pe altul
Partition $dw1 "on"
Partition $dw2 "on"

Invoke-RestMethod -Method Put "$dw1/api/items/$id" -ContentType "application/json" `
    -Body '{"name":"track","value":"update dw1"}' | Out-Null
Invoke-RestMethod -Method Delete "$dw2/api/items/$id" | Out-Null
Show "2. CONFLICT: update pe dw1, delete pe dw2 (3 stari diferite!)" $id

# 3. Refacem reteaua -> anti-entropy reconciliaza datele
Partition $dw1 "off"
Partition $dw2 "off"
Write-Host "`nReteaua a fost refacuta, asteptam anti-entropy (~8s)..." -ForegroundColor Yellow
Start-Sleep -Seconds 8
Show "3. Dupa reconciliere: toate nodurile au aceleasi date (castiga versiunea mai mare)" $id
