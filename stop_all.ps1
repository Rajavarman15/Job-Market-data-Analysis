# Stop the Python processes started earlier and any Java process listening on 4040
$processes = Get-Process -Name python -ErrorAction SilentlyContinue | Where-Object { $_.Path -like '*Job_Market_Analysis_using_PySpark-main*' }
if ($processes) {
    $processes | Stop-Process -Force
    Write-Host "Stopped Python processes started from project."
} else {
    Write-Host "No matching Python processes found for the project."
}

# Optionally kill any java process owning port 4040 (be careful, may be other java apps)
$proc_id = (Get-NetTCPConnection -LocalPort 4040 -ErrorAction SilentlyContinue).OwningProcess
if ($proc_id) {
    Write-Host "Killing process on port 4040 (PID: $proc_id)"
    Stop-Process -Id $proc_id -Force -ErrorAction SilentlyContinue
} else {
    Write-Host "No process listening on 4040 found."
}