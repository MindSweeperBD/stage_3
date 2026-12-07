param(
    [switch]$Stop,
    [switch]$Compare,
    [string]$PythonExe = "python"
)

$ErrorActionPreference = "Stop"
$Project = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$Deploy = Join-Path $Project "deploy"
$ScriptDir = $PSScriptRoot
$PidFile = Join-Path $Project "benchmarks\results\local-search-processes.json"
$LogDir = Join-Path $Project "benchmarks\local-logs"

function Read-EnvFile([string]$Path) {
    if (-not (Test-Path $Path)) { throw "The configuration file does not exist: $Path" }
    $result = @{}
    foreach ($line in Get-Content $Path) {
        $line = $line.Trim()
        if (-not $line -or $line.StartsWith('#') -or -not $line.Contains('=')) { continue }
        $parts = $line.Split('=', 2)
        $key = $parts[0].Trim()
        $value = $parts[1].Trim().Trim('"').Trim("'")
        $result[$key] = $value
    }
    return $result
}

function Stop-LocalSearch {
    if (-not (Test-Path $PidFile)) {
        Write-Host "The process file was not found. There are no registered instances of this launcher."
        return
    }
    $items = Get-Content $PidFile -Raw | ConvertFrom-Json
    foreach ($item in $items) {
        if ($item.PID) {
            Write-Host "Stopping $($item.Name) (PID $($item.PID))..."
            & taskkill.exe /PID $item.PID /T /F 2>$null | Out-Null
        }
    }
    Remove-Item $PidFile -Force -ErrorAction SilentlyContinue
    Write-Host "Detained instances."
}

if ($Stop) {
    Stop-LocalSearch
    exit 0
}

New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

Write-Host "Compiling Search Service once with Maven..."
Push-Location $Project
try {
    & mvn -DskipTests compile
    if ($LASTEXITCODE -ne 0) { throw "Maven was unable to compile the project." }
}
finally { Pop-Location }

$datamart = Join-Path (Split-Path $Project -Parent) "book_datamart"
$common = @{
    WORKER_ROLE = "search"
    DATAMART_PATH = $datamart.Replace('\','/')
    METADATA_DB_PATH = (Join-Path $datamart "metadata.db").Replace('\','/')
    INVERTED_INDEX_PATH = (Join-Path $datamart "inverted_index.json").Replace('\','/')
    CONSUL_ENABLED = "true"
    CONSUL_REQUIRED = "true"
    CONSUL_HTTP_ADDR = "http://127.0.0.1:8500"
    SEARCH_ADVERTISE_HOST = "127.0.0.1"
    INTERNAL_API_TOKEN = "stage3-local-token"
}

$instances = @(
    @{ Name="A1"; File=(Join-Path $Deploy "architecture-a\search-node-a.env.example"); Port="7003"; Instance="search-node-a-1"; Node="node-a"; Worker="worker-a-1"; Service="search-service-a"; Arch="local" },
    @{ Name="A2"; File=(Join-Path $Deploy "architecture-a\search-node-b.env.example"); Port="7005"; Instance="search-node-a-2"; Node="node-a"; Worker="worker-a-2"; Service="search-service-a"; Arch="local" },
    @{ Name="B1"; File=(Join-Path $Deploy "architecture-b\search-node-a.env.example"); Port="7006"; Instance="search-node-b-1"; Node="node-b"; Worker="worker-b-1"; Service="search-service-b"; Arch="hazelcast"; HzPort="5701"; Publisher="true" },
    @{ Name="B2"; File=(Join-Path $Deploy "architecture-b\search-node-b.env.example"); Port="7007"; Instance="search-node-b-2"; Node="node-b"; Worker="worker-b-2"; Service="search-service-b"; Arch="hazelcast"; HzPort="5702"; Publisher="false" }
)

$pids = @()
foreach ($instance in $instances) {
    $envMap = Read-EnvFile $instance.File
    foreach ($key in $common.Keys) { $envMap[$key] = $common[$key] }
    $envMap["SEARCH_ARCHITECTURE"] = $instance.Arch
    $envMap["SEARCH_PORT"] = $instance.Port
    $envMap["SEARCH_INSTANCE_ID"] = $instance.Instance
    $envMap["NODE_ID"] = $instance.Node
    $envMap["WORKER_ID"] = $instance.Worker
    $envMap["CONSUL_SERVICE_NAME"] = $instance.Service
    $envMap["SEARCH_REFRESH_SECONDS"] = if ($instance.Arch -eq "local") { "10" } else { "0" }

    if ($instance.Arch -eq "hazelcast") {
        $envMap["HAZELCAST_CLUSTER_NAME"] = "mindsweeper-search-b"
        $envMap["HAZELCAST_PORT"] = $instance.HzPort
        $envMap["HAZELCAST_BIND_ADDRESS"] = "127.0.0.1"
        $envMap["HAZELCAST_MEMBERS"] = "127.0.0.1:5701,127.0.0.1:5702"
        $envMap["HAZELCAST_BACKUP_COUNT"] = "1"
        $envMap["HAZELCAST_PUBLISHER"] = $instance.Publisher
        $envMap["HAZELCAST_MIN_MEMBERS"] = "2"
    }

    $runner = Join-Path $LogDir ("run-" + $instance.Name + ".ps1")
    $runnerLines = @("Set-Location '$($Project.Replace("'","''"))'")
    foreach ($key in ($envMap.Keys | Sort-Object)) {
        $value = [string]$envMap[$key]
        $escaped = $value.Replace("'", "''")
        $runnerLines += "`$env:$key = '$escaped'"
    }
    $runnerLines += "mvn -q exec:java '-Dexec.mainClass=com.mindsweeper.search.Main'"
    $runnerLines += "exit `$LASTEXITCODE"
    Set-Content -Path $runner -Value $runnerLines -Encoding UTF8

    $stdout = Join-Path $LogDir ($instance.Name + ".out.log")
    $stderr = Join-Path $LogDir ($instance.Name + ".err.log")
    $process = Start-Process -FilePath "powershell.exe" -ArgumentList @("-NoProfile", "-ExecutionPolicy", "Bypass", "-File", $runner) -WorkingDirectory $Project -RedirectStandardOutput $stdout -RedirectStandardError $stderr -PassThru
    $pids += @{ Name=$instance.Name; PID=$process.Id; Port=$instance.Port }
    Write-Host "Starting up $($instance.Name) in port $($instance.Port) (PID $($process.Id))"
}

$pids | ConvertTo-Json | Set-Content -Path $PidFile -Encoding UTF8

Write-Host "Waiting for the four instances to be ready in /health/ready..."
$ports = @("7003", "7005", "7006", "7007")
$deadline = (Get-Date).AddSeconds(90)
$pending = [System.Collections.Generic.List[string]]::new()
$ports | ForEach-Object { $pending.Add($_) }
while ($pending.Count -gt 0 -and (Get-Date) -lt $deadline) {
    foreach ($port in @($pending.ToArray())) {
        try {
            $response = Invoke-WebRequest -Uri "http://127.0.0.1:$port/health/ready" -TimeoutSec 2 -UseBasicParsing
            if ($response.StatusCode -eq 200) {
                Write-Host "OK: port $port"
                $pending.Remove($port)
            }
        } catch { }
    }
    if ($pending.Count -gt 0) { Start-Sleep -Seconds 2 }
}
if ($pending.Count -gt 0) {
    Write-Warning "The ports did not reach readiness: $($pending -join ', '). Check the logs in $LogDir"
    Write-Host "Hazelcast may take some time to form the two-member cluster."
} else {
    Write-Host "All four agencies are responding."
}

if ($Compare) {
    Write-Host "Running comparison through Nginx (8081 y 8082)..."
    & $PythonExe (Join-Path $ScriptDir "compare_architectures.py")
    if ($LASTEXITCODE -ne 0) { Write-Warning "The comparison indicated differences or could not be completed." }
}

Write-Host "To stop the instances launched by this script: .\scripts\Start-LocalSearch.ps1 -Stop"
Write-Host "Logs: $LogDir"
