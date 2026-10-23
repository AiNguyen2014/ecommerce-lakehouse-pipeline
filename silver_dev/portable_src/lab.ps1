param([ValidateSet('verify','doctor','build','shell','stop')][string]$Action = 'doctor')
$ErrorActionPreference = 'Stop'
$Root = $PSScriptRoot
$Project = 'spark-iceberg-lab'
$Container = 'spark-iceberg-lab'
$Compose = @('compose','--project-directory',$Root,'--project-name',$Project,'-f',"$Root/compose.yaml")

function Verify-Files {
    $manifest = Get-Content -LiteralPath "$Root/checksums.json" -Raw | ConvertFrom-Json
    foreach ($item in $manifest) {
        $path = Join-Path $Root $item.path
        if (-not (Test-Path -LiteralPath $path -PathType Leaf)) { throw "Missing file: $($item.path)" }
        $digest = (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash
        if ($digest -ne $item.sha256 -or (Get-Item -LiteralPath $path).Length -ne $item.bytes) {
            throw "Integrity mismatch: $($item.path). Extract a fresh copy of the ZIP."
        }
    }
    Write-Host 'PASS: package hashes (including 3 Bronze files and Iceberg JAR).'
}

function Invoke-Docker {
    param([string[]]$DockerArgs)
    & docker @DockerArgs
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed (exit $LASTEXITCODE)." }
}

function Check-Resources {
    $os = Get-CimInstance Win32_OperatingSystem
    $available = [double]$os.FreePhysicalMemory * 1024
    Write-Host ('Windows available RAM: {0:N2} GiB' -f ($available / 1GB))
    if ($available -lt 4GB) { throw 'Need at least 4 GiB available Windows RAM. Close unused apps and retry.' }
    $info = & docker info --format '{{json .}}'
    if ($LASTEXITCODE -ne 0) { throw 'Start Docker Desktop and wait for its Linux engine, then retry.' }
    $engine = $info | ConvertFrom-Json
    if ($engine.OSType -ne 'linux' -or $engine.Architecture -notin @('x86_64','amd64')) {
        throw 'This bundle requires Docker Linux containers on an x86-64 Windows machine.'
    }
    Invoke-Docker -DockerArgs @('compose','version')
    $meminfo = & wsl.exe -d docker-desktop -- cat /proc/meminfo
    if ($LASTEXITCODE -ne 0) { throw 'Cannot inspect Docker WSL memory. Use Docker Desktop WSL 2 backend, then retry.' }
    $line = $meminfo | Where-Object { $_ -match '^MemAvailable:\s+(\d+)\s+kB' } | Select-Object -First 1
    if (-not $line -or $line -notmatch '^MemAvailable:\s+(\d+)\s+kB') { throw 'WSL MemAvailable unavailable.' }
    $wslAvailable = [double]$Matches[1] * 1024
    Write-Host ('WSL available RAM: {0:N2} GiB' -f ($wslAvailable / 1GB))
    if ($wslAvailable -lt 4GB) { throw 'Need at least 4 GiB available WSL RAM. Review Docker/WSL allocation and running workloads.' }
    $drives = @([IO.Path]::GetPathRoot($Root), "$env:SystemDrive\") | Select-Object -Unique
    foreach ($drive in $drives) {
        $disk = [IO.DriveInfo]::new($drive)
        Write-Host ('Disk {0}: {1:N2} GiB free' -f $drive, ($disk.AvailableFreeSpace / 1GB))
        if ($disk.AvailableFreeSpace -lt 15GB) { throw "Need at least 15 GiB free on $drive" }
    }
    Write-Host 'Check the Docker disk-image drive also has >=15 GiB free if you changed its location.'
}

$previousEnv = $env:COMPOSE_DISABLE_ENV_FILE
$env:COMPOSE_DISABLE_ENV_FILE = '1'
$lock = $null
try {
    # Stop remains available even after an accidental package edit.
    if ($Action -eq 'stop') {
        $labels = & docker inspect --format '{{json .Config.Labels}}' $Container
        if ($LASTEXITCODE -ne 0) { throw 'Lab container not found; it may already have exited.' }
        $labels = $labels | ConvertFrom-Json
        if ($labels.'com.docker.compose.project' -ne $Project -or $labels.'com.docker.compose.service' -ne 'lab') {
            throw 'Container labels do not identify this lab.'
        }
        Invoke-Docker -DockerArgs @('stop',$Container)
        return
    }
    Verify-Files
    if ($Action -eq 'verify') { return }
    Check-Resources
    if ($Action -eq 'doctor') {
        Invoke-Docker -DockerArgs ($Compose + @('config','--quiet'))
        Write-Host 'PASS: preflight. Next: .\lab.ps1 build, then .\lab.ps1 shell'
        return
    }
    foreach ($dir in @('runtime','runtime/tmp','runtime/home','runtime/home/.cache','runtime/events',
                        'runtime/logs','runtime/spark-local','runtime/warehouse','runtime/spark-warehouse',
                        'runtime/checkpoints','runtime/ivy','runtime/derby')) {
        $path = Join-Path $Root $dir
        if (Test-Path -LiteralPath $path) {
            if ((Get-Item -LiteralPath $path -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) {
                throw "Runtime path must not be a junction/symlink: $path"
            }
        } else { New-Item -ItemType Directory -Path $path | Out-Null }
    }
    $lock = [IO.File]::Open("$Root/runtime/job.lock",'OpenOrCreate','ReadWrite','None')
    if ($Action -eq 'build') {
        Invoke-Docker -DockerArgs ($Compose + @('build','lab'))
    } else {
        $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,4040)
        try { $listener.Start() } finally { $listener.Stop() }
        Write-Host 'Open http://localhost:4040 on THIS machine after spark-sql> appears. Type quit; to exit.'
        Invoke-Docker -DockerArgs ($Compose + @('run','--rm','--no-deps','--service-ports','--name',$Container,'lab'))
    }
} catch {
    Write-Error $_ -ErrorAction Continue
    exit 1
} finally {
    if ($lock) { $lock.Dispose(); Verify-Files }
    $env:COMPOSE_DISABLE_ENV_FILE = $previousEnv
}
