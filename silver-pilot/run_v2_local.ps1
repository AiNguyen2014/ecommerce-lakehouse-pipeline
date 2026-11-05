param(
    [ValidateSet('Preflight','Contracts','Representative','Full','Publish','Repeat')]
    [string]$Action = 'Preflight',
    [string]$RunName = ('v2_' + (Get-Date -Format 'yyyyMMddTHHmmss')),
    [string]$Namespace = 'silver_v2_test',
    [string]$RuntimeRoot = ''
)
$ErrorActionPreference = 'Stop'
if ($RunName -notmatch '^[A-Za-z0-9_-]+$') { throw 'Invalid RunName' }
if ($Namespace -notmatch '^silver_v2_test(_[A-Za-z0-9_]+)?$') { throw 'Use an isolated silver_v2_test namespace' }
$repoRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
if (-not $RuntimeRoot) { $RuntimeRoot = Join-Path $PSScriptRoot 'reports/v2_runtime' }
$RuntimeRoot = [IO.Path]::GetFullPath($RuntimeRoot)
if ($RuntimeRoot.StartsWith((Join-Path $repoRoot 'data'), [StringComparison]::OrdinalIgnoreCase)) { throw 'RuntimeRoot cannot be inside Bronze/data' }
$imageName = 'silver-dev-spark:3.5.7-iceberg1.10.0-b1'
foreach ($folder in @('', 'tmp','home','spark-local','results','logs')) {
    New-Item -ItemType Directory -Path (Join-Path $RuntimeRoot $folder) -Force | Out-Null
}
$preflightPath = Join-Path $RuntimeRoot ('preflight_' + $RunName + '.json')
if (Test-Path -LiteralPath $preflightPath) { throw 'RunName already exists; choose a new name' }
$winFree = [long](Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory * 1024
$preflight = @{ action=$Action; run=$RunName; windows_available_bytes=$winFree; required_available_bytes=4GB; fixed_cpu=2; fixed_memory_mib=3584 }
if ($winFree -lt 4GB) {
    $preflight.status='FAIL_WINDOWS_AVAILABLE_RAM'
    $preflight | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $preflightPath -Encoding UTF8
    throw "RESOURCE PREFLIGHT FAILED: Windows available $([math]::Round($winFree / 1GB,2)) GiB < 4 GiB. No Spark job started; no limits changed."
}
$baseArgs = @('run','--rm','--pull','never','--network','none','--read-only',
    '--hostname','silver-v2-local','--add-host','silver-v2-local:127.0.0.1',
    '--cpus','2','--memory','3584m','--memory-swap','3584m','--pids-limit','256',
    '--cap-drop','ALL','--security-opt','no-new-privileges',
    '--tmpfs','/tmp:rw,size=536870912,mode=1777',
    '--mount',"type=bind,source=$repoRoot,target=/repo,readonly",
    '--mount',"type=bind,source=$RuntimeRoot,target=/output",
    '-e','SPARK_LOCAL_IP=127.0.0.1','-e','PYTHONDONTWRITEBYTECODE=1',
    '-e','PYTHONPATH=/repo/silver-pilot/silver','-e','HOME=/output/home',
    '-e','TMPDIR=/output/tmp','-e','SPARK_LOCAL_DIRS=/output/spark-local')
$check = @'
import hashlib,json,os,pathlib
memory={k:int(v.split()[0])*1024 for k,v in (line.split(':',1) for line in pathlib.Path('/proc/meminfo').read_text().splitlines())}
disk=os.statvfs('/output')
jar=pathlib.Path('/opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.10.0.jar')
result={'wsl_available_bytes':memory['MemAvailable'],'output_free_bytes':disk.f_bavail*disk.f_frsize,'iceberg_sha256':hashlib.sha256(jar.read_bytes()).hexdigest()}
result['pass']=result['wsl_available_bytes']>=4*1024**3 and result['output_free_bytes']>=15*1024**3 and result['iceberg_sha256']=='70f9471870b2d456167d703c829f098a446b86bb1379eee338c0efa03a341026'
print(json.dumps(result))
raise SystemExit(0 if result['pass'] else 2)
'@
$details = & docker @baseArgs --entrypoint python3 $imageName -c $check
$preflightExit = $LASTEXITCODE
if ($preflightExit -ne 0) {
    $preflight.status='FAIL_DOCKER_WSL_DISK_OR_IMAGE'; $preflight.details="$details"
    $preflight | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $preflightPath -Encoding UTF8
    throw 'RESOURCE PREFLIGHT FAILED: no Spark job started; do not change limits automatically'
}
$preflight.status='PASS'; $preflight.docker=($details | ConvertFrom-Json)
$preflight | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $preflightPath -Encoding UTF8
if ($Action -eq 'Preflight') { Get-Content -LiteralPath $preflightPath; exit 0 }
$jobArgs = @('--master','local[2]','--driver-memory','2g','--conf','spark.ui.enabled=false',
    '--conf','spark.driver.host=127.0.0.1','--conf','spark.driver.bindAddress=127.0.0.1',
    '--conf','spark.executorEnv.PYTHONPATH=/repo/silver-pilot/silver')
if ($Action -eq 'Contracts') {
    $jobArgs += '/repo/silver-pilot/silver/v2/tests/spark_contracts.py'
} else {
    $jobArgs += @('/repo/silver-pilot/silver/jobs/silver_v2.py','--spark','--repo-root','/repo',
        '--output',('/output/results/' + $RunName),'--warehouse','file:///output/warehouse',
        '--namespace',$Namespace)
    if ($Action -eq 'Representative') { $jobArgs += @('--representative','--export-preview') }
    if ($Action -in @('Publish','Repeat')) { $jobArgs += '--write-iceberg' }
}
$logPath = Join-Path $RuntimeRoot ('logs/' + $RunName + '.log')
Write-Host "Preflight passed. Running $Action within fixed 2 CPU / 3584 MiB. Log: $logPath"
# Java logging uses stderr normally; inspect native exit code, not stderr text.
$ErrorActionPreference = 'Continue'
& docker @baseArgs --entrypoint /opt/spark/bin/spark-submit $imageName @jobArgs > $logPath 2>&1
$jobExit = $LASTEXITCODE
$ErrorActionPreference = 'Stop'
Get-Content -LiteralPath $logPath -Tail 20
if ($jobExit -ne 0) { throw "Job failed ($jobExit). Inspect log and any publisher lock; no success claim." }
