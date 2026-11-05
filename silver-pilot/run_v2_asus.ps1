param(
    [ValidateSet('Preflight','Contracts','Representative','Full','Publish','Repeat')][string]$Action='Preflight',
    [Parameter(Mandatory=$true)][string]$StageRoot,
    [string]$RunName=('v2_'+(Get-Date -Format 'yyyyMMddTHHmmss')),
    [string]$Namespace='silver_v2_test_20261028',
    [string]$MasterContainer='asus-spark-iceberg-spark-master-1',
    [string]$WorkerContainer='asus-spark-iceberg-spark-worker-1'
)
$ErrorActionPreference='Stop'
if ($StageRoot -notmatch '^/lakehouse/silver_v2_[A-Za-z0-9_/-]+$' -or $StageRoot.Contains('..')) { throw 'Use a new isolated /lakehouse/silver_v2_* staging directory' }
if ($RunName -notmatch '^[A-Za-z0-9_-]+$' -or $Namespace -notmatch '^silver_v2_test(_[A-Za-z0-9_]+)?$') { throw 'Invalid isolated run/namespace' }
$repoPath="$StageRoot/repo"; $resultRoot="$StageRoot/output"
$hostLogs=Join-Path $PSScriptRoot 'reports/asus_runs'
New-Item -ItemType Directory -Path $hostLogs -Force | Out-Null
$logFile=Join-Path $hostLogs ($RunName+'.log')
$preflightFile=Join-Path $hostLogs ($RunName+'_preflight.json')
if ((Test-Path -LiteralPath $logFile) -or (Test-Path -LiteralPath $preflightFile)) { throw 'RunName exists; no silent overwrite' }
$winFree=[long](Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory*1024
$master=(& docker inspect $MasterContainer | ConvertFrom-Json)[0]
$worker=(& docker inspect $WorkerContainer | ConvertFrom-Json)[0]
if ($LASTEXITCODE -ne 0) { throw 'Cannot inspect existing cluster' }
$preflight=@{ windows_free_bytes=$winFree; stage=$StageRoot; master_cpu=$master.HostConfig.NanoCpus; master_memory=$master.HostConfig.Memory; worker_cpu=$worker.HostConfig.NanoCpus; worker_memory=$worker.HostConfig.Memory }
if ($winFree -lt 4GB -or $master.HostConfig.Memory -ne 3GB -or $worker.HostConfig.Memory -ne 3GB -or $master.HostConfig.NanoCpus -ne 1000000000 -or $worker.HostConfig.NanoCpus -ne 2000000000) {
    $preflight.status='FAIL_WINDOWS_RAM_OR_EXISTING_FIXED_LIMITS'
    $preflight | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $preflightFile -Encoding UTF8
    throw 'RESOURCE PREFLIGHT FAILED; no Spark job started and no resource limits changed'
}
$check=@'
import hashlib,json,os,pathlib,urllib.request
mem={k:int(v.split()[0])*1024 for k,v in (line.split(':',1) for line in pathlib.Path('/proc/meminfo').read_text().splitlines())}
d=json.load(urllib.request.urlopen('http://localhost:8080/json/',timeout=5))
s=os.statvfs('/lakehouse')
j=pathlib.Path('/opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.10.0.jar')
r={'wsl_free_bytes':mem['MemAvailable'],'volume_free_bytes':s.f_bavail*s.f_frsize,'active_apps':len(d.get('activeapps',[])),'free_cores':sum(w['coresfree'] for w in d['workers'] if w['state']=='ALIVE'),'jar_sha256':hashlib.sha256(j.read_bytes()).hexdigest()}
r['pass']=r['wsl_free_bytes']>=4*1024**3 and r['volume_free_bytes']>=30*1024**3 and r['active_apps']==0 and r['free_cores']==2 and r['jar_sha256']=='70f9471870b2d456167d703c829f098a446b86bb1379eee338c0efa03a341026'
print(json.dumps(r)); raise SystemExit(0 if r['pass'] else 2)
'@
$result=& docker exec $MasterContainer python3 -c $check
$checkExit=$LASTEXITCODE
$preflight.cluster=($result | ConvertFrom-Json)
$preflight.status=if ($checkExit -eq 0) {'PASS'} else {'FAIL_CLUSTER_RESOURCE_PREFLIGHT'}
$preflight | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $preflightFile -Encoding UTF8
if ($checkExit -ne 0) { throw 'RESOURCE PREFLIGHT FAILED; stop without changing limits' }
if ($Action -eq 'Preflight') { Get-Content -LiteralPath $preflightFile; exit 0 }
$testOutput=if ($Action -eq 'Contracts') {"$resultRoot/$RunName"} else {$resultRoot}
$jobArgs=@('exec','-e',"PYTHONPATH=$repoPath/silver-pilot/silver",'-e','PYTHONDONTWRITEBYTECODE=1',
    '-e','SILVER_V2_EXPECTED_MASTER=spark://spark-master:7077',
    '-e',"SILVER_V2_TEST_OUTPUT=$testOutput",$MasterContainer,'/opt/spark/bin/spark-submit',
    '--master','spark://spark-master:7077','--deploy-mode','client','--driver-memory','1g',
    '--executor-memory','1536m','--executor-cores','2','--total-executor-cores','2',
    '--conf','spark.ui.enabled=false','--conf','spark.driver.host=spark-master',
    '--conf','spark.driver.bindAddress=0.0.0.0',
    '--conf',"spark.executorEnv.PYTHONPATH=$repoPath/silver-pilot/silver")
if ($Action -eq 'Contracts') { $jobArgs+="$repoPath/silver-pilot/silver/v2/tests/spark_contracts.py" }
else {
    $jobArgs+=@("$repoPath/silver-pilot/silver/jobs/silver_v2.py",'--spark','--spark-master','spark://spark-master:7077','--repo-root',$repoPath,
                '--output',"$resultRoot/$RunName",'--warehouse',"file://$resultRoot/warehouse",'--namespace',$Namespace)
    if ($Action -eq 'Representative') { $jobArgs+=@('--representative','--export-preview') }
    if ($Action -in @('Publish','Repeat')) { $jobArgs+='--write-iceberg' }
}
Write-Host "Starting $Action; unchanged master 1 CPU/3 GiB and worker 2 CPU/3 GiB. Log: $logFile"
$ErrorActionPreference='Continue'
& docker @jobArgs > $logFile 2>&1
$jobExit=$LASTEXITCODE
$ErrorActionPreference='Stop'
Get-Content -LiteralPath $logFile -Tail 25
if ($jobExit -ne 0) { throw "Spark failed ($jobExit); inspect log and retain uncertain-commit locks" }
