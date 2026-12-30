# 消息转发实验入口。参数 Repeat 为每档重复次数，Targets 为每档的 TCP 接收端数量。
param(
    [ValidateRange(1, 100)] [int] $Repeat = 3,
    [ValidateRange(1, 200)] [int[]] $Targets = @(1, 10, 30, 50, 100, 200)
)
$ErrorActionPreference = 'Stop'
$root = (Get-Item -LiteralPath "$PSScriptRoot/../..").FullName
$testRoot = (Get-Item -LiteralPath "$PSScriptRoot/..").FullName
$library = & python.exe "$testRoot/prepare_dependencies.py"
if ($LASTEXITCODE -ne 0) { throw '准备实验依赖失败。' }

$clientClasses = Join-Path $root 'ripple-client/target/classes'
$commonClasses = Join-Path $root 'ripple-common/target/classes'
if (!(Test-Path -LiteralPath $clientClasses) -or !(Test-Path -LiteralPath $commonClasses)) {
    throw '请先在 Ripple 根目录执行 mvn -DskipTests package。'
}
$runId = [guid]::NewGuid().ToString('N').Substring(0, 8)
$output = Join-Path $testRoot "target/forward-$runId"
$null = New-Item -ItemType Directory -Path $output -Force
$classPath = "$output;$clientClasses;$commonClasses;$library/*"

# 单独保存每次运行的产物，便于重复实验和校对原始数据。
$previousClassPath = $env:CLASSPATH
Push-Location -LiteralPath $output
try {
    $env:CLASSPATH = $classPath
    & javac.exe -encoding UTF-8 -cp $classPath -d $output "$PSScriptRoot/Probe.java" "$PSScriptRoot/Plain.java"
    if ($LASTEXITCODE -ne 0) { throw '编译转发实验失败。' }
    & python.exe "$PSScriptRoot/run.py" $Repeat @Targets
    if ($LASTEXITCODE -ne 0) { throw 'JFR 实验失败。' }
    & python.exe "$PSScriptRoot/plain.py" $Repeat @Targets
    if ($LASTEXITCODE -ne 0) { throw '性能实验失败。' }
    & python.exe "$PSScriptRoot/summary.py"
    if ($LASTEXITCODE -ne 0) { throw '汇总或校验失败。' }
    Write-Output "实验结果位于 $output"
} finally {
    $env:CLASSPATH = $previousClassPath
    Pop-Location
}
