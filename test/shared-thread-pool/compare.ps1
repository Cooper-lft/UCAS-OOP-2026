# 消息转发实验二入口。Repeat 是每档轮次，Targets 是每档的本机接收端数。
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

# 每次运行单独留存逐轮数据、环境信息和汇总，避免复测覆盖历史结果。
$runId = [guid]::NewGuid().ToString('N').Substring(0, 8)
$output = Join-Path $testRoot "target/forward-compare-$runId"
$null = New-Item -ItemType Directory -Path $output -Force
$classPath = "$output;$clientClasses;$commonClasses;$library/*"
$previousClassPath = $env:CLASSPATH
Push-Location -LiteralPath $output
try {
    $env:CLASSPATH = $classPath
    & javac.exe -encoding UTF-8 -cp $classPath -d $output "$PSScriptRoot/CompareProbe.java" "$PSScriptRoot/SharedForwarder.java"
    if ($LASTEXITCODE -ne 0) { throw '编译实验二探针失败。' }
    Write-Output "实验二输出目录 $output"
    & python.exe "$PSScriptRoot/compare.py" $Repeat @Targets
    if ($LASTEXITCODE -ne 0) { throw '实验二失败，请检查逐轮输出。' }
} finally {
    $env:CLASSPATH = $previousClassPath
    Pop-Location
}
