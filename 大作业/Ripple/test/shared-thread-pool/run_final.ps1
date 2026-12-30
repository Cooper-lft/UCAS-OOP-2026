# 在独立目录构建两份源代码。默认使用仓库同级 Ripple_old/Ripple，保留实验输入和原始记录。
param([string]$Original="$PSScriptRoot/../../../Ripple_old/Ripple",
      [string]$Output="$PSScriptRoot/../target/final-forward-$(Get-Date -Format yyyyMMdd-HHmmss)")
$ErrorActionPreference='Stop'
$root=(Resolve-Path "$PSScriptRoot/../..").Path
$old=(Resolve-Path $Original).Path
New-Item -ItemType Directory $Output | Out-Null
$o=(Resolve-Path $Output).Path
foreach($v in 'new','old'){
    $src=if($v -eq 'new'){$root}else{$old}
    $dest="$o/$v"
    New-Item -ItemType Directory $dest | Out-Null
    Copy-Item "$src/pom.xml" $dest
    foreach($m in 'ripple-common','ripple-server','ripple-client'){
        New-Item -ItemType Directory "$dest/$m" | Out-Null
        Copy-Item "$src/$m/src","$src/$m/pom.xml" "$dest/$m" -Recurse
        if(Test-Path "$src/$m/assembly.xml"){Copy-Item "$src/$m/assembly.xml" "$dest/$m"}
    }
    Push-Location $dest
    try {
        mvn -o -B clean package "-DskipTests=$($v -eq 'old')" *> build.log
        if($LASTEXITCODE){throw "构建失败，见 $dest/build.log。请确认 Maven 已缓存依赖。"}
        tar -xf ripple-client/target/ripple-client-publish.tar.gz
        if($LASTEXITCODE){throw '解压失败'}
    } finally {Pop-Location}
}
$cp="$o;$o/new/ripple-client.jar;$o/new/lib/*"
javac -encoding UTF-8 -cp $cp -d $o "$PSScriptRoot/ForwardingChecks.java" "$PSScriptRoot/FinalProbe.java"
if($LASTEXITCODE){throw '实验编译失败'}
java -XX:ActiveProcessorCount=2 "-Dorg.slf4j.simpleLogger.defaultLogLevel=error" -cp $cp ForwardingChecks *> "$o/checks.log"
if($LASTEXITCODE){throw "回归检查失败，见 $o/checks.log"}
python -B "$PSScriptRoot/final_compare.py" $o
if($LASTEXITCODE){throw '实验中断，可使用同一个输出目录重新执行 final_compare.py'}
python -B "$PSScriptRoot/final_summary.py" $o
if($LASTEXITCODE){throw '汇总失败'}
Write-Output "结果目录 $o"
