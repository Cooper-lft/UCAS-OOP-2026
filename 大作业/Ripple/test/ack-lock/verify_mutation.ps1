# ACK 动态锁的反向测试。在独立目录编译一个提前删除锁条目的版本。
# MavenRepository 是本机 Maven 依赖目录，用来查找 JUnit 和 Hamcrest。
param([string] $MavenRepository = (Join-Path $env:USERPROFILE '.m2/repository'))
$ErrorActionPreference = 'Stop'
$base = (Get-Item -LiteralPath "$PSScriptRoot/../..").FullName
$module = Join-Path $base 'ripple-common'
$classes = Join-Path $module 'target/classes'
$tests = Join-Path $module 'target/test-classes'
$junit = Join-Path $MavenRepository 'junit/junit/4.13.1/junit-4.13.1.jar'
$hamcrest = Join-Path $MavenRepository 'org/hamcrest/hamcrest-core/1.3/hamcrest-core-1.3.jar'
$mutation = Join-Path $base ('test/target/mutation-' + [guid]::NewGuid().ToString('N').Substring(0, 8))
$null = New-Item -ItemType Directory -Path "$mutation/classes" -Force
$source = Get-Content -LiteralPath "$module/src/main/java/ripple/common/storage/sqlite/AckLockManager.java" -Raw -Encoding utf8
$expected = 'return --entry.users == 0 ? null : entry;'
if (!$source.Contains($expected)) { throw 'Mutation target missing' }
$source.Replace($expected, '--entry.users; return null;') | Set-Content -LiteralPath "$mutation/AckLockManager.java" -Encoding utf8NoBOM
& javac.exe --release 8 -encoding UTF-8 -cp $classes -d "$mutation/classes" "$mutation/AckLockManager.java"
if ($LASTEXITCODE -ne 0) { throw 'Mutant compilation failed' }
& java.exe -cp "$mutation/classes;$classes;$tests;$junit;$hamcrest" org.junit.runner.JUnitCore ripple.common.storage.sqlite.AckLockManagerTest *> "$mutation/junit.log"
$testExit = $LASTEXITCODE
if ($testExit -ne 1 -or !(Select-String -Quiet -LiteralPath "$mutation/junit.log" -Pattern 'same UUID entered twice')) {
    throw "Expected premature-removal failure was not observed, see $mutation/junit.log"
}
Write-Output "Mutation detected. Test log: $mutation/junit.log"
