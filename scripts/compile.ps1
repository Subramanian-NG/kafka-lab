param(
    [string]$KafkaHome = "D:\installation\kafka"
)

$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$SourceRoot = Join-Path $ProjectRoot "src\main\java"
$OutDir = Join-Path $ProjectRoot "out"
$KafkaLibs = Join-Path $KafkaHome "libs\*"

if (-not (Test-Path $KafkaLibs)) {
    throw "Kafka libs not found at $KafkaLibs"
}

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null

$Sources = Get-ChildItem -Path $SourceRoot -Recurse -Filter *.java | ForEach-Object { $_.FullName }
if (-not $Sources) {
    throw "No Java sources found under $SourceRoot"
}

javac -proc:none -cp $KafkaLibs -d $OutDir $Sources
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}

Write-Host "Compiled Java classes to $OutDir"
