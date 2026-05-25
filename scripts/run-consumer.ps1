param(
    [string]$KafkaHome = "D:\installation\kafka",
    [string]$BootstrapServers = "localhost:9092",
    [string]$Topic = "orders",
    [string]$GroupId = "order-audit-service",
    [int]$MaxMessages = 0,
    [int]$CrashAfter = 0
)

$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$ClassPath = "$ProjectRoot\out;$KafkaHome\libs\*"

java -cp $ClassPath com.example.kafkalab.ConsumerDemo $BootstrapServers $Topic $GroupId $MaxMessages $CrashAfter
