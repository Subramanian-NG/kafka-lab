param(
    [string]$KafkaHome = "D:\installation\kafka",
    [string]$BootstrapServers = "localhost:9092",
    [string]$Topic = "orders",
    [int]$Partitions = 3,
    [int]$ReplicationFactor = 1
)

$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$ClassPath = "$ProjectRoot\out;$KafkaHome\libs\*"

java -cp $ClassPath com.example.kafkalab.AdminDemo $BootstrapServers $Topic $Partitions $ReplicationFactor

