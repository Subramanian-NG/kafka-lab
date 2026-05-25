param(
    [string]$KafkaHome = "D:\installation\kafka",
    [string]$BootstrapServers = "localhost:9092",
    [string]$Topic = "orders"
)

$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$ClassPath = "$ProjectRoot\out;$KafkaHome\libs\*"

java -cp $ClassPath com.example.kafkalab.ProducerDemo $BootstrapServers $Topic

