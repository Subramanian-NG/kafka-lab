# Kafka Lab

Small Java demo for Kafka admin, producer, and consumer clients.

This uses the Kafka client JARs from your local Kafka installation:

```text
D:\installation\kafka
```

## Prerequisite

Start Kafka first:

```powershell
D:\installation\kafka\bin\windows\kafka-server-start.bat D:\installation\kafka\config\server.properties
```

## Compile

From this `kafka-lab` folder:

```powershell
.\scripts\compile.ps1
```

## Admin Client

Creates the `orders` topic if needed, then prints cluster/topic details:

```powershell
.\scripts\run-admin.ps1
```

Production comparison: topic creation is usually handled by IaC/platform tooling, but the AdminClient is what those tools often use underneath.

## Producer

Sends sample order events:

```powershell
.\scripts\run-producer.ps1
```

Production comparison: this would be code inside a service such as Order Service, usually using `orderId` as the message key.

## Consumer

Consumes messages as a consumer group:

```powershell
.\scripts\run-consumer.ps1
```

By default, the consumer keeps polling until you stop it with `Ctrl+C`.

Default group:

```text
order-audit-service
```

Production comparison: this would usually run as a long-lived pod. Multiple pods with the same `group.id` share partitions.

## Useful Variations

Run another consumer group:

```powershell
.\scripts\run-consumer.ps1 -GroupId inventory-service
```

Run a bounded demo that exits after 10 messages:

```powershell
.\scripts\run-consumer.ps1 -GroupId inventory-service -MaxMessages 10
```

Simulate a crash before offset commit:

```powershell
.\scripts\run-consumer.ps1 -GroupId crash-demo -CrashAfter 1
```

The consumer sends unsupported `BadEvent` records to:

```text
orders.dead-letter
```

Create the DLQ topic before testing that path:

```powershell
D:\installation\kafka\bin\windows\kafka-topics.bat --create --topic orders.dead-letter --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

Run the same group in another terminal:

```powershell
.\scripts\run-consumer.ps1 -GroupId inventory-service
```

That demonstrates how instances in the same group split partitions.

Inspect the group from Kafka CLI:

```powershell
D:\installation\kafka\bin\windows\kafka-consumer-groups.bat --describe --group inventory-service --bootstrap-server localhost:9092
```
