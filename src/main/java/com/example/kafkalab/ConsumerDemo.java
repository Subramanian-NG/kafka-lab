package com.example.kafkalab;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class ConsumerDemo {
    private ConsumerDemo() {
    }

    public static void main(String[] args) {
        String bootstrapServers = arg(args, 0, "localhost:9092");
        String topic = arg(args, 1, "orders");
        String groupId = arg(args, 2, "order-audit-service");
        int maxMessages = Integer.parseInt(arg(args, 3, "0"));
        int crashAfter = Integer.parseInt(arg(args, 4, "0"));

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "kafka-lab-consumer-" + System.currentTimeMillis());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "10");

        int consumed = 0;
        int emptyPolls = 0;

        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.CLIENT_ID_CONFIG, "kafka-lab-dlq-producer");
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        try (
                KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
                KafkaProducer<String, String> dlqProducer = new KafkaProducer<>(producerProps)) {
            consumer.subscribe(Collections.singletonList(topic));
            if (maxMessages > 0) {
                System.out.printf(
                        "Consuming topic=%s groupId=%s maxMessages=%d crashAfter=%d%n",
                        topic,
                        groupId,
                        maxMessages,
                        crashAfter);
            } else {
                System.out.printf(
                        "Consuming topic=%s groupId=%s continuously crashAfter=%d. Press Ctrl+C to stop.%n",
                        topic,
                        groupId,
                        crashAfter);
            }

            while (maxMessages <= 0 || consumed < maxMessages) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));

                if (records.isEmpty()) {
                    emptyPolls++;
                    if (emptyPolls % 10 == 0) {
                        System.out.println("No records available yet. Consumer is still polling...");
                    }
                    continue;
                }

                emptyPolls = 0;
                Map<TopicPartition, OffsetAndMetadata> processedOffsets = new HashMap<>();

                for (ConsumerRecord<String, String> record : records) {
                    if (maxMessages > 0 && consumed >= maxMessages) {
                        break;
                    }
                    System.out.printf(
                            "Consumed topic=%s partition=%d offset=%d key=%s value=%s%n",
                            record.topic(),
                            record.partition(),
                            record.offset(),
                            record.key(),
                            record.value());

                    if (isBadEvent(record.value())) {
                        String dlqTopic = topic + ".dead-letter";
                        String dlqValue = String.format(
                                "{\"reason\":\"unsupported event type\",\"sourceTopic\":\"%s\",\"sourcePartition\":%d,"
                                        + "\"sourceOffset\":%d,\"originalValue\":%s}",
                                record.topic(),
                                record.partition(),
                                record.offset(),
                                record.value());
                        try {
                            dlqProducer.send(new ProducerRecord<>(dlqTopic, record.key(), dlqValue)).get();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException("Interrupted while sending record to DLQ", e);
                        } catch (ExecutionException e) {
                            throw new RuntimeException("Failed to send record to DLQ", e);
                        }
                        System.out.printf(
                                "Sent failed record to DLQ topic=%s key=%s sourcePartition=%d sourceOffset=%d%n",
                                dlqTopic,
                                record.key(),
                                record.partition(),
                                record.offset());
                    }

                    consumed++;

                    TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
                    processedOffsets.put(topicPartition, new OffsetAndMetadata(record.offset() + 1));

                    if (crashAfter > 0 && consumed >= crashAfter) {
                        System.err.println("Simulating crash before offset commit");
                        System.exit(2);
                    }
                }

                if (!processedOffsets.isEmpty()) {
                    consumer.commitSync(processedOffsets);
                    System.out.println("Committed offsets after processed records");
                }
            }
        }

        System.out.println("Consumer finished. Messages consumed: " + consumed);
    }

    private static boolean isBadEvent(String value) {
        return value != null && value.contains("\"eventType\":\"BadEvent\"");
    }

    private static String arg(String[] args, int index, String defaultValue) {
        return args.length > index ? args[index] : defaultValue;
    }
}
