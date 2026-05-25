package com.example.kafkalab;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

public final class ProducerDemo {
    private ProducerDemo() {
    }

    public static void main(String[] args) {
        String bootstrapServers = arg(args, 0, "localhost:9092");
        String topic = arg(args, 1, "orders");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "kafka-lab-producer");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
        props.put(ProducerConfig.LINGER_MS_CONFIG, "10");

        List<OrderEvent> events = sampleEvents();

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (OrderEvent event : events) {
                String key = event.orderId();
                String value = toJson(event);

                ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
                producer.send(record, (metadata, exception) -> printResult(event, metadata, exception));
            }

            producer.flush();
        }
    }

    private static void printResult(OrderEvent event, RecordMetadata metadata, Exception exception) {
        if (exception != null) {
            System.err.printf(
                    "Send failed key=%s eventType=%s error=%s%n",
                    event.orderId(),
                    event.eventType(),
                    exception.getMessage());
            exception.printStackTrace(System.err);
            return;
        }

        System.out.printf(
                "Sent key=%s eventType=%s topic=%s partition=%d offset=%d%n",
                event.orderId(),
                event.eventType(),
                metadata.topic(),
                metadata.partition(),
                metadata.offset());
    }

    private static String toJson(OrderEvent event) {
        return String.format(
                "{\"eventId\":\"%s\",\"eventType\":\"%s\",\"orderId\":\"%s\",\"amount\":%.2f,\"occurredAt\":\"%s\"}",
                UUID.randomUUID(),
                event.eventType(),
                event.orderId(),
                event.amount(),
                Instant.now());
    }

    private static List<OrderEvent> sampleEvents() {
        List<OrderEvent> events = new ArrayList<>();

        for (int i = 1; i <= 30; i++) {
            events.add(new OrderEvent("OrderCreated", "order-" + i, 10.00 + i));
        }

        events.add(new OrderEvent("PaymentCompleted", "order-1", 11.00));
        events.add(new OrderEvent("OrderShipped", "order-1", 11.00));
        events.add(new OrderEvent("PaymentCompleted", "order-2", 12.00));
        events.add(new OrderEvent("OrderCancelled", "order-3", 13.00));
        events.add(new OrderEvent("BadEvent", "order-bad", -1.00));

        return events;
    }

    private static String arg(String[] args, int index, String defaultValue) {
        return args.length > index ? args[index] : defaultValue;
    }

    private record OrderEvent(String eventType, String orderId, double amount) {
    }
}
