package com.example.kafkalab;

import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TopicExistsException;

public final class AdminDemo {
    private AdminDemo() {
    }

    public static void main(String[] args) throws Exception {
        String bootstrapServers = arg(args, 0, "localhost:9092");
        String topic = arg(args, 1, "orders");
        int partitions = Integer.parseInt(arg(args, 2, "3"));
        short replicationFactor = Short.parseShort(arg(args, 3, "1"));

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("client.id", "kafka-lab-admin");

        try (AdminClient admin = AdminClient.create(props)) {
            printCluster(admin);
            createTopicIfMissing(admin, topic, partitions, replicationFactor);
            printTopic(admin, topic);
        }
    }

    private static void printCluster(AdminClient admin) throws Exception {
        DescribeClusterResult cluster = admin.describeCluster();
        System.out.println("Cluster ID: " + cluster.clusterId().get());
        System.out.println("Controller: " + cluster.controller().get());
        System.out.println("Brokers:");
        for (Node node : cluster.nodes().get()) {
            System.out.printf("  brokerId=%d host=%s port=%d%n", node.id(), node.host(), node.port());
        }
    }

    private static void createTopicIfMissing(
            AdminClient admin,
            String topic,
            int partitions,
            short replicationFactor) throws Exception {
        Set<String> topics = admin.listTopics().names().get();
        if (topics.contains(topic)) {
            System.out.println("Topic already exists: " + topic);
            return;
        }

        NewTopic newTopic = new NewTopic(topic, partitions, replicationFactor);
        try {
            admin.createTopics(Collections.singletonList(newTopic)).all().get();
            System.out.println("Created topic: " + topic);
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof TopicExistsException) {
                System.out.println("Topic already exists: " + topic);
                return;
            }
            throw ex;
        }
    }

    private static void printTopic(AdminClient admin, String topic) throws Exception {
        DescribeTopicsResult result = admin.describeTopics(Collections.singletonList(topic));
        Map<String, org.apache.kafka.clients.admin.TopicDescription> descriptions = result.allTopicNames().get();

        org.apache.kafka.clients.admin.TopicDescription description = descriptions.get(topic);
        System.out.println("Topic: " + description.name());
        System.out.println("Internal: " + description.isInternal());
        System.out.println("Partitions:");

        for (TopicPartitionInfo partition : description.partitions()) {
            System.out.printf(
                    "  partition=%d leader=%s replicas=%s isr=%s%n",
                    partition.partition(),
                    partition.leader(),
                    partition.replicas(),
                    partition.isr());
        }
    }

    private static String arg(String[] args, int index, String defaultValue) {
        return args.length > index ? args[index] : defaultValue;
    }
}

