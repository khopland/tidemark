package io.github.khopland.tidemark.kafka;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.testcontainers.kafka.KafkaContainer;

/** A Kafka in Docker that the tests of a JVM share, each with topics of its own. */
final class Broker {

    private static final AtomicInteger TOPICS = new AtomicInteger();

    /** Started by the first test that needs it, and removed by Testcontainers after the JVM. */
    private static final class Server {
        static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.1.0");
        static final Admin ADMIN;
        static final KafkaProducer<String, String> PRODUCER;

        static {
            KAFKA.start();
            ADMIN = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
            PRODUCER = producer(Map.of());
        }
    }

    private Broker() {}

    static String servers() {
        return Server.KAFKA.getBootstrapServers();
    }

    static KafkaProducer<String, String> producer(Map<String, Object> config) {
        Map<String, Object> all = new HashMap<>(config);
        all.put("bootstrap.servers", servers());
        return new KafkaProducer<>(all, new StringSerializer(), new StringSerializer());
    }

    static String topic(int partitions) throws Exception {
        String topic = "topic-" + TOPICS.incrementAndGet();
        Server.ADMIN.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
        return topic;
    }

    static void send(String topic, int partition, String... values) {
        for (String value : values) {
            Server.PRODUCER.send(new ProducerRecord<>(topic, partition, "key", value));
        }
        Server.PRODUCER.flush();
    }

    /** Deletes the records before the offset, as retention does. */
    static void deleteBefore(String topic, int partition, long offset) throws Exception {
        Server.ADMIN.deleteRecords(Map.of(new TopicPartition(topic, partition), RecordsToDelete.beforeOffset(offset))).all().get();
    }
}
