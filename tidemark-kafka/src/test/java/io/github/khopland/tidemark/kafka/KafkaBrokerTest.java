package io.github.khopland.tidemark.kafka;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.FeedName;
import io.github.khopland.tidemark.FeedPublication;
import io.github.khopland.tidemark.PublishedFeed;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.test.FeedTester;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What a mocked consumer can't show: a real broker's offsets, transactions and deleted records. */
@Testcontainers(disabledWithoutDocker = true)
final class KafkaBrokerTest {

    private static List<String> values(Page<ConsumerRecord<String, String>, Long> page) {
        return page.entries().stream().map(ConsumerRecord::value).toList();
    }

    private static KafkaSource<String, String> source(String topic, Map<String, String> config) {
        Map<String, String> all = new HashMap<>(config);
        all.put("bootstrap.servers", Broker.servers());
        return KafkaSource.of(topic, all, StringDeserializer::new, StringDeserializer::new);
    }

    @Test
    void goesOnAfterRecordsThatWereDeletedAndTellsOfThem() throws Exception {
        String topic = Broker.topic(1);
        Broker.send(topic, 0, "v0", "v1", "v2", "v3", "v4");
        List<KafkaGap> gaps = new CopyOnWriteArrayList<>();
        try (KafkaSource<String, String> source = KafkaSource.strings(topic, Broker.servers()).onGap(gaps::add)) {
            source.open();
            assertThat(values(source.read("0", 0L, 1))).containsExactly("v0");
            assertThat(gaps).isEmpty();
            Broker.deleteBefore(topic, 0, 3);
            assertThat(values(source.read("0", 1L, 1))).as("what was fetched before").containsExactly("v1");
            Page<ConsumerRecord<String, String>, Long> page = source.read("0", 0L, 10);
            assertThat(values(page)).containsExactly("v3", "v4");
            assertThat(page.next()).isEqualTo(5);
            assertThat(gaps).containsExactly(new KafkaGap(topic, 0, 0, 3));
            assertThat(gaps.getFirst().skipped()).isEqualTo(3);
        }
    }

    @Test
    void goesOnWhereEverythingWasDeleted() throws Exception {
        String topic = Broker.topic(1);
        Broker.send(topic, 0, "v0", "v1");
        Broker.deleteBefore(topic, 0, 2);
        try (KafkaSource<String, String> source = KafkaSource.strings(topic, Broker.servers())) {
            source.open();
            Page<ConsumerRecord<String, String>, Long> page = source.read("0", 0L, 10);
            assertThat(page.entries()).isEmpty();
            assertThat(page.next()).isEqualTo(2);
            Broker.send(topic, 0, "v2");
            assertThat(values(source.read("0", 2L, 10))).containsExactly("v2");
        }
    }

    @Test
    void readsFromTheStartIfTheOffsetsStartedOver() throws Exception {
        String topic = Broker.topic(1);
        Broker.send(topic, 0, "v0");
        List<KafkaGap> gaps = new CopyOnWriteArrayList<>();
        try (KafkaSource<String, String> source = KafkaSource.strings(topic, Broker.servers()).onGap(gaps::add)) {
            source.open();
            assertThat(values(source.read("0", 100L, 10))).containsExactly("v0");
        }
        assertThat(gaps).containsExactly(new KafkaGap(topic, 0, 100, 0));
        assertThat(gaps.getFirst().skipped()).isZero();
        assertThat(gaps.getFirst()).asString().contains("started over");
    }

    @Test
    void staysAtTheGapIfTheHandlerThrowsOrKafkaIsToldTo() throws Exception {
        String topic = Broker.topic(1);
        Broker.send(topic, 0, "v0", "v1");
        Broker.deleteBefore(topic, 0, 1);
        try (KafkaSource<String, String> source = KafkaSource.strings(topic, Broker.servers()).onGap(gap -> {
            throw new IllegalStateException(gap.toString());
        })) {
            source.open();
            for (int i = 0; i < 2; i++) {
                assertThatThrownBy(() -> source.read("0", 0L, 10)).isInstanceOf(IllegalStateException.class).hasMessageContaining("up to 1 records");
            }
            assertThat(values(source.read("0", source.beginning("0"), 10))).containsExactly("v1");
        }
        try (KafkaSource<String, String> source = source(topic, Map.of("auto.offset.reset", "none"))) {
            source.open();
            assertThatThrownBy(() -> source.read("0", 0L, 10)).isInstanceOf(OffsetOutOfRangeException.class);
        }
    }

    interface OrderEvents extends PublishedFeed<String> {}

    @FeedName("orders")
    record Orders(String topic, List<ConsumerRecord<String, String>> read) implements FeedHandler<ConsumerRecord<String, String>> {

        @Override
        public FeedSource source() {
            return KafkaSource.strings(topic, Broker.servers());
        }

        @Override
        public void onEntry(ConsumerRecord<String, String> record, FeedContext ctx) {
            read.add(record);
        }
    }

    @Test
    void carriesAPublishedFeedToAFeedThatReadsIt() throws Exception {
        String topic = Broker.topic(3);
        List<ConsumerRecord<String, String>> read = new CopyOnWriteArrayList<>();
        try (FeedTester tester = FeedTester.of(builder -> builder.handler(new Orders(topic, read))
            .publish(FeedPublication.of(OrderEvents.class).to("kafka", KafkaSink.topic(topic, Broker.servers())))).start()) {
            OrderEvents events = tester.feeds().publisher(OrderEvents.class);
            for (int i = 0; i < 20; i++) {
                events.withHeaders(Map.of("type", "created")).append("order-" + i % 4, "event " + i);
            }
            tester.read("order-events-to-kafka");
            tester.read("orders");
        }
        assertThat(read).hasSize(20).allSatisfy(record -> {
            assertThat(header(record, "type")).isEqualTo("created");
            assertThat(UUID.fromString(header(record, KafkaSink.EVENT_ID_HEADER))).isNotNull();
        });
        for (int i = 0; i < 4; i++) {
            String key = "order-" + i;
            assertThat(read.stream().filter(record -> record.key().equals(key)).map(record -> Long.valueOf(header(record, KafkaSink.POSITION_HEADER))))
                .hasSize(5).isSorted();
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    @Test
    void readsPastWhatATransactionLeavesBehind() throws Exception {
        String topic = Broker.topic(1);
        try (KafkaProducer<String, String> producer = Broker.producer(Map.of("transactional.id", topic))) {
            producer.initTransactions();
            for (String value : List.of("a", "aborted", "b")) {
                producer.beginTransaction();
                producer.send(new ProducerRecord<>(topic, 0, "key", value));
                if (value.equals("aborted")) {
                    producer.flush();
                    producer.abortTransaction();
                } else {
                    producer.commitTransaction();
                }
            }
        }
        try (KafkaSource<String, String> source = source(topic, Map.of("isolation.level", "read_committed"))) {
            source.open();
            List<String> seen = new ArrayList<>();
            long cursor = 0;
            for (int reads = 0; reads < 20 && source.behind("0", cursor) > 0; reads++) {
                Page<ConsumerRecord<String, String>, Long> page = source.read("0", cursor, 1);
                seen.addAll(values(page));
                cursor = page.next();
            }
            assertThat(seen).containsExactly("a", "b");
            assertThat(source.behind("0", cursor)).isZero();
            assertThat(values(source.readBackward("0", cursor, null, 10))).containsExactly("b", "a");
        }
    }
}
