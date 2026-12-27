package io.github.khopland.tidemark.kafka;

import java.util.List;
import java.util.stream.IntStream;

import io.github.khopland.tidemark.source.CursorSource;
import io.github.khopland.tidemark.test.CursorSourceTck;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers(disabledWithoutDocker = true)
final class KafkaSourceTckTest extends CursorSourceTck<ConsumerRecord<String, String>, Long> {

    private String topic = "";

    @Override
    protected CursorSource<ConsumerRecord<String, String>, Long> newSource() throws Exception {
        topic = Broker.topic(1);
        return KafkaSource.strings(topic, Broker.servers());
    }

    @Override
    protected List<String> append(CursorSource<ConsumerRecord<String, String>, Long> source, String partition, int count) {
        List<String> values = IntStream.range(0, count).mapToObj(i -> "v" + i).toList();
        Broker.send(topic, Integer.parseInt(partition), values.toArray(String[]::new));
        return values;
    }

    @Override
    protected String id(ConsumerRecord<String, String> entry) {
        return entry.value();
    }
}
