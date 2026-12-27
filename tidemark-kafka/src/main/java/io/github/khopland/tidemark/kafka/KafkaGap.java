package io.github.khopland.tidemark.kafka;

/**
 * What a {@link KafkaSource} found when the offset to read from is not in the partition's log. Mostly retention
 * deleted the records before the feed had read them. If the topic was made again, or lost records with a broker, its
 * offsets may have started over, and {@code next} is before {@code cursor}. Reading goes on from {@code next}, unless
 * the gap handler throws.
 *
 * @param topic     the topic
 * @param partition the partition's number
 * @param cursor    the offset that was to be read
 * @param next      the offset that is read instead
 */
public record KafkaGap(String topic, int partition, long cursor, long next) {

    /** How many offsets were passed by, which is the most records that can be lost. 0 if the offsets started over: then nobody knows. */
    public long skipped() {
        return Math.max(0, next - cursor);
    }

    @Override
    public String toString() {
        String gap = "Kafka topic " + topic + " partition " + partition + " no longer has offset " + cursor + ", and is read from " + next + ": ";
        return gap + (next > cursor ? "up to " + skipped() + " records were deleted before they were read"
            : "its offsets have started over, so records may be lost, and others read twice");
    }
}
