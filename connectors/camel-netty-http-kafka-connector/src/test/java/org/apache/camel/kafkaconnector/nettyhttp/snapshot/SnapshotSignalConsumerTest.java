package org.apache.camel.kafkaconnector.nettyhttp.snapshot;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class SnapshotSignalConsumerTest {

    private static final TopicPartition SIGNALS = new TopicPartition("source_1.streamkap_signal", 0);

    @Test
    void aSnapshotRequestTooOldToMatterIsNotRunAtStartup() {
        MockConsumer<String, String> kafka = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        SnapshotSignalConsumer consumer = new SnapshotSignalConsumer(kafka, SIGNALS.topic());
        kafka.rebalance(List.of(SIGNALS));
        kafka.updateBeginningOffsets(Map.of(SIGNALS, 0L));
        kafka.addRecord(signal(0, Duration.ofDays(30), "execute-snapshot", "Old"));
        kafka.addRecord(signal(1, Duration.ofMinutes(1), "execute-snapshot", "New"));
        kafka.addRecord(signal(2, Duration.ofDays(30), "stop-snapshot", "Old"));

        List<String> read = consumer.poll(Duration.ZERO).stream().map(s -> s.getType() + s.getObjects()).toList();

        assertEquals(List.of("execute-snapshot[New]", "stop-snapshot[Old]"), read);
    }

    private static ConsumerRecord<String, String> signal(long offset, Duration age, String type, String object) {
        String value = "{\"type\":\"" + type + "\",\"data\":{\"data-collections\":[\"" + object + "\"]}}";
        return new ConsumerRecord<>(SIGNALS.topic(), 0, offset, System.currentTimeMillis() - age.toMillis(),
                TimestampType.CREATE_TIME, 0, 0, "source_1", value, new RecordHeaders(), Optional.empty());
    }
}
