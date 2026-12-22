package org.apache.camel.kafkaconnector.nettyhttp.snapshot;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Kafka consumer that reads snapshot signal commands from a signal topic.
 * Signals trigger incremental or blocking snapshots on demand.
 */
public class SnapshotSignalConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(SnapshotSignalConsumer.class);

    // Streamkap marks a snapshot that has not started after 15 minutes as failed, so an older request is dead. Without
    // this, a source that could not read signals before would run every request still in the topic on its first start.
    private static final Duration MAX_REQUEST_AGE = Duration.ofMinutes(15);

    private final Consumer<String, String> consumer;
    private final ObjectMapper objectMapper;

    public SnapshotSignalConsumer(String bootstrapServers, String signalTopic, String groupId) {
        this(new KafkaConsumer<>(consumerProps(bootstrapServers, groupId)), signalTopic);
        LOG.info("Snapshot signal consumer initialized, topic: {}, group: {}, bootstrap: {}", signalTopic, groupId, bootstrapServers);
    }

    SnapshotSignalConsumer(Consumer<String, String> consumer, String signalTopic) {
        this.consumer = consumer;
        this.consumer.subscribe(Collections.singletonList(signalTopic));
        this.objectMapper = new ObjectMapper();
    }

    private static Properties consumerProps(String bootstrapServers, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "10");
        return props;
    }

    @SuppressWarnings("unchecked")
    public List<SnapshotSignal> poll(Duration timeout) {
        List<SnapshotSignal> signals = new ArrayList<>();

        try {
            ConsumerRecords<String, String> records = consumer.poll(timeout);

            for (ConsumerRecord<String, String> record : records) {
                try {
                    Map<String, Object> signalData = objectMapper.readValue(record.value(), Map.class);
                    SnapshotSignal signal = parseSignal(signalData);
                    if (signal != null && "execute-snapshot".equals(signal.getType())
                            && record.timestamp() < System.currentTimeMillis() - MAX_REQUEST_AGE.toMillis()) {
                        LOG.warn("Ignoring a snapshot request from {}: {}", Instant.ofEpochMilli(record.timestamp()), signal);
                    } else if (signal != null) {
                        signals.add(signal);
                        LOG.info("Received snapshot signal: {}", signal);
                    }
                } catch (Exception e) {
                    LOG.error("Failed to parse snapshot signal: {}", record.value(), e);
                }
            }
        } catch (Exception e) {
            LOG.error("Error polling snapshot signals: {}", e.getMessage());
        }

        return signals;
    }

    @SuppressWarnings("unchecked")
    private SnapshotSignal parseSignal(Map<String, Object> signalData) {
        String id = (String) signalData.get("id");
        String type = (String) signalData.get("type");

        if (type == null) {
            LOG.warn("Signal missing 'type' field, ignoring: {}", signalData);
            return null;
        }

        Map<String, Object> data = (Map<String, Object>) signalData.getOrDefault("data", Collections.emptyMap());

        return new SnapshotSignal(id, type, data);
    }

    public void close() {
        try {
            consumer.close();
            LOG.info("Snapshot signal consumer closed");
        } catch (Exception e) {
            LOG.error("Error closing signal consumer: {}", e.getMessage());
        }
    }

    /**
     * Parsed snapshot signal.
     */
    public static class SnapshotSignal {
        private final String id;
        private final String type;
        private final Map<String, Object> data;

        public SnapshotSignal(String id, String type, Map<String, Object> data) {
            this.id = id;
            this.type = type;
            this.data = data;
        }

        public String getId() { return id; }
        public String getType() { return type; }
        public Map<String, Object> getData() { return data; }

        @SuppressWarnings("unchecked")
        public List<String> getObjects() {
            // Support both formats:
            // Debezium: "data-collections": ["Account"]
            // Ours:     "objects": ["Account"]
            Object objects = data.get("data-collections");
            if (objects == null) {
                objects = data.get("objects");
            }
            if (objects instanceof List) {
                return (List<String>) objects;
            }
            return Collections.emptyList();
        }

        public SnapshotType getSnapshotType() {
            // Support both formats:
            // Debezium: "type": "INCREMENTAL"
            // Ours:     "snapshot_type": "INCREMENTAL"
            String typeStr = (String) data.get("type");
            if (typeStr == null) {
                typeStr = (String) data.get("snapshot_type");
            }
            if (typeStr == null) {
                typeStr = "INCREMENTAL";
            }
            try {
                return SnapshotType.valueOf(typeStr.toUpperCase());
            } catch (IllegalArgumentException e) {
                return SnapshotType.INCREMENTAL;
            }
        }

        public int getChunkSize(int defaultSize) {
            Object size = data.get("chunk_size");
            if (size == null) {
                size = data.get("chunk-size");
            }
            if (size instanceof Number) {
                return ((Number) size).intValue();
            }
            return defaultSize;
        }

        public String getAdditionalCondition() {
            String condition = (String) data.get("additional_condition");
            if (condition == null) {
                condition = (String) data.get("additional-condition");
            }
            return condition;
        }

        @Override
        public String toString() {
            return "SnapshotSignal{id='" + id + "', type='" + type + "', objects=" + getObjects()
                    + ", snapshotType=" + getSnapshotType() + "}";
        }
    }
}
