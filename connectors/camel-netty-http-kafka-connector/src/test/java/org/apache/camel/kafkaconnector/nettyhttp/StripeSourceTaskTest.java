package org.apache.camel.kafkaconnector.nettyhttp;

import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.kafkaconnector.nettyhttp.routing.PayloadRouter;
import org.apache.camel.kafkaconnector.nettyhttp.routing.PayloadRoutingStrategy;
import org.apache.camel.kafkaconnector.nettyhttp.routing.RoutedRecord;
import org.apache.camel.kafkaconnector.nettyhttp.routing.UnknownTypeBehavior;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.ChunkReader;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.ChunkReaderFactory;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.SnapshotRecord;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class StripeSourceTaskTest {

    private static final String INVOICE = "{\"id\":\"in_1\",\"object\":\"invoice\",\"lines\":{\"object\":\"list\","
            + "\"data\":[{\"id\":\"il_1\",\"amount\":5},{\"id\":\"il_2\",\"amount\":7}]}}";

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void nestedRowsOfASnapshotMatchTheOnesOfAWebhook() throws Exception {
        PayloadRoutingStrategy strategy = PayloadRouter.createStrategy("stripe");
        strategy.configure("", UnknownTypeBehavior.SKIP, "unknown");
        strategy.configureAdvanced(Set.of("invoice.lines"), false, "", true, null);
        List<RoutedRecord> webhook = strategy.route(map(
                "{\"id\":\"evt_1\",\"type\":\"invoice.updated\",\"data\":{\"object\":" + INVOICE + "}}"));

        List<SourceRecord> snapshot = snapshotRows(map(INVOICE));

        assertEquals(2, snapshot.size());
        for (int i = 0; i < 2; i++) {
            RoutedRecord expected = webhook.get(i + 1);
            SourceRecord actual = snapshot.get(i);
            Map<String, Object> payload = map(actual.value().toString());
            payload.keySet().removeIf(name -> name.startsWith("__"));
            assertEquals(expected.getTopic(), actual.topic());
            assertEquals(map(expected.getPayload()), payload);
            expected.getKeyFields().forEach((name, value) -> assertEquals(value, ((Struct) actual.key()).get(name)));
        }
    }

    @Test
    void aSnapshotWithoutAnApiKeyFailsWithTheReason() {
        ChunkReader reader = ChunkReaderFactory.create("stripe", Map.of());

        Exception failure = assertThrows(Exception.class, () -> reader.readChunk("customer", null, null, 10, null));

        assertTrue(failure.getMessage().contains("no Stripe API key"), failure.getMessage());
    }

    private List<SourceRecord> snapshotRows(Map<String, Object> invoice) throws Exception {
        CamelNettyhttpSourceTask task = new CamelNettyhttpSourceTask();
        List<SourceRecord> records = new ArrayList<>();
        try (ServerSocket socket = new ServerSocket(0)) {
            String port = String.valueOf(socket.getLocalPort());
            socket.close();
            task.start(Map.of("name", "source_1", "topics", "source_1", "camel.source.path.protocol", "http",
                    "camel.source.path.host", "127.0.0.1", "camel.source.path.port", port,
                    "camel.source.payload.router.enabled", "true", "camel.source.payload.router.type", "stripe",
                    "camel.source.payload.router.fanout.fields", "invoice.lines"));
            task.fanoutSnapshotRecord(new SnapshotRecord("invoice", invoice, Map.of("id", "in_1"),
                    Map.of(), Map.of()), records);
        } finally {
            task.stop();
        }
        return records;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> map(String json) throws Exception {
        return mapper.readValue(json, Map.class);
    }
}
