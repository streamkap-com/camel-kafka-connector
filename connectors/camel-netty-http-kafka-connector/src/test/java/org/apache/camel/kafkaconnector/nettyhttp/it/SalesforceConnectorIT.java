package org.apache.camel.kafkaconnector.nettyhttp.it;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.connect.runtime.rest.entities.ConnectorStateInfo;
import org.apache.kafka.connect.util.clusters.EmbeddedConnectCluster;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The source task on a real Kafka Connect worker (in-JVM broker and worker) against a stand-in Salesforce: change
 * events, restarts, a replay id Salesforce no longer keeps, snapshots while records change, and webhook backpressure.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(180)
public class SalesforceConnectorIT {

    private static final String ACCOUNT = "Account";
    private static final String CONTACT = "Contact";

    private final ObjectMapper mapper = new ObjectMapper();
    private EmbeddedConnectCluster connect;
    private FakeSalesforce salesforce;
    private String name;
    private String prefix;

    @BeforeAll
    void startConnect() {
        Map<String, String> workerProps = new HashMap<>();
        workerProps.put("offset.flush.interval.ms", "500");
        // The connector is on the test classpath, not a plugin path with ServiceLoader manifests (as tests/itests-common)
        workerProps.put("plugin.discovery", "hybrid_warn");
        workerProps.put("key.converter", "org.apache.kafka.connect.json.JsonConverter");
        workerProps.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        workerProps.put("key.converter.schemas.enable", "false");
        workerProps.put("value.converter.schemas.enable", "false");
        connect = new EmbeddedConnectCluster.Builder().name("salesforce-it").numWorkers(1).workerProps(workerProps).build();
        connect.start();
    }

    @AfterAll
    void stopConnect() {
        connect.stop();
    }

    @BeforeEach
    void newSource() throws Exception {
        salesforce = new FakeSalesforce(FakeSalesforce.channelOf(ACCOUNT), FakeSalesforce.channelOf(CONTACT));
        name = "sf-" + UUID.randomUUID().toString().substring(0, 8);
        prefix = name + ".";
    }

    @AfterEach
    void deleteSource() {
        try {
            connect.deleteConnector(name);
        } finally {
            salesforce.close();
        }
    }

    @Test
    void everyRecordOfAChangeEventLandsIncludingOneEventAboutSeveral() throws Exception {
        List<String> contacts = salesforce.seed(CONTACT, 5);
        start(Map.of());

        salesforce.update(CONTACT, contacts.subList(0, 1), "single", false);
        salesforce.update(CONTACT, contacts.subList(1, 4), "together", true);

        List<JsonNode> rows = awaitRows(CONTACT, r -> count(r, "together") == 3 && count(r, "single") == 1);
        assertEquals(Set.copyOf(contacts.subList(1, 4)), ids(rows, "together"));
    }

    @Test
    void aChangeMadeWhileStoppedArrivesInsideTheNextSubscribeReplyAndIsDelivered() throws Exception {
        List<String> accounts = salesforce.seed(ACCOUNT, 1);
        start(Map.of());
        salesforce.update(ACCOUNT, accounts, "before", false);
        awaitRows(ACCOUNT, r -> count(r, "before") == 1);
        awaitCommitted(ACCOUNT);

        connect.stopConnector(name);
        salesforce.update(ACCOUNT, accounts, "while-stopped", false);
        connect.resumeConnector(name);

        // Account's waiting event rides in Contact's subscribe reply: delivered, not taken for a failed acknowledgement
        awaitRows(ACCOUNT, r -> count(r, "while-stopped") == 1);
    }

    @Test
    void aReplayIdSalesforceNoLongerKeepsResubscribesFromTheOldestKeptEventAndTheOthersStream() throws Exception {
        List<String> accounts = salesforce.seed(ACCOUNT, 1);
        List<String> contacts = salesforce.seed(CONTACT, 1);
        start(Map.of());
        // Both channels have a stored position, as in production; a channel without one resumes from new events only
        salesforce.update(ACCOUNT, accounts, "before", false);
        salesforce.update(CONTACT, contacts, "before", false);
        awaitRows(ACCOUNT, r -> count(r, "before") == 1);
        awaitRows(CONTACT, r -> count(r, "before") == 1);
        awaitCommitted(ACCOUNT);
        awaitCommitted(CONTACT);

        connect.stopConnector(name);
        salesforce.expire();
        connect.resumeConnector(name);
        salesforce.update(ACCOUNT, accounts, "after-expiry", false);
        salesforce.update(CONTACT, contacts, "after-expiry", false);

        awaitRows(ACCOUNT, r -> count(r, "after-expiry") == 1);
        awaitRows(CONTACT, r -> count(r, "after-expiry") == 1);
        assertEquals("RUNNING", taskState());
    }

    @Test
    void aReplayIdSalesforceNoLongerKeepsFailsTheTaskWhenConfiguredTo() throws Exception {
        List<String> accounts = salesforce.seed(ACCOUNT, 1);
        start(Map.of("camel.source.cdc.invalid.replay.id.behaviour", "fail"));
        salesforce.update(ACCOUNT, accounts, "before", false);
        awaitRows(ACCOUNT, r -> count(r, "before") == 1);
        awaitCommitted(ACCOUNT);

        connect.stopConnector(name);
        salesforce.expire();
        connect.resumeConnector(name);

        awaitState("FAILED");
        String trace = connect.connectorStatus(name).tasks().get(0).trace();
        assertTrue(trace.contains("no longer keeps replayId"), trace);
    }

    @Test
    void noChangeIsLostAcrossARestart() throws Exception {
        List<String> accounts = salesforce.seed(ACCOUNT, 2000);
        start(Map.of());
        // A stored position to resume from; without one a restart starts from new events by design
        salesforce.update(ACCOUNT, accounts.subList(0, 1), "first", false);
        awaitRows(ACCOUNT, r -> count(r, "first") == 1);
        awaitCommitted(ACCOUNT);

        salesforce.update(ACCOUNT, accounts, "burst", false);
        connect.restartConnectorAndTasks(name, false, true, false);

        awaitRows(ACCOUNT, r -> ids(r, "burst").size() == accounts.size());
    }

    @Test
    void aSnapshotSplitIntoPartsWhileRecordsChangeEndsAtTheSourcesState() throws Exception {
        List<String> accounts = salesforce.seed(ACCOUNT, 5000);
        start(Map.of("camel.source.snapshot.parallel.segments.min.rows", "1000"));
        salesforce.queryDelayMs(100);

        connect.kafka().produce(prefix + "signal", "{\"id\":\"" + UUID.randomUUID() + "\",\"type\":\"execute-snapshot\","
                + "\"data\":{\"data-collections\":[\"" + ACCOUNT + "\"],\"type\":\"INCREMENTAL\"}}");
        for (int wave = 0; wave < 8; wave++) {
            Thread.sleep(500);
            int w = wave;
            salesforce.update(ACCOUNT, IntStream.range(0, 25).mapToObj(i -> accounts.get((i * 197 + w * 31) % accounts.size()))
                    .distinct().toList(), "new-" + wave, false);
            salesforce.delete(ACCOUNT, List.of(accounts.get(4990 - wave * 7)));
        }
        salesforce.queryDelayMs(0);

        Map<String, Map<String, Object>> truth = salesforce.records(ACCOUNT);
        awaitRows(ACCOUNT, r -> snapshotIds(r).size() >= truth.size() && fold(r).equals(descriptions(truth)));
        Map<String, String> landed = fold(consume(ACCOUNT));

        assertEquals(truth.keySet(), landed.keySet(), "every live record once, no deleted record back");
        List<String> stale = truth.entrySet().stream()
                .filter(e -> !e.getValue().get("Description").equals(landed.get(e.getKey()))).map(Map.Entry::getKey).toList();
        assertEquals(List.of(), stale, "a newer change is never overwritten by an older snapshot row");
    }

    @Test
    void webhookEventsWaitForFreeSlotsInsteadOfGoingToTheDeadLetterQueue() throws Exception {
        int port = freePort();
        start(Map.of("camel.source.cdc.enabled", "false", "camel.source.maxNotCommittedRecords", "8",
                "camel.source.path.port", String.valueOf(port)));

        HttpClient http = HttpClient.newHttpClient();
        List<CompletableFuture<HttpResponse<String>>> sent = new ArrayList<>();
        for (int e = 0; e < 6; e++) {
            int event = e;
            String ids = IntStream.range(0, 4).mapToObj(i -> "\"001E" + event + "R" + i + "\"").collect(Collectors.joining(","));
            String body = "{\"channel\":\"/data/AccountChangeEvent\",\"data\":{\"event\":{\"replayId\":1},\"payload\":"
                    + "{\"Description\":\"webhook\",\"ChangeEventHeader\":{\"entityName\":\"Account\",\"changeType\":\"UPDATE\","
                    + "\"recordIds\":[" + ids + "]}}}}";
            sent.add(http.sendAsync(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/"))
                    .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                    HttpResponse.BodyHandlers.ofString()));
        }

        awaitRows(ACCOUNT, r -> count(r, "webhook") == 24);
        for (CompletableFuture<HttpResponse<String>> response : sent) {
            assertEquals(200, response.get().statusCode());
        }
        assertEquals(0, consumeTopic(prefix + "dlq").size());
    }

    // --- helpers ---

    private void start(Map<String, String> overrides) throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("connector.class", "org.apache.camel.kafkaconnector.nettyhttp.CamelNettyhttpSourceConnector");
        config.put("tasks.max", "1");
        config.put("topics", prefix + "default");
        config.put("bootstrap.servers", connect.kafka().bootstrapServers());
        config.put("camel.source.path.protocol", "http");
        config.put("camel.source.path.host", "127.0.0.1");
        config.put("camel.source.path.port", String.valueOf(freePort()));
        config.put("camel.source.payload.router.enabled", "true");
        config.put("camel.source.payload.router.type", "salesforce");
        config.put("camel.source.payload.router.flatten.detail", "true");
        config.put("camel.source.payload.router.flatten.detail.prefix", ""); // as the production sources set it
        config.put("camel.source.payload.router.topic.prefix", prefix);
        config.put("camel.source.cdc.enabled", "true");
        config.put("camel.source.cdc.channels", FakeSalesforce.channelOf(ACCOUNT) + "," + FakeSalesforce.channelOf(CONTACT));
        config.put("camel.source.dlq.enabled", "true");
        config.put("camel.source.dlq.topic", prefix + "dlq");
        config.put("camel.source.snapshot.mode", "no_data");
        config.put("camel.source.snapshot.objects", ACCOUNT + "," + CONTACT);
        config.put("camel.source.snapshot.max.threads", "4");
        config.put("camel.source.snapshot.chunk.delay.ms", "0");
        config.put("camel.source.snapshot.parallel.segments.enabled", "true");
        config.put("camel.source.snapshot.signal.topic", prefix + "signal");
        config.put("camel.source.snapshot.signal.poll.interval.ms", "500");
        config.put("camel.source.snapshot.salesforce.instance.url", salesforce.url);
        config.put("camel.source.snapshot.salesforce.auth.client.id", "id");
        config.put("camel.source.snapshot.salesforce.auth.client.secret", "secret");
        // The embedded broker does not create topics on first write
        config.put("topic.creation.default.replication.factor", "1");
        config.put("topic.creation.default.partitions", "1");
        config.putAll(overrides);
        for (String topic : List.of("signal", ACCOUNT, CONTACT, "dlq", "gap", "unknown")) {
            connect.kafka().createTopic(prefix + topic);
        }
        connect.configureConnector(name, config);
        awaitState("RUNNING");
        if (!"false".equals(config.get("camel.source.cdc.enabled"))) {
            await("both channels subscribed", () -> salesforce.subscribes(FakeSalesforce.channelOf(ACCOUNT)) > 0
                    && salesforce.subscribes(FakeSalesforce.channelOf(CONTACT)) > 0);
        }
    }

    /** The task's committed offset covers the channel's newest change, so a restart resumes after it. */
    private void awaitCommitted(String object) throws InterruptedException {
        String channel = FakeSalesforce.channelOf(object);
        long newest = salesforce.lastReplayId(channel);
        await("offset of " + channel + " reaches " + newest, () -> connect.connectorOffsets(name).offsets().stream()
                .map(o -> o.offset().get("replayId_" + channel))
                .anyMatch(v -> v instanceof Number n && n.longValue() >= newest));
    }

    private static void await(String what, java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + 60_000_000_000L;
        while (true) {
            boolean met;
            try {
                met = condition.getAsBoolean();
            } catch (RuntimeException notYet) {
                met = false;
            }
            if (met) {
                return;
            }
            assertTrue(System.nanoTime() < deadline, "timed out waiting for " + what);
            Thread.sleep(200);
        }
    }

    private static Map<String, String> descriptions(Map<String, Map<String, Object>> records) {
        Map<String, String> descriptions = new HashMap<>();
        records.forEach((id, record) -> descriptions.put(id, String.valueOf(record.get("Description"))));
        return descriptions;
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private String taskState() {
        ConnectorStateInfo status = connect.connectorStatus(name);
        return status.tasks().isEmpty() ? "NONE" : status.tasks().get(0).state();
    }

    private void awaitState(String state) throws InterruptedException {
        long deadline = System.nanoTime() + 60_000_000_000L;
        while (true) {
            String current;
            try {
                current = taskState();
            } catch (RuntimeException notYet) {
                current = "NONE";
            }
            if (current.equals(state)) {
                return;
            }
            assertTrue(System.nanoTime() < deadline, "task is " + current + ", not " + state);
            Thread.sleep(250);
        }
    }

    private List<JsonNode> awaitRows(String object, Predicate<List<JsonNode>> done) throws Exception {
        long deadline = System.nanoTime() + 90_000_000_000L;
        while (true) {
            List<JsonNode> rows = consume(object);
            if (done.test(rows)) {
                return rows;
            }
            assertTrue(System.nanoTime() < deadline, "rows of " + object + " never matched; got " + rows.size());
            Thread.sleep(500);
        }
    }

    private List<JsonNode> consume(String object) throws Exception {
        return consumeTopic(prefix + object);
    }

    /** Each record as {key, value}; values are JSON text inside a JSON string. */
    private List<JsonNode> consumeTopic(String topic) throws Exception {
        List<JsonNode> rows = new ArrayList<>();
        try {
            for (ConsumerRecord<byte[], byte[]> record : connect.kafka().consumeAll(5_000, topic)) {
                JsonNode value = mapper.readTree(record.value());
                if (value.isTextual()) {
                    value = mapper.readTree(value.asText());
                }
                ObjectNode row = mapper.createObjectNode();
                row.set("key", record.key() == null ? null : mapper.readTree(record.key()));
                row.set("value", value);
                rows.add(row);
            }
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException
                 | org.apache.kafka.common.KafkaException notYet) {
            return rows; // topic not created yet
        }
        return rows;
    }

    private static long count(List<JsonNode> rows, String description) {
        return rows.stream().filter(r -> description.equals(r.path("value").path("Description").asText(null))).count();
    }

    private static Set<String> ids(List<JsonNode> rows, String description) {
        return rows.stream().filter(r -> description.equals(r.path("value").path("Description").asText(null)))
                .map(r -> r.path("key").path("Id").asText()).collect(Collectors.toSet());
    }

    private static Set<String> snapshotIds(List<JsonNode> rows) {
        Set<String> ids = new HashSet<>();
        rows.stream().filter(r -> "SNAPSHOT".equals(r.path("value").path("__changeType").asText()))
                .forEach(r -> ids.add(r.path("key").path("Id").asText()));
        return ids;
    }

    /** What a destination upserting by Id ends with: snapshot rows replace, updates merge, deletes remove. */
    private static Map<String, String> fold(List<JsonNode> rows) {
        Map<String, String> landed = new HashMap<>();
        for (JsonNode row : rows) {
            String id = row.path("key").path("Id").asText();
            JsonNode value = row.path("value");
            if (value.path("__deleted").asBoolean()) {
                landed.remove(id);
            } else if (value.has("Description")) {
                landed.put(id, value.get("Description").asText());
            }
        }
        return landed;
    }
}
