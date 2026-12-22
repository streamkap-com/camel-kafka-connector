package org.apache.camel.kafkaconnector.nettyhttp;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The real source task against a stub Salesforce: token endpoint, CometD stream and SOQL queries. */
public class SalesforceSourceTaskTest {

    private static final int ROWS = 1000;
    private static final int EVENTS = 700;
    private static final Pattern AFTER = Pattern.compile("Id > '(\\d+)'");

    private final ObjectMapper mapper = new ObjectMapper();
    private final CamelNettyhttpSourceTask task = new CamelNettyhttpSourceTask();
    private HttpServer salesforce;
    private final CountDownLatch allRowsRead = new CountDownLatch(1);
    private List<String> events = List.of();
    private String url;
    private int port;
    private volatile boolean refuseSubscribe;
    private Map<String, Object> storedOffset;

    @BeforeEach
    void setUp() throws Exception {
        salesforce = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        salesforce.setExecutor(Executors.newCachedThreadPool());
        url = "http://127.0.0.1:" + salesforce.getAddress().getPort();
        salesforce.createContext("/services/oauth2/token", exchange ->
                reply(exchange, "{\"access_token\":\"t\",\"instance_url\":\"" + url + "\"}"));
        salesforce.createContext("/services/data/", this::query);
        salesforce.createContext("/cometd/", this::cometd);
        salesforce.start();
        task.initialize(new Context());
    }

    @AfterEach
    void tearDown() {
        task.stop();
        salesforce.stop(0);
    }

    @Test
    void changeEventsStreamWithoutWaitingForWebhookRequestsAndEachOffsetCoversOnlyEventsUpToItsOwn() throws Exception {
        events = IntStream.rangeClosed(1, EVENTS).mapToObj(i -> event(i, "00001")).toList();
        task.start(props(Map.of("camel.source.cdc.enabled", "true",
                "camel.source.cdc.channels", "/data/AccountChangeEvent")));
        List<SourceRecord> records = new ArrayList<>(poll(1));
        long start = System.nanoTime();

        records.addAll(poll(EVENTS - records.size()));

        assertEquals(IntStream.rangeClosed(1, EVENTS).mapToObj(Long::valueOf).toList(), records.stream()
                .map(r -> r.sourceOffset().get("replayId_/data/AccountChangeEvent")).toList());
        assertTrue(System.nanoTime() - start < 3_000_000_000L, "waiting a second per 100 records takes over 5 seconds");
    }

    @Test
    void anEventAboutSeveralRecordsChangesEachAndCountsAsDeliveredWithTheLast() throws Exception {
        events = List.of(event(1, "00001"), event(2, "00002\",\"00003\",\"00004"));
        task.start(props(Map.of("camel.source.cdc.enabled", "true",
                "camel.source.cdc.channels", "/data/AccountChangeEvent")));

        List<SourceRecord> records = poll(4);

        assertEquals(List.of("00001", "00002", "00003", "00004"),
                records.stream().map(r -> ((Struct) r.key()).get("Id")).toList());
        assertEquals(List.of(1L, 1L, 1L, 2L), records.stream()
                .map(r -> r.sourceOffset().get("replayId_/data/AccountChangeEvent")).toList());
    }

    @Test
    void aSubscriberFailureFailsTheTask() throws Exception {
        refuseSubscribe = true;
        storedOffset = Map.of("replayId_/data/AccountChangeEvent", 30089745L);
        task.start(props(Map.of("camel.source.cdc.enabled", "true",
                "camel.source.cdc.channels", "/data/AccountChangeEvent",
                "camel.source.cdc.invalid.replay.id.behaviour", "fail")));

        long deadline = System.nanoTime() + 5_000_000_000L;
        ConnectException failed = null;
        while (failed == null) {
            assertTrue(System.nanoTime() < deadline, "task never failed");
            try {
                task.poll();
            } catch (ConnectException e) {
                failed = e;
            }
        }

        assertTrue(!(failed instanceof RetriableException), "retriable would keep the task RUNNING");
        assertTrue(failed.getMessage().contains("no longer keeps replayId 30089745"), failed.getMessage());
    }

    @Test
    void aWindowShorterThanALongPollIsRejected() {
        org.apache.kafka.common.config.ConfigException rejected = org.junit.jupiter.api.Assertions.assertThrows(
                org.apache.kafka.common.config.ConfigException.class,
                () -> new CamelNettyhttpSourceConnectorConfig(props(Map.of("camel.source.cdc.max.unhealthy.ms", "300"))));
        assertTrue(rejected.getMessage().contains("camel.source.cdc.max.unhealthy.ms"), rejected.getMessage());
    }

    @Test
    void aWebhookEventWaitsForFreeSlotsInsteadOfGoingToTheDeadLetterQueue() throws Exception {
        task.start(props(Map.of("camel.source.maxNotCommittedRecords", "4")));
        CompletableFuture<HttpResponse<String>> first = post(event(1, "00001\",\"00002\",\"00003"));
        List<SourceRecord> inFlight = poll(3);

        CompletableFuture<HttpResponse<String>> second = post(event(2, "00004\",\"00005"));
        pollUntilHeld();
        assertTrue(!second.isDone(), "held unacknowledged, so its sender waits");

        inFlight.forEach(r -> task.commitRecord(r, null));
        assertEquals(200, first.get(5, TimeUnit.SECONDS).statusCode());
        List<SourceRecord> released = poll(2);
        assertEquals(List.of("00004", "00005"), released.stream().map(r -> ((Struct) r.key()).get("Id")).toList());
        released.forEach(r -> task.commitRecord(r, null));
        assertEquals(200, second.get(5, TimeUnit.SECONDS).statusCode());
    }

    @Test
    void aWebhookEventHeldTooLongWithoutADeadLetterQueueFailsSoItsSenderRetries() throws Exception {
        task.start(props(Map.of("camel.source.maxNotCommittedRecords", "4")));
        task.maxHoldNanos = TimeUnit.MILLISECONDS.toNanos(300);
        post(event(1, "00001\",\"00002\",\"00003"));
        poll(3);

        CompletableFuture<HttpResponse<String>> held = post(event(2, "00004\",\"00005"));
        pollUntilHeld();
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (task.holdsExchange()) {
            assertTrue(System.nanoTime() < deadline, "still held");
            assertNoRecords(task.poll());
        }

        HttpResponse<String> failed = held.get(5, TimeUnit.SECONDS);
        assertEquals(503, failed.statusCode(), "refused, not acknowledged: nothing kept it");
        assertTrue(!failed.body().contains("at org."), "no stack trace for an unauthenticated sender: " + failed.body());
    }

    @Test
    void aWebhookEventThatCanNeverFitGoesToTheDeadLetterQueueAtOnce() throws Exception {
        task.start(props(Map.of("camel.source.maxNotCommittedRecords", "4")));

        CompletableFuture<HttpResponse<String>> tooBig = post(event(1, "00001\",\"00002\",\"00003\",\"00004\",\"00005"));

        long deadline = System.nanoTime() + 5_000_000_000L;
        while (!tooBig.isDone()) {
            assertTrue(System.nanoTime() < deadline, "not acknowledged");
            assertNoRecords(task.poll());
        }
        assertEquals(200, tooBig.get().statusCode());
        assertTrue(!task.holdsExchange());
    }

    @Test
    void aSnapshotReadsEveryRowSignedInWithoutAUsername() throws Exception {
        task.start(props(Map.of("camel.source.snapshot.mode", "initial", "camel.source.snapshot.objects", "Account",
                "camel.source.snapshot.chunk.delay.ms", "0")));

        List<SourceRecord> records = poll(ROWS);

        assertEquals(ROWS, records.stream().map(SourceRecord::key).distinct().count());
    }

    @Test
    void aSnapshotRowMatchesItsChangeEventsAndNeverFollowsThemWithAnOlderCopy() throws Exception {
        events = List.of(event(1, "00999"));
        task.start(props(Map.of("camel.source.cdc.enabled", "true",
                "camel.source.cdc.channels", "/data/AccountChangeEvent",
                "camel.source.payload.router.flatten.detail", "true",
                "camel.source.payload.router.flatten.detail.prefix", "sf_",
                "camel.source.snapshot.mode", "initial", "camel.source.snapshot.objects", "Account",
                "camel.source.snapshot.chunk.size", "200", "camel.source.snapshot.chunk.delay.ms", "0")));
        assertTrue(allRowsRead.await(10, TimeUnit.SECONDS));

        List<SourceRecord> records = poll(ROWS + 1);

        List<SourceRecord> changed = records.stream()
                .filter(r -> "00999".equals(((Struct) r.key()).get("sf_Id"))).toList();
        assertEquals(2, changed.size());
        assertTrue(changed.get(0).value().toString().contains("\"sf_Name\":\"changed\""));
        assertTrue(changed.get(1).value().toString().contains("\"sf_Name\":\"read again\""));
        assertTrue(changed.get(1).value().toString().contains("\"__deleted\":false"));
    }

    private List<SourceRecord> poll(int count) {
        List<SourceRecord> records = new ArrayList<>();
        long deadline = System.nanoTime() + 20_000_000_000L;
        while (records.size() < count) {
            assertTrue(System.nanoTime() < deadline, "timed out with " + records.size());
            List<SourceRecord> polled = task.poll();
            if (polled != null) {
                records.addAll(polled);
            }
        }
        return records;
    }

    private Map<String, String> props(Map<String, String> extra) throws IOException {
        Map<String, String> props = new HashMap<>(extra);
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
            props.put("camel.source.path.port", String.valueOf(port));
        }
        props.put("name", "source_1");
        props.put("topics", "source_1");
        props.put("camel.source.path.protocol", "http");
        props.put("camel.source.path.host", "127.0.0.1");
        props.put("camel.source.payload.router.enabled", "true");
        props.put("camel.source.payload.router.type", "salesforce");
        props.put("camel.source.snapshot.salesforce.instance.url", url);
        props.put("camel.source.snapshot.salesforce.auth.client.id", "id");
        props.put("camel.source.snapshot.salesforce.auth.client.secret", "secret");
        return props;
    }

    private void query(HttpExchange exchange) throws IOException {
        String soql = URLDecoder.decode(exchange.getRequestURI().getRawQuery(), StandardCharsets.UTF_8);
        if (soql.contains("COUNT()")) {
            reply(exchange, "{\"totalSize\":" + ROWS + ",\"records\":[]}");
            return;
        }
        if (soql.contains("Id IN ('00999')")) {
            reply(exchange, soql.contains("Id > ") ? "{\"records\":[]}"
                    : "{\"records\":[{\"Id\":\"00999\",\"Name\":\"read again\"}]}");
            return;
        }
        Matcher after = AFTER.matcher(soql);
        int first = after.find() ? Integer.parseInt(after.group(1)) + 1 : 1;
        int limit = Integer.parseInt(soql.substring(soql.lastIndexOf(' ') + 1));
        reply(exchange, "{\"records\":[" + IntStream.range(first, Math.min(first + limit, ROWS + 1))
                .mapToObj(i -> String.format("{\"Id\":\"%05d\",\"Name\":\"first\"}", i)).collect(Collectors.joining(",")) + "]}");
        if (first > ROWS) {
            allRowsRead.countDown();
        }
    }

    private void cometd(HttpExchange exchange) throws IOException {
        JsonNode message = mapper.readTree(exchange.getRequestBody()).get(0);
        String channel = message.get("channel").asText();
        if ("/meta/connect".equals(channel)) {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (refuseSubscribe && "/meta/subscribe".equals(channel)) {
            reply(exchange, "[{\"channel\":\"/meta/subscribe\",\"successful\":false,"
                    + "\"error\":\"400::The replayId {30089745} you provided was invalid.\"}]");
            return;
        }
        String queued = "/meta/subscribe".equals(channel)
                ? events.stream().map(e -> "," + e).collect(Collectors.joining()) : "";
        reply(exchange, "[{\"channel\":\"" + channel + "\",\"successful\":true,\"clientId\":\"c\"}" + queued + "]");
    }

    /** Polls, routing nothing, until the task holds a received event it cannot fit yet. */
    private void pollUntilHeld() {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (!task.holdsExchange()) {
            assertTrue(System.nanoTime() < deadline, "event never held");
            assertNoRecords(task.poll());
        }
    }

    private static void assertNoRecords(List<SourceRecord> polled) {
        assertTrue(polled == null || polled.isEmpty(), "nothing fits: nothing routed");
    }

    private CompletableFuture<HttpResponse<String>> post(String body) {
        return HttpClient.newHttpClient().sendAsync(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/"))
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static String event(int replayId, String recordId) {
        return "{\"channel\":\"/data/AccountChangeEvent\",\"data\":{\"event\":{\"replayId\":" + replayId + "},"
                + "\"payload\":{\"Name\":\"changed\",\"ChangeEventHeader\":{\"entityName\":\"Account\",\"changeType\":\"UPDATE\","
                + "\"recordIds\":[\"" + recordId + "\"]}}}}";
    }

    private static void reply(HttpExchange exchange, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    /** Stored offsets: none, unless a test sets storedOffset. */
    private final class Context implements SourceTaskContext {
        @Override
        public Map<String, String> configs() {
            return Map.of();
        }

        @Override
        public OffsetStorageReader offsetStorageReader() {
            return new OffsetStorageReader() {
                @Override
                public <T> Map<String, Object> offset(Map<String, T> partition) {
                    return storedOffset;
                }

                @Override
                public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
                    return Map.of();
                }
            };
        }
    }
}
