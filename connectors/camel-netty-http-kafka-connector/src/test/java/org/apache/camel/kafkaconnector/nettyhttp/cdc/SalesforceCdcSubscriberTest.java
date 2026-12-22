package org.apache.camel.kafkaconnector.nettyhttp.cdc;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.salesforce.SalesforceAuthClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SalesforceCdcSubscriberTest {

    private static final String ACCOUNT = "/data/AccountChangeEvent";
    private static final String CONTACT = "/data/ContactChangeEvent";

    private final ObjectMapper mapper = new ObjectMapper();
    private final Map<String, String> subscribeReplies = new ConcurrentHashMap<>();
    private final List<String> subscribed = new CopyOnWriteArrayList<>();
    private final List<String> subscribedFrom = new CopyOnWriteArrayList<>();
    private final Map<String, String> onceReplies = new ConcurrentHashMap<>();
    private String url;
    private HttpServer server;
    private SalesforceCdcSubscriber subscriber;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newCachedThreadPool());
        url = "http://127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/services/oauth2/token", exchange ->
                reply(exchange, "{\"access_token\":\"t\",\"instance_url\":\"" + url + "\"}"));
        server.createContext("/cometd/", exchange -> {
            JsonNode message = mapper.readTree(exchange.getRequestBody()).get(0);
            switch (message.get("channel").asText()) {
                case "/meta/handshake" -> reply(exchange,
                        "[{\"channel\":\"/meta/handshake\",\"successful\":true,\"clientId\":\"c\"}]");
                case "/meta/subscribe" -> {
                    String channel = message.get("subscription").asText();
                    String from = channel + "@" + message.at("/ext/replay").get(channel).asLong();
                    subscribed.add(channel);
                    subscribedFrom.add(from);
                    String once = onceReplies.containsKey(from) ? onceReplies.remove(from) : onceReplies.remove(channel);
                    reply(exchange, once != null ? once
                            : subscribeReplies.getOrDefault(from, subscribeReplies.getOrDefault(channel, "[" + ack(channel) + "]")));
                }
                default -> {
                    pause();
                    reply(exchange, "[{\"channel\":\"/meta/connect\",\"successful\":true}]");
                }
            }
        });
        server.start();
        subscriber = new SalesforceCdcSubscriber(
                new SalesforceAuthClient(url, "id", "secret", null, null), List.of(ACCOUNT, CONTACT));
    }

    @AfterEach
    void tearDown() {
        subscriber.stop();
        server.stop(0);
    }

    @Test
    void anEventAheadOfTheAcknowledgementIsKeptAndDoesNotBreakTheSubscription() throws Exception {
        subscribeReplies.put(CONTACT, "[" + event(ACCOUNT, 7) + "," + ack(CONTACT) + "]");

        subscriber.start();
        List<String> events = drain(1);

        assertTrue(events.get(0).contains(ACCOUNT));
        waitForConnection();
        assertEquals(List.of(ACCOUNT, CONTACT), subscribed, "no reconnect");
    }

    @Test
    void anInvalidChannelIsSkippedAndTheOthersStream() throws Exception {
        subscribeReplies.put(ACCOUNT, "[{\"channel\":\"/meta/subscribe\",\"successful\":false,\"error\":"
                + "\"400::The channel specified is not valid {" + ACCOUNT + "}\"}]");
        subscribeReplies.put(CONTACT, "[" + ack(CONTACT) + "," + event(CONTACT, 3) + "]");

        subscriber.start();

        assertTrue(drain(1).get(0).contains(CONTACT));
        waitForConnection();
        assertEquals(List.of(ACCOUNT, CONTACT), subscribed, "no reconnect");
    }

    @Test
    void aChannelRefusedInOtherWordsIsSkippedToo() throws Exception {
        subscribeReplies.put(ACCOUNT, "[{\"channel\":\"/meta/subscribe\",\"successful\":false,\"error\":"
                + "\"400::The channel you requested to subscribe to does not exist {" + ACCOUNT + "}\"}]");
        subscribeReplies.put(CONTACT, "[" + ack(CONTACT) + "," + event(CONTACT, 3) + "]");

        subscriber.start();

        assertTrue(drain(1).get(0).contains(CONTACT));
        waitForConnection();
        assertEquals(List.of(ACCOUNT, CONTACT), subscribed, "no reconnect");
    }

    @Test
    void aReplayIdSalesforceNoLongerKeepsResubscribesFromTheOldestKeptEvent() throws Exception {
        subscriber.setReplayId(ACCOUNT, 30089745L);
        subscriber.setReplayId(CONTACT, 500L);
        subscribeReplies.put(ACCOUNT + "@30089745", "[{\"channel\":\"/meta/subscribe\",\"successful\":false,\"error\":"
                + "\"400::The replayId {30089745} you provided was invalid.  Please provide a valid ID, -2 to replay all "
                + "events, or -1 to replay only new events.\"}]");
        subscribeReplies.put(ACCOUNT + "@-2", "[" + ack(ACCOUNT) + "," + event(ACCOUNT, 30100000L) + "]");

        subscriber.start();

        assertTrue(drain(1).get(0).contains(ACCOUNT));
        waitForConnection();
        assertEquals(List.of(ACCOUNT + "@30089745", ACCOUNT + "@-2", CONTACT + "@500"), subscribedFrom,
                "the other channel keeps its position; no reconnect");
    }

    @Test
    void theOldestKeptPositionIsStoredUntilTheChannelsNextEvent() throws Exception {
        subscriber.setReplayId(ACCOUNT, 30089745L);
        subscribeReplies.put(ACCOUNT + "@30089745", "[{\"channel\":\"/meta/subscribe\",\"successful\":false,\"error\":"
                + "\"400::The replayId {30089745} you provided was invalid.\"}]");
        subscribeReplies.put(CONTACT, "[" + ack(CONTACT) + "," + event(CONTACT, 3) + "]");

        subscriber.start();
        drain(1);
        waitForConnection();

        assertEquals(-2L, subscriber.getReplayPositions().get(ACCOUNT), "a restart resubscribes from -2, not the lost id");
    }

    @Test
    void anEventInTheRetrysReplyKeepsItsRealPosition() throws Exception {
        subscriber.setReplayId(ACCOUNT, 30089745L);
        subscribeReplies.put(ACCOUNT + "@30089745", "[{\"channel\":\"/meta/subscribe\",\"successful\":false,\"error\":"
                + "\"400::The replayId {30089745} you provided was invalid.\"}]");
        subscribeReplies.put(ACCOUNT + "@-2", "[" + ack(ACCOUNT) + "," + event(ACCOUNT, 30100005L) + "]");

        subscriber.start();
        drain(1);
        waitForConnection();

        assertEquals(30100005L, subscriber.getReplayId(ACCOUNT), "a reconnect continues after it, not from -2");
        assertEquals(30100005L, subscriber.getReplayPositions().get(ACCOUNT));
    }

    @Test
    void aSessionErrorOnTheRetryReconnectsFromTheOldPosition() throws Exception {
        subscriber.setReplayId(ACCOUNT, 30089745L);
        subscribeReplies.put(ACCOUNT + "@30089745", "[{\"channel\":\"/meta/subscribe\",\"successful\":false,\"error\":"
                + "\"400::The replayId {30089745} you provided was invalid.\"}]");
        onceReplies.put(ACCOUNT + "@-2", "[{\"channel\":\"/meta/subscribe\",\"successful\":false,"
                + "\"error\":\"403::Unknown client\"}]");

        subscriber.start();
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (subscribedFrom.size() < 5) {
            assertTrue(System.nanoTime() < deadline, "no reconnect: " + subscribedFrom);
            pause();
        }
        waitForConnection();

        assertEquals(List.of(ACCOUNT + "@30089745", ACCOUNT + "@-2", ACCOUNT + "@30089745", ACCOUNT + "@-2", CONTACT + "@-1"),
                subscribedFrom.subList(0, 5));
    }

    @Test
    void aChannelThatAlsoFailsFromTheOldestKeptEventIsSkipped() throws Exception {
        subscriber.setReplayId(ACCOUNT, 30089745L);
        subscribeReplies.put(ACCOUNT + "@30089745", "[{\"channel\":\"/meta/subscribe\",\"successful\":false,\"error\":"
                + "\"400::The replayId {30089745} you provided was invalid.\"}]");
        subscribeReplies.put(ACCOUNT + "@-2", "[{\"channel\":\"/meta/subscribe\",\"successful\":false,\"error\":"
                + "\"400::The replayId {-2} you provided was invalid.\"}]");
        subscribeReplies.put(CONTACT, "[" + ack(CONTACT) + "," + event(CONTACT, 3) + "]");

        subscriber.start();

        assertTrue(drain(1).get(0).contains(CONTACT));
        waitForConnection();
        assertEquals(List.of(ACCOUNT + "@30089745", ACCOUNT + "@-2", CONTACT + "@-1"), subscribedFrom, "no reconnect");
        assertEquals(30089745L, subscriber.getReplayPositions().get(ACCOUNT), "position kept for the next attempt");
    }

    @Test
    void aSessionErrorStartsOverWithAHandshake() throws Exception {
        onceReplies.put(CONTACT, "[{\"channel\":\"/meta/subscribe\",\"successful\":false,\"error\":\"403::Unknown client\","
                + "\"advice\":{\"reconnect\":\"handshake\"}}]");

        subscriber.start();
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (subscribed.size() < 4) {
            assertTrue(System.nanoTime() < deadline, "no second subscription");
            pause();
        }
        waitForConnection();

        assertEquals(List.of(ACCOUNT, CONTACT, ACCOUNT, CONTACT), subscribed.subList(0, 4));
    }

    @Test
    void aStreamWithNoChannelConnectedFailsOnceTheWindowPasses() throws Exception {
        subscribeReplies.put(ACCOUNT, refused(ACCOUNT));
        subscribeReplies.put(CONTACT, refused(CONTACT));
        withWindow(300, "all");

        subscriber.start();
        String failure = awaitFailure();

        assertTrue(failure.startsWith("No Salesforce CDC channel has been connected"), failure);
    }

    @Test
    void aRefusedChannelIsRetriedOnTheLiveSessionAndNeverFailsTheOthers() throws Exception {
        onceReplies.put(ACCOUNT, refused(ACCOUNT));
        subscribeReplies.put(CONTACT, "[" + ack(CONTACT) + "," + event(CONTACT, 3) + "]");
        withWindow(300, "all");
        subscriber.refusedRetryNanos = 200_000_000L;

        subscriber.start();
        assertTrue(drain(1).get(0).contains(CONTACT));
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (subscribed.stream().filter(ACCOUNT::equals).count() < 2) {
            assertTrue(System.nanoTime() < deadline, "refused channel never retried: " + subscribed);
            pause();
        }
        Thread.sleep(500);

        assertEquals(List.of(ACCOUNT, CONTACT, ACCOUNT), subscribed.subList(0, 3), "retried without a new handshake");
        assertEquals(null, subscriber.failure(), "one refused channel does not fail the task");
    }

    @Test
    void aConnectedStreamNeverFails() throws Exception {
        withWindow(300, "all");

        subscriber.start();
        waitForConnection();
        Thread.sleep(1_000);

        assertEquals(null, subscriber.failure());
    }

    @Test
    void anExpiredReplayIdCanResubscribeFromNewEventsOnly() throws Exception {
        subscribeReplies.put(ACCOUNT + "@30089745", expired());
        withWindow(900_000, "latest");
        subscriber.setReplayId(ACCOUNT, 30089745L);

        subscriber.start();
        waitForConnection();

        assertEquals(List.of(ACCOUNT + "@30089745", ACCOUNT + "@-1", CONTACT + "@-1"), subscribedFrom);
        assertEquals(-1L, subscriber.getReplayPositions().get(ACCOUNT));
    }

    @Test
    void anExpiredReplayIdCanFailTheTask() throws Exception {
        subscribeReplies.put(ACCOUNT + "@30089745", expired());
        withWindow(900_000, "fail");
        subscriber.setReplayId(ACCOUNT, 30089745L);

        subscriber.start();
        String failure = awaitFailure();

        assertTrue(failure.contains("no longer keeps replayId 30089745"), failure);
    }

    private void withWindow(long maxUnhealthyMs, String invalidReplayIdBehaviour) {
        subscriber.stop();
        subscriber = new SalesforceCdcSubscriber(new SalesforceAuthClient(url, "id", "secret", null, null),
                List.of(ACCOUNT, CONTACT), maxUnhealthyMs, invalidReplayIdBehaviour);
    }

    private String awaitFailure() {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (subscriber.failure() == null) {
            assertTrue(System.nanoTime() < deadline, "never failed");
            pause();
        }
        return subscriber.failure();
    }

    private static String refused(String channel) {
        return "[{\"channel\":\"/meta/subscribe\",\"successful\":false,\"error\":"
                + "\"400::The channel specified is not valid {" + channel + "}\"}]";
    }

    private static String expired() {
        return "[{\"channel\":\"/meta/subscribe\",\"successful\":false,\"error\":"
                + "\"400::The replayId {30089745} you provided was invalid.\"}]";
    }

    @Test
    void positionsCoverOnlyEventsHandedOver() throws Exception {
        subscribeReplies.put(ACCOUNT, "[" + ack(ACCOUNT) + "," + event(ACCOUNT, 1) + "," + event(ACCOUNT, 2) + "]");

        subscriber.start();
        drain(1);

        assertEquals(Map.of(ACCOUNT, 1L), subscriber.getReplayPositions(), "event 2 is still queued: a restart replays it");
        drain(1);
        assertEquals(Map.of(ACCOUNT, 2L), subscriber.getReplayPositions());
    }

    /** A failed subscription never gets this far: it waits, then starts over with a handshake. */
    private void waitForConnection() {
        long deadline = System.nanoTime() + 3_000_000_000L;
        while (!subscriber.isConnected()) {
            assertTrue(System.nanoTime() < deadline, "not connected");
            pause();
        }
    }

    private List<String> drain(int count) throws Exception {
        List<String> events = new ArrayList<>();
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (events.size() < count) {
            assertTrue(System.nanoTime() < deadline, "timed out");
            events.addAll(subscriber.drainEvents(count - events.size()));
            pause();
        }
        return events;
    }

    private static String ack(String channel) {
        return "{\"channel\":\"/meta/subscribe\",\"successful\":true,\"subscription\":\"" + channel + "\"}";
    }

    private static String event(String channel, long replayId) {
        return "{\"channel\":\"" + channel + "\",\"data\":{\"event\":{\"replayId\":" + replayId + "},\"payload\":{}}}";
    }

    private static void pause() {
        try {
            Thread.sleep(20);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void reply(com.sun.net.httpserver.HttpExchange exchange, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}
