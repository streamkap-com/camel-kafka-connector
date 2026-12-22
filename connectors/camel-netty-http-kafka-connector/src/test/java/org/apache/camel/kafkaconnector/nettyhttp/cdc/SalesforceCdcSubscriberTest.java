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
    private HttpServer server;
    private SalesforceCdcSubscriber subscriber;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newCachedThreadPool());
        String url = "http://127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/services/oauth2/token", exchange ->
                reply(exchange, "{\"access_token\":\"t\",\"instance_url\":\"" + url + "\"}"));
        server.createContext("/cometd/", exchange -> {
            JsonNode message = mapper.readTree(exchange.getRequestBody()).get(0);
            switch (message.get("channel").asText()) {
                case "/meta/handshake" -> reply(exchange,
                        "[{\"channel\":\"/meta/handshake\",\"successful\":true,\"clientId\":\"c\"}]");
                case "/meta/subscribe" -> {
                    String channel = message.get("subscription").asText();
                    subscribed.add(channel);
                    reply(exchange, subscribeReplies.getOrDefault(channel, "[" + ack(channel) + "]"));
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
