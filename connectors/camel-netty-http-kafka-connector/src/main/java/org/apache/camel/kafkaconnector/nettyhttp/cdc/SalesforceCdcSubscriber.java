package org.apache.camel.kafkaconnector.nettyhttp.cdc;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.salesforce.SalesforceAuthClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lightweight Salesforce CDC subscriber using CometD/Bayeux protocol over HTTP long-polling.
 * No external CometD library needed — uses java.net.http.HttpClient directly.
 *
 * Protocol flow:
 * 1. Handshake → get clientId
 * 2. Subscribe to channels with replayId
 * 3. Connect (long-poll) → receive events, repeat
 */
public class SalesforceCdcSubscriber implements CdcSubscriber {

    private static final Logger LOG = LoggerFactory.getLogger(SalesforceCdcSubscriber.class);
    private static final String API_VERSION = "59.0";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final String CHANNEL_ERROR_PREFIX = "400::";
    private static final String REPLAY_ID_ERROR = "replayId";
    // Replay extension value for every event Salesforce still keeps (72 hours)
    private static final long REPLAY_ALL_RETAINED = -2;
    private static final int MAX_LOGGED_ERROR = 200;
    private static final long MIN_RECONNECT_DELAY_MS = 5_000;
    private static final long MAX_RECONNECT_DELAY_MS = 60_000;


    private final SalesforceAuthClient authClient;
    private final List<String> channels;
    private final HttpClient httpClient;

    // CometD state
    private final AtomicReference<String> clientId = new AtomicReference<>(null);
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean connected = new AtomicBoolean(false);

    // Replay tracking: channel → last replayId received, where a reconnect continues from
    private final java.util.concurrent.ConcurrentHashMap<String, AtomicLong> replayIds =
            new java.util.concurrent.ConcurrentHashMap<>();
    // Channel → last replayId handed to poll(). Stored as the offset: a restart must replay events still in the queue.
    private final java.util.concurrent.ConcurrentHashMap<String, Long> drainedReplayIds =
            new java.util.concurrent.ConcurrentHashMap<>();

    // Event buffer: received events waiting to be consumed by poll()
    private final ConcurrentLinkedQueue<Map<String, Object>> eventQueue = new ConcurrentLinkedQueue<>();

    // Background thread for long-polling
    private Thread pollingThread;

    // Health: how long the stream may be down before the task fails instead of retrying out of sight
    private final long maxUnhealthyNanos;
    private final String invalidReplayIdBehaviour;
    private volatile long lastConnectedNanos;
    private volatile String lastError = "none";
    private volatile String fatal;
    // Channel → Salesforce's reason for refusing it; cleared once it subscribes
    private final java.util.concurrent.ConcurrentHashMap<String, String> refusedChannels =
            new java.util.concurrent.ConcurrentHashMap<>();
    private long lastRefusedRetryNanos;
    // How often a refused channel is subscribed again on the live session
    long refusedRetryNanos = TimeUnit.MINUTES.toNanos(5);
    private long reconnectDelayMs = MIN_RECONNECT_DELAY_MS;

    public SalesforceCdcSubscriber(SalesforceAuthClient authClient, List<String> channels) {
        this(authClient, channels, TimeUnit.MINUTES.toMillis(15), "all");
    }

    public SalesforceCdcSubscriber(SalesforceAuthClient authClient, List<String> channels, long maxUnhealthyMs,
                                   String invalidReplayIdBehaviour) {
        this.authClient = authClient;
        this.channels = channels != null ? channels : Collections.emptyList();
        this.maxUnhealthyNanos = TimeUnit.MILLISECONDS.toNanos(maxUnhealthyMs);
        this.invalidReplayIdBehaviour = invalidReplayIdBehaviour;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(30))
                .cookieHandler(new java.net.CookieManager())
                .build();
    }

    @Override
    public String failure() {
        if (fatal != null) {
            return fatal;
        }
        long now = System.nanoTime();
        // Only the whole stream: one refused channel must not stop the others (it is logged and retried instead)
        if (running.get() && now - lastConnectedNanos > maxUnhealthyNanos) {
            return "No Salesforce CDC channel has been connected for " + TimeUnit.NANOSECONDS.toMinutes(now - lastConnectedNanos)
                    + " min; last error: " + lastError;
        }
        return null;
    }

    /**
     * Initialize replay IDs from stored offsets.
     */
    public void setReplayId(String channel, long replayId) {
        replayIds.put(channel, new AtomicLong(replayId));
        drainedReplayIds.put(channel, replayId);
    }

    /**
     * Get current replay ID for a channel.
     */
    public long getReplayId(String channel) {
        AtomicLong id = replayIds.get(channel);
        return id != null ? id.get() : -1;
    }

    @Override
    public void start() {
        if (channels.isEmpty()) {
            LOG.warn("No CDC channels configured, subscriber not starting");
            return;
        }

        lastConnectedNanos = System.nanoTime();
        running.set(true);
        pollingThread = new Thread(this::pollLoop, "sf-cdc-subscriber");
        pollingThread.setDaemon(true);
        pollingThread.start();
        LOG.info("Salesforce CDC subscriber started for channels: {}", channels);
    }

    @Override
    public List<String> drainEvents(int maxEvents) {
        List<String> events = new ArrayList<>();
        while (events.size() < maxEvents) {
            Map<String, Object> event = eventQueue.poll();
            if (event == null) break;
            Long replayId = replayIdOf(event);
            if (replayId != null) {
                drainedReplayIds.put((String) event.get("channel"), replayId);
            }
            try {
                events.add(OBJECT_MAPPER.writeValueAsString(event));
            } catch (Exception e) {
                LOG.error("Failed to serialize CDC event: {}", e.getMessage());
            }
        }
        return events;
    }

    @Override
    public Map<String, Long> getReplayPositions() {
        return new java.util.LinkedHashMap<>(drainedReplayIds);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    public boolean isConnected() {
        return connected.get();
    }

    @Override
    public void stop() {
        running.set(false);
        if (pollingThread != null) {
            pollingThread.interrupt();
            try {
                pollingThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        LOG.info("Salesforce CDC subscriber stopped");
    }

    // --- CometD Protocol Implementation ---

    private void pollLoop() {
        while (running.get()) {
            try {
                if (clientId.get() == null) {
                    handshake();
                    subscribe();
                } else {
                    retryRefusedChannels();
                }
                connect();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                lastError = capped(String.valueOf(e.getMessage()));
                if (isSessionChurn(lastError)) {
                    // Salesforce drops idle or moved sessions routinely; a new handshake resumes from stored positions
                    LOG.warn("CDC session ended, reconnecting in {} ms: {}", reconnectDelayMs, lastError);
                } else {
                    LOG.error("CDC subscriber error, reconnecting in {} ms: {}", reconnectDelayMs, lastError);
                }
                clientId.set(null);
                connected.set(false);
                try {
                    Thread.sleep(reconnectDelayMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
                reconnectDelayMs = Math.min(reconnectDelayMs * 2, MAX_RECONNECT_DELAY_MS);
            }
        }
        connected.set(false);
    }

    @SuppressWarnings("unchecked")
    private void handshake() throws Exception {
        String instanceUrl = authClient.getTokenInstanceUrl();
        String token = authClient.getAccessToken();
        String cometdUrl = instanceUrl + "/cometd/" + API_VERSION;

        String handshakeJson = OBJECT_MAPPER.writeValueAsString(List.of(Map.of(
                "channel", "/meta/handshake",
                "version", "1.0",
                "minimumVersion", "1.0",
                "supportedConnectionTypes", List.of("long-polling")
        )));

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(cometdUrl))
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(handshakeJson))
                .timeout(Duration.ofSeconds(30))
                .build();

        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

        if (response.statusCode() == 401 || response.statusCode() == 403) {
            authClient.invalidateToken();
            throw new RuntimeException("Auth expired during handshake, will retry");
        }

        List<Map<String, Object>> results = OBJECT_MAPPER.readValue(response.body(), List.class);
        if (results.isEmpty()) {
            throw new RuntimeException("Empty handshake response");
        }

        // A reply can batch several messages in any order (Bayeux): take the handshake's own
        Map<String, Object> handshakeResponse = results.stream()
                .filter(message -> "/meta/handshake".equals(message.get("channel")))
                .findFirst()
                .orElseThrow(() -> new RuntimeException("No handshake reply"));
        Boolean successful = (Boolean) handshakeResponse.get("successful");
        if (!Boolean.TRUE.equals(successful)) {
            throw new RuntimeException("Handshake failed: " + errorOf(handshakeResponse));
        }

        clientId.set((String) handshakeResponse.get("clientId"));
        LOG.info("CometD handshake successful, clientId: {}", clientId.get());
    }

    @SuppressWarnings("unchecked")
    private void subscribe() throws Exception {
        String instanceUrl = authClient.getTokenInstanceUrl();
        String token = authClient.getAccessToken();
        String cometdUrl = instanceUrl + "/cometd/" + API_VERSION;

        int subscribed = 0;
        for (String channel : channels) {
            if (subscribeChannel(cometdUrl, token, channel)) {
                subscribed++;
            }
        }
        lastRefusedRetryNanos = System.nanoTime();
        if (subscribed == 0) {
            throw new RuntimeException("None of the CDC channels could be subscribed: " + channels);
        }
    }

    /** Subscribe one channel; false when Salesforce refuses it (a 400), throws on session errors. */
    @SuppressWarnings("unchecked")
    private boolean subscribeChannel(String cometdUrl, String token, String channel) throws Exception {
        long replayId = getReplayId(channel);
        long replayFrom = replayId > 0 || replayId == REPLAY_ALL_RETAINED ? replayId : -1;
        Map<String, Object> ack = sendSubscribe(cometdUrl, token, channel, replayFrom);
        String error = errorOf(ack);
        boolean replayRetried = false;

        if (!Boolean.TRUE.equals(ack.get("successful")) && replayFrom > 0 && error.contains(REPLAY_ID_ERROR)) {
            if ("fail".equals(invalidReplayIdBehaviour)) {
                fatal = "Salesforce no longer keeps replayId " + replayFrom + " of CDC channel " + channel
                        + ", so changes made to its object since then are missing: " + error;
                throw new RuntimeException(fatal);
            }
            long fallback = "latest".equals(invalidReplayIdBehaviour) ? -1 : REPLAY_ALL_RETAINED;
            LOG.error("Salesforce no longer keeps replayId {} of CDC channel {}, so changes made to its object since "
                    + "then may be missing; resubscribing from {}. Snapshot the object to fill the gap: {}",
                    replayFrom, channel, fallback == -1 ? "new events only" : "the oldest event it keeps", error);
            replayFrom = fallback;
            replayRetried = true;
            // Set before the retry, whose reply can carry events that move both on to real positions. Stored as
            // the offset too, so a restart before this channel's next event does not hit the gap again.
            AtomicLong lostPosition = replayIds.get(channel);
            AtomicLong marker = new AtomicLong(fallback);
            replayIds.put(channel, marker);
            Long lostDrained = drainedReplayIds.put(channel, fallback);
            ack = sendSubscribe(cometdUrl, token, channel, replayFrom);
            error = errorOf(ack);
            if (!Boolean.TRUE.equals(ack.get("successful"))) {
                if (lostPosition != null) {
                    replayIds.replace(channel, marker, lostPosition);
                }
                if (lostDrained != null) {
                    drainedReplayIds.replace(channel, fallback, lostDrained);
                }
            }
        }

        if (Boolean.TRUE.equals(ack.get("successful"))) {
            refusedChannels.remove(channel);
            LOG.info("Subscribed to CDC channel: {} (replayFrom: {})", channel, replayFrom);
            return true;
        } else if (error.startsWith(CHANNEL_ERROR_PREFIX)) {
            // A 400 is about this channel alone (no Change Data Capture for the object, a mistyped name, a replay
            // retry refused): the others keep streaming. Session errors (403::Unknown client) take the reconnect below.
            refusedChannels.put(channel, error);
            LOG.error("CDC channel {} was refused{}, so its object gets no changes; enable Change Data Capture for "
                    + "the object. Retried every {} min: {}", channel, replayRetried ? " even from the replay fallback" : "",
                    TimeUnit.NANOSECONDS.toMinutes(refusedRetryNanos), error);
            return false;
        } else {
            throw new RuntimeException("Subscribe failed for " + channel + ": " + error);
        }
    }

    /** A refused channel recovers (Change Data Capture enabled later) without waiting for a reconnect. */
    private void retryRefusedChannels() throws Exception {
        if (refusedChannels.isEmpty() || System.nanoTime() - lastRefusedRetryNanos < refusedRetryNanos) {
            return;
        }
        lastRefusedRetryNanos = System.nanoTime();
        String cometdUrl = authClient.getTokenInstanceUrl() + "/cometd/" + API_VERSION;
        String token = authClient.getAccessToken();
        for (String channel : List.copyOf(refusedChannels.keySet())) {
            subscribeChannel(cometdUrl, token, channel);
        }
    }

    /** Salesforce ending a session (expiry, node move, token refresh) rather than refusing what was asked. */
    private static boolean isSessionChurn(String error) {
        return error.contains("Unknown client") || error.contains("Auth expired");
    }

    /** The acknowledgement's error only, capped: the rest of it (clientId) has no place in shared logs. */
    private static String errorOf(Map<String, Object> ack) {
        return capped(String.valueOf(ack.get("error")));
    }

    /** Errors end up in shared logs and the task's status trace, so bound them. */
    private static String capped(String error) {
        return error.length() > MAX_LOGGED_ERROR ? error.substring(0, MAX_LOGGED_ERROR) + "..." : error;
    }

    /** Subscribe one channel from replayFrom and return Salesforce's acknowledgement. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> sendSubscribe(String cometdUrl, String token, String channel, long replayFrom)
            throws Exception {
        Map<String, Object> subscribeMsg = new java.util.LinkedHashMap<>();
        subscribeMsg.put("channel", "/meta/subscribe");
        subscribeMsg.put("clientId", clientId.get());
        subscribeMsg.put("subscription", channel);

        // Replay extension: -1 = all new, -2 = all available (up to 72h)
        subscribeMsg.put("ext", Map.of("replay", Map.of(channel, replayFrom)));

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(cometdUrl))
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(OBJECT_MAPPER.writeValueAsString(List.of(subscribeMsg))))
                .timeout(Duration.ofSeconds(30))
                .build();

        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

        List<Map<String, Object>> messages = OBJECT_MAPPER.readValue(response.body(), List.class);
        // Events already queued on earlier channels can come back in the same reply, before the acknowledgement.
        messages.forEach(this::queueIfEvent);
        return messages.stream()
                .filter(message -> "/meta/subscribe".equals(message.get("channel")))
                .findFirst()
                .orElseThrow(() -> new RuntimeException("No subscribe acknowledgement for " + channel));
    }

    @SuppressWarnings("unchecked")
    private void connect() throws Exception {
        String instanceUrl = authClient.getTokenInstanceUrl();
        String token = authClient.getAccessToken();
        String cometdUrl = instanceUrl + "/cometd/" + API_VERSION;

        String connectJson = OBJECT_MAPPER.writeValueAsString(List.of(Map.of(
                "channel", "/meta/connect",
                "clientId", clientId.get(),
                "connectionType", "long-polling"
        )));

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(cometdUrl))
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(connectJson))
                .timeout(Duration.ofSeconds(120)) // Long-poll timeout
                .build();

        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

        if (response.statusCode() == 401 || response.statusCode() == 403) {
            authClient.invalidateToken();
            clientId.set(null);
            throw new RuntimeException("Auth expired during connect, will reconnect");
        }

        List<Map<String, Object>> messages = OBJECT_MAPPER.readValue(response.body(), List.class);
        connected.set(true);
        String connectError = null;

        for (Map<String, Object> message : messages) {
            String channel = (String) message.get("channel");

            // Skip meta messages
            if (channel != null && channel.startsWith("/meta/")) {
                Boolean successful = (Boolean) message.get("successful");
                if (!Boolean.TRUE.equals(successful)) {
                    if ("/meta/connect".equals(channel)) {
                        connectError = errorOf(message);
                    } else {
                        LOG.warn("CometD {} not successful: {}", channel, errorOf(message));
                    }
                } else if ("/meta/connect".equals(channel)) {
                    lastConnectedNanos = System.nanoTime();
                    reconnectDelayMs = MIN_RECONNECT_DELAY_MS;
                }
                continue;
            }

            queueIfEvent(message);
        }
        if (connectError != null) {
            // Through the reconnect path, so a server that keeps refusing gets the backoff, not a tight handshake loop
            throw new RuntimeException("Connect failed: " + connectError);
        }
    }

    /** Queue a message that carries a CDC event, and track its position; any other message is ignored. */
    private void queueIfEvent(Map<String, Object> message) {
        String channel = (String) message.get("channel");
        if (channel == null || channel.startsWith("/meta/") || !message.containsKey("data")) {
            return;
        }

        // Build the full event payload matching our expected format
        Map<String, Object> fullEvent = new java.util.LinkedHashMap<>();
        fullEvent.put("data", message.get("data"));
        fullEvent.put("channel", channel);

        Long replayId = replayIdOf(fullEvent);
        if (replayId != null) {
            replayIds.computeIfAbsent(channel, k -> new AtomicLong(-1)).set(replayId);
        }

        eventQueue.add(fullEvent);
        LOG.debug("CDC event received on {}, replayId: {}", channel, replayId);
    }

    private static Long replayIdOf(Map<String, Object> fullEvent) {
        if (fullEvent.get("data") instanceof Map<?, ?> data && data.get("event") instanceof Map<?, ?> event
                && event.get("replayId") instanceof Number replayId) {
            return replayId.longValue();
        }
        return null;
    }
}
