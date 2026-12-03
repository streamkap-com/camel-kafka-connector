package org.apache.camel.kafkaconnector.nettyhttp;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.apache.camel.kafkaconnector.CamelSourceConnectorConfig;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Starts the webhook task with a real netty-http listener and sends real HTTP requests to it, the same way the
 * backend configures webhook sources. This guards against Camel, Netty and header-filter changes that unit tests
 * of the routing strategies cannot see, because those tests hand the strategy a ready-made header map.
 */
class CamelNettyhttpSourceTaskWebhookTest {

    private static final String SHOPIFY_SECRET = "shopify-test-secret";
    private static final String STRIPE_SECRET = "whsec_test_secret";

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private CamelNettyhttpSourceTask task;

    @AfterEach
    void stopTask() {
        if (task != null) {
            task.stop();
        }
    }

    @Test
    void connectorUsesTheWebhookTask() {
        // Upstream 4.22 deleted the generated task classes. Without this override the connector would run the
        // plain CamelSourceTask and silently skip routing, signature checks, DLQ, snapshots and CDC.
        assertEquals(CamelNettyhttpSourceTask.class, new CamelNettyhttpSourceConnector().taskClass());
    }

    @Test
    void genericWebhookThroughBackendTransformChain() throws Exception {
        int port = freePort();
        task = startTask(baseProps(port, "generic_events"));

        CompletableFuture<HttpResponse<String>> response = post(port, "/orders", "{\"id\":1,\"name\":\"a\"}",
                Map.of("key", "{\"id\":1}"));

        List<SourceRecord> records = pollUntilRecords(task);
        assertEquals(1, records.size());
        SourceRecord raw = records.get(0);

        // The chain the backend sets for format=json, minus the final RegexRouter prefix:
        // changeTopicName,streamToString,inferSchema,inferSchemaKey
        SourceRecord out = applyBackendJsonChain(raw);
        String canonical = out.topic() + " | key=" + out.key() + " | value=" + out.value();
        System.out.println("GENERIC_WEBHOOK_RESULT " + canonical);

        assertEquals("orders", out.topic(), canonical);
        assertTrue(String.valueOf(out.value()).contains("name=a"), canonical);
        assertTrue(String.valueOf(out.key()).contains("id=1"), canonical);

        task.commitRecord(raw, null);
        assertEquals(200, response.get().statusCode());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static SourceRecord applyBackendJsonChain(SourceRecord record) {
        org.apache.kafka.connect.transforms.Transformation[] chain = new org.apache.kafka.connect.transforms.Transformation[] {
            new org.apache.camel.kafkaconnector.transforms.CamelDynamicTopicTransform.Value(),
            new org.apache.camel.kafkaconnector.transforms.CamelTypeConverterTransform.Value(),
            new org.apache.camel.kafkaconnector.transforms.CamelTypeConverterTransform.Value(),
            new org.apache.camel.kafkaconnector.transforms.CamelTypeConverterTransform.Key(),
        };
        chain[0].configure(Map.of("header.name", "CamelHeader.CamelHttpPath"));
        chain[1].configure(Map.of("target.type", "java.lang.String"));
        chain[2].configure(Map.of("target.type", "java.util.Map"));
        chain[3].configure(Map.of("target.type", "java.util.Map"));
        SourceRecord current = record;
        for (org.apache.kafka.connect.transforms.Transformation t : chain) {
            current = (SourceRecord) t.apply(current);
            t.close();
        }
        return current;
    }

    @Test
    void shopifyWebhookIsVerifiedAndRouted() throws Exception {
        int port = freePort();
        Map<String, String> props = baseProps(port, "unused");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_ENABLED_CONF, "true");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_TYPE_CONF, "shopify");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_TOPIC_PREFIX_CONF, "shopify_");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_SHOPIFY_HMAC_SECRET_CONF, SHOPIFY_SECRET);
        task = startTask(props);

        String body = "{\"id\":4242,\"name\":\"#1001\",\"total_price\":\"10.00\"}";
        Map<String, String> headers = new HashMap<>();
        headers.put("X-Shopify-Topic", "orders/create");
        headers.put("X-Shopify-Shop-Domain", "test-shop.myshopify.com");
        headers.put("X-Shopify-API-Version", "2025-01");
        headers.put("X-Shopify-Hmac-Sha256", Base64.getEncoder().encodeToString(hmac(SHOPIFY_SECRET, body)));
        post(port, "/shopify", body, headers);

        List<SourceRecord> records = pollUntilRecords(task);
        assertFalse(records.isEmpty());
        assertEquals("shopify_orders", records.get(0).topic());
        assertTrue(String.valueOf(records.get(0).value()).contains("4242"), "value: " + records.get(0).value());
    }

    @Test
    void stripeWebhookIsVerifiedAndRouted() throws Exception {
        int port = freePort();
        Map<String, String> props = baseProps(port, "unused");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_ENABLED_CONF, "true");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_TYPE_CONF, "stripe");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_TOPIC_PREFIX_CONF, "stripe_");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_STRIPE_SIGNING_SECRET_CONF, STRIPE_SECRET);
        task = startTask(props);

        String body = "{\"id\":\"evt_1\",\"type\":\"customer.created\",\"created\":1700000000,"
                + "\"data\":{\"object\":{\"id\":\"cus_1\",\"object\":\"customer\",\"email\":\"a@example.com\"}}}";
        long timestamp = System.currentTimeMillis() / 1000;
        String signature = "t=" + timestamp + ",v1=" + hex(hmac(STRIPE_SECRET, timestamp + "." + body));
        post(port, "/stripe", body, Map.of("Stripe-Signature", signature));

        List<SourceRecord> records = pollUntilRecords(task);
        assertFalse(records.isEmpty());
        assertEquals("stripe_customer", records.get(0).topic());
        assertTrue(String.valueOf(records.get(0).value()).contains("cus_1"), "value: " + records.get(0).value());
    }

    @Test
    void shopifyWebhookWithBadSignatureProducesNoRecord() throws Exception {
        int port = freePort();
        Map<String, String> props = baseProps(port, "unused");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_ENABLED_CONF, "true");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_TYPE_CONF, "shopify");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_TOPIC_PREFIX_CONF, "shopify_");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_SHOPIFY_HMAC_SECRET_CONF, SHOPIFY_SECRET);
        task = startTask(props);

        Map<String, String> headers = new HashMap<>();
        headers.put("X-Shopify-Topic", "orders/create");
        headers.put("X-Shopify-Hmac-Sha256", Base64.getEncoder().encodeToString(hmac("wrong-secret", "{}")));
        post(port, "/shopify", "{\"id\":1}", headers);

        // Give the listener time to receive the request, then make sure it was rejected rather than routed.
        List<SourceRecord> all = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 3000;
        while (System.currentTimeMillis() < deadline) {
            List<SourceRecord> polled = task.poll();
            if (polled != null) {
                all.addAll(polled);
            }
        }
        assertTrue(all.isEmpty(), "a request with a bad signature must not produce records: " + all);
    }

    @Test
    void offsetPartitionsStayStable() {
        // Stored Kafka Connect offsets are looked up by these partitions. Changing them silently restarts CDC
        // replay and snapshots from scratch after an upgrade.
        assertEquals(Map.of("cdc", "true"), CamelNettyhttpSourceTask.CDC_SOURCE_PARTITION);
        Map<String, String> snapshot = new org.apache.camel.kafkaconnector.nettyhttp.snapshot.SnapshotSegment(
                "orders", 2, null, null, null, null, null).toSourcePartition("my-connector");
        assertEquals(Map.of("connector", "my-connector", "snapshot_object", "orders", "segment", "2"), snapshot);
    }

    private static Map<String, String> baseProps(int port, String topic) {
        // Mirrors the keys the backend sets for every webhook source type.
        Map<String, String> props = new HashMap<>();
        props.put("name", "webhook-test");
        props.put(CamelSourceConnectorConfig.TOPIC_CONF, topic);
        props.put("camel.source.path.protocol", "http");
        props.put("camel.source.path.host", "127.0.0.1");
        props.put("camel.source.path.port", String.valueOf(port));
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_NETTYHTTP_ENDPOINT_HTTP_METHOD_RESTRICT_CONF, "POST,PUT,DELETE");
        props.put(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_NETTYHTTP_ENDPOINT_MATCH_ON_URI_PREFIX_CONF, "true");
        props.put(CamelSourceConnectorConfig.CAMEL_SOURCE_MESSAGE_HEADER_KEY_CONF, "key");
        return props;
    }

    private static CamelNettyhttpSourceTask startTask(Map<String, String> props) {
        CamelNettyhttpSourceTask t = new CamelNettyhttpSourceTask();
        t.start(props);
        return t;
    }

    private CompletableFuture<HttpResponse<String>> post(int port, String path, String body, Map<String, String> headers) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        headers.forEach(request::header);
        return http.sendAsync(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static List<SourceRecord> pollUntilRecords(CamelNettyhttpSourceTask t) {
        long deadline = System.currentTimeMillis() + 15000;
        while (System.currentTimeMillis() < deadline) {
            List<SourceRecord> polled = t.poll();
            if (polled != null && !polled.isEmpty()) {
                return polled;
            }
        }
        throw new AssertionError("no records polled within 15s");
    }

    private static Object header(SourceRecord record, String name) {
        for (Header h : record.headers()) {
            if (h.key().endsWith(name)) {
                return h.value();
            }
        }
        return null;
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static byte[] hmac(String secret, String data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }
}
