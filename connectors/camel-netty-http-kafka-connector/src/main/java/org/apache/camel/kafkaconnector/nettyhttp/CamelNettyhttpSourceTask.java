/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.kafkaconnector.nettyhttp;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.apache.camel.Exchange;
import org.apache.camel.StreamCache;
import org.apache.camel.kafkaconnector.CamelSourceConnectorConfig;
import org.apache.camel.kafkaconnector.CamelSourceRecord;
import org.apache.camel.kafkaconnector.CamelSourceTask;
import org.apache.camel.kafkaconnector.nettyhttp.cdc.CdcSubscriber;
import org.apache.camel.kafkaconnector.nettyhttp.cdc.CdcSubscriberFactory;
import org.apache.camel.kafkaconnector.nettyhttp.dlq.SourceDlqProducer;
import org.apache.camel.kafkaconnector.nettyhttp.routing.PayloadRouter;
import org.apache.camel.kafkaconnector.nettyhttp.routing.PayloadRoutingException;
import org.apache.camel.kafkaconnector.nettyhttp.routing.PayloadRoutingStrategy;
import org.apache.camel.kafkaconnector.nettyhttp.routing.RoutedRecord;
import org.apache.camel.kafkaconnector.nettyhttp.routing.UnknownTypeBehavior;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.ChunkReader;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.ChunkReaderFactory;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.SnapshotCoordinator;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.SnapshotEngine;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.SnapshotMode;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.SnapshotRecord;
import org.apache.camel.kafkaconnector.nettyhttp.snapshot.SnapshotSignalConsumer;
import org.apache.camel.kafkaconnector.utils.SchemaHelper;
import org.apache.camel.kafkaconnector.utils.TaskHelper;
import org.apache.camel.support.UnitOfWorkHelper;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CamelNettyhttpSourceTask extends CamelSourceTask {

    private static final Logger LOG = LoggerFactory.getLogger(CamelNettyhttpSourceTask.class);
    private static final com.fasterxml.jackson.databind.ObjectMapper OBJECT_MAPPER = new com.fasterxml.jackson.databind.ObjectMapper();

    private PayloadRouter payloadRouter;
    private String routerTopicPrefix = "";
    private Map<String, List<String>> snapshotFanoutMap = Collections.emptyMap();
    private String snapshotIdField = "id";
    // Salesforce change events carry this before every field name, the key's included; snapshot rows must match them.
    private String snapshotFieldPrefix = "";
    private SourceDlqProducer dlqProducer;
    private SnapshotEngine snapshotEngine;
    private CdcSubscriber cdcSubscriber;
    private final ConcurrentHashMap<String, AtomicInteger> exchangeRefCounts = new ConcurrentHashMap<>();
    // A received webhook event whose records do not fit in the free slots yet, retried before any new one
    private Exchange heldExchange;
    private String heldBody;
    private long heldSince;
    // Longer than this, the held event goes to the DLQ
    long maxHoldNanos = TimeUnit.SECONDS.toNanos(30);
    private static final long HELD_BACKOFF_MS = 50;

    @Override
    protected CamelSourceConnectorConfig getCamelSourceConnectorConfig(
            Map<String, String> props) {
        return new CamelNettyhttpSourceConnectorConfig(props);
    }

    @Override
    protected Map<String, String> getDefaultConfig() {
        return new HashMap<String, String>() {{
            put(CamelSourceConnectorConfig.CAMEL_SOURCE_COMPONENT_CONF, "netty-http");
        }};
    }

    @Override
    public void start(Map<String, String> props) {
        super.start(props);

        // Initialize payload router if enabled
        CamelNettyhttpSourceConnectorConfig config = new CamelNettyhttpSourceConnectorConfig(props);
        boolean payloadRouterEnabled = config.getBoolean(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_ENABLED_CONF);

        if (payloadRouterEnabled) {
            String routerType = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_TYPE_CONF);
            String topicPrefix = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_TOPIC_PREFIX_CONF);
            this.routerTopicPrefix = topicPrefix != null ? topicPrefix : "";
            String unknownBehaviorStr = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_UNKNOWN_BEHAVIOR_CONF);
            String defaultTopic = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_DEFAULT_TOPIC_CONF);

            UnknownTypeBehavior unknownBehavior;
            try {
                unknownBehavior = UnknownTypeBehavior.valueOf(unknownBehaviorStr.toUpperCase());
            } catch (IllegalArgumentException e) {
                throw new ConnectException("Invalid value for " + CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_UNKNOWN_BEHAVIOR_CONF
                        + ": " + unknownBehaviorStr + ". Valid values: DEFAULT_TOPIC, SKIP, FAIL");
            }

            // Advanced routing config
            String fanoutFieldsStr = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_FANOUT_FIELDS_CONF);
            Set<String> fanoutFields = new HashSet<>(parseCsv(fanoutFieldsStr));
            this.snapshotFanoutMap = buildFanoutMap(fanoutFields);
            boolean flattenDetail = config.getBoolean(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_FLATTEN_DETAIL_CONF);
            String flattenDetailPrefix = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_FLATTEN_DETAIL_PREFIX_CONF);
            if ("salesforce".equalsIgnoreCase(routerType) && flattenDetail && flattenDetailPrefix != null) {
                this.snapshotFieldPrefix = flattenDetailPrefix;
            }
            boolean includeEvent = config.getBoolean(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_INCLUDE_EVENT_CONF);

            // Allowed objects filter (from topic.include.list.user.defined)
            String allowedObjectsStr = props.get("topic.include.list.user.defined");
            Set<String> allowedObjects = (allowedObjectsStr != null && !allowedObjectsStr.trim().isEmpty())
                    ? new HashSet<>(parseCsv(allowedObjectsStr))
                    : null;

            PayloadRoutingStrategy strategy = PayloadRouter.createStrategy(routerType);
            strategy.configure(topicPrefix, unknownBehavior, defaultTopic);
            strategy.configureAdvanced(fanoutFields, flattenDetail, flattenDetailPrefix, includeEvent, allowedObjects);

            // Shopify-specific: HMAC verification
            if ("shopify".equalsIgnoreCase(routerType)) {
                String hmacSecret = config.getPassword(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_SHOPIFY_HMAC_SECRET_CONF).value();
                if (hmacSecret != null && !hmacSecret.isEmpty()) {
                    strategy.configureHmac(hmacSecret);
                    LOG.info("Shopify HMAC verification enabled");
                }
            }
            if ("stripe".equalsIgnoreCase(routerType)) {
                String signingSecret = config.getPassword(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_STRIPE_SIGNING_SECRET_CONF).value();
                if (signingSecret != null && !signingSecret.isEmpty()) {
                    strategy.configureHmac(signingSecret);
                    LOG.info("Stripe signature verification enabled");
                }
            }

            payloadRouter = new PayloadRouter(strategy);
            LOG.info("Payload routing enabled with type '{}', topic prefix '{}', fanout fields: {}, flatten detail: {}",
                    routerType, topicPrefix, fanoutFields, flattenDetail);
        }

        // Initialize DLQ producer if enabled
        boolean dlqEnabled = config.getBoolean(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_DLQ_ENABLED_CONF);
        if (dlqEnabled) {
            String dlqTopic = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_DLQ_TOPIC_CONF);
            String dlqBootstrap = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_DLQ_BOOTSTRAP_SERVERS_CONF);
            if (dlqBootstrap == null || dlqBootstrap.trim().isEmpty()) {
                dlqBootstrap = resolveBootstrapServers(props);
            }
            dlqProducer = new SourceDlqProducer(dlqBootstrap, dlqTopic);
        }

        // Snapshot and CDC only make sense with payload routing
        if (payloadRouterEnabled) {
            initializeSnapshotEngine(config, props);
            initializeCdcSubscriber(config, props);
        }
    }

    private void initializeCdcSubscriber(CamelNettyhttpSourceConnectorConfig config, Map<String, String> props) {
        boolean cdcEnabled = config.getBoolean(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_CDC_ENABLED_CONF);
        if (!cdcEnabled) {
            return;
        }

        String routerType = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_TYPE_CONF);
        String channelsStr = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_CDC_CHANNELS_CONF);
        List<String> channels = parseCsv(channelsStr);

        cdcSubscriber = CdcSubscriberFactory.create(routerType, channels, props);
        if (cdcSubscriber != null) {
            // Restore replay positions from stored offsets
            Map<String, Object> storedOffset = context.offsetStorageReader()
                    .offset(Collections.singletonMap("cdc", "true"));
            if (storedOffset != null) {
                for (String channel : channels) {
                    Object replayId = storedOffset.get("replayId_" + channel);
                    if (replayId instanceof Number) {
                        cdcSubscriber.setReplayId(channel, ((Number) replayId).longValue());
                        LOG.info("Restored CDC replayId for {}: {}", channel, replayId);
                    }
                }
            }

            cdcSubscriber.start();
            LOG.info("CDC subscriber enabled for provider '{}', channels: {}", routerType, channels);
        }
    }

    private void initializeSnapshotEngine(CamelNettyhttpSourceConnectorConfig config, Map<String, String> props) {
        String snapshotModeStr = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_SNAPSHOT_MODE_CONF);
        SnapshotMode snapshotMode;
        try {
            snapshotMode = SnapshotMode.valueOf(snapshotModeStr.toUpperCase());
        } catch (IllegalArgumentException e) {
            snapshotMode = SnapshotMode.NO_DATA;
        }

        String signalTopic = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_SNAPSHOT_SIGNAL_TOPIC_CONF);
        boolean hasSignalTopic = signalTopic != null && !signalTopic.trim().isEmpty();
        boolean needsSnapshot = snapshotMode != SnapshotMode.NO_DATA || hasSignalTopic;

        if (!needsSnapshot) {
            LOG.info("Snapshot disabled (mode={}, no signal topic)", snapshotMode);
            return;
        }

        // Create chunk reader via factory — null if provider doesn't support snapshots
        String routerType = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_PAYLOAD_ROUTER_TYPE_CONF);
        ChunkReader chunkReader = ChunkReaderFactory.create(routerType, props);

        if (chunkReader == null) {
            LOG.info("Snapshot not available for provider '{}' — no ChunkReader implementation. " +
                    "Snapshot mode and signal topic will be ignored.", routerType);
            return;
        }

        this.snapshotIdField = chunkReader.getIdFieldName();

        int maxThreads = config.getInt(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_SNAPSHOT_MAX_THREADS_CONF);
        int chunkSize = config.getInt(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_SNAPSHOT_CHUNK_SIZE_CONF);
        long chunkDelayMs = config.getLong(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_SNAPSHOT_CHUNK_DELAY_MS_CONF);
        boolean parallelSegments = config.getBoolean(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_SNAPSHOT_PARALLEL_SEGMENTS_ENABLED_CONF);
        long parallelSegmentsMinRows = config.getLong(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_SNAPSHOT_PARALLEL_SEGMENTS_MIN_ROWS_CONF);
        long signalPollIntervalMs = config.getLong(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_SNAPSHOT_SIGNAL_POLL_INTERVAL_MS_CONF);

        String objectsStr = config.getString(CamelNettyhttpSourceConnectorConfig.CAMEL_SOURCE_SNAPSHOT_OBJECTS_CONF);
        List<String> initialObjects = parseCsv(objectsStr);

        String connectorName = props.getOrDefault("name", "camel-netty-http");

        SnapshotCoordinator coordinator = new SnapshotCoordinator(
                chunkReader, maxThreads, chunkSize, chunkDelayMs,
                parallelSegments, parallelSegmentsMinRows, connectorName);

        SnapshotSignalConsumer signalConsumer = null;
        if (hasSignalTopic) {
            String bootstrapServers = resolveBootstrapServers(props);
            String groupId = connectorName + "-snapshot-signals";
            signalConsumer = new SnapshotSignalConsumer(bootstrapServers, signalTopic, groupId);
        }

        snapshotEngine = new SnapshotEngine(snapshotMode, coordinator, signalConsumer,
                chunkSize, initialObjects, connectorName, signalPollIntervalMs);

        snapshotEngine.start(context);

        LOG.info("Snapshot engine initialized: mode={}, signal topic={}, objects={}, threads={}",
                snapshotMode, signalTopic, initialObjects, maxThreads);
    }


    @Override
    public synchronized List<SourceRecord> poll() {
        if (payloadRouter == null) {
            // No payload routing — use default behavior from CamelSourceTask
            return super.poll();
        }

        List<SourceRecord> records = new ArrayList<>();

        // Poll snapshot engine for signals and snapshot records
        if (snapshotEngine != null) {
            List<SnapshotRecord> snapshotRecords = snapshotEngine.poll();
            for (SnapshotRecord sr : snapshotRecords) {
                records.add(snapshotRecordToSourceRecord(sr));
                fanoutSnapshotRecord(sr, records);
            }
        }

        // Drain native CDC events from provider-specific subscriber
        if (cdcSubscriber != null) {
            String failure = cdcSubscriber.failure();
            if (failure != null) {
                // Not retriable: FAILED is what makes a stalled change stream visible and alerted
                throw new ConnectException(failure);
            }
            for (int i = 0; i < 100; i++) {
                Map<String, Object> positionBefore = cdcPosition();
                // One at a time: a record's offset must not cover events that come after it.
                List<String> next = cdcSubscriber.drainEvents(1);
                if (next.isEmpty()) {
                    break;
                }
                String cdcJson = next.get(0);
                try {
                    List<RoutedRecord> routedRecords = payloadRouter.route(cdcJson);
                    for (RoutedRecord routed : routedRecords) {
                        noteChange(routed);
                        Schema bodySchema = SchemaHelper.buildSchemaBuilderForType(routed.getPayload());
                        Object recordKey;
                        Schema recordKeySchema;
                        if (routed.hasKey()) {
                            Struct keyStruct = buildKeyStruct(routed.getTopic() + "_key", routed.getKeyFields());
                            recordKeySchema = keyStruct.schema();
                            recordKey = keyStruct;
                        } else {
                            recordKey = null;
                            recordKeySchema = null;
                        }

                        // All CDC records share one partition per channel so replayId
                        // tracks the latest position across all object types
                        Map<String, String> sourcePartition = Collections.singletonMap("cdc", "true");
                        // An event about several records counts as delivered only with its last one.
                        boolean last = routed == routedRecords.get(routedRecords.size() - 1);
                        Map<String, Object> sourceOffset = last ? cdcPosition() : positionBefore;

                        SourceRecord cdcRecord = new SourceRecord(
                                sourcePartition, sourceOffset,
                                routed.getTopic(), null, recordKeySchema, recordKey,
                                bodySchema, routed.getPayload(), System.currentTimeMillis());
                        if (routed.getOp() != null) {
                            cdcRecord.headers().addString("__op", routed.getOp());
                        }
                        records.add(cdcRecord);
                    }
                } catch (Exception e) {
                    LOG.error("Failed to process CDC event: {}", e.getMessage());
                    sendToDlq(cdcJson, null, null, e);
                }
            }
        }

        // Check if CDC streaming should be active
        if (snapshotEngine != null && !snapshotEngine.shouldStream()) {
            LOG.debug("CDC streaming paused during blocking snapshot");
            return records.isEmpty() ? null : records;
        }

        // Webhook CDC path: process incoming HTTP exchanges
        LOG.debug("Number of records waiting an ack: {}", freeSlots.capacity() - freeSlots.size());
        final long startPollEpochMilli = Instant.now().toEpochMilli();

        // With records in hand, only pick up requests already waiting; a full wait would cap a snapshot at 100 rows a second.
        long remaining = records.isEmpty() ? remaining(startPollEpochMilli, maxPollDuration) : 1;
        long collectedRecords = 0L;

        if (heldExchange != null && System.nanoTime() - heldSince > maxHoldNanos) {
            // Bounded, so one event (the webhook endpoint takes unsigned requests) cannot stall the task for good
            PayloadRoutingException timeout = new PayloadRoutingException("Waited too long for free slots");
            if (dlqProducer != null) {
                LOG.error("Webhook exchange {} waited {} s for free slots; sending it to the DLQ",
                        heldExchange.getExchangeId(), TimeUnit.NANOSECONDS.toSeconds(maxHoldNanos));
                sendToDlq(heldBody, null, null, timeout);
            } else {
                // Nowhere to keep it: fail the request so its sender sees an error and can send it again
                LOG.error("Webhook exchange {} waited {} s for free slots; failing it so its sender retries",
                        heldExchange.getExchangeId(), TimeUnit.NANOSECONDS.toSeconds(maxHoldNanos));
                // A plain 503, not an exception: Camel would write the exception and its stack into the response
                heldExchange.getMessage().setHeader(Exchange.HTTP_RESPONSE_CODE, 503);
                heldExchange.getMessage().setBody("Busy, send again later");
            }
            acknowledgeExchange(heldExchange);
            heldExchange = null;
            heldBody = null;
        }

        while (collectedRecords < maxBatchPollSize && freeSlots.size() >= 1 && remaining > 0) {
            Exchange exchange = heldExchange;
            String bodyString = heldBody;
            boolean wasHeld = exchange != null;
            heldExchange = null;
            heldBody = null;
            if (exchange == null) {
                exchange = consumer.receive(remaining);
                if (exchange == null) {
                    break;
                }

                LOG.debug("Received Exchange {} with Message {} from Endpoint {}", exchange.getExchangeId(),
                        exchange.getMessage().getMessageId(), exchange.getFromEndpoint());

                // Extract body as string before any processing (preserved for DLQ)
                bodyString = extractBodyString(exchange);
            }

            try {
                if (!processExchange(exchange, bodyString, records)) {
                    // Unacknowledged, so its sender waits; taken first once committed records free enough slots
                    heldExchange = exchange;
                    heldBody = bodyString;
                    if (!wasHeld) {
                        heldSince = System.nanoTime();
                    }
                    break;
                }
            } catch (PayloadRoutingException e) {
                LOG.error("Payload routing failed for exchange {}: {}", exchange.getExchangeId(), e.getMessage());
                sendToDlq(bodyString, null, null, e);
                acknowledgeExchange(exchange);
                continue;
            } catch (Exception e) {
                LOG.error("Unexpected error processing exchange {}: {}", exchange.getExchangeId(), e.getMessage(), e);
                sendToDlq(bodyString, null, null, e);
                acknowledgeExchange(exchange);
                continue;
            }

            collectedRecords++;
            remaining = remaining(startPollEpochMilli, maxPollDuration);
        }

        if (heldExchange != null && records.isEmpty()) {
            // Only commits can free slots; without a pause poll() would re-route the held event in a tight loop
            try {
                Thread.sleep(HELD_BACKOFF_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        return records.isEmpty() ? null : records;
    }

    private SourceRecord snapshotRecordToSourceRecord(SnapshotRecord sr) {
        String payload;
        try {
            payload = OBJECT_MAPPER.writeValueAsString(withFieldPrefix(sr.getData()));
        } catch (Exception e) {
            throw new ConnectException("Failed to serialize snapshot record", e);
        }

        Schema bodySchema = SchemaHelper.buildSchemaBuilderForType(payload);

        Schema keySchema = null;
        Object key = null;
        if (sr.hasKey()) {
            Struct keyStruct = buildKeyStruct(sr.getObjectName() + "_key", withFieldPrefix(sr.getKeyFields()));
            keySchema = keyStruct.schema();
            key = keyStruct;
        }

        String topic = routerTopicPrefix + sr.getObjectName();
        SourceRecord record = new SourceRecord(
                sr.getSourcePartition(),
                sr.getSourceOffset(),
                topic,
                null, keySchema, key,
                bodySchema, payload,
                System.currentTimeMillis());
        record.headers().addString("__op", "r");
        return record;
    }

    @SuppressWarnings("unchecked")
    private void fanoutSnapshotRecord(SnapshotRecord sr, List<SourceRecord> records) {
        if (snapshotFanoutMap.isEmpty()) {
            return;
        }

        String objectName = sr.getObjectName();
        List<String> fields = snapshotFanoutMap.get(objectName.toLowerCase());
        if (fields == null) {
            return;
        }

        Map<String, Object> data = sr.getData();
        Object parentId = data.get(snapshotIdField);

        for (String fieldName : fields) {
            Object nested = data.get(fieldName);
            if (!(nested instanceof List)) {
                continue;
            }

            String topic = routerTopicPrefix + objectName + "_" + fieldName;

            List<?> items = (List<?>) nested;
            for (Object item : items) {
                if (!(item instanceof Map)) continue;

                Map<String, Object> itemData = new java.util.LinkedHashMap<>((Map<String, Object>) item);
                itemData.put("__changeType", "SNAPSHOT");
                itemData.put("__deleted", false);
                if (parentId != null) {
                    itemData.put(snapshotIdField, parentId);
                }

                String payload;
                try {
                    payload = OBJECT_MAPPER.writeValueAsString(itemData);
                } catch (Exception e) {
                    LOG.error("Failed to serialize fan-out snapshot record: {}", e.getMessage());
                    continue;
                }

                Schema bodySchema = SchemaHelper.buildSchemaBuilderForType(payload);

                Object itemId = ((Map<String, Object>) item).get("id");
                Map<String, Object> keyFields = new java.util.LinkedHashMap<>();
                if (parentId != null) {
                    keyFields.put(snapshotIdField, parentId);
                }
                if (itemId != null) {
                    keyFields.put("item_id", itemId);
                }

                Schema keySchema = null;
                Object key = null;
                if (!keyFields.isEmpty()) {
                    Struct keyStruct = buildKeyStruct(topic + "_key", keyFields);
                    keySchema = keyStruct.schema();
                    key = keyStruct;
                }

                SourceRecord fanoutRecord = new SourceRecord(
                        sr.getSourcePartition(),
                        sr.getSourceOffset(),
                        topic,
                        null, keySchema, key,
                        bodySchema, payload,
                        System.currentTimeMillis());
                fanoutRecord.headers().addString("__op", "r");
                records.add(fanoutRecord);
            }
        }
    }

    /**
     * Pre-compute fanout config into a lookup map: objectName (lowercase) -> list of field names.
     * e.g., {"products.variants", "orders.line_items"} -> {"products": ["variants"], "orders": ["line_items"]}
     */
    private static Map<String, List<String>> buildFanoutMap(Set<String> fanoutFields) {
        if (fanoutFields == null || fanoutFields.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, List<String>> map = new HashMap<>();
        for (String field : fanoutFields) {
            int dot = field.indexOf('.');
            if (dot < 0) continue;
            String object = field.substring(0, dot).toLowerCase();
            String fieldName = field.substring(dot + 1);
            map.computeIfAbsent(object, k -> new ArrayList<>()).add(fieldName);
        }
        return map;
    }

    @Override
    public void commitRecord(SourceRecord record, RecordMetadata metadata) {
        if (payloadRouter == null) {
            super.commitRecord(record, metadata);
            return;
        }

        // CDC and snapshot records are plain SourceRecords — no Camel exchange to ack
        if (!(record instanceof CamelSourceRecord)) {
            LOG.debug("Committing non-Camel record (CDC/snapshot): {}", record.topic());
            return;
        }

        // Fan-out commit with reference counting
        LOG.debug("Committing record: {} with metadata: {}", record, metadata);
        CamelSourceRecord camelRecord = (CamelSourceRecord) record;
        Integer claimCheck = camelRecord.getClaimCheck();
        LOG.debug("Committing record with claim check number: {}", claimCheck);
        Exchange correlatedExchange = exchangesWaitingForAck[claimCheck];

        try {
            String sourceExchangeId = camelRecord.getSourceExchangeId();
            if (sourceExchangeId != null) {
                AtomicInteger refCount = exchangeRefCounts.get(sourceExchangeId);
                if (refCount != null && refCount.decrementAndGet() == 0) {
                    UnitOfWorkHelper.doneSynchronizations(correlatedExchange, correlatedExchange.getExchangeExtension().handoverCompletions());
                    exchangeRefCounts.remove(sourceExchangeId);
                    LOG.debug("All fan-out records committed for exchange: {}", sourceExchangeId);
                }
            } else {
                UnitOfWorkHelper.doneSynchronizations(correlatedExchange, correlatedExchange.getExchangeExtension().handoverCompletions());
            }
            LOG.debug("Record with claim check number: {} committed.", claimCheck);
        } catch (Throwable t) {
            LOG.error("Exception during Unit Of Work completion: {} caused by: {}", t.getMessage(), t.getCause());
            throw new RuntimeException(t);
        } finally {
            exchangesWaitingForAck[claimCheck] = null;
            freeSlots.add(claimCheck);
            LOG.debug("Claim check number: {} freed.", claimCheck);
        }
    }

    boolean holdsExchange() {
        return heldExchange != null;
    }

    @Override
    public void stop() {
        if (heldExchange != null) {
            // Never acknowledged, so its sender sees a failed request and can send it again
            LOG.warn("Stopping with webhook exchange {} still waiting for free slots", heldExchange.getExchangeId());
            heldExchange = null;
            heldBody = null;
        }
        super.stop();
        if (cdcSubscriber != null) {
            cdcSubscriber.stop();
        }
        if (snapshotEngine != null) {
            snapshotEngine.shutdown();
        }
        if (dlqProducer != null) {
            dlqProducer.close();
        }
    }

    /** Returns false, routing nothing, when its records do not fit in the free slots yet. */
    private boolean processExchange(Exchange exchange, String bodyString, List<SourceRecord> records) {
        Map<String, String> sourcePartition = Collections.singletonMap("filename", exchange.getFromEndpoint().toString());
        Map<String, String> sourceOffset = Collections.singletonMap("position", exchange.getExchangeId());

        final Object messageHeaderKey = camelMessageHeaderKey != null ? exchange.getMessage().getHeader(camelMessageHeaderKey) : null;
        final Schema messageKeySchema = messageHeaderKey != null ? SchemaHelper.buildSchemaBuilderForType(messageHeaderKey) : null;
        final long timestamp = calculateTimestamp(exchange);

        Map<String, Object> exchangeHeaders = exchange.getMessage().hasHeaders()
                ? new HashMap<>(exchange.getMessage().getHeaders())
                : new HashMap<>();
        exchangeHeaders.put("__rawBody", bodyString);
        List<RoutedRecord> routedRecords = payloadRouter.route(bodyString, exchangeHeaders);

        if (routedRecords.isEmpty()) {
            acknowledgeExchange(exchange);
            return true;
        }

        if (routedRecords.size() > freeSlots.capacity()) {
            // Could never fit, however many records get committed: the caller sends it to the DLQ
            throw new PayloadRoutingException("Event routes to " + routedRecords.size() + " records but at most "
                    + freeSlots.capacity() + " can be in flight");
        }
        if (freeSlots.size() < routedRecords.size()) {
            return false;
        }

        // Track reference count for fan-out
        String exchangeId = exchange.getExchangeId();
        exchangeRefCounts.put(exchangeId, new AtomicInteger(routedRecords.size()));

        for (RoutedRecord routed : routedRecords) {
            noteChange(routed);
            Schema bodySchema = SchemaHelper.buildSchemaBuilderForType(routed.getPayload());

            Object recordKey;
            Schema recordKeySchema;
            if (routed.hasKey()) {
                Struct keyStruct = buildKeyStruct(routed.getTopic() + "_key", routed.getKeyFields());
                recordKeySchema = keyStruct.schema();
                recordKey = keyStruct;
            } else {
                recordKey = messageHeaderKey;
                recordKeySchema = recordKey != null ? SchemaHelper.buildSchemaBuilderForType(recordKey) : null;
            }

            CamelSourceRecord camelRecord = new CamelSourceRecord(sourcePartition, sourceOffset,
                    routed.getTopic(), null, recordKeySchema, recordKey,
                    bodySchema, routed.getPayload(), timestamp);

            camelRecord.setEventType(routed.getEventType());
            camelRecord.setSourceExchangeId(exchangeId);
            if (routed.getOp() != null) {
                camelRecord.headers().addString("__op", routed.getOp());
            }

            if (mapHeaders && exchange.getMessage().hasHeaders()) {
                setAdditionalHeaders(camelRecord, exchange.getMessage().getHeaders(), HEADER_CAMEL_PREFIX);
            }
            if (mapProperties && exchange.hasProperties()) {
                setAdditionalHeaders(camelRecord, exchange.getProperties(), PROPERTY_CAMEL_PREFIX);
            }

            TaskHelper.logRecordContent(LOG, loggingLevel, camelRecord);
            Integer claimCheck = freeSlots.remove();
            camelRecord.setClaimCheck(claimCheck);
            exchangesWaitingForAck[claimCheck] = exchange;
            LOG.debug("Routed record to topic: {}, claim check: {}", routed.getTopic(), claimCheck);
            records.add(camelRecord);
        }
        return true;
    }

    private Map<String, Object> cdcPosition() {
        Map<String, Object> position = new HashMap<>();
        cdcSubscriber.getReplayPositions().forEach((channel, replayId) -> position.put("replayId_" + channel, replayId));
        return position;
    }

    private Map<String, Object> withFieldPrefix(Map<String, Object> fields) {
        if (snapshotFieldPrefix.isEmpty()) {
            return fields;
        }
        Map<String, Object> prefixed = new java.util.LinkedHashMap<>();
        // Our own metadata (__changeType, __deleted) has no prefix in change events either.
        fields.forEach((name, value) -> prefixed.put(name.startsWith("__") ? name : snapshotFieldPrefix + name, value));
        return prefixed;
    }

    /** Tell a running snapshot that a record changed, so it does not emit an older copy of it afterwards. */
    private void noteChange(RoutedRecord routed) {
        Object recordId = routed.getKeyFields().get(snapshotFieldPrefix + snapshotIdField);
        if (snapshotEngine != null && recordId != null) {
            snapshotEngine.recordChanged(routed.getTopic().substring(routerTopicPrefix.length()),
                    String.valueOf(recordId));
        }
    }

    private void sendToDlq(String rawPayload, String intendedTopic, String eventType, Exception error) {
        if (dlqProducer == null) {
            // Size only: the payload is customer data and logs are shared
            LOG.warn("DLQ not enabled. Dropping errored record. Error: {} Payload: {} chars",
                    error.getMessage(), rawPayload == null ? 0 : rawPayload.length());
            return;
        }
        dlqProducer.send(rawPayload, intendedTopic, eventType,
                error.getClass().getName(), error.getMessage());
    }

    private String extractBodyString(Exchange exchange) {
        Object body = exchange.getMessage().getBody();
        if (body instanceof String) {
            return (String) body;
        }
        if (body instanceof StreamCache) {
            ((StreamCache) body).reset();
        }
        return exchange.getMessage().getBody(String.class);
    }

    private static Struct buildKeyStruct(String schemaName, Map<String, Object> keyFields) {
        SchemaBuilder builder = SchemaBuilder.struct().name(schemaName);
        for (Map.Entry<String, Object> kf : keyFields.entrySet()) {
            builder.field(kf.getKey(), SchemaHelper.buildSchemaBuilderForType(kf.getValue()));
        }
        Schema schema = builder.build();
        Struct struct = new Struct(schema);
        for (Map.Entry<String, Object> kf : keyFields.entrySet()) {
            struct.put(kf.getKey(), kf.getValue());
        }
        return struct;
    }

    private static String resolveBootstrapServers(Map<String, String> props) {
        // Check multiple possible bootstrap server configs in priority order
        String[] keys = {
                "camel.connector.bootstrap.servers",
                "signal.kafka.bootstrap.servers",
                "bootstrap.servers",
                "producer.bootstrap.servers"
        };
        for (String key : keys) {
            String value = props.get(key);
            if (value != null && !value.trim().isEmpty()) {
                return value;
            }
        }
        return "localhost:9092";
    }

    private static List<String> parseCsv(String csv) {
        if (csv == null || csv.trim().isEmpty()) {
            return Collections.emptyList();
        }
        return Arrays.stream(csv.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toList());
    }

    private void acknowledgeExchange(Exchange exchange) {
        try {
            UnitOfWorkHelper.doneSynchronizations(exchange, exchange.getExchangeExtension().handoverCompletions());
        } catch (Throwable t) {
            LOG.error("Failed to acknowledge exchange {}: {}", exchange.getExchangeId(), t.getMessage());
        }
    }
}
