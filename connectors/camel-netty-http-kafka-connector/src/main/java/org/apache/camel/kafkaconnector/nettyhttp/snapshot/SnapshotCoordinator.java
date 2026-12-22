package org.apache.camel.kafkaconnector.nettyhttp.snapshot;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Manages parallel snapshot execution. Handles:
 * - Thread pool for concurrent object/segment snapshots
 * - Segment splitting for large tables
 * - Per-object progress and failure reporting
 * - Output record buffering (thread-safe queue)
 */
public class SnapshotCoordinator {

    private static final Logger LOG = LoggerFactory.getLogger(SnapshotCoordinator.class);

    private final ChunkReader chunkReader;
    private final int maxThreads;
    private final int chunkSize;
    private final long chunkDelayMs;
    private final boolean parallelSegmentsEnabled;
    private final long parallelSegmentsMinRows;
    private final String connectorName;
    private final long retryDelayMs;

    private ExecutorService executorService;

    // Object name → its latest snapshot, ended or not
    private final ConcurrentHashMap<String, ObjectSnapshot> objectSnapshots = new ConcurrentHashMap<>();

    // Active contexts: segmentId → context (thread-safe for CDC dedup lookups)
    private final ConcurrentHashMap<String, SnapshotContext> activeContexts = new ConcurrentHashMap<>();
    // Object name → list of contexts (for CDC dedup by object)
    private final ConcurrentHashMap<String, List<SnapshotContext>> contextsByObject = new ConcurrentHashMap<>();

    private static final int OUTPUT_QUEUE_CAPACITY = 10000;

    // About a minute of retries in all (2s, 4s, ... 32s): well inside the 30 minutes without progress after which
    // Streamkap fails a running snapshot.
    private static final int MAX_READ_ATTEMPTS = 6;
    private static final long DEFAULT_RETRY_DELAY_MS = 2000;

    private record QueuedRecord(ObjectSnapshot object, SnapshotRecord record, long readAt) { }

    // Output buffer: snapshot records ready to be consumed by poll(). Bounded to prevent OOM.
    private final LinkedBlockingQueue<QueuedRecord> outputQueue = new LinkedBlockingQueue<>(OUTPUT_QUEUE_CAPACITY);

    public SnapshotCoordinator(ChunkReader chunkReader, int maxThreads, int chunkSize,
                                long chunkDelayMs, boolean parallelSegmentsEnabled,
                                long parallelSegmentsMinRows, String connectorName) {
        this(chunkReader, maxThreads, chunkSize, chunkDelayMs, parallelSegmentsEnabled,
                parallelSegmentsMinRows, connectorName, DEFAULT_RETRY_DELAY_MS);
    }

    SnapshotCoordinator(ChunkReader chunkReader, int maxThreads, int chunkSize,
                        long chunkDelayMs, boolean parallelSegmentsEnabled,
                        long parallelSegmentsMinRows, String connectorName, long retryDelayMs) {
        this.chunkReader = chunkReader;
        this.maxThreads = maxThreads;
        this.chunkSize = chunkSize;
        this.chunkDelayMs = chunkDelayMs;
        this.parallelSegmentsEnabled = parallelSegmentsEnabled;
        this.parallelSegmentsMinRows = parallelSegmentsMinRows;
        this.connectorName = connectorName;
        this.retryDelayMs = retryDelayMs;
    }

    public void start() {
        this.executorService = Executors.newFixedThreadPool(maxThreads);
        LOG.info("SnapshotCoordinator started with {} threads, chunk size {}", maxThreads, chunkSize);
    }

    /**
     * Start a snapshot for multiple objects, potentially in parallel.
     * For blocking snapshots, each object may be further split into segments.
     */
    public void startSnapshot(List<String> objects, SnapshotType type, String correlationId,
                               int chunkSizeOverride, String additionalCondition) {
        int effectiveChunkSize = chunkSizeOverride > 0 ? chunkSizeOverride : chunkSize;
        String corrId = correlationId != null ? correlationId : UUID.randomUUID().toString();

        for (String objectName : objects) {
            ObjectSnapshot running = objectSnapshots.get(objectName);
            if (running != null && !running.isEnded()) {
                stopSnapshot(Collections.singletonList(objectName));
            }
            ObjectSnapshot object = new ObjectSnapshot(objectName);
            objectSnapshots.put(objectName, object);

            List<SnapshotSegment> segments = createSegments(objectName, type, corrId,
                    effectiveChunkSize, additionalCondition);
            object.setSegments(segments.size());

            for (SnapshotSegment segment : segments) {
                submitSegment(object, segment, effectiveChunkSize);
            }
        }
    }

    private void submitSegment(ObjectSnapshot object, SnapshotSegment segment, int segmentChunkSize) {
        SnapshotContext context = new SnapshotContext(segment);
        registerContext(context);
        // The connector name in the log line comes from the MDC, which pool threads do not reliably inherit.
        Map<String, String> mdc = MDC.getCopyOfContextMap();
        executorService.submit(() -> {
            if (mdc != null) {
                MDC.setContextMap(mdc);
            }
            runSegmentSnapshot(object, context, segmentChunkSize);
        });
    }

    /**
     * Stop snapshot for specific objects, or all if objects list is empty.
     */
    public void stopSnapshot(List<String> objects) {
        if (objects == null || objects.isEmpty()) {
            // Stop all
            LOG.info("Stopping ALL active snapshots");
            objectSnapshots.values().forEach(ObjectSnapshot::stop);
            for (SnapshotContext ctx : activeContexts.values()) {
                ctx.fail("Stopped by signal");
            }
            activeContexts.clear();
            contextsByObject.clear();
            return;
        }

        for (String objectName : objects) {
            ObjectSnapshot object = objectSnapshots.get(objectName);
            if (object != null) {
                object.stop();
            }
            List<SnapshotContext> contexts = contextsByObject.get(objectName);
            if (contexts != null) {
                LOG.info("Stopping snapshot for object: {}", objectName);
                for (SnapshotContext ctx : List.copyOf(contexts)) {
                    ctx.fail("Stopped by signal");
                    activeContexts.remove(ctx.getSegment().getSegmentId());
                }
                contextsByObject.remove(objectName);
            }
        }
    }

    /**
     * Pause snapshots for specific objects, or all if objects list is empty.
     */
    public void pauseSnapshots(List<String> objects) {
        if (objects == null || objects.isEmpty()) {
            LOG.info("Pausing ALL active snapshots");
            activeContexts.values().forEach(SnapshotContext::pause);
            return;
        }

        for (String objectName : objects) {
            List<SnapshotContext> contexts = contextsByObject.get(objectName);
            if (contexts != null) {
                LOG.info("Pausing snapshot for object: {}", objectName);
                contexts.forEach(SnapshotContext::pause);
            }
        }
    }

    /**
     * Resume snapshots for specific objects, or all if objects list is empty.
     */
    public void resumeSnapshots(List<String> objects) {
        if (objects == null || objects.isEmpty()) {
            LOG.info("Resuming ALL paused snapshots");
            activeContexts.values().forEach(ctx -> {
                if (ctx.isPaused()) ctx.resume();
            });
            return;
        }

        for (String objectName : objects) {
            List<SnapshotContext> contexts = contextsByObject.get(objectName);
            if (contexts != null) {
                LOG.info("Resuming snapshot for object: {}", objectName);
                contexts.forEach(ctx -> {
                    if (ctx.isPaused()) ctx.resume();
                });
            }
        }
    }

    /**
     * The change stream is about to deliver a change to this record. Called from poll(), like drainRecords.
     */
    public void recordChanged(String objectName, String recordId) {
        ObjectSnapshot object = objectSnapshots.get(objectName);
        if (object != null) {
            object.recordChanged(recordId);
        }
    }

    /**
     * Drain snapshot records from the output queue.
     * Called by poll() to merge snapshot records with CDC records.
     */
    public List<SnapshotRecord> drainRecords(int maxRecords) {
        List<SnapshotRecord> records = new ArrayList<>();
        Map<ObjectSnapshot, Map<String, SnapshotRecord>> outdated = new LinkedHashMap<>();
        for (int i = 0; i < maxRecords; i++) {
            QueuedRecord queued = outputQueue.poll();
            if (queued == null) {
                break;
            }
            ObjectSnapshot object = queued.object();
            if (object.isEnded()) {
                continue; // stopped or failed: changes are no longer tracked, so the row may be out of date
            }
            String recordId = String.valueOf(queued.record().getKeyFields().get(chunkReader.getIdFieldName()));
            if (object.changedSince(recordId, queued.readAt())) {
                outdated.computeIfAbsent(object, o -> new LinkedHashMap<>()).put(recordId, queued.record());
            } else {
                records.add(queued.record());
                object.rowDelivered();
            }
        }
        outdated.forEach((object, rows) -> records.addAll(readAgain(object, rows)));
        return records;
    }

    /**
     * Rows whose record changed after they were read: emitting them would undo the change. Reading them again here, on
     * the thread that also emits the changes, cannot miss one; a deleted record is simply not found. A Salesforce update
     * event carries only the changed fields, so its rows cannot just be dropped; a Stripe or Shopify one has them all.
     */
    private List<SnapshotRecord> readAgain(ObjectSnapshot object, Map<String, SnapshotRecord> rows) {
        List<SnapshotRecord> records = new ArrayList<>();
        String objectName = rows.values().iterator().next().getObjectName();
        try {
            String condition = chunkReader.recordsCondition(List.copyOf(rows.keySet()));
            List<Map<String, Object>> current = condition == null ? List.of() : readWithRetry(object, objectName,
                    () -> chunkReader.readChunk(objectName, null, null, rows.size(), condition));
            for (Map<String, Object> data : current) {
                SnapshotRecord old = rows.get(String.valueOf(data.get(chunkReader.getIdFieldName())));
                records.add(snapshotRecord(objectName, data, old.getKeyFields(), old.getSourcePartition(), old.getSourceOffset()));
            }
            rows.values().forEach(row -> object.rowDelivered());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            object.fail("interrupted");
        } catch (Exception e) {
            object.fail(String.valueOf(e.getMessage()));
        }
        return records;
    }

    private static SnapshotRecord snapshotRecord(String objectName, Map<String, Object> data, Map<String, Object> keyFields,
                                                 Map<String, String> partition, Map<String, Object> offset) {
        data.put("__changeType", "SNAPSHOT");
        data.put("__deleted", false);
        return new SnapshotRecord(objectName, data, keyFields, partition, offset);
    }

    public boolean hasActiveSnapshots() {
        return objectSnapshots.values().stream().anyMatch(o -> !o.isEnded());
    }

    public boolean hasRecords() {
        return !outputQueue.isEmpty();
    }

    public void shutdown() {
        // A snapshot is not resumed after a restart, so say it is incomplete instead of leaving it "running".
        objectSnapshots.values().forEach(object -> object.fail(
                "the connector stopped or restarted before the snapshot finished; start the snapshot again"));
        if (executorService != null) {
            executorService.shutdownNow();
            try {
                executorService.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (chunkReader != null) {
            chunkReader.close();
        }
        LOG.info("SnapshotCoordinator shut down");
    }

    // --- Internal ---

    private List<SnapshotSegment> createSegments(String objectName, SnapshotType type,
                                                   String correlationId, int chunkSize,
                                                   String additionalCondition) {
        if (!parallelSegmentsEnabled || maxThreads <= 1) {
            return Collections.singletonList(
                    SnapshotSegment.singleSegment(objectName, correlationId, type, additionalCondition));
        }

        try {
            long count = chunkReader.getApproximateCount(objectName, additionalCondition);
            if (count < parallelSegmentsMinRows) {
                LOG.info("{} has {} rows (< {}), using single segment",
                        objectName, count, parallelSegmentsMinRows);
                return Collections.singletonList(
                        SnapshotSegment.singleSegment(objectName, correlationId, type, additionalCondition));
            }

            int numSegments = Math.min(maxThreads, (int) Math.ceil((double) count / chunkSize));
            numSegments = Math.max(2, numSegments); // At least 2 if splitting

            List<String> boundaries = chunkReader.getSegmentBoundaries(objectName, numSegments, additionalCondition);

            List<SnapshotSegment> segments = new ArrayList<>();
            String prevBoundary = null;
            for (int i = 0; i <= boundaries.size(); i++) {
                String endBoundary = i < boundaries.size() ? boundaries.get(i) : null;
                segments.add(new SnapshotSegment(objectName, i, prevBoundary, endBoundary,
                        correlationId, type, additionalCondition));
                prevBoundary = endBoundary;
            }

            LOG.info("Split {} into {} parallel segments (count: {})", objectName, segments.size(), count);
            return segments;

        } catch (Exception e) {
            LOG.warn("Failed to split {} into segments, using single segment: {}", objectName, e.getMessage());
            return Collections.singletonList(
                    SnapshotSegment.singleSegment(objectName, correlationId, type, additionalCondition));
        }
    }

    private void registerContext(SnapshotContext context) {
        String segmentId = context.getSegment().getSegmentId();
        String objectName = context.getSegment().getObjectName();

        activeContexts.put(segmentId, context);
        contextsByObject.computeIfAbsent(objectName, k -> Collections.synchronizedList(new ArrayList<>()))
                .add(context);
    }

    /**
     * Retry a source read: an expired token, a rate limit, a 5xx or a dropped connection must not end the snapshot.
     */
    private <T> T readWithRetry(ObjectSnapshot object, String segmentId, Callable<T> read) throws Exception {
        for (int attempt = 1; ; attempt++) {
            try {
                return read.call();
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                if (attempt >= MAX_READ_ATTEMPTS || object.isEnded()) {
                    throw e;
                }
                long delayMs = retryDelayMs << (attempt - 1);
                LOG.warn("Read {} of {} for {} did not succeed, retrying in {} ms: {}",
                        attempt, MAX_READ_ATTEMPTS, segmentId, delayMs, e.toString());
                Thread.sleep(delayMs);
            }
        }
    }

    private void runSegmentSnapshot(ObjectSnapshot object, SnapshotContext context, int chunkSize) {
        SnapshotSegment segment = context.getSegment();
        String segmentId = segment.getSegmentId();
        long totalRecordsEmitted = 0;

        try {
            if (object.isEnded()) {
                return; // stopped, or another segment failed, while this one waited for a thread
            }
            object.start();
            context.start();

            // Determine max key if not already set (first run)
            if (context.getMaxKey() == null) {
                String maxKey = readWithRetry(object, segmentId,
                        () -> chunkReader.getMaxKey(segment.getObjectName(), segment.getAdditionalCondition()));
                context.setMaxKey(maxKey);
            }

            while (!object.isEnded()) {
                // Check for pause
                if (context.isPaused()) {
                    Thread.sleep(1000);
                    continue;
                }

                String afterKey = context.getEffectiveStartKey();
                String endKey = segment.getEndKey();

                // Open dedup window
                context.openWindow();

                // Read chunk
                long readAt = System.nanoTime();
                List<Map<String, Object>> chunk = readWithRetry(object, segmentId, () -> chunkReader.readChunk(
                        segment.getObjectName(), afterKey, endKey, chunkSize,
                        segment.getAdditionalCondition()));

                if (object.isEnded()) {
                    break;
                }

                if (chunk.isEmpty()) {
                    context.closeWindow();
                    context.complete();
                    object.segmentCompleted();
                    break;
                }

                // Add chunk records to window for dedup
                String lastKeyInChunk = null;
                for (Map<String, Object> record : chunk) {
                    String recordId = String.valueOf(record.get(chunkReader.getIdFieldName()));
                    context.addToWindow(recordId, record);
                    lastKeyInChunk = recordId;
                }

                // Small delay to allow CDC events to arrive for dedup
                Thread.sleep(Math.min(chunkDelayMs, 200));

                // Close window — remaining records (not deduped by CDC) go to output
                Map<String, Map<String, Object>> remaining = context.closeWindow();

                for (Map.Entry<String, Map<String, Object>> entry : remaining.entrySet()) {
                    Map<String, String> sourcePartition = segment.toSourcePartition(connectorName);
                    Map<String, Object> sourceOffset = context.toOffset();

                    // Build key fields using the ChunkReader's id field name
                    String idFieldName = chunkReader.getIdFieldName();
                    Map<String, Object> keyFields = new java.util.LinkedHashMap<>();
                    keyFields.put(idFieldName, entry.getKey());

                    SnapshotRecord snapshotRecord = snapshotRecord(
                            segment.getObjectName(), entry.getValue(), keyFields,
                            sourcePartition, sourceOffset);
                    object.rowQueued();
                    outputQueue.put(new QueuedRecord(object, snapshotRecord, readAt));
                }

                totalRecordsEmitted += remaining.size();
                object.chunkExported(remaining.size());

                // Advance position
                context.advanceChunk(lastKeyInChunk);

                LOG.info("Snapshot {} chunk {} done: {} records emitted (total so far: {}), last key: {}",
                        segmentId, context.getChunkNumber(), remaining.size(), totalRecordsEmitted, lastKeyInChunk);

                // Delay between chunks
                if (chunkDelayMs > 0) {
                    Thread.sleep(chunkDelayMs);
                }
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            context.fail("Interrupted");
            object.fail("interrupted");
        } catch (Throwable e) { // an Error too: the object must always reach an end line
            LOG.error("Snapshot failed for {}: {}", segmentId, e.getMessage(), e);
            context.fail(e.getMessage());
            object.fail(e.getMessage() != null ? e.getMessage() : e.toString());
        } finally {
            // Cleanup
            activeContexts.remove(segmentId, context);
            List<SnapshotContext> objectContexts = contextsByObject.get(segment.getObjectName());
            if (objectContexts != null) {
                objectContexts.remove(context);
                if (objectContexts.isEmpty()) {
                    contextsByObject.remove(segment.getObjectName());
                }
            }

            LOG.info("Snapshot segment finished: {} status: {}, total records emitted: {}",
                    segmentId, context.getStatus(), totalRecordsEmitted);
        }
    }
}
