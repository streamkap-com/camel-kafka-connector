package org.apache.camel.kafkaconnector.nettyhttp.snapshot;

import java.util.HashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Progress of one object's snapshot across all its segments.
 *
 * Streamkap reads snapshot status from the logs, matching the phrases Debezium writes, so the wording and the object
 * name in the start, "Exported", "Finished exporting" and "failed" lines are a contract: changing one makes every
 * snapshot of these connectors show as stuck.
 */
class ObjectSnapshot {

    private static final Logger LOG = LoggerFactory.getLogger(ObjectSnapshot.class);

    private final String objectName;
    private int openSegments;
    private long exported;
    private long undelivered;
    private boolean started;
    private boolean ended;

    // Record id → when the change stream last delivered a change to it during this snapshot (System.nanoTime)
    private final Map<String, Long> changedAt = new HashMap<>();

    ObjectSnapshot(String objectName) {
        this.objectName = objectName;
    }

    /** Logged when the first segment gets a thread, not at the request: a waiting object shows as pending, not stalled. */
    synchronized void start() {
        if (!started) {
            started = true;
            LOG.info("Incremental snapshot for table '{}' started", objectName);
        }
    }

    synchronized void setSegments(int segments) {
        openSegments = segments;
    }

    /** A row was read and is about to be queued for poll(). */
    synchronized void rowQueued() {
        undelivered++;
    }

    /** The change stream delivered a change to a record, so any copy of it read earlier is out of date. */
    synchronized void recordChanged(String recordId) {
        if (!ended) {
            changedAt.put(recordId, System.nanoTime());
        }
    }

    synchronized boolean changedSince(String recordId, long readAt) {
        Long changed = changedAt.get(recordId);
        return changed != null && changed - readAt >= 0;
    }

    /** The object is finished only once poll() has its last row, so a restart cannot lose rows of a "finished" object. */
    synchronized void rowDelivered() {
        undelivered--;
        finishIfDone();
    }

    synchronized void chunkExported(int rows) {
        exported += rows;
        if (!ended) {
            LOG.info("Exported {} records for table '{}'", exported, objectName);
        }
    }

    synchronized void segmentCompleted() {
        openSegments--;
        finishIfDone();
    }

    /** One failed segment fails the object: its rows are incomplete, so the other segments stop too. */
    synchronized void fail(String reason) {
        if (!ended) {
            end();
            LOG.error("Snapshotting of table '{}' failed: {}", objectName,
                    String.valueOf(reason).replaceAll("\\s+", " "));
        }
    }

    synchronized void stop() {
        if (!ended) {
            end();
            LOG.info("Snapshot of {} stopped by request", objectName);
        }
    }

    synchronized boolean isEnded() {
        return ended;
    }

    private void end() {
        ended = true;
        changedAt.clear();
    }

    private void finishIfDone() {
        if (!ended && openSegments == 0 && undelivered == 0) {
            end();
            LOG.info("Finished exporting {} records for table '{}'", exported, objectName);
        }
    }
}
