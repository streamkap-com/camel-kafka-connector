package org.apache.camel.kafkaconnector.nettyhttp.snapshot;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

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
    // A record that changes faster than it can be read must not keep the snapshot open forever.
    private static final int MAX_READ_AGAIN_ROUNDS = 10;

    private final String objectName;
    private int openSegments;
    private long exported;
    private long undelivered;
    private boolean started;
    private boolean ended;

    // Record id → when the change stream last delivered a change to it during this snapshot (System.nanoTime)
    private final Map<String, Long> changedAt = new HashMap<>();
    private final Set<String> deleted = new TreeSet<>();
    private final Set<String> toReadAgain = new TreeSet<>();
    private int readAgainRounds;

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
    synchronized void recordChanged(String recordId, boolean isDelete) {
        if (ended) {
            return;
        }
        changedAt.put(recordId, System.nanoTime());
        if (isDelete) {
            deleted.add(recordId);
        } else {
            deleted.remove(recordId);
        }
    }

    /**
     * poll() took a queued row. Returns false if it must not be emitted: the snapshot was stopped or failed, or the
     * record changed after the row was read, so emitting it would undo the change. An updated record is read again,
     * since a Salesforce update event carries only the changed fields.
     *
     * The object is finished only once the last row is taken, so a restart cannot lose rows of a "finished" object.
     */
    synchronized boolean takeRow(String recordId, long readAt) {
        undelivered--;
        if (ended) {
            return false;
        }
        Long changed = changedAt.get(recordId);
        boolean lastRound = readAgainRounds >= MAX_READ_AGAIN_ROUNDS && !deleted.contains(recordId);
        boolean current = changed == null || changed - readAt < 0 || lastRound;
        if (!current) {
            exported--;
            if (!deleted.contains(recordId)) {
                toReadAgain.add(recordId);
            }
        }
        finishIfDone();
        return current;
    }

    /** The changed records to read again, once every other row is out; the caller must run them as one more segment. */
    synchronized List<String> claimReadAgain() {
        if (ended || openSegments > 0 || undelivered > 0 || toReadAgain.isEmpty()) {
            return List.of();
        }
        List<String> ids = List.copyOf(toReadAgain);
        toReadAgain.clear();
        readAgainRounds++;
        openSegments = 1;
        return ids;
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
        deleted.clear();
        toReadAgain.clear();
    }

    private void finishIfDone() {
        if (!ended && openSegments == 0 && undelivered == 0 && toReadAgain.isEmpty()) {
            end();
            LOG.info("Finished exporting {} records for table '{}'", exported, objectName);
        }
    }
}
