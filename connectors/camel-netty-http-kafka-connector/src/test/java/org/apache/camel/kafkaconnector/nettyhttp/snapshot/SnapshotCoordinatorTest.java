package org.apache.camel.kafkaconnector.nettyhttp.snapshot;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Snapshot status in Streamkap is read from the log, so these tests assert the log lines with the same patterns the
 * platform's ClickHouse view uses.
 */
public class SnapshotCoordinatorTest {

    private static final Pattern STARTED = Pattern.compile("Incremental snapshot for table '([^']+)' started");
    private static final Pattern EXPORTED = Pattern.compile("^Exported (\\d+) records for table '([^']+)'");
    private static final Pattern FINISHED = Pattern.compile("Finished exporting (\\d+) records for table '([^']+)'");
    private static final Pattern FAILED = Pattern.compile("Snapshotting of table '([^']+)' failed: (.*)");

    private final LogCapture log = new LogCapture();
    private final FakeReader reader = new FakeReader();
    private SnapshotCoordinator coordinator;

    @BeforeEach
    void setUp() {
        log.attach();
        coordinator = coordinator(4);
    }

    @AfterEach
    void tearDown() {
        reader.release.countDown();
        coordinator.shutdown();
        log.detach();
        MDC.clear();
    }

    @Test
    void reportsOneStartRunningTotalsAndOneFinishAcrossSegments() throws Exception {
        reader.rows.put("Account", 40);
        reader.boundaries = List.of("0010", "0020", "0030");

        start("Account");
        List<SnapshotRecord> records = drainUntilIdle();

        assertEquals(40, records.stream().map(r -> r.getKeyFields().get("Id")).distinct().count(),
                "every row, segment boundary rows included, is delivered");
        assertEquals(List.of("Account"), log.find(STARTED, 1));
        assertEquals(List.of("40"), log.find(FINISHED, 1));
        List<Integer> totals = log.find(EXPORTED, 1).stream().map(Integer::valueOf).toList();
        assertEquals(totals.stream().sorted().toList(), totals, "the exported count only grows");
        assertEquals(40, totals.get(totals.size() - 1));
    }

    @Test
    void oneFailedSegmentFailsTheObjectAndNeverReportsItFinished() throws Exception {
        reader.rows.put("Account", 40);
        reader.boundaries = List.of("0010", "0020", "0030");
        reader.failAfterKey = "0020";

        start("Account");
        drainUntilIdle();

        assertEquals(1, log.find(FAILED, 1).size());
        assertEquals("Salesforce API error: 403 REQUEST_LIMIT_EXCEEDED", log.find(FAILED, 2).get(0));
        assertTrue(log.find(FINISHED, 1).isEmpty());
    }

    @Test
    void aTransientReadErrorIsRetried() throws Exception {
        reader.rows.put("Account", 5);
        reader.transientFailures = 3;

        start("Account");

        assertEquals(5, drainUntilIdle().size());
        assertEquals(List.of("5"), log.find(FINISHED, 1));
        assertTrue(log.find(FAILED, 1).isEmpty());
    }

    @Test
    void anObjectIsFinishedOnlyOnceItsLastRowIsTaken() throws Exception {
        reader.rows.put("Account", 5);

        start("Account");
        waitFor(() -> !log.find(EXPORTED, 1).isEmpty());
        assertEquals(4, coordinator.drainRecords(4).size());
        coordinator.shutdown();

        assertTrue(log.find(FINISHED, 1).isEmpty());
        assertTrue(log.find(FAILED, 2).get(0).contains("start the snapshot again"));
    }

    @Test
    void stopEndsTheRunningObjectAndTheQueuedOne() throws Exception {
        coordinator.shutdown();
        coordinator = coordinator(1);
        reader.rows.put("Account", 5);
        reader.rows.put("Contact", 5);
        reader.blockReads = true;

        start("Account", "Contact");
        reader.reading.await();
        assertEquals(List.of("Account"), log.find(STARTED, 1), "an object waiting for a thread is not running yet");
        coordinator.stopSnapshot(List.of("Account", "Contact"));
        reader.release.countDown();

        assertFalse(coordinator.hasActiveSnapshots());
        coordinator.startSnapshot(List.of("Lead"), SnapshotType.INCREMENTAL, "after", 10, null);
        assertTrue(drainUntilIdle().isEmpty());
        assertEquals(List.of("Lead"), log.find(FINISHED, 2));
        assertTrue(log.find(FAILED, 1).isEmpty(), "a stop is not a failure");
    }

    @Test
    void aRowReadBeforeItsRecordChangedIsNeverEmitted() throws Exception {
        reader.rows.put("Account", 5);
        reader.canSelectRecords = true;

        start("Account");
        waitFor(() -> !log.find(EXPORTED, 1).isEmpty());
        coordinator.recordChanged("Account", "0002", false);
        coordinator.recordChanged("Account", "0003", true);
        List<SnapshotRecord> records = drainUntilIdle();

        assertEquals(List.of("0001", "0002", "0004", "0005"), ids(records).stream().sorted().toList(),
                "updated: read again; deleted: dropped");
        assertEquals("0002", ids(records).get(3));
        assertEquals("read again", records.get(3).getData().get("version"));
        assertEquals(List.of("4"), log.find(FINISHED, 1));
    }

    @Test
    void everyChangedRecordIsReadAgainHoweverMany() throws Exception {
        reader.rows.put("Account", 450);
        reader.canSelectRecords = true;

        start("Account");
        waitFor(() -> log.find(EXPORTED, 1).contains("450"));
        IntStream.rangeClosed(1, 450).forEach(i -> coordinator.recordChanged("Account", String.format("%04d", i), false));
        List<SnapshotRecord> records = drainUntilIdle();

        assertEquals(450, ids(records).stream().distinct().count());
        assertTrue(records.stream().allMatch(r -> "read again".equals(r.getData().get("version"))));
    }

    @Test
    void aRecordThatNeverStopsChangingDoesNotKeepTheSnapshotOpen() throws Exception {
        reader.rows.put("Account", 1);
        reader.canSelectRecords = true;

        start("Account");
        List<SnapshotRecord> records = new ArrayList<>();
        waitFor(() -> {
            coordinator.recordChanged("Account", "0001", false);
            records.addAll(coordinator.drainRecords(100));
            return !coordinator.hasActiveSnapshots();
        });

        assertEquals(List.of("0001"), ids(records));
        assertEquals(List.of("1"), log.find(FINISHED, 1));
    }

    @Test
    void rowsStillQueuedWhenASnapshotIsStoppedAreDropped() throws Exception {
        reader.rows.put("Account", 5);

        start("Account");
        waitFor(() -> !log.find(EXPORTED, 1).isEmpty());
        coordinator.stopSnapshot(List.of("Account"));

        assertTrue(coordinator.drainRecords(100).isEmpty(), "a later change could no longer be told from an older row");
    }

    @Test
    void aPausedSnapshotContinuesAfterResume() throws Exception {
        reader.rows.put("Account", 25);
        reader.blockReads = true;

        start("Account");
        reader.reading.await();
        coordinator.pauseSnapshots(List.of("Account"));
        reader.release.countDown();
        waitFor(() -> !log.find(EXPORTED, 1).isEmpty());
        Thread.sleep(100);
        assertEquals(List.of("10"), log.find(EXPORTED, 1), "nothing more is read while paused");
        coordinator.resumeSnapshots(List.of("Account"));

        assertEquals(25, drainUntilIdle().size());
        assertEquals(List.of("25"), log.find(FINISHED, 1));
    }

    @Test
    void progressLinesCarryTheConnectorNameOfTheCaller() throws Exception {
        MDC.put("connector.context", "[source_1|task-0] ");
        reader.rows.put("Account", 5);

        start("Account");
        drainUntilIdle();

        assertEquals("[source_1|task-0] ", log.first(EXPORTED).getContextData().getValue("connector.context"));
    }

    private SnapshotCoordinator coordinator(int threads) {
        SnapshotCoordinator created = new SnapshotCoordinator(reader, threads, 10, 0, true, 20, "source_1", 1);
        created.start();
        return created;
    }

    private void start(String... objects) {
        coordinator.startSnapshot(List.of(objects), SnapshotType.INCREMENTAL, "id", 10, null);
    }

    private List<SnapshotRecord> drainUntilIdle() throws Exception {
        List<SnapshotRecord> records = new ArrayList<>();
        waitFor(() -> {
            records.addAll(coordinator.drainRecords(100));
            return !coordinator.hasActiveSnapshots();
        });
        return records;
    }

    private static List<String> ids(List<SnapshotRecord> records) {
        return records.stream().map(r -> String.valueOf(r.getKeyFields().get("Id"))).toList();
    }

    private static void waitFor(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "timed out");
            Thread.sleep(5);
        }
    }

    /** Rows "0001".."00NN" per object, read with the same (after, end] bounds as the real readers. */
    private static final class FakeReader implements ChunkReader {
        final Map<String, Integer> rows = new HashMap<>();
        final CountDownLatch reading = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        List<String> boundaries = Collections.emptyList();
        String failAfterKey;
        int transientFailures;
        boolean blockReads;
        boolean canSelectRecords;

        @Override
        public List<Map<String, Object>> readChunk(String objectName, String afterKey, String endKey,
                                                   int chunkSize, String condition) throws Exception {
            if (blockReads) {
                reading.countDown();
                release.await();
            }
            synchronized (this) {
                if (transientFailures > 0) {
                    transientFailures--;
                    throw new RuntimeException("Salesforce authentication expired, will retry on next call");
                }
            }
            if (failAfterKey != null && failAfterKey.equals(afterKey)) {
                throw new RuntimeException("Salesforce API error: 403\n REQUEST_LIMIT_EXCEEDED");
            }
            List<Map<String, Object>> chunk = new ArrayList<>();
            for (int i = 1; i <= rows.getOrDefault(objectName, 0) && chunk.size() < chunkSize; i++) {
                String id = String.format("%04d", i);
                if ((afterKey == null || id.compareTo(afterKey) > 0) && (endKey == null || id.compareTo(endKey) <= 0)
                        && (condition == null || condition.contains(id))) {
                    chunk.add(new HashMap<>(Map.of("Id", id, "version", condition == null ? "first" : "read again")));
                }
            }
            return chunk;
        }

        @Override
        public String recordsCondition(List<String> recordIds) {
            return canSelectRecords ? String.join(",", recordIds) : null;
        }

        @Override
        public String getMaxKey(String objectName, String condition) {
            return null;
        }

        @Override
        public long getApproximateCount(String objectName, String condition) {
            return rows.getOrDefault(objectName, 0);
        }

        @Override
        public List<String> getSegmentBoundaries(String objectName, int numSegments, String condition) {
            return boundaries;
        }

        @Override
        public String getIdFieldName() {
            return "Id";
        }

        @Override
        public void close() {
        }
    }

    private static final class LogCapture extends AbstractAppender {
        private final List<LogEvent> events = new CopyOnWriteArrayList<>();

        LogCapture() {
            super("capture", null, null, true, Property.EMPTY_ARRAY);
        }

        void attach() {
            start();
            Logger logger = (Logger) LogManager.getLogger(ObjectSnapshot.class);
            logger.addAppender(this);
            logger.setLevel(Level.INFO); // after addAppender, which resets it
        }

        void detach() {
            ((Logger) LogManager.getLogger(ObjectSnapshot.class)).removeAppender(this);
        }

        @Override
        public void append(LogEvent event) {
            events.add(event.toImmutable());
        }

        List<String> find(Pattern pattern, int group) {
            return events.stream().map(e -> pattern.matcher(e.getMessage().getFormattedMessage()))
                    .filter(Matcher::find).map(m -> m.group(group)).toList();
        }

        LogEvent first(Pattern pattern) {
            return events.stream().filter(e -> pattern.matcher(e.getMessage().getFormattedMessage()).find())
                    .findFirst().orElseThrow();
        }
    }
}
