package com.drmq.broker.raft;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** What happens to staged snapshot files: only a complete, approved download may replace live segments. */
class SnapshotActivationTest {

    @TempDir
    Path dataDir;

    private static final String SEGMENT = "00000000000000000000.log";

    private Path live() {
        return dataDir.resolve("orders").resolve(SEGMENT);
    }

    private Path staged(String topic, String file) {
        return dataDir.resolve(".snapshot-tmp").resolve(topic).resolve(file);
    }

    private void write(Path path, int size) throws Exception {
        Files.createDirectories(path.getParent());
        Files.write(path, new byte[size]);
    }

    @Test
    void anIncompleteDownloadLeftByACrashIsDiscardedAtStartupNotActivated() throws Exception {
        write(live(), 50_000);          // the follower's own complete segment
        write(staged("orders", SEGMENT), 2_000);   // first chunk only; the transfer never finished

        SnapshotManager.activateSnapshot(dataDir);   // what BrokerServer runs at startup

        assertEquals(50_000, Files.size(live()), "live data must not be replaced by a partial download");
        assertFalse(Files.exists(dataDir.resolve(".snapshot-tmp")), "the partial download is cleaned up");
    }

    @Test
    void anApprovedDownloadReplacesTheLiveSegment() throws Exception {
        write(live(), 1_000);
        write(staged("orders", SEGMENT), 5_000);
        write(staged("orders", "00000000000000005000.log"), 700);

        SnapshotManager.prepareActivation(dataDir, Map.of(
                "orders/" + SEGMENT, 5_000L, "orders/00000000000000005000.log", 700L));
        SnapshotManager.activateSnapshot(dataDir);

        assertEquals(5_000, Files.size(live()));
        assertEquals(700, Files.size(dataDir.resolve("orders/00000000000000005000.log")));
        assertFalse(Files.exists(dataDir.resolve(".snapshot-tmp")));
        assertFalse(Files.exists(dataDir.resolve(".snapshot-activate")), "marker removed once activation finished");
    }

    @Test
    void anApprovedActivationInterruptedByACrashIsFinishedAtStartup() throws Exception {
        write(live(), 1_000);
        write(staged("orders", SEGMENT), 5_000);
        SnapshotManager.prepareActivation(dataDir, Map.of("orders/" + SEGMENT, 5_000L));
        // crash before activateSnapshot ran

        SnapshotManager.activateSnapshot(dataDir);

        assertEquals(5_000, Files.size(live()));
    }

    @Test
    void aStagedFileWithTheWrongSizeIsRejectedAndNothingIsActivated() throws Exception {
        write(live(), 50_000);
        write(staged("orders", SEGMENT), 2_000);

        assertThrows(SnapshotManager.SnapshotIncompleteException.class, () ->
                SnapshotManager.prepareActivation(dataDir, Map.of("orders/" + SEGMENT, 5_000L)));

        assertFalse(Files.exists(dataDir.resolve(".snapshot-tmp")), "the bad download is discarded");
        assertFalse(Files.exists(dataDir.resolve(".snapshot-activate")), "nothing was approved");
        SnapshotManager.activateSnapshot(dataDir);
        assertEquals(50_000, Files.size(live()));
    }

    @Test
    void stagedFilesThatAreNotPartOfTheSnapshotAreRemovedBeforeActivation() throws Exception {
        write(live(), 100);
        write(staged("orders", SEGMENT), 300);
        write(staged("other", SEGMENT), 999);   // left by an earlier, abandoned attempt

        SnapshotManager.prepareActivation(dataDir, Map.of("orders/" + SEGMENT, 300L));
        SnapshotManager.activateSnapshot(dataDir);

        assertEquals(300, Files.size(live()));
        assertFalse(Files.exists(dataDir.resolve("other").resolve(SEGMENT)), "a stale file must not reach the data dir");
    }
}
