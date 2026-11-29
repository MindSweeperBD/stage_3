package com.mindsweeper.ingestion;

import com.mindsweeper.ingestion.worker.TaskRecord;
import com.mindsweeper.ingestion.worker.TaskRegistry;
import com.mindsweeper.ingestion.worker.TaskState;
import com.mindsweeper.ingestion.worker.WorkerContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class WorkerAndTaskRegistryTest {

    @TempDir
    Path temp;

    @Test
    void switchesRoleInHotReloadAndNotifiesListeners() {

        WorkerContext worker = new WorkerContext(
                "worker-1",
                "node-pc1",
                "ingestion",
                true
        );

        assertTrue(worker.isIngestionActive());

        AtomicReference<String> notifiedRole = new AtomicReference<>();
        AtomicBoolean notifiedActive = new AtomicBoolean(true);

        worker.addListener((role, active) -> {
            notifiedRole.set(role);
            notifiedActive.set(active);
        });

        worker.updateRole("indexing", true);

        assertFalse(worker.isIngestionActive());
        assertEquals("indexing", notifiedRole.get());
        assertFalse(notifiedActive.get());

        worker.updateRole("ingestion", true);

        assertTrue(worker.isIngestionActive());
        assertEquals("ingestion", notifiedRole.get());
        assertTrue(notifiedActive.get());
    }

    @Test
    void claimsTasksPreventsConcurrentDuplicatesAndPersistsHistory() {

        WorkerContext worker = new WorkerContext(
                "worker-1",
                "node-pc1",
                "ingestion",
                true
        );

        Path historyFile = temp.resolve("tasks.json");
        TaskRegistry registry = new TaskRegistry(worker, historyFile);

        Optional<TaskRecord> firstClaim = registry.tryClaim("task-1", 1342, 1);
        assertTrue(firstClaim.isPresent());
        assertEquals(TaskState.CLAIMED, firstClaim.get().state());
        assertTrue(registry.isBookActivelyClaimed(1342));

        Optional<TaskRecord> duplicateBookClaim = registry.tryClaim("task-2", 1342, 1);
        assertTrue(duplicateBookClaim.isEmpty());

        registry.markDownloading("task-1");
        assertEquals(
                TaskState.DOWNLOADING,
                registry.findByTaskId("task-1").orElseThrow().state()
        );

        registry.markFailed("task-1", "Network timeout");
        assertFalse(registry.isBookActivelyClaimed(1342));

        Optional<TaskRecord> retryClaim = registry.tryClaim("task-2", 1342, 2);
        assertTrue(retryClaim.isPresent());

        TaskRecord completed = registry.markCompleted(
                "task-2",
                TaskState.COMPLETED,
                "abc123sha",
                "Book downloaded and verified"
        );

        assertEquals(TaskState.COMPLETED, completed.state());
        assertEquals("worker-1", completed.workerId());
        assertEquals("node-pc1", completed.nodeId());
        assertFalse(registry.isBookActivelyClaimed(1342));

        TaskRegistry reloaded = new TaskRegistry(worker, historyFile);
        assertEquals(2, reloaded.listAll().size());
        assertEquals(
                TaskState.COMPLETED,
                reloaded.findByTaskId("task-2").orElseThrow().state()
        );
    }
}
