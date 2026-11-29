package com.mindsweeper.ingestion.worker;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;

import java.io.IOException;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

public class TaskRegistry {

    private static final Gson JSON = new GsonBuilder()
            .setPrettyPrinting()
            .create();

    private final WorkerContext workerContext;
    private final Path persistencePath;
    private final Map<String, TaskRecord> recordsByTask =
            new LinkedHashMap<>();
    private final Map<Integer, String> activeClaimsByBook =
            new HashMap<>();

    public TaskRegistry(WorkerContext workerContext) {
        this(workerContext, null);
    }

    public TaskRegistry(
            WorkerContext workerContext,
            Path persistencePath
    ) {
        this.workerContext = Objects.requireNonNull(workerContext);
        this.persistencePath = persistencePath == null
                ? null
                : persistencePath.toAbsolutePath().normalize();

        loadIfPresent();
    }

    public synchronized Optional<TaskRecord> tryClaim(
            String taskId,
            int bookId,
            int attempt
    ) {
        validateTaskId(taskId);
        validateBookId(bookId);

        if (attempt <= 0) {
            throw new IllegalArgumentException("attempt must be positive");
        }

        String existingClaimTask = activeClaimsByBook.get(bookId);
        if (existingClaimTask != null && !existingClaimTask.equals(taskId)) {
            return Optional.empty();
        }

        TaskRecord existingRecord = recordsByTask.get(taskId);
        if (existingRecord != null && isTerminal(existingRecord.state())) {
            return Optional.of(existingRecord);
        }

        long now = System.currentTimeMillis();

        TaskRecord claimed = new TaskRecord(
                taskId,
                bookId,
                workerContext.workerId(),
                workerContext.nodeId(),
                WorkerContext.INGESTION_ROLE,
                TaskState.CLAIMED,
                attempt,
                null,
                "Task claimed by worker",
                existingRecord != null ? existingRecord.startedAt() : now,
                now
        );

        recordsByTask.put(taskId, claimed);
        activeClaimsByBook.put(bookId, taskId);
        persistSafely();

        return Optional.of(claimed);
    }

    public synchronized TaskRecord markDownloading(String taskId) {
        TaskRecord current = requireRecord(taskId);

        TaskRecord updated = new TaskRecord(
                current.taskId(),
                current.bookId(),
                workerContext.workerId(),
                workerContext.nodeId(),
                current.role(),
                TaskState.DOWNLOADING,
                current.attempt(),
                current.bodySha256(),
                "Downloading book content",
                current.startedAt(),
                System.currentTimeMillis()
        );

        recordsByTask.put(taskId, updated);
        activeClaimsByBook.put(current.bookId(), taskId);
        persistSafely();

        return updated;
    }

    public synchronized TaskRecord markCompleted(
            String taskId,
            TaskState finalState,
            String bodySha256,
            String message
    ) {
        if (finalState != TaskState.COMPLETED
                && finalState != TaskState.ALREADY_DOWNLOADED
                && finalState != TaskState.REPLICATED) {
            throw new IllegalArgumentException(
                    "Invalid completion state: " + finalState
            );
        }

        TaskRecord current = requireRecord(taskId);

        TaskRecord completed = new TaskRecord(
                current.taskId(),
                current.bookId(),
                workerContext.workerId(),
                workerContext.nodeId(),
                current.role(),
                finalState,
                current.attempt(),
                bodySha256,
                message,
                current.startedAt(),
                System.currentTimeMillis()
        );

        recordsByTask.put(taskId, completed);
        activeClaimsByBook.remove(current.bookId(), taskId);
        persistSafely();

        return completed;
    }

    public synchronized TaskRecord markFailed(
            String taskId,
            String errorMessage
    ) {
        TaskRecord current = requireRecord(taskId);

        TaskRecord failed = new TaskRecord(
                current.taskId(),
                current.bookId(),
                workerContext.workerId(),
                workerContext.nodeId(),
                current.role(),
                TaskState.FAILED,
                current.attempt(),
                current.bodySha256(),
                errorMessage,
                current.startedAt(),
                System.currentTimeMillis()
        );

        recordsByTask.put(taskId, failed);
        activeClaimsByBook.remove(current.bookId(), taskId);
        persistSafely();

        return failed;
    }

    public synchronized boolean isBookActivelyClaimed(int bookId) {
        return activeClaimsByBook.containsKey(bookId);
    }

    public synchronized Optional<TaskRecord> findByTaskId(String taskId) {
        return Optional.ofNullable(recordsByTask.get(taskId));
    }

    public synchronized List<TaskRecord> findByBookId(int bookId) {
        return recordsByTask.values().stream()
                .filter(record -> record.bookId() == bookId)
                .toList();
    }

    public synchronized List<TaskRecord> listAll() {
        return List.copyOf(recordsByTask.values());
    }

    private TaskRecord requireRecord(String taskId) {
        validateTaskId(taskId);
        TaskRecord record = recordsByTask.get(taskId);
        if (record == null) {
            throw new IllegalStateException("Unknown task_id: " + taskId);
        }
        return record;
    }

    private static boolean isTerminal(TaskState state) {
        return state == TaskState.COMPLETED
                || state == TaskState.ALREADY_DOWNLOADED
                || state == TaskState.REPLICATED;
    }

    private static void validateTaskId(String taskId) {
        if (taskId == null || taskId.isBlank()) {
            throw new IllegalArgumentException("taskId cannot be blank");
        }
    }

    private static void validateBookId(int bookId) {
        if (bookId <= 0) {
            throw new IllegalArgumentException("bookId must be positive");
        }
    }

    private void loadIfPresent() {
        if (persistencePath == null || !Files.isRegularFile(persistencePath)) {
            return;
        }

        try {
            String raw = Files.readString(
                    persistencePath,
                    StandardCharsets.UTF_8
            );

            if (raw.isBlank()) {
                return;
            }

            Type listType = new TypeToken<List<TaskRecord>>() {}.getType();
            List<TaskRecord> loaded = JSON.fromJson(raw, listType);

            if (loaded != null) {
                for (TaskRecord record : loaded) {
                    if (record != null && record.taskId() != null) {
                        recordsByTask.put(record.taskId(), record);
                    }
                }
            }
        } catch (Exception ignored) {
        }
    }

    private void persistSafely() {
        if (persistencePath == null) {
            return;
        }

        try {
            Path parent = persistencePath.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }

            Path tempFile = Files.createTempFile(
                    parent != null ? parent : Path.of("."),
                    "tasks-",
                    ".tmp"
            );

            try {
                Files.writeString(
                        tempFile,
                        JSON.toJson(recordsByTask.values()),
                        StandardCharsets.UTF_8
                );

                try {
                    Files.move(
                            tempFile,
                            persistencePath,
                            StandardCopyOption.ATOMIC_MOVE,
                            StandardCopyOption.REPLACE_EXISTING
                    );
                } catch (AtomicMoveNotSupportedException e) {
                    Files.move(
                            tempFile,
                            persistencePath,
                            StandardCopyOption.REPLACE_EXISTING
                    );
                }
            } finally {
                Files.deleteIfExists(tempFile);
            }
        } catch (IOException ignored) {
        }
    }
}
