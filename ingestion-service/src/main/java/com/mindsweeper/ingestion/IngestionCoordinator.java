package com.mindsweeper.ingestion;

import com.mindsweeper.ingestion.cluster.PeerClient;
import com.mindsweeper.ingestion.storage.BookBundle;
import com.mindsweeper.ingestion.storage.BookManifest;
import com.mindsweeper.ingestion.storage.IngestionStore;
import com.mindsweeper.ingestion.worker.TaskRegistry;
import com.mindsweeper.ingestion.worker.TaskState;
import com.mindsweeper.ingestion.worker.WorkerContext;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

public class IngestionCoordinator {

    private final IngestionStore store;
    private final BookDownloader downloader;
    private final WorkerContext workerContext;
    private final TaskRegistry taskRegistry;
    private final PeerClient peerClient;

    private final ConcurrentHashMap<Integer, Object> bookLocks =
            new ConcurrentHashMap<>();

    public IngestionCoordinator(
            IngestionStore store,
            BookDownloader downloader,
            WorkerContext workerContext,
            TaskRegistry taskRegistry,
            PeerClient peerClient
    ) {
        this.store = Objects.requireNonNull(store);
        this.downloader = Objects.requireNonNull(downloader);
        this.workerContext = Objects.requireNonNull(workerContext);
        this.taskRegistry = Objects.requireNonNull(taskRegistry);
        this.peerClient = Objects.requireNonNull(peerClient);
    }

    public IngestionOutcome ingest(int bookId)
            throws IOException, InterruptedException {

        String generatedTaskId = "http-ingest-" + bookId + "-" + UUID.randomUUID();
        return ingest(generatedTaskId, bookId, 1);
    }

    public IngestionOutcome ingest(
            String taskId,
            int bookId,
            int attempt
    ) throws IOException, InterruptedException {

        if (bookId <= 0) {
            throw new IllegalArgumentException(
                    "book_id must be a positive 32-bit integer"
            );
        }

        if (!workerContext.isIngestionActive()) {
            throw new IllegalStateException(
                    "Worker role is currently inactive for ingestion"
            );
        }

        String effectiveTaskId = (taskId == null || taskId.isBlank())
                ? "task-" + bookId + "-" + UUID.randomUUID()
                : taskId.strip();

        Object lock = bookLocks.computeIfAbsent(
                bookId,
                key -> new Object()
        );

        synchronized (lock) {

            taskRegistry.tryClaim(effectiveTaskId, bookId, attempt)
                    .orElseThrow(() -> new IllegalStateException(
                            "Book " + bookId + " is already claimed"
                    ));

            try {
                if (store.isComplete(bookId) && store.verify(bookId).valid()) {
                    BookManifest manifest = store.readManifest(bookId);

                    taskRegistry.markCompleted(
                            effectiveTaskId,
                            TaskState.ALREADY_DOWNLOADED,
                            manifest.bodySha256(),
                            "Book already available locally"
                    );

                    return new IngestionOutcome(
                            effectiveTaskId,
                            bookId,
                            "already_downloaded",
                            workerContext.workerId(),
                            workerContext.nodeId(),
                            store.bookDir(bookId).toString(),
                            manifest,
                            0
                    );
                }

                Optional<BookBundle> peerBundle = peerClient.fetchFromPeer(bookId);
                if (peerBundle.isPresent()) {
                    Path savedPath = store.saveBundle(peerBundle.get());
                    BookManifest manifest = peerBundle.get().manifest();

                    taskRegistry.markCompleted(
                            effectiveTaskId,
                            TaskState.ALREADY_DOWNLOADED,
                            manifest.bodySha256(),
                            "Book retrieved from peer replica without duplicate download"
                    );

                    return new IngestionOutcome(
                            effectiveTaskId,
                            bookId,
                            "already_downloaded",
                            workerContext.workerId(),
                            workerContext.nodeId(),
                            savedPath.toString(),
                            manifest,
                            0
                    );
                }

                taskRegistry.markDownloading(effectiveTaskId);

                BookDownloader.Book downloaded = downloader.download(bookId);
                Path directory = store.save(bookId, downloaded);
                BookBundle bundle = store.readBundle(bookId);

                int replicatedPeers = peerClient.replicateToPeers(bundle);

                taskRegistry.markCompleted(
                        effectiveTaskId,
                        TaskState.COMPLETED,
                        bundle.manifest().bodySha256(),
                        "Book downloaded from source and verified"
                );

                return new IngestionOutcome(
                        effectiveTaskId,
                        bookId,
                        "downloaded",
                        workerContext.workerId(),
                        workerContext.nodeId(),
                        directory.toString(),
                        bundle.manifest(),
                        replicatedPeers
                );

            } catch (InterruptedException e) {
                taskRegistry.markFailed(effectiveTaskId, "interrupted");
                throw e;
            } catch (IOException | RuntimeException e) {
                taskRegistry.markFailed(
                        effectiveTaskId,
                        e.getMessage() != null ? e.getMessage() : "ingestion_failed"
                );
                throw e;
            }
        }
    }

    public Path receiveReplica(BookBundle bundle) throws IOException {
        if (bundle == null || bundle.bookId() <= 0) {
            throw new IllegalArgumentException("Invalid book bundle");
        }

        Object lock = bookLocks.computeIfAbsent(
                bundle.bookId(),
                key -> new Object()
        );

        synchronized (lock) {
            Path path = store.saveBundle(bundle);
            String replicaTaskId = "replica-" + bundle.bookId() + "-" + UUID.randomUUID();

            taskRegistry.tryClaim(replicaTaskId, bundle.bookId(), 1);
            taskRegistry.markCompleted(
                    replicaTaskId,
                    TaskState.REPLICATED,
                    bundle.manifest().bodySha256(),
                    "Replica stored and verified from peer crawler"
            );

            return path;
        }
    }

    public IngestionStore store() {
        return store;
    }

    public WorkerContext workerContext() {
        return workerContext;
    }

    public TaskRegistry taskRegistry() {
        return taskRegistry;
    }

    public PeerClient peerClient() {
        return peerClient;
    }
}
