package com.mindsweeper.ingestion;

import com.mindsweeper.ingestion.cluster.HttpPeerClient;
import com.mindsweeper.ingestion.cluster.PeerClient;
import com.mindsweeper.ingestion.storage.BookBundle;
import com.mindsweeper.ingestion.storage.IngestionStore;
import com.mindsweeper.ingestion.worker.TaskRegistry;
import com.mindsweeper.ingestion.worker.WorkerContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class IngestionCoordinatorTest {

    @TempDir
    Path temp;

    private static final BookDownloader.Book SAMPLE_BOOK =
            new BookDownloader.Book(
                    "Title: Distributed Search",
                    "Chapter 1: Replicated Crawlers and Fault Tolerance."
            );

    @Test
    void downloadsReplicatesToPeersAndPreventsDuplicateSourceDownloads()
            throws Exception {

        Path node1Dir = Files.createDirectories(temp.resolve("node1"));
        Path node2Dir = Files.createDirectories(temp.resolve("node2"));

        IngestionStore store1 = new IngestionStore(node1Dir);
        IngestionStore store2 = new IngestionStore(node2Dir);

        AtomicInteger sourceDownloads = new AtomicInteger(0);

        BookDownloader countingDownloader = new BookDownloader() {
            @Override
            public Book download(int id) {
                sourceDownloads.incrementAndGet();
                return SAMPLE_BOOK;
            }
        };

        List<BookBundle> replicatedBundles = new ArrayList<>();

        PeerClient node1Peers = new PeerClient() {
            @Override
            public Optional<BookBundle> fetchFromPeer(int bookId) {
                return Optional.empty();
            }

            @Override
            public int replicateToPeers(BookBundle bundle) {
                try {
                    store2.saveBundle(bundle);
                    replicatedBundles.add(bundle);
                    return 1;
                } catch (IOException e) {
                    return 0;
                }
            }

            @Override
            public List<String> peerUrls() {
                return List.of("http://node2:7001");
            }
        };

        WorkerContext worker1 = new WorkerContext(
                "worker-1",
                "node-1",
                "ingestion",
                true
        );
        TaskRegistry registry1 = new TaskRegistry(worker1);

        IngestionCoordinator coordinator1 = new IngestionCoordinator(
                store1,
                countingDownloader,
                worker1,
                registry1,
                node1Peers
        );

        IngestionOutcome first = coordinator1.ingest("task-100", 1342, 1);

        assertEquals("downloaded", first.status());
        assertEquals(1, first.replicatedPeers());
        assertEquals(1, sourceDownloads.get());
        assertTrue(store1.isComplete(1342));
        assertTrue(store2.isComplete(1342));
        assertTrue(store2.verify(1342).valid());

        Path node3Dir = Files.createDirectories(temp.resolve("node3"));
        IngestionStore store3 = new IngestionStore(node3Dir);

        PeerClient node3Peers = new PeerClient() {
            @Override
            public Optional<BookBundle> fetchFromPeer(int bookId) {
                try {
                    return Optional.of(store2.readBundle(bookId));
                } catch (IOException e) {
                    return Optional.empty();
                }
            }

            @Override
            public int replicateToPeers(BookBundle bundle) {
                return 0;
            }

            @Override
            public List<String> peerUrls() {
                return List.of("http://node2:7001");
            }
        };

        WorkerContext worker3 = new WorkerContext(
                "worker-3",
                "node-3",
                "ingestion",
                true
        );
        TaskRegistry registry3 = new TaskRegistry(worker3);

        IngestionCoordinator coordinator3 = new IngestionCoordinator(
                store3,
                countingDownloader,
                worker3,
                registry3,
                node3Peers
        );

        IngestionOutcome deduplicated = coordinator3.ingest("task-101", 1342, 1);

        assertEquals("already_downloaded", deduplicated.status());
        assertEquals(1, sourceDownloads.get());
        assertTrue(store3.isComplete(1342));
        assertTrue(store3.verify(1342).valid());
    }

    @Test
    void rejectsIngestionWhenRoleIsSwitchedAway() {

        IngestionStore store = new IngestionStore(temp);
        WorkerContext worker = new WorkerContext(
                "worker-1",
                "node-1",
                "indexing",
                true
        );
        TaskRegistry registry = new TaskRegistry(worker);

        IngestionCoordinator coordinator = new IngestionCoordinator(
                store,
                new BookDownloader(),
                worker,
                registry,
                new HttpPeerClient(List.of())
        );

        assertThrows(
                IllegalStateException.class,
                () -> coordinator.ingest("task-200", 1342, 1)
        );
    }
}
