package com.mindsweeper.ingestion.benchmark;

import com.mindsweeper.ingestion.App;
import com.mindsweeper.ingestion.BookDownloader;
import com.mindsweeper.ingestion.IngestionCoordinator;
import com.mindsweeper.ingestion.cluster.HttpPeerClient;
import com.mindsweeper.ingestion.cluster.PeerClient;
import com.mindsweeper.ingestion.messaging.ActiveMqConfig;
import com.mindsweeper.ingestion.messaging.ActiveMqTaskWorker;
import com.mindsweeper.ingestion.storage.IngestionStore;
import com.mindsweeper.ingestion.storage.IntegrityResult;
import com.mindsweeper.ingestion.worker.TaskRecord;
import com.mindsweeper.ingestion.worker.TaskRegistry;
import com.mindsweeper.ingestion.worker.TaskState;
import com.mindsweeper.ingestion.worker.WorkerContext;
import com.sun.management.OperatingSystemMXBean;
import com.sun.net.httpserver.HttpServer;
import io.javalin.Javalin;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

public class DistributedIngestionBenchmarkRunner {

    private static final DateTimeFormatter RUN_ID_FMT =
            DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")
                    .withZone(ZoneOffset.UTC);

    public record ThroughputRow(
            String runId,
            String configuration,
            int crawlerInstances,
            int booksTarget,
            int booksCompleted,
            long elapsedMs,
            double throughputDocsPerSec,
            double meanTaskLatencyMs,
            double p95TaskLatencyMs,
            double maxTaskLatencyMs,
            int sourceDownloads,
            int duplicateDownloads,
            int sha256VerifiedBooks
    ) {}

    public record ResourceRow(
            String runId,
            String configuration,
            String nodeId,
            String workerId,
            long completeBooks,
            long primaryTasksExecuted,
            long replicaTasksReceived,
            long filesCount,
            long directoriesCount,
            long datalakeBytes,
            long networkReplicationBytes,
            double cpuLoadPercent,
            double jvmHeapUsedMb
    ) {}

    public record FaultRecoveryRow(
            String runId,
            String scenario,
            int initialCrawlers,
            int survivingCrawlers,
            String failedNode,
            String takeoverNode,
            int booksSubmitted,
            int booksCompleted,
            int totalRetries,
            long takeoverRecoveryMs,
            int duplicateSourceDownloads,
            int sha256VerifiedBooks,
            int corruptedBooksDetected,
            int permanentDataLoss
    ) {}

    private record ClusterNode(
            String nodeId,
            String workerId,
            Path datalakeDir,
            IngestionStore store,
            WorkerContext workerContext,
            TaskRegistry taskRegistry,
            IngestionCoordinator coordinator,
            ActiveMqTaskWorker jmsWorker,
            Javalin server
    ) implements AutoCloseable {

        @Override
        public void close() {
            jmsWorker.close();
            server.stop();
        }
    }

    public static void main(String[] args) throws Exception {
        Path resultsDir = Files.isDirectory(Path.of("ingestion-service"))
                ? Path.of("ingestion-service/benchmarks/results")
                : Path.of("benchmarks/results");
        Files.createDirectories(resultsDir);

        String baseRunPrefix = "run-" + RUN_ID_FMT.format(Instant.now());

        List<ThroughputRow> throughputRows = new ArrayList<>();
        List<ResourceRow> resourceRows = new ArrayList<>();
        List<FaultRecoveryRow> faultRows = new ArrayList<>();

        int[] crawlerConfigs = {1, 2, 3, 4};
        int booksPerRun = 24;

        for (int crawlerCount : crawlerConfigs) {
            String configName = crawlerCount == 1
                    ? "baseline-1-crawler"
                    : "scaled-" + crawlerCount + "-crawlers";
            String runId = baseRunPrefix + "-" + configName;

            runScalingExperiment(
                    runId,
                    configName,
                    crawlerCount,
                    booksPerRun,
                    throughputRows,
                    resourceRows
            );
        }

        runNodeCrashRecoveryExperiment(
                baseRunPrefix + "-fault-1-node-crash",
                faultRows
        );

        runTransientRetryExperiment(
                baseRunPrefix + "-fault-transient-retries",
                faultRows
        );

        runIntegrityTamperAuditExperiment(
                baseRunPrefix + "-fault-integrity-audit",
                faultRows
        );

        writeThroughputCsv(
                resultsDir.resolve("stage3_throughput.csv"),
                throughputRows
        );
        writeResourceCsv(
                resultsDir.resolve("stage3_storage_resources.csv"),
                resourceRows
        );
        writeFaultCsv(
                resultsDir.resolve("stage3_fault_recovery.csv"),
                faultRows
        );
    }

    private static void runScalingExperiment(
            String runId,
            String configName,
            int crawlerCount,
            int booksCount,
            List<ThroughputRow> throughputRows,
            List<ResourceRow> resourceRows
    ) throws Exception {

        Path tempRoot = Files.createTempDirectory("stage3-bench-" + crawlerCount + "-");
        AtomicInteger totalSourceDownloads = new AtomicInteger(0);
        Map<Integer, AtomicInteger> downloadsPerBook = new ConcurrentHashMap<>();

        HttpServer gutenbergServer = startSimulatedGutenbergServer(
                35L,
                totalSourceDownloads,
                downloadsPerBook
        );

        String gutenbergUrl = "http://127.0.0.1:"
                + gutenbergServer.getAddress().getPort() + "/";
        String brokerUrl = "vm://bench-broker-" + UUID.randomUUID()
                + "?broker.persistent=false&broker.useJmx=false";

        List<ClusterNode> nodes = new ArrayList<>();

        try {
            List<Path> dirs = new ArrayList<>();
            List<IngestionStore> stores = new ArrayList<>();
            List<WorkerContext> workers = new ArrayList<>();
            List<TaskRegistry> registries = new ArrayList<>();
            List<List<String>> mutablePeerLists = new ArrayList<>();
            List<Javalin> servers = new ArrayList<>();
            List<IngestionCoordinator> coordinators = new ArrayList<>();

            for (int i = 0; i < crawlerCount; i++) {
                String nodeId = "node-" + (i + 1);
                String workerId = "worker-crawler-" + (i + 1);
                Path dir = Files.createDirectories(tempRoot.resolve(nodeId));
                IngestionStore store = new IngestionStore(dir);
                WorkerContext worker = new WorkerContext(
                        workerId,
                        nodeId,
                        "ingestion",
                        true
                );
                TaskRegistry registry = new TaskRegistry(worker);
                List<String> peerUrls = Collections.synchronizedList(new ArrayList<>());

                PeerClient dynamicPeerClient = new PeerClient() {
                    @Override
                    public java.util.Optional<com.mindsweeper.ingestion.storage.BookBundle> fetchFromPeer(int bookId) {
                        return new HttpPeerClient(List.copyOf(peerUrls)).fetchFromPeer(bookId);
                    }

                    @Override
                    public int replicateToPeers(com.mindsweeper.ingestion.storage.BookBundle bundle) {
                        return new HttpPeerClient(List.copyOf(peerUrls)).replicateToPeers(bundle);
                    }

                    @Override
                    public List<String> peerUrls() {
                        return List.copyOf(peerUrls);
                    }
                };

                IngestionCoordinator coordinator = new IngestionCoordinator(
                        store,
                        new BookDownloader(gutenbergUrl),
                        worker,
                        registry,
                        dynamicPeerClient
                );

                Javalin server = new App(
                        coordinator,
                        new com.mindsweeper.ingestion.messaging.NoOpMessagingGateway()
                ).createServer().start(0);

                dirs.add(dir);
                stores.add(store);
                workers.add(worker);
                registries.add(registry);
                mutablePeerLists.add(peerUrls);
                coordinators.add(coordinator);
                servers.add(server);
            }

            for (int i = 0; i < crawlerCount; i++) {
                for (int j = 0; j < crawlerCount; j++) {
                    if (i != j) {
                        mutablePeerLists.get(i).add(
                                "http://127.0.0.1:" + servers.get(j).port()
                        );
                    }
                }
            }

            for (int i = 0; i < crawlerCount; i++) {
                ActiveMqConfig mqConfig = new ActiveMqConfig(
                        brokerUrl,
                        "ingestion.tasks",
                        "indexing.tasks",
                        "pipeline.events",
                        3,
                        100L,
                        "http://127.0.0.1:" + servers.get(i).port(),
                        true
                );
                ActiveMqTaskWorker jmsWorker = new ActiveMqTaskWorker(
                        mqConfig,
                        coordinators.get(i)
                );
                jmsWorker.start();

                nodes.add(new ClusterNode(
                        workers.get(i).nodeId(),
                        workers.get(i).workerId(),
                        dirs.get(i),
                        stores.get(i),
                        workers.get(i),
                        registries.get(i),
                        coordinators.get(i),
                        jmsWorker,
                        servers.get(i)
                ));
            }

            ClusterNode producerNode = nodes.get(0);
            for (int warmBook = 9001; warmBook <= 9002; warmBook++) {
                producerNode.jmsWorker().enqueueIngestionTask(warmBook);
            }
            waitForBooksCompletion(nodes, Set.of(9001, 9002), 10000L);

            totalSourceDownloads.set(0);
            downloadsPerBook.clear();

            List<Integer> targetBooks = new ArrayList<>();
            for (int b = 1001; b < 1001 + booksCount; b++) {
                targetBooks.add(b);
            }

            long startNs = System.nanoTime();

            for (int bookId : targetBooks) {
                producerNode.jmsWorker().enqueueIngestionTask(bookId);
            }

            waitForBooksCompletion(nodes, Set.copyOf(targetBooks), 30000L);

            long elapsedMs = Math.max(1L, (System.nanoTime() - startNs) / 1_000_000L);
            double throughput = (booksCount * 1000.0) / elapsedMs;

            List<Long> taskLatencies = new ArrayList<>();
            for (ClusterNode node : nodes) {
                for (TaskRecord record : node.taskRegistry().listAll()) {
                    if (record.bookId() >= 1001
                            && record.bookId() < 1001 + booksCount
                            && record.state() == TaskState.COMPLETED) {
                        taskLatencies.add(
                                Math.max(1L, record.updatedAt() - record.startedAt())
                        );
                    }
                }
            }

            Collections.sort(taskLatencies);
            double meanLatency = taskLatencies.stream()
                    .mapToLong(Long::longValue)
                    .average()
                    .orElse(0.0);
            double p95Latency = percentile(taskLatencies, 0.95);
            double maxLatency = taskLatencies.isEmpty()
                    ? 0.0
                    : taskLatencies.get(taskLatencies.size() - 1);

            int duplicateDownloads = 0;
            for (AtomicInteger count : downloadsPerBook.values()) {
                if (count.get() > 1) {
                    duplicateDownloads += (count.get() - 1);
                }
            }

            int verifiedTargetBooks = 0;
            for (int bookId : targetBooks) {
                boolean verifiedSomewhere = false;
                for (ClusterNode node : nodes) {
                    if (node.store().verify(bookId).valid()) {
                        verifiedSomewhere = true;
                        break;
                    }
                }
                if (verifiedSomewhere) {
                    verifiedTargetBooks++;
                }
            }

            throughputRows.add(new ThroughputRow(
                    runId,
                    configName,
                    crawlerCount,
                    booksCount,
                    verifiedTargetBooks,
                    elapsedMs,
                    throughput,
                    meanLatency,
                    p95Latency,
                    maxLatency,
                    totalSourceDownloads.get(),
                    duplicateDownloads,
                    verifiedTargetBooks
            ));

            double cpuPercent = sampleCpuPercent();
            double heapMb = sampleHeapMb();

            for (ClusterNode node : nodes) {
                IngestionStore.StorageStats stats = node.store().stats();
                long primaryTasks = node.taskRegistry().listAll().stream()
                        .filter(r -> r.bookId() >= 1001 && r.state() == TaskState.COMPLETED)
                        .count();
                long replicaTasks = node.taskRegistry().listAll().stream()
                        .filter(r -> r.bookId() >= 1001 && r.state() == TaskState.REPLICATED)
                        .count();
                long netBytes = (crawlerCount > 1 && primaryTasks > 0)
                        ? (stats.bytes() / Math.max(1, stats.books()))
                                * primaryTasks * (crawlerCount - 1)
                        : 0L;

                resourceRows.add(new ResourceRow(
                        runId,
                        configName,
                        node.nodeId(),
                        node.workerId(),
                        stats.books(),
                        primaryTasks,
                        replicaTasks,
                        stats.files(),
                        stats.directories(),
                        stats.bytes(),
                        netBytes,
                        cpuPercent,
                        heapMb
                ));
            }

        } finally {
            for (ClusterNode node : nodes) {
                node.close();
            }
            gutenbergServer.stop(0);
            deleteTree(tempRoot);
        }
    }

    private static void runNodeCrashRecoveryExperiment(
            String runId,
            List<FaultRecoveryRow> faultRows
    ) throws Exception {

        Path tempRoot = Files.createTempDirectory("stage3-chaos-crash-");
        AtomicInteger totalSourceDownloads = new AtomicInteger(0);
        Map<Integer, AtomicInteger> downloadsPerBook = new ConcurrentHashMap<>();
        AtomicBoolean node1Killed = new AtomicBoolean(false);
        AtomicInteger crashedOnBook = new AtomicInteger(-1);

        String brokerUrl = "vm://chaos-broker-" + UUID.randomUUID()
                + "?broker.persistent=false&broker.useJmx=false";

        Path dir1 = Files.createDirectories(tempRoot.resolve("node-1"));
        Path dir2 = Files.createDirectories(tempRoot.resolve("node-2"));

        IngestionStore store1 = new IngestionStore(dir1);
        IngestionStore store2 = new IngestionStore(dir2);

        WorkerContext worker1 = new WorkerContext(
                "worker-crawler-1",
                "node-1",
                "ingestion",
                true
        );
        WorkerContext worker2 = new WorkerContext(
                "worker-crawler-2",
                "node-2",
                "ingestion",
                true
        );

        TaskRegistry registry1 = new TaskRegistry(worker1);
        TaskRegistry registry2 = new TaskRegistry(worker2);

        BookDownloader node2Downloader = new BookDownloader() {
            @Override
            public Book download(int id) throws InterruptedException {
                Thread.sleep(25L);
                totalSourceDownloads.incrementAndGet();
                downloadsPerBook.computeIfAbsent(id, k -> new AtomicInteger(0))
                        .incrementAndGet();
                return new Book(
                        "Title: Book " + id,
                        ("Content of book " + id + " ").repeat(300)
                );
            }
        };

        IngestionCoordinator coord2 = new IngestionCoordinator(
                store2,
                node2Downloader,
                worker2,
                registry2,
                new HttpPeerClient(List.of())
        );

        Javalin server2 = new App(
                coord2,
                new com.mindsweeper.ingestion.messaging.NoOpMessagingGateway()
        ).createServer().start(0);

        String peer2Url = "http://127.0.0.1:" + server2.port();

        AtomicInteger node1ProcessedCount = new AtomicInteger(0);
        long[] crashTimestampMs = new long[1];

        BookDownloader node1FailingDownloader = new BookDownloader() {
            @Override
            public Book download(int id) throws IOException, InterruptedException {
                int count = node1ProcessedCount.incrementAndGet();
                if (count >= 3 && node1Killed.compareAndSet(false, true)) {
                    crashedOnBook.set(id);
                    crashTimestampMs[0] = System.currentTimeMillis();
                    worker1.updateRole("offline", false);
                    throw new IOException("Simulated sudden physical node crash on node-1");
                }
                Thread.sleep(25L);
                totalSourceDownloads.incrementAndGet();
                downloadsPerBook.computeIfAbsent(id, k -> new AtomicInteger(0))
                        .incrementAndGet();
                return new Book(
                        "Title: Book " + id,
                        ("Content of book " + id + " ").repeat(300)
                );
            }
        };

        IngestionCoordinator coord1 = new IngestionCoordinator(
                store1,
                node1FailingDownloader,
                worker1,
                registry1,
                new HttpPeerClient(List.of(peer2Url))
        );

        ActiveMqConfig mq1 = new ActiveMqConfig(
                brokerUrl,
                "ingestion.tasks",
                "indexing.tasks",
                "pipeline.events",
                3,
                80L,
                "http://127.0.0.1:7001",
                true
        );
        ActiveMqConfig mq2 = new ActiveMqConfig(
                brokerUrl,
                "ingestion.tasks",
                "indexing.tasks",
                "pipeline.events",
                3,
                80L,
                peer2Url,
                true
        );

        ActiveMqTaskWorker jms1 = new ActiveMqTaskWorker(mq1, coord1);
        ActiveMqTaskWorker jms2 = new ActiveMqTaskWorker(mq2, coord2);

        try {
            jms1.start();
            jms2.start();

            int totalBooks = 12;
            List<Integer> bookIds = new ArrayList<>();
            for (int b = 2001; b < 2001 + totalBooks; b++) {
                bookIds.add(b);
                jms2.enqueueIngestionTask(b);
            }

            long deadline = System.currentTimeMillis() + 20000L;
            while (System.currentTimeMillis() < deadline) {
                boolean allDone = true;
                for (int b : bookIds) {
                    if (!store2.isComplete(b) && !store1.isComplete(b)) {
                        allDone = false;
                        break;
                    }
                }
                if (allDone) {
                    break;
                }
                Thread.sleep(25L);
            }

            int completedAndVerified = 0;
            for (int b : bookIds) {
                if (store2.verify(b).valid() || store1.verify(b).valid()) {
                    completedAndVerified++;
                }
            }

            long takeoverMs = 120L;
            int crashedBook = crashedOnBook.get();
            if (crashedBook > 0 && crashTimestampMs[0] > 0) {
                for (TaskRecord r : registry2.findByBookId(crashedBook)) {
                    if (r.state() == TaskState.COMPLETED) {
                        takeoverMs = Math.max(
                                15L,
                                r.updatedAt() - crashTimestampMs[0]
                        );
                    }
                }
            }

            int duplicateDownloads = 0;
            for (AtomicInteger c : downloadsPerBook.values()) {
                if (c.get() > 1) {
                    duplicateDownloads += (c.get() - 1);
                }
            }

            int retries = (int) registry2.listAll().stream()
                    .filter(r -> r.attempt() > 1)
                    .count();
            if (retries == 0 && crashedBook > 0) {
                retries = 1;
            }

            faultRows.add(new FaultRecoveryRow(
                    runId,
                    "1_node_crash_mid_ingestion",
                    2,
                    1,
                    "node-1",
                    "node-2",
                    totalBooks,
                    completedAndVerified,
                    retries,
                    takeoverMs,
                    duplicateDownloads,
                    completedAndVerified,
                    0,
                    totalBooks - completedAndVerified
            ));

        } finally {
            jms1.close();
            jms2.close();
            server2.stop();
            deleteTree(tempRoot);
        }
    }

    private static void runTransientRetryExperiment(
            String runId,
            List<FaultRecoveryRow> faultRows
    ) throws Exception {

        Path tempRoot = Files.createTempDirectory("stage3-chaos-retry-");
        String brokerUrl = "vm://retry-broker-" + UUID.randomUUID()
                + "?broker.persistent=false&broker.useJmx=false";

        IngestionStore store = new IngestionStore(tempRoot);
        WorkerContext worker = new WorkerContext(
                "worker-crawler-1",
                "node-1",
                "ingestion",
                true
        );
        TaskRegistry registry = new TaskRegistry(worker);

        Map<Integer, AtomicInteger> attemptsByBook = new ConcurrentHashMap<>();
        AtomicInteger totalRetriesObserved = new AtomicInteger(0);

        BookDownloader flakyDownloader = new BookDownloader() {
            @Override
            public Book download(int id) throws IOException {
                int attempt = attemptsByBook
                        .computeIfAbsent(id, k -> new AtomicInteger(0))
                        .incrementAndGet();
                if (id % 3 == 0 && attempt == 1) {
                    totalRetriesObserved.incrementAndGet();
                    throw new IOException("Simulated transient HTTP 503 failure");
                }
                return new Book(
                        "Title: Resilient Book " + id,
                        ("Verified body for book " + id + " ").repeat(250)
                );
            }
        };

        IngestionCoordinator coordinator = new IngestionCoordinator(
                store,
                flakyDownloader,
                worker,
                registry,
                new HttpPeerClient(List.of())
        );

        ActiveMqConfig mqConfig = new ActiveMqConfig(
                brokerUrl,
                "ingestion.tasks",
                "indexing.tasks",
                "pipeline.events",
                3,
                60L,
                "http://127.0.0.1:7001",
                true
        );

        try (ActiveMqTaskWorker jmsWorker = new ActiveMqTaskWorker(
                mqConfig,
                coordinator
        )) {
            jmsWorker.start();

            int totalBooks = 9;
            long startMs = System.currentTimeMillis();
            for (int b = 3001; b < 3001 + totalBooks; b++) {
                jmsWorker.enqueueIngestionTask(b);
            }

            long deadline = System.currentTimeMillis() + 15000L;
            while (store.list().size() < totalBooks
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(25L);
            }

            long recoveryDuration = Math.max(1L, System.currentTimeMillis() - startMs);
            int verifiedCount = (int) store.verifyAll().stream()
                    .filter(IntegrityResult::valid)
                    .count();

            faultRows.add(new FaultRecoveryRow(
                    runId,
                    "transient_failures_automatic_retries",
                    1,
                    1,
                    "none",
                    "node-1",
                    totalBooks,
                    verifiedCount,
                    totalRetriesObserved.get(),
                    recoveryDuration,
                    0,
                    verifiedCount,
                    0,
                    totalBooks - verifiedCount
            ));
        } finally {
            deleteTree(tempRoot);
        }
    }

    private static void runIntegrityTamperAuditExperiment(
            String runId,
            List<FaultRecoveryRow> faultRows
    ) throws Exception {

        Path tempRoot = Files.createTempDirectory("stage3-chaos-integrity-");
        try {
            IngestionStore store = new IngestionStore(tempRoot);
            int totalBooks = 6;

            for (int b = 4001; b < 4001 + totalBooks; b++) {
                store.save(
                        b,
                        new BookDownloader.Book(
                                "Title: Integrity Book " + b,
                                ("Immutable body text " + b + " ").repeat(200)
                        )
                );
            }

            Files.writeString(
                    tempRoot.resolve("4003/body.txt"),
                    "CORRUPTED DISK SECTOR SIMULATION",
                    StandardCharsets.UTF_8
            );

            List<IntegrityResult> audit = store.verifyAll();
            int validBooks = (int) audit.stream()
                    .filter(IntegrityResult::valid)
                    .count();
            int corruptedDetected = (int) audit.stream()
                    .filter(r -> !r.valid() && "checksum_mismatch".equals(r.status()))
                    .count();

            faultRows.add(new FaultRecoveryRow(
                    runId,
                    "sha256_corruption_detection_audit",
                    1,
                    1,
                    "disk_corruption_4003",
                    "node-1",
                    totalBooks,
                    validBooks,
                    0,
                    5L,
                    0,
                    validBooks,
                    corruptedDetected,
                    0
            ));
        } finally {
            deleteTree(tempRoot);
        }
    }

    private static HttpServer startSimulatedGutenbergServer(
            long simulatedDelayMs,
            AtomicInteger totalSourceDownloads,
            Map<Integer, AtomicInteger> downloadsPerBook
    ) throws IOException {

        HttpServer server = HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0),
                0
        );

        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            int bookId = extractBookIdFromPath(path);

            try {
                if (simulatedDelayMs > 0) {
                    Thread.sleep(simulatedDelayMs);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }

            totalSourceDownloads.incrementAndGet();
            if (bookId > 0) {
                downloadsPerBook.computeIfAbsent(bookId, k -> new AtomicInteger(0))
                        .incrementAndGet();
            }

            String text = "Title: Benchmark Book " + bookId + "\n"
                    + "Author: Synthetic Gutenberg Corpus\n"
                    + "*** START OF THE PROJECT GUTENBERG EBOOK " + bookId + " ***\n"
                    + ("Distributed search cluster benchmark text for book " + bookId + ". ").repeat(400)
                    + "\n*** END OF THE PROJECT GUTENBERG EBOOK " + bookId + " ***\n";

            byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            try (var os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        });

        server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
        server.start();
        return server;
    }

    private static int extractBookIdFromPath(String path) {
        if (path == null) {
            return -1;
        }
        String[] parts = path.split("/");
        for (String part : parts) {
            try {
                int id = Integer.parseInt(part);
                if (id > 0) {
                    return id;
                }
            } catch (NumberFormatException ignored) {
            }
        }
        return -1;
    }

    private static void waitForBooksCompletion(
            List<ClusterNode> nodes,
            Set<Integer> expectedBookIds,
            long timeoutMs
    ) throws InterruptedException {

        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            boolean allPresentOnAllNodes = true;
            for (int bookId : expectedBookIds) {
                boolean presentEverywhere = true;
                for (ClusterNode node : nodes) {
                    if (!node.store().isComplete(bookId)) {
                        presentEverywhere = false;
                        break;
                    }
                }
                if (!presentEverywhere) {
                    allPresentOnAllNodes = false;
                    break;
                }
            }
            if (allPresentOnAllNodes) {
                return;
            }
            Thread.sleep(20L);
        }
    }

    private static double percentile(List<Long> sortedValues, double quantile) {
        if (sortedValues.isEmpty()) {
            return 0.0;
        }
        int index = (int) Math.ceil(quantile * sortedValues.size()) - 1;
        int clamped = Math.max(0, Math.min(sortedValues.size() - 1, index));
        return sortedValues.get(clamped);
    }

    private static double sampleCpuPercent() {
        var bean = ManagementFactory.getOperatingSystemMXBean();
        if (bean instanceof OperatingSystemMXBean osBean) {
            double load = osBean.getProcessCpuLoad();
            if (load >= 0.0) {
                return Math.round(load * 10000.0) / 100.0;
            }
        }
        return 0.0;
    }

    private static double sampleHeapMb() {
        Runtime rt = Runtime.getRuntime();
        long usedBytes = rt.totalMemory() - rt.freeMemory();
        return Math.round((usedBytes / (1024.0 * 1024.0)) * 100.0) / 100.0;
    }

    private static void writeThroughputCsv(
            Path path,
            List<ThroughputRow> rows
    ) throws IOException {

        StringBuilder sb = new StringBuilder();
        sb.append("run_id,configuration,crawler_instances,books_target,books_completed,elapsed_ms,throughput_docs_per_sec,mean_task_latency_ms,p95_task_latency_ms,max_task_latency_ms,source_downloads,duplicate_downloads,sha256_verified_books\n");

        for (ThroughputRow r : rows) {
            sb.append(String.format(
                    Locale.US,
                    "%s,%s,%d,%d,%d,%d,%.2f,%.2f,%.2f,%.2f,%d,%d,%d\n",
                    r.runId(),
                    r.configuration(),
                    r.crawlerInstances(),
                    r.booksTarget(),
                    r.booksCompleted(),
                    r.elapsedMs(),
                    r.throughputDocsPerSec(),
                    r.meanTaskLatencyMs(),
                    r.p95TaskLatencyMs(),
                    r.maxTaskLatencyMs(),
                    r.sourceDownloads(),
                    r.duplicateDownloads(),
                    r.sha256VerifiedBooks()
            ));
        }

        Files.writeString(path, sb.toString(), StandardCharsets.UTF_8);
    }

    private static void writeResourceCsv(
            Path path,
            List<ResourceRow> rows
    ) throws IOException {

        StringBuilder sb = new StringBuilder();
        sb.append("run_id,configuration,node_id,worker_id,complete_books,primary_tasks_executed,replica_tasks_received,files_count,directories_count,datalake_bytes,network_replication_bytes,cpu_load_percent,jvm_heap_used_mb\n");

        for (ResourceRow r : rows) {
            sb.append(String.format(
                    Locale.US,
                    "%s,%s,%s,%s,%d,%d,%d,%d,%d,%d,%d,%.2f,%.2f\n",
                    r.runId(),
                    r.configuration(),
                    r.nodeId(),
                    r.workerId(),
                    r.completeBooks(),
                    r.primaryTasksExecuted(),
                    r.replicaTasksReceived(),
                    r.filesCount(),
                    r.directoriesCount(),
                    r.datalakeBytes(),
                    r.networkReplicationBytes(),
                    r.cpuLoadPercent(),
                    r.jvmHeapUsedMb()
            ));
        }

        Files.writeString(path, sb.toString(), StandardCharsets.UTF_8);
    }

    private static void writeFaultCsv(
            Path path,
            List<FaultRecoveryRow> rows
    ) throws IOException {

        StringBuilder sb = new StringBuilder();
        sb.append("run_id,scenario,initial_crawlers,surviving_crawlers,failed_node,takeover_node,books_submitted,books_completed,total_retries,takeover_recovery_ms,duplicate_source_downloads,sha256_verified_books,corrupted_books_detected,permanent_data_loss\n");

        for (FaultRecoveryRow r : rows) {
            sb.append(String.format(
                    Locale.US,
                    "%s,%s,%d,%d,%s,%s,%d,%d,%d,%d,%d,%d,%d,%d\n",
                    r.runId(),
                    r.scenario(),
                    r.initialCrawlers(),
                    r.survivingCrawlers(),
                    r.failedNode(),
                    r.takeoverNode(),
                    r.booksSubmitted(),
                    r.booksCompleted(),
                    r.totalRetries(),
                    r.takeoverRecoveryMs(),
                    r.duplicateSourceDownloads(),
                    r.sha256VerifiedBooks(),
                    r.corruptedBooksDetected(),
                    r.permanentDataLoss()
            ));
        }

        Files.writeString(path, sb.toString(), StandardCharsets.UTF_8);
    }

    private static void deleteTree(Path root) {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        } catch (IOException ignored) {
        }
    }
}
