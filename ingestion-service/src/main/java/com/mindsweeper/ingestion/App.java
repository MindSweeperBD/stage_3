package com.mindsweeper.ingestion;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.mindsweeper.ingestion.cluster.ConsulConfig;
import com.mindsweeper.ingestion.cluster.ConsulRegistrar;
import com.mindsweeper.ingestion.cluster.HttpPeerClient;
import com.mindsweeper.ingestion.cluster.NoOpServiceRegistry;
import com.mindsweeper.ingestion.cluster.PeerClient;
import com.mindsweeper.ingestion.cluster.ServiceRegistry;
import com.mindsweeper.ingestion.messaging.ActiveMqConfig;
import com.mindsweeper.ingestion.messaging.ActiveMqTaskWorker;
import com.mindsweeper.ingestion.messaging.MessagingGateway;
import com.mindsweeper.ingestion.messaging.NoOpMessagingGateway;
import com.mindsweeper.ingestion.messaging.PipelineEventMessage;
import com.mindsweeper.ingestion.storage.BookBundle;
import com.mindsweeper.ingestion.storage.IngestionStore;
import com.mindsweeper.ingestion.storage.IntegrityResult;
import com.mindsweeper.ingestion.worker.TaskRecord;
import com.mindsweeper.ingestion.worker.TaskRegistry;
import com.mindsweeper.ingestion.worker.WorkerContext;
import io.javalin.Javalin;
import io.javalin.http.Context;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class App {

    private static final Gson JSON = new Gson();

    private final IngestionCoordinator coordinator;
    private final MessagingGateway messagingGateway;
    private final ServiceRegistry serviceRegistry;
    private final boolean activemqRequired;

    public App(IngestionStore store, BookDownloader downloader) {
        this(
                createDefaultCoordinator(store, downloader),
                new NoOpMessagingGateway(),
                new NoOpServiceRegistry(),
                false
        );
    }

    public App(
            IngestionCoordinator coordinator,
            MessagingGateway messagingGateway
    ) {
        this(coordinator, messagingGateway, new NoOpServiceRegistry(), false);
    }

    public App(
            IngestionCoordinator coordinator,
            MessagingGateway messagingGateway,
            boolean activemqRequired
    ) {
        this(
                coordinator,
                messagingGateway,
                new NoOpServiceRegistry(),
                activemqRequired
        );
    }

    public App(
            IngestionCoordinator coordinator,
            MessagingGateway messagingGateway,
            ServiceRegistry serviceRegistry,
            boolean activemqRequired
    ) {
        this.coordinator = Objects.requireNonNull(coordinator);
        this.messagingGateway = Objects.requireNonNull(messagingGateway);
        this.serviceRegistry = Objects.requireNonNull(serviceRegistry);
        this.activemqRequired = activemqRequired;
    }

    private static IngestionCoordinator createDefaultCoordinator(
            IngestionStore store,
            BookDownloader downloader
    ) {
        WorkerContext workerContext = WorkerContext.fromEnvironment();
        TaskRegistry taskRegistry = new TaskRegistry(workerContext);
        PeerClient peerClient = new HttpPeerClient(List.of());
        return new IngestionCoordinator(
                store,
                downloader,
                workerContext,
                taskRegistry,
                peerClient
        );
    }

    public Javalin createServer() {

        Javalin app = Javalin.create(config ->
                config.http.defaultContentType = "application/json"
        );

        IngestionStore store = coordinator.store();
        WorkerContext workerContext = coordinator.workerContext();
        TaskRegistry taskRegistry = coordinator.taskRegistry();

        app.get("/status", ctx ->
                json(ctx, 200, Map.of(
                        "service", "ingestion",
                        "status", "running",
                        "worker_id", workerContext.workerId(),
                        "node_id", workerContext.nodeId(),
                        "role", workerContext.currentRole(),
                        "ingestion_active", workerContext.isIngestionActive()
                ))
        );

        app.get("/health", ctx ->
                json(ctx, 200, Map.of(
                        "service", "ingestion",
                        "status", "UP",
                        "worker_id", workerContext.workerId(),
                        "node_id", workerContext.nodeId(),
                        "role", workerContext.currentRole(),
                        "ingestion_active", workerContext.isIngestionActive(),
                        "activemq_connected", messagingGateway.isConnected(),
                        "activemq_consuming", messagingGateway.isConsuming(),
                        "consul_registered", serviceRegistry.isRegistered()
                ))
        );

        app.get("/ready", ctx -> {
            boolean roleReady = workerContext.isIngestionActive();
            boolean storageReady = isStorageWritable(store);
            boolean brokerReady = !activemqRequired
                    || messagingGateway.isConnected();

            boolean ready = roleReady && storageReady && brokerReady;

            json(ctx, ready ? 200 : 503, Map.of(
                    "service", "ingestion",
                    "status", ready ? "READY" : "NOT_READY",
                    "ready", ready,
                    "worker_id", workerContext.workerId(),
                    "node_id", workerContext.nodeId(),
                    "role_active", roleReady,
                    "storage_writable", storageReady,
                    "broker_connected", brokerReady
            ));
        });

        app.get("/ingest/list", ctx -> {
            var ids = store.list();

            json(ctx, 200, Map.of(
                    "count", ids.size(),
                    "books", ids,
                    "worker_id", workerContext.workerId(),
                    "node_id", workerContext.nodeId()
            ));
        });

        app.get("/ingest/stats", ctx ->
                json(ctx, 200, store.stats())
        );

        app.get("/ingest/status/{book_id}", ctx -> {

            int id = parseId(ctx.pathParam("book_id"));
            boolean complete = store.isComplete(id);

            String status = complete
                    ? "available"
                    : "not_available";

            json(ctx, 200, Map.of(
                    "book_id", id,
                    "status", status,
                    "worker_id", workerContext.workerId(),
                    "node_id", workerContext.nodeId()
            ));
        });

        app.get("/ingest/verify/{book_id}", ctx -> {
            int id = parseId(ctx.pathParam("book_id"));
            IntegrityResult result = store.verify(id);
            json(ctx, 200, result);
        });

        app.get("/ingest/verify", ctx -> {
            List<IntegrityResult> results = store.verifyAll();
            long validCount = results.stream()
                    .filter(IntegrityResult::valid)
                    .count();
            long invalidCount = results.size() - validCount;

            json(ctx, 200, Map.of(
                    "worker_id", workerContext.workerId(),
                    "node_id", workerContext.nodeId(),
                    "total", results.size(),
                    "valid_count", validCount,
                    "invalid_count", invalidCount,
                    "all_valid", invalidCount == 0,
                    "results", results
            ));
        });

        app.get("/ingest/books/{book_id}/bundle", ctx -> {
            int id = parseId(ctx.pathParam("book_id"));
            try {
                BookBundle bundle = store.readBundle(id);
                json(ctx, 200, bundle);
            } catch (NoSuchFileException e) {
                json(ctx, 404, Map.of(
                        "error", "book_not_found",
                        "book_id", id
                ));
            }
        });

        app.put("/ingest/books/{book_id}/replica", ctx -> {
            int id = parseId(ctx.pathParam("book_id"));
            BookBundle bundle = JSON.fromJson(ctx.body(), BookBundle.class);

            if (bundle == null || bundle.bookId() != id) {
                throw new IllegalArgumentException(
                        "Bundle bookId does not match path book_id"
                );
            }

            try {
                Path path = coordinator.receiveReplica(bundle);
                json(ctx, 200, Map.of(
                        "book_id", id,
                        "status", "replicated",
                        "worker_id", workerContext.workerId(),
                        "node_id", workerContext.nodeId(),
                        "path", path.toString(),
                        "body_sha256", bundle.manifest().bodySha256()
                ));
            } catch (IOException e) {
                json(ctx, 422, Map.of(
                        "error", "invalid_replica",
                        "message", e.getMessage()
                ));
            }
        });

        app.post("/ingest/queue/{book_id}", ctx -> {
            int id = parseId(ctx.pathParam("book_id"));
            String taskId = messagingGateway.enqueueIngestionTask(id);

            json(ctx, 202, Map.of(
                    "book_id", id,
                    "task_id", taskId,
                    "status", "queued",
                    "worker_id", workerContext.workerId(),
                    "node_id", workerContext.nodeId()
            ));
        });

        app.post("/ingest/{book_id}", ctx -> {

            int id = parseId(ctx.pathParam("book_id"));

            if (!workerContext.isIngestionActive()) {
                json(ctx, 503, Map.of(
                        "error", "role_inactive",
                        "message", "Worker ingestion role is not active",
                        "worker_id", workerContext.workerId(),
                        "node_id", workerContext.nodeId()
                ));
                return;
            }

            try {
                IngestionOutcome outcome = coordinator.ingest(id);

                PipelineEventMessage completedEvent = new PipelineEventMessage(
                        outcome.taskId(),
                        outcome.bookId(),
                        "INGESTION",
                        "INGESTED",
                        outcome.workerId(),
                        outcome.nodeId(),
                        1,
                        outcome.manifest().headerSha256(),
                        outcome.manifest().bodySha256(),
                        "/ingest/books/" + id + "/bundle",
                        outcome.status(),
                        System.currentTimeMillis()
                );

                messagingGateway.publishPipelineEvent(completedEvent);

                json(ctx, 200, Map.of(
                        "book_id", id,
                        "task_id", outcome.taskId(),
                        "status", outcome.status(),
                        "worker_id", outcome.workerId(),
                        "node_id", outcome.nodeId(),
                        "path", outcome.path(),
                        "body_sha256", outcome.manifest().bodySha256(),
                        "replicated_peers", outcome.replicatedPeers()
                ));

            } catch (InterruptedException e) {

                Thread.currentThread().interrupt();

                json(ctx, 503, Map.of(
                        "error", "interrupted"
                ));

            } catch (IOException e) {

                json(ctx, 502, Map.of(
                        "error", "ingestion_failed",
                        "message", e.getMessage()
                ));
            }
        });

        app.get("/worker/info", ctx ->
                json(ctx, 200, workerContext.info())
        );

        app.post("/worker/role", ctx -> {
            JsonObject body = JsonParser.parseString(ctx.body())
                    .getAsJsonObject();

            String newRole = body.has("role") && !body.get("role").isJsonNull()
                    ? body.get("role").getAsString()
                    : workerContext.currentRole();

            boolean newEnabled = !body.has("enabled")
                    || body.get("enabled").isJsonNull()
                    || body.get("enabled").getAsBoolean();

            WorkerContext.WorkerInfo updated = workerContext.updateRole(
                    newRole,
                    newEnabled
            );

            json(ctx, 200, updated);
        });

        app.get("/worker/tasks", ctx -> {
            List<TaskRecord> tasks = taskRegistry.listAll();
            json(ctx, 200, Map.of(
                    "worker_id", workerContext.workerId(),
                    "node_id", workerContext.nodeId(),
                    "count", tasks.size(),
                    "tasks", tasks
            ));
        });

        app.exception(IllegalArgumentException.class,
                (e, ctx) -> json(ctx, 400, Map.of(
                        "error", "invalid_book_id",
                        "message", e.getMessage()
                ))
        );

        app.exception(Exception.class, (e, ctx) -> {
            e.printStackTrace();

            json(ctx, 500, Map.of(
                    "error", "internal_error"
            ));
        });

        return app;
    }

    private static boolean isStorageWritable(IngestionStore store) {
        try {
            Path rootDir = store.bookDir(1).getParent();
            if (rootDir != null) {
                Files.createDirectories(rootDir);
                return Files.isDirectory(rootDir) && Files.isWritable(rootDir);
            }
            return false;
        } catch (IOException e) {
            return false;
        }
    }

    private static void json(
            Context ctx,
            int status,
            Object value
    ) {

        ctx.status(status)
                .contentType("application/json")
                .result(JSON.toJson(value));
    }

    private static int parseId(String value) {

        try {

            int id = Integer.parseInt(value);

            if (id > 0) {
                return id;
            }

        } catch (NumberFormatException ignored) {
        }

        throw new IllegalArgumentException(
                "book_id must be a positive 32-bit integer"
        );
    }

    public static void main(String[] args) {

        int port = Integer.parseInt(
                System.getenv().getOrDefault(
                        "INGESTION_PORT", "7001"
                )
        );

        Path root = Path.of(
                System.getenv().getOrDefault(
                        "DATALAKE_PATH", "book_datalake"
                )
        );

        String url = System.getenv().getOrDefault(
                "GUTENBERG_BASE_URL",
                "https://www.gutenberg.org/cache/epub/"
        );

        Path tasksPath = Path.of(
                System.getenv().getOrDefault(
                        "INGESTION_TASKS_PATH",
                        root.resolve(".ingestion-tasks.json").toString()
                )
        );

        IngestionStore store = new IngestionStore(root);
        BookDownloader downloader = new BookDownloader(url);
        WorkerContext workerContext = WorkerContext.fromEnvironment();
        TaskRegistry taskRegistry = new TaskRegistry(workerContext, tasksPath);
        PeerClient peerClient = HttpPeerClient.fromEnvironment();

        IngestionCoordinator coordinator = new IngestionCoordinator(
                store,
                downloader,
                workerContext,
                taskRegistry,
                peerClient
        );

        ActiveMqConfig activeMqConfig = ActiveMqConfig.fromEnvironment(
                workerContext,
                port
        );

        ActiveMqTaskWorker activeMqWorker = new ActiveMqTaskWorker(
                activeMqConfig,
                coordinator
        );

        if (activeMqConfig.enabled()) {
            try {
                activeMqWorker.start();
            } catch (Exception e) {
                System.err.println(
                        "ActiveMQ broker not reachable at startup (" +
                        activeMqConfig.brokerUrl() + "): " + e.getMessage()
                );
            }
        }

        boolean requireBrokerForReadiness = Boolean.parseBoolean(
                System.getenv().getOrDefault("ACTIVEMQ_REQUIRED_FOR_READY", "false")
        );

        ConsulConfig consulConfig = ConsulConfig.fromEnvironment(
                workerContext,
                port
        );

        ServiceRegistry serviceRegistry = new ConsulRegistrar(consulConfig);

        App service = new App(
                coordinator,
                activeMqWorker,
                serviceRegistry,
                requireBrokerForReadiness
        );

        Javalin server = service.createServer().start(port);

        if (consulConfig.enabled()) {
            try {
                serviceRegistry.register();
            } catch (Exception e) {
                if (consulConfig.required()) {
                    activeMqWorker.close();
                    server.stop();
                    throw new IllegalStateException(
                            "Consul registration failed (" +
                            consulConfig.baseUrl() + "): " + e.getMessage(),
                            e
                    );
                }
                System.err.println(
                        "Consul agent not reachable at startup (" +
                        consulConfig.baseUrl() + "): " + e.getMessage()
                );
            }
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            serviceRegistry.close();
            activeMqWorker.close();
            server.stop();
        }, "ingestion-shutdown"));
    }
}
