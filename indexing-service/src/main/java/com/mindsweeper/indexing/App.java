package com.mindsweeper.indexing;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import com.mindsweeper.indexing.messaging.IndexingMessageConsumer;

import io.javalin.Javalin;
import io.javalin.http.Context;

import java.io.IOException;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class App {

    private static final Gson JSON = new GsonBuilder()
            .serializeNulls()
            .setPrettyPrinting()
            .create();

    private final IndexingService indexingService;
    private final BookBundleReceiver bundleReceiver;
    private final IndexingMessageConsumer messageConsumer;

    public App(IndexingService indexingService) {

        this(indexingService, null, null);
    }

    public App(
            IndexingService indexingService,
            BookBundleReceiver bundleReceiver
    ) {

        this(indexingService, bundleReceiver, null);
    }

    public App(
            IndexingService indexingService,
            BookBundleReceiver bundleReceiver,
            IndexingMessageConsumer messageConsumer
    ) {

        this.indexingService = indexingService;
        this.bundleReceiver = bundleReceiver;
        this.messageConsumer = messageConsumer;
    }

    public Javalin createServer() {

        Javalin app = Javalin.create();

        app.get("/status", ctx ->
                json(ctx, 200, Map.of(
                        "service", "indexing",
                        "status", "UP"
                ))
        );

        getHealth(app);
        getReadiness(app);

        app.post("/index/update/{book_id}", ctx -> {

            int id = parseId(
                    ctx.pathParam("book_id")
            );

            Object result =
                    indexingService.updateBook(id);

            Map<String, Object> response =
                    new LinkedHashMap<>();

            response.put("book_id", id);
            response.put("index", "updated");
            response.put("result", result);

            json(ctx, 200, response);
        });

        app.post("/index/rebuild", ctx -> {

            Object result = indexingService.rebuild();

            ctx.status(200)
                    .contentType("application/json")
                    .result(JSON.toJson(result));
        });

        app.get("/index/status", ctx -> {

            var status = JSON.toJsonTree(
                    indexingService.status()
            ).getAsJsonObject();

            status.add(
                    "books_indexed",
                    status.get("booksIndexed")
            );

            ctx.status(200)
                    .contentType("application/json")
                    .result(JSON.toJson(status));
        });

        registerReplicationEndpoint(app);

        app.exception(
                IllegalArgumentException.class,
                (e, ctx) -> json(ctx, 400, Map.of(
                        "error", "bad_request",
                        "message", e.getMessage() == null
                                ? "Invalid request"
                                : e.getMessage()
                ))
        );

        app.exception(
                IOException.class,
                (e, ctx) -> json(ctx, 500, Map.of(
                        "error", "io_error",
                        "message", e.getMessage() == null
                                ? "I/O error"
                                : e.getMessage()
                ))
        );

        app.exception(Exception.class, (e, ctx) -> {

            e.printStackTrace();

            json(ctx, 500, Map.of(
                    "error", "internal_error",
                    "message", "An internal error occurred"
            ));
        });

        return app;
    }

    private static void getHealth(Javalin app) {

        app.get("/health", ctx ->
                json(ctx, 200, Map.of(
                        "service", "indexing",
                        "status", "UP"
                ))
        );
    }

    private void getReadiness(Javalin app) {

        app.get("/ready", ctx -> {

            boolean storageReady =
                    indexingService.isReady();

            boolean brokerReady =
                    messageConsumer == null
                            || messageConsumer.isReady();

            boolean ready =
                    storageReady && brokerReady;

            json(ctx, ready ? 200 : 503, Map.of(
                    "service", "indexing",
                    "status", ready
                            ? "READY"
                            : "NOT_READY",
                    "ready", ready,
                    "storage_ready", storageReady,
                    "broker_ready", brokerReady
            ));
        });
    }

    private void registerReplicationEndpoint(
            Javalin app
    ) {

        if (bundleReceiver == null) {

            return;
        }

        app.post("/replication/books/{book_id}", ctx -> {

            int id = parseId(
                    ctx.pathParam("book_id")
            );

            IndexingReplicator.ReplicationRequest request =
                    JSON.fromJson(
                            ctx.body(),
                            IndexingReplicator
                                    .ReplicationRequest.class
                    );

            if (request == null
                    || request.bookId() != id
                    || request.taskId() == null
                    || request.taskId().isBlank()
                    || request.bundleUrl() == null
                    || request.bundleUrl().isBlank()) {

                throw new IllegalArgumentException(
                        "Invalid replication request"
                );
            }

            try {

                boolean downloaded =
                        bundleReceiver.receiveBook(
                                id,
                                request.bundleUrl()
                        );

                Object result =
                        indexingService.updateBook(id);

                Map<String, Object> response =
                        new LinkedHashMap<>();

                response.put("status", "replicated");
                response.put("book_id", id);
                response.put("task_id", request.taskId());
                response.put("downloaded", downloaded);
                response.put("index_result", result);

                json(ctx, 200, response);

            } catch (InterruptedException e) {

                Thread.currentThread().interrupt();

                throw new IOException(
                        "Replication was interrupted",
                        e
                );
            }
        });

        app.get("/replication/books", ctx -> {

            var books = indexingService
                    .currentMetadata()
                    .keySet()
                    .stream()
                    .sorted()
                    .toList();

            Map<String, Object> response =
                    new LinkedHashMap<>();

            response.put("books", books);
            response.put("count", books.size());

            json(ctx, 200, response);
        });
    }

    private static int parseId(String value) {

        try {

            int id = Integer.parseInt(value);

            if (id <= 0) {

                throw new IllegalArgumentException(
                        "Book ID must be positive"
                );
            }

            return id;

        } catch (NumberFormatException e) {

            throw new IllegalArgumentException(
                    "Invalid book ID: " + value
            );
        }
    }

    private static void json(
            Context ctx,
            int status,
            Map<String, Object> body
    ) {

        ctx.status(status)
                .contentType("application/json")
                .result(JSON.toJson(body));
    }

    public static void main(String[] args)
            throws IOException {

        IndexingConfig config = new IndexingConfig();

        IndexingService service = new IndexingService(
                config.datalakePath(),
                config.datamartPath()
        );

        BookBundleReceiver bundleReceiver =
                new BookBundleReceiver(
                        config.ingestionBaseUrl(),
                        config.datalakePath()
                );

        ConsulRegistrar consul = new ConsulRegistrar(
                config.nodeId(),
                config.port()
        );

        IndexingReplicator replicator =
                new IndexingReplicator(
                        config.indexingPeerUrls(),
                        config.ingestionBaseUrl(),
                        consul
                );

        final IndexingMessageConsumer messageConsumer =
                config.activeMqEnabled()
                        ? new IndexingMessageConsumer(
                        config.activeMqUrl(),
                        config.indexingQueue(),
                        service,
                        bundleReceiver,
                        replicator
                )
                        : null;

        App indexingApp = new App(
                service,
                bundleReceiver,
                messageConsumer
        );

        Javalin server = indexingApp.createServer();

        ScheduledExecutorService scheduler =
                Executors.newScheduledThreadPool(2);

        server.start(config.port());

        if (messageConsumer != null) {

            messageConsumer.start();
        }

        // Register and periodically renew Consul registration.

        if (consul.isEnabled()) {

            scheduler.scheduleWithFixedDelay(() -> {

                try {

                    consul.register();

                } catch (InterruptedException e) {

                    Thread.currentThread().interrupt();

                } catch (IOException e) {

                    System.err.println(
                            "Consul registration failed: "
                                    + e.getMessage()
                    );
                }

            }, 0, 30, TimeUnit.SECONDS);
        }

        // Synchronize missing books between available peers.

        if (consul.isEnabled()
                || !config.indexingPeerUrls().isEmpty()) {

            scheduler.scheduleWithFixedDelay(() -> {

                try {

                    Set<Integer> localBookIds = Set.copyOf(
                            service.currentMetadata().keySet()
                    );

                    replicator.synchronize(localBookIds);

                } catch (InterruptedException e) {

                    Thread.currentThread().interrupt();

                } catch (IOException e) {

                    System.err.println(
                            "Automatic synchronization failed: "
                                    + e.getMessage()
                    );

                } catch (RuntimeException e) {

                    System.err.println(
                            "Unexpected synchronization error: "
                                    + e.getMessage()
                    );
                }

            }, 5, 30, TimeUnit.SECONDS);
        }

        // Graceful shutdown.

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {

                    scheduler.shutdownNow();

                    try {

                        scheduler.awaitTermination(
                                10,
                                TimeUnit.SECONDS
                        );

                    } catch (InterruptedException e) {

                        Thread.currentThread().interrupt();
                    }

                    consul.close();

                    if (messageConsumer != null) {

                        messageConsumer.close();
                    }

                    server.stop();
                })
        );
    }
}