package com.mindsweeper.control;

import com.google.gson.Gson;

import com.mindsweeper.control.config.ControlConfig;
import com.mindsweeper.control.discovery.*;
import com.mindsweeper.control.messaging.*;
import com.mindsweeper.control.state.*;
import com.mindsweeper.control.worker.WorkerAssignmentService;

import io.javalin.Javalin;

import jakarta.jms.JMSException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;

public final class DistributedControlApp {

    private static final Logger LOG =
            LoggerFactory.getLogger(
                    DistributedControlApp.class
            );

    private record AssignmentRequest(
            String role,
            boolean enabled
    ) {}

    public static void main(String[] args)
            throws Exception {

        var config = ControlConfig.fromEnvironment();

        var messaging =
                MessagingConfig.fromEnvironment();

        int port = Integer.parseInt(
                System.getenv().getOrDefault(
                        "CONTROL_PORT",
                        "7004"
                )
        );

        long recoveryInterval = Long.parseLong(
                System.getenv().getOrDefault(
                        "CONTROL_RECOVERY_INTERVAL_MS",
                        "5000"
                )
        );

        long publicationLease = Long.parseLong(
                System.getenv().getOrDefault(
                        "CONTROL_PUBLICATION_LEASE_MS",
                        "30000"
                )
        );

        String advertisedAddress =
                System.getenv().getOrDefault(
                        "CONTROL_ADVERTISE_ADDRESS",
                        config.nodeId()
                );

        // Consul infrastructure

        var consul = new ConsulHttp(config);

        var discovery = new ServiceDiscovery(consul);

        var client =
                new DiscoveredServiceClient(discovery);

        // Distributed state management

        var store = new ConsulVersionedStore(
                consul,
                config.statePrefix()
        );

        var repository =
                new ConsulStateRepository(store);

        // ActiveMQ task publication

        var publisher =
                new ActiveMqTaskPublisher(messaging);

        // Distributed pipeline coordination

        var coordinator =
                new DistributedPipelineCoordinator(
                        repository,
                        publisher,
                        config.workerId(),
                        publicationLease
                );

        // Pipeline event processing

        var eventHandler =
                new PipelineEventHandler(repository);

        var eventConsumer =
                new PipelineEventConsumer(
                        messaging,
                        eventHandler
                );

        // Terminal failure detection

        var dlqConsumer =
                new DeadLetterQueueConsumer(
                        messaging,
                        repository
                );

        // Automatic publication and task recovery

        var recovery =
                new PublicationRecoveryService(
                        coordinator,
                        repository::listBookIds,
                        recoveryInterval
                );

        // Search verification

        var verification =
                new SearchVerificationService(
                        repository,
                        discovery,
                        client
                );

        // Distributed worker management

        var assignments =
                new WorkerAssignmentService(
                        discovery,
                        client
                );

        var gson = new Gson();

        // HTTP API

        Javalin app = Javalin.create(configuration ->
                configuration.jsonMapper(
                        new GsonJsonMapper()
                )
        );

        // Health endpoint

        app.get("/health", ctx -> {

            ctx.json(Map.of(
                    "service", "control",
                    "status", "alive",
                    "nodeId", config.nodeId(),
                    "workerId", config.workerId()
            ));
        });

        // Readiness endpoint

        app.get("/ready", ctx -> {

            try {

                repository.listBookIds();

                ctx.json(Map.of(
                        "status", "ready"
                ));

            } catch (Exception e) {

                if (e instanceof InterruptedException) {

                    Thread.currentThread().interrupt();
                }

                ctx.status(503);

                ctx.json(Map.of(
                        "status", "not_ready"
                ));
            }
        });

        // Control service status

        app.get("/status", ctx -> {

            ctx.json(Map.of(
                    "service", "control",
                    "mode", "distributed",
                    "nodeId", config.nodeId(),
                    "workerId", config.workerId()
            ));
        });

        // Submit a new pipeline task

        app.post("/process/{book_id}", ctx -> {

            int bookId = parseBookId(
                    ctx.pathParam("book_id")
            );

            var record =
                    coordinator.submitBook(bookId);

            ctx.status(202);

            ctx.json(record);
        });

        // Retrieve distributed pipeline state

        app.get("/state/{book_id}", ctx -> {

            int bookId = parseBookId(
                    ctx.pathParam("book_id")
            );

            var record = coordinator.getBook(bookId);

            if (record.isEmpty()) {

                ctx.status(404);

                ctx.json(Map.of(
                        "error", "book_not_found"
                ));

                return;
            }

            ctx.json(record.orElseThrow());
        });

        // List all registered pipelines

        app.get("/pipelines", ctx -> {

            ctx.json(repository.listBookIds());
        });

        // Dynamic service discovery

        app.get("/discovery/{service}", ctx -> {

            String service = ctx.pathParam("service");

            ctx.json(discovery.ready(service));
        });

        // List available workers

        app.get("/workers", ctx -> {

            ctx.json(assignments.listWorkers());
        });

        // Worker role assignment

        app.post(
                "/workers/{service}/{instance_id}/role",
                ctx -> {

                    var request = gson.fromJson(
                            ctx.body(),
                            AssignmentRequest.class
                    );

                    if (request == null
                            || request.role() == null) {

                        throw new IllegalArgumentException(
                                "Missing worker role"
                        );
                    }

                    var result = assignments.assign(
                            ctx.pathParam("service"),
                            ctx.pathParam("instance_id"),
                            request.role(),
                            request.enabled()
                    );

                    ctx.contentType("application/json");

                    ctx.result(result.toString());
                }
        );

        // Queue a book for periodic processing

        app.post("/periodic/queue/{book_id}", ctx -> {

            int bookId = parseBookId(
                    ctx.pathParam("book_id")
            );

            repository.claim(
                    bookId,
                    config.workerId()
            );

            ctx.status(202);

            ctx.json(
                    repository.get(bookId).orElseThrow()
            );
        });

        // Trigger a manual recovery cycle

        app.post("/periodic/run", ctx -> {

            recovery.recover();

            ctx.json(Map.of(
                    "status", "recovery_cycle_completed"
            ));
        });

        // Periodic recovery configuration

        app.get("/periodic/status", ctx -> {

            ctx.json(Map.of(
                    "enabled", true,
                    "intervalMs", recoveryInterval
            ));
        });

        // Exception handling

        app.exception(
                IllegalArgumentException.class,
                (e, ctx) -> {

                    ctx.status(400);

                    ctx.json(Map.of(
                            "error", "invalid_request",
                            "message",
                            String.valueOf(e.getMessage())
                    ));
                }
        );

        app.exception(
                IOException.class,
                (e, ctx) -> {

                    LOG.warn(
                            "Distributed operation failed",
                            e
                    );

                    ctx.status(503);

                    ctx.json(Map.of(
                            "error", "dependency_unavailable"
                    ));
                }
        );

        app.exception(
                JMSException.class,
                (e, ctx) -> {

                    LOG.warn(
                            "Broker operation failed",
                            e
                    );

                    ctx.status(503);

                    ctx.json(Map.of(
                            "error", "broker_unavailable",
                            "message",
                            "Check pipeline state before retrying"
                    ));
                }
        );

        app.exception(
                InterruptedException.class,
                (e, ctx) -> {

                    Thread.currentThread().interrupt();

                    ctx.status(503);

                    ctx.json(Map.of(
                            "error", "operation_interrupted"
                    ));
                }
        );

        // Application startup

        try {

            eventConsumer.start();

            dlqConsumer.start();

            app.start(port);

            discovery.register(
                    "control",
                    config.workerId(),
                    advertisedAddress,
                    port
            );

            recovery.start();

            verification.start(recoveryInterval);

        } catch (Exception e) {

            recovery.close();

            verification.close();

            eventConsumer.close();

            dlqConsumer.close();

            app.stop();

            throw e;
        }

        // Graceful shutdown

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {

                    recovery.close();

                    verification.close();

                    eventConsumer.close();

                    dlqConsumer.close();

                    try {

                        discovery.deregister(
                                config.workerId()
                        );

                    } catch (Exception e) {

                        LOG.warn(
                                "Control deregistration failed",
                                e
                        );
                    }

                    app.stop();

                }, "distributed-control-shutdown")
        );

        LOG.info(
                "Distributed control started: node={}, "
                        + "worker={}, port={}",
                config.nodeId(),
                config.workerId(),
                port
        );
    }

    private static int parseBookId(String value) {

        int id = Integer.parseInt(value);

        if (id <= 0) {

            throw new IllegalArgumentException(
                    "Invalid book ID"
            );
        }

        return id;
    }
}

