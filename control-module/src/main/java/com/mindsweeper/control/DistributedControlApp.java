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

        var consul = new ConsulHttp(config);

        var discovery = new ServiceDiscovery(consul);

        var client =
                new DiscoveredServiceClient(discovery);

        var store = new ConsulVersionedStore(
                consul,
                config.statePrefix()
        );

        var repository =
                new ConsulStateRepository(store);

        var publisher =
                new ActiveMqTaskPublisher(messaging);

        var coordinator =
                new DistributedPipelineCoordinator(
                        repository,
                        publisher,
                        config.workerId(),
                        publicationLease
                );

        var eventHandler =
                new PipelineEventHandler(repository);

        var eventConsumer =
                new PipelineEventConsumer(
                        messaging,
                        eventHandler
                );

        var recovery =
                new PublicationRecoveryService(
                        coordinator,
                        repository::listBookIds,
                        recoveryInterval
                );

        var verification =
                new SearchVerificationService(
                        repository,
                        discovery,
                        client
                );

        var assignments =
                new WorkerAssignmentService(
                        discovery,
                        client
                );

        var gson = new Gson();

        Javalin app = Javalin.create(configuration ->
                configuration.jsonMapper(
                        new GsonJsonMapper()
                )
        );

        app.get("/health", ctx -> {

            ctx.json(Map.of(
                    "service", "control",
                    "status", "alive",
                    "nodeId", config.nodeId(),
                    "workerId", config.workerId()
            ));
        });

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

        app.get("/status", ctx -> {

            ctx.json(Map.of(
                    "service", "control",
                    "mode", "distributed",
                    "nodeId", config.nodeId(),
                    "workerId", config.workerId()
            ));
        });

        app.post("/process/{book_id}", ctx -> {

            int bookId = parseBookId(
                    ctx.pathParam("book_id")
            );

            var record =
                    coordinator.submitBook(bookId);

            ctx.status(202);

            ctx.json(record);
        });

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

        app.get("/pipelines", ctx -> {

            ctx.json(repository.listBookIds());
        });

        app.get("/discovery/{service}", ctx -> {

            String service = ctx.pathParam("service");

            ctx.json(discovery.ready(service));
        });

        app.get("/workers", ctx -> {

            ctx.json(assignments.listWorkers());
        });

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

        app.post("/periodic/run", ctx -> {

            recovery.recover();

            ctx.json(Map.of(
                    "status", "recovery_cycle_completed"
            ));
        });

        app.get("/periodic/status", ctx -> {

            ctx.json(Map.of(
                    "enabled", true,
                    "intervalMs", recoveryInterval
            ));
        });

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

                    LOG.warn("Distributed operation failed", e);

                    ctx.status(503);

                    ctx.json(Map.of(
                            "error", "dependency_unavailable"
                    ));
                }
        );

        app.exception(
                JMSException.class,
                (e, ctx) -> {

                    LOG.warn("Broker operation failed", e);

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

        try {

            eventConsumer.start();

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

            app.stop();

            throw e;
        }

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {

                    recovery.close();

                    verification.close();

                    eventConsumer.close();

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
