
package com.mindsweeper.control.worker;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;

import com.mindsweeper.control.discovery.ServiceDiscovery;
import com.mindsweeper.control.discovery.DiscoveredServiceClient;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public final class WorkerAssignmentService {

    private static final Set<String> ROLES =
            Set.of("ingestion", "indexing", "search", "all");

    private final Map<String, String> services = Map.of(
            "ingestion",
            System.getenv().getOrDefault(
                    "CONTROL_INGESTION_SERVICE",
                    "ingestion"
            ),
            "indexing",
            System.getenv().getOrDefault(
                    "CONTROL_INDEXING_SERVICE",
                    "indexing"
            ),
            "search",
            System.getenv().getOrDefault(
                    "CONTROL_SEARCH_SERVICE",
                    "search-service"
            )
    );

    private final ServiceDiscovery discovery;
    private final DiscoveredServiceClient client;

    private final Gson gson = new Gson();

    public record WorkerStatus(
            String service,
            String instanceId,
            String node,
            String address,
            int port,
            boolean reachable,
            JsonElement information
    ) {}

    public WorkerAssignmentService(
            ServiceDiscovery discovery,
            DiscoveredServiceClient client
    ) {

        this.discovery =
                Objects.requireNonNull(discovery);

        this.client =
                Objects.requireNonNull(client);
    }

    public List<WorkerStatus> listWorkers()
            throws IOException, InterruptedException {

        List<WorkerStatus> result = new ArrayList<>();

        for (var entry : services.entrySet()) {

            String service = entry.getKey();

            String registeredName = entry.getValue();

            for (var instance :
                    discovery.registered(registeredName)) {

                try {

                    String endpoint = switch (service) {

                        case "search", "indexing" ->
                                "/status";

                        default ->
                                "/worker/info";
                    };

                    var response = client.get(
                            instance,
                            endpoint
                    );

                    boolean reachable =
                            response.statusCode() == 200;

                    JsonElement information = null;

                    if (reachable) {

                        try {

                            information =
                                    JsonParser.parseString(
                                            response.body()
                                    );

                        } catch (RuntimeException e) {

                            reachable = false;
                        }
                    }

                    result.add(new WorkerStatus(
                            service,
                            instance.id(),
                            instance.node(),
                            instance.address(),
                            instance.port(),
                            reachable,
                            information
                    ));

                } catch (IOException e) {

                    result.add(new WorkerStatus(
                            service,
                            instance.id(),
                            instance.node(),
                            instance.address(),
                            instance.port(),
                            false,
                            null
                    ));
                }
            }
        }

        return List.copyOf(result);
    }

    public JsonElement assign(
            String service,
            String instanceId,
            String role,
            boolean enabled
    ) throws IOException, InterruptedException {

        if (!services.containsKey(service)) {

            throw new IllegalArgumentException(
                    "Unknown service"
            );
        }

        if (!ROLES.contains(role)) {

            throw new IllegalArgumentException(
                    "Unknown worker role"
            );
        }

        if (!role.equals(service)
                && !role.equals("all")) {

            throw new IllegalArgumentException(
                    "Role incompatible with service"
            );
        }

        String registeredName =
                services.get(service);

        var instance = discovery
                .registered(registeredName)
                .stream()
                .filter(item ->
                        item.id().equals(instanceId)
                )
                .findFirst()
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Unknown worker instance"
                        )
                );

        String payload = gson.toJson(
                Map.of(
                        "role", role,
                        "enabled", enabled
                )
        );

        var response = client.post(
                instance,
                "/worker/role",
                payload
        );

        if (response.statusCode() == 404
                || response.statusCode() == 405
                || response.statusCode() == 501) {

            throw new IOException(
                    "Worker does not support dynamic "
                            + "role assignment: "
                            + instanceId
            );
        }

        if (response.statusCode() != 200) {

            throw new IOException(
                    "Worker rejected assignment: HTTP "
                            + response.statusCode()
            );
        }

        return JsonParser.parseString(
                response.body()
        );
    }
}
