package com.mindsweeper.control.discovery;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

public final class DiscoveredServiceClient {

    private final ServiceDiscovery discovery;

    private final AtomicInteger cursor =
            new AtomicInteger();

    private final HttpClient http =
            HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(3))
                    .build();

    public DiscoveredServiceClient(
            ServiceDiscovery discovery
    ) {

        this.discovery =
                Objects.requireNonNull(discovery);
    }

    public HttpResponse<String> get(
            String service,
            String path
    ) throws IOException, InterruptedException {

        if (!path.startsWith("/")
                || path.startsWith("//")) {

            throw new IllegalArgumentException(
                    "Invalid request path"
            );
        }

        var instances = discovery.ready(service);

        if (instances.isEmpty()) {

            throw new IOException(
                    "No ready instances of " + service
            );
        }

        int start = Math.floorMod(
                cursor.getAndIncrement(),
                instances.size()
        );

        IOException lastError = null;

        for (int i = 0; i < instances.size(); i++) {

            var instance = instances.get(
                    (start + i) % instances.size()
            );

            try {

                var response = get(instance, path);

                if (response.statusCode() < 500) {
                    return response;
                }

                lastError = new IOException(
                        "Service returned HTTP "
                                + response.statusCode()
                );

            } catch (IOException e) {

                lastError = e;
            }
        }

        throw new IOException(
                "All ready instances failed: " + service,
                lastError
        );
    }

    public HttpResponse<String> get(
            ServiceDiscovery.Instance instance,
            String path
    ) throws IOException, InterruptedException {

        var request = HttpRequest.newBuilder(
                        instance.baseUri().resolve(path)
                )
                .timeout(Duration.ofSeconds(5))
                .GET()
                .build();

        return http.send(
                request,
                HttpResponse.BodyHandlers.ofString()
        );
    }

    public HttpResponse<String> post(
            ServiceDiscovery.Instance instance,
            String path,
            String json
    ) throws IOException, InterruptedException {

        var request = HttpRequest.newBuilder(
                        instance.baseUri().resolve(path)
                )
                .timeout(Duration.ofSeconds(5))
                .header(
                        "Content-Type",
                        "application/json"
                )
                .POST(
                        HttpRequest.BodyPublishers
                                .ofString(json)
                )
                .build();

        return http.send(
                request,
                HttpResponse.BodyHandlers.ofString()
        );
    }
}
