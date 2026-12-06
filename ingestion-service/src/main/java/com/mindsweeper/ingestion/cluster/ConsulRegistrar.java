package com.mindsweeper.ingestion.cluster;

import com.google.gson.Gson;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

public class ConsulRegistrar implements ServiceRegistry {

    private static final Gson JSON = new Gson();

    private final ConsulConfig config;
    private final HttpClient httpClient;
    private final AtomicBoolean registered = new AtomicBoolean(false);

    public ConsulRegistrar(ConsulConfig config) {
        this(
                config,
                HttpClient.newBuilder()
                        .connectTimeout(Duration.ofSeconds(3))
                        .build()
        );
    }

    public ConsulRegistrar(
            ConsulConfig config,
            HttpClient httpClient
    ) {
        this.config = Objects.requireNonNull(config);
        this.httpClient = Objects.requireNonNull(httpClient);
    }

    @Override
    public synchronized void register() throws IOException, InterruptedException {
        if (!config.enabled() || registered.get()) {
            return;
        }

        Map<String, Object> check = new LinkedHashMap<>();
        check.put(
                "HTTP",
                "http://" + config.advertiseHost() + ":" + config.port() + "/ready"
        );
        check.put("Interval", config.checkInterval());
        check.put("Timeout", config.checkTimeout());
        check.put("DeregisterCriticalServiceAfter", config.deregisterAfter());

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("ID", config.serviceId());
        payload.put("Name", config.serviceName());
        payload.put("Address", config.advertiseHost());
        payload.put("Port", config.port());
        payload.put("Tags", List.of("ingestion", config.advertiseHost()));
        payload.put("Check", check);

        HttpRequest.Builder request = HttpRequest.newBuilder()
                .uri(URI.create(config.baseUrl() + "/v1/agent/service/register"))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(
                        JSON.toJson(payload),
                        StandardCharsets.UTF_8
                ));

        applyToken(request);

        HttpResponse<String> response = httpClient.send(
                request.build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
        );

        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException(
                    "Consul registration failed with HTTP "
                            + response.statusCode()
                            + ": "
                            + response.body()
            );
        }

        registered.set(true);
    }

    @Override
    public synchronized void deregister() {
        if (!registered.compareAndSet(true, false)) {
            return;
        }

        try {
            String encodedId = URLEncoder.encode(
                    config.serviceId(),
                    StandardCharsets.UTF_8
            );
            HttpRequest.Builder request = HttpRequest.newBuilder()
                    .uri(URI.create(
                            config.baseUrl()
                                    + "/v1/agent/service/deregister/"
                                    + encodedId
                    ))
                    .timeout(Duration.ofSeconds(3))
                    .PUT(HttpRequest.BodyPublishers.noBody());

            applyToken(request);

            httpClient.send(
                    request.build(),
                    HttpResponse.BodyHandlers.discarding()
            );
        } catch (Exception ignored) {
        }
    }

    @Override
    public boolean isRegistered() {
        return registered.get();
    }

    @Override
    public void close() {
        deregister();
    }

    private void applyToken(HttpRequest.Builder request) {
        if (config.token() != null && !config.token().isBlank()) {
            request.header("X-Consul-Token", config.token());
        }
    }
}
