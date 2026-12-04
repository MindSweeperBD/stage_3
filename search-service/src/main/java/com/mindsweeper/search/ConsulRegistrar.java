package com.mindsweeper.search;

import com.google.gson.Gson;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class ConsulRegistrar implements AutoCloseable {
    private static final Gson JSON = new Gson();

    private final HttpClient client;
    private final String baseUrl;
    private final String serviceName;
    private final String serviceId;
    private final String token;
    private final WorkerIdentity identity;
    private final int port;
    private boolean registered;

    public ConsulRegistrar(WorkerIdentity identity, int port) {
        this.identity = identity;
        this.port = port;
        this.baseUrl = normalizeBaseUrl(System.getenv().getOrDefault("CONSUL_HTTP_ADDR", "http://127.0.0.1:8500"));
        this.serviceName = System.getenv().getOrDefault("CONSUL_SERVICE_NAME", "search-service");
        this.serviceId = serviceName + "-" + identity.instanceId();
        this.token = System.getenv().getOrDefault("CONSUL_HTTP_TOKEN", "");
        this.client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .build();
    }

    public void register() throws IOException, InterruptedException {
        Map<String, Object> check = new LinkedHashMap<>();
        check.put("HTTP", "http://" + identity.host() + ":" + port + "/health/ready");
        check.put("Interval", "5s");
        check.put("Timeout", "2s");
        check.put("DeregisterCriticalServiceAfter", "1m");

        Map<String, Object> service = new LinkedHashMap<>();
        service.put("ID", serviceId);
        service.put("Name", serviceName);
        service.put("Address", identity.host());
        service.put("Port", port);
        service.put("Tags", List.of("search", identity.architecture(), identity.role()));
        service.put("Check", check);

        HttpRequest.Builder request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/v1/agent/service/register"))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(JSON.toJson(service)));
        addToken(request);

        HttpResponse<String> response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("Consul registration failed: HTTP " + response.statusCode() + " " + response.body());
        }
        registered = true;
        System.out.printf("[Consul] registered service=%s id=%s host=%s port=%d%n",
                serviceName, serviceId, identity.host(), port);
    }

    @Override
    public void close() {
        if (!registered) {
            return;
        }
        try {
            HttpRequest.Builder request = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/v1/agent/service/deregister/" + serviceId))
                    .timeout(Duration.ofSeconds(3))
                    .PUT(HttpRequest.BodyPublishers.noBody());
            addToken(request);
            client.send(request.build(), HttpResponse.BodyHandlers.discarding());
            System.out.printf("[Consul] deregistered service id=%s%n", serviceId);
        } catch (Exception e) {
            System.err.println("[Consul] deregistration failed: " + e.getMessage());
        }
    }

    private void addToken(HttpRequest.Builder request) {
        if (!token.isBlank()) {
            request.header("X-Consul-Token", token);
        }
    }

    private static String normalizeBaseUrl(String value) {
        String result = value.trim();
        if (!result.startsWith("http://") && !result.startsWith("https://")) {
            result = "http://" + result;
        }
        while (result.endsWith("/")) {
            result = result.substring(0, result.length() - 1);
        }
        return result;
    }
}

