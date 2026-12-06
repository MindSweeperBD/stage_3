package com.mindsweeper.indexing;

import com.google.gson.Gson;
import com.google.gson.JsonParser;

import java.io.IOException;
import java.net.URI;
import java.net.InetAddress;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public final class ConsulRegistrar implements AutoCloseable {

    private final String consulUrl;
    private final String token;
    private final String serviceName;
    private final String serviceId;
    private final String address;
    private final int port;
    private final boolean enabled;

    private final Gson gson = new Gson();

    private final HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .build();

    public ConsulRegistrar(String nodeId, int port) {

        this.enabled = Boolean.parseBoolean(
                env("CONSUL_ENABLED", "true")
        );

        String url = env(
                "CONSUL_URL",
                env(
                        "CONSUL_HTTP_ADDR",
                        "http://localhost:8500"
                )
        );

        if (!url.startsWith("http://")
                && !url.startsWith("https://")) {

            url = "http://" + url;
        }

        this.consulUrl = url.replaceAll("/+$", "");

        this.token = env("CONSUL_HTTP_TOKEN", "");

        this.serviceName = env(
                "CONSUL_SERVICE_NAME",
                "indexing"
        );

        this.address = env(
                "CONSUL_ADVERTISE_ADDRESS",
                resolveAddress()
        );

        this.port = port;

        this.serviceId = env(
                "CONSUL_SERVICE_ID",
                serviceName + "-" + nodeId + "-" + port
        );

        if (!serviceId.matches("[A-Za-z0-9_.-]+")
                || !serviceName.matches("[A-Za-z0-9_.-]+")) {

            throw new IllegalArgumentException(
                    "Invalid Consul service name or ID"
            );
        }
    }

    public boolean isEnabled() {

        return enabled;
    }

    public String localBaseUrl() {

        return baseUrl(address, port);
    }

    public void register()
            throws IOException, InterruptedException {

        if (!enabled) {
            return;
        }

        Map<String, Object> registration = Map.of(
                "ID", serviceId,
                "Name", serviceName,
                "Address", address,
                "Port", port,
                "Tags", List.of("indexing", "mindsweeper"),
                "Check", Map.of(
                        "HTTP", localBaseUrl() + "/ready",
                        "Interval", "5s",
                        "Timeout", "2s",
                        "DeregisterCriticalServiceAfter", "2m"
                )
        );

        HttpRequest request = request(
                "/v1/agent/service/register"
        )
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(
                        gson.toJson(registration)
                ))
                .build();

        requireSuccess(client.send(
                request,
                HttpResponse.BodyHandlers.ofString()
        ));

        System.out.println(
                "Indexing registered in Consul: "
                        + serviceId
        );
    }

    public List<String> discoverPeers()
            throws IOException, InterruptedException {

        if (!enabled) {
            return List.of();
        }

        HttpRequest request = request(
                "/v1/health/service/"
                        + serviceName
                        + "?passing=true&consistent"
        )
                .GET()
                .build();

        HttpResponse<String> response = client.send(
                request,
                HttpResponse.BodyHandlers.ofString()
        );

        requireSuccess(response);

        var instances = JsonParser
                .parseString(response.body())
                .getAsJsonArray();

        List<String> peers = new ArrayList<>();

        for (var instance : instances) {

            var entry = instance.getAsJsonObject();

            var service = entry.getAsJsonObject("Service");

            String id = service.get("ID").getAsString();

            if (serviceId.equals(id)) {
                continue;
            }

            String host = service.get("Address").getAsString();

            if (host.isBlank()) {

                host = entry
                        .getAsJsonObject("Node")
                        .get("Address")
                        .getAsString();
            }

            int peerPort = service.get("Port").getAsInt();

            String peerUrl = baseUrl(host, peerPort);

            if (!peerUrl.equals(localBaseUrl())) {
                peers.add(peerUrl);
            }
        }

        return peers.stream()
                .distinct()
                .sorted()
                .toList();
    }

    public void deregister()
            throws IOException, InterruptedException {

        if (!enabled) {
            return;
        }

        HttpRequest request = request(
                "/v1/agent/service/deregister/" + serviceId
        )
                .PUT(HttpRequest.BodyPublishers.noBody())
                .build();

        requireSuccess(client.send(
                request,
                HttpResponse.BodyHandlers.ofString()
        ));

        System.out.println(
                "Indexing deregistered from Consul: "
                        + serviceId
        );
    }

    private HttpRequest.Builder request(String path) {

        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(consulUrl + path))
                .timeout(Duration.ofSeconds(5));

        if (!token.isBlank()) {

            builder.header(
                    "X-Consul-Token",
                    token
            );
        }

        return builder;
    }

    private static void requireSuccess(
            HttpResponse<String> response
    ) throws IOException {

        if (response.statusCode() < 200
                || response.statusCode() >= 300) {

            throw new IOException(
                    "Consul request failed: HTTP "
                            + response.statusCode()
                            + " - "
                            + response.body()
            );
        }
    }

    private static String baseUrl(String host, int port) {

        if (host.contains(":") && !host.startsWith("[")) {

            host = "[" + host + "]";
        }

        return "http://" + host + ":" + port;
    }

    private static String resolveAddress() {

        try {

            return InetAddress
                    .getLocalHost()
                    .getHostAddress();

        } catch (Exception e) {

            return "127.0.0.1";
        }
    }

    private static String env(
            String name,
            String defaultValue
    ) {

        String value = System.getenv(name);

        return value == null || value.isBlank()
                ? defaultValue
                : value.strip();
    }

    @Override
    public void close() {

        try {

            deregister();

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

        } catch (IOException e) {

            System.err.println(
                    "Could not deregister Indexing: "
                            + e.getMessage()
            );
        }
    }
}