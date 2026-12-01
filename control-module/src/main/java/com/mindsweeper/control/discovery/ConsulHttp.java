package com.mindsweeper.control.discovery;

import com.mindsweeper.control.config.ControlConfig;

import java.net.http.*;
import java.time.Duration;
import java.io.IOException;

public final class ConsulHttp {

    private final ControlConfig config;

    private final HttpClient client =
            HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(3))
                    .build();

    public ConsulHttp(ControlConfig config) {
        this.config = config;
    }

    public HttpResponse<String> request(
            String method,
            String path,
            String body
    ) throws IOException, InterruptedException {

        var builder = HttpRequest.newBuilder(
                config.consulUrl().resolve(path)
        ).timeout(Duration.ofSeconds(8));

        if (!config.token().isBlank()) {
            builder.header(
                    "X-Consul-Token",
                    config.token()
            );
        }

        if (body != null) {
            builder.header(
                    "Content-Type",
                    "application/json"
            );
        }

        return client.send(
                builder.method(
                        method,
                        body == null
                                ? HttpRequest.BodyPublishers.noBody()
                                : HttpRequest.BodyPublishers.ofString(body)
                ).build(),
                HttpResponse.BodyHandlers.ofString()
        );
    }

    public static String requireOk(
            HttpResponse<String> response
    ) throws IOException {

        if (response.statusCode() != 200) {
            throw new IOException(
                    "Consul HTTP " + response.statusCode()
            );
        }

        return response.body();
    }

    public static String segment(String value) {

        if (!value.matches("[A-Za-z0-9_.-]+")
                || value.equals(".")
                || value.equals("..")) {

            throw new IllegalArgumentException(
                    "Invalid Consul identifier"
            );
        }

        return value;
    }
}
