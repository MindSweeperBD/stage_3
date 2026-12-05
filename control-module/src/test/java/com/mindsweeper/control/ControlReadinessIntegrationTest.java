package com.mindsweeper.control;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(
        named = "RUN_CONTROL_INTEGRATION",
        matches = "true"
)
class ControlReadinessIntegrationTest {

    private final String baseUrl =
            System.getenv().getOrDefault(
                    "CONTROL_BASE_URL",
                    "http://localhost:7004"
            );

    private final HttpClient client =
            HttpClient.newBuilder()
                    .connectTimeout(
                            Duration.ofSeconds(5)
                    )
                    .build();

    private HttpResponse<String> get(String path)
            throws Exception {

        var request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();

        return client.send(
                request,
                HttpResponse.BodyHandlers.ofString()
        );
    }

    private JsonObject parse(
            HttpResponse<String> response
    ) {

        return JsonParser.parseString(
                response.body()
        ).getAsJsonObject();
    }

    @Test
    void healthEndpointReportsAlive()
            throws Exception {

        var response = get("/health");

        assertEquals(200, response.statusCode());

        var body = parse(response);

        assertEquals(
                "control",
                body.get("service").getAsString()
        );

        assertEquals(
                "alive",
                body.get("status").getAsString()
        );

        assertTrue(body.has("nodeId"));
        assertTrue(body.has("workerId"));
    }

    @Test
    void readinessMatchesDependencyStatus()
            throws Exception {

        var response = get("/ready");

        var body = parse(response);

        boolean consulReady =
                body.get("consulReady")
                        .getAsBoolean();

        boolean eventsReady =
                body.get("eventConsumerReady")
                        .getAsBoolean();

        boolean dlqReady =
                body.get("dlqConsumerReady")
                        .getAsBoolean();

        boolean expectedReady =
                consulReady
                && eventsReady
                && dlqReady;

        assertEquals(
                expectedReady,
                body.get("ready").getAsBoolean()
        );

        assertEquals(
                expectedReady ? 200 : 503,
                response.statusCode()
        );

        assertEquals(
                expectedReady ? "ready" : "not_ready",
                body.get("status").getAsString()
        );
    }

    @Test
    void statusReportsDistributedMode()
            throws Exception {

        var response = get("/status");

        assertEquals(200, response.statusCode());

        var body = parse(response);

        assertEquals(
                "distributed",
                body.get("mode").getAsString()
        );

        assertTrue(body.has("nodeId"));
        assertTrue(body.has("workerId"));
        assertTrue(body.has("consulReady"));
        assertTrue(body.has("eventConsumerReady"));
        assertTrue(body.has("dlqConsumerReady"));
        assertTrue(body.has("ready"));
    }

    @Test
    void readinessIsTrueWhenDependenciesAvailable()
            throws Exception {

        var response = get("/ready");

        assertEquals(200, response.statusCode());

        var body = parse(response);

        assertTrue(
                body.get("ready").getAsBoolean()
        );

        assertTrue(
                body.get("consulReady").getAsBoolean()
        );

        assertTrue(
                body.get("eventConsumerReady")
                        .getAsBoolean()
        );

        assertTrue(
                body.get("dlqConsumerReady")
                        .getAsBoolean()
        );
    }
}
