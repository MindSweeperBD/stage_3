package com.mindsweeper.ingestion;

import com.mindsweeper.ingestion.cluster.HttpPeerClient;
import com.mindsweeper.ingestion.messaging.NoOpMessagingGateway;
import com.mindsweeper.ingestion.storage.IngestionStore;
import com.mindsweeper.ingestion.worker.TaskRegistry;
import com.mindsweeper.ingestion.worker.WorkerContext;
import com.sun.net.httpserver.HttpServer;
import io.javalin.Javalin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class IngestionApiTest {

    @TempDir
    Path temp;

    @Test
    void realHttpWorkflowWithLocalFakeGutenberg()
            throws Exception {

        HttpServer upstream = HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0),
                0
        );

        upstream.createContext("/", exchange -> {

            String text =
                    "Title: Test\n" +
                    "*** START OF THE PROJECT GUTENBERG EBOOK TEST ***\n" +
                    "Hello\n" +
                    "*** END OF THE PROJECT GUTENBERG EBOOK TEST ***";

            byte[] body = text.getBytes(
                    StandardCharsets.UTF_8
            );

            exchange.sendResponseHeaders(200, body.length);

            try (var output = exchange.getResponseBody()) {
                output.write(body);
            }
        });

        upstream.start();

        String baseUrl =
                "http://127.0.0.1:" +
                upstream.getAddress().getPort() +
                "/";

        Javalin app = new App(
                new IngestionStore(temp),
                new BookDownloader(baseUrl)
        ).createServer().start(0);

        try {

            int port = app.port();

            HttpClient client = HttpClient.newHttpClient();

            assertEquals(
                    200,
                    send(client, port, "GET", "/status")
                            .statusCode()
            );

            assertEquals(
                    200,
                    send(client, port, "GET", "/health")
                            .statusCode()
            );

            assertEquals(
                    200,
                    send(client, port, "GET", "/ready")
                            .statusCode()
            );

            assertEquals(
                    400,
                    send(client, port, "POST", "/ingest/abc")
                            .statusCode()
            );

            HttpResponse<String> first = send(
                    client, port, "POST", "/ingest/1342"
            );

            assertEquals(200, first.statusCode());

            assertTrue(
                    first.body().contains("\"downloaded\"")
            );

            assertTrue(
                    send(client, port, "POST", "/ingest/1342")
                            .body()
                            .contains("already_downloaded")
            );

            assertTrue(
                    send(client, port, "GET",
                            "/ingest/status/1342")
                            .body()
                            .contains("available")
            );

            assertTrue(
                    send(client, port, "GET", "/ingest/list")
                            .body()
                            .contains("1342")
            );

            assertTrue(
                    send(client, port, "GET", "/ingest/stats")
                            .body()
                            .contains("bytes")
            );

            HttpResponse<String> verifyResp = send(
                    client, port, "GET", "/ingest/verify/1342"
            );
            assertEquals(200, verifyResp.statusCode());
            assertTrue(verifyResp.body().contains("\"verified\""));

            HttpResponse<String> bundleResp = send(
                    client, port, "GET", "/ingest/books/1342/bundle"
            );
            assertEquals(200, bundleResp.statusCode());
            assertTrue(bundleResp.body().contains("headerSha256"));
            assertTrue(bundleResp.body().contains("Hello"));

            HttpResponse<String> tasksResp = send(
                    client, port, "GET", "/worker/tasks"
            );
            assertEquals(200, tasksResp.statusCode());
            assertTrue(tasksResp.body().contains("1342"));

            HttpResponse<String> roleOffResp = sendWithBody(
                    client,
                    port,
                    "POST",
                    "/worker/role",
                    "{\"role\":\"indexing\",\"enabled\":true}"
            );
            assertEquals(200, roleOffResp.statusCode());
            assertEquals(
                    503,
                    send(client, port, "GET", "/ready").statusCode()
            );
            assertEquals(
                    503,
                    send(client, port, "POST", "/ingest/1342").statusCode()
            );

            HttpResponse<String> roleOnResp = sendWithBody(
                    client,
                    port,
                    "POST",
                    "/worker/role",
                    "{\"role\":\"ingestion\",\"enabled\":true}"
            );
            assertEquals(200, roleOnResp.statusCode());
            assertEquals(
                    200,
                    send(client, port, "GET", "/ready").statusCode()
            );

        } finally {

            app.stop();
            upstream.stop(0);
        }
    }

    @Test
    void multiNodeHttpReplicationBetweenTwoCrawlers() throws Exception {

        Path node1Path = Files.createDirectories(temp.resolve("crawler1"));
        Path node2Path = Files.createDirectories(temp.resolve("crawler2"));

        HttpServer upstream = HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0),
                0
        );

        upstream.createContext("/", exchange -> {
            String text =
                    "Title: MultiNode\n" +
                    "*** START OF THE PROJECT GUTENBERG EBOOK TEST ***\n" +
                    "Distributed crawler content\n" +
                    "*** END OF THE PROJECT GUTENBERG EBOOK TEST ***";

            byte[] body = text.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (var output = exchange.getResponseBody()) {
                output.write(body);
            }
        });
        upstream.start();

        String gutenbergUrl =
                "http://127.0.0.1:" + upstream.getAddress().getPort() + "/";

        IngestionStore store2 = new IngestionStore(node2Path);
        WorkerContext worker2 = new WorkerContext(
                "worker-2",
                "pc-2",
                "ingestion",
                true
        );
        IngestionCoordinator coord2 = new IngestionCoordinator(
                store2,
                new BookDownloader(gutenbergUrl),
                worker2,
                new TaskRegistry(worker2),
                new HttpPeerClient(List.of())
        );
        Javalin server2 = new App(coord2, new NoOpMessagingGateway())
                .createServer()
                .start(0);

        IngestionStore store1 = new IngestionStore(node1Path);
        WorkerContext worker1 = new WorkerContext(
                "worker-1",
                "pc-1",
                "ingestion",
                true
        );
        String peer2Url = "http://127.0.0.1:" + server2.port();
        IngestionCoordinator coord1 = new IngestionCoordinator(
                store1,
                new BookDownloader(gutenbergUrl),
                worker1,
                new TaskRegistry(worker1),
                new HttpPeerClient(List.of(peer2Url))
        );
        Javalin server1 = new App(coord1, new NoOpMessagingGateway())
                .createServer()
                .start(0);

        try {
            HttpClient client = HttpClient.newHttpClient();

            HttpResponse<String> ingestOn1 = send(
                    client,
                    server1.port(),
                    "POST",
                    "/ingest/84"
            );
            assertEquals(200, ingestOn1.statusCode());
            assertTrue(ingestOn1.body().contains("\"replicated_peers\":1"));

            assertTrue(store1.isComplete(84));
            assertTrue(store2.isComplete(84));
            assertTrue(store2.verify(84).valid());

            HttpResponse<String> remoteFetchFrom2 = send(
                    client,
                    server2.port(),
                    "GET",
                    "/ingest/books/84/bundle"
            );
            assertEquals(200, remoteFetchFrom2.statusCode());
            assertTrue(remoteFetchFrom2.body().contains("Distributed crawler content"));
        } finally {
            server1.stop();
            server2.stop();
            upstream.stop(0);
        }
    }

    private static HttpResponse<String> send(
            HttpClient client,
            int port,
            String method,
            String path
    ) throws Exception {

        URI uri = URI.create(
                "http://127.0.0.1:" + port + path
        );

        HttpRequest request = HttpRequest.newBuilder(uri)
                .method(
                        method,
                        HttpRequest.BodyPublishers.noBody()
                )
                .build();

        return client.send(
                request,
                HttpResponse.BodyHandlers.ofString()
        );
    }

    private static HttpResponse<String> sendWithBody(
            HttpClient client,
            int port,
            String method,
            String path,
            String jsonBody
    ) throws Exception {

        URI uri = URI.create(
                "http://127.0.0.1:" + port + path
        );

        HttpRequest request = HttpRequest.newBuilder(uri)
                .header("Content-Type", "application/json")
                .method(
                        method,
                        HttpRequest.BodyPublishers.ofString(
                                jsonBody,
                                StandardCharsets.UTF_8
                        )
                )
                .build();

        return client.send(
                request,
                HttpResponse.BodyHandlers.ofString()
        );
    }
}
