package com.mindsweeper.search;

import com.google.gson.Gson;
import io.javalin.Javalin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SearchConcurrencyTest {
    private static final Gson JSON = new Gson();
    private static final int[] THREAD_COUNTS = {1, 2, 4, 8};
    private static final int REQUESTS_PER_THREAD = 40;

    @TempDir
    Path temp;

    @Test
    void evaluateThreadScalingAndExportCsv() throws Exception {
        Path dbPath = temp.resolve("metadata.db");
        Path indexPath = temp.resolve("inverted_index.json");
        populateSampleDatamart(dbPath, indexPath);

        DatamartStore store = new DatamartStore(dbPath, indexPath);
        Javalin app = new App(store, new SearchEngine(store)).createServer().start(0);
        List<String> csvLines = new ArrayList<>();
        csvLines.add("threads,total_requests,avg_latency_ms,p95_latency_ms,throughput_req_per_sec");

        try {
            int port = app.port();
            HttpClient client = HttpClient.newHttpClient();
            for (int threads : THREAD_COUNTS) {
                ExecutorService pool = Executors.newFixedThreadPool(threads);
                List<Double> latencies = Collections.synchronizedList(new ArrayList<>());
                Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
                long batchStart = System.nanoTime();
                List<Future<?>> futures = new ArrayList<>();

                for (int t = 0; t < threads; t++) {
                    futures.add(pool.submit(() -> {
                        for (int r = 0; r < REQUESTS_PER_THREAD; r++) {
                            try {
                                long requestStart = System.nanoTime();
                                URI uri = URI.create("http://127.0.0.1:" + port
                                        + "/search?q=adventure+island&language=en&offset=0&limit=20");
                                HttpRequest request = HttpRequest.newBuilder(uri).GET().build();
                                HttpResponse<String> response = client.send(
                                        request, HttpResponse.BodyHandlers.ofString());
                                double elapsedMs = (System.nanoTime() - requestStart) / 1_000_000.0;
                                assertEquals(200, response.statusCode());
                                latencies.add(elapsedMs);
                            } catch (Throwable error) {
                                errors.add(error);
                            }
                        }
                    }));
                }

                for (Future<?> future : futures) {
                    future.get();
                }
                pool.shutdown();
                assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
                long batchNanos = System.nanoTime() - batchStart;
                assertTrue(errors.isEmpty(), "Errors during concurrency test: " + errors);

                Collections.sort(latencies);
                int totalRequests = latencies.size();
                double averageMs = latencies.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
                double p95Ms = latencies.get((int) Math.min(totalRequests - 1,
                        Math.floor(totalRequests * 0.95)));
                double seconds = batchNanos / 1_000_000_000.0;
                double throughput = totalRequests / seconds;
                String row = String.format(java.util.Locale.US, "%d,%d,%.3f,%.3f,%.2f",
                        threads, totalRequests, averageMs, p95Ms, throughput);
                csvLines.add(row);
                System.out.println("[ConcurrencyTest] " + row);
            }
        } finally {
            app.stop();
            store.close();
        }

        Path baseDir = Files.isDirectory(Path.of("search-service")) ? Path.of("search-service") : Path.of(".");
        Path resultsDir = baseDir.resolve("benchmarks/results");
        Files.createDirectories(resultsDir);
        Files.write(resultsDir.resolve("concurrency-results.csv"), csvLines, StandardCharsets.UTF_8);
    }

    private static void populateSampleDatamart(Path dbPath, Path indexPath) throws Exception {
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
             Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE books (
                        book_id INTEGER PRIMARY KEY,
                        title TEXT NOT NULL,
                        author TEXT NOT NULL,
                        language TEXT NOT NULL,
                        year INTEGER,
                        body_path TEXT NOT NULL
                    )
                    """);
            connection.setAutoCommit(false);
            try (PreparedStatement insert = connection.prepareStatement(
                    "INSERT INTO books VALUES (?, ?, ?, ?, ?, ?)")) {
                for (int i = 1; i <= 200; i++) {
                    insert.setInt(1, i);
                    insert.setString(2, "Book " + i);
                    insert.setString(3, "Author " + (i % 20));
                    insert.setString(4, "en");
                    insert.setInt(5, 1800 + i % 100);
                    insert.setString(6, "book_datalake/" + i + "/body.txt");
                    insert.addBatch();
                }
                insert.executeBatch();
            }
            connection.commit();
        }

        List<Integer> ids = new ArrayList<>();
        for (int i = 1; i <= 200; i++) {
            ids.add(i);
        }
        Map<String, List<Integer>> index = Map.of(
                "adventure", ids,
                "island", ids.subList(0, 100));
        Files.writeString(indexPath, JSON.toJson(index), StandardCharsets.UTF_8);
    }
}
