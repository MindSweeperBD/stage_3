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
import java.sql.Statement;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SearchApiTest {
    private static final Gson JSON = new Gson();

    @TempDir
    Path temp;

    @Test
    void restEndpointsAndReadinessFollowTheStage2Contract() throws Exception {
        Path dbPath = temp.resolve("metadata.db");
        Path indexPath = temp.resolve("inverted_index.json");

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
            statement.execute("""
                    INSERT INTO books (book_id, title, author, language, year, body_path) VALUES
                    (5, 'Robinson Crusoe', 'Daniel Defoe', 'en', 1719, 'book_datalake/5/body.txt'),
                    (1342, 'Pride and Prejudice', 'Jane Austen', 'en', 1813, 'book_datalake/1342/body.txt')
                    """);
        }

        Files.writeString(indexPath, JSON.toJson(Map.of(
                "adventure", List.of(5, 1342),
                "island", List.of(5)
        )), StandardCharsets.UTF_8);

        DatamartStore store = new DatamartStore(dbPath, indexPath);
        WorkerIdentity identity = new WorkerIdentity(
                "test-node", "test-worker", "search", "127.0.0.1", "test-search-1", "local");
        Javalin app = new App(store, new SearchEngine(store), identity, "").createServer().start(0);

        try {
            int port = app.port();
            HttpClient client = HttpClient.newHttpClient();

            HttpResponse<String> live = get(client, port, "/health/live");
            assertEquals(200, live.statusCode());

            HttpResponse<String> ready = get(client, port, "/health/ready");
            assertEquals(200, ready.statusCode());
            assertTrue(ready.body().contains("\"ready\""));

            HttpResponse<String> status = get(client, port, "/status");
            assertEquals(200, status.statusCode());
            assertTrue(status.body().contains("\"running\""));
            assertTrue(status.body().contains("\"indexed_books\":2"));

            HttpResponse<String> search = get(client, port, "/search?q=adventure&language=en&offset=0&limit=20");
            assertEquals(200, search.statusCode());
            assertTrue(search.body().contains("\"total\":2"));
            assertTrue(search.body().contains("Robinson Crusoe"));
            assertTrue(search.body().contains("Pride and Prejudice"));
            assertTrue(search.headers().firstValue("X-Search-Instance").isPresent());
            assertTrue(search.headers().firstValue("X-Request-ID").isPresent());

            HttpResponse<String> filtered = get(client, port,
                    "/search?q=adventure&author=Austen&language=en&year=1813");
            assertEquals(200, filtered.statusCode());
            assertTrue(filtered.body().contains("\"total\":1"));
            assertTrue(filtered.body().contains("\"book_id\":1342"));

            HttpResponse<String> book = get(client, port, "/books/1342");
            assertEquals(200, book.statusCode());
            assertTrue(book.body().contains("Jane Austen"));

            HttpResponse<String> filters = get(client, port, "/search/filters");
            assertEquals(200, filters.statusCode());
            assertTrue(filters.body().contains("Jane Austen"));

            assertEquals(400, get(client, port, "/search").statusCode());
            assertEquals(400, get(client, port, "/search?q=adventure&limit=0").statusCode());
        } finally {
            app.stop();
            store.close();
        }
    }

    private static HttpResponse<String> get(HttpClient client, int port, String path) throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + port + path);
        HttpRequest request = HttpRequest.newBuilder(uri).GET().build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
