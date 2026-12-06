package com.mindsweeper.indexing;

import com.google.gson.Gson;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;

public final class IndexingReplicator {

    private final List<String> peerUrls;
    private final String ingestionBaseUrl;
    private final HttpClient httpClient;
    private final Gson gson;

    public IndexingReplicator(List<String> peerUrls) {
        this(peerUrls, null);
    }

    public IndexingReplicator(
            List<String> peerUrls,
            String ingestionBaseUrl
    ) {
        this.peerUrls = List.copyOf(peerUrls);
        this.ingestionBaseUrl = ingestionBaseUrl == null
                ? null
                : ingestionBaseUrl.replaceAll("/+$", "");

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();

        this.gson = new Gson();
    }

    public void replicate(
            String taskId,
            int bookId,
            String bundleUrl
    ) throws IOException, InterruptedException {

        ReplicationRequest request =
                new ReplicationRequest(taskId, bookId, bundleUrl);

        String body = gson.toJson(request);

        for (String peerUrl : peerUrls) {
            replicateToPeer(peerUrl, bookId, body);
        }
    }

    public void synchronize(
            Set<Integer> localBookIds
    ) throws IOException, InterruptedException {

        if (peerUrls.isEmpty()) {
            return;
        }

        for (String peerUrl : peerUrls) {

            String endpoint = peerUrl + "/replication/books";

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(endpoint))
                    .timeout(Duration.ofSeconds(10))
                    .GET()
                    .build();

            HttpResponse<String> response = httpClient.send(
                    request,
                    HttpResponse.BodyHandlers.ofString()
            );

            if (response.statusCode() < 200
                    || response.statusCode() >= 300) {

                throw new IOException(
                        "Could not obtain books from peer "
                                + peerUrl
                                + ". HTTP status: "
                                + response.statusCode()
                );
            }

            PeerBooksResponse peerResponse =
                    gson.fromJson(
                            response.body(),
                            PeerBooksResponse.class
                    );

            if (peerResponse == null || peerResponse.books() == null) {
                throw new IOException(
                        "Invalid book list received from " + peerUrl
                );
            }

            for (Integer bookId : localBookIds) {

                if (bookId == null || bookId <= 0) {
                    continue;
                }

                if (!peerResponse.books().contains(bookId)) {

                    if (ingestionBaseUrl == null
                            || ingestionBaseUrl.isBlank()) {

                        throw new IOException(
                                "INGESTION_BASE_URL is required "
                                        + "for synchronization"
                        );
                    }

                    String bundleUrl = ingestionBaseUrl
                            + "/ingest/books/"
                            + bookId
                            + "/bundle";

                    ReplicationRequest replicationRequest =
                            new ReplicationRequest(
                                    "sync-" + UUID.randomUUID(),
                                    bookId,
                                    bundleUrl
                            );

                    replicateToPeer(
                            peerUrl,
                            bookId,
                            gson.toJson(replicationRequest)
                    );
                }
            }
        }
    }

    private void replicateToPeer(
            String peerUrl,
            int bookId,
            String body
    ) throws IOException, InterruptedException {

        String endpoint = peerUrl
                + "/replication/books/"
                + bookId;

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(endpoint))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();

        HttpResponse<String> response = httpClient.send(
                request,
                HttpResponse.BodyHandlers.ofString()
        );

        if (response.statusCode() < 200
                || response.statusCode() >= 300) {

            throw new IOException(
                    "Replication failed on peer "
                            + peerUrl
                            + ". HTTP status: "
                            + response.statusCode()
                            + ". Response: "
                            + response.body()
            );
        }

        System.out.println(
                "Book " + bookId
                        + " replicated successfully to "
                        + peerUrl
        );
    }

    public record ReplicationRequest(
            String taskId,
            int bookId,
            String bundleUrl
    ) {}

    private record PeerBooksResponse(
            List<Integer> books,
            int count
    ) {}
}
