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
    private final ConsulRegistrar consul;
    private final HttpClient httpClient;
    private final Gson gson;

    public IndexingReplicator(List<String> peerUrls) {

        this(peerUrls, null, null);
    }

    public IndexingReplicator(
            List<String> peerUrls,
            String ingestionBaseUrl
    ) {

        this(peerUrls, ingestionBaseUrl, null);
    }

    public IndexingReplicator(
            List<String> peerUrls,
            String ingestionBaseUrl,
            ConsulRegistrar consul
    ) {

        this.peerUrls = List.copyOf(peerUrls);

        this.ingestionBaseUrl = ingestionBaseUrl == null
                ? null
                : ingestionBaseUrl.replaceAll("/+$", "");

        this.consul = consul;

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();

        this.gson = new Gson();
    }

    private List<String> availablePeers()
            throws IOException, InterruptedException {

        if (consul != null && consul.isEnabled()) {

            return consul.discoverPeers();
        }

        return peerUrls;
    }

    public void replicate(
            String taskId,
            int bookId,
            String bundleUrl
    ) throws IOException, InterruptedException {

        ReplicationRequest request =
                new ReplicationRequest(
                        taskId,
                        bookId,
                        bundleUrl
                );

        String body = gson.toJson(request);

        List<String> peers = availablePeers();

        IOException failure = null;

        for (String peerUrl : peers) {

            try {

                replicateToPeer(
                        peerUrl,
                        bookId,
                        body
                );

            } catch (IOException e) {

                System.err.println(
                        "Replication failed for peer "
                                + peerUrl
                                + ": "
                                + e.getMessage()
                );

                if (failure == null) {

                    failure = new IOException(
                            "Replication incomplete for book "
                                    + bookId
                    );
                }

                failure.addSuppressed(e);
            }
        }

        if (failure != null) {

            throw failure;
        }
    }

    public void synchronize(
            Set<Integer> localBookIds
    ) throws IOException, InterruptedException {

        List<String> peers = availablePeers();

        IOException failure = null;

        for (String peerUrl : peers) {

            try {

                synchronizePeer(
                        peerUrl,
                        localBookIds
                );

            } catch (IOException e) {

                System.err.println(
                        "Synchronization failed for peer "
                                + peerUrl
                                + ": "
                                + e.getMessage()
                );

                if (failure == null) {

                    failure = new IOException(
                            "Synchronization incomplete"
                    );
                }

                failure.addSuppressed(e);
            }
        }

        if (failure != null) {

            throw failure;
        }
    }

    private void synchronizePeer(
            String peerUrl,
            Set<Integer> localBookIds
    ) throws IOException, InterruptedException {

        String endpoint =
                peerUrl + "/replication/books";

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

        PeerBooksResponse peerResponse;

        try {

            peerResponse = gson.fromJson(
                    response.body(),
                    PeerBooksResponse.class
            );

        } catch (RuntimeException e) {

            throw new IOException(
                    "Invalid response from peer " + peerUrl,
                    e
            );
        }

        if (peerResponse == null
                || peerResponse.books() == null) {

            throw new IOException(
                    "Invalid book list received from "
                            + peerUrl
            );
        }

        Set<Integer> remoteBooks =
                Set.copyOf(peerResponse.books());

        for (Integer bookId : localBookIds) {

            if (bookId == null || bookId <= 0) {

                continue;
            }

            if (remoteBooks.contains(bookId)) {

                continue;
            }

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
                "Book "
                        + bookId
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