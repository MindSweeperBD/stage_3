package com.mindsweeper.ingestion.cluster;

import com.google.gson.Gson;
import com.mindsweeper.ingestion.storage.BookBundle;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

public class HttpPeerClient implements PeerClient {

    private static final Gson JSON = new Gson();

    private final List<String> peers;
    private final HttpClient httpClient;

    public HttpPeerClient(List<String> peerUrls) {
        this(
                peerUrls,
                HttpClient.newBuilder()
                        .connectTimeout(Duration.ofSeconds(5))
                        .followRedirects(HttpClient.Redirect.NORMAL)
                        .build()
        );
    }

    public HttpPeerClient(
            List<String> peerUrls,
            HttpClient httpClient
    ) {
        this.httpClient = Objects.requireNonNull(httpClient);
        this.peers = peerUrls == null
                ? List.of()
                : peerUrls.stream()
                        .filter(Objects::nonNull)
                        .map(String::strip)
                        .filter(s -> !s.isEmpty())
                        .map(HttpPeerClient::trimTrailingSlash)
                        .distinct()
                        .toList();
    }

    public static HttpPeerClient fromEnvironment() {
        String raw = System.getenv().getOrDefault("PEER_INGESTION_URLS", "");
        if (raw.isBlank()) {
            return new HttpPeerClient(List.of());
        }

        List<String> urls = Arrays.stream(raw.split(","))
                .map(String::strip)
                .filter(s -> !s.isEmpty())
                .toList();

        return new HttpPeerClient(urls);
    }

    @Override
    public Optional<BookBundle> fetchFromPeer(int bookId) {
        for (String peer : peers) {
            try {
                URI uri = URI.create(peer + "/ingest/books/" + bookId + "/bundle");
                HttpRequest request = HttpRequest.newBuilder(uri)
                        .timeout(Duration.ofSeconds(10))
                        .GET()
                        .build();

                HttpResponse<String> response = httpClient.send(
                        request,
                        HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
                );

                if (response.statusCode() == 200) {
                    BookBundle bundle = JSON.fromJson(
                            response.body(),
                            BookBundle.class
                    );
                    if (bundle != null
                            && bundle.bookId() == bookId
                            && bundle.manifest() != null) {
                        return Optional.of(bundle);
                    }
                }
            } catch (Exception ignored) {
            }
        }
        return Optional.empty();
    }

    @Override
    public int replicateToPeers(BookBundle bundle) {
        if (bundle == null || peers.isEmpty()) {
            return 0;
        }

        String payload = JSON.toJson(bundle);
        int replicatedCount = 0;

        for (String peer : peers) {
            try {
                URI uri = URI.create(
                        peer + "/ingest/books/" + bundle.bookId() + "/replica"
                );
                HttpRequest request = HttpRequest.newBuilder(uri)
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/json")
                        .PUT(HttpRequest.BodyPublishers.ofString(
                                payload,
                                StandardCharsets.UTF_8
                        ))
                        .build();

                HttpResponse<String> response = httpClient.send(
                        request,
                        HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
                );

                if (response.statusCode() == 200 || response.statusCode() == 201) {
                    replicatedCount++;
                }
            } catch (Exception ignored) {
            }
        }

        return replicatedCount;
    }

    @Override
    public List<String> peerUrls() {
        return peers;
    }

    private static String trimTrailingSlash(String url) {
        return url.endsWith("/")
                ? url.substring(0, url.length() - 1)
                : url;
    }
}
