package com.mindsweeper.indexing;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.UUID;

public final class BookBundleReceiver {

    private final URI ingestionBaseUri;
    private final Path datalakePath;
    private final HttpClient httpClient;
    private final Gson gson;

    public BookBundleReceiver(
            String ingestionBaseUrl,
            Path datalakePath
    ) {
        this.ingestionBaseUri = normalizeBaseUri(ingestionBaseUrl);
        this.datalakePath = datalakePath.toAbsolutePath().normalize();

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();

        this.gson = new Gson();
    }

    public synchronized boolean receiveBook(
            int bookId,
            String bundleUrl
    ) throws IOException, InterruptedException {

        if (bookId <= 0) {
            throw new IllegalArgumentException(
                    "Book ID must be positive"
            );
        }

        URI bundleUri = resolveBundleUri(bookId, bundleUrl);

        HttpRequest request = HttpRequest.newBuilder()
                .uri(bundleUri)
                .timeout(Duration.ofSeconds(30))
                .GET()
                .build();

        HttpResponse<String> response = httpClient.send(
                request,
                HttpResponse.BodyHandlers.ofString(
                        StandardCharsets.UTF_8
                )
        );

        if (response.statusCode() != 200) {
            throw new IOException(
                    "Ingestion returned HTTP "
                            + response.statusCode()
                            + " when downloading book "
                            + bookId
            );
        }

        BookBundle bundle;

        try {
            bundle = gson.fromJson(
                    response.body(),
                    BookBundle.class
            );
        } catch (JsonParseException e) {
            throw new IOException(
                    "Invalid bundle JSON received from Ingestion",
                    e
            );
        }

        validateBundle(bookId, bundle);

        Files.createDirectories(datalakePath);

        Path targetDirectory = datalakePath.resolve(
                Integer.toString(bookId)
        );

        if (hasSameCompleteBundle(targetDirectory, bundle.manifest())) {
            return false;
        }

        storeBundle(targetDirectory, bundle);

        return true;
    }

    private URI resolveBundleUri(
            int bookId,
            String bundleUrl
    ) throws IOException {

        if (bundleUrl == null || bundleUrl.isBlank()) {
            throw new IOException("Bundle URL is missing");
        }

        URI suppliedUri;

        try {
            suppliedUri = URI.create(bundleUrl.trim());
        } catch (IllegalArgumentException e) {
            throw new IOException("Invalid bundle URL", e);
        }

        URI resolvedUri;

        if (suppliedUri.isAbsolute()) {
            // Ingestion has provided the complete URL.
            resolvedUri = suppliedUri;
        } else {
            // Relative URLs require a configured Ingestion base URL.
            if (suppliedUri.getRawAuthority() != null
                    || ingestionBaseUri == null) {
                throw new IOException(
                        "A valid Ingestion base URL is required "
                                + "for relative bundle URLs"
                );
            }

            resolvedUri = ingestionBaseUri.resolve(suppliedUri);
        }

        String scheme = resolvedUri.getScheme();

        if (scheme == null
                || (!scheme.equalsIgnoreCase("http")
                && !scheme.equalsIgnoreCase("https"))) {
            throw new IOException(
                    "Bundle URL must use HTTP or HTTPS"
            );
        }

        if (resolvedUri.getHost() == null
                || resolvedUri.getRawUserInfo() != null
                || resolvedUri.getRawQuery() != null
                || resolvedUri.getRawFragment() != null) {
            throw new IOException("Invalid bundle URL");
        }

        String expectedPath =
                "/ingest/books/" + bookId + "/bundle";

        if (!expectedPath.equals(resolvedUri.getRawPath())) {
            throw new IOException(
                    "Unexpected bundle URL path: "
                            + resolvedUri.getRawPath()
            );
        }

        return resolvedUri;
    }

    private URI normalizeBaseUri(String baseUrl) {

        if (baseUrl == null || baseUrl.isBlank()) {
            return null;
        }

        URI uri = URI.create(baseUrl.trim());

        if (!"http".equalsIgnoreCase(uri.getScheme())
                && !"https".equalsIgnoreCase(uri.getScheme())) {
            throw new IllegalArgumentException(
                    "Ingestion URL must use HTTP or HTTPS"
            );
        }

        if (uri.getHost() == null
                || uri.getRawUserInfo() != null
                || uri.getRawQuery() != null
                || uri.getRawFragment() != null) {
            throw new IllegalArgumentException(
                    "Invalid Ingestion base URL"
            );
        }

        String normalized = baseUrl.trim();

        if (!normalized.endsWith("/")) {
            normalized += "/";
        }

        return URI.create(normalized);
    }

    private void validateBundle(
            int expectedBookId,
            BookBundle bundle
    ) throws IOException {

        if (bundle == null) {
            throw new IOException("Received an empty book bundle");
        }

        if (bundle.bookId() != expectedBookId) {
            throw new IOException(
                    "Bundle book ID does not match the requested ID"
            );
        }

        if (bundle.manifest() == null) {
            throw new IOException("Bundle manifest is missing");
        }

        BookManifest manifest = bundle.manifest();

        if (manifest.bookId() != expectedBookId) {
            throw new IOException(
                    "Manifest book ID does not match the requested ID"
            );
        }

        if (bundle.header() == null || bundle.body() == null) {
            throw new IOException(
                    "Bundle header or body is missing"
            );
        }

        if (bundle.body().isBlank()) {
            throw new IOException("Book body is empty");
        }

        byte[] headerBytes = bundle.header().getBytes(
                StandardCharsets.UTF_8
        );

        byte[] bodyBytes = bundle.body().getBytes(
                StandardCharsets.UTF_8
        );

        if (manifest.headerBytes() != headerBytes.length) {
            throw new IOException(
                    "Header size does not match the manifest"
            );
        }

        if (manifest.bodyBytes() != bodyBytes.length) {
            throw new IOException(
                    "Body size does not match the manifest"
            );
        }

        String headerHash = sha256(headerBytes);
        String bodyHash = sha256(bodyBytes);

        if (!headerHash.equalsIgnoreCase(manifest.headerSha256())) {
            throw new IOException(
                    "Header SHA-256 verification failed"
            );
        }

        if (!bodyHash.equalsIgnoreCase(manifest.bodySha256())) {
            throw new IOException(
                    "Body SHA-256 verification failed"
            );
        }
    }

    private boolean hasSameCompleteBundle(
            Path directory,
            BookManifest incomingManifest
    ) {

        Path completeFile = directory.resolve(".complete");
        Path manifestFile = directory.resolve(".manifest.json");

        if (!Files.isRegularFile(completeFile)
                || !Files.isRegularFile(manifestFile)) {
            return false;
        }

        try {
            String json = Files.readString(
                    manifestFile,
                    StandardCharsets.UTF_8
            );

            BookManifest existingManifest = gson.fromJson(
                    json,
                    BookManifest.class
            );

            return existingManifest != null
                    && existingManifest.bookId() == incomingManifest.bookId()
                    && existingManifest.headerSha256().equalsIgnoreCase(
                    incomingManifest.headerSha256()
            )
                    && existingManifest.bodySha256().equalsIgnoreCase(
                    incomingManifest.bodySha256()
            );

        } catch (IOException | JsonParseException e) {
            return false;
        }
    }

    private void storeBundle(
            Path targetDirectory,
            BookBundle bundle
    ) throws IOException {

        String suffix = UUID.randomUUID().toString();

        Path stagingDirectory = datalakePath.resolve(
                "." + bundle.bookId() + ".incoming-" + suffix
        );

        Path backupDirectory = datalakePath.resolve(
                "." + bundle.bookId() + ".backup-" + suffix
        );

        boolean oldDirectoryMoved = false;

        try {
            Files.createDirectory(stagingDirectory);

            Files.writeString(
                    stagingDirectory.resolve("header.txt"),
                    bundle.header(),
                    StandardCharsets.UTF_8
            );

            Files.writeString(
                    stagingDirectory.resolve("body.txt"),
                    bundle.body(),
                    StandardCharsets.UTF_8
            );

            Files.writeString(
                    stagingDirectory.resolve(".manifest.json"),
                    gson.toJson(bundle.manifest()),
                    StandardCharsets.UTF_8
            );

            Files.createFile(
                    stagingDirectory.resolve(".complete")
            );

            if (Files.exists(targetDirectory)) {
                moveDirectory(targetDirectory, backupDirectory);
                oldDirectoryMoved = true;
            }

            moveDirectory(stagingDirectory, targetDirectory);

            if (oldDirectoryMoved) {
                deleteDirectory(backupDirectory);
            }

        } catch (IOException e) {

            if (oldDirectoryMoved
                    && !Files.exists(targetDirectory)
                    && Files.exists(backupDirectory)) {
                moveDirectory(backupDirectory, targetDirectory);
            }

            throw e;

        } finally {
            if (Files.exists(stagingDirectory)) {
                deleteDirectory(stagingDirectory);
            }
        }
    }

    private void moveDirectory(
            Path source,
            Path destination
    ) throws IOException {

        try {
            Files.move(
                    source,
                    destination,
                    StandardCopyOption.ATOMIC_MOVE
            );
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(source, destination);
        }
    }

    private void deleteDirectory(Path directory) throws IOException {

        if (!Files.exists(directory)) {
            return;
        }

        try (var paths = Files.walk(directory)) {
            for (Path path : paths
                    .sorted((a, b) -> b.getNameCount() - a.getNameCount())
                    .toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private String sha256(byte[] content) throws IOException {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");

            return HexFormat.of().formatHex(
                    digest.digest(content)
            );

        } catch (NoSuchAlgorithmException e) {
            throw new IOException(
                    "SHA-256 algorithm is not available",
                    e
            );
        }
    }

    private record BookBundle(
            int bookId,
            String header,
            String body,
            BookManifest manifest
    ) {}

    private record BookManifest(
            int bookId,
            String headerSha256,
            String bodySha256,
            long headerBytes,
            long bodyBytes,
            long createdAt
    ) {}
}
