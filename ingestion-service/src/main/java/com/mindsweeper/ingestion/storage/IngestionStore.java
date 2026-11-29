package com.mindsweeper.ingestion.storage;

import com.google.gson.Gson;
import com.google.gson.JsonSyntaxException;
import com.mindsweeper.ingestion.BookDownloader;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;

public class IngestionStore {

    private static final String HEADER_FILE = "header.txt";
    private static final String BODY_FILE = "body.txt";
    private static final String MANIFEST_FILE = ".manifest.json";
    private static final String COMPLETE_FILE = ".complete";

    private static final Gson JSON = new Gson();

    private final Path root;
    private final ChecksumCalculator checksumCalculator;

    public IngestionStore(Path root) {
        this(root, new Sha256ChecksumCalculator());
    }

    public IngestionStore(
            Path root,
            ChecksumCalculator checksumCalculator
    ) {
        this.root = Objects.requireNonNull(root).toAbsolutePath().normalize();
        this.checksumCalculator = Objects.requireNonNull(checksumCalculator);
    }

    public Path bookDir(int id) {
        return root.resolve(Integer.toString(id));
    }

    public boolean isComplete(int id) {

        Path directory = bookDir(id);

        try {

            return Files.isRegularFile(
                    directory.resolve(COMPLETE_FILE)
            )
            && Files.isRegularFile(
                    directory.resolve(HEADER_FILE)
            )
            && Files.isRegularFile(
                    directory.resolve(BODY_FILE)
            )
            && Files.size(
                    directory.resolve(BODY_FILE)
            ) > 0;

        } catch (IOException e) {
            return false;
        }
    }

    public synchronized Path save(
            int id,
            BookDownloader.Book book
    ) throws IOException {

        if (isComplete(id)) {
            return bookDir(id);
        }

        validateBookContent(book);

        BookManifest manifest = createManifest(
                id,
                book.header(),
                book.body(),
                System.currentTimeMillis()
        );

        return persistAtomically(
                id,
                book.header(),
                book.body(),
                manifest
        );
    }

    public synchronized Path saveBundle(
            BookBundle bundle
    ) throws IOException {

        validateBundle(bundle);

        if (isComplete(bundle.bookId()) && verify(bundle.bookId()).valid()) {
            return bookDir(bundle.bookId());
        }

        return persistAtomically(
                bundle.bookId(),
                bundle.header(),
                bundle.body(),
                bundle.manifest()
        );
    }

    public BookDownloader.Book readBook(int id) throws IOException {

        if (!isComplete(id)) {
            throw new NoSuchFileException("Book " + id + " is not available");
        }

        Path directory = bookDir(id);

        String header = Files.readString(
                directory.resolve(HEADER_FILE),
                StandardCharsets.UTF_8
        );

        String body = Files.readString(
                directory.resolve(BODY_FILE),
                StandardCharsets.UTF_8
        );

        return new BookDownloader.Book(header, body);
    }

    public BookManifest readManifest(int id) throws IOException {

        Path manifestPath = bookDir(id).resolve(MANIFEST_FILE);

        if (!Files.isRegularFile(manifestPath)) {
            throw new NoSuchFileException(
                    "Manifest for book " + id + " does not exist"
            );
        }

        try {
            String raw = Files.readString(manifestPath, StandardCharsets.UTF_8);
            BookManifest manifest = JSON.fromJson(raw, BookManifest.class);

            if (manifest == null || manifest.bookId() != id) {
                throw new IOException("Invalid manifest content for book " + id);
            }

            return manifest;
        } catch (JsonSyntaxException e) {
            throw new IOException("Corrupted manifest JSON for book " + id, e);
        }
    }

    public BookBundle readBundle(int id) throws IOException {

        BookDownloader.Book book = readBook(id);
        BookManifest manifest = readManifest(id);

        return new BookBundle(
                id,
                book.header(),
                book.body(),
                manifest
        );
    }

    public IntegrityResult verify(int id) {

        if (!isComplete(id)) {
            return new IntegrityResult(
                    id,
                    false,
                    "incomplete_or_missing_files",
                    null,
                    null,
                    null,
                    null
            );
        }

        try {
            BookManifest manifest = readManifest(id);
            BookDownloader.Book book = readBook(id);

            String actualHeaderSha = checksumCalculator.compute(book.header());
            String actualBodySha = checksumCalculator.compute(book.body());

            long actualHeaderBytes = book.header()
                    .getBytes(StandardCharsets.UTF_8).length;
            long actualBodyBytes = book.body()
                    .getBytes(StandardCharsets.UTF_8).length;

            boolean headerMatch = Objects.equals(
                    manifest.headerSha256(),
                    actualHeaderSha
            ) && manifest.headerBytes() == actualHeaderBytes;

            boolean bodyMatch = Objects.equals(
                    manifest.bodySha256(),
                    actualBodySha
            ) && manifest.bodyBytes() == actualBodyBytes;

            boolean valid = headerMatch && bodyMatch;
            String status = valid ? "verified" : "checksum_mismatch";

            return new IntegrityResult(
                    id,
                    valid,
                    status,
                    manifest.headerSha256(),
                    actualHeaderSha,
                    manifest.bodySha256(),
                    actualBodySha
            );

        } catch (IOException e) {
            return new IntegrityResult(
                    id,
                    false,
                    "manifest_missing_or_corrupted",
                    null,
                    null,
                    null,
                    null
            );
        }
    }

    public List<IntegrityResult> verifyAll() throws IOException {

        if (!Files.isDirectory(root)) {
            return List.of();
        }

        try (Stream<Path> stream = Files.list(root)) {

            return stream
                    .filter(Files::isDirectory)
                    .map(path -> path.getFileName().toString())
                    .map(this::parseIdOrNegative)
                    .filter(id -> id > 0)
                    .sorted()
                    .map(this::verify)
                    .toList();
        }
    }

    private BookManifest createManifest(
            int id,
            String header,
            String body,
            long createdAt
    ) {

        String headerSha = checksumCalculator.compute(header);
        String bodySha = checksumCalculator.compute(body);

        long headerBytes = header.getBytes(StandardCharsets.UTF_8).length;
        long bodyBytes = body.getBytes(StandardCharsets.UTF_8).length;

        return new BookManifest(
                id,
                headerSha,
                bodySha,
                headerBytes,
                bodyBytes,
                createdAt
        );
    }

    private void validateBookContent(BookDownloader.Book book)
            throws IOException {

        if (book == null
                || book.header() == null
                || book.body() == null
                || book.body().isBlank()) {

            throw new IOException("Invalid book content");
        }
    }

    private void validateBundle(BookBundle bundle) throws IOException {

        if (bundle == null
                || bundle.bookId() <= 0
                || bundle.manifest() == null
                || bundle.manifest().bookId() != bundle.bookId()) {

            throw new IOException("Invalid book bundle");
        }

        validateBookContent(
                new BookDownloader.Book(bundle.header(), bundle.body())
        );

        BookManifest expected = createManifest(
                bundle.bookId(),
                bundle.header(),
                bundle.body(),
                bundle.manifest().createdAt()
        );

        BookManifest provided = bundle.manifest();

        if (!Objects.equals(expected.headerSha256(), provided.headerSha256())
                || !Objects.equals(expected.bodySha256(), provided.bodySha256())
                || expected.headerBytes() != provided.headerBytes()
                || expected.bodyBytes() != provided.bodyBytes()) {

            throw new IOException(
                    "Bundle checksum verification failed for book " +
                    bundle.bookId()
            );
        }
    }

    private Path persistAtomically(
            int id,
            String header,
            String body,
            BookManifest manifest
    ) throws IOException {

        Path directory = bookDir(id);

        Files.createDirectories(directory);

        Files.deleteIfExists(
                directory.resolve(COMPLETE_FILE)
        );

        writeAtomically(
                directory,
                "header-",
                HEADER_FILE,
                header
        );

        writeAtomically(
                directory,
                "body-",
                BODY_FILE,
                body
        );

        writeAtomically(
                directory,
                "manifest-",
                MANIFEST_FILE,
                JSON.toJson(manifest)
        );

        writeAtomically(
                directory,
                "complete-",
                COMPLETE_FILE,
                "complete\n"
        );

        return directory;
    }

    private static void writeAtomically(
            Path directory,
            String tempPrefix,
            String targetFileName,
            String content
    ) throws IOException {

        Path tempFile = Files.createTempFile(
                directory,
                tempPrefix,
                ".tmp"
        );

        try {
            Files.writeString(
                    tempFile,
                    content,
                    StandardCharsets.UTF_8
            );

            move(
                    tempFile,
                    directory.resolve(targetFileName)
            );
        } finally {
            Files.deleteIfExists(tempFile);
        }
    }

    private static void move(
            Path source,
            Path destination
    ) throws IOException {

        try {

            Files.move(
                    source,
                    destination,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING
            );

        } catch (AtomicMoveNotSupportedException e) {

            Files.move(
                    source,
                    destination,
                    StandardCopyOption.REPLACE_EXISTING
            );
        }
    }

    public List<Integer> list() throws IOException {

        if (!Files.isDirectory(root)) {
            return List.of();
        }

        try (Stream<Path> stream = Files.list(root)) {

            return stream
                    .filter(Files::isDirectory)
                    .map(path ->
                            path.getFileName().toString()
                    )
                    .map(this::parseIdOrNegative)
                    .filter(id ->
                            id > 0 && isComplete(id)
                    )
                    .sorted()
                    .toList();
        }
    }

    private int parseIdOrNegative(String name) {
        try {
            return Integer.parseInt(name);
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    public record StorageStats(
            long books,
            long files,
            long directories,
            long bytes
    ) {}

    public StorageStats stats() throws IOException {

        if (!Files.exists(root)) {
            return new StorageStats(0, 0, 0, 0);
        }

        long files = 0;
        long directories = 0;
        long bytes = 0;

        try (Stream<Path> stream = Files.walk(root)) {

            for (Path path :
                    (Iterable<Path>) stream::iterator) {

                if (Files.isDirectory(path)) {

                    directories++;

                } else if (Files.isRegularFile(path)) {

                    files++;
                    bytes += Files.size(path);
                }
            }
        }

        return new StorageStats(
                list().size(),
                files,
                directories,
                bytes
        );
    }
}
