package com.mindsweeper.search;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

public class DatamartStore implements SearchDataStore {
    private static final Gson JSON = new Gson();
    private static final Type INDEX_TYPE = new TypeToken<Map<String, List<Integer>>>() {}.getType();

    private static final Map<String, String> LANGUAGE_TO_ISO = Map.ofEntries(
            Map.entry("english", "en"), Map.entry("en", "en"),
            Map.entry("spanish", "es"), Map.entry("es", "es"),
            Map.entry("french", "fr"), Map.entry("fr", "fr"),
            Map.entry("german", "de"), Map.entry("de", "de"),
            Map.entry("italian", "it"), Map.entry("it", "it"),
            Map.entry("portuguese", "pt"), Map.entry("pt", "pt"),
            Map.entry("dutch", "nl"), Map.entry("nl", "nl"),
            Map.entry("latin", "la"), Map.entry("la", "la")
    );

    private final Path metadataDbPath;
    private final Path invertedIndexPath;
    private final String jdbcUrl;

    private final Object indexLock = new Object();
    private volatile IndexSnapshot currentSnapshot = IndexSnapshot.empty();

    public record BookRecord(
            int book_id,
            String title,
            String author,
            String language,
            Integer year
    ) implements java.io.Serializable {}

    public record FilterOptions(
            List<String> authors,
            List<String> languages,
            List<Integer> years
    ) implements java.io.Serializable {}

    public record StoreStats(
            int indexed_books,
            int indexed_terms,
            boolean metadata_db_available,
            boolean inverted_index_available
    ) implements java.io.Serializable {}

    private record IndexSnapshot(
            long lastModifiedMillis,
            long fileSize,
            Map<String, Set<Integer>> postings
    ) {
        static IndexSnapshot empty() {
            return new IndexSnapshot(-1L, -1L, Map.of());
        }
    }

    public DatamartStore(Path datamartDir) {
        this(datamartDir.resolve("metadata.db"), datamartDir.resolve("inverted_index.json"));
    }

    public DatamartStore(Path metadataDbPath, Path invertedIndexPath) {
        this.metadataDbPath = metadataDbPath.toAbsolutePath().normalize();
        this.invertedIndexPath = invertedIndexPath.toAbsolutePath().normalize();
        this.jdbcUrl = "jdbc:sqlite:" + this.metadataDbPath;
    }

    @Override
    public Set<Integer> getPostings(String term) throws IOException {
        Map<String, Set<Integer>> index = loadOrRefreshIndex();
        if (term == null) {
            return Set.of();
        }
        return index.getOrDefault(term.toLowerCase(Locale.ROOT), Set.of());
    }

    public Map<String, List<Integer>> getAllPostings() throws IOException {
        Map<String, Set<Integer>> index = loadOrRefreshIndex();
        Map<String, List<Integer>> result = new LinkedHashMap<>();
        for (Map.Entry<String, Set<Integer>> entry : index.entrySet()) {
            List<Integer> ids = new ArrayList<>(entry.getValue());
            Collections.sort(ids);
            result.put(entry.getKey(), List.copyOf(ids));
        }
        return result;
    }

    @Override
    public Map<Integer, BookRecord> getBooksByIds(Collection<Integer> bookIds) throws SQLException {
        if (bookIds == null || bookIds.isEmpty() || !Files.isRegularFile(metadataDbPath)) {
            return Map.of();
        }

        Map<Integer, BookRecord> result = new HashMap<>();
        List<Integer> ids = new ArrayList<>(bookIds);
        try (Connection conn = openConnection()) {
            boolean hasYear = hasYearColumn(conn);
            int batchSize = 800;
            for (int start = 0; start < ids.size(); start += batchSize) {
                List<Integer> batch = ids.subList(start, Math.min(start + batchSize, ids.size()));
                String placeholders = String.join(",", Collections.nCopies(batch.size(), "?"));
                String sql = hasYear
                        ? "SELECT book_id, title, author, language, year FROM books WHERE book_id IN (" + placeholders + ")"
                        : "SELECT book_id, title, author, language FROM books WHERE book_id IN (" + placeholders + ")";

                try (PreparedStatement stmt = conn.prepareStatement(sql)) {
                    for (int i = 0; i < batch.size(); i++) {
                        stmt.setInt(i + 1, batch.get(i));
                    }
                    try (ResultSet rs = stmt.executeQuery()) {
                        while (rs.next()) {
                            BookRecord record = mapRow(rs, hasYear);
                            result.put(record.book_id(), record);
                        }
                    }
                }
            }
        }
        return result;
    }

    public Optional<BookRecord> getBookById(int bookId) throws SQLException {
        if (!Files.isRegularFile(metadataDbPath)) {
            return Optional.empty();
        }
        try (Connection conn = openConnection()) {
            boolean hasYear = hasYearColumn(conn);
            String sql = hasYear
                    ? "SELECT book_id, title, author, language, year FROM books WHERE book_id = ?"
                    : "SELECT book_id, title, author, language FROM books WHERE book_id = ?";
            try (PreparedStatement stmt = conn.prepareStatement(sql)) {
                stmt.setInt(1, bookId);
                try (ResultSet rs = stmt.executeQuery()) {
                    return rs.next() ? Optional.of(mapRow(rs, hasYear)) : Optional.empty();
                }
            }
        }
    }

    public Map<Integer, BookRecord> getAllBooks() throws SQLException {
        if (!Files.isRegularFile(metadataDbPath)) {
            return Map.of();
        }

        Map<Integer, BookRecord> result = new HashMap<>();
        try (Connection conn = openConnection()) {
            boolean hasYear = hasYearColumn(conn);
            String sql = hasYear
                    ? "SELECT book_id, title, author, language, year FROM books"
                    : "SELECT book_id, title, author, language FROM books";
            try (PreparedStatement stmt = conn.prepareStatement(sql);
                 ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    BookRecord record = mapRow(rs, hasYear);
                    result.put(record.book_id(), record);
                }
            }
        }
        return result;
    }

    @Override
    public DatamartStore.FilterOptions getAvailableFilters() throws SQLException {
        if (!Files.isRegularFile(metadataDbPath)) {
            return new FilterOptions(List.of(), List.of(), List.of());
        }

        Set<String> authors = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        Set<String> languages = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        Set<Integer> years = new TreeSet<>();

        try (Connection conn = openConnection()) {
            boolean hasYear = hasYearColumn(conn);
            String sql = hasYear ? "SELECT author, language, year FROM books" : "SELECT author, language FROM books";
            try (PreparedStatement stmt = conn.prepareStatement(sql);
                 ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    String author = rs.getString("author");
                    if (author != null && !author.isBlank()) {
                        authors.add(author.trim());
                    }

                    String language = normalizeLanguageCode(rs.getString("language"));
                    if (!language.isBlank()) {
                        languages.add(language);
                    }

                    if (hasYear) {
                        int year = rs.getInt("year");
                        if (!rs.wasNull() && year > 0) {
                            years.add(year);
                        }
                    }
                }
            }
        }

        return new FilterOptions(List.copyOf(authors), List.copyOf(languages), List.copyOf(years));
    }

    @Override
    public StoreStats stats() throws IOException, SQLException {
        int terms = loadOrRefreshIndex().size();
        int books = 0;
        boolean dbExists = Files.isRegularFile(metadataDbPath);

        if (dbExists) {
            try (Connection conn = openConnection();
                 PreparedStatement stmt = conn.prepareStatement("SELECT COUNT(*) FROM books");
                 ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    books = rs.getInt(1);
                }
            }
        }

        return new StoreStats(books, terms, dbExists, Files.isRegularFile(invertedIndexPath));
    }

    @Override
    public boolean isReady() throws IOException, SQLException {
        if (!sourceFilesAvailable()) {
            return false;
        }
        StoreStats current = stats();
        return current.metadata_db_available()
                && current.inverted_index_available()
                && current.indexed_books() > 0
                && current.indexed_terms() > 0;
    }

    public boolean sourceFilesAvailable() {
        return Files.isRegularFile(metadataDbPath) && Files.isRegularFile(invertedIndexPath);
    }

    @Override
    public String version() throws IOException {
        if (!sourceFilesAvailable()) {
            return "missing";
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            updateDigest(digest, metadataDbPath);
            digest.update((byte) 0);
            updateDigest(digest, invertedIndexPath);
            return toHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    @Override
    public boolean refreshIfChanged() throws IOException {
        IndexSnapshot before = currentSnapshot;
        loadOrRefreshIndex();
        return before != currentSnapshot;
    }

    public void forceReload() throws IOException {
        synchronized (indexLock) {
            currentSnapshot = IndexSnapshot.empty();
            loadOrRefreshIndex();
        }
    }

    @Override
    public Map<String, Object> diagnostics() throws IOException, SQLException {
        StoreStats current = stats();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("architecture", "local");
        result.put("index_version", version());
        result.put("indexed_books", current.indexed_books());
        result.put("indexed_terms", current.indexed_terms());
        result.put("metadata_db_available", current.metadata_db_available());
        result.put("inverted_index_available", current.inverted_index_available());
        return result;
    }

    @Override
    public void close() {}

    public static String normalizeLanguageCode(String rawLanguage) {
        if (rawLanguage == null || rawLanguage.isBlank()) {
            return "";
        }
        String clean = rawLanguage.trim().toLowerCase(Locale.ROOT);
        return LANGUAGE_TO_ISO.getOrDefault(clean, clean);
    }

    private Map<String, Set<Integer>> loadOrRefreshIndex() throws IOException {
        if (!Files.isRegularFile(invertedIndexPath)) {
            return Map.of();
        }

        long lastModified = Files.getLastModifiedTime(invertedIndexPath).toMillis();
        long size = Files.size(invertedIndexPath);
        IndexSnapshot snapshot = currentSnapshot;
        if (snapshot.lastModifiedMillis() == lastModified && snapshot.fileSize() == size) {
            return snapshot.postings();
        }

        synchronized (indexLock) {
            snapshot = currentSnapshot;
            if (snapshot.lastModifiedMillis() == lastModified && snapshot.fileSize() == size) {
                return snapshot.postings();
            }

            try (Reader reader = Files.newBufferedReader(invertedIndexPath, StandardCharsets.UTF_8)) {
                Map<String, List<Integer>> raw = JSON.fromJson(reader, INDEX_TYPE);
                if (raw == null || raw.isEmpty()) {
                    currentSnapshot = new IndexSnapshot(lastModified, size, Map.of());
                    return Map.of();
                }

                Map<String, Set<Integer>> immutableIndex = new HashMap<>(raw.size() * 2);
                for (Map.Entry<String, List<Integer>> entry : raw.entrySet()) {
                    if (entry.getKey() != null && entry.getValue() != null) {
                        immutableIndex.put(
                                entry.getKey().toLowerCase(Locale.ROOT),
                                Set.copyOf(entry.getValue())
                        );
                    }
                }

                Map<String, Set<Integer>> published = Collections.unmodifiableMap(immutableIndex);
                currentSnapshot = new IndexSnapshot(lastModified, size, published);
                return published;
            }
        }
    }

    private Connection openConnection() throws SQLException {
        Connection conn = DriverManager.getConnection(jdbcUrl);
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("PRAGMA query_only = ON");
            stmt.execute("PRAGMA busy_timeout = 3000");
        } catch (SQLException ignored) {
        }
        return conn;
    }

    private static boolean hasYearColumn(Connection conn) throws SQLException {
        try (PreparedStatement stmt = conn.prepareStatement("PRAGMA table_info(books)");
             ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                if ("year".equalsIgnoreCase(rs.getString("name"))) {
                    return true;
                }
            }
        }
        return false;
    }

    private static BookRecord mapRow(ResultSet rs, boolean hasYear) throws SQLException {
        int id = rs.getInt("book_id");
        String title = Optional.ofNullable(rs.getString("title")).orElse("");
        String author = Optional.ofNullable(rs.getString("author")).orElse("");
        String language = normalizeLanguageCode(rs.getString("language"));

        Integer year = null;
        if (hasYear) {
            int value = rs.getInt("year");
            if (!rs.wasNull() && value > 0) {
                year = value;
            }
        }
        return new BookRecord(id, title, author, language, year);
    }

    private static void updateDigest(MessageDigest digest, Path file) throws IOException {
        try (InputStream input = Files.newInputStream(file)) {
            byte[] buffer = new byte[1024 * 1024];
            int read;
            while ((read = input.read(buffer)) >= 0) {
                if (read > 0) {
                    digest.update(buffer, 0, read);
                }
            }
        }
    }

    private static String toHex(byte[] bytes) {
        StringBuilder result = new StringBuilder(bytes.length * 2);
        for (byte value : bytes) {
            result.append(String.format(Locale.ROOT, "%02x", value));
        }
        return result.toString();
    }
}
