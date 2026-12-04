package com.mindsweeper.search;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public class SearchEngine {
    public static final int DEFAULT_OFFSET = 0;
    public static final int DEFAULT_LIMIT = 20;
    public static final int MAX_LIMIT = 100;

    private static final String NON_ALPHANUMERIC_UNICODE = "[^\\p{L}\\p{N}]+";

    private final SearchDataStore store;

    public record SearchQuery(
            String q,
            String author,
            String language,
            Integer year,
            int offset,
            int limit
    ) {}

    public record SearchResponse(
            String query,
            Map<String, Object> filters,
            int total,
            int offset,
            int limit,
            List<DatamartStore.BookRecord> results
    ) {}

    public SearchEngine(SearchDataStore store) {
        this.store = Objects.requireNonNull(store);
    }

    public SearchResponse search(SearchQuery request) throws IOException, SQLException {
        store.beginRead();
        try {
            return searchAtSnapshot(request);
        } finally {
            store.endRead();
        }
    }

    private SearchResponse searchAtSnapshot(SearchQuery request) throws IOException, SQLException {
        if (request.q() == null || request.q().isBlank()) {
            throw new IllegalArgumentException("Parameter 'q' is required and cannot be blank");
        }
        if (request.offset() < 0) {
            throw new IllegalArgumentException("Parameter 'offset' must be >= 0");
        }
        if (request.limit() <= 0 || request.limit() > MAX_LIMIT) {
            throw new IllegalArgumentException("Parameter 'limit' must be between 1 and " + MAX_LIMIT);
        }
        if (request.year() != null && request.year() <= 0) {
            throw new IllegalArgumentException("Parameter 'year' must be a positive integer");
        }

        List<String> terms = tokenize(request.q());
        Map<String, Object> activeFilters = buildActiveFiltersMap(request);
        if (terms.isEmpty()) {
            return emptyResponse(request, activeFilters);
        }

        Map<Integer, Integer> matchCounts = new HashMap<>();
        for (String term : terms) {
            for (Integer bookId : store.getPostings(term)) {
                matchCounts.merge(bookId, 1, Integer::sum);
            }
        }
        if (matchCounts.isEmpty()) {
            return emptyResponse(request, activeFilters);
        }

        Map<Integer, DatamartStore.BookRecord> booksById = store.getBooksByIds(matchCounts.keySet());
        List<DatamartStore.BookRecord> filtered = new ArrayList<>();
        for (Map.Entry<Integer, Integer> entry : matchCounts.entrySet()) {
            DatamartStore.BookRecord book = booksById.get(entry.getKey());
            if (book != null && matchesFilters(book, request)) {
                filtered.add(book);
            }
        }

        filtered.sort((first, second) -> {
            int firstScore = matchCounts.getOrDefault(first.book_id(), 0);
            int secondScore = matchCounts.getOrDefault(second.book_id(), 0);
            if (firstScore != secondScore) {
                return Integer.compare(secondScore, firstScore);
            }

            int firstTitleHits = countTitleMatches(first.title(), terms);
            int secondTitleHits = countTitleMatches(second.title(), terms);
            if (firstTitleHits != secondTitleHits) {
                return Integer.compare(secondTitleHits, firstTitleHits);
            }
            return Integer.compare(first.book_id(), second.book_id());
        });

        int total = filtered.size();
        if (request.offset() >= total) {
            return new SearchResponse(request.q().trim(), activeFilters, total,
                    request.offset(), request.limit(), List.of());
        }

        int end = (int) Math.min((long) request.offset() + request.limit(), total);
        List<DatamartStore.BookRecord> page = List.copyOf(filtered.subList(request.offset(), end));
        return new SearchResponse(request.q().trim(), activeFilters, total,
                request.offset(), request.limit(), page);
    }

    private static SearchResponse emptyResponse(SearchQuery request, Map<String, Object> filters) {
        return new SearchResponse(request.q().trim(), filters, 0,
                request.offset(), request.limit(), List.of());
    }

    public static List<String> tokenize(String text) {
        if (text == null || text.isBlank()) {
            return List.of();
        }
        String normalized = text.toLowerCase(Locale.ROOT)
                .replaceAll(NON_ALPHANUMERIC_UNICODE, " ")
                .trim();
        if (normalized.isEmpty()) {
            return List.of();
        }

        Set<String> uniqueTerms = new LinkedHashSet<>();
        for (String token : normalized.split("\\s+")) {
            if (token.length() > 1) {
                uniqueTerms.add(token);
            }
        }
        return List.copyOf(uniqueTerms);
    }

    private static boolean matchesFilters(DatamartStore.BookRecord book, SearchQuery query) {
        if (query.author() != null && !query.author().isBlank()) {
            String expectedAuthor = query.author().trim().toLowerCase(Locale.ROOT);
            String bookAuthor = book.author() == null ? "" : book.author().toLowerCase(Locale.ROOT);
            if (!bookAuthor.contains(expectedAuthor)) {
                return false;
            }
        }

        if (query.language() != null && !query.language().isBlank()) {
            String expectedLanguage = DatamartStore.normalizeLanguageCode(query.language());
            String bookLanguage = DatamartStore.normalizeLanguageCode(book.language());
            if (!expectedLanguage.equalsIgnoreCase(bookLanguage)) {
                return false;
            }
        }

        return query.year() == null || (book.year() != null && query.year().equals(book.year()));
    }

    private static int countTitleMatches(String title, List<String> terms) {
        if (title == null || title.isBlank()) {
            return 0;
        }
        List<String> titleTokens = tokenize(title);
        int hits = 0;
        for (String term : terms) {
            if (titleTokens.contains(term)) {
                hits++;
            }
        }
        return hits;
    }

    private static Map<String, Object> buildActiveFiltersMap(SearchQuery request) {
        Map<String, Object> filters = new LinkedHashMap<>();
        if (request.author() != null && !request.author().isBlank()) {
            filters.put("author", request.author().trim());
        }
        if (request.language() != null && !request.language().isBlank()) {
            filters.put("language", request.language().trim());
        }
        if (request.year() != null) {
            filters.put("year", request.year());
        }
        return filters;
    }
}
