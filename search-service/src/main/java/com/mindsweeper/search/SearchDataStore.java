package com.mindsweeper.search;

import java.io.IOException;
import java.sql.SQLException;
import java.util.Collection;
import java.util.Map;
import java.util.Set;

public interface SearchDataStore {
    Set<Integer> getPostings(String term) throws IOException;

    Map<Integer, DatamartStore.BookRecord> getBooksByIds(Collection<Integer> bookIds)
            throws SQLException;

    DatamartStore.FilterOptions getAvailableFilters() throws SQLException;

    DatamartStore.StoreStats stats() throws IOException, SQLException;

    boolean isReady() throws IOException, SQLException;

    String version() throws IOException;

    boolean refreshIfChanged() throws IOException, SQLException;

    default void beginRead() {}

    default void endRead() {}

    Map<String, Object> diagnostics() throws IOException, SQLException;

    void close();
}
