package com.mindsweeper.control.state;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

public interface VersionedStore {

    record VersionedValue(
            long version,
            String json
    ) {}

    Optional<VersionedValue> read(int bookId)
            throws IOException, InterruptedException;

    boolean compareAndSet(
            int bookId,
            long expectedVersion,
            String json
    ) throws IOException, InterruptedException;

    List<Integer> listBookIds()
            throws IOException, InterruptedException;
}
