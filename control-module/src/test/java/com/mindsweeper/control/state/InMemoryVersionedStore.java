package com.mindsweeper.control.state;

import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.Optional;

final class InMemoryVersionedStore
        implements VersionedStore {

    private final Map<Integer, VersionedValue> data =
            new HashMap<>();

    private long version = 0;

    @Override
    public synchronized Optional<VersionedValue> read(
            int bookId
    ) {

        return Optional.ofNullable(data.get(bookId));
    }

    @Override
    public synchronized boolean compareAndSet(
            int bookId,
            long expectedVersion,
            String json
    ) {

        VersionedValue current = data.get(bookId);

        long actualVersion = current == null
                ? 0
                : current.version();

        if (actualVersion != expectedVersion) {
            return false;
        }

        data.put(
                bookId,
                new VersionedValue(++version, json)
        );

        return true;
    }
    @Override
        public synchronized List<Integer> listBookIds() {

            return data.keySet()
                    .stream()
                    .sorted()
                    .toList();
        }
}
