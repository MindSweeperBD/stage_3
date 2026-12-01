package com.mindsweeper.control.state;

import com.google.gson.*;
import com.mindsweeper.control.discovery.ConsulHttp;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Optional;

public final class ConsulVersionedStore {

    public record VersionedValue(
            long version,
            String json
    ) {}

    private final ConsulHttp http;
    private final String prefix;

    public ConsulVersionedStore(
            ConsulHttp http,
            String prefix
    ) {

        if (!prefix.matches(
                "[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*")) {

            throw new IllegalArgumentException(
                    "Invalid prefix"
            );
        }

        this.http = http;
        this.prefix = prefix;
    }

    private String path(int bookId) {

        if (bookId <= 0) {
            throw new IllegalArgumentException(
                    "Invalid book ID"
            );
        }

        return "/v1/kv/" + prefix + "/" + bookId;
    }

    public Optional<VersionedValue> read(int bookId)
            throws IOException, InterruptedException {

        var response = http.request(
                "GET",
                path(bookId) + "?consistent",
                null
        );

        if (response.statusCode() == 404) {
            return Optional.empty();
        }

        var entry = JsonParser.parseString(
                ConsulHttp.requireOk(response)
        ).getAsJsonArray()
                .get(0)
                .getAsJsonObject();

        return Optional.of(
                new VersionedValue(
                        entry.get("ModifyIndex").getAsLong(),
                        new String(
                                Base64.getDecoder().decode(
                                        entry.get("Value")
                                                .getAsString()
                                ),
                                StandardCharsets.UTF_8
                        )
                )
        );
    }

    public boolean compareAndSet(
            int bookId,
            long expectedVersion,
            String json
    ) throws IOException, InterruptedException {

        if (expectedVersion < 0) {
            throw new IllegalArgumentException(
                    "Invalid version"
            );
        }

        JsonParser.parseString(json);

        String result = ConsulHttp.requireOk(
                http.request(
                        "PUT",
                        path(bookId)
                                + "?cas="
                                + expectedVersion,
                        json
                )
        ).trim();

        if (!result.equals("true")
                && !result.equals("false")) {

            throw new IOException(
                    "Unexpected CAS response"
            );
        }

        return Boolean.parseBoolean(result);
    }
}
