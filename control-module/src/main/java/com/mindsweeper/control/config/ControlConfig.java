package com.mindsweeper.control.config;

import java.net.URI;
import java.net.InetAddress;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public record ControlConfig(
        URI consulUrl,
        String token,
        String nodeId,
        String workerId,
        String statePrefix
) {

    public static ControlConfig fromEnvironment() {

        return from(System.getenv());
    }

    public static ControlConfig from(
            Map<String, String> env
    ) {

        Objects.requireNonNull(env);

        String host;

        try {

            host = InetAddress
                    .getLocalHost()
                    .getHostName();

        } catch (Exception e) {

            host = "localhost";
        }

        String node = nonBlankOrDefault(
                env.get("NODE_ID"),
                host
        );

        String port = nonBlankOrDefault(
                env.get("CONTROL_PORT"),
                "7004"
        );

        int portNumber = Integer.parseInt(port);

        if (portNumber < 1 || portNumber > 65535) {

            throw new IllegalArgumentException(
                    "Invalid CONTROL_PORT"
            );
        }

        URI uri = URI.create(
                resolveConsulAddress(env)
        );

        if (uri.getHost() == null
                || uri.getScheme() == null
                || !Set.of("http", "https")
                        .contains(uri.getScheme())
                || uri.getRawQuery() != null
                || uri.getFragment() != null
                || uri.getUserInfo() != null
                || !(uri.getPath().isEmpty()
                     || uri.getPath().equals("/"))) {

            throw new IllegalArgumentException(
                    "Consul address must be an HTTP(S) origin"
            );
        }

        String prefix = nonBlankOrDefault(
                env.get("CONTROL_STATE_PREFIX"),
                "mindsweeper/control/books"
        );

        if (!prefix.matches(
                "[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*")) {

            throw new IllegalArgumentException(
                    "Invalid state prefix"
            );
        }

        String workerId = nonBlankOrDefault(
                env.get("WORKER_ID"),
                "control-" + node + "-" + port
        );

        return new ControlConfig(
                uri,
                env.getOrDefault(
                        "CONSUL_HTTP_TOKEN",
                        ""
                ).strip(),
                node,
                workerId,
                prefix
        );
    }

    private static String resolveConsulAddress(
            Map<String, String> env
    ) {

        String address = env.get("CONSUL_URL");

        if (address == null || address.isBlank()) {

            address = env.get("CONSUL_HTTP_ADDR");
        }

        if (address == null || address.isBlank()) {

            address = "http://localhost:8500";
        }

        address = address.strip();

        if (!address.startsWith("http://")
                && !address.startsWith("https://")) {

            address = "http://" + address;
        }

        while (address.endsWith("/")) {

            address = address.substring(
                    0,
                    address.length() - 1
            );
        }

        return address;
    }

    private static String nonBlankOrDefault(
            String value,
            String defaultValue
    ) {

        return value == null || value.isBlank()
                ? defaultValue
                : value.strip();
    }
}
