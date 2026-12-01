package com.mindsweeper.control.config;

import java.net.URI;
import java.net.InetAddress;
import java.util.Map;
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

    public static ControlConfig from(Map<String, String> env) {

        String host;

        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "localhost";
        }

        String node = env.getOrDefault("NODE_ID", host);

        String port = env.getOrDefault(
                "CONTROL_PORT", "7004"
        );

        URI uri = URI.create(
                env.getOrDefault(
                        "CONSUL_URL",
                        "http://localhost:8500"
                )
        );

        if (uri.getHost() == null
                || !Set.of("http", "https").contains(uri.getScheme())
                || uri.getRawQuery() != null
                || uri.getFragment() != null
                || uri.getUserInfo() != null
                || !(uri.getPath().isEmpty()
                     || uri.getPath().equals("/"))) {

            throw new IllegalArgumentException(
                    "CONSUL_URL must be an HTTP(S) origin"
            );
        }

        String prefix = env.getOrDefault(
                "CONTROL_STATE_PREFIX",
                "mindsweeper/control/books"
        );

        if (!prefix.matches(
                "[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*")) {

            throw new IllegalArgumentException(
                    "Invalid state prefix"
            );
        }

        return new ControlConfig(
                uri,
                env.getOrDefault("CONSUL_HTTP_TOKEN", ""),
                node,
                env.getOrDefault(
                        "WORKER_ID",
                        "control-" + node + "-" + port
                ),
                prefix
        );
    }
}
