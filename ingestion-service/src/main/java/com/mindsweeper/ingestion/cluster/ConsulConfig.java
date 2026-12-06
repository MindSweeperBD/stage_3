package com.mindsweeper.ingestion.cluster;

import com.mindsweeper.ingestion.worker.WorkerContext;

import java.util.Map;
import java.util.Objects;

public record ConsulConfig(
        boolean enabled,
        boolean required,
        String baseUrl,
        String serviceName,
        String serviceId,
        String advertiseHost,
        int port,
        String token,
        String checkInterval,
        String checkTimeout,
        String deregisterAfter
) {

    public static ConsulConfig fromEnvironment(
            WorkerContext workerContext,
            int port
    ) {
        return from(System.getenv(), workerContext, port);
    }

    public static ConsulConfig from(
            Map<String, String> env,
            WorkerContext workerContext,
            int port
    ) {
        Objects.requireNonNull(env);
        Objects.requireNonNull(workerContext);

        boolean enabled = Boolean.parseBoolean(
                env.getOrDefault("CONSUL_ENABLED", "false")
        );
        boolean required = Boolean.parseBoolean(
                env.getOrDefault("CONSUL_REQUIRED", "false")
        );
        String baseUrl = normalizeBaseUrl(resolveConsulAddress(env));
        String serviceName = nonBlankOrDefault(
                env.get("CONSUL_SERVICE_NAME"),
                "ingestion"
        );
        String serviceId = nonBlankOrDefault(
                env.get("CONSUL_SERVICE_ID"),
                workerContext.workerId()
        );
        String advertiseHost = nonBlankOrDefault(
                env.get("INGESTION_ADVERTISE_HOST"),
                workerContext.nodeId()
        );
        String token = env.getOrDefault("CONSUL_HTTP_TOKEN", "").strip();
        String checkInterval = nonBlankOrDefault(
                env.get("CONSUL_CHECK_INTERVAL"),
                "5s"
        );
        String checkTimeout = nonBlankOrDefault(
                env.get("CONSUL_CHECK_TIMEOUT"),
                "2s"
        );
        String deregisterAfter = nonBlankOrDefault(
                env.get("CONSUL_DEREGISTER_AFTER"),
                "1m"
        );

        return new ConsulConfig(
                enabled,
                required,
                baseUrl,
                serviceName,
                serviceId,
                advertiseHost,
                port,
                token,
                checkInterval,
                checkTimeout,
                deregisterAfter
        );
    }

    private static String resolveConsulAddress(Map<String, String> env) {
        String consulUrl = env.get("CONSUL_URL");
        if (consulUrl != null && !consulUrl.isBlank()) {
            return consulUrl;
        }

        String consulHttpAddr = env.get("CONSUL_HTTP_ADDR");
        if (consulHttpAddr != null && !consulHttpAddr.isBlank()) {
            return consulHttpAddr;
        }

        return "http://127.0.0.1:8500";
    }

    private static String nonBlankOrDefault(String value, String defaultValue) {
        return (value == null || value.isBlank())
                ? defaultValue
                : value.strip();
    }

    private static String normalizeBaseUrl(String raw) {
        String value = raw.strip();
        if (!value.startsWith("http://") && !value.startsWith("https://")) {
            value = "http://" + value;
        }
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        return value;
    }
}
