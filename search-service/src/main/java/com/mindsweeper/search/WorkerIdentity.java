package com.mindsweeper.search;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.UUID;

public record WorkerIdentity(
        String nodeId,
        String workerId,
        String role,
        String host,
        String instanceId,
        String architecture
) {
    public static WorkerIdentity fromEnvironment(String architecture) {
        String host = env("SEARCH_ADVERTISE_HOST", localHost());
        String nodeId = env("NODE_ID", host);
        String workerId = env("WORKER_ID", nodeId);
        String role = env("WORKER_ROLE", "search");
        String instanceId = env("SEARCH_INSTANCE_ID", workerId + "-search-" + UUID.randomUUID());
        return new WorkerIdentity(nodeId, workerId, role, host, instanceId, architecture);
    }

    private static String localHost() {
        try {
            return InetAddress.getLocalHost().getHostAddress();
        } catch (UnknownHostException e) {
            return "127.0.0.1";
        }
    }

    static String env(String name, String defaultValue) {
        return System.getenv().getOrDefault(name, defaultValue);
    }
}
