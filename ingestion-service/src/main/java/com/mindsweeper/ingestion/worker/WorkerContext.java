package com.mindsweeper.ingestion.worker;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

public class WorkerContext {

    public static final String INGESTION_ROLE = "ingestion";

    private final String workerId;
    private final String nodeId;
    private final List<RoleChangeListener> listeners =
            new CopyOnWriteArrayList<>();

    private volatile String currentRole;
    private volatile boolean enabled;
    private volatile long updatedAt;

    public record WorkerInfo(
            String workerId,
            String nodeId,
            String currentRole,
            String serviceCapability,
            boolean enabled,
            boolean ingestionActive,
            long updatedAt
    ) {}

    public WorkerContext(
            String workerId,
            String nodeId,
            String initialRole,
            boolean enabled
    ) {
        this.workerId = requireNonBlank(workerId, "workerId");
        this.nodeId = requireNonBlank(nodeId, "nodeId");
        this.currentRole = normalizeRole(initialRole);
        this.enabled = enabled;
        this.updatedAt = System.currentTimeMillis();
    }

    public static WorkerContext fromEnvironment() {
        String host = resolveHostName();
        String port = System.getenv().getOrDefault("INGESTION_PORT", "7001");

        String nodeId = System.getenv().getOrDefault("NODE_ID", host);
        String workerId = System.getenv().getOrDefault(
                "WORKER_ID",
                "worker-" + nodeId + "-" + port
        );
        String role = System.getenv().getOrDefault(
                "WORKER_ROLE",
                INGESTION_ROLE
        );
        boolean enabled = Boolean.parseBoolean(
                System.getenv().getOrDefault("WORKER_ENABLED", "true")
        );

        return new WorkerContext(workerId, nodeId, role, enabled);
    }

    public String workerId() {
        return workerId;
    }

    public String nodeId() {
        return nodeId;
    }

    public String currentRole() {
        return currentRole;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public boolean isIngestionActive() {
        return enabled && (
                INGESTION_ROLE.equalsIgnoreCase(currentRole)
                || "all".equalsIgnoreCase(currentRole)
        );
    }

    public synchronized WorkerInfo updateRole(
            String newRole,
            boolean newEnabled
    ) {
        String normalizedRole = normalizeRole(newRole);
        boolean previousActive = isIngestionActive();

        this.currentRole = normalizedRole;
        this.enabled = newEnabled;
        this.updatedAt = System.currentTimeMillis();

        boolean currentActive = isIngestionActive();

        if (previousActive != currentActive) {
            for (RoleChangeListener listener : listeners) {
                listener.onRoleStateChanged(this.currentRole, currentActive);
            }
        }

        return info();
    }

    public void addListener(RoleChangeListener listener) {
        listeners.add(Objects.requireNonNull(listener));
    }

    public void removeListener(RoleChangeListener listener) {
        listeners.remove(listener);
    }

    public WorkerInfo info() {
        return new WorkerInfo(
                workerId,
                nodeId,
                currentRole,
                INGESTION_ROLE,
                enabled,
                isIngestionActive(),
                updatedAt
        );
    }

    private static String normalizeRole(String role) {
        if (role == null || role.isBlank()) {
            throw new IllegalArgumentException("Role cannot be blank");
        }
        return role.strip().toLowerCase();
    }

    private static String requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " cannot be blank");
        }
        return value.strip();
    }

    private static String resolveHostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "localhost";
        }
    }
}
