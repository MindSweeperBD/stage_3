package com.mindsweeper.search;

import io.javalin.Javalin;

import java.nio.file.Path;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class Main {
    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("SEARCH_PORT", "7003"));
        String architecture = System.getenv().getOrDefault("SEARCH_ARCHITECTURE", "local").trim().toLowerCase();
        String role = System.getenv().getOrDefault("WORKER_ROLE", "search").trim().toLowerCase();
        if (!role.equals("search")) {
            throw new IllegalStateException("search-service must be started with WORKER_ROLE=search; " +
                    "the other roles are supplied by the crawler/indexer modules on the same worker");
        }

        Path datamartRoot = Path.of(System.getenv().getOrDefault("DATAMART_PATH", "book_datamart"));
        Path metadataDbPath = Path.of(System.getenv().getOrDefault(
                "METADATA_DB_PATH", datamartRoot.resolve("metadata.db").toString()));
        Path invertedIndexPath = Path.of(System.getenv().getOrDefault(
                "INVERTED_INDEX_PATH", datamartRoot.resolve("inverted_index.json").toString()));

        DatamartStore localSource = new DatamartStore(metadataDbPath, invertedIndexPath);
        SearchDataStore store;
        if (architecture.equals("local") || architecture.equals("a")) {
            architecture = "local";
            store = localSource;
        } else if (architecture.equals("hazelcast") || architecture.equals("b")) {
            architecture = "hazelcast";
            store = new HazelcastSearchStore(localSource);
        } else {
            throw new IllegalArgumentException("SEARCH_ARCHITECTURE must be 'local' or 'hazelcast'");
        }

        WorkerIdentity identity = WorkerIdentity.fromEnvironment(architecture);
        SearchEngine engine = new SearchEngine(store);
        String internalToken = System.getenv().getOrDefault("INTERNAL_API_TOKEN", "");
        Javalin server = new App(store, engine, identity, internalToken).createServer().start(port);

        ConsulRegistrar registrar = null;
        if (Boolean.parseBoolean(System.getenv().getOrDefault("CONSUL_ENABLED", "false"))) {
            registrar = new ConsulRegistrar(identity, port);
            try {
                registrar.register();
            } catch (Exception e) {
                boolean required = Boolean.parseBoolean(System.getenv().getOrDefault("CONSUL_REQUIRED", "true"));
                if (required) {
                    server.stop();
                    store.close();
                    throw e;
                }
                System.err.println("[Consul] registration failed; service continues without discovery: " + e.getMessage());
            }
        }

        int refreshSeconds = Integer.parseInt(System.getenv().getOrDefault("SEARCH_REFRESH_SECONDS", "10"));
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "search-index-refresh");
            thread.setDaemon(true);
            return thread;
        });
        if (refreshSeconds > 0) {
            scheduler.scheduleWithFixedDelay(() -> {
                try {
                    if (store.refreshIfChanged()) {
                        System.out.printf("[SearchIndex] refreshed instance=%s version=%s%n",
                                identity.instanceId(), store.version());
                    }
                } catch (Exception e) {
                    System.err.println("[SearchIndex] refresh failed: " + e.getMessage());
                }
            }, refreshSeconds, refreshSeconds, TimeUnit.SECONDS);
        }

        ConsulRegistrar finalRegistrar = registrar;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            scheduler.shutdownNow();
            if (finalRegistrar != null) {
                finalRegistrar.close();
            }
            server.stop();
            store.close();
        }, "search-shutdown"));

        System.out.printf("[SearchService] started port=%d architecture=%s node=%s worker=%s instance=%s hazelcastMembers=%d%n",
                port, architecture, identity.nodeId(), identity.workerId(), identity.instanceId(),
                store instanceof HazelcastSearchStore ?
                        ((HazelcastSearchStore) store).diagnostics().getOrDefault("member_count", 0) : 0);
    }
}
