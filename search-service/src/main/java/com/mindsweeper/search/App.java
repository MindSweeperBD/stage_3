package com.mindsweeper.search;

import com.google.gson.Gson;
import io.javalin.Javalin;
import io.javalin.http.Context;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

public class App {
    private static final Gson JSON = new Gson();

    private final SearchDataStore store;
    private final SearchEngine engine;
    private final WorkerIdentity identity;
    private final String internalToken;
    private volatile String requiredIndexVersion;

    public App(SearchDataStore store, SearchEngine engine) {
        this(store, engine, WorkerIdentity.fromEnvironment(
                        System.getenv().getOrDefault("SEARCH_ARCHITECTURE", "local")),
                System.getenv().getOrDefault("INTERNAL_API_TOKEN", ""));
    }

    public App(SearchDataStore store, SearchEngine engine, WorkerIdentity identity, String internalToken) {
        this.store = store;
        this.engine = engine;
        this.identity = identity;
        this.internalToken = internalToken == null ? "" : internalToken;
        this.requiredIndexVersion = System.getenv().getOrDefault("SEARCH_REQUIRED_INDEX_VERSION", "").trim();
    }

    public Javalin createServer() {
        Javalin app = Javalin.create(config -> {
            config.http.defaultContentType = "application/json";
            config.bundledPlugins.enableCors(cors -> cors.addRule(it -> it.anyHost()));
        });

        configureRequestTracking(app);
        configureRequestLogging(app);

        registerLivenessEndpoint(app);
        registerReadinessEndpoint(app);
        registerStatusEndpoint(app);

        registerSearchEndpoint(app);
        registerBookEndpoint(app);
        registerFiltersEndpoint(app);

        if (!internalToken.isBlank()) {
            registerClusterDiagnosticsEndpoint(app);
            registerIndexReloadEndpoint(app);
        }

        registerInvalidParameterHandler(app);
        registerInternalErrorHandler(app);

        return app;
    }

    private void configureRequestTracking(Javalin app) {
        app.before(ctx -> {
            String requestId = ctx.header("X-Request-ID");
            if (requestId == null || requestId.isBlank()) {
                requestId = UUID.randomUUID().toString();
            }
            ctx.attribute("request_id", requestId);
            ctx.attribute("started_nanos", System.nanoTime());
            ctx.header("X-Request-ID", requestId);
            ctx.header("X-Search-Instance", identity.instanceId());
            ctx.header("X-Worker-ID", identity.workerId());
            ctx.header("X-Node-ID", identity.nodeId());
        });
    }

    private void configureRequestLogging(Javalin app) {
        app.after(ctx -> {
            Long start = ctx.attribute("started_nanos");
            long elapsedMicros = start == null ? -1 : (System.nanoTime() - start) / 1_000;
            System.out.printf("[SearchRequest] request_id=%s instance=%s worker=%s node=%s path=%s elapsed_us=%d%n",
                    ctx.attribute("request_id"), identity.instanceId(), identity.workerId(), identity.nodeId(),
                    ctx.path(), elapsedMicros);
        });
    }

    private void registerLivenessEndpoint(Javalin app) {
        app.get("/health/live", ctx -> json(ctx, 200, Map.of(
                "service", "search",
                "status", "alive",
                "instance_id", identity.instanceId()
        )));
    }

    private void registerReadinessEndpoint(Javalin app) {
        app.get("/health/ready", ctx -> {
            boolean ready;
            Map<String, Object> diagnostics;
            String actualVersion = "unknown";
            try {
                actualVersion = store.version();
                ready = store.isReady()
                        && (requiredIndexVersion.isBlank() || requiredIndexVersion.equals(actualVersion));
                diagnostics = store.diagnostics();
            } catch (Exception e) {
                ready = false;
                diagnostics = Map.of("error", e.getClass().getSimpleName());
            }

            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("service", "search");
            payload.put("status", ready ? "ready" : "not_ready");
            payload.put("instance_id", identity.instanceId());
            payload.put("worker_id", identity.workerId());
            payload.put("node_id", identity.nodeId());
            payload.put("architecture", identity.architecture());
            payload.put("index_version", actualVersion);
            payload.put("required_index_version", requiredIndexVersion);
            payload.put("diagnostics", diagnostics);
            json(ctx, ready ? 200 : 503, payload);
        });
    }

    private void registerStatusEndpoint(Javalin app) {
        app.get("/status", ctx -> {
            DatamartStore.StoreStats stats = store.stats();
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("service", "search");
            payload.put("status", "running");
            payload.put("indexed_books", stats.indexed_books());
            payload.put("indexed_terms", stats.indexed_terms());
            payload.put("metadata_db_available", stats.metadata_db_available());
            payload.put("inverted_index_available", stats.inverted_index_available());
            payload.put("instance_id", identity.instanceId());
            payload.put("worker_id", identity.workerId());
            payload.put("node_id", identity.nodeId());
            payload.put("worker_role", identity.role());
            payload.put("architecture", identity.architecture());
            payload.put("index_version", store.version());
            payload.put("required_index_version", requiredIndexVersion);
            payload.put("ready", store.isReady()
                    && (requiredIndexVersion.isBlank() || requiredIndexVersion.equals(store.version())));
            json(ctx, 200, payload);
        });
    }

    private void registerSearchEndpoint(Javalin app) {
        app.get("/search", ctx -> {
            String q = ctx.queryParam("q");
            String author = ctx.queryParam("author");
            String language = ctx.queryParam("language");
            Integer year = parseOptionalInt(ctx.queryParam("year"), "year");
            int offset = parseOptionalIntOrDefault(
                    ctx.queryParam("offset"), "offset", SearchEngine.DEFAULT_OFFSET);
            int limit = parseOptionalIntOrDefault(
                    ctx.queryParam("limit"), "limit", SearchEngine.DEFAULT_LIMIT);

            SearchEngine.SearchQuery query = new SearchEngine.SearchQuery(
                    q, author, language, year, offset, limit);
            SearchEngine.SearchResponse response = engine.search(query);
            json(ctx, 200, response);
        });
    }

    private void registerBookEndpoint(Javalin app) {
        app.get("/books/{book_id}", ctx -> {
            int bookId = parsePositiveId(ctx.pathParam("book_id"), "book_id");
            store.beginRead();
            try {
                Map<Integer, DatamartStore.BookRecord> found = store.getBooksByIds(java.util.Set.of(bookId));
                DatamartStore.BookRecord book = found.get(bookId);
                if (book == null) {
                    json(ctx, 404, Map.of("error", "book_not_found", "book_id", bookId));
                    return;
                }
                json(ctx, 200, book);
            } finally {
                store.endRead();
            }
        });
    }

    private void registerFiltersEndpoint(Javalin app) {
        app.get("/search/filters", ctx -> {
            store.beginRead();
            try {
                json(ctx, 200, store.getAvailableFilters());
            } finally {
                store.endRead();
            }
        });
    }

    private void registerClusterDiagnosticsEndpoint(Javalin app) {
        app.get("/internal/cluster", ctx -> {
            if (!authorized(ctx)) {
                json(ctx, 403, Map.of("error", "forbidden"));
                return;
            }
            json(ctx, 200, store.diagnostics());
        });
    }

    private void registerIndexReloadEndpoint(Javalin app) {
        app.post("/internal/index/reload", ctx -> {
            if (!authorized(ctx)) {
                json(ctx, 403, Map.of("error", "forbidden"));
                return;
            }
            boolean changed = store.refreshIfChanged();
            String requiredVersion = ctx.header("X-Required-Index-Version");
            if (requiredVersion != null && !requiredVersion.isBlank()) {
                requiredIndexVersion = requiredVersion.trim();
            }
            String actualVersion = store.version();
            boolean ready = store.isReady()
                    && (requiredIndexVersion.isBlank() || requiredIndexVersion.equals(actualVersion));
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("reloaded", changed);
            payload.put("index_version", actualVersion);
            payload.put("required_index_version", requiredIndexVersion);
            payload.put("ready", ready);
            payload.put("instance_id", identity.instanceId());
            json(ctx, ready ? 200 : 409, payload);
        });
    }

    private static void registerInvalidParameterHandler(Javalin app) {
        app.exception(IllegalArgumentException.class, (e, ctx) -> json(ctx, 400, Map.of(
                "error", "invalid_parameter",
                "message", e.getMessage() == null ? "Invalid parameter" : e.getMessage()
        )));
    }

    private static void registerInternalErrorHandler(Javalin app) {
        app.exception(Exception.class, (e, ctx) -> {
            System.err.printf("[SearchError] request_id=%s type=%s message=%s%n",
                    ctx.attribute("request_id"), e.getClass().getName(), e.getMessage());
            json(ctx, 500, Map.of(
                    "error", "internal_error",
                    "message", "Unexpected search-service error"
            ));
        });
    }

    public static void main(String[] args) throws Exception {
        Main.main(args);
    }

    private boolean authorized(Context ctx) {
        String supplied = ctx.header("X-Internal-Token");
        return supplied != null && !supplied.isBlank() && internalToken.equals(supplied);
    }

    private static void json(Context ctx, int status, Object value) {
        ctx.status(status)
                .contentType("application/json")
                .result(JSON.toJson(value));
    }

    private static int parsePositiveId(String value, String paramName) {
        try {
            int id = Integer.parseInt(value);
            if (id > 0) {
                return id;
            }
        } catch (NumberFormatException ignored) {
        }
        throw new IllegalArgumentException(paramName + " must be a positive 32-bit integer");
    }

    private static Integer parseOptionalInt(String value, String paramName) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Parameter '" + paramName + "' must be a valid integer");
        }
    }

    private static int parseOptionalIntOrDefault(String value, String paramName, int defaultValue) {
        Integer parsed = parseOptionalInt(value, paramName);
        return parsed == null ? defaultValue : parsed;
    }
}
