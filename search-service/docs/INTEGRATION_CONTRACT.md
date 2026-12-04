# Search Service and Datamart Integration Contract

**Version:** 2.0.0  
**Project:** Mindsweeper Stage 3  
**Provider:** Search Service (`com.mindsweeper.search`, default port `7003`)  
**Upstream Producer:** Indexing Service (`com.mindsweeper.indexing`, default port `7002`)  
**Intended Consumers:** Search Front-End, HTTP validation clients, Control Module (`com.mindsweeper.control`, default port `7004`), Nginx reverse proxy, and cluster management components.

---

## 1. Service Overview

The Search Service provides HTTP endpoints for searching indexed books, retrieving book metadata, and exposing operational information.

The service supports two deployment architectures:

- **Architecture A — Local Index:** Each Search Service instance reads a complete local copy of the datamart and maintains its own in-memory search snapshot.
- **Architecture B — Distributed Index:** Search instances use a distributed in-memory index backed by Hazelcast, allowing index data to be distributed across cluster members.

Both architectures must preserve the same externally visible search API and return equivalent search results for the same index version and query.

The Search Service remains logically read-only with respect to the datamart. Index creation and publication remain the responsibility of the Indexing Service.

---

## 2. Datamart Storage Contract

The Indexing Service publishes the datamart consumed by Search Service:

```text
book_datamart/
    metadata.db
    inverted_index.json
```

### 2.1 Metadata Datamart (`metadata.db`)

- **Engine:** SQLite 3.
- **Table:** `books`.
- **Expected columns:**
    - `book_id` (`INTEGER PRIMARY KEY`)
    - `title` (`TEXT NOT NULL`)
    - `author` (`TEXT NOT NULL`)
    - `language` (`TEXT NOT NULL`)
    - `year` (`INTEGER`, optional/nullable for backward compatibility)
    - `body_path` (`TEXT NOT NULL`)

Search Service accesses metadata in read-only mode. SQLite connections use:

```sql
PRAGMA query_only = ON;
PRAGMA busy_timeout = 3000;
```

### 2.2 Inverted Index (`inverted_index.json`)

- **Format:** UTF-8 JSON.
- **Structure:** Mapping from normalized terms (`String`) to lists of `book_id` integers.
- **Tokenization:** Must remain compatible with `com.mindsweeper.indexing.TextNormalizer`:
    1. Convert text to lowercase using `Locale.ROOT`.
    2. Replace sequences of non-Unicode letters or digits with whitespace.
    3. Split by whitespace.
    4. Discard tokens containing only one character.

### 2.3 Architecture-Specific Storage

**Architecture A:**

Each Search Service instance reads a complete local datamart copy. Instances can operate independently and refresh their local index when a new version is published.

**Architecture B:**

The search index is maintained through Hazelcast as a distributed in-memory data structure. Index data is partitioned across cluster members, with backups and replication configured through the Hazelcast deployment settings.

The exact partition count, backup count, and Hazelcast network configuration are deployment parameters rather than fixed HTTP API requirements.

---

## 3. Index Consistency and Publication Visibility

Search requests must observe complete and consistent index states.

### 3.1 Index Publication

The Indexing Service is responsible for publishing datamart updates.

Search Service must not modify the source metadata database or inverted index files.

### 3.2 Architecture A: Local Snapshot

Each instance maintains its own index snapshot.

- The snapshot is immutable while being used by search threads.
- Changes are detected through datamart file metadata and/or version information.
- A refresh replaces the previous snapshot rather than modifying it in place.
- `SEARCH_REFRESH_SECONDS` controls the configured refresh interval.

Multiple instances must converge to the same published index version.

### 3.3 Architecture B: Distributed Snapshot

The distributed index must provide consistent access to the indexed data across Search Service instances.

Hazelcast is responsible for distributing and maintaining the configured in-memory data structures.

When the cluster changes, partition redistribution and backup recovery must preserve index availability and correctness according to the configured Hazelcast settings.

### 3.4 Index Version

Search instances expose their current index version through operational endpoints.

The `SEARCH_REQUIRED_INDEX_VERSION` setting can be used to require a specific version before an instance is considered ready.

An instance whose current version does not match the required version must not report itself as ready.

---

## 4. Configuration Contract

The service is configured through environment variables.

### 4.1 General Configuration

| Variable | Description |
|---|---|
| `SEARCH_PORT` | HTTP listening port. Default: `7003`. |
| `SEARCH_ARCHITECTURE` | Search architecture: `local` or the configured distributed architecture. |
| `SEARCH_INSTANCE_ID` | Unique identifier for the Search Service instance. |
| `NODE_ID` | Identifier of the physical or logical node. |
| `WORKER_ID` | Identifier of the worker running the instance. |
| `WORKER_ROLE` | Role assigned to the worker, normally `search`. |
| `DATAMART_PATH` | Base datamart directory. |
| `METADATA_DB_PATH` | SQLite database path. |
| `INVERTED_INDEX_PATH` | Inverted index file path. |
| `SEARCH_REFRESH_SECONDS` | Configured refresh interval. |
| `SEARCH_REQUIRED_INDEX_VERSION` | Required index version, when configured. |

### 4.2 Service Discovery

The service can integrate with Consul for registration and service discovery.

| Variable | Description |
|---|---|
| `CONSUL_ENABLED` | Enables Consul integration. |
| `CONSUL_REQUIRED` | Indicates whether Consul availability is required by the configured deployment. |
| `CONSUL_HTTP_ADDR` | Consul HTTP API address. |
| `CONSUL_SERVICE_NAME` | Service name registered in Consul. |
| `SEARCH_ADVERTISE_HOST` | Host address advertised by the Search Service instance. |

### 4.3 Internal API Security

| Variable | Description |
|---|---|
| `INTERNAL_API_TOKEN` | Shared secret used to protect internal management endpoints. |

Protected requests must include:

```http
X-Internal-Token: <token>
```

The internal endpoints are only registered when the internal token is configured.

### 4.4 Architecture B Configuration

Hazelcast-specific configuration controls cluster membership, network discovery, partitioning, and backup replication.

These settings must be consistent across the members of the same distributed cluster.

The precise Hazelcast configuration depends on the deployment files and must not be assumed to be identical to Architecture A.

---

## 5. HTTP API Contract

All endpoints use HTTP and return JSON responses unless otherwise specified.

### 5.1 Search Endpoint

`GET /search?q={term}&author={name}&language={code}&year={YYYY}&offset={offset}&limit={limit}`

**Required parameter:**

- `q`: Search query. Must not be null or blank.

**Optional filters:**

- `author`: Case-insensitive substring match.
- `language`: Normalized language code or supported full language name.
- `year`: Exact positive integer publication year.
- `offset`: Pagination offset. Default: `0`.
- `limit`: Maximum number of results. Default: `20`, minimum: `1`, maximum: `100`.

**Result ordering:**

1. Number of distinct matched query terms, descending.
2. Number of query terms found in the title, descending.
3. `book_id`, ascending, as a deterministic tie-breaker.

**Response semantics:**

- `total` represents the total number of matching books before pagination.
- `results` contains only the requested page.

**Status codes:**

- `200 OK`: Valid query, including queries with no matches.
- `400 Bad Request`: Missing or blank `q`, invalid pagination values, or invalid year.

The same search semantics must be preserved in Architectures A and B.

### 5.2 Book Metadata Endpoint

`GET /books/{book_id}`

Returns metadata for a book indexed by the Search Service.

- `200 OK`: Book found.
- `404 Not Found`: Book is not indexed.
- `400 Bad Request`: Invalid or non-positive `book_id`.

This endpoint is also used by the Control Module to verify that an indexed book is visible before transitioning its pipeline state to `VERIFIED`.

### 5.3 Search Filters Endpoint

`GET /search/filters`

Returns the available filter values:

- Distinct authors.
- Normalized languages.
- Available publication years.

Returns `200 OK` when the request is processed successfully.

### 5.4 Liveness Endpoint

`GET /health/live`

Indicates whether the Search Service process is alive.

A successful response contains:

- `status`: `alive`.
- `service`: `search`.
- `instance_id`: Instance identifier.

This endpoint is intended for process liveness checks and should not be used as the sole indicator of index readiness.

### 5.5 Readiness Endpoint

`GET /health/ready`

Indicates whether the instance is ready to process search requests.

The readiness check considers:

- Datamart availability.
- Index availability.
- Current index version.
- Required index version, when configured.
- The readiness state reported by the storage layer.

**Status codes:**

- `200 OK`: Instance is ready.
- `503 Service Unavailable`: Instance is not ready.

The response includes the instance, worker and node identifiers, architecture, index version, required version, and storage diagnostics.

### 5.6 Status Endpoint

`GET /status`

Returns operational information, including:

- Service status.
- Number of indexed books and terms.
- Metadata database availability.
- Inverted index availability.
- Instance identifier.
- Worker identifier and role.
- Node identifier.
- Configured architecture.
- Current and required index versions.
- Readiness state.

Returns `200 OK` when the status request is processed successfully.

### 5.7 Internal Cluster Diagnostics

`GET /internal/cluster`

Protected by the `X-Internal-Token` header.

Returns diagnostics from the configured storage implementation.

This endpoint is intended for internal monitoring and cluster inspection.

**Status codes:**

- `200 OK`: Diagnostics returned.
- `403 Forbidden`: Missing or invalid internal token.
- `404 Not Found`: Internal endpoint not registered because internal API configuration is disabled.

The exact diagnostic fields depend on the storage implementation and architecture.

### 5.8 Internal Index Reload

`POST /internal/index/reload`

Protected by the `X-Internal-Token` header.

Requests the Search Service to refresh its index if a new version is available.

Optional request header:

```http
X-Required-Index-Version: <version>
```

The endpoint returns information about:

- Whether the index was reloaded.
- Current index version.
- Required index version.
- Readiness state.
- Instance identifier.

**Status codes:**

- `200 OK`: Reload operation completed successfully.
- `403 Forbidden`: Missing or invalid internal token.
- `409 Conflict`: Requested index version or readiness requirement could not be satisfied.
- `404 Not Found`: Internal endpoint not registered.

---

## 6. Concurrency and Replication

### 6.1 HTTP Concurrency

A Search Service process handles concurrent HTTP requests using the Javalin/Jetty execution model.

Search operations must not modify the published index in place.

Architecture A uses immutable local snapshots to allow concurrent reads while a replacement snapshot is prepared.

Architecture B uses Hazelcast distributed data structures to provide access to the distributed index.

### 6.2 Search Service Replication

Multiple Search Service instances can run simultaneously.

Each instance must expose its own:

- Instance identifier.
- Node identifier.
- Worker identifier.
- Listening port.
- Architecture.
- Current index version.

In Architecture A, instances use independent local index copies.

In Architecture B, instances participate in the configured Hazelcast cluster.

The service must not assume that instances have identical index versions merely because they are running simultaneously.

### 6.3 Worker Identification

The `WORKER_ID`, `WORKER_ROLE`, and `NODE_ID` variables identify the worker and node associated with each instance.

These identifiers support deployment configuration, monitoring, and operational diagnostics.

---

## 7. Load Balancing and Service Discovery

### 7.1 Nginx

Nginx acts as the reverse proxy and load balancer for incoming Search Service HTTP requests.

The front-end can use a single entry point instead of addressing individual Search Service instances.

Nginx distributes requests among the configured backend instances.

### 7.2 Consul Integration

Consul provides service registration and discovery.

The registered Search Service instances can be used to generate or update the backend configuration consumed by Nginx through the deployment's Consul Template configuration.

This allows the proxy configuration to reflect the available Search Service instances without requiring the front-end to know their individual addresses.

### 7.3 Health Checks

The liveness and readiness endpoints have different purposes:

- `/health/live` checks whether the process is alive.
- `/health/ready` checks whether the instance can serve requests with an available and acceptable index.

The deployment must use the appropriate check when deciding whether an instance should receive traffic.

---

## 8. Deployment and Operational Contract

Stage 3 includes deployment configuration for:

- `architecture-a/`: Configuration for local-index instances.
- `architecture-b/`: Configuration for Hazelcast-based distributed-index instances.
- `consul-template/`: Templates used to generate configuration from service discovery information.
- `nginx/`: Reverse proxy and load-balancing configuration.
- `systemd/`: Linux service definitions and process management.

The exact deployment commands, host addresses, ports, and environment values are deployment-specific.

Search Service instances must be independently identifiable and configurable so that multiple workers can run across different nodes.

---

## 9. Monitoring and Benchmarking Contract

Stage 3 evaluation must consider both functional correctness and operational performance.

The following metrics are relevant:

- Search throughput (requests per second).
- Average request latency.
- P95 request latency.
- Maximum request latency.
- HTTP errors and timeouts.
- CPU consumption.
- Memory consumption.
- Network traffic.
- Index version consistency across instances.
- Load distribution between Search Service instances.

Architecture B additionally requires evaluation of Hazelcast-specific behavior:

- Partition distribution.
- Backup availability.
- Rebalancing after membership changes.
- Recovery after a member failure.
- Search correctness during and after recovery.

Measurements must identify the tested architecture, number of instances, workload, and deployment configuration.

---

## 10. Compatibility and Integration Requirements

The following requirements apply to both architectures:

1. The public search API must remain compatible with the previous stage.
2. Search results must preserve the same filtering, ranking, and pagination semantics.
3. Both architectures must return equivalent results when using the same index version and query.
4. The Search Service must not take ownership of datamart creation or ingestion.
5. The Control Module must be able to verify indexed books through `GET /books/{book_id}`.
6. Internal management endpoints must enforce token-based authentication.
7. Readiness must reflect whether the instance can serve requests using an acceptable index version.
8. Multiple instances must be discoverable and routable through the configured deployment infrastructure.
9. Failure recovery must not silently produce incorrect or inconsistent search results.

---

## 11. Stage 2 to Stage 3 Evolution

The main changes introduced in Stage 3 are:

| Area | Stage 2 | Stage 3 |
|---|---|---|
| Search architecture | Local datamart | Local or distributed index |
| Index access | Local SQLite and JSON | Local snapshot or Hazelcast |
| Replication | Independent service processes | Multi-node Search Service deployment |
| Load balancing | Direct HTTP access | Nginx reverse proxy |
| Service discovery | Not required | Consul integration |
| Health checks | Basic status | Liveness and readiness |
| Internal diagnostics | Limited | Protected cluster diagnostics |
| Index refresh | Automatic local refresh | Version-aware refresh and internal reload |
| Deployment | Local process | Architecture-specific configuration and systemd |
| Evaluation | Search performance | Performance, distribution, recovery, and consistency |

The Search Service preserves its role as the read-oriented search provider while extending its storage, discovery, deployment, and monitoring capabilities for a distributed environment.