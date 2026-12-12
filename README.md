# Mindsweeper — Stage 3: Building and Evaluating a Distributed Search Cluster

**Big Data · Degree in Data Science and Engineering · Universidad de Las Palmas de Gran Canaria**

Mindsweeper is a Java-based search engine for books from Project Gutenberg. Stage 3 extends the previous service-oriented implementation with distributed ingestion and indexing workers, cluster coordination, service discovery, and two alternative search-index architectures.

This README describes the code and configuration currently present in this repository. A configuration option or an available endpoint is not, by itself, evidence that a feature was successfully demonstrated on multiple physical machines. The final report should identify the actual hosts, runs, measurements, and fault tests used by the group.

## 1. System overview

The project is split into four independently built Maven modules:

| Module | Responsibility |
|---|---|
| `ingestion-service` | Downloads books, stores book bundles, tracks ingestion tasks, and can replicate completed bundles to peers. |
| `indexing-service` | Reads completed books, extracts metadata and terms, updates the metadata database and inverted index, and synchronizes data with indexing peers. |
| `search-service` | Exposes the search API and supports both local-index and Hazelcast-backed search. |
| `control-module` | Coordinates the ingestion pipeline, stores versioned pipeline state in Consul, publishes tasks through ActiveMQ, processes pipeline events, and runs recovery and search-verification services. |

The main supporting infrastructure is:

- **Apache ActiveMQ** for ingestion and indexing task queues and pipeline events.
- **Consul** for service registration and discovery, health checks, and versioned control state.
- **Nginx** for routing public search traffic to healthy search instances.
- **Consul Template** for generating Nginx upstream configuration from the Consul service catalogue.
- **Hazelcast** for the distributed in-memory index used by Search Architecture B.

### 1.1 Pipeline and coordination

The Control Module publishes ingestion tasks to ActiveMQ and keeps pipeline state in Consul. Ingestion workers process tasks and publish completion events. Indexing workers consume indexing tasks, update their datamarts, and can synchronize missing books with peers. The Control Module consumes pipeline events, tracks terminal failures through a dead-letter queue consumer, and periodically attempts to recover work that has not been completed.

The default queue names are:

| Queue | Default name | Purpose |
|---|---|---|
| Ingestion tasks | `ingestion.tasks` | Work submitted for ingestion workers. |
| Indexing tasks | `indexing.tasks` | Work submitted for indexing workers. |
| Pipeline events | `pipeline.events` | Events used by the Control Module to update pipeline state. |

The default ActiveMQ URL is `tcp://localhost:61616`. Set `ACTIVEMQ_URL` on every relevant process to the address reachable from that machine.

### 1.2 Search Architecture A — complete local index copies

Each Search instance reads its own local datamart. The datamart contains the metadata database and the inverted-index file. Search instances register in Consul under the `search-service-a` service name, and their readiness check verifies that the local index is available. `SEARCH_REFRESH_SECONDS` controls how often a running instance checks for index changes; its default is 10 seconds.

The Nginx configuration generated for Architecture A listens on port **8081** and routes requests to passing instances registered as `search-service-a`.

### 1.3 Search Architecture B — distributed Hazelcast index

Search instances join a Hazelcast cluster and use distributed maps for postings, book records, and index metadata. Hazelcast partitions the data across cluster members and stores configured backups. The implementation uses host-aware partition grouping and TCP/IP member discovery.

The main Hazelcast settings are:

| Variable | Default | Description |
|---|---:|---|
| `HAZELCAST_CLUSTER_NAME` | `mindsweeper-search-b` | Hazelcast cluster name. |
| `HAZELCAST_PORT` | `5701` | Member port. |
| `HAZELCAST_MEMBERS` | `127.0.0.1:5701` | Comma-separated member addresses. |
| `HAZELCAST_BACKUP_COUNT` | `1` | Number of synchronous backups configured for the distributed maps. |
| `HAZELCAST_MIN_MEMBERS` | `1` | Minimum member count used by the readiness check. |
| `HAZELCAST_POSTINGS_CHUNK_SIZE` | `2048` | Maximum posting-list chunk size used when publishing the index. |
| `HAZELCAST_PUBLISHER` | `false` | Enables publication of a local datamart snapshot into the Hazelcast maps. |

For a multi-node deployment, set `HAZELCAST_MEMBERS` to the reachable addresses of the cluster members, set the bind address where required, and open the Hazelcast member port between those hosts. Enable `HAZELCAST_PUBLISHER` on the instance assigned to publish the datamart snapshot; keep the other members as consumers unless the experiment deliberately tests multiple publishers.

The Nginx configuration generated for Architecture B listens on port **8082** and routes requests to passing instances registered as `search-service-b`.

### 1.4 Search routing and readiness

Search instances expose separate liveness and readiness endpoints:

- `GET /health/live` — confirms that the HTTP process is alive.
- `GET /health/ready` — checks that the instance can serve the required index state. When `SEARCH_REQUIRED_INDEX_VERSION` is set, the current index version must match it.

Search instances register their readiness endpoint with Consul. The Nginx templates select only passing Consul instances. The templates deliberately do not expose `/health/` or `/internal/` through the public gateway.

The Search API adds request and worker identity headers to responses and logs, including `X-Request-ID`, `X-Search-Instance`, `X-Worker-ID`, and `X-Node-ID`. These identifiers can be used to correlate requests with backend instances and log entries.

## 2. Repository layout

```text
.
├── .run/                              # IDE run configurations
├── control-module/                    # Distributed pipeline coordination
├── data/                              # Project data and supporting files
├── indexing-service/                  # Indexing workers and peer synchronization
├── ingestion-service/                 # Ingestion workers and book replication
├── search-service/                    # Search API, local/Hazelcast stores and deployment files
│   ├── deploy/
│   │   ├── consul-template/
│   │   │   ├── consul-template-a.hcl
│   │   │   └── consul-template-b.hcl
│   │   └── nginx/
│   │       ├── search-upstream-a.conf.ctmpl
│   │       └── search-upstream-b.conf.ctmpl
│   ├── scripts/
│   └── benchmarks/
└── README.md
```

Each service is a separate Maven project with its own `pom.xml`. There is no root Maven aggregator POM. Build and test each module independently.

## 3. Prerequisites

Install the following software on the machines that will run the corresponding components:

- **JDK 17 or newer**. The Maven projects compile with Java release 17.
- **Apache Maven**.
- **Apache ActiveMQ** with its broker endpoint reachable from ingestion, indexing, and control processes.
- **Consul** with an HTTP API reachable from the application nodes. The default HTTP API address is `http://127.0.0.1:8500`.
- **Nginx** on the search gateway host.
- **Consul Template** on the host that generates the Nginx upstream files.
- **Python 3** and the dependencies required by the plotting scripts, when generating benchmark figures.
- **Bash** for the supplied `.sh` scripts. On Windows, use Git Bash or another Bash environment for those scripts; Java services can also be started from PowerShell.

Hazelcast is included as a Maven dependency of `search-service`; a separate Hazelcast server installation is not required for the embedded-member implementation. Ensure that the configured Hazelcast member port (normally `5701`) is reachable between the Search B nodes.

The first Maven build requires network access to download dependencies. Ingestion also needs access to the configured Project Gutenberg base URL when downloading books.

## 4. Build and test

Run these commands from the repository root. Each command builds one independent module:

```bash
mvn -f ingestion-service/pom.xml clean package
mvn -f indexing-service/pom.xml clean package
mvn -f search-service/pom.xml clean package
mvn -f control-module/pom.xml clean package
```

To run the unit tests without packaging the executable JARs:

```bash
mvn -f ingestion-service/pom.xml test
mvn -f indexing-service/pom.xml test
mvn -f search-service/pom.xml test
mvn -f control-module/pom.xml test
```

The executable JARs produced by the Maven configurations are:

| Module | JAR |
|---|---|
| Ingestion | `ingestion-service/target/ingestion-service.jar` |
| Indexing | `indexing-service/target/indexing-service-1.0.0.jar` |
| Search | `search-service/target/search-service.jar` |
| Control | `control-module/target/control-module.jar` |

## 5. Distributed deployment

### 5.1 Prepare the lab machines

1. Choose the physical machines and assign a unique `NODE_ID` and `WORKER_ID` to each application worker.
2. For **each compared design**, run at least two ingestion instances, two indexing instances, and two search instances on distinct physical computers. Multiple processes or containers on one computer do not satisfy the multi-host requirement.
3. Make the ActiveMQ broker and Consul agent reachable from every machine that needs them. Configure the same broker and Consul addresses in all relevant processes.
4. Configure the datalake and datamart paths for each worker. The paths must point to the data available to that worker; do not assume that a path on one computer is automatically shared with another computer.
5. Configure advertised addresses using routable IP addresses or hostnames, not `localhost`, whenever another node must contact the service.
6. Open the required application, Consul, ActiveMQ, Nginx, and Hazelcast ports in the lab network.
7. Start the supporting infrastructure before starting the application workers.

Do not commit machine-specific absolute paths, credentials, Consul tokens, or internal API tokens. Set environment variables in the terminal or service launcher that starts each Java process. A plain `.env` file is not loaded automatically by Java.

### 5.2 Build on each machine

Clone the repository on each application host, or copy the already-built JARs and the required configuration/data to that host. Build the modules using the commands in Section 4. Use the same code revision for all nodes in a deployment.

### 5.3 Start an ingestion worker

Set the worker identity, role, storage path, broker address, and Consul address before starting the JAR. The following is a PowerShell example; replace the example values with the actual lab addresses and paths:

```powershell
$env:NODE_ID = "node-a"
$env:WORKER_ID = "worker-a"
$env:WORKER_ROLE = "ingestion"
$env:WORKER_ENABLED = "true"
$env:INGESTION_PORT = "7001"
$env:DATALAKE_PATH = "D:\mindsweeper\book_datalake"
$env:ACTIVEMQ_ENABLED = "true"
$env:ACTIVEMQ_URL = "tcp://<broker-host>:61616"
$env:CONSUL_ENABLED = "true"
$env:CONSUL_URL = "http://<consul-host>:8500"
$env:INGESTION_ADVERTISE_HOST = "<node-a-ip>"

java -jar ingestion-service/target/ingestion-service.jar
```

The ingestion service registers with Consul when `CONSUL_ENABLED=true`. Its readiness endpoint is `GET /ready`; it checks the worker's active role, writable storage, and (when `ACTIVEMQ_REQUIRED_FOR_READY=true`) broker connectivity. The service also exposes `/worker/info`, `/worker/role`, and `/worker/tasks` for worker information, role changes, and task inspection.

### 5.4 Start an indexing worker

Configure each indexing worker with a unique node identity, its own datamart path, access to completed datalake bundles, and the same ActiveMQ and Consul infrastructure:

```powershell
$env:NODE_ID = "node-b"
$env:INDEXING_PORT = "7002"
$env:DATALAKE_PATH = "D:\mindsweeper\book_datalake"
$env:DATAMART_PATH = "D:\mindsweeper\book_datamart"
$env:ACTIVEMQ_ENABLED = "true"
$env:ACTIVEMQ_URL = "tcp://<broker-host>:61616"
$env:ACTIVEMQ_INDEXING_QUEUE = "indexing.tasks"
$env:INGESTION_BASE_URL = "http://<ingestion-host>:7001"
$env:CONSUL_ENABLED = "true"
$env:CONSUL_URL = "http://<consul-host>:8500"
$env:CONSUL_SERVICE_NAME = "indexing"

java -jar indexing-service/target/indexing-service-1.0.0.jar
```

`INDEXING_PEER_URLS` can be set to a comma-separated list of indexing peer base URLs when explicit peers are used. With Consul enabled, the indexing service can discover registered indexing peers and periodically synchronize books. Its readiness endpoint is `GET /ready`.

### 5.5 Start the Control Module

The Control Module uses Consul for versioned pipeline state and service discovery, and ActiveMQ for task publication and pipeline events:

```powershell
$env:NODE_ID = "control-node"
$env:WORKER_ID = "control-worker"
$env:CONTROL_PORT = "7004"
$env:CONSUL_URL = "http://<consul-host>:8500"
$env:ACTIVEMQ_URL = "tcp://<broker-host>:61616"
$env:ACTIVEMQ_INGESTION_QUEUE = "ingestion.tasks"
$env:ACTIVEMQ_EVENTS_QUEUE = "pipeline.events"
$env:CONTROL_RECOVERY_INTERVAL_MS = "5000"
$env:CONTROL_PUBLICATION_LEASE_MS = "30000"

java -jar control-module/target/control-module.jar
```

The Control Module exposes pipeline submission and state endpoints, worker discovery and assignment endpoints, and a recovery trigger. See Section 6 for the main API routes.

### 5.6 Deploy Search Architecture A

Run one Search process per search replica. Each replica must have access to a complete, usable local datamart copy. Use the same required index version when the deployment is intended to serve a particular published snapshot.

Example PowerShell environment for one Architecture A instance:

```powershell
$env:SEARCH_ARCHITECTURE = "local"
$env:SEARCH_PORT = "7003"
$env:SEARCH_INSTANCE_ID = "search-node-a-1"
$env:NODE_ID = "node-a"
$env:WORKER_ID = "worker-a"
$env:WORKER_ROLE = "search"
$env:SEARCH_ADVERTISE_HOST = "<node-a-ip>"
$env:DATAMART_PATH = "D:\mindsweeper\book_datamart"
$env:METADATA_DB_PATH = "$env:DATAMART_PATH\metadata.db"
$env:INVERTED_INDEX_PATH = "$env:DATAMART_PATH\inverted_index.json"
$env:CONSUL_ENABLED = "true"
$env:CONSUL_HTTP_ADDR = "http://<consul-host>:8500"
$env:CONSUL_SERVICE_NAME = "search-service-a"
$env:SEARCH_REFRESH_SECONDS = "10"
$env:INTERNAL_API_TOKEN = "<internal-api-token>"

java -jar search-service/target/search-service.jar
```

Repeat with a unique instance/worker identity and the correct advertised address for every additional replica. If replicas run on the same host, assign distinct HTTP ports. A multi-process run on one computer is process scaling, not a multi-host deployment.

### 5.7 Deploy Search Architecture B

Start the Search B processes with the same cluster name and a consistent list of member addresses. The first example below represents one member; configure the other members with their own `NODE_ID`, `WORKER_ID`, `SEARCH_INSTANCE_ID`, `SEARCH_ADVERTISE_HOST`, and `HAZELCAST_BIND_ADDRESS` values.

```powershell
$env:SEARCH_ARCHITECTURE = "hazelcast"
$env:SEARCH_PORT = "7003"
$env:SEARCH_INSTANCE_ID = "search-node-b-1"
$env:NODE_ID = "node-b"
$env:WORKER_ID = "worker-b"
$env:WORKER_ROLE = "search"
$env:SEARCH_ADVERTISE_HOST = "<node-b-ip>"
$env:DATAMART_PATH = "D:\mindsweeper\book_datamart"
$env:METADATA_DB_PATH = "$env:DATAMART_PATH\metadata.db"
$env:INVERTED_INDEX_PATH = "$env:DATAMART_PATH\inverted_index.json"
$env:CONSUL_ENABLED = "true"
$env:CONSUL_HTTP_ADDR = "http://<consul-host>:8500"
$env:CONSUL_SERVICE_NAME = "search-service-b"
$env:HAZELCAST_CLUSTER_NAME = "mindsweeper-search-b"
$env:HAZELCAST_PORT = "5701"
$env:HAZELCAST_BIND_ADDRESS = "<node-b-ip>"
$env:HAZELCAST_MEMBERS = "<node-a-ip>:5701,<node-b-ip>:5701"
$env:HAZELCAST_BACKUP_COUNT = "1"
$env:HAZELCAST_MIN_MEMBERS = "2"
$env:HAZELCAST_PUBLISHER = "false"
$env:INTERNAL_API_TOKEN = "<internal-api-token>"

java -jar search-service/target/search-service.jar
```

On the member responsible for loading/publishing the source datamart snapshot, set `HAZELCAST_PUBLISHER=true`. The other members should normally use `false`. The readiness check requires a published index and verifies cluster membership and partition safety. It also checks sample postings and book data. Before the minimum member count has first been observed, the cluster must reach `HAZELCAST_MIN_MEMBERS`; a lost-partition event causes the instance to report not-ready until the index state is repaired and the cluster becomes safe again.

### 5.8 Configure Consul Template and Nginx

The repository contains two Consul Template configurations and two Nginx templates:

- `search-service/deploy/consul-template/consul-template-a.hcl`
- `search-service/deploy/consul-template/consul-template-b.hcl`
- `search-service/deploy/nginx/search-upstream-a.conf.ctmpl`
- `search-service/deploy/nginx/search-upstream-b.conf.ctmpl`

Run the matching Consul Template configuration on the gateway host:

```powershell
consul-template -config "search-service/deploy/consul-template/consul-template-a.hcl"
consul-template -config "search-service/deploy/consul-template/consul-template-b.hcl"
```

The templates render the generated files under `search-service/deploy/nginx/generated/`. Include the generated A and/or B configuration from the `http` context of the Nginx configuration. The A template listens on port `8081`; the B template listens on port `8082`.

Validate and reload Nginx after the generated configuration is first created or changed:

```powershell
nginx -t
nginx -s reload
```

The committed Consul Template HCL files define the source and destination templates but do not define an Nginx reload command. Therefore, at this revision, rendering an updated upstream file does not by itself guarantee that the running Nginx process has loaded the change. Reload Nginx after membership changes, or add and test a reload hook in the deployment configuration.

## 6. API reference and smoke checks

### 6.1 Main application endpoints

| Service | Endpoint | Purpose |
|---|---|---|
| Ingestion | `GET /health`, `GET /ready`, `GET /status` | Liveness, readiness, and worker status. |
| Ingestion | `POST /ingest/{book_id}`, `POST /ingest/queue/{book_id}` | Ingest a book directly or enqueue an ingestion task. |
| Ingestion | `GET /ingest/status/{book_id}`, `GET /ingest/verify/{book_id}`, `GET /ingest/verify` | Check availability and stored bundle integrity. |
| Ingestion | `GET /worker/info`, `POST /worker/role`, `GET /worker/tasks` | Inspect worker identity, change its role, and inspect its tasks. |
| Indexing | `GET /health`, `GET /ready`, `GET /status` | Liveness, readiness, and service status. |
| Indexing | `POST /index/update/{book_id}`, `POST /index/rebuild`, `GET /index/status` | Update one book, rebuild the index, and inspect index status. |
| Indexing | `GET /replication/books`, `POST /replication/books/{book_id}` | Inspect replicated books and receive a book bundle for indexing. |
| Search | `GET /health/live`, `GET /health/ready`, `GET /status` | Liveness, readiness, and index status. |
| Search | `GET /search`, `GET /search/filters`, `GET /books/{book_id}` | Search books, retrieve filter values, and retrieve one book. |
| Search | `GET /internal/cluster`, `POST /internal/index/reload` | Internal diagnostics and reload; require `X-Internal-Token`. |
| Control | `GET /health`, `GET /ready`, `GET /status` | Control-module health and readiness. |
| Control | `POST /process/{book_id}`, `GET /state/{book_id}`, `GET /pipelines` | Submit a pipeline task and inspect its state. |
| Control | `GET /workers`, `GET /discovery/{service}` | Inspect discovered workers and ready service instances. |
| Control | `POST /workers/{service}/{instance_id}/role` | Request a worker role assignment. |
| Control | `POST /periodic/run`, `GET /periodic/status` | Trigger and inspect the recovery cycle. |

### 6.2 Example requests

Submit a book to the distributed pipeline and inspect its state:

```bash
curl --fail-with-body -sS -X POST http://<control-host>:7004/process/1342
curl --fail-with-body -sS http://<control-host>:7004/state/1342
curl --fail-with-body -sS http://<control-host>:7004/workers
curl --fail-with-body -sS http://<control-host>:7004/pipelines
```

Check ingestion and indexing workers:

```bash
curl --fail-with-body -sS http://<ingestion-host>:7001/health
curl --fail-with-body -sS http://<ingestion-host>:7001/ready
curl --fail-with-body -sS http://<ingestion-host>:7001/ingest/verify/1342
curl --fail-with-body -sS http://<indexing-host>:7002/ready
curl --fail-with-body -sS http://<indexing-host>:7002/index/status
```

Search directly through the gateways:

```bash
curl --get --fail-with-body -sS http://<gateway-host>:8081/search --data-urlencode 'q=adventure'
curl --get --fail-with-body -sS http://<gateway-host>:8082/search --data-urlencode 'q=adventure'
curl --fail-with-body -sS http://<gateway-host>:8081/search/filters
curl --fail-with-body -sS http://<gateway-host>:8082/search/filters
```

Use a direct Search instance address for health checks and internal diagnostics. The Nginx templates intentionally return `404` for `/health/` and `/internal/` paths.

### 6.3 Supplied API test scripts

Run the service smoke tests after starting the corresponding services. The Search API test script requires `INTERNAL_API_TOKEN` because it also exercises the protected internal endpoints.

```bash
bash ingestion-service/scripts/test-api.sh http://<ingestion-host>:7001
INDEXING_BASE_URL=http://<indexing-host>:7002 BOOK_ID=1342 bash indexing-service/scripts/validate_api.sh
INTERNAL_API_TOKEN=<internal-api-token> bash search-service/scripts/test-api.sh http://<search-host>:7003
```

The indexing API validation updates the index and assumes that the selected book has already been ingested. Search results depend on the current indexed corpus. Run these checks against direct service addresses, not the public Nginx gateway, because the gateway hides health and internal routes.

## 7. Benchmarks and fault-tolerance experiments

The repository contains benchmark code and result folders under the service modules, including `ingestion-service/benchmarks/results/`, `indexing-service/benchmarks/results/`, and `search-service/benchmarks/results/`. Search plotting utilities are located under `search-service/scripts/`. Check the script and CSV metadata before treating a file as a result from a particular benchmark runner.

For a defensible comparison of Architectures A and B:

1. Use the same corpus, tokenizer, query set, expected results, hardware budget, and concurrency settings.
2. Verify that both designs return equivalent results for the same logical index version before comparing performance.
3. Record the physical machines and process replicas separately. Adding processes on one computer is process scaling, not host-level scaling.
4. Retain raw output files and associate every table or plot in the report with a run ID and the exact configuration used.

The Stage 3 report should include, at minimum:

| Area | Measurements to record |
|---|---|
| Ingestion | Successfully stored documents per second and the event that counts as completion. |
| Indexing | Completed documents, tokens, or postings per second; use the same unit in paired runs. |
| Search | Successful queries per second, mean and p95 latency, maximum latency, errors, and timeouts. |
| Index freshness | Time between a completed update and its visibility in eligible Search instances. |
| Resource use | CPU, memory, and relevant network use per physical node, including supporting processes and data replicas. |
| Recovery | Outage and recovery time, task takeover, retries, and data integrity after each fault. |

### 7.1 Controlled failure procedure

For each design, perform at least one controlled single-node-loss test with a healthy baseline and a representative workload running before, during, and after the fault. Also test concurrent loss of two or three nodes when the topology allows a meaningful experiment. Stop or disconnect the selected process or physical node, record exactly what was stopped, and observe:

- Consul health state and the set of backends used by Nginx.
- Successful and failed requests, timeouts, retries, and latency during the fault.
- Which surviving worker took over unfinished work and which task/request ID identifies it.
- Whether the recovered node becomes ready and receives traffic again.
- Whether acknowledged documents and index updates remain present after recovery.

Use the ingestion verification endpoints and SHA-256 values returned by the ingestion service to check stored bundles. Compare book identifiers, index versions, and expected search results before and after the fault. Report availability and data integrity separately; a service that recovers after an outage was not continuously available during that outage.

### 7.2 Deployment evidence

Complete this table with the actual laboratory deployment. Do not leave example hostnames or IP addresses in the submitted report.

| Physical host | Node ID | Worker ID | Running service instances | Executed tasks / request IDs |
|---|---|---|---|---|
| 10.22.146.85 | node-1 | control-1, search-b-1, ingestion-1 | Control (7004), Ingestion (7001), Search B (search-b-1, HTTP 7006 / Hazelcast 5701). Infrastructure: Consul (8500), ActiveMQ (61616), Nginx (8081/8082) | POST /process/3001 (taskId: ccd10c9a-e4c0-41b6-8fd7-eab100b2c091, VERIFIED), POST /process/3002 (taskId: 12740f30-6811-488c-aeed-2518f74a4c0d, retry limit 3), POST /process/3003 (taskId: b31139dd-7467-43e1-b92a-397440ad88d7) |
| 10.22.146.84 | node-2 | indexing-2, search-2, search-b-2 | Indexing (indexing-2, 7002), Search A (search-a-2, 7003), Search B (search-b-2, HTTP 7006 / Hazelcast 5701) | GET /books/3001 (X-Request-ID: 1b6278a1-e04d-43f7-9f2c-b39866274377, 200 OK), GET /books/3002 (X-Request-ID: 90b4d739-3a8d-4996-bd58-f82bcdce13f4, 404), GET /books/3003 (200 OK) |
| 10.22.146.82 | node-3 | ingestion-3, search-3, search-b-3 | Ingestion (ingestion-3, 7001), Search A (search-a-3, 7003), Search B (search-b-3, HTTP 7006 / Hazelcast 5701) | GET /search?q=love via :8081 (X-Request-ID: 416e48b3f8701668919650f3f15c9e62, book 1342), GET /books/3011 (X-Request-ID: 159c3ee653f32b430805638311b6cf1d), GET /books/3012 (X-Request-ID: 610768299fd04085f16bcb27f7fe786c) |

For the node-by-task matrix required by the assignment, link each ingestion, indexing, and search operation to the task/request ID and the physical node that performed it. Identify ActiveMQ, Consul, Nginx, and other supporting infrastructure separately from application workers.

## 8. Current implementation notes and limitations

- The Control Module exposes worker discovery and a role-assignment API. The current worker-side `POST /worker/role` handler is present in `ingestion-service`; the current Indexing and Search application route definitions do not expose the same handler. Consequently, dynamic reassignment across all three service types is not fully supported by the current HTTP endpoints and must not be reported as complete without further implementation and testing.
- The Search service requires `WORKER_ROLE=search` at startup. Its `Main` class rejects other values.
- The Consul Template HCL files render Nginx configuration but do not include an Nginx reload hook. Nginx must be reloaded after a rendered upstream change unless an automated reload mechanism is added and tested.
- Search Architecture B depends on a correctly formed Hazelcast cluster, sufficient live members, safe partition state, and a published index. Configure and verify these conditions before routing user traffic to it.
- A repository configuration, local test, or multi-process run does not prove deployment across distinct physical computers. Include host-level evidence and the measured failure scenarios in the report.

## 9. Demonstration video

**Demonstration video:** https://youtu.be/Jpvg9Hk1QTI
