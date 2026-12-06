# Ingestion and Indexing Integration Contract

**Version:** 2.0  
**Project:** Mindsweeper Stage 3  
**Provider:** Distributed Ingestion Service (`com.mindsweeper.ingestion`, default port `7001`)  
**Consumers:** Indexing Service (`com.mindsweeper.indexing`), Control Module (`com.mindsweeper.control`), Peer Crawlers

## 1. Datalake structure

The Ingestion Service stores downloaded books using the book-based directory layout:

```text
book_datalake/
    1342/
        header.txt
        body.txt
        .manifest.json
        .complete
    .ingestion-tasks.json
```

Each book has its own directory, identified by its positive Gutenberg book ID. Task execution history is stored separately in `.ingestion-tasks.json` so that book directories remain identical across physical replicas.

## 2. File contents and integrity manifest

- `header.txt`: Project Gutenberg metadata and introductory text before the START marker.
- `body.txt`: Main book content between the START and END markers.
- `.manifest.json`: Immutable integrity metadata containing `bookId`, `headerSha256`, `bodySha256`, `headerBytes`, `bodyBytes`, and `createdAt`.
- `.complete`: Marker indicating that the book and its manifest were fully and atomically stored.

All files use UTF-8 encoding.

```json
{
  "bookId": 1342,
  "headerSha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  "bodySha256": "8f434346648f6b96df89dda901c5176b10a6d83961dd3c1ac88b59b2dc327aa4",
  "headerBytes": 842,
  "bodyBytes": 714291,
  "createdAt": 1795978000000
}
```

## 3. Readiness and remote document accessibility

The Indexing Service must not process a book until it is complete.

- **Local access:** A book is considered available on disk when its directory contains `header.txt`, `body.txt`, and `.complete`, and `body.txt` is non-empty. The `.complete` marker is published last, only after `header.txt`, `body.txt`, and `.manifest.json` have been atomically moved into place.
- **Cross-node access:** When an Indexing Service instance runs on a different physical computer without a local copy in its `DATALAKE_PATH`, it can retrieve the complete book and its SHA-256 manifest over HTTP using:

`GET /ingest/books/{book_id}/bundle`

Service health and readiness are exposed via:

- `GET /health`: Liveness probe returning `200 OK` with `worker_id`, `node_id`, `role`, `ingestion_active`, `activemq_connected`, and `activemq_consuming`.
- `GET /ready`: Readiness probe returning `200 OK` when the `ingestion` role is active and the datalake directory is writable (and ActiveMQ is connected when `ACTIVEMQ_REQUIRED_FOR_READY=true`), or `503 Service Unavailable` otherwise.

## 4. API communication

The exact HTTP schema is defined in [`api/openapi.yaml`](../api/openapi.yaml).

| Method and path | Consumer | Purpose |
|---|---|---|
| `POST /ingest/{book_id}` | Control Module / operator | Synchronous ingestion, SHA-256 verification, and peer replication. |
| `POST /ingest/queue/{book_id}` | Control Module / operator | Enqueue an asynchronous ingestion task into ActiveMQ (`202 Accepted`). |
| `GET /ingest/status/{book_id}` | Indexing Service / Control Module | Check whether a book is `available` or `not_available` on this node. |
| `GET /ingest/list` | Control Module / operator | List completed book IDs stored on this node. |
| `GET /ingest/stats` | Operator / benchmark scripts | Physical datalake statistics (`books`, `files`, `directories`, `bytes`). |
| `GET /ingest/books/{book_id}/bundle` | Indexing Service / Peer Crawlers | Fetch complete `BookBundle` (`header`, `body`, `manifest`) across nodes. |
| `PUT /ingest/books/{book_id}/replica` | Peer Crawlers | Receive, verify by SHA-256, and store a replicated book bundle. |
| `GET /ingest/verify` | Control Module / operator | Verify SHA-256 checksums for all books in the datalake. |
| `GET /ingest/verify/{book_id}` | Control Module / operator | Verify SHA-256 checksums for one book against `.manifest.json`. |
| `GET /worker/info` | Control Module | Inspect worker identity (`workerId`, `nodeId`) and active role state. |
| `POST /worker/role` | Control Module | Switch worker role or enable/disable ingestion at runtime. |
| `GET /worker/tasks` | Control Module / operator | Retrieve task execution records for the node-by-task evidence matrix. |
| `GET /status`, `GET /health`, `GET /ready` | Consul / Control Module | Operational status, liveness, and readiness checks. |

Possible successful statuses for `POST /ingest/{book_id}`:

- `downloaded`: The book has been downloaded from Project Gutenberg, verified, stored, and replicated to available peers.
- `already_downloaded`: The book was already complete locally or retrieved from a verified peer replica without downloading again from Project Gutenberg.

## 5. ActiveMQ messaging and failure recovery

Distributed messaging uses **Apache ActiveMQ Classic 6.3.2** (`jakarta.jms.*`) over OpenWire (`tcp://<broker_host>:61616`):

1. **`queue://ingestion.tasks` (Input queue – Competing Consumers):**
   - Producer: Control Module (or `POST /ingest/queue/{book_id}`).
   - Payload format:
     ```json
     {
       "taskId": "task-1342-uuid",
       "bookId": 1342,
       "attempt": 1,
       "timestamp": 1795978000000
     }
     ```
   - Crawlers connect with `queuePrefetch = 1` and `Session.CLIENT_ACKNOWLEDGE` so tasks are distributed evenly across active crawler replicas.
2. **`queue://indexing.tasks` (Output queue to Indexing Service):**
   - Published only after a book has been completely written, verified with SHA-256, and marked `.complete`.
   - Payload format (`PipelineEventMessage`):
     ```json
     {
       "taskId": "task-1342-uuid",
       "bookId": 1342,
       "stage": "INGESTION",
       "status": "INGESTED",
       "workerId": "worker-crawler-1",
       "nodeId": "node-1",
       "attempt": 1,
       "headerSha256": "...",
       "bodySha256": "...",
       "bundleUrl": "http://192.168.1.10:7001/ingest/books/1342/bundle",
       "message": "downloaded",
       "timestamp": 1795978001000
     }
     ```
3. **`queue://pipeline.events` (Audit and coordination queue to Control Module):**
   - Receives `CLAIMED`, `INGESTED`, and `FAILED` lifecycle events with `taskId`, `bookId`, `workerId`, `nodeId`, and `attempt`.
4. **Failure recovery and retries:**
   - A JMS message is acknowledged (`rawMessage.acknowledge()`) only after storage, replication, and downstream event publication succeed.
   - If a download fails or a physical crawler node crashes before acknowledgement, ActiveMQ recovers the session and redelivers the message using exponential backoff (`RedeliveryPolicy`, default `3` retries) to a surviving crawler instance.
   - If a local process crashes before writing `.complete`, temporary `.tmp` files are ignored by `isComplete(id)` and overwritten cleanly by the takeover or retry execution.

## 6. Concurrency, peer replication, and duplicate prevention

Multiple replicated crawler instances across physical computers are supported through three coordination layers:

1. **In-process locking and task claiming:** Per-book synchronization (`bookLocks`) and `TaskRegistry.tryClaim(...)` serialize concurrent operations for the same `book_id` within a node.
2. **Distributed duplicate prevention:** Before downloading from Project Gutenberg, a crawler verifies whether the book is already complete locally (`store.isComplete(id) && store.verify(id).valid()`) or already available on any peer crawler listed in `PEER_INGESTION_URLS` (`GET /ingest/books/{book_id}/bundle`). If a peer already holds a valid copy, the bundle is copied from the peer and verified by SHA-256 instead of re-downloading from the external source.
3. **Automatic peer replication:** After downloading a new book from Project Gutenberg, the crawler pushes the `BookBundle` (`PUT /ingest/books/{book_id}/replica`) to all configured peer crawlers. The receiving node validates both `headerSha256` and `bodySha256` before persisting the replica.

## 7. Document placement, durability, and cluster dependencies

- **Document placement and data replication:** Each physical node running an active crawler maintains its own persistent `DATALAKE_PATH` directory. When $N$ peer crawlers are interconnected via `PEER_INGESTION_URLS`, every newly downloaded book is replicated across all reachable crawler nodes (up to $N$ physical data replicas).
- **Durability and integrity verification:** Every document write uses temporary files in the target directory followed by `StandardCopyOption.ATOMIC_MOVE`. Cryptographic SHA-256 digests for `header.txt` and `body.txt` are stored in `.manifest.json` before `.complete` is created. Any replica transfer validates the payload against `.manifest.json` prior to disk persistence, and `GET /ingest/verify` audits on-disk files against their recorded checksums.
- **Surviving node access after failures:** If the primary crawler node that originally downloaded book $B$ goes offline, surviving peer crawlers continue serving `GET /ingest/books/{B}/bundle` from their local replicas, ensuring zero document unavailability for downstream indexers.
- **Supporting infrastructure dependencies:** Even when all crawler instances are replicated across machines, asynchronous task distribution depends on the **ActiveMQ broker** (`tcp://<broker_host>:61616`), and initial source acquisition depends on external network reachability to **Project Gutenberg** (`GUTENBERG_BASE_URL`). If ActiveMQ is temporarily unreachable, direct synchronous ingestion via `POST /ingest/{book_id}` and peer HTTP replication remain operational.

## 8. Interchangeable workers and responsibility boundaries

- **Interchangeable worker mechanism:** Each instance identifies itself via `WorkerContext` (`workerId`, `nodeId`, `currentRole`, `enabled`). Calling `POST /worker/role` with `{"role": "indexing", "enabled": true}` dynamically deactivates ingestion in hot-reload, closes the ActiveMQ `ingestion.tasks` consumer, and switches `GET /ready` to `503`. Switching back to `{"role": "ingestion", "enabled": true}` immediately resumes queue consumption without source or restart changes.
- **Node-by-task matrix evidence:** `GET /worker/tasks` exposes every `TaskRecord` (`taskId`, `bookId`, `workerId`, `nodeId`, `role`, `state`, `attempt`, `bodySha256`, `startedAt`, `updatedAt`) executed by the worker.
- **Responsibility boundaries:**
  - The Ingestion Service downloads, splits, verifies (SHA-256), replicates, and serves raw book bundles.
  - The Indexing Service consumes `indexing.tasks` (or HTTP notifications), fetches the book locally or via `/ingest/books/{book_id}/bundle`, and builds the index.
  - The Search Service serves search queries.
  - The Control Module coordinates pipeline state, service discovery, and worker role assignment.

## 9. Configuration reference

| Environment variable | Default | Purpose |
|---|---|---|
| `INGESTION_PORT` | `7001` | HTTP listener port. |
| `DATALAKE_PATH` | `book_datalake` | Local datalake directory path. |
| `INGESTION_TASKS_PATH` | `<DATALAKE_PATH>/.ingestion-tasks.json` | Persisted worker task history file. |
| `GUTENBERG_BASE_URL` | `https://www.gutenberg.org/cache/epub/` | Project Gutenberg source base URL. |
| `NODE_ID` | `<local-hostname>` | Physical computer host/node identifier. |
| `WORKER_ID` | `worker-<NODE_ID>-<INGESTION_PORT>` | Unique application worker identifier. |
| `WORKER_ROLE` | `ingestion` | Initial role assigned to the worker. |
| `WORKER_ENABLED` | `true` | Initial active state of the worker. |
| `PEER_INGESTION_URLS` | *(empty)* | Comma-separated base URLs of peer crawler nodes. |
| `INGESTION_ADVERTISE_HOST` | `<NODE_ID>` | Host/IP advertised to Consul and used as default host for `INGESTION_PUBLIC_URL`. |
| `INGESTION_PUBLIC_URL` | `http://<INGESTION_ADVERTISE_HOST>:<INGESTION_PORT>` | Base URL advertised in ActiveMQ events for remote bundle access. |
| `CONSUL_ENABLED` | `false` | Enable automatic registration and deregistration with Consul. |
| `CONSUL_REQUIRED` | `false` | Abort startup if Consul registration fails when `CONSUL_ENABLED=true`. |
| `CONSUL_URL` / `CONSUL_HTTP_ADDR` | `http://127.0.0.1:8500` | Consul HTTP API address (`CONSUL_URL` takes precedence over `CONSUL_HTTP_ADDR`). |
| `CONSUL_SERVICE_NAME` | `ingestion` | Service name registered in Consul (matches `CONTROL_INGESTION_SERVICE`). |
| `CONSUL_HTTP_TOKEN` | *(empty)* | Optional ACL token sent in `X-Consul-Token` header. |
| `ACTIVEMQ_URL` | `tcp://localhost:61616` | ActiveMQ 6.3.2 OpenWire broker URL. |
| `ACTIVEMQ_ENABLED` | `true` | Enable or disable ActiveMQ background consumer at startup. |
| `ACTIVEMQ_REQUIRED_FOR_READY` | `false` | Require active broker connection for `GET /ready` to return `200`. |
| `ACTIVEMQ_INGESTION_QUEUE` | `ingestion.tasks` | Queue from which ingestion tasks are claimed. |
| `ACTIVEMQ_INDEXING_QUEUE` | `indexing.tasks` | Queue notified when a book is ingested and ready for indexing. |
| `ACTIVEMQ_EVENTS_QUEUE` | `pipeline.events` | Queue receiving `CLAIMED`, `INGESTED`, and `FAILED` coordination events. |
| `ACTIVEMQ_MAX_REDELIVERIES` | `3` | Maximum automatic ActiveMQ redelivery attempts on task failure. |
| `ACTIVEMQ_REDELIVERY_DELAY_MS` | `500` | Initial delay (ms) before redelivery with exponential backoff. |
