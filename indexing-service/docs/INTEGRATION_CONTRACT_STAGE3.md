# Integration Contract – Indexing Service (Stage 3)

**Contract version:** 2.0.0  
**Provider:** Indexing Service (`com.mindsweeper.indexing`)  
**Internal caller:** Control Module / workflow coordinator  
**Downstream consumer:** Search Service  
**Default address:** `http://localhost:7002`  
**Architecture:** A – Complete local index replicas

## 1. Service responsibilities and architecture

The Indexing Service is responsible for maintaining the metadata database and inverted index used by the Search Service.

In Stage 3, the service supports a distributed deployment in which multiple Indexing instances maintain complete local copies of the index.

Each instance:

- Reads complete books from its configured Ingestion datalake.
- Consumes indexing events from ActiveMQ when messaging is enabled.
- Downloads and validates book bundles.
- Updates its local metadata database and inverted index.
- Notifies configured peer Indexing instances about new or updated books.
- Exposes operational and replication endpoints.
- Periodically compares its indexed book IDs with those of its peers and sends missing local books to them.

The architecture uses HTTP replication between Indexing instances. ActiveMQ distributes ingestion events, while peer communication is responsible for keeping the complete local index replicas synchronized.

Each instance must use its own local datalake and datamart paths when deployed on separate machines.

## 2. Ingestion-to-indexing input contract

The Indexing Service reads the Ingestion Service datalake rooted at `DATALAKE_PATH` (default `book_datalake`).

Expected structure:

```text
<DATALAKE_PATH>/
  <book_id>/
    header.txt
    body.txt
    .manifest.json
    .complete
```

A book is ready only when `.complete`, `header.txt` and `body.txt` are regular files and `body.txt` is not blank.

The reader captures file attributes before and after reading to detect replacement during the read.

The `.complete` marker must be created by Ingestion only after the text files and manifest have been written successfully.

### 2.1 Bundle retrieval

Indexing retrieves books through the Ingestion HTTP endpoint:

`GET /ingest/books/{book_id}/bundle`

The bundle contains the book files and manifest information required by Indexing.

The `BookBundleReceiver` validates the received bundle, including its SHA-256 hashes and declared byte sizes, before writing it to the local datalake.

The completion marker is written only after the received files have been stored successfully.

The `bundleUrl` received in an indexing event can be absolute or relative. Relative URLs are resolved using `INGESTION_BASE_URL`.

For multi-machine deployments, the Ingestion URL must be reachable from every Indexing instance. A `localhost` URL is suitable only when the services are running on the same machine.

## 3. ActiveMQ integration

The Indexing Service can consume ingestion completion events from ActiveMQ Classic.

**Default broker URL:**

`tcp://localhost:61616`

**Default input queue:**

`indexing.tasks`

Messaging can be enabled or disabled using `ACTIVEMQ_ENABLED`.

### 3.1 Accepted events

The consumer accepts events with:

- `stage = INGESTION`
- `status = INGESTED`
- A non-empty `taskId`
- A positive `bookId`
- A non-empty `bundleUrl`

The event contract includes:

| Field | Meaning |
|---|---|
| `taskId` | Ingestion task identifier. |
| `bookId` | Book identifier. |
| `stage` | Pipeline stage. |
| `status` | Event status. |
| `workerId` | Ingestion worker identifier. |
| `nodeId` | Originating node identifier. |
| `attempt` | Processing attempt. |
| `headerSha256` | Header checksum. |
| `bodySha256` | Body checksum. |
| `bundleUrl` | URL used to retrieve the book bundle. |
| `message` | Additional status information. |
| `timestamp` | Event timestamp. |

### 3.2 Message processing

For an accepted event, the Indexing consumer:

1. Retrieves the book bundle from Ingestion.
2. Validates and stores the bundle in the local datalake.
3. Updates the local index.
4. Notifies configured peer Indexing instances.
5. Commits the JMS session after successful processing.

If processing fails, the JMS session is rolled back so ActiveMQ can redeliver the message according to the configured redelivery policy.

The consumer uses a transacted JMS session and a bounded redelivery policy.

**Important:** `indexing.tasks` is a queue, not a broadcast topic. Multiple consumers connected to the same queue compete for messages; each message is normally delivered to one consumer. Complete index replication is therefore handled through HTTP peer replication rather than relying on every Indexing instance consuming the same event.

## 4. HTTP interface inventory

These endpoints are internal and operational. The front-end-facing search API belongs to Search Service.

| Method and path | Provider | Consumer | Meaning |
|---|---|---|---|
| `POST /index/update/{book_id}` | Indexing | Control / operator | Index or refresh one ready book. |
| `POST /index/rebuild` | Indexing | Control / operator | Rebuild both datamarts from all ready books. |
| `GET /index/status` | Indexing | Control / operator | Read index counts, version and publication status. |
| `GET /status` | Indexing | Operator | Basic service status. |
| `GET /health` | Indexing | Health check / operator | Check whether the service is running. |
| `GET /ready` | Indexing | Health check / orchestrator | Check whether the service is ready to serve requests. |
| `POST /replication/books/{book_id}` | Indexing | Peer Indexing instance | Receive and index a replicated book. |
| `GET /replication/books` | Indexing | Peer Indexing instance | Return the list of locally indexed book IDs. |

The exact API schemas should be maintained in the project's OpenAPI specification when available.

### 4.1 `POST /index/update/{book_id}`

No request body. `book_id` must be a positive integer.

The operation is synchronous. A successful response means the metadata row and inverted index have been published.

For unchanged data, the service reports that the book is already indexed. Repeated requests do not append duplicate IDs because metadata uses a SQLite primary key and postings use set semantics.

Errors include:

- `400 invalid_book_id`: malformed or non-positive identifier.
- `409 book_not_ready`: missing completion marker/files, blank body or files changed while reading.
- `500 indexing_io_error`: SQLite or JSON publication failure.

If recovery is required after an interrupted publication, a full rebuild must be performed before normal individual updates can continue.

### 4.2 `POST /index/rebuild`

No request body.

The service scans positive numeric directories directly below `DATALAKE_PATH`.

Complete books are processed; incomplete directories are skipped. The rebuild replaces all metadata rows and the entire inverted index with the result derived from the datalake.

A missing datalake root or a non-readiness I/O error aborts the rebuild.

### 4.3 `GET /index/status`

Returns information about the current local index.

Example based on the Stage 3 response:

```json
{
  "booksIndexed": 7,
  "lastUpdate": "2026-12-06T18:15:24Z",
  "indexSizeBytes": 955512,
  "indexSizeMB": 0.9112,
  "version": "<sha256-of-published-content>",
  "uniqueTerms": 24287,
  "updateInProgress": false,
  "books_indexed": 7
}
```

`indexSizeBytes` is the combined on-disk size of `metadata.db` and `inverted_index.json`.

`indexSizeMB` is calculated using MiB (`bytes / 1,048,576`).

`version` is a SHA-256 digest of a deterministic representation of the published metadata and inverted index. It is not a UUID.

The canonical representation excludes node-local paths such as `bodyPath`, allowing equivalent indexes on different machines to produce the same version.

`updateInProgress` indicates whether a publication or recovery is pending.

### 4.4 Health and readiness

`GET /health` reports whether the HTTP service is running.

`GET /ready` reports whether the Indexing Service can safely serve normal requests.

Readiness is false when publication recovery is required or a publication is pending.

Health and readiness are separate concepts: a process may be running while it is not ready to serve indexing operations.

## 5. Replication contract – Architecture A

Architecture A maintains a complete local copy of the metadata database and inverted index on every Indexing node.

Replication is performed through HTTP between peer instances.

### 5.1 Receive a replicated book

`POST /replication/books/{book_id}`

The receiving instance accepts a JSON request containing:

```json
{
  "taskId": "task-123",
  "bookId": 123,
  "bundleUrl": "http://localhost:7001/ingest/books/123/bundle"
}
```

The receiving node:

1. Validates the requested book identifier.
2. Retrieves the bundle from the specified Ingestion URL.
3. Validates the bundle and its manifest.
4. Stores the book in its own local datalake.
5. Updates its own metadata database and inverted index.

The receiving endpoint does not propagate the same replication request to other peers. This prevents replication loops.

If the book is already present and its metadata and terms are identical, the operation is idempotent and does not create duplicate index entries.

### 5.2 List locally indexed books

`GET /replication/books`

Returns the book IDs currently present in the local published index.

Example:

```json
{
  "books": [11, 84, 740, 1342, 1661, 2701, 3000],
  "count": 7
}
```

The list is used by peers to compare their indexed book sets.

### 5.3 Notify peers after indexing

After successfully indexing a book received through ActiveMQ, the originating Indexing instance sends a replication request to each configured peer.

A successful peer response confirms that the peer accepted and processed the replication request.

If a peer cannot be reached or returns an unsuccessful HTTP response, the replication operation fails. The originating JMS session is rolled back so the message can be retried.

This means a peer outage can cause repeated message deliveries. Already completed local indexing operations are idempotent, so repeated deliveries do not create duplicate postings.

### 5.4 Periodic synchronization

When peer URLs are configured, the Indexing Service starts a periodic synchronization task.

The current implementation:

1. Obtains the local set of indexed book IDs.
2. Requests the indexed book list from each peer.
3. Identifies books present locally but missing from that peer.
4. Sends replication requests for those missing books.

The scheduler starts after an initial delay of approximately five seconds and repeats every thirty seconds.

For bidirectional reconciliation, peer configuration must be reciprocal: each node must list the other node in `INDEXING_PEER_URLS`.

The periodic process compares indexed book IDs, not complete content hashes for every book. It is intended to repair missing books, not to detect arbitrary differences in the content of books already indexed.

## 6. Metadata schema

The metadata table follows this structure:

```sql
CREATE TABLE IF NOT EXISTS books (
    book_id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    author TEXT NOT NULL,
    language TEXT NOT NULL,
    year INTEGER,
    body_path TEXT NOT NULL
);
```

SQLite indexes are created for `author`, `title`, `language` and `year`.

Updates use `INSERT OR REPLACE`. Rebuild deletes and reinserts the complete set in a transaction.

The `year` column is nullable. SQL `NULL` values are preserved as Java `null`, rather than being interpreted as year zero.

`body_path` is a local filesystem path and can differ between Indexing nodes. It is not included in the canonical index version.

## 7. Inverted index

`inverted_index.json` has this shape:

```json
{
  "adventure": [5, 1342],
  "prejudice": [1342],
  "universally": [1342]
}
```

The key is a normalized word. The value is a sorted list of book IDs in which that word appears.

Each ID appears at most once per word. Term frequencies are not stored.

The indexing process:

1. Reads `body.txt` using UTF-8.
2. Converts text to lowercase with `Locale.ROOT`.
3. Splits on non-letter and non-number Unicode characters.
4. Keeps words whose Java `String.length()` is greater than one.
5. Stores distinct terms per book using set semantics.

The index uses sorted maps and sets to provide deterministic serialization and version generation.

## 8. Datamart paths and publication consistency

Default datamart output:

```text
<DATAMART_PATH>/
  metadata.db
  inverted_index.json
  .index.lock
  .indexing-in-progress
```

`metadata.db` and `inverted_index.json` are the two application datamarts.

`.index.lock` is an inter-process coordination file. `.indexing-in-progress` is a fail-closed recovery marker.

The writer performs the following under an exclusive OS file lock:

1. Serializes the complete new JSON index into a temporary file in the datamart directory.
2. Backs up the previous JSON file when one exists.
3. Creates `.indexing-in-progress`.
4. Applies metadata changes inside a SQLite transaction.
5. Atomically replaces `inverted_index.json`.
6. Commits the SQLite transaction.
7. Removes `.indexing-in-progress` and releases the lock.

If the operation fails before commit, the SQLite transaction is rolled back and the previous JSON is restored when possible.

If the process is terminated during publication, the marker remains. Readers must refuse to load the pair until a successful `/index/rebuild` repairs it.

The Indexing Service uses an in-process fair `ReentrantLock` to serialize its own mutations and an OS file lock to coordinate local processes.

**The file lock coordinates processes sharing the same host/filesystem; it is not a distributed lock between separate machines.**

## 9. Concurrency, idempotency and consistency

- A fair in-process `ReentrantLock` serializes `updateBook` and `rebuild`.
- An OS file lock coordinates publication with other local processes.
- A SQLite primary key prevents duplicate metadata rows.
- Inverted-index postings use sets of book IDs, preventing duplicate IDs for a term.
- Updating a changed book removes its old ID from existing postings, deletes empty terms and adds its new distinct words.
- Repeated ingestion or replication events are safe when the local book contents are unchanged.
- The publication marker prevents readers from using a partially published metadata/index pair.
- JMS transactions allow failed processing to be rolled back and retried.
- Peer replication is performed over HTTP and can fail independently of local indexing.

The current implementation does not provide a distributed transaction spanning ActiveMQ, all peer HTTP requests and every node's local datamart.

## 10. Configuration

The following environment variables configure an Indexing instance:

| Environment variable | Default | Purpose |
|---|---|---|
| `NODE_ID` | `indexer-local` | Logical identifier of the Indexing node. |
| `INDEXING_PORT` | `7002` | HTTP port. |
| `DATALAKE_PATH` | `book_datalake` | Local Ingestion datalake copy. |
| `DATAMART_PATH` | `book_datamart` | Local metadata and inverted-index directory. |
| `ACTIVEMQ_ENABLED` | `true` | Enables or disables the JMS consumer. |
| `ACTIVEMQ_URL` | `tcp://localhost:61616` | ActiveMQ broker URL. |
| `ACTIVEMQ_INDEXING_QUEUE` | `indexing.tasks` | Input queue for indexing events. |
| `INGESTION_BASE_URL` | `http://localhost:7001` | Base URL used to retrieve book bundles. |
| `INDEXING_PEER_URLS` | Empty | Comma-separated HTTP base URLs of peer Indexing nodes. |

### 10.1 Example: two local instances

**Node A:**

```text
NODE_ID=indexer-A
INDEXING_PORT=7002
DATALAKE_PATH=./data/node-a/book_datalake
DATAMART_PATH=./data/node-a/book_datamart
INGESTION_BASE_URL=http://localhost:7001
ACTIVEMQ_ENABLED=true
ACTIVEMQ_URL=tcp://localhost:61616
ACTIVEMQ_INDEXING_QUEUE=indexing.tasks
INDEXING_PEER_URLS=http://localhost:7003
```

**Node B:**

```text
NODE_ID=indexer-B
INDEXING_PORT=7003
DATALAKE_PATH=./data/node-b/book_datalake
DATAMART_PATH=./data/node-b/book_datamart
INGESTION_BASE_URL=http://localhost:7001
ACTIVEMQ_ENABLED=false
INDEXING_PEER_URLS=http://localhost:7002
```

In this local simulation, Node A consumes ActiveMQ events and replicates the resulting books to Node B. Both nodes participate in periodic peer synchronization.

For deployment on separate machines, replace `localhost` with network-reachable hostnames or IP addresses. Each node must be able to reach the Ingestion service and its configured peers.

## 11. Validation performed

The following integration checks have been performed in a local two-instance environment:

- Both Indexing instances started successfully and exposed their health endpoints.
- Both instances reported ready status.
- Ingestion successfully downloaded books and published indexing events.
- Node A consumed events from `indexing.tasks`.
- Node A downloaded bundles and updated its local datalake and datamarts.
- Node A successfully replicated books to Node B through HTTP.
- Both nodes reported matching book counts, index sizes, unique-term counts and version hashes.
- Duplicate processing of an already indexed book did not create duplicate index entries.
- A peer outage caused replication failures and JMS message redelivery.
- After the peer became available, a retried message was successfully processed and replicated.
- The final observed state contained seven books on both nodes, with matching version:
  `3049f4953702d396f8d263fab98e32170d636d8e436dcf3c37c399d20a52582b`

The periodic synchronization mechanism is implemented, but an isolated test proving that it independently repairs every possible missed-book scenario remains pending.

## 12. Limitations and operational considerations

- The current implementation is a prototype of complete local index replication, not a production-grade distributed database.
- HTTP replication endpoints do not yet implement application-level authentication. Deployment should restrict access to trusted networks until authentication and authorization are added.
- Peer URLs and Ingestion URLs must be reachable from every participating node.
- `localhost` is valid only for services on the same machine.
- ActiveMQ queue consumers compete for messages; the queue itself does not broadcast events to all Indexing instances.
- A failure to replicate to a peer can cause JMS redelivery and eventually dead-letter queue routing if the configured retry limit is exhausted.
- The current periodic synchronization compares book IDs and repairs missing books. It does not automatically reconcile arbitrary changes to a book that already exists on both nodes.
- Local file locks do not coordinate writes across separate hosts.
- A full cluster deployment would require stronger service discovery, authentication, failure handling and distributed consistency mechanisms.
- Local simulation results do not establish performance or scalability across physical machines.

## 13. Caller behavior

Callers should use finite HTTP timeouts.

A timeout does not prove that the operation was cancelled. A safe retry is to query status or repeat an idempotent update request.

The caller must not index a book before Ingestion Service confirms that it is available.

Search Service must follow the shared-lock and publication-marker protocol described in Section 8 whenever it loads or refreshes its metadata/index cache. It must build one in-memory search view from both datamarts while holding the same read lock, rather than loading the files independently.

---

**End of Integration Contract – Indexing Service, Stage 3.**