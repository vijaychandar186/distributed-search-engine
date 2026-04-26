# Developer Documentation — Distributed Search Engine

A ground-up implementation of every layer of a distributed search engine: HTTP server, key-value store, distributed analytics engine, web crawler, inverted indexer, PageRank, and a search frontend. No third-party frameworks. Everything is written in Java and communicates over HTTP.

---

## Table of Contents

1. [Web Server](#1-web-server)
2. [Dynamic Routing](#2-dynamic-routing)
3. [HTTPS and Sessions](#3-https-and-sessions)
4. [Key-Value Store — In-Memory](#4-key-value-store--in-memory)
5. [Key-Value Store — Persistence](#5-key-value-store--persistence)
6. [Flame Analytics Engine — Core](#6-flame-analytics-engine--core)
7. [Flame Analytics Engine — Extended Operations](#7-flame-analytics-engine--extended-operations)
8. [Web Crawler](#8-web-crawler)
9. [Indexer and PageRank](#9-indexer-and-pagerank)
10. [Search Frontend](#10-search-frontend)
11. [System Wiring](#11-system-wiring)

---

## 1. Web Server

**Package:** `engine.webserver`

The web server speaks HTTP/1.1 over TCP. It handles persistent connections, concurrent clients, binary and text files, and correct MIME types.

### How it works

The server opens a `ServerSocket` on a given port. The main thread loops on `accept()`. Each accepted connection is handed off to a worker thread; the main thread immediately goes back to waiting. The worker thread owns that connection for its entire lifetime.

Within a connection, the worker reads requests in a loop. Each request is parsed incrementally from the raw byte stream — never assuming that the entire request arrives at once. The parsing looks for the double CRLF (`\r\n\r\n`) that separates headers from the body, then uses the `Content-Length` header (if present) to read exactly that many body bytes before processing the next request.

### Request parsing

Read bytes until `\r\n\r\n` is found. Convert the header block to a string and split on `\r\n`. The first line is the request line (`METHOD /path HTTP/1.1`). Each subsequent line is a header in `Name: Value` form. Header names are case-insensitive.

### Response format

Every response starts with a status line (`HTTP/1.1 200 OK\r\n`), followed by headers (one per line, each ending `\r\n`), a blank line (`\r\n`), and optionally a body. Always include `Content-Length` so the client knows where the response ends. Use `BufferedOutputStream` for the response writer — never a `PrintWriter` for the body portion, which would corrupt binary files.

### MIME types

| Extension | Content-Type |
|---|---|
| `.html`, `.htm` | `text/html` |
| `.txt` | `text/plain` |
| `.css` | `text/css` |
| `.js` | `application/javascript` |
| `.json` | `application/json` |
| `.jpg`, `.jpeg` | `image/jpeg` |
| `.png` | `image/png` |
| `.gif` | `image/gif` |
| `.svg` | `image/svg+xml` |
| `.ico` | `image/x-icon` |
| anything else | `application/octet-stream` |

### Error responses

| Situation | Code |
|---|---|
| Missing method, URL, protocol, or `Host:` header | 400 Bad Request |
| File exists but is not readable | 403 Forbidden |
| URL contains `..` | 403 Forbidden |
| File not found | 404 Not Found |
| Method is POST or PUT (static mode) | 405 Not Allowed |
| Unknown method | 501 Not Implemented |
| Protocol is not `HTTP/1.1` | 505 Version Not Supported |

### Static file serving

If a static file directory is configured, the server appends the URL path to the directory and returns the file. Binary files are returned as-is using stream I/O, not character I/O.

### Concurrency

Each connection gets its own thread. Use `ConcurrentHashMap` for any shared state — `HashMap` is not thread-safe under concurrent writes.

### Performance notes

With `BufferedOutputStream`, throughput should comfortably exceed 1,000 requests/second on localhost. Without buffering, syscall overhead from tiny writes dominates. Avoid busy-waiting anywhere in the server; use blocking I/O throughout.

---

## 2. Dynamic Routing

**Package:** `engine.webserver`

Extends the static server with a route table so that application code can register handlers for specific URL patterns without subclassing or modifying the server.

### API

```java
Server.port(8080);
Server.get("/hello/:name", (req, res) -> "Hello " + req.params("name"));
Server.post("/form", (req, res) -> { ... return "ok"; });
Server.staticFiles.location("public/");
```

The server starts on the first call to `get`, `post`, `put`, or `staticFiles.location`. The `port()` call (if any) must come before those.

### Route matching

Split both the request URL and the route pattern on `/`. A match requires:
1. Equal number of segments.
2. Each segment either matches exactly, or the pattern segment starts with `:` (named parameter).

Named parameters are extracted into a map and returned by `req.params("name")`.

If no route matches, fall through to static file serving (if configured).

### Query parameters

Query parameters appear after `?` in the URL (`/search?q=foo&page=2`). They also appear in the body when `Content-Type: application/x-www-form-urlencoded`. In both cases, split on `&`, then split each piece on `=`, and URL-decode both sides using `java.net.URLDecoder.decode`.

### Request object

`Request` exposes:
- `params(name)` — named path parameters
- `queryParams(name)` — URL/body query parameters
- `body()` / `bodyAsBytes()` — request body
- `headers(name)` — request headers
- `ip()` — client IP address

### Response object

`Response` exposes:
- `status(code)` — override the default 200
- `type(contentType)` — set `Content-Type`
- `header(name, value)` — add a response header
- `body(string)` / `bodyAsBytes(bytes)` — set response body
- `write(string)` — write directly to the socket (bypasses buffering); triggers header flush on first call
- `redirect(url, code)` — send a redirect response

### Error handling

If a route handler throws any exception and `write()` has not been called, return `500 Internal Server Error`. If `write()` has been called, just close the connection.

---

## 3. HTTPS and Sessions

**Package:** `engine.webserver`

Adds TLS support and server-side session management.

### HTTPS

Call `Server.securePort(443)` before registering routes. The server will then accept connections on two ports simultaneously: plain HTTP on the port set by `port()`, and HTTPS on the secure port.

The TLS certificate is loaded from `keystore.jks` in the working directory with the password `secret`. Create a self-signed cert for development:

```bash
keytool -genkeypair -keyalg RSA -alias selfsigned -keystore keystore.jks \
        -storepass secret -dname "CN=localhost, OU=Dev, O=Dev, L=Dev, C=US"
```

For production, use Let's Encrypt and convert the certificate:

```bash
# Convert PEM to PKCS12
openssl pkcs12 -export -in fullchain.pem -inkey privkey.pem \
               -out keystore.p12 -name mydomain -password pass:secret

# Convert PKCS12 to JKS
keytool -importkeystore -deststorepass secret -destkeypass secret \
        -deststoretype pkcs12 -srckeystore keystore.p12 \
        -srcstoretype PKCS12 -srcstorepass secret \
        -alias mydomain -destkeystore keystore.jks
```

Two separate server loops run in two threads — one on the plain socket, one on the TLS socket. Both share the same route table and session store.

### Sessions

Sessions let the server associate state with a particular browser across multiple requests. They are identified by a cookie called `SessionID`.

When `req.session()` is called:
1. Check for a `SessionID` cookie in the request.
2. If it exists and maps to a live session, update the session's last-accessed time and return it.
3. Otherwise, create a new session: generate a random ID of at least 120 bits (e.g., 20 characters from a 64-character alphabet), store it in a `ConcurrentHashMap`, and set a `Set-Cookie: SessionID=...` header on the response.

If `req.session()` is never called, no cookie is set.

### Session expiration

Each session has a max inactive interval (default 300 seconds). A background thread wakes every few seconds, scans the session map, and removes any session whose last-accessed timestamp is older than its max interval. Before returning a session from `req.session()`, also check expiry inline and treat the session as absent if it has expired — even if the cleanup thread has not yet removed it.

### Session interface

```java
Session s = req.session();
s.attribute("user", "alice");       // store
String user = s.attribute("user");  // retrieve
s.maxActiveInterval(600);           // extend to 10 minutes
s.invalidate();                     // destroy immediately
s.id();                             // get session ID
s.creationTime();                   // milliseconds since epoch
s.lastAccessedTime();
```

---

## 4. Key-Value Store — In-Memory

**Packages:** `engine.kvs`, `engine.generic`

A sharded, coordinator-based key-value store where data lives in memory. Clients interact with workers directly; the coordinator just tracks membership.

### Architecture

```
KVSClient  →  Coordinator (tracks workers)
           →  Worker1 (owns key range A–M)
           →  Worker2 (owns key range M–Z, wraps)
```

Each worker has an ID (five random lowercase letters, persisted in a file called `id` in the storage directory). The coordinator keeps a sorted list of active workers by ID. Key routing uses consistent hashing: a key belongs to the first worker whose ID is greater than or equal to the key, wrapping around to the lowest-ID worker if no such worker exists.

### Coordinator

Start: `java engine.kvs.Coordinator <port>`

Exposes two HTTP endpoints:

- `GET /ping?id=x&port=y` — register or refresh a worker. The worker's IP is taken from the request source. Returns `OK` or 400 if `id`/`port` are missing.
- `GET /workers` — returns `k\nid,ip:port\n...` where `k` is the worker count.
- `GET /` — HTML page showing the worker table with links to each worker's web UI.

Workers that have not pinged within 15 seconds are considered dead and removed from the list.

### Worker

Start: `java engine.kvs.Worker <port> <storageDir> <coordinatorAddr>`

On startup, look for a file `<storageDir>/id`. If it exists, read the worker ID from it; otherwise generate five random lowercase letters, write them to the file, and use them as the ID.

Sends a `GET /ping` to the coordinator every 5 seconds (via a background thread).

Data model: a `ConcurrentHashMap<String, ConcurrentHashMap<String, Row>>` — table name → (row key → Row). A `Row` holds a string key and a map of column names to byte array values.

HTTP endpoints:

- `PUT /data/<table>/<row>/<col>` — store the request body bytes at `table[row][col]`. Creates the table and row if they do not exist.
- `GET /data/<table>/<row>/<col>` — return the bytes at `table[row][col]`, or 404 if any level is missing.

### KVSClient

`KVSClient` is the library used by all other components to talk to the KVS. It downloads the worker list from the coordinator and routes each operation to the correct worker based on consistent hashing.

```java
KVSClient kvs = new KVSClient("localhost:8000");
kvs.put("mytable", "rowkey", "colname", "value".getBytes());
byte[] val = kvs.get("mytable", "rowkey", "colname");
Row row = kvs.getRow("mytable", "rowkey");
Iterator<Row> iter = kvs.scan("mytable", null, null);
```

### Generic coordinator/worker base

`generic.Coordinator` and `generic.Worker` contain the shared logic (ping thread, worker registry, expiry) so that both the KVS and Flame coordinator/worker can extend them without duplicating code.

---

## 5. Key-Value Store — Persistence

**Package:** `engine.kvs`

Extends the in-memory KVS with on-disk storage for tables whose names start with `pt-` (persistent table).

### Persistent tables

For a persistent table, the worker creates a subdirectory inside its storage directory named after the table. Each row is stored as a separate file; the filename is `KeyEncoder.encode(rowKey)` (a safe, filesystem-compatible encoding). The file content is `Row.toByteArray()`.

Reads and writes for persistent tables go directly to disk — no in-memory cache is kept.

### Additional HTTP endpoints

- `GET /data/<table>/<row>` — return the entire row serialized with `Row.toByteArray()`, or 404.
- `GET /data/<table>` — stream all rows in the table, each followed by a newline (ASCII 10). Use the response `write()` method — do not buffer the whole table in memory. Supports `?startRow=X&endRowExclusive=Y` query params for range scans.
- `PUT /rename/<table>` — rename the table (body contains the new name). Returns 404 if the source does not exist, 409 if the destination already exists, 400 if the `pt-` prefix changes.
- `PUT /delete/<table>` — delete the table (and its directory, if persistent). Returns 404 if not found.
- `GET /tables` — return a newline-separated list of all table names.
- `GET /count/<table>` — return the number of rows as an ASCII string, or 404.

### Web UI

- `GET /` — HTML table listing all tables with row counts and links.
- `GET /view/<table>` — HTML table showing 10 rows, sorted by key. Columns are the union of all column names across those 10 rows. Includes a "Next" link (via `?fromRow=` parameter) for pagination.

### Row serialization

`Row.toByteArray()` produces a compact binary representation. `Row.readFrom(InputStream)` deserializes it. These are used for the streaming read endpoint and for on-disk storage.

---

## 6. Flame Analytics Engine — Core

**Package:** `engine.flame`

A Spark-inspired distributed analytics engine. Jobs are submitted as JAR files. The coordinator executes the job's `run()` method; workers execute individual RDD operations in parallel.

### Concepts

- **RDD** (Resilient Distributed Dataset): a distributed collection of strings, backed by a KVS table. Each row has an arbitrary unique key and a column called `value`.
- **PairRDD**: a distributed collection of (key, value) string pairs, backed by a KVS table. Each KVS row represents all pairs with the same key; each column in that row is one value.
- **FlameContext**: the entry point for a job. Used to create RDDs and write output back to the submitter.

### Starting a job

Submit via HTTP POST to `/submit` on the coordinator:

```
POST /submit?class=com.example.MyJob&arg1=foo&arg2=bar
Body: <JAR file bytes>
```

The coordinator adds the JAR to its classpath, sends it to each worker (who also add it), then calls `MyJob.run(FlameContext ctx, String[] args)`.

Use the provided `FlameSubmit` tool:

```bash
java -cp bin engine.flame.FlameSubmit localhost:9000 myjob.jar com.example.MyJob arg1 arg2
```

### FlameContext

```java
FlameRDD rdd = ctx.parallelize(List.of("a", "b", "c"));
ctx.output("some result string");  // returned to submitter when job ends
KVSClient kvs = ctx.getKVS();     // direct KVS access
```

### RDD operations

```java
FlameRDD mapped   = rdd.flatMap(s -> List.of(s.toUpperCase()));
FlameRDD mapped2  = rdd.map(s -> s + "!");
long count        = rdd.count();
List<String> data = rdd.collect();
List<String> top5 = rdd.take(5);
rdd.saveAsTable("my-output-table");
```

### PairRDD operations

```java
FlamePairRDD pairs       = rdd.mapToPair(s -> new FlamePair(s, "1"));
FlamePairRDD folded      = pairs.foldByKey("0", (acc, v) -> String.valueOf(Integer.parseInt(acc) + Integer.parseInt(v)));
List<FlamePair> collected = pairs.collect();
```

### How operations execute

When `flatMap` (for example) is called on an RDD:

1. The coordinator picks a fresh output table name.
2. Using the `Partitioner`, it assigns key ranges to Flame workers — ideally giving each worker the key range that its co-located KVS worker owns, to minimize network I/O.
3. The coordinator sends an HTTP POST to each worker (in parallel, via threads) with: the operation name, the serialized lambda, the input/output table names, the KVS coordinator address, and the key range.
4. Each worker scans its assigned range from the input KVS table, applies the lambda, and writes results to the output table.
5. The coordinator waits for all workers to respond (via `Thread.join()`), checks for errors, and returns a new RDD backed by the output table.

### Lambda serialization

Lambdas passed to RDD operations are serialized with the `Serializer` class (Java object serialization). Workers deserialize them using the job's JAR file as the class source, which is why the JAR must be distributed to all workers before execution begins.

### Partitioner

`Partitioner` maps KVS key ranges to Flame workers. Add KVS workers with `addKVSWorker(addr, startKey, endKey)` and Flame workers with `addFlameWorker(addr)`. Call `assignPartitions()` to get a list of `Partition` objects, each with a key range and an assigned Flame worker. The last KVS worker wraps around (call `addKVSWorker` twice: once with `null` as the end, once with `null` as the start).

---

## 7. Flame Analytics Engine — Extended Operations

**Package:** `engine.flame`

Additional RDD/PairRDD operations needed for crawling, indexing, and PageRank.

### RDD operations added

```java
FlameRDD distinct  = rdd.distinct();            // remove duplicates
FlameRDD filtered  = rdd.filter(s -> s.length() > 3);
FlameRDD fromKVS   = ctx.fromTable("mytable", row -> row.get("url"));
FlamePairRDD pairs = rdd.flatMapToPair(s -> List.of(new FlamePair(s, "1")));
String result      = rdd.fold("0", (acc, v) -> acc + v);
```

**distinct()** trick: use the value as the KVS row key. Duplicates overwrite each other, leaving one copy.

**fold()** works across the whole RDD: each worker accumulates over its assigned range, then the coordinator does a final aggregation round over all worker results.

### PairRDD operations added

```java
FlamePairRDD joined  = pairs1.join(pairs2);         // inner join on key
FlamePairRDD flatMapped = pairs.flatMap(p -> ...);
FlamePairRDD flatPairs  = pairs.flatMapToPair(p -> ...);
```

**join()** takes two input tables. For each row key in one table, look up the same key in the other table. Produce output entries for every combination of values from both sides. The output column name should be unique (e.g., hash of both input column names).

**fold()** (on RDD) sends one aggregate per worker to the coordinator, which does a final combine.

### WordCount example

```java
FlameRDD words = ctx.parallelize(List.of("the cat sat", "on the mat"))
    .flatMap(line -> Arrays.asList(line.split(" ")));
FlamePairRDD counts = words
    .mapToPair(w -> new FlamePair(w, "1"))
    .foldByKey("0", (a, b) -> String.valueOf(Long.parseLong(a) + Long.parseLong(b)));
ctx.output(counts.collect().toString());
```

---

## 8. Web Crawler

**Package:** `engine.jobs` — `Crawler.java`

A distributed BFS crawler built on Flame. Runs as a Flame job; parallelism comes from multiple Flame workers executing the `flatMap` concurrently.

### Algorithm

```
frontier = parallelize([seedURL])
while frontier.count() > 0:
    frontier = frontier.flatMap(url -> crawl(url))
```

`crawl(url)` returns a list of new URLs to add to the frontier (or empty list).

### Per-URL crawl logic

1. **URL-seen check**: hash the URL and look for it in `pt-crawl`. If found, return empty list.
2. **Robots.txt**: before making any request to a host, fetch `/robots.txt`. Cache it in `pt-hosts` under `host:port`. Parse rules for `User-agent: distributed-search-crawler` first; fall back to `User-agent: *`. If a Crawl-delay directive is present, honor it.
3. **Rate limiting**: check the last-access timestamp for the host in `pt-hosts`. If less than 1 second (or Crawl-delay) has passed, return the current URL back to the frontier to retry next round.
4. **HEAD request**: make a `HEAD` request with `User-Agent: distributed-search-crawler`. Save `responseCode`, `contentType`, `length` to `pt-crawl`.
5. **Redirect**: if the response is 301/302/303/307/308, save the status to `pt-crawl` and return the `Location` URL.
6. **GET request**: if HEAD returned 200 and `Content-Type: text/html`, make a `GET`, save the body to `pt-crawl` as the `page` column.
7. **Link extraction**: parse `<a href="...">` tags (case-insensitive), normalize each link, filter, and return the list.

### URL normalization

Given a link found on `https://foo.com:8000/bar/page.html`:

- Fragment-only (`#section`) → keep the current URL (without fragment)
- Relative path (`img/pic.png`) → resolve against the directory of the current URL
- Absolute path (`/about`) → prepend the scheme + host + port
- Missing port → add default (80 for http, 443 for https)
- External link with no port → add default port

Use `URLParser` for parsing — do not write your own URL parser.

### URL filtering

Discard URLs that:
- Use a protocol other than `http` or `https`
- End in `.jpg`, `.jpeg`, `.gif`, `.png`, or `.txt`

### pt-crawl schema

| Column | Content |
|---|---|
| `url` | normalized URL string |
| `responseCode` | HTTP response code |
| `contentType` | value of Content-Type header (if present) |
| `length` | value of Content-Length header (if present) |
| `page` | raw HTML body (only for 200 + text/html responses) |

Row key: `Hasher.hash(url)`.

### pt-hosts schema

| Column | Content |
|---|---|
| `robots` | raw text of robots.txt (or empty string if 404) |
| `lastAccess` | timestamp of most recent request (milliseconds, as string) |

Row key: `host:port`.

### robots.txt parsing

Find the first applicable `User-agent:` section (exact match first, `*` as fallback). Collect all `Allow:` and `Disallow:` rules in order. For each candidate URL, find the first rule whose value is a prefix of the URL path. Default is allow. Also parse `Crawl-delay:` (may be a float).

---

## 9. Indexer and PageRank

**Package:** `engine.jobs` — `Indexer.java`, `PageRank.java`

Both jobs read from `pt-crawl`. The Indexer runs directly (no Flame); PageRank runs as a Flame job.

### Indexer

**Execution:** runs directly via `main()` — `make index` calls `java -cp bin engine.jobs.Indexer localhost:8000`. This avoids Flame overhead and classloader complications for a single-pass scan job.

Also has a `run(FlameContext, String[])` entry point if Flame submission is preferred.

Reads every row in `pt-crawl` that has both `url` and `page` columns.

**Text extraction per page:**
1. Strip `<script>` block contents (not just the tags) using `(?si)<script[^>]*>.*?</script>`.
2. Strip `<style>` block contents similarly.
3. Strip remaining HTML tags (`<[^>]*>`).
4. Split on `[^a-zA-Z0-9]+`.
5. Filter: skip empty tokens, tokens longer than 40 characters, and tokens containing any non-letter character (eliminates CSS hex values, JS hashes, base64 fragments).
6. Lowercase, skip stop words (48 common English words).

**TF-IDF computation:**

For each document, count occurrences of each word and compute:
```
tfScaled = round(count / docLen × 1,000,000)
```
Stored as an integer to avoid floating-point in the index.

After scanning all documents:
```
idf = log(N / df)
```
where N = total documents, df = number of documents containing the word.

**Output — pt-index:**

Each word gets one `putRow()` call (single HTTP request):

```
pt-index row key: word (lowercase)
column "urls":    url1:tfScaled1,url2:tfScaled2,...
column "idf":     log(N/df) as string
```

Using `putRow()` instead of individual `put()` calls halves the number of HTTP requests.

### PageRank

Reads `pt-crawl` to build the link graph. Runs iterative PageRank until convergence.

**Formula:**

```
rank(p) = 0.15 + 0.85 * Σ (rank(src) / outDegree(src))
          for all src that link to p
```

Damping factor: 0.85. Initial rank: 1.0 for all pages.

**Convergence:** stop when the maximum absolute change in any rank across one iteration is below the threshold argument (default 0.001).

**Output — pt-pageranks:**

| Column | Content |
|---|---|
| `rank` | final PageRank score as a string (double) |

Row key: `Hasher.hash(normalizedURL)` — same hash as in `pt-crawl`.

**Link extraction** (reuse from Crawler):
- Same `<a href="...">` parsing and normalization logic.
- Ignore self-links and out-of-graph links.
- For pages with no outbound links, do not contribute rank to anyone.

---

## 10. Search Frontend

**Package:** `engine.search` — `SearchServer.java`  
**Static assets:** `public/index.html`, `public/style.css`

A lightweight HTTP server that handles live queries. Backed by the KVS; does not use Flame.

### Startup

```bash
java -cp bin engine.search.SearchServer <port> <kvsCoordinatorAddr>
# e.g.: java -cp bin engine.search.SearchServer 4567 localhost:8000
```

Or via Make:

```bash
make search
```

On startup, the server scans `pt-pageranks` and loads all rank values into a `HashMap<String, Double>` in memory. This eliminates per-URL KVS lookups during queries, reducing latency from ~15 s to ~50 ms for broad queries.

### Static files

`Server.staticFiles.location("public")` serves everything in `public/` directly. **`Server.port()` must be called before `staticFiles.location()`** — the latter triggers server startup.

- `public/index.html` — homepage with search form
- `public/style.css` — notebook theme using Google Fonts (Architects Daughter, Kalam, Baloo Thambi 2), CSS custom properties from `[data-theme='notebook']`

The web server's `getContentType()` was extended to handle `.css`, `.js`, `.json`, `.png`, `.gif`, `.svg`, `.ico` in addition to the original `.html`, `.txt`, `.jpg`.

### Routes

**`GET /`** — reads and serves `public/index.html`.

**`GET /search?query=<terms>&page=<N>`** — query processing:

1. Parse `page` parameter (default 1).
2. Tokenize query on whitespace, lowercase.
3. For each word, look up `pt-index` row → parse `urls` column (`url:tfScaled,...`) and `idf` column.
4. For each URL: `score += (tfScaled / 1_000_000.0) × idf × ranks.getOrDefault(hash(url), 1.0)`.
5. Sort all scored URLs descending.
6. Apply domain diversity: cap at 3 results per domain (prevents one site dominating).
7. Paginate: show results `[(page-1)×10, page×10)`.
8. For the 10 displayed results, fetch `pt-crawl` row → extract `<title>` and `<meta name="description">` (or first `<p>` as fallback) for the snippet.
9. Format breadcrumb: `domain › path › segment` with URL-decoding and 30-char truncation per segment.

### Result card layout

```
domain.com › path › page          ← .result-domain (small green)
Page Title Here                    ← .result-title  (large blue link)
Description snippet text...        ← .result-snippet (grey, 2-line clamp)
```

### Pagination

Page number links and Prev/Next rendered at the bottom. Up to 10 page numbers shown, centered on the current page.

### People also search for

Built from the titles of the current page's results:

1. **Bigrams** from each title (skipping stop words): consecutive word pairs like "quantum mechanics".
2. **Query+word combos**: each query word paired with significant title words, e.g. "Einstein quantum".

Both types are counted across all titles; top 8 by frequency are shown in a 2-column grid. Clicking any suggestion runs a new search.

### Scoring formula

```
score(url) = Σ over query words:  tf(word, url) × idf(word) × pagerank(url)
```

- `tf` = count of word in doc / total word count in doc (scaled ×10⁶ in index, divided back at query time)
- `idf` = log(totalDocs / docsContainingWord)
- `pagerank` = iterative PageRank score, preloaded from `pt-pageranks`

---

## 11. System Wiring

### Port assignments

| Component | Default Port |
|---|---|
| KVS Coordinator | 8000 |
| KVS Worker | 8001 |
| Flame Coordinator | 9000 |
| Flame Worker | 9001 |
| Search Server | 4567 |

### Startup order

Services must start in dependency order:

```
KVS Coordinator → KVS Worker(s) → Flame Coordinator → Flame Worker(s) → Search Server
```

The Flame coordinator needs the KVS coordinator address. The Flame worker needs the Flame coordinator address. The search server needs the KVS coordinator address.

```bash
make start          # starts all five services in the background
make stop           # kills them all
```

Or individually:

```bash
make kvs-coord      # terminal 1
make kvs-worker     # terminal 2
make flame-coord    # terminal 3
make flame-worker   # terminal 4
make search         # terminal 5
```

### Pipeline execution

```bash
make crawl SEED=http://example.com   # submit crawler job
make index                            # submit indexer job
make pagerank                         # submit pagerank job (threshold=0.001)
make pagerank THRESHOLD=0.0001        # tighter convergence
```

Jobs are submitted to the Flame coordinator, which distributes work to the Flame workers. All jobs read from and write to the KVS. Run them sequentially: crawl must complete before index; index and pagerank can technically run in parallel (both only read `pt-crawl`), though running sequentially is simpler.

### Data flow

```
make crawl    →  pt-crawl      (raw pages + metadata)
make index    →  pt-index      (word → {url:tfScaled}, idf per word)
make pagerank →  pt-pageranks  (hash(url) → rank)

Search query:
  pt-index[word]     → url:tfScaled list + idf
  ranks (in-memory)  → pagerank per url hash
  → score = tf × idf × rank, summed per url
  → sort → diversify → paginate → fetch titles/snippets from pt-crawl
  → HTML response
```

### KVS web UI

Each KVS worker serves an inspection UI at its port:

- `http://localhost:8001/` — list of tables with row counts
- `http://localhost:8001/view/pt-crawl` — browse crawled pages
- `http://localhost:8001/view/pt-index` — browse the index
- `http://localhost:8001/view/pt-pageranks` — browse PageRank scores

The coordinator's UI at `http://localhost:8000/` lists active workers with links.

### Build

```bash
make          # compile src/ → bin/
make jars     # package all JARs (see below)
make clean    # remove bin/ and jars/
```

**JAR layout:**

```
jars/
├── lib/           Fat JARs — each bundles all its runtime dependencies
│   ├── kvs.jar        engine.kvs + engine.generic + engine.webserver + engine.tools
│   ├── flame.jar      engine.flame + kvs client + webserver + tools + external
│   └── search.jar     engine.search + kvs client + webserver + tools
└── jobs/          Slim JARs — submitted to Flame workers over HTTP
    ├── crawler.jar    Crawler + Hasher + URLParser + Logger
    ├── indexer.jar    Indexer + Logger + PorterStemmer
    └── pagerank.jar   PageRank + Hasher + URLParser + Logger
```

Services run from `jars/lib/`; job JARs in `jars/jobs/` are uploaded to Flame at submit time.

Java 11 or later required. No external dependencies.
