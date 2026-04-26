# Distributed Search Engine

A fully self-contained distributed search engine built from scratch in Java — no third-party frameworks. All components (web server, key-value store, distributed analytics engine, crawler, indexer, PageRank, search frontend) are implemented from the ground up.

---

## Architecture

```
src/engine/
├── webserver/     HTTP/1.1 server with persistent connections, sessions, HTTPS
├── kvs/           Persistent distributed key-value store (coordinator + worker)
├── flame/         Spark-like distributed analytics engine (coordinator + worker)
├── generic/       Shared coordinator/worker base classes
├── tools/         Hasher, HTTP client, Logger, URLParser, Serializer, Partitioner, Loader
├── external/      Porter Stemmer
├── jobs/
│   ├── Crawler.java     Dual-mode — BFS web crawler with robots.txt support (flame or memory)
│   ├── Indexer.java     Dual-mode — TF-IDF inverted index builder (flame or memory)
│   └── PageRank.java    Dual-mode — iterative PageRank (damping=0.85, flame or memory)
└── search/
    └── SearchServer.java  HTTP search frontend (BM25/TF-IDF × PageRank ranking)

jars/
├── lib/           Fat JARs for running services
│   ├── kvs.jar        KVS coordinator + worker (+ webserver, tools)
│   ├── flame.jar      Flame coordinator + worker (+ kvs client, tools)
│   └── search.jar     Search server (+ kvs client, webserver, tools)
└── jobs/          Slim JARs submitted to Flame workers
    ├── crawler.jar
    ├── indexer.jar
    └── pagerank.jar

public/
├── index.html     Static search homepage
└── style.css      Notebook-theme stylesheet (Google Fonts)
```

**Data flow:**
```
Crawler → pt-crawl (KVS)
                ├──→ Indexer  → pt-index     (word → {url:tf}, idf)
                └──→ PageRank → pt-pageranks (hash(URL) → rank)

pt-index + pt-pageranks → SearchServer → ranked results
```

---

## Quick Start

### 1. Build

```bash
make          # compile all sources
make jars     # also package crawler/indexer/pagerank jars
```

### 2. Start all services

```bash
make start
```

| Service | Port |
|---|---|
| KVS Coordinator | 8000 |
| KVS Worker | 8001 |
| Flame Coordinator | 9000 |
| Flame Worker | 9001 |
| Search UI | 4567 |

### 3. Crawl, index, rank

```bash
make crawl SEED=http://example.com      # crawl from seed URL (distributed Flame, default)
make crawl SEED=http://example.com MODE=memory   # crawl with 32-thread pool, no per-URL KVS checks
make crawl-file SEEDS_FILE=seeds.txt   # crawl from a file of seed URLs (one per line)
make crawl-file SEEDS_FILE=seeds.txt MODE=memory
make index                             # build TF-IDF inverted index (distributed Flame, default)
make index MODE=memory                 # build index in-memory on coordinator (fastest, <500k pages)
make pagerank                          # compute PageRank (distributed Flame, default)
make pagerank MODE=memory              # run PageRank in-memory on coordinator (fastest, <500k pages)
make pagerank THRESHOLD=0.0001         # custom convergence threshold
make pagerank MAX_LINKS=20             # cap outlinks per page (faster, ~20× less data/iteration)

# Run all three jobs back-to-back (crawl → index → pagerank):
make jobs SEED=http://example.com               # distributed (default)
make jobs-file SEEDS_FILE=seeds.txt MODE=memory # all three in fast in-memory mode
```

#### Execution modes (`MODE=`)

| Mode | Flag | Description |
|---|---|---|
| `flame` | *(default)* | Distributed — all jobs run across Flame workers. Scales with cluster size for large corpora. |
| `memory` | `MODE=memory` | Single-node fast path — **crawl**: 32-thread pool, in-memory visited set, in-memory robots cache; **index**: single KVS scan + HashMap; **pagerank**: in-memory HashMap iterations. Orders of magnitude faster for corpora under ~500k pages. |

Use `MODE=memory` for local development and small corpora. Use the default `MODE=flame` for large-scale runs across a multi-worker cluster.

### 4. Search

Open **http://localhost:4567** in a browser.

---

## All Make Targets

| Target | Description |
|---|---|
| `make` / `make build` | Compile all Java sources into `bin/` |
| `make jars` | Build + package all JARs into `jars/lib/` and `jars/jobs/` |
| `make clean` | Remove `bin/` and `jars/` |
| `make start` | Start all 5 services in the background |
| `make stop` | Kill all running services |
| `make kvs-coord` | KVS Coordinator (port 8000) |
| `make kvs-worker` | KVS Worker (port 8001, dir: worker1) |
| `make flame-coord` | Flame Coordinator (port 9000) |
| `make flame-worker` | Flame Worker (port 9001) |
| `make search` | Search Server (port 4567) |
| `make crawl SEED=<url> [MODE=flame\|memory]` | Crawl from a single seed URL. `MODE=memory`: 32-thread pool, in-memory visited set (no per-URL KVS dedup checks). |
| `make crawl-file SEEDS_FILE=<file> [MODE=flame\|memory]` | Crawl from a seeds file (one URL per line, `#` comments ok). Same `MODE` flag applies. |
| `make index [MODE=flame\|memory]` | Build TF-IDF inverted index (pt-index). Default: distributed Flame. `MODE=memory`: single-node in-memory (fastest for <500k pages). |
| `make pagerank [THRESHOLD=n] [MAX_LINKS=n] [MODE=flame\|memory]` | Compute PageRank (pt-pageranks). Default threshold 0.001, no link cap. `MODE=memory`: single-node in-memory (fastest for <500k pages). |
| `make jobs SEED=<url> [MODE=flame\|memory]` | Run crawl → index → pagerank in sequence from a single seed URL. |
| `make jobs-file SEEDS_FILE=<file> [MODE=flame\|memory]` | Run crawl-file → index → pagerank in sequence from a seeds file. |

---

## KVS Tables

| Table | Key | Columns | Description |
|---|---|---|---|
| `pt-crawl` | `hash(url)` | url, page, responseCode, contentType, length | Raw crawled pages |
| `pt-hosts` | `host:port` | robots, lastAccess | Cached robots.txt + rate-limit timestamps |
| `pt-index` | word | urls, idf | `urls`: comma-separated `url:tfScaled` pairs; `idf`: log(N/df) |
| `pt-pageranks` | `hash(url)` | rank | PageRank score (double) |

**TF scaling:** TF is stored as an integer = `round(count/docLen × 1,000,000)` to avoid floating-point in the index. At query time, divided by 1,000,000 (TF-IDF mode) or passed raw into the BM25 saturation formula (BM25 mode).

---

## Search Features

- **Scoring:** `score(url) = Σ (tf × idf × pagerank × urlBoost)` across all query terms, multiplied by a term-coverage factor
- **TF modes** (pass `SCORING=` to make):
  - `make search` or `make search SCORING=bm25` — BM25 TF saturation: `rawTf × (k1+1) / (rawTf + k1)`, k1=1.2 *(default)*
  - `make search SCORING=tfidf` — raw TF-IDF: `rawTf / 1,000,000`
- **Term coverage:** multi-word queries scale scores by `0.3 + 0.7 × (termsMatched / totalTerms)` — pages matching all query terms rank above partial matches
- **URL boost:** ×1.3 when a query term appears in the URL itself
- **Pagination:** 10 results per page, page numbers at the bottom
- **Page titles & snippets:** extracted from `<title>` and `<meta name="description">` at query time
- **Breadcrumb URLs:** decoded and truncated (e.g. `en.wikipedia.org › wiki › PageRank`)
- **Domain diversity:** at most 3 results per domain
- **People also search for:** bigrams/query+word combos derived from result page titles
- **Autocomplete:** as you type, suggestions are fetched from `/autocomplete?q=` and shown in a dropdown (keyboard-navigable); suggestions are stemmed terms from the index
- **Spell correction:** when a query returns no results, the closest indexed term by edit distance (≤2) is shown as "Did you mean: …?"
- **Speed:** page ranks and index terms both preloaded into memory at startup; typical query latency <100 ms

---

## Frontend

Static assets served from `public/`:
- `public/index.html` — homepage with search form
- `public/style.css` — notebook theme (Architects Daughter, Kalam, Baloo Thambi 2 via Google Fonts)

Dynamic routes in `SearchServer`:
- `GET /` — serves `public/index.html`
- `GET /search?query=...&page=N` — paginated ranked results
- `GET /autocomplete?q=...` — returns JSON array of up to 8 stemmed term completions

---

## Requirements

- Java 11+
- GNU Make
- No external dependencies — compiles entirely from `src/`