BIN   := bin
SRC   := src
JARS  := jars
SRCS  := $(shell find $(SRC) -name '*.java')

JARS_LIB  := $(JARS)/lib
JARS_JOBS := $(JARS)/jobs

KVS_COORD_PORT    := 8000
KVS_WORKER_BASE   := 8001
KVS_COORD         := localhost:$(KVS_COORD_PORT)
FLAME_COORD_PORT  := 9000
FLAME_WORKER_BASE := 9001
FLAME_COORD       := localhost:$(FLAME_COORD_PORT)
SEARCH_PORT       := 4567

KVS_WORKERS   ?= 1
FLAME_WORKERS ?= 1

SEED      ?= http://en.wikipedia.org
THRESHOLD ?= 0.001
SCORING   ?= bm25
MAX_LINKS ?= 0
MODE      ?= flame

.PHONY: all build jars clean reset \
        kvs-coord kvs-worker flame-coord flame-worker search \
        start stop \
        crawl crawl-file index pagerank \
        jobs jobs-file

# ── Build ─────────────────────────────────────────────────────────────────────

all: build

build: $(BIN)/.stamp

$(BIN)/.stamp: $(SRCS)
	@rm -rf $(BIN) && mkdir -p $(BIN)
	javac -cp $(SRC) -d $(BIN) $(SRCS)
	@touch $@

jars: build
	@mkdir -p $(JARS_LIB) $(JARS_JOBS)
	# ── Service JARs (fat jars — include all dependencies) ──
	jar cf $(JARS_LIB)/kvs.jar \
	    -C $(BIN) engine/kvs \
	    -C $(BIN) engine/generic \
	    -C $(BIN) engine/webserver \
	    -C $(BIN) engine/tools
	jar cf $(JARS_LIB)/flame.jar \
	    -C $(BIN) engine/flame \
	    -C $(BIN) engine/kvs \
	    -C $(BIN) engine/generic \
	    -C $(BIN) engine/webserver \
	    -C $(BIN) engine/tools \
	    -C $(BIN) engine/external
	jar cf $(JARS_LIB)/search.jar \
	    -C $(BIN) engine/search \
	    -C $(BIN) engine/kvs \
	    -C $(BIN) engine/generic \
	    -C $(BIN) engine/webserver \
	    -C $(BIN) engine/tools \
	    -C $(BIN) engine/external
	# ── Job JARs (include full engine/jobs dir so anonymous inner classes are captured) ──
	jar cf $(JARS_JOBS)/crawler.jar \
	    -C $(BIN) engine/jobs \
	    -C $(BIN) engine/tools/Hasher.class \
	    -C $(BIN) engine/tools/URLParser.class \
	    -C $(BIN) engine/tools/Logger.class
	jar cf $(JARS_JOBS)/indexer.jar \
	    -C $(BIN) engine/jobs \
	    -C $(BIN) engine/tools/Logger.class \
	    -C $(BIN) engine/external/PorterStemmer.class
	jar cf $(JARS_JOBS)/pagerank.jar \
	    -C $(BIN) engine/jobs \
	    -C $(BIN) engine/tools/Hasher.class \
	    -C $(BIN) engine/tools/URLParser.class \
	    -C $(BIN) engine/tools/Logger.class

clean:
	rm -rf $(BIN) $(JARS)

reset: stop
	@for i in $$(seq 1 $(KVS_WORKERS)); do \
	    rm -rf worker$$i; \
	done
	@echo "KVS data cleared."

# ── Individual services (foreground) ─────────────────────────────────────────

kvs-coord: jars
	java -Xmx512m -cp $(JARS_LIB)/kvs.jar engine.kvs.Coordinator $(KVS_COORD_PORT)

kvs-worker: jars
	@mkdir -p worker1
	java -Xmx1g -cp $(JARS_LIB)/kvs.jar engine.kvs.Worker $(KVS_WORKER_BASE) worker1 $(KVS_COORD)

flame-coord: jars
	java -Xmx512m -cp $(JARS_LIB)/flame.jar engine.flame.Coordinator $(FLAME_COORD_PORT) $(KVS_COORD)

flame-worker: jars
	java -Xmx1g -cp $(JARS_LIB)/flame.jar engine.flame.Worker $(FLAME_WORKER_BASE) $(FLAME_COORD)

search: jars
	java -Xmx512m -DSCORING=$(SCORING) -cp $(JARS_LIB)/search.jar engine.search.SearchServer $(SEARCH_PORT) $(KVS_COORD)

# ── Start all services in background ─────────────────────────────────────────

start: jars
	@java -Xmx512m -cp $(JARS_LIB)/kvs.jar engine.kvs.Coordinator $(KVS_COORD_PORT) & \
	sleep 2 && \
	for i in $$(seq 1 $(KVS_WORKERS)); do \
	    port=$$(($(KVS_WORKER_BASE) + i - 1)); \
	    dir=worker$$i; \
	    mkdir -p $$dir; \
	    java -Xmx1g -cp $(JARS_LIB)/kvs.jar engine.kvs.Worker $$port $$dir $(KVS_COORD) & \
	    sleep 1; \
	done && \
	sleep 2 && \
	java -Xmx512m -cp $(JARS_LIB)/flame.jar engine.flame.Coordinator $(FLAME_COORD_PORT) $(KVS_COORD) & \
	sleep 2 && \
	for i in $$(seq 1 $(FLAME_WORKERS)); do \
	    port=$$(($(FLAME_WORKER_BASE) + i - 1)); \
	    java -Xmx1g -cp $(JARS_LIB)/flame.jar engine.flame.Worker $$port $(FLAME_COORD) & \
	    sleep 1; \
	done && \
	sleep 2 && \
	java -Xmx512m -DSCORING=$(SCORING) -cp $(JARS_LIB)/search.jar engine.search.SearchServer $(SEARCH_PORT) $(KVS_COORD) & \
	echo "" && \
	echo "Services started (KVS_WORKERS=$(KVS_WORKERS), FLAME_WORKERS=$(FLAME_WORKERS)):" && \
	echo "  KVS Coordinator  : http://localhost:$(KVS_COORD_PORT)" && \
	for i in $$(seq 1 $(KVS_WORKERS)); do \
	    port=$$(($(KVS_WORKER_BASE) + i - 1)); \
	    echo "  KVS Worker $$i     : http://localhost:$$port"; \
	done && \
	echo "  Flame Coordinator: http://localhost:$(FLAME_COORD_PORT)" && \
	for i in $$(seq 1 $(FLAME_WORKERS)); do \
	    port=$$(($(FLAME_WORKER_BASE) + i - 1)); \
	    echo "  Flame Worker $$i   : http://localhost:$$port"; \
	done && \
	echo "  Search UI        : http://localhost:$(SEARCH_PORT)"

stop:
	@pkill -f "engine\." 2>/dev/null || true
	@echo "Stopped."

# ── Jobs ─────────────────────────────────────────────────────────────────────

SEEDS_FILE ?= seeds.txt

crawl: jars
ifeq ($(MODE),memory)
	java -cp $(JARS_LIB)/flame.jar:$(JARS_JOBS)/crawler.jar engine.flame.DirectRunner $(KVS_COORD) engine.jobs.Crawler "$(SEED)" direct
else
	java -cp $(JARS_LIB)/flame.jar engine.flame.FlameSubmit $(FLAME_COORD) $(JARS_JOBS)/crawler.jar engine.jobs.Crawler "$(SEED)"
endif

crawl-file: jars
	@test -f "$(SEEDS_FILE)" || (echo "File not found: $(SEEDS_FILE). Usage: make crawl-file SEEDS_FILE=seeds.txt" && exit 1)
ifeq ($(MODE),memory)
	java -cp $(JARS_LIB)/flame.jar:$(JARS_JOBS)/crawler.jar engine.flame.DirectRunner $(KVS_COORD) engine.jobs.Crawler "$(SEEDS_FILE)" direct
else
	java -cp $(JARS_LIB)/flame.jar engine.flame.FlameSubmit $(FLAME_COORD) $(JARS_JOBS)/crawler.jar engine.jobs.Crawler "$(SEEDS_FILE)"
endif

index: jars
ifeq ($(MODE),memory)
	java -cp $(JARS_LIB)/flame.jar:$(JARS_JOBS)/indexer.jar engine.flame.DirectRunner $(KVS_COORD) engine.jobs.Indexer direct
else
	java -cp $(JARS_LIB)/flame.jar engine.flame.FlameSubmit $(FLAME_COORD) $(JARS_JOBS)/indexer.jar engine.jobs.Indexer
endif

pagerank: jars
ifeq ($(MODE),memory)
	java -cp $(JARS_LIB)/flame.jar:$(JARS_JOBS)/pagerank.jar engine.flame.DirectRunner $(KVS_COORD) engine.jobs.PageRank $(THRESHOLD) $(MAX_LINKS) direct
else
	java -cp $(JARS_LIB)/flame.jar engine.flame.FlameSubmit $(FLAME_COORD) $(JARS_JOBS)/pagerank.jar engine.jobs.PageRank "$(THRESHOLD)" "$(MAX_LINKS)"
endif

# Run crawl → index → pagerank in sequence from a single seed URL
jobs: jars
	$(MAKE) crawl  SEED="$(SEED)"         MODE=$(MODE)
	$(MAKE) index                          MODE=$(MODE)
	$(MAKE) pagerank THRESHOLD=$(THRESHOLD) MAX_LINKS=$(MAX_LINKS) MODE=$(MODE)

# Run crawl-file → index → pagerank in sequence from a seeds file
jobs-file: jars
	@test -f "$(SEEDS_FILE)" || (echo "File not found: $(SEEDS_FILE). Usage: make jobs-file SEEDS_FILE=seeds.txt" && exit 1)
	$(MAKE) crawl-file SEEDS_FILE="$(SEEDS_FILE)" MODE=$(MODE)
	$(MAKE) index                                  MODE=$(MODE)
	$(MAKE) pagerank THRESHOLD=$(THRESHOLD) MAX_LINKS=$(MAX_LINKS) MODE=$(MODE)
