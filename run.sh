#!/bin/bash
# Distributed Search Engine - Startup Script
# Usage: ./run.sh <component> [args...]

cd "$(dirname "$0")"
BIN=bin
CP="$BIN"

KVS_COORD_PORT=8000
KVS_WORKER_PORT=8001
KVS_COORD="localhost:$KVS_COORD_PORT"
FLAME_COORD_PORT=9000
FLAME_WORKER_PORT=9001
FLAME_COORD="localhost:$FLAME_COORD_PORT"
SEARCH_PORT=4567

case "$1" in

kvs-coord)
    echo "Starting KVS Coordinator on port $KVS_COORD_PORT..."
    java -cp $CP engine.kvs.Coordinator $KVS_COORD_PORT
    ;;

kvs-worker)
    DIR="${2:-worker1}"
    PORT="${3:-$KVS_WORKER_PORT}"
    echo "Starting KVS Worker on port $PORT (dir: $DIR)..."
    mkdir -p "$DIR"
    java -cp $CP engine.kvs.Worker $PORT $DIR $KVS_COORD
    ;;

flame-coord)
    echo "Starting Flame Coordinator on port $FLAME_COORD_PORT..."
    java -cp $CP engine.flame.Coordinator $FLAME_COORD_PORT $KVS_COORD
    ;;

flame-worker)
    PORT="${2:-$FLAME_WORKER_PORT}"
    echo "Starting Flame Worker on port $PORT..."
    java -cp $CP engine.flame.Worker $PORT $FLAME_COORD
    ;;

search)
    PORT="${2:-$SEARCH_PORT}"
    echo "Starting Search Server on port $PORT (KVS: $KVS_COORD)..."
    java -cp $CP engine.search.SearchServer $PORT $KVS_COORD
    ;;

crawl)
    SEED="${2:-http://en.wikipedia.org}"
    echo "Submitting crawler job: $SEED"
    java -cp $CP engine.flame.FlameSubmit $FLAME_COORD jars/crawler.jar engine.jobs.Crawler "$SEED"
    ;;

index)
    echo "Submitting indexer job..."
    java -cp $CP engine.flame.FlameSubmit $FLAME_COORD jars/indexer.jar engine.jobs.Indexer
    ;;

pagerank)
    THRESHOLD="${2:-0.001}"
    echo "Submitting PageRank job (threshold=$THRESHOLD)..."
    java -cp $CP engine.flame.FlameSubmit $FLAME_COORD jars/pagerank.jar engine.jobs.PageRank "$THRESHOLD"
    ;;

all)
    # Start all services in background (for local testing)
    echo "Starting all services..."
    mkdir -p worker1
    java -cp $CP engine.kvs.Coordinator $KVS_COORD_PORT &
    sleep 1
    java -cp $CP engine.kvs.Worker $KVS_WORKER_PORT worker1 $KVS_COORD &
    sleep 1
    java -cp $CP engine.flame.Coordinator $FLAME_COORD_PORT $KVS_COORD &
    sleep 1
    java -cp $CP engine.flame.Worker $FLAME_WORKER_PORT $FLAME_COORD &
    sleep 2
    java -cp $CP engine.search.SearchServer $SEARCH_PORT $KVS_COORD &
    echo ""
    echo "All services started:"
    echo "  KVS Coordinator: http://localhost:$KVS_COORD_PORT"
    echo "  KVS Worker:      http://localhost:$KVS_WORKER_PORT"
    echo "  Flame Coord:     http://localhost:$FLAME_COORD_PORT"
    echo "  Flame Worker:    http://localhost:$FLAME_WORKER_PORT"
    echo "  Search UI:       http://localhost:$SEARCH_PORT"
    echo ""
    echo "Press Ctrl+C to stop."
    wait
    ;;

stop)
    echo "Stopping all engine processes..."
    pkill -f "engine" 2>/dev/null || true
    echo "Done."
    ;;

help|*)
    echo ""
    echo "Distributed Search Engine"
    echo "Usage: ./run.sh <command> [options]"
    echo ""
    echo "Infrastructure:"
    echo "  kvs-coord              Start KVS Coordinator (port $KVS_COORD_PORT)"
    echo "  kvs-worker [dir] [port]  Start KVS Worker (default: worker1, port $KVS_WORKER_PORT)"
    echo "  flame-coord            Start Flame Coordinator (port $FLAME_COORD_PORT)"
    echo "  flame-worker [port]    Start Flame Worker (default port $FLAME_WORKER_PORT)"
    echo "  search [port]          Start Search Server (default port $SEARCH_PORT)"
    echo "  all                    Start all services locally in background"
    echo "  stop                   Stop all running services"
    echo ""
    echo "Jobs (run after starting all services and building jars):"
    echo "  crawl <seed-url>       Run crawler starting from seed URL"
    echo "  index                  Run indexer to build pt-index"
    echo "  pagerank [threshold]   Run PageRank (default threshold=0.001)"
    echo ""
    echo "Quick start:"
    echo "  ./build.sh"
    echo "  ./run.sh all &"
    echo "  ./run.sh crawl http://example.com"
    echo "  ./run.sh index"
    echo "  ./run.sh pagerank"
    echo "  # Open http://localhost:$SEARCH_PORT in browser"
    ;;
esac
