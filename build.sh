#!/bin/bash
set -e
cd "$(dirname "$0")"

echo "=== Building Distributed Search Engine ==="

# Clean and compile all sources
rm -rf bin
mkdir -p bin
javac -cp src -d bin $(find src -name '*.java')
echo "Compiled successfully."

# Package job JARs for Flame submission
mkdir -p jars

# crawler.jar
echo "Packaging crawler.jar..."
mkdir -p /tmp/dse-jar/crawler
cp -r bin/engine/jobs/Crawler.class   /tmp/dse-jar/crawler/ 2>/dev/null || true
find /tmp/dse-jar/crawler -name "*.class" -delete 2>/dev/null || true
jar cf jars/crawler.jar \
    -C bin engine/jobs/Crawler.class \
    -C bin engine/tools/Hasher.class \
    -C bin engine/tools/URLParser.class \
    -C bin engine/tools/Logger.class
echo "  -> jars/crawler.jar"

# indexer.jar
jar cf jars/indexer.jar \
    -C bin engine/jobs/Indexer.class \
    -C bin engine/tools/Logger.class \
    -C bin engine/external/PorterStemmer.class
echo "  -> jars/indexer.jar"

# pagerank.jar
jar cf jars/pagerank.jar \
    -C bin engine/jobs/PageRank.class \
    -C bin engine/tools/Hasher.class \
    -C bin engine/tools/URLParser.class \
    -C bin engine/tools/Logger.class
echo "  -> jars/pagerank.jar"

echo "=== Build complete. ==="
echo ""
echo "Run './run.sh help' to see startup instructions."
