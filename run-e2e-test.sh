#!/bin/bash
#
# Run End-to-End Load Test
#
# Usage: ./run-e2e-test.sh --bootstrap <BOOTSTRAP_SERVER> --topic <TOPIC> [options]
#

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Build if needed
if [ ! -f target/kafka-loadtest-1.0.0-SNAPSHOT.jar ]; then
    echo "Building project..."
    mvn -q package -DskipTests
    echo ""
fi

# Run the end-to-end load test
java -jar target/kafka-loadtest-1.0.0-SNAPSHOT.jar e2e "$@"
