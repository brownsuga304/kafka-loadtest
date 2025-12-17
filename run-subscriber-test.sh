#!/bin/bash
#
# Run Subscriber Load Test
#
# Usage: ./run-subscriber-test.sh --bootstrap <BOOTSTRAP_SERVER> --topic <TOPIC> [options]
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

# Run the subscriber load test
java -jar target/kafka-loadtest-1.0.0-SNAPSHOT.jar subscribe "$@"
