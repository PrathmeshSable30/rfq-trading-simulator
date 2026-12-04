#!/usr/bin/env bash
# Runs the Kafka vs BlazingMQ comparison in the README. Needs Kafka on localhost:9092, a
# BlazingMQ broker on localhost:30114, and a Release build with -DTS_WITH_BLAZINGMQ=ON.
#
# bench/bus_compare.sh [build-dir]   (default build-rel)
set -euo pipefail
bench="${1:-build-rel}/rfq_bus_bench"
# The BlazingMQ SDK logs every NACK on stderr; keep stderr but drop those lines.
run() { "$bench" "$@" 2> >(grep -v "Failed ACK" >&2); }
buses=(kafka bmq bmq-persistent)

# 450 RFQs/s produce about 2,700 events/s (6 events per executed RFQ with 4 dealers).
echo "== steady load: 2700 events/s for 20 s, 3 runs each"
for i in 1 2 3; do
  for bus in "${buses[@]}"; do run "$bus" 2700 20; done
done

echo "== throughput: raise the rate until the bus falls behind or fails"
for rate in 5000 10000 20000 40000; do
  for bus in "${buses[@]}"; do run "$bus" "$rate" 10; done
done

echo "== consumer stopped: 2700 events/s for 5 s with nobody reading"
for bus in "${buses[@]}"; do run "$bus" 2700 5 late; done
