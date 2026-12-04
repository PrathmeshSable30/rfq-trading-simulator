# BlazingMQ as an event bus

This adds [BlazingMQ](https://github.com/bloomberg/blazingmq), Bloomberg's open-source message
queue, as an optional event bus next to Kafka. Every RFQ event the engine emits can be posted
to a BlazingMQ queue, and a small consumer app reads it back.

The goal is a fair comparison: the same events, in the same JSON, through two different message
systems, measured the same way.

```
                         ┌──> KafkaEventPublisher ──> Kafka ──> audit writer ──> PostgreSQL
RFQ engine ──> EventDispatcher ──> RedisStateStore ──> Redis
                         └──> BlazingMqEventPublisher ──> BlazingMQ broker ──> rfq_bmq_consumer
```

## What is already in place

| Piece | File | Status |
|---|---|---|
| Build option `TS_WITH_BLAZINGMQ` (off by default) | `CMakeLists.txt` | done |
| Publisher interface | `src/messaging/blazingmq_publisher.hpp` | done |
| Publisher implementation | `src/messaging/blazingmq_publisher.cpp` | **your task (milestone 1)** |
| Reader interface | `src/messaging/blazingmq_reader.hpp` | done |
| Reader implementation | `src/messaging/blazingmq_reader.cpp` | **your task (milestone 2)** |
| Consumer app | `src/apps/rfq_bmq_consumer.cpp` | done (uses your reader) |
| Gateway wiring (env vars) | `src/apps/rfq_gateway.cpp` | done |
| Tests that define "done" | `tests/integration/blazingmq_test.cpp` | done |
| Broker in Docker | `deploy/docker-compose.yml`, profile `blazingmq` | done |

Design decisions already made, so you can explain them:

- **BlazingMQ types never leave the `.cpp` files.** Both classes use the pimpl idiom: the
  header holds only a pointer to `Impl`, and `Impl` is defined in the `.cpp` file. The rest of
  the project never includes a BDE header, so it compiles the same with or without BlazingMQ.
- **It is optional.** With `TS_WITH_BLAZINGMQ=OFF` (the default) nothing changes: no new
  dependencies, no new code in the gateway.
- **The gateway turns it on with environment variables** (`RFQ_BMQ_BROKER`, `RFQ_BMQ_QUEUE`),
  so the existing command-line arguments stay the same.
- **Same payload as Kafka.** Events are encoded with `event_codec.hpp`, so a benchmark compares
  the message systems, not two different encodings.

## Setup

BlazingMQ builds on Linux (and macOS), not Windows. On Windows use **WSL2 with Ubuntu**, and
make sure `sudo` works there (in PowerShell: `wsl -u root`, then
`usermod -aG sudo <your-linux-username>`, then `wsl --shutdown` and reopen Ubuntu).

### 1. Build the BlazingMQ client library

Pinned to the same release as the Docker broker, `v0.95.28`.

```bash
sudo apt update
sudo apt install -y --no-install-recommends autoconf automake build-essential gdb cmake \
  ninja-build pkg-config bison libfl-dev libbenchmark-dev libgmock-dev libgtest-dev libtool \
  libz-dev libssl-dev

git clone --depth 1 --branch v0.95.28 https://github.com/bloomberg/blazingmq.git ~/blazingmq
cd ~/blazingmq
DIR_INSTALL=$HOME/bmq-install bin/build-ubuntu.sh
```

The script builds Bloomberg's BDE libraries, NTF, and then BlazingMQ. It takes a long time the
first time. Then install the client library next to its dependencies:

```bash
cmake --install build/blazingmq --prefix $HOME/bmq-install --component bmq
cmake --install build/blazingmq --prefix $HOME/bmq-install --component bmq-headers
```

### 2. Build this project with BlazingMQ

```bash
cmake -S . -B build-bmq \
  -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake \
  -DTS_WITH_BLAZINGMQ=ON \
  -DCMAKE_PREFIX_PATH=$HOME/bmq-install
cmake --build build-bmq
```

### 3. Start the broker

```bash
docker compose -f deploy/docker-compose.yml --profile blazingmq up -d blazingmq
```

The first run builds the broker image from Bloomberg's repository, which takes a long time;
later starts are quick. The broker listens on `localhost:30114`.

The image build compiles BlazingMQ with 8 parallel jobs, which runs out of memory when Docker
has around 5 GB. In that case, run the broker that `build-ubuntu.sh` already built, with this
project's config. Start it from a folder on the Linux filesystem: it creates a named pipe in
its working directory, which `/mnt/c` and other Windows drives do not support.

```bash
sudo mkdir -p /var/local/bmq/logs /var/local/bmq/storage/archive   # paths from the config
sudo chown -R "$USER" /var/local/bmq
cd /var/local/bmq && ~/blazingmq/build/blazingmq/src/applications/bmqbrkr/bmqbrkr.tsk \
  <path-to-this-repo>/deploy/blazingmq/config
```

If your own BDE or BlazingMQ build runs out of memory, limit the parallel jobs with
`CMAKE_BUILD_PARALLEL_LEVEL=3`.

### 4. Run it

```bash
# terminal 1: read events as they arrive
build-bmq/rfq_bmq_consumer tcp://localhost:30114 bmq://bmq.test.mem.priority/rfq-events

# terminal 2: run the gateway with BlazingMQ on
RFQ_BMQ_BROKER=tcp://localhost:30114 build-bmq/rfq_gateway build-bmq/gateway.cfg none none 0

# terminal 3: generate load
python -m sims.loadgen --dealers 4 --clients 2 --rate 50 --duration 20
```

## Your milestones

Work through them in order. Each one ends with something you can run.

### Milestone 1: the publisher

Fill in the `TODO` steps in `src/messaging/blazingmq_publisher.cpp`. The BlazingMQ tutorial
[`hello_world/producer.cpp`](https://github.com/bloomberg/blazingmq/blob/main/src/tutorials/hello_world/producer.cpp)
shows every call you need.

Done when:
- `ctest --test-dir build-bmq -R BlazingMqPublisher` passes (no broker needed).
- With the broker running, the gateway starts with `RFQ_BMQ_BROKER` set and runs a load test
  with no consumer errors in its metrics.

### Milestone 2: the reader

Fill in the `TODO` steps in `src/messaging/blazingmq_reader.cpp`, using
[`hello_world/consumer.cpp`](https://github.com/bloomberg/blazingmq/blob/main/src/tutorials/hello_world/consumer.cpp).

Done when, with the broker running:
- `RFQ_BMQ_BROKER=tcp://localhost:30114 ctest --test-dir build-bmq -R BlazingMq` passes, all 4 tests.
- `rfq_bmq_consumer` prints events while the load generator runs.

### Milestone 3: delivery guarantees

Right now `post()` returning 0 only means BlazingMQ accepted the message locally, not that the
broker stored it. Find out how BlazingMQ confirms that:

- Read about **ACKs** in the BlazingMQ docs: what you get back for a message you posted, and
  when you get it. Hint: correlation ids, and a `SessionEventHandler`.
- Count failures (NACKs) in the publisher, the way `KafkaEventPublisher` counts delivery
  failures, and export them to Prometheus as `rfq_bmq_post_failures_total`.
- **Fill the queue on purpose.** Each test queue holds at most 1,000 messages or 1 MB
  (see `deploy/blazingmq/README.md`). Run the load generator with no consumer: how and when
  does the publisher find out the queue is full? What does the gateway do then?
- Switch to `bmq.test.persistent.priority` and compare: what changes when messages are stored
  on disk?

**Results** (local broker, single node, 2026-12-04):

- Every posted message now gets an ACK. In the round-trip test, all 300 are ACKed and none NACKed.
- **Full queue, no consumer.** 50 RFQs/s (about 300 events/s) into a fresh `mem.priority` queue.
  The broker raised `CAPACITY_STATE_HIGH_WATERMARK` at 800 messages and `CAPACITY_STATE_FULL`
  at 1,000, after about 3 s. From then on every message was NACKed with `LIMIT_MESSAGES`: 6,000
  posted, 1,001 ACKed, 4,999 NACKed. `post()` kept returning success, so the dispatcher saw no
  errors (`rfq_dispatcher_consumer_errors_total` stayed 0); the publisher only learns about it
  from the NACKs, which `rfq_bmq_post_failures_total` shows. The FIX path was unaffected: all
  1,000 RFQs executed. NACKed events are dropped, not retried.
- **mem vs persistent.** 300 events each into a `mem.priority` and a `persistent.priority` queue
  with no consumer, then a broker restart. The `mem` queue came back empty; the `persistent`
  queue delivered all 300. Persistent messages are stored in the broker's journal and data files
  (`/var/local/bmq/storage`), so they survive a broker restart; in-memory ones do not.

### Milestone 4: compare Kafka and BlazingMQ

Measure both under the same load (for example 450 RFQs/s, like the README's Kafka numbers):

| Measure | How |
|---|---|
| Publish latency (p50 / p99) | time spent inside `on_event()` |
| End-to-end latency (p50 / p99) | event timestamp to the moment the consumer reads it |
| Throughput limit | raise the rate until failures or a growing backlog appear |
| Behaviour when the consumer stops | what happens to the producer, and to the messages |

Put the results in the README, with how you measured them. This table is what the LinkedIn
post will be built on.

**Results:** README, "Kafka vs BlazingMQ on the same events", measured with
`src/apps/rfq_bus_bench.cpp` and `bench/bus_compare.sh`.

## Questions to be ready for

- Why keep BlazingMQ behind pimpl instead of including its headers in the `.hpp`?
- What is the difference between priority, fan-out and broadcast queues? Which fits an audit
  trail, and which fits live updates to several services?
- What does confirming a message do? What happens to messages a consumer read but never
  confirmed, if it crashes?
- Is this at-most-once, at-least-once or exactly-once delivery? What would it take to change it?
- Kafka keeps ordering per partition; how does BlazingMQ keep ordering, and what breaks it?
- In-memory versus persistent domains: what do you trade?

## How the build finds BlazingMQ

libbmq's installed CMake package does not work as-is from another project. `CMakeLists.txt` and
`cmake/blazingmq/` handle four gaps, each explained in a comment where it is fixed:

1. **`lib64` folders.** BlazingMQ's script installs BDE and NTF into `lib64`, which CMake skips
   on Debian and Ubuntu. The build turns that search back on.
2. **`zlib`.** libbmq asks for a package named `zlib`; BlazingMQ's own build maps that name to
   the system zlib, and `cmake/blazingmq/zlib-config.cmake` does the same.
3. **`ntc` (NTF).** NTF's installed CMake files point at the wrong folder, so
   `cmake/blazingmq/ntc-config.cmake` finds NTF through pkg-config, as BlazingMQ itself does,
   and links its static libraries in dependency order.
4. **`bmq-flags`.** An empty placeholder target BlazingMQ's build does not install; the build
   adds an empty stand-in.

And one rule BDE enforces at link time: **code that includes BDE headers must use the C++
standard BDE was built with.** BlazingMQ's script builds BDE as C++23, so `rfq_blazingmq` is
compiled as C++23 (`TS_BLAZINGMQ_CXX_STANDARD`) while the rest of the project stays on C++20.
That works because only the two BlazingMQ `.cpp` files include BDE headers: the pimpl design
is what makes this possible. If you build BDE differently, set `TS_BLAZINGMQ_CXX_STANDARD` to
match; a linker error about `bsls_libraryfeatures_CPP20_ABI` (or another number) means a mismatch.

All of this was checked against BlazingMQ `v0.95.28` built with `bin/build-ubuntu.sh` on
Ubuntu 24.04 with GCC 13: the BlazingMQ library, consumer app and tests compile and link, and a
session to an unreachable broker with a 5-second connect timeout fails with `TIMEOUT` after 5 s.
The full gateway build with the vcpkg packages, and all tests against a local broker, were then
checked on Ubuntu 26.04 with GCC 15.

## Known risks

- **Linking next to vcpkg packages.** NTF links the system OpenSSL and zlib, and vcpkg brings
  its own static OpenSSL. The gateway links without errors: the linker takes OpenSSL from
  vcpkg's static libraries first, so NTF, built against the system's OpenSSL 3.5 headers, runs
  with vcpkg's OpenSSL 3.6. That is fine within OpenSSL 3.x, and BlazingMQ over plain TCP does
  not use TLS.
- **The Docker image is large and slow to build the first time**, because it compiles BDE and
  BlazingMQ from source.
- The broker config in `deploy/blazingmq/config` comes from BlazingMQ's single-node example
  and is meant for local development only.
