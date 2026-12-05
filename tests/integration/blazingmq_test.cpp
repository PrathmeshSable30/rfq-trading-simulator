// Tests for the BlazingMQ publisher and reader. These define "done" for docs/blazingmq.md.
//
// - The unreachable-broker tests need no broker and always run.
// - The round-trip tests need a broker: set RFQ_BMQ_BROKER, e.g. tcp://localhost:30114
//   (docker compose -f deploy/docker-compose.yml --profile blazingmq up -d blazingmq).

#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "messaging/blazingmq_publisher.hpp"
#include "messaging/blazingmq_reader.hpp"
#include "messaging/event_codec.hpp"

namespace {

using namespace rfq;
using namespace std::chrono_literals;

// Nothing listens on port 1, so connecting fails quickly.
constexpr const char* kUnreachableBroker = "tcp://localhost:1";

// A fresh queue name per run, so messages left over from an earlier run never interfere.
std::string fresh_queue() {
  std::random_device rd;
  return "bmq://bmq.test.mem.priority/rfq-test-" + std::to_string(rd());
}

std::vector<Event> sample_events(int rfqs) {
  std::vector<Event> events;
  std::uint64_t seq = 1;
  for (int i = 1; i <= rfqs; ++i) {
    const RfqId rfq = static_cast<RfqId>(i);
    events.push_back({seq++, 1000, RfqCreated{rfq, "CLIENT1", "BOND1", Side::Buy, 1'000'000, 5000}});
    events.push_back({seq++, 1001, QuoteReceived{rfq, rfq * 10, "DEALER1", 99'500'000, 1'000'000, 4000}});
    events.push_back({seq++, 1002, RfqExecuted{rfq, rfq * 10, "DEALER1", 99'500'000, 1'000'000}});
  }
  return events;
}

}  // namespace

// Milestone 1: the constructor must fail fast and clearly, not hang or crash.
// Hint: set a short connect timeout in the session options, or this test waits a long time.
TEST(BlazingMqPublisher, ThrowsWhenBrokerIsUnreachable) {
  const auto start = std::chrono::steady_clock::now();
  EXPECT_THROW(BlazingMqEventPublisher(kUnreachableBroker, fresh_queue()), std::runtime_error);
  EXPECT_LT(std::chrono::steady_clock::now() - start, 30s);
}

// Milestone 2.
TEST(BlazingMqReader, ThrowsWhenBrokerIsUnreachable) {
  const auto start = std::chrono::steady_clock::now();
  EXPECT_THROW(BlazingMqEventReader(kUnreachableBroker, fresh_queue()), std::runtime_error);
  EXPECT_LT(std::chrono::steady_clock::now() - start, 30s);
}

// Milestones 1 + 2: everything published comes back, decoded, in the order it was sent.
TEST(BlazingMqIntegration, EventsRoundTripInOrder) {
  const char* broker = std::getenv("RFQ_BMQ_BROKER");
  if (broker == nullptr) GTEST_SKIP() << "RFQ_BMQ_BROKER not set";

  const std::string queue = fresh_queue();
  const std::vector<Event> sent = sample_events(100);  // 300 events

  // Open the reader first, so the queue exists before anything is posted.
  BlazingMqEventReader reader(broker, queue);
  {
    BlazingMqEventPublisher publisher(broker, queue);
    for (const Event& e : sent) publisher.on_event(e);
    EXPECT_EQ(publisher.posted(), sent.size());

    // Milestone 3: ACKs arrive asynchronously; every message must be ACKed, none NACKed.
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (publisher.acked() < sent.size() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(10ms);
    }
    EXPECT_EQ(publisher.acked(), sent.size());
    EXPECT_EQ(publisher.post_failures(), 0u);
  }

  for (std::size_t i = 0; i < sent.size(); ++i) {
    const auto got = reader.next(5s);
    ASSERT_TRUE(got.has_value()) << "timed out waiting for event " << i;
    // Comparing encodings checks every field of every event type in one line.
    EXPECT_EQ(encode(*got), encode(sent[i])) << "event " << i;
  }
  EXPECT_FALSE(reader.next(500ms).has_value()) << "more events arrived than were sent";
  EXPECT_EQ(reader.malformed(), 0u);
}

// Milestone 2: confirmed messages are gone; a second reader must not see them again.
TEST(BlazingMqIntegration, ConfirmedEventsAreNotRedelivered) {
  const char* broker = std::getenv("RFQ_BMQ_BROKER");
  if (broker == nullptr) GTEST_SKIP() << "RFQ_BMQ_BROKER not set";

  const std::string queue = fresh_queue();
  const std::vector<Event> sent = sample_events(5);

  {
    BlazingMqEventReader reader(broker, queue);
    BlazingMqEventPublisher publisher(broker, queue);
    for (const Event& e : sent) publisher.on_event(e);
    for (std::size_t i = 0; i < sent.size(); ++i) ASSERT_TRUE(reader.next(5s).has_value());
  }

  BlazingMqEventReader second(broker, queue);
  EXPECT_FALSE(second.next(1s).has_value());
}

// The broker pushes messages in batches, but next() hands them out one at a time. Events
// still buffered in the reader when it goes away must stay in the queue for the next reader.
TEST(BlazingMqIntegration, UnreturnedEventsAreRedelivered) {
  const char* broker = std::getenv("RFQ_BMQ_BROKER");
  if (broker == nullptr) GTEST_SKIP() << "RFQ_BMQ_BROKER not set";

  const std::string queue = fresh_queue();
  std::vector<Event> sent = sample_events(17);
  sent.resize(50);  // seq 1..50

  {
    BlazingMqEventPublisher publisher(broker, queue);
    for (const Event& e : sent) publisher.on_event(e);
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (publisher.acked() < sent.size() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(10ms);
    }
    ASSERT_EQ(publisher.acked(), sent.size());
  }

  {
    BlazingMqEventReader first(broker, queue);
    // Give the broker time to push a whole batch before we take one event from it.
    std::this_thread::sleep_for(300ms);
    const auto got = first.next(2s);
    ASSERT_TRUE(got.has_value());
    EXPECT_EQ(got->seq, 1u);
  }

  BlazingMqEventReader second(broker, queue);
  std::vector<std::uint64_t> seqs;
  while (const auto got = second.next(1s)) seqs.push_back(got->seq);

  ASSERT_EQ(seqs.size(), 49u) << "events were lost or delivered twice";
  for (std::size_t i = 0; i < seqs.size(); ++i) EXPECT_EQ(seqs[i], i + 2) << "position " << i;
  EXPECT_EQ(second.malformed(), 0u);
}
