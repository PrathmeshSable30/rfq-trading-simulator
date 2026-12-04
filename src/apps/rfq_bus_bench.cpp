// Kafka vs BlazingMQ on the same workload: the gateway's own publishers, the same JSON events.
//
// rfq_bus_bench <kafka|bmq|bmq-persistent> <events-per-second> <seconds> [live|late]
//   live (default): a consumer reads while events are published.
//   late:           nothing reads during the run; a consumer starts afterwards and counts what
//                   the bus kept (the "consumer stopped" case).
//
// Brokers: Kafka at localhost:9092, BlazingMQ at tcp://localhost:30114. Each run uses a fresh
// topic or queue: bmq uses the bmq.test.mem.priority domain (in memory), bmq-persistent uses
// bmq.test.persistent.priority (on disk, like Kafka).
//
// Publish latency is the time spent inside on_event(), as the gateway's dispatcher sees it.
// End-to-end latency is the event's timestamp (taken just before on_event) to the moment the
// consumer has decoded it. Producer and consumer run in this one process, so they share a clock.

#include <librdkafka/rdkafkacpp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "messaging/blazingmq_publisher.hpp"
#include "messaging/blazingmq_reader.hpp"
#include "messaging/event_codec.hpp"
#include "messaging/kafka_publisher.hpp"

namespace {

using namespace rfq;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

constexpr const char* kKafkaBrokers = "localhost:9092";
constexpr const char* kBmqBroker = "tcp://localhost:30114";

TimestampNs wall_ns() {
  return static_cast<TimestampNs>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                      std::chrono::system_clock::now().time_since_epoch())
                                      .count());
}

// The three event types of an executed RFQ, in turn, so payload sizes match the gateway's.
Event make_event(std::uint64_t seq) {
  const RfqId rfq = static_cast<RfqId>(seq / 3 + 1);
  switch (seq % 3) {
    case 0:
      return {seq, 0, RfqCreated{rfq, "CLIENT1", "BOND1", Side::Buy, 1'000'000, 5000}};
    case 1:
      return {seq, 0, QuoteReceived{rfq, rfq * 10, "DEALER1", 99'500'000, 1'000'000, 4000}};
    default:
      return {seq, 0, RfqExecuted{rfq, rfq * 10, "DEALER1", 99'500'000, 1'000'000}};
  }
}

// Reads events from one bus. next() returns nullopt after `timeout` with nothing new.
class Reader {
 public:
  virtual ~Reader() = default;
  virtual std::optional<Event> next(std::chrono::milliseconds timeout) = 0;
};

class BmqReader : public Reader {
 public:
  explicit BmqReader(const std::string& queue) : reader_(kBmqBroker, queue) {}
  std::optional<Event> next(std::chrono::milliseconds timeout) override {
    return reader_.next(timeout);
  }

 private:
  BlazingMqEventReader reader_;
};

class KafkaReader : public Reader {
 public:
  explicit KafkaReader(const std::string& topic) {
    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    std::string err;
    const auto set = [&](const char* key, const std::string& value) {
      if (conf->set(key, value, err) != RdKafka::Conf::CONF_OK) throw std::runtime_error(err);
    };
    set("bootstrap.servers", kKafkaBrokers);
    set("group.id", topic);
    set("auto.offset.reset", "earliest");
    // The topic is created by the first message; notice it quickly instead of after 5 minutes.
    set("topic.metadata.refresh.interval.ms", "500");
    consumer_.reset(RdKafka::KafkaConsumer::create(conf.get(), err));
    if (!consumer_) throw std::runtime_error("kafka consumer: " + err);
    consumer_->subscribe({topic});
  }
  ~KafkaReader() override { consumer_->close(); }

  std::optional<Event> next(std::chrono::milliseconds timeout) override {
    const auto deadline = Clock::now() + timeout;
    while (Clock::now() < deadline) {
      std::unique_ptr<RdKafka::Message> msg(consumer_->consume(50));
      if (msg->err() != RdKafka::ERR_NO_ERROR) continue;  // timeouts, partition EOF, etc.
      return decode(std::string_view(static_cast<const char*>(msg->payload()), msg->len()));
    }
    return std::nullopt;
  }

 private:
  std::unique_ptr<RdKafka::KafkaConsumer> consumer_;
};

double percentile(std::vector<double>& v, double p) {
  if (v.empty()) return 0;
  const auto k = static_cast<std::size_t>(p * static_cast<double>(v.size() - 1));
  std::nth_element(v.begin(), v.begin() + static_cast<std::ptrdiff_t>(k), v.end());
  return v[k];
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 4) {
    std::fprintf(stderr, "usage: rfq_bus_bench <kafka|bmq|bmq-persistent> <events-per-second> <seconds> [live|late]\n");
    return 2;
  }
  const std::string bus = argv[1];
  const bool is_bmq = bus == "bmq" || bus == "bmq-persistent";
  const double rate = std::atof(argv[2]);
  const double seconds = std::atof(argv[3]);
  const bool live = argc < 5 || std::string(argv[4]) != "late";
  const auto total = static_cast<std::uint64_t>(rate * seconds);

  try {
    const std::string name = "bench-" + std::to_string(std::random_device{}());
    const std::string target = bus == "bmq"              ? "bmq://bmq.test.mem.priority/" + name
                               : bus == "bmq-persistent" ? "bmq://bmq.test.persistent.priority/" + name
                                                         : name;
    const auto make_reader = [&]() -> std::unique_ptr<Reader> {
      if (is_bmq) return std::make_unique<BmqReader>(target);
      return std::make_unique<KafkaReader>(target);
    };

    std::unique_ptr<Reader> reader = live ? make_reader() : nullptr;
    std::shared_ptr<BlazingMqEventPublisher> bmq;
    std::shared_ptr<KafkaEventPublisher> kafka;
    EventConsumer* publisher = nullptr;
    if (is_bmq) {
      bmq = std::make_shared<BlazingMqEventPublisher>(kBmqBroker, target);
      publisher = bmq.get();
    } else if (bus == "kafka") {
      kafka = std::make_shared<KafkaEventPublisher>(kKafkaBrokers, target);
      publisher = kafka.get();
    } else {
      throw std::runtime_error("bus must be kafka, bmq or bmq-persistent");
    }

    // Warm-up: one event that must come back before timing starts, so topic creation and the
    // consumer's partition assignment are not counted as latency.
    if (live) {
      Event warm = make_event(0);
      warm.seq = ~0ull;
      publisher->on_event(warm);
      if (kafka) kafka->flush(5000);
      if (!reader->next(30s)) throw std::runtime_error("warm-up event never arrived");
    }

    // Only the consumer thread touches e2e_us until it is joined.
    std::vector<double> e2e_us;
    e2e_us.reserve(total);
    std::atomic<bool> producing{true};
    std::thread consumer;
    if (live) {
      consumer = std::thread([&] {
        while (true) {
          const auto ev = reader->next(500ms);
          if (!ev) {
            if (!producing) break;  // quiet for 500 ms after the run: the rest is not coming
            continue;
          }
          e2e_us.push_back(static_cast<double>(wall_ns() - ev->ts) / 1e3);
        }
      });
    }

    std::vector<double> publish_us;
    publish_us.reserve(total);
    std::uint64_t publish_errors = 0;
    const auto start = Clock::now();
    const auto interval = std::chrono::duration<double>(1.0 / rate);
    for (std::uint64_t i = 0; i < total; ++i) {
      // Open loop: event i is due at start + i * interval, whatever the previous one cost.
      std::this_thread::sleep_until(start + std::chrono::duration_cast<Clock::duration>(interval * i));
      Event e = make_event(i);
      e.ts = wall_ns();
      const auto t0 = Clock::now();
      try {
        publisher->on_event(e);
      } catch (const std::exception&) {
        ++publish_errors;
      }
      publish_us.push_back(std::chrono::duration<double, std::micro>(Clock::now() - t0).count());
    }
    const double send_seconds = std::chrono::duration<double>(Clock::now() - start).count();

    // Let delivery reports and ACKs arrive.
    std::uint64_t broker_failures = 0;
    if (kafka) {
      kafka->flush(10000);
      broker_failures = kafka->delivery_failures();
    } else {
      const auto deadline = Clock::now() + 10s;
      while (bmq->acked() + bmq->post_failures() < bmq->posted() && Clock::now() < deadline) {
        std::this_thread::sleep_for(10ms);
      }
      broker_failures = bmq->post_failures();
    }
    producing = false;
    if (consumer.joinable()) consumer.join();

    std::printf("bus=%s mode=%s target_rate=%.0f/s sent=%llu in %.2fs (%.0f/s) publish_errors=%llu "
                "broker_failures=%llu\n",
                bus.c_str(), live ? "live" : "late", rate, static_cast<unsigned long long>(total),
                send_seconds, static_cast<double>(total) / send_seconds,
                static_cast<unsigned long long>(publish_errors),
                static_cast<unsigned long long>(broker_failures));
    std::printf("publish_us p50=%.1f p99=%.1f max=%.1f\n", percentile(publish_us, 0.50),
                percentile(publish_us, 0.99), *std::max_element(publish_us.begin(), publish_us.end()));

    if (live) {
      std::printf("received=%llu e2e_us p50=%.0f p99=%.0f\n",
                  static_cast<unsigned long long>(e2e_us.size()), percentile(e2e_us, 0.50),
                  percentile(e2e_us, 0.99));
    } else {
      // Nobody read during the run. How much did the bus keep for a consumer that comes back?
      std::unique_ptr<Reader> late = make_reader();
      std::uint64_t kept = 0;
      while (late->next(kafka ? 10s : 2s)) ++kept;
      std::printf("kept_for_late_consumer=%llu of %llu\n", static_cast<unsigned long long>(kept),
                  static_cast<unsigned long long>(total));
    }
  } catch (const std::exception& e) {
    std::fprintf(stderr, "error: %s\n", e.what());
    return 1;
  }
  return 0;
}
