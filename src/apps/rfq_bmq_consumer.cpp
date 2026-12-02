// Reads RFQ events from a BlazingMQ queue and prints one line per event.
//
// rfq_bmq_consumer [broker-uri] [queue-uri]
//   defaults: tcp://localhost:30114  bmq://bmq.test.mem.priority/rfq-events

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <exception>
#include <string>

#include "messaging/blazingmq_reader.hpp"
#include "messaging/event_codec.hpp"

namespace {

std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop = true; }

}  // namespace

int main(int argc, char** argv) {
  const std::string broker = argc > 1 ? argv[1] : "tcp://localhost:30114";
  const std::string queue = argc > 2 ? argv[2] : "bmq://bmq.test.mem.priority/rfq-events";

  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);

  try {
    rfq::BlazingMqEventReader reader(broker, queue);
    std::printf("reading %s from %s (Ctrl+C to stop)\n", queue.c_str(), broker.c_str());

    std::uint64_t count = 0;
    while (!g_stop) {
      const auto event = reader.next(std::chrono::milliseconds(500));
      if (!event) continue;
      ++count;
      std::printf("seq=%llu %s rfq=%llu\n", static_cast<unsigned long long>(event->seq),
                  rfq::event_type(event->payload),
                  static_cast<unsigned long long>(rfq::rfq_id_of(event->payload)));
    }
    std::printf("stopped; events=%llu malformed=%llu\n", static_cast<unsigned long long>(count),
                static_cast<unsigned long long>(reader.malformed()));
  } catch (const std::exception& e) {
    std::fprintf(stderr, "error: %s\n", e.what());
    return 1;
  }
  return 0;
}
