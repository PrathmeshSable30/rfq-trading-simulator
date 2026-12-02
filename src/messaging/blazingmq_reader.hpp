#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "common/events.hpp"

namespace rfq {

// The consuming side of the BlazingMQ event queue: reads RFQ events one at a time.
// Used by the rfq_bmq_consumer app and by the integration tests.
//
// Like the publisher, BlazingMQ types stay inside the .cpp file.
// Not thread-safe: use one reader per thread.
class BlazingMqEventReader {
 public:
  // Starts a session with the broker at `broker_uri` and opens `queue_uri` for reading.
  // Throws std::runtime_error if the session does not start or the queue does not open.
  BlazingMqEventReader(const std::string& broker_uri, const std::string& queue_uri);

  // Closes the queue and stops the session. Must not throw.
  ~BlazingMqEventReader();

  BlazingMqEventReader(const BlazingMqEventReader&) = delete;
  BlazingMqEventReader& operator=(const BlazingMqEventReader&) = delete;

  // Returns the next event, waiting up to `timeout`; returns nullopt if none arrived in time.
  // Every message is confirmed after it is read, so the broker can delete it from the queue.
  // A message that is not a valid event is confirmed too, counted in malformed(), and skipped.
  std::optional<Event> next(std::chrono::milliseconds timeout);

  // Messages that could not be decoded as an event.
  std::uint64_t malformed() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace rfq
