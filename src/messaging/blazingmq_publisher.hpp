#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "messaging/event_consumer.hpp"

namespace rfq {

// Publishes every RFQ event to a BlazingMQ queue, as the same JSON that goes to Kafka
// (event_codec.hpp), so the two buses can be compared like for like.
//
// BlazingMQ types never appear in this header: they live in Impl, inside the .cpp file. That
// keeps BDE's headers out of every other file in the project.
//
// Threading: on_event() is called only from the EventDispatcher's worker thread, never from
// the trading path, but it must still return quickly or the dispatcher's queue fills up.
class BlazingMqEventPublisher : public EventConsumer {
 public:
  // Starts a session with the broker at `broker_uri` (for example "tcp://localhost:30114")
  // and opens `queue_uri` for writing (for example "bmq://bmq.test.mem.priority/rfq-events").
  // Throws std::runtime_error if the session does not start or the queue does not open.
  BlazingMqEventPublisher(const std::string& broker_uri, const std::string& queue_uri);

  // Closes the queue and stops the session. Must not throw.
  ~BlazingMqEventPublisher() override;

  BlazingMqEventPublisher(const BlazingMqEventPublisher&) = delete;
  BlazingMqEventPublisher& operator=(const BlazingMqEventPublisher&) = delete;

  // Encodes `event` as JSON and posts it as one message.
  // Throws std::runtime_error if the message cannot be packed or posted locally (for example
  // the SDK's outgoing buffer is full); the dispatcher catches that and counts it as a consumer
  // error. A full queue on the broker is reported later, as a NACK, not here.
  void on_event(const Event& event) override;

  // Messages the SDK accepted, and of those, messages the broker ACKed (stored).
  std::uint64_t posted() const noexcept;
  std::uint64_t acked() const noexcept;
  // Messages that failed to pack or post, plus messages the broker NACKed. Thread-safe.
  std::uint64_t post_failures() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace rfq
