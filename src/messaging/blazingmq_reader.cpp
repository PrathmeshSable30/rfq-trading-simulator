#include "messaging/blazingmq_reader.hpp"

#include <chrono>
#include <deque>
#include <sstream>
#include <stdexcept>
#include <string>

#include "messaging/event_codec.hpp"

// BlazingMQ client API. The hello_world consumer tutorial shows reading and confirming:
// https://github.com/bloomberg/blazingmq/blob/main/src/tutorials/hello_world/consumer.cpp
#include <bdlbb_blob.h>
#include <bdlbb_blobutil.h>
#include <bmqa_closequeuestatus.h>
#include <bmqa_confirmeventbuilder.h>
#include <bmqa_event.h>
#include <bmqa_messageiterator.h>
#include <bmqa_openqueuestatus.h>
#include <bmqa_queueid.h>
#include <bmqa_session.h>
#include <bmqt_messageeventtype.h>
#include <bmqt_queueflags.h>
#include <bmqt_resultcode.h>
#include <bmqt_sessionoptions.h>
#include <bsls_timeinterval.h>

namespace rfq {

using namespace BloombergLP;

namespace {

// Same reason as in the publisher: fail in seconds, not a minute, when the broker is down.
constexpr int kConnectTimeoutSeconds = 5;

bmqt::SessionOptions session_options(const std::string& broker_uri) {
  bmqt::SessionOptions options;
  options.setBrokerUri(broker_uri.c_str());
  options.setConnectTimeout(bsls::TimeInterval(kConnectTimeoutSeconds));
  return options;
}

}  // namespace

struct BlazingMqEventReader::Impl {
  Impl(const std::string& broker_uri, std::string queue)
      : session(session_options(broker_uri)), queue_uri(std::move(queue)) {}

  // Decodes every message of one PUSH event into `pending` and confirms them all.
  void read(const bmqa::MessageEvent& push) {
    bmqa::ConfirmEventBuilder confirms;
    session.loadConfirmEventBuilder(&confirms);

    bmqa::MessageIterator it = push.messageIterator();
    while (it.nextMessage()) {
      const bmqa::Message& message = it.message();
      bdlbb::Blob blob;
      std::optional<Event> event;
      if (message.getData(&blob) == 0) {
        std::string json(static_cast<std::size_t>(blob.length()), '\0');
        bdlbb::BlobUtil::copy(json.data(), blob, 0, blob.length());
        event = decode(json);
      }
      if (event) {
        pending.push_back(std::move(*event));
      } else {
        ++malformed;  // confirmed below anyway: a bad message would only be redelivered forever
      }
      if (confirms.addMessageConfirmation(message) != bmqt::EventBuilderResult::e_SUCCESS) {
        throw std::runtime_error("BlazingMQ: cannot add a confirmation for a message");
      }
    }

    // One CONFIRM per batch, not per message. Until the broker gets it, the messages stay in
    // the queue and are redelivered if this process dies: at-least-once delivery.
    const int rc = session.confirmMessages(&confirms);
    if (rc != 0) {
      throw std::runtime_error(
          std::string("BlazingMQ: cannot confirm messages: ") +
          bmqt::GenericResult::toAscii(static_cast<bmqt::GenericResult::Enum>(rc)));
    }
  }

  // No event handler: synchronous mode, where next() pulls events with nextEvent().
  bmqa::Session session;
  bmqa::QueueId queue_id{1};
  std::string queue_uri;
  // One PUSH event can carry many messages, but next() returns one event at a time.
  std::deque<Event> pending;
  std::uint64_t malformed{0};
};

BlazingMqEventReader::BlazingMqEventReader(const std::string& broker_uri,
                                           const std::string& queue_uri)
    : impl_(std::make_unique<Impl>(broker_uri, queue_uri)) {
  // As in the publisher: if this throws, impl_ is destroyed and ~Session stops the session.
  const int rc = impl_->session.start();
  if (rc != 0) {
    std::ostringstream msg;
    msg << "BlazingMQ: cannot start a session with " << broker_uri << ": "
        << bmqt::GenericResult::toAscii(static_cast<bmqt::GenericResult::Enum>(rc));
    throw std::runtime_error(msg.str());
  }

  const bmqa::OpenQueueStatus status = impl_->session.openQueueSync(
      &impl_->queue_id, queue_uri.c_str(), bmqt::QueueFlags::e_READ);
  if (!status) {
    std::ostringstream msg;
    msg << "BlazingMQ: cannot open " << queue_uri << " for reading: " << status;
    throw std::runtime_error(msg.str());
  }
}

BlazingMqEventReader::~BlazingMqEventReader() {
  // Must not throw. Messages read but not confirmed stay in the queue for the next reader.
  impl_->session.closeQueueSync(&impl_->queue_id);
  impl_->session.stop();
}

std::optional<Event> BlazingMqEventReader::next(std::chrono::milliseconds timeout) {
  using Clock = std::chrono::steady_clock;
  const Clock::time_point deadline = Clock::now() + timeout;

  while (impl_->pending.empty()) {
    const auto left = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (left.count() <= 0) return std::nullopt;

    bsls::TimeInterval wait;
    wait.addMilliseconds(left.count());
    const bmqa::Event event = impl_->session.nextEvent(wait);

    // Session events (timeout, connection lost, reconnected...) carry no messages. ACK and PUT
    // events are for producers, so a reader only cares about PUSH.
    if (!event.isMessageEvent()) continue;
    const bmqa::MessageEvent messages = event.messageEvent();
    if (messages.type() != bmqt::MessageEventType::e_PUSH) continue;
    impl_->read(messages);
  }

  Event event = std::move(impl_->pending.front());
  impl_->pending.pop_front();
  return event;
}

std::uint64_t BlazingMqEventReader::malformed() const noexcept { return impl_->malformed; }

}  // namespace rfq
