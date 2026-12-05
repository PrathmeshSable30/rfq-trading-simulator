#include "messaging/blazingmq_reader.hpp"

#include <chrono>
#include <deque>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>

#include "messaging/event_codec.hpp"

// BlazingMQ client API. The hello_world consumer tutorial shows reading and confirming:
// https://github.com/bloomberg/blazingmq/blob/main/src/tutorials/hello_world/consumer.cpp
#include <bdlbb_blob.h>
#include <bdlbb_blobutil.h>
#include <bmqa_closequeuestatus.h>
#include <bmqa_event.h>
#include <bmqa_message.h>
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

  // Decodes every message of one PUSH event into `pending`. Valid events are not confirmed
  // here: the broker may push many at once, and an event confirmed before next() has returned
  // it would be lost if the process stopped. next() confirms each one when the caller is done.
  void read(const bmqa::MessageEvent& push) {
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
        // A Message is only valid while we iterate over this PUSH; its cookie can be kept and
        // used to confirm the message later.
        pending.emplace_back(std::move(*event), message.confirmationCookie());
      } else {
        // Nobody will ever process it, and left unconfirmed it would be redelivered forever.
        ++malformed;
        confirm(message.confirmationCookie());
      }
    }
  }

  void confirm(const bmqa::MessageConfirmationCookie& cookie) {
    const int rc = session.confirmMessage(cookie);
    if (rc != 0) {
      throw std::runtime_error(
          std::string("BlazingMQ: cannot confirm a message: ") +
          bmqt::GenericResult::toAscii(static_cast<bmqt::GenericResult::Enum>(rc)));
    }
  }

  // No event handler: synchronous mode, where next() pulls events with nextEvent().
  bmqa::Session session;
  bmqa::QueueId queue_id{1};
  std::string queue_uri;
  // One PUSH event can carry many messages, but next() returns one event at a time. Nothing in
  // here is confirmed yet, so if the reader goes away the broker redelivers all of it.
  std::deque<std::pair<Event, bmqa::MessageConfirmationCookie>> pending;
  // The last event next() handed out. It is confirmed on the next call to next() or when the
  // reader is closed, because that is when we know the caller has finished with it.
  std::optional<bmqa::MessageConfirmationCookie> returned;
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
  // Must not throw. A clean close means the caller is done with the last event, so confirm it,
  // before closing the queue the cookie refers to. If that fails the event is redelivered,
  // which at-least-once allows. Events still in `pending` were never returned and stay in the
  // queue for the next reader.
  if (impl_->returned) impl_->session.confirmMessage(*impl_->returned);
  impl_->session.closeQueueSync(&impl_->queue_id);
  impl_->session.stop();
}

std::optional<Event> BlazingMqEventReader::next(std::chrono::milliseconds timeout) {
  // Being asked for another event means the caller has finished the previous one. Reset first:
  // if the confirm fails we throw, and the broker will redeliver that event anyway.
  if (impl_->returned) {
    const bmqa::MessageConfirmationCookie cookie = *impl_->returned;
    impl_->returned.reset();
    impl_->confirm(cookie);
  }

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

  auto& [event, cookie] = impl_->pending.front();
  impl_->returned = cookie;
  std::optional<Event> out = std::move(event);
  impl_->pending.pop_front();
  return out;
}

std::uint64_t BlazingMqEventReader::malformed() const noexcept { return impl_->malformed; }

}  // namespace rfq
