#include "messaging/blazingmq_publisher.hpp"

#include <atomic>
#include <sstream>
#include <stdexcept>

#include "messaging/event_codec.hpp"

// BlazingMQ client API. These are the headers the hello_world producer tutorial uses:
// https://github.com/bloomberg/blazingmq/blob/main/src/tutorials/hello_world/producer.cpp
#include <bmqa_closequeuestatus.h>
#include <bmqa_messageevent.h>
#include <bmqa_messageeventbuilder.h>
#include <bmqa_messageiterator.h>
#include <bmqa_openqueuestatus.h>
#include <bmqa_queueid.h>
#include <bmqa_session.h>
#include <bmqt_correlationid.h>
#include <bmqt_messageeventtype.h>
#include <bmqt_queueflags.h>
#include <bmqt_resultcode.h>
#include <bmqt_sessionoptions.h>
#include <bslma_managedptr.h>
#include <bsls_timeinterval.h>

namespace rfq {

using namespace BloombergLP;

namespace {

// Without a connect timeout, start() waits about a minute for a broker that is not there.
constexpr int kConnectTimeoutSeconds = 5;

bmqt::SessionOptions session_options(const std::string& broker_uri) {
  bmqt::SessionOptions options;
  options.setBrokerUri(broker_uri.c_str());
  options.setConnectTimeout(bsls::TimeInterval(kConnectTimeoutSeconds));
  return options;
}

struct Counters {
  std::atomic<std::uint64_t> posted{0};
  std::atomic<std::uint64_t> acked{0};
  std::atomic<std::uint64_t> post_failures{0};
};

// Giving the session an event handler puts it in asynchronous mode: BlazingMQ calls these on
// its own thread. Without one, ACKs would pile up inside the session because nothing would ever
// call nextEvent() to collect them.
class AckHandler : public bmqa::SessionEventHandler {
 public:
  explicit AckHandler(Counters& counters) : counters_(counters) {}

  // Connection lost, reconnected, and so on. The SDK reconnects by itself; this publisher only
  // tracks ACKs.
  void onSessionEvent(const bmqa::SessionEvent&) override {}

  void onMessageEvent(const bmqa::MessageEvent& event) override {
    if (event.type() != bmqt::MessageEventType::e_ACK) return;
    bmqa::MessageIterator it = event.messageIterator();
    while (it.nextMessage()) {
      // A non-zero status is a NACK: the broker did not store the message, for example
      // e_LIMIT_QUEUE_MESSAGES when the queue is full. The message is lost.
      if (it.message().ackStatus() == bmqt::AckResult::e_SUCCESS) {
        ++counters_.acked;
      } else {
        ++counters_.post_failures;
      }
    }
  }

 private:
  Counters& counters_;
};

}  // namespace

struct BlazingMqEventPublisher::Impl {
  Impl(const std::string& broker_uri, std::string queue)
      // The session does not own the handler (no-op deleter): Impl does. Members are destroyed
      // in reverse order, so the session, and its threads, are gone before the handler is.
      : handler(counters),
        session(bslma::ManagedPtr<bmqa::SessionEventHandler>(
                    &handler, nullptr, &bslma::ManagedPtrUtil::noOpDeleter),
                session_options(broker_uri)),
        queue_uri(std::move(queue)) {}

  Counters counters;
  AckHandler handler;
  bmqa::Session session;
  bmqa::QueueId queue_id{1};  // the correlation id only matters when several queues are open
  std::string queue_uri;
};

BlazingMqEventPublisher::BlazingMqEventPublisher(const std::string& broker_uri,
                                                 const std::string& queue_uri)
    : impl_(std::make_unique<Impl>(broker_uri, queue_uri)) {
  // If anything below throws, ~BlazingMqEventPublisher does not run, because the object was
  // never fully constructed. impl_ was, though, so it is destroyed, and ~Session stops the
  // session. That is why no explicit stop() is needed before each throw.
  const int rc = impl_->session.start();
  if (rc != 0) {
    std::ostringstream msg;
    msg << "BlazingMQ: cannot start a session with " << broker_uri << ": "
        << bmqt::GenericResult::toAscii(static_cast<bmqt::GenericResult::Enum>(rc));
    throw std::runtime_error(msg.str());
  }

  const bmqa::OpenQueueStatus status = impl_->session.openQueueSync(
      &impl_->queue_id, queue_uri.c_str(), bmqt::QueueFlags::e_WRITE);
  if (!status) {
    std::ostringstream msg;
    msg << "BlazingMQ: cannot open " << queue_uri << " for writing: " << status;
    throw std::runtime_error(msg.str());
  }
}

BlazingMqEventPublisher::~BlazingMqEventPublisher() {
  // Destructors must not throw. Neither call does; a failed close is ignored because the
  // session is being stopped anyway.
  impl_->session.closeQueueSync(&impl_->queue_id);
  impl_->session.stop();
}

void BlazingMqEventPublisher::on_event(const Event& event) {
  const std::string payload = encode(event);

  bmqa::MessageEventBuilder builder;
  impl_->session.loadMessageEventBuilder(&builder);
  bmqa::Message& message = builder.startMessage();
  // setDataRef keeps a pointer, not a copy: `payload` must outlive post(), and it does.
  message.setDataRef(payload.data(), static_cast<int>(payload.size()));
  // A correlation id asks the broker for an ACK for this message. Without one, only failures
  // come back, and those cannot be matched to a message.
  message.setCorrelationId(bmqt::CorrelationId::autoValue());

  const bmqt::EventBuilderResult::Enum packed = builder.packMessage(impl_->queue_id);
  if (packed != bmqt::EventBuilderResult::e_SUCCESS) {
    ++impl_->counters.post_failures;
    throw std::runtime_error(std::string("BlazingMQ: cannot pack message: ") +
                             bmqt::EventBuilderResult::toAscii(packed));
  }

  // post() is asynchronous: success means the SDK accepted the message, not that the broker
  // stored it; the ACK or NACK arrives later in AckHandler. e_BW_LIMIT means the SDK's outgoing
  // buffer is full.
  const int rc = impl_->session.post(builder.messageEvent());
  if (rc != 0) {
    ++impl_->counters.post_failures;
    throw std::runtime_error(
        std::string("BlazingMQ: cannot post message: ") +
        bmqt::PostResult::toAscii(static_cast<bmqt::PostResult::Enum>(rc)));
  }
  ++impl_->counters.posted;
}

std::uint64_t BlazingMqEventPublisher::posted() const noexcept { return impl_->counters.posted; }

std::uint64_t BlazingMqEventPublisher::acked() const noexcept { return impl_->counters.acked; }

std::uint64_t BlazingMqEventPublisher::post_failures() const noexcept {
  return impl_->counters.post_failures;
}

}  // namespace rfq
