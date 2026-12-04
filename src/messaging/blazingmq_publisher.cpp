#include "messaging/blazingmq_publisher.hpp"

#include <atomic>
#include <sstream>
#include <stdexcept>

#include "messaging/event_codec.hpp"

// BlazingMQ client API. These are the headers the hello_world producer tutorial uses:
// https://github.com/bloomberg/blazingmq/blob/main/src/tutorials/hello_world/producer.cpp
#include <bmqa_closequeuestatus.h>
#include <bmqa_messageeventbuilder.h>
#include <bmqa_openqueuestatus.h>
#include <bmqa_queueid.h>
#include <bmqa_session.h>
#include <bmqt_queueflags.h>
#include <bmqt_resultcode.h>
#include <bmqt_sessionoptions.h>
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

}  // namespace

struct BlazingMqEventPublisher::Impl {
  Impl(const std::string& broker_uri, std::string queue)
      : session(session_options(broker_uri)), queue_uri(std::move(queue)) {}

  // No event handler, so the session is in synchronous mode: nothing calls back into this
  // object from BlazingMQ's threads.
  bmqa::Session session;
  bmqa::QueueId queue_id{1};  // the correlation id only matters when several queues are open
  std::string queue_uri;
  std::atomic<std::uint64_t> posted{0};
  std::atomic<std::uint64_t> post_failures{0};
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
  // setDataRef keeps a pointer, not a copy: `payload` must outlive post(), and it does.
  builder.startMessage().setDataRef(payload.data(), static_cast<int>(payload.size()));

  const bmqt::EventBuilderResult::Enum packed = builder.packMessage(impl_->queue_id);
  if (packed != bmqt::EventBuilderResult::e_SUCCESS) {
    ++impl_->post_failures;
    throw std::runtime_error(std::string("BlazingMQ: cannot pack message: ") +
                             bmqt::EventBuilderResult::toAscii(packed));
  }

  // post() is asynchronous: success means the SDK accepted the message, not that the broker
  // stored it. That needs ACKs (milestone 3). e_BW_LIMIT means the SDK's outgoing buffer is full.
  const int rc = impl_->session.post(builder.messageEvent());
  if (rc != 0) {
    ++impl_->post_failures;
    throw std::runtime_error(
        std::string("BlazingMQ: cannot post message: ") +
        bmqt::PostResult::toAscii(static_cast<bmqt::PostResult::Enum>(rc)));
  }
  ++impl_->posted;
}

std::uint64_t BlazingMqEventPublisher::posted() const noexcept { return impl_->posted; }

std::uint64_t BlazingMqEventPublisher::post_failures() const noexcept {
  return impl_->post_failures;
}

}  // namespace rfq
