#include "messaging/blazingmq_publisher.hpp"

#include <atomic>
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

namespace rfq {

using namespace BloombergLP;

// ============================================================================
// YOUR TASK (see docs/blazingmq.md, milestone 1). Implement the steps marked TODO.
// tests/integration/blazingmq_test.cpp tells you when you are done.
// ============================================================================

struct BlazingMqEventPublisher::Impl {
  // TODO(1): add the members you need. You will need at least:
  //   - a bmqa::Session (built from bmqt::SessionOptions, see setBrokerUri)
  //   - a bmqa::QueueId for the queue you open
  //   - the queue URI, for error messages
  std::atomic<std::uint64_t> posted{0};
  std::atomic<std::uint64_t> post_failures{0};
};

BlazingMqEventPublisher::BlazingMqEventPublisher(const std::string& broker_uri,
                                                 const std::string& queue_uri)
    : impl_(std::make_unique<Impl>()) {
  // TODO(2): start the session.
  //   - bmqt::SessionOptions options; options.setBrokerUri(broker_uri);
  //   - also set a short connect timeout (setConnectTimeout), so an unreachable broker fails
  //     in seconds instead of hanging; the unreachable-broker test checks this.
  //   - create the session with those options, then call start(); a non-zero result is a
  //     failure: throw std::runtime_error with the result code in the message.
  // TODO(3): open `queue_uri` with bmqt::QueueFlags::e_WRITE using openQueueSync(). If the
  //   returned status is false, stop the session and throw std::runtime_error.
  // Question to think about: if step 3 throws, does your destructor still run? (It does not:
  //   the object was never fully constructed. Make sure the session is stopped anyway.)
  (void)broker_uri;
  (void)queue_uri;
  throw std::logic_error("BlazingMqEventPublisher: not implemented yet");
}

BlazingMqEventPublisher::~BlazingMqEventPublisher() {
  // TODO(4): close the queue (closeQueueSync) and stop the session. Destructors must not
  //   throw, so ignore failures here, or log them.
}

void BlazingMqEventPublisher::on_event(const Event& event) {
  // TODO(5): post one message.
  //   - const std::string payload = encode(event);
  //   - loadMessageEventBuilder(), startMessage(), setDataRef(payload.data(), payload.size()),
  //     packMessage(queueId), then session.post(builder.messageEvent()).
  //   - setDataRef does not copy: `payload` must stay alive until post() returns.
  //   - on any non-zero result: count it in post_failures and throw std::runtime_error.
  //   - on success: count it in posted.
  // Stretch (milestone 3): give each message a correlation id and count NACKs from the broker,
  //   the way KafkaEventPublisher counts delivery failures.
  (void)event;
  throw std::logic_error("BlazingMqEventPublisher::on_event: not implemented yet");
}

std::uint64_t BlazingMqEventPublisher::posted() const noexcept { return impl_->posted; }

std::uint64_t BlazingMqEventPublisher::post_failures() const noexcept {
  return impl_->post_failures;
}

}  // namespace rfq
