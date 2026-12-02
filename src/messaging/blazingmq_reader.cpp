#include "messaging/blazingmq_reader.hpp"

#include <deque>
#include <stdexcept>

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
#include <bmqt_sessionoptions.h>
#include <bsls_timeinterval.h>

namespace rfq {

using namespace BloombergLP;

// ============================================================================
// YOUR TASK (see docs/blazingmq.md, milestone 2). Implement the steps marked TODO.
// ============================================================================

struct BlazingMqEventReader::Impl {
  // TODO(1): add the members you need: a bmqa::Session, a bmqa::QueueId, and a buffer of
  //   events already decoded but not yet returned (one BlazingMQ event can carry several
  //   messages, while next() returns one at a time).
  std::deque<Event> pending;
  std::uint64_t malformed{0};
};

BlazingMqEventReader::BlazingMqEventReader(const std::string& broker_uri,
                                           const std::string& queue_uri)
    : impl_(std::make_unique<Impl>()) {
  // TODO(2): start a session WITHOUT an event handler. That puts it in synchronous mode,
  //   where you pull events yourself with session.nextEvent(timeout).
  // TODO(3): open `queue_uri` with bmqt::QueueFlags::e_READ. Throw std::runtime_error on failure,
  //   stopping the session first.
  (void)broker_uri;
  (void)queue_uri;
  throw std::logic_error("BlazingMqEventReader: not implemented yet");
}

BlazingMqEventReader::~BlazingMqEventReader() {
  // TODO(4): close the queue and stop the session. Must not throw.
}

std::optional<Event> BlazingMqEventReader::next(std::chrono::milliseconds timeout) {
  // TODO(5):
  //   - if `pending` is not empty, pop and return its front.
  //   - otherwise call session.nextEvent() with a bsls::TimeInterval built from `timeout`.
  //   - session events (connected, disconnected, timeout...) are not messages: skip them.
  //   - for a message event of type e_PUSH, iterate its messages: getData() into a
  //     bdlbb::Blob, copy it into a std::string (bdlbb::BlobUtil::copy), decode() it, push
  //     valid events into `pending` and count invalid ones in `malformed`.
  //   - confirm every message (ConfirmEventBuilder + confirmMessages), valid or not, so the
  //     broker can delete it. What happens to unconfirmed messages if this process crashes?
  //   - stop waiting once `timeout` has passed in total and return nullopt.
  (void)timeout;
  throw std::logic_error("BlazingMqEventReader::next: not implemented yet");
}

std::uint64_t BlazingMqEventReader::malformed() const noexcept { return impl_->malformed; }

}  // namespace rfq
