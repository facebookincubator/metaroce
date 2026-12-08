/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <folly/Synchronized.h>
#include <folly/coro/AsyncScope.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <folly/io/async/AsyncUDPSocket.h>
#include <folly/io/async/EventBase.h>
#include <libsoftmetaroce/Ecn.h>
#include <libsoftmetaroce/QpArbiter.h>
#include <libsoftmetaroce/Sender.h>
#include <libsoftmetaroce/WireChannel.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <libsoftmetaroce/codec/AckHeader.h>
#include <libsoftmetaroce/codec/BaseHeader.h>

namespace libsoftmetaroce {

struct LimitedTestSenderAckArbiter {
  QpArbiter ackArbiter;
};

/*
 * This class is used to provide some limits to the regular Sender class
 * for testing.  In particular, it can limit the socket count and avoid the
 * sendLoop in Socket.h.  To keep the sendLoop, provide the ENABLE_SENDLOOP
 * option to the constructor.  The default is DISABLE_SENDLOOP.
 */
class LimitedTestSender : private LimitedTestSenderAckArbiter, public Sender {
 public:
  static constexpr unsigned int kMaxSocketsNoLimit = 0;
  static constexpr bool kDisableSendLoop = true;
  static constexpr bool kEnableSendLoop = false;

  explicit LimitedTestSender(
      QpArbiterIface& arbiter,
      DatagramSocketMaker socketMaker,
      uint16_t sendToPort = kDefaultSendToPort,
      bool disableSendLoop = true,
      uint32_t sendBatch = 1)
      : Sender(
            arbiter,
            ackArbiter,
            std::move(socketMaker),
            sendToPort,
            !disableSendLoop,
            /*numSendingThreads=*/1,
            sendBatch) {
    // Some unit tests expect no new sockets to be created, so the default limit
    // is smaller than Sender's.
    setSocketLimit(1);
  }

  explicit LimitedTestSender(
      QpArbiterIface& arbiter,
      UdpSocketMaker socketMaker,
      uint16_t sendToPort = kDefaultSendToPort,
      bool disableSendLoop = true,
      uint32_t sendBatch = 1)
      : LimitedTestSender(
            arbiter,
            wrapUdpSocketMaker(std::move(socketMaker)),
            sendToPort,
            disableSendLoop,
            sendBatch) {}

  // constructor using default UDP socket from folly, implemented in terms of
  // the first
  explicit LimitedTestSender(
      QpArbiterIface& arbiter,
      uint16_t sendToPort = kDefaultSendToPort,
      bool disableSendLoop = true,
      uint32_t sendBatch = 1)
      : LimitedTestSender(
            arbiter,
            defaultUdpDatagramSocketMaker(),
            sendToPort,
            disableSendLoop,
            sendBatch) {}

  // set the (smaller) limit to the max socket cnt.
  void setLimitNumSockets(unsigned int limit) {
    if (limit < kMaxNumSockets) {
      setSocketLimit(limit == kMaxSocketsNoLimit ? kMaxNumSockets : limit);
    }
  }
}; // LimitedTestSender

} // namespace libsoftmetaroce
