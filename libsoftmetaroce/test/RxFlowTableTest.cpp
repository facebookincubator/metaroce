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

#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/EgressPacket.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/RxFlow.h>
#include <libsoftmetaroce/TxFlow.h>
#include <libsoftmetaroce/modifier/Modifier.h>
#include <libsoftmetaroce/test/LimitedTestSender.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>
#include <libsoftmetaroce/test/QpTestBase.h>
#include <libsoftmetaroce/test/TxTimerSuppressor.h>
#include <atomic>
#include <memory>
#include <thread>
#include <utility>

namespace libsoftmetaroce {

namespace {

constexpr uint16_t kIngressSourcePort = 40000;

std::pair<std::unique_ptr<folly::AsyncUDPSocket>, std::unique_ptr<Modifier>>
makeMockUdpSocket(folly::EventBase* evb) {
  return std::make_pair(
      std::make_unique<testing::NiceMock<MockUDPSocket>>(evb), nullptr);
}

AckHeader makeAck() {
  return AckHeader::AckHeaderBuilder()
      .setAckStatus(AckStatus::ACK)
      .setCumulativeFsn(0)
      .setMaxRcvdFsn(0)
      .setTimestamp(0)
      .build();
}

} // namespace

class RxFlowTableTest : public QpTestBase {
 protected:
  ScopedSuppressedTxTimers suppressTimers_;
  LimitedTestSender mockSender_{
      arbiter,
      makeMockUdpSocket,
      Sender::kDefaultSendToPort,
      LimitedTestSender::kDisableSendLoop};
};

TEST_F(RxFlowTableTest, SparseAckScanFindsHighFlowAndRoundRobinsAcrossWrap) {
  qp.setupFlows(4, 64, mockSender_);

  EXPECT_EQ(qp.getNumRxFlows(), 64u)
      << "peers rely on getNumRxFlows advertising the configured flow limit";
  EXPECT_EQ(qp.getAllocatedRxFlowCountForTest(), 0u)
      << "idle QPs save receive-flow memory by deferring RxFlow construction";
  EXPECT_EQ(qp.getRxFlowById(64), nullptr)
      << "callers rely on null to reject out-of-range receive flow ids";
  EXPECT_EQ(qp.getAllocatedRxFlowCountForTest(), 0u)
      << "rejecting an out-of-range flow id must leave every slot unallocated";

  qp.scheduleRnrCancelPacket(kMetaRoceInitialTag, /*postedCsn=*/3);
  auto cancelPacket = qp.getNextAckOrRnrCancelToSend();
  ASSERT_TRUE(cancelPacket && cancelPacket->packet)
      << "a responder must emit an RNR-Cancel before any data arrives";
  const auto* cancel =
      dynamic_cast<const RnrCancelPacket*>(cancelPacket->packet.get());
  ASSERT_NE(cancel, nullptr);
  EXPECT_EQ(cancel->getRnrCancelHeader().getFlowsAvailable(), 64u)
      << "RNR-Cancel must report the configured receive flow count";
  EXPECT_EQ(qp.getAllocatedRxFlowCountForTest(), 0u)
      << "sending an RNR-Cancel from setup routing must not allocate a flow";

  RxFlow* const highFlow = qp.getRxFlowById(51);
  ASSERT_NE(highFlow, nullptr);
  EXPECT_EQ(qp.getNumRxFlows(), 64u)
      << "allocating one flow must preserve the configured 64-flow limit";
  EXPECT_EQ(qp.getAllocatedRxFlowCountForTest(), 1u)
      << "first access on one flow id must allocate only that flow";

  const AckHeader ack = makeAck();
  highFlow->setPendingAck(ack, kIngressSourcePort);
  auto ackPacket = qp.getNextAckOrRnrCancelToSend();
  ASSERT_TRUE(ackPacket && ackPacket->packet)
      << "the ACK scan must emit a pending ACK on a lone high flow id";
  EXPECT_EQ(ackPacket->packet->getBaseHeader().getFlowId(), 51u)
      << "the emitted ACK must belong to the flow that published it";

  // Cursor is now 52 (past flow 51). Publishing on lower flow 12 and flow 51
  // exercises end-of-table wraparound (52 -> 12) and round-robin ordering from
  // cursor 13 (51 before 12).
  RxFlow* const lowFlow = qp.getRxFlowById(12);
  ASSERT_NE(lowFlow, nullptr);
  EXPECT_EQ(qp.getAllocatedRxFlowCountForTest(), 2u)
      << "touching a second flow id must allocate only those two slots";
  lowFlow->setPendingAck(ack, kIngressSourcePort);
  highFlow->setPendingAck(ack, kIngressSourcePort);

  auto wrappedAck = qp.getNextAckOrRnrCancelToSend();
  ASSERT_TRUE(wrappedAck && wrappedAck->packet)
      << "a cursor past the highest ready flow must wrap to lower flow ids";
  EXPECT_EQ(wrappedAck->packet->getBaseHeader().getFlowId(), 12u)
      << "wrapping past flow 51 must visit lower ready flow 12 next";

  lowFlow->setPendingAck(ack, kIngressSourcePort);
  auto nextHigherAck = qp.getNextAckOrRnrCancelToSend();
  auto wrappedAgainAck = qp.getNextAckOrRnrCancelToSend();
  ASSERT_TRUE(nextHigherAck && nextHigherAck->packet)
      << "a second pending ACK must emit on the next turn";
  ASSERT_TRUE(wrappedAgainAck && wrappedAgainAck->packet)
      << "the re-published lower flow ACK must emit after the higher flow";
  EXPECT_EQ(nextHigherAck->packet->getBaseHeader().getFlowId(), 51u)
      << "round-robin from cursor 13 must serve flow 51 before revisiting 12";
  EXPECT_EQ(wrappedAgainAck->packet->getBaseHeader().getFlowId(), 12u)
      << "after flow 51 emits, the scan must wrap back to flow 12";
}

TEST_F(RxFlowTableTest, RnrCancelUsesRxFlowSocketAfterSourcePortMove) {
  mockSender_.setLimitNumSockets(4);
  qp.setupFlows(1, 1, mockSender_);

  RxFlow* const flow0 = qp.getRxFlowById(0);
  ASSERT_NE(flow0, nullptr);
  const uint16_t initialSocketId = flow0->getSocketId();

  const AckHeader ack = makeAck();
  flow0->setPendingAck(ack, /*ingressSourcePort=*/11111);
  ASSERT_TRUE(qp.getNextAckOrRnrCancelToSend())
      << "precondition: first ACK emits on the initial socket";
  flow0->setPendingAck(ack, /*ingressSourcePort=*/22222);
  ASSERT_TRUE(qp.getNextAckOrRnrCancelToSend())
      << "precondition: second ACK emits and rotates flow 0's ACK socket";
  const uint16_t movedSocketId = flow0->getSocketId();
  ASSERT_NE(movedSocketId, initialSocketId)
      << "precondition: ingress source-port change rotates flow 0's ACK socket";

  qp.scheduleRnrCancelPacket(kMetaRoceInitialTag, /*postedCsn=*/1);
  auto cancelPacket = qp.getNextAckOrRnrCancelToSend();
  ASSERT_TRUE(cancelPacket && cancelPacket->packet)
      << "precondition: RNR-Cancel builds for the scheduled tag";
  EXPECT_EQ(
      cancelPacket->socketToSendOn,
      mockSender_.getSendSocket(movedSocketId, EgressPacket::Kind::Ack))
      << "an RNR-Cancel must use the flow's rotated ACK socket";
}

TEST_F(RxFlowTableTest, RnrCancelAfterAckSendAdvancesCursorToSecondPort) {
  const folly::IPAddress secondLocal("fc00::2");
  const folly::IPAddress secondRemote("fc00::102");
  qp.addPortPair(secondLocal, secondRemote);
  mockSender_.setLimitNumSockets(LimitedTestSender::kMaxSocketsNoLimit);
  qp.setupFlows(2, 2, mockSender_);

  TxFlow* const txFlow1 = qp.getTxFlowById(1);
  ASSERT_NE(txFlow1, nullptr);
  RxFlow* const flow0 = qp.getRxFlowById(0);
  ASSERT_NE(flow0, nullptr);
  ASSERT_NE(flow0->getRemoteAddr(), txFlow1->getRemoteAddr())
      << "precondition: flows 0 and 1 map to distinct remote port addresses";
  ASSERT_EQ(qp.getAllocatedRxFlowCountForTest(), 1u)
      << "precondition: only flow 0 is allocated before emitting its ACK";

  flow0->setPendingAck(makeAck(), kIngressSourcePort);
  ASSERT_TRUE(qp.getNextAckOrRnrCancelToSend())
      << "precondition: emitting flow 0's ACK advances the ACK cursor";

  qp.scheduleRnrCancelPacket(kMetaRoceInitialTag, /*postedCsn=*/1);
  auto cancelPacket = qp.getNextAckOrRnrCancelToSend();
  ASSERT_TRUE(cancelPacket && cancelPacket->packet)
      << "precondition: RNR-Cancel builds for the scheduled tag";
  EXPECT_EQ(cancelPacket->packet->getBaseHeader().getFlowId(), 1u)
      << "RNR-Cancel after flow 0's ACK must advance across configured flows";
  EXPECT_EQ(cancelPacket->remoteAddr, txFlow1->getRemoteAddr())
      << "RNR-Cancel on flow 1 must use flow 1's remote port address";
  EXPECT_EQ(
      cancelPacket->socketToSendOn,
      mockSender_.getSendSocket(
          txFlow1->getSocketId(), EgressPacket::Kind::Ack))
      << "RNR-Cancel on flow 1 must use flow 1's setup ACK socket";
  EXPECT_EQ(qp.getAllocatedRxFlowCountForTest(), 1u)
      << "routing RNR-Cancel over flow 1 must leave flow 1 unallocated";
}

TEST_F(RxFlowTableTest, ConcurrentLazyRxFlowCreationAndAckSend) {
  constexpr uint32_t kRxFlows = 64;
  mockSender_.setLimitNumSockets(LimitedTestSender::kMaxSocketsNoLimit);
  qp.setupFlows(4, kRxFlows, mockSender_);

  const AckHeader ack = makeAck();

  folly::Baton<> startBaton;
  std::atomic<bool> receiverFinished{false};
  uint32_t emittedCount = 0;

  std::thread receiverThread([&]() {
    startBaton.wait();
    for (uint32_t i = 0; i < kRxFlows; ++i) {
      // Stride coprime to kRxFlows so first-access allocations interleave out
      // of order with the sender's round-robin scan.
      const uint16_t flowId = static_cast<uint16_t>((i * 19) % kRxFlows);
      {
        const Qp::ReceiveLock receiveLock(qp.receiveLock());
        RxFlow* const flow = qp.getRxFlowById(flowId);
        CHECK_NOTNULL(flow)->setPendingAck(ack, kIngressSourcePort);
      }
      if ((i % 8) == 0) {
        qp.scheduleRnrCancelPacket(
            kMetaRoceInitialTag, static_cast<uint16_t>(i));
      }
    }
    receiverFinished.store(true, std::memory_order_release);
  });

  startBaton.post();
  while (!receiverFinished.load(std::memory_order_acquire)) {
    if (qp.getNextAckOrRnrCancelToSend() != nullptr) {
      ++emittedCount;
    }
  }
  receiverThread.join();

  for (uint32_t i = 0; i < kRxFlows * 2; ++i) {
    if (qp.getNextAckOrRnrCancelToSend() != nullptr) {
      ++emittedCount;
    }
  }

  EXPECT_EQ(qp.getAllocatedRxFlowCountForTest(), kRxFlows)
      << "touching every flow id across the stride must allocate all 64 flows";
  EXPECT_EQ(emittedCount, kRxFlows + (kRxFlows / 8))
      << "every published flow ACK and scheduled RNR-Cancel must emit once";
  EXPECT_EQ(qp.getNextAckOrRnrCancelToSend(), nullptr)
      << "once all pending ACKs and cancels emit, the ACK path settles to null";

  // Second concurrent pass on a changed UDP source port rotates each flow's
  // ACK socket while RNR-Cancels read the table.
  folly::Baton<> secondStartBaton;
  std::atomic<bool> secondPassFinished{false};
  uint32_t secondPassEmitted = 0;

  std::thread secondReceiver([&]() {
    secondStartBaton.wait();
    for (uint32_t i = 0; i < kRxFlows; ++i) {
      const uint16_t flowId = static_cast<uint16_t>((i * 23) % kRxFlows);
      {
        const Qp::ReceiveLock receiveLock(qp.receiveLock());
        RxFlow* const flow = qp.getRxFlowById(flowId);
        CHECK_NOTNULL(flow)->setPendingAck(ack, kIngressSourcePort + 1);
      }
      if ((i % 8) == 0) {
        qp.scheduleRnrCancelPacket(
            kMetaRoceInitialTag, static_cast<uint16_t>(kRxFlows + i));
      }
    }
    secondPassFinished.store(true, std::memory_order_release);
  });

  secondStartBaton.post();
  while (!secondPassFinished.load(std::memory_order_acquire)) {
    if (qp.getNextAckOrRnrCancelToSend() != nullptr) {
      ++secondPassEmitted;
    }
  }
  secondReceiver.join();

  for (uint32_t i = 0; i < kRxFlows * 2; ++i) {
    if (qp.getNextAckOrRnrCancelToSend() != nullptr) {
      ++secondPassEmitted;
    }
  }

  EXPECT_EQ(secondPassEmitted, kRxFlows + (kRxFlows / 8))
      << "source-port rotation pass must emit every flow ACK and RNR-Cancel";
  EXPECT_EQ(qp.getNextAckOrRnrCancelToSend(), nullptr)
      << "after the second pass drains, the ACK path settles to null";
}

} // namespace libsoftmetaroce
