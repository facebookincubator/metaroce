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

#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/Flow.h>
#include <libsoftmetaroce/RetxPacketQueue.h>
#include <libsoftmetaroce/TxFlow.h>
#include <libsoftmetaroce/modifier/Modifier.h>
#include <libsoftmetaroce/test/LimitedTestSender.h>
#include <libsoftmetaroce/test/MockCongestionController.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>
#include <libsoftmetaroce/test/QpTestBase.h>
#include <libsoftmetaroce/test/TxTimerSuppressor.h>
#include <algorithm>
#include <array>
#include <set>
#include <tuple>
#include <utility>
#include <vector>

using namespace testing;
namespace libsoftmetaroce {
namespace {
auto mockUDPSocketMaker(folly::EventBase* evb) {
  return std::make_pair(
      std::make_unique<NiceMock<MockUDPSocket>>(evb),
      std::unique_ptr<Modifier>{});
}

std::unique_ptr<DataPacket> makeRetxPacket(uint16_t fsn, bool isTimeout) {
  DataHeader dataHeader;
  dataHeader.setFsn(fsn);
  dataHeader.setIsRetransmit(true);
  dataHeader.setIsTimeout(isTimeout);
  return std::make_unique<DataPacket>(
      BaseHeader(
          BaseHeader::Opcode(BaseHeader::Opcode::OperationType::SEND_LAST),
          kMetaRoceProtocolVersion,
          /*flowId=*/0,
          /*dstQp=*/1,
          /*srcQp=*/2),
      dataHeader);
}
} // namespace

class RtoRetransmissionTest
    : public QpTestBase,
      public WithParamInterface<std::pair<uint32_t, uint16_t>> {
 protected:
  void SetUp() override {
    QpTestBase::SetUp();
    gflags::SetCommandLineOption(
        "libsoftmetaroce_rto_retransmission_count",
        std::to_string(GetParam().first).c_str());
    congestionController_ = createAlwaysSendingMockCongestionController(qp);
    qp.setupFlows(2, 1, sender_);
    flow_ = qp.getTxFlowById(0);
    auto& state = flow_->getTxState();
    state.sndUna = GetParam().second;
    state.sndNxt = state.sndUna;
    *state.sndCur.wlock() = state.sndUna;
    state.maxAckdFsn = state.sndUna - 1;
    wqe_ = postWqeHelper(
        &qp,
        {.workType = Wqe::WorkType::kSend,
         .msgSizeBytes = static_cast<uint32_t>(payload_.size()),
         .address = payload_.data()});
    for (uint16_t i = 0; i < kFrames; ++i) {
      ASSERT_NE(flow_->getNextPacketToSend(), nullptr);
    }
    ASSERT_EQ(flow_->getNextPacketToSend(), nullptr)
        << "precondition: initial WQE must emit exactly kFrames original packets";
  }

  void expectRetx(uint16_t offset, bool timeout) {
    expectRetx(flow_->getNextPacketToSend(), offset, timeout);
  }

  void expectRetx(
      const std::unique_ptr<EgressPacket>& packet,
      uint16_t offset,
      bool timeout) {
    ASSERT_NE(packet, nullptr);
    const auto* data = dynamic_cast<const DataPacket*>(packet->packet.get());
    ASSERT_NE(data, nullptr);
    EXPECT_EQ(data->getDataHeader().getFsn(), fsn(offset))
        << "recovery must retransmit the next unresolved frame";
    EXPECT_TRUE(data->getDataHeader().getIsRetransmit())
        << "recovery packets must carry the retransmit bit";
    EXPECT_EQ(data->getDataHeader().getIsTimeout(), timeout)
        << "the timeout bit distinguishes timeout recovery from fast retries";
  }

  uint16_t fsn(uint16_t offset) const {
    return GetParam().second + offset;
  }

  // Frames a timeout queues from a window of kFrames outstanding frames.
  uint16_t burst() const {
    return GetParam().first == 0
        ? kFrames
        : std::min<uint16_t>(GetParam().first, kFrames);
  }

  AckHeader cumulativeAck(uint16_t offset) const {
    return AckHeader::AckHeaderBuilder()
        .setCumulativeFsn(fsn(offset))
        .setMaxRcvdFsn(fsn(offset))
        .setAckStatus(AckStatus::ACK)
        .setTimestamp(0)
        .build();
  }

  void selectivelyAck(uint16_t offset) {
    BitVector<AckHeader::kAckTrackerBits> sack;
    sack.setBit(offset);
    flow_->processAckPacket(
        AckHeader::AckHeaderBuilder()
            .setCumulativeFsn(fsn(0) - 1)
            .setMaxRcvdFsn(fsn(offset))
            .setFsnBitVector(sack)
            .setAckStatus(AckStatus::ACK_OUT_OF_ORDER)
            .setTimestamp(0)
            .build());
  }

  // Sums the losses charged to congestion control, by type.
  void countLosses() {
    EXPECT_CALL(*congestionController_, onPacketLoss(0, _))
        .WillRepeatedly(
            [this](uint16_t, const CongestionController::LossEvent& loss) {
              ++lossReports_;
              using LossType = CongestionController::LossEvent::LossType;
              (loss.lossType == LossType::RTO ? rtoLosses_
                                              : outOfOrderLosses_) +=
                  loss.numLostPackets;
            });
  }

  // Sends every queued retransmission, recording its fsn. False if the sender
  // returned something else while one was still queued.
  bool sendQueuedRetransmissions() {
    while (flow_->getNumPendingRetxPackets() > 0) {
      auto packet = flow_->getNextPacketToSend();
      if (!packet) {
        // The sender dropped the rest of the queue rather than send it.
        return flow_->getNumPendingRetxPackets() == 0;
      }
      const auto* data = dynamic_cast<const DataPacket*>(packet->packet.get());
      if (data == nullptr || !data->getDataHeader().getIsRetransmit()) {
        return false;
      }
      resentFsns_.insert(data->getDataHeader().getFsn());
    }
    return true;
  }

  static constexpr uint16_t kFrames = 6;
  gflags::FlagSaver flagSaver_;
  ScopedSuppressedTxTimers suppressTimers_;
  LimitedTestSender sender_{arbiter, mockUDPSocketMaker};
  std::array<char, kFrames * 4096> payload_{};
  TxFlow* flow_{nullptr};
  Wqe* wqe_{nullptr};
  // Owned by qp.
  NiceMock<MockCongestionController>* congestionController_{nullptr};
  uint32_t lossReports_{0};
  uint32_t rtoLosses_{0};
  uint32_t outOfOrderLosses_{0};
  std::set<uint16_t> resentFsns_;
};

TEST_P(RtoRetransmissionTest, BoundsEachExpiryAndSkipsResolvedFrames) {
  auto& state = flow_->getTxState();
  for (const uint16_t offset : {1, 4}) {
    state.tracker[offset].state = Flow::FsnState::ACKED;
    wqe_->onFrameNewlyAcked(offset);
  }
  *state.sndCur.wlock() = state.sndNxt;
  const std::vector<uint16_t> unresolved{0, 2, 3, 5};
  const auto count = GetParam().first == 0
      ? unresolved.size()
      : std::min<size_t>(GetParam().first, unresolved.size());
  for (int expiry = 0; expiry < 2; ++expiry) {
    EXPECT_EQ(flow_->prepareRetxPacketsIfAny(true), count)
        << "each expiry must respect the configured burst limit";
    EXPECT_EQ(flow_->getNumPendingRetxPackets(), count)
        << "the burst must queue exactly the bounded unresolved frames";
    EXPECT_EQ(flow_->prepareRetxPacketsIfAny(true), 0)
        << "backpressure must not duplicate queued retransmissions";
    for (size_t i = 0; i < count; ++i) {
      expectRetx(unresolved[i], true);
    }
    EXPECT_EQ(flow_->getNextPacketToSend(), nullptr)
        << "recovery must not send beyond its burst or fresh ACK credit";
    EXPECT_EQ(*state.sndCur.rlock(), fsn(unresolved[count - 1] + 1))
        << "ACK continuation must resume after the emitted burst";
  }
}

TEST_P(RtoRetransmissionTest, FreshAcksContinueFromTheBurstEndpoint) {
  const auto count = GetParam().first == 0
      ? kFrames
      : std::min<uint32_t>(GetParam().first, kFrames);
  ASSERT_EQ(flow_->prepareRetxPacketsIfAny(true), count)
      << "precondition: the timeout queues the configured burst";
  for (uint16_t offset = 0; offset < count; ++offset) {
    expectRetx(offset, true);
  }
  const auto cumulativeAck = AckHeader::AckHeaderBuilder()
                                 .setCumulativeFsn(fsn(0))
                                 .setMaxRcvdFsn(fsn(0))
                                 .setAckStatus(AckStatus::ACK)
                                 .setTimestamp(0)
                                 .build();
  flow_->processAckPacket(cumulativeAck);
  if (count < kFrames) {
    expectRetx(count, false);
  }
  EXPECT_EQ(flow_->getNextPacketToSend(), nullptr)
      << "recovery must not send beyond its burst or fresh ACK credit";
  flow_->processAckPacket(cumulativeAck);
  EXPECT_EQ(flow_->getNextPacketToSend(), nullptr)
      << "recovery must not send beyond its burst or fresh ACK credit";

  BitVector<AckHeader::kAckTrackerBits> sack;
  sack.setBit(3);
  const auto selectiveAck = AckHeader::AckHeaderBuilder()
                                .setCumulativeFsn(fsn(0))
                                .setMaxRcvdFsn(fsn(4))
                                .setFsnBitVector(sack)
                                .setAckStatus(AckStatus::ACK_OUT_OF_ORDER)
                                .setTimestamp(0)
                                .build();
  flow_->processAckPacket(selectiveAck);
  if (count + 1 < kFrames) {
    expectRetx(count + 1 == 4 ? 5 : count + 1, false);
  }
  EXPECT_EQ(flow_->getNextPacketToSend(), nullptr)
      << "recovery must not send beyond its burst or fresh ACK credit";
  flow_->processAckPacket(selectiveAck);
  EXPECT_EQ(flow_->getNextPacketToSend(), nullptr)
      << "recovery must not send beyond its burst or fresh ACK credit";

  const auto batchAck = AckHeader::AckHeaderBuilder()
                            .setCumulativeFsn(fsn(2))
                            .setMaxRcvdFsn(fsn(2))
                            .setAckStatus(AckStatus::ACK)
                            .setTimestamp(0)
                            .build();
  flow_->processAckPacket(batchAck);
  if (count == 1) {
    expectRetx(3, false);
    expectRetx(5, false);
  } else if (count == 2) {
    expectRetx(5, false);
  }
  EXPECT_EQ(flow_->getNextPacketToSend(), nullptr)
      << "recovery must not send beyond its burst or fresh ACK credit";
  flow_->processAckPacket(batchAck);
  EXPECT_EQ(flow_->getNextPacketToSend(), nullptr)
      << "recovery must not send beyond its burst or fresh ACK credit";
}

TEST_P(RtoRetransmissionTest, RecoveryDoesNotIncludePacketsSentAfterTimeout) {
  const auto count = GetParam().first == 0
      ? kFrames
      : std::min<uint32_t>(GetParam().first, kFrames);
  ASSERT_EQ(flow_->prepareRetxPacketsIfAny(true), count)
      << "precondition: timeout must queue the configured burst";
  for (uint16_t offset = 0; offset < count; ++offset) {
    expectRetx(offset, true);
  }
  // Grow sndNxt after the timeout's window has been captured.
  std::array<char, 4096> laterPayload{};
  postWqeHelper(
      &qp,
      {.workType = Wqe::WorkType::kSend,
       .msgSizeBytes = laterPayload.size(),
       .address = laterPayload.data()});
  auto original = flow_->getNextPacketToSend();
  ASSERT_NE(original, nullptr);
  const auto* data = dynamic_cast<const DataPacket*>(original->packet.get());
  ASSERT_NE(data, nullptr);
  ASSERT_EQ(data->getDataHeader().getFsn(), fsn(kFrames))
      << "precondition: newly posted WQE must extend the window at sndNxt";
  ASSERT_FALSE(data->getDataHeader().getIsRetransmit())
      << "precondition: newly posted WQE must emit an original packet";
  // Five fresh ACKs provide more credit than the old window's last packet.
  const auto ack = AckHeader::AckHeaderBuilder()
                       .setCumulativeFsn(fsn(kFrames - 2))
                       .setMaxRcvdFsn(fsn(kFrames - 2))
                       .setAckStatus(AckStatus::ACK)
                       .setTimestamp(0)
                       .build();
  flow_->processAckPacket(ack);
  if (count < kFrames) {
    expectRetx(kFrames - 1, false);
  }
  EXPECT_EQ(flow_->getNextPacketToSend(), nullptr)
      << "ACK continuation must stop at the timeout's original window end";
  flow_->processAckPacket(ack);
  EXPECT_EQ(flow_->getNextPacketToSend(), nullptr)
      << "duplicate ACK after original window end must not retransmit post-timeout packets";
  // A subsequent timeout must capture the expanded window.
  const auto nextCount = GetParam().first == 1 ? 1u : 2u;
  EXPECT_EQ(flow_->prepareRetxPacketsIfAny(true), nextCount)
      << "subsequent timeout must capture the expanded window including post-timeout packets";
  expectRetx(kFrames - 1, true);
  if (nextCount == 2) {
    expectRetx(kFrames, true);
  }
  EXPECT_EQ(flow_->getNextPacketToSend(), nullptr)
      << "subsequent timeout must not queue more than its configured burst";
}

TEST_P(RtoRetransmissionTest, ARetransmissionChargesItsFrameOnceWhenSent) {
  countLosses();
  ASSERT_EQ(flow_->prepareRetxPacketsIfAny(true), burst())
      << "precondition: the timeout queues the configured burst";
  EXPECT_EQ(rtoLosses_, 0u)
      << "queueing a retransmission must not charge a loss before it is sent";

  expectRetx(0, /*timeout=*/true);
  EXPECT_EQ(rtoLosses_, burst() == 1 ? 1u : 0u)
      << "congestion control receives one count for the selected burst";
  ASSERT_TRUE(sendQueuedRetransmissions())
      << "precondition: the sender selects the rest of the burst";
  EXPECT_EQ(rtoLosses_, burst())
      << "each frame the timeout resends must charge one loss";
  EXPECT_EQ(lossReports_, 1u)
      << "congestion control reduces its window once for the selected burst";
}

TEST_P(RtoRetransmissionTest, RepeatedTimeoutsResendWithoutWindowChargingOnce) {
  countLosses();
  ON_CALL(*congestionController_, getAvailableWindowSize(_))
      .WillByDefault(Return(0));
  for (int timeout = 0; timeout < 3; ++timeout) {
    SCOPED_TRACE(timeout);
    ASSERT_EQ(flow_->prepareRetxPacketsIfAny(true), burst())
        << "precondition: each timeout queues the configured burst";
    EXPECT_TRUE(sendQueuedRetransmissions())
        << "a retransmission must go out even when the window is zero";
  }
  EXPECT_EQ(rtoLosses_ + outOfOrderLosses_, burst())
      << "retrying the same frames must not charge them again";
}

TEST_P(RtoRetransmissionTest, TimeoutAndAckContinuationChargeEachFrameOnce) {
  countLosses();
  ASSERT_EQ(flow_->prepareRetxPacketsIfAny(true), burst())
      << "precondition: the timeout queues the configured burst";
  ASSERT_TRUE(sendQueuedRetransmissions())
      << "precondition: the sender sends the timeout's burst";
  // Each cumulative ack lets the continuation resend one more frame of the
  // timeout's window, until every frame has gone out again.
  for (uint16_t acked = 0; acked + 1 < kFrames; ++acked) {
    flow_->processAckPacket(cumulativeAck(acked));
    ASSERT_TRUE(sendQueuedRetransmissions())
        << "precondition: the sender sends each continuation retransmission";
  }
  ASSERT_EQ(flow_->prepareRetxPacketsIfAny(true), 1)
      << "precondition: a second timeout resends the last unacked frame";
  ASSERT_TRUE(sendQueuedRetransmissions())
      << "precondition: the sender sends the second timeout's retransmission";

  EXPECT_EQ(rtoLosses_ + outOfOrderLosses_, kFrames)
      << "the timeout, its continuation and a later timeout together must "
         "charge each frame once";
}

TEST_P(RtoRetransmissionTest, SelectiveAckThenTimeoutChargesEachFrameOnce) {
  countLosses();
  selectivelyAck(2);
  ASSERT_TRUE(sendQueuedRetransmissions())
      << "precondition: the sender sends the frames the ack found lost";
  ASSERT_EQ(outOfOrderLosses_, 2u)
      << "precondition: frames 0 and 1 are charged as out-of-order loss";

  // The timeout's burst starts with frames 0 and 1 again.
  const uint16_t queued = flow_->prepareRetxPacketsIfAny(true);
  ASSERT_TRUE(sendQueuedRetransmissions())
      << "precondition: the sender sends the timeout's burst";
  EXPECT_EQ(outOfOrderLosses_, 2u)
      << "the timeout must not charge frames the ack already charged";
  EXPECT_EQ(rtoLosses_, std::max(queued, uint16_t{2}) - 2)
      << "the timeout must charge each frame of its burst the ack did not";
}

TEST_P(RtoRetransmissionTest, DiscardedFastRetriesDoNotClassifyTimeoutLoss) {
  countLosses();
  selectivelyAck(2);
  ASSERT_EQ(flow_->getNumPendingRetxPackets(), 2u)
      << "precondition: the ACK queues both holes before the acked frame";
  flow_->purgeRetxPktsToSend();
  EXPECT_EQ(rtoLosses_ + outOfOrderLosses_, 0u)
      << "discarded retries must not report loss";

  const auto queued = flow_->prepareRetxPacketsIfAny(true);
  ASSERT_EQ(queued, std::min<uint16_t>(burst(), kFrames - 1))
      << "precondition: a timeout requeues unresolved frames";
  ASSERT_TRUE(sendQueuedRetransmissions())
      << "precondition: the sender selects the timeout retries";
  EXPECT_EQ(rtoLosses_, queued)
      << "the selected retries determine the loss type";
  EXPECT_EQ(outOfOrderLosses_, 0u)
      << "purged fast retries must leave no loss classification behind";
}

TEST_P(
    RtoRetransmissionTest,
    HrnrExemptsOutstandingFramesFromLaterLossReports) {
  countLosses();
  auto* otherFlow = qp.getTxFlowById(1);
  EXPECT_CALL(*congestionController_, onPacketLoss(1, _)).Times(0);
  postWqeHelper(
      &qp,
      {.workType = Wqe::WorkType::kSend,
       .msgSizeBytes = 1,
       .address = payload_.data()});
  ASSERT_NE(otherFlow->getNextPacketToSend(), nullptr);
  ASSERT_EQ(flow_->prepareRetxPacketsIfAny(true), burst())
      << "precondition: a timeout queues retries before HRNR";
  const uint16_t selectedBeforeHold = burst() > 1 ? 1 : 0;
  if (selectedBeforeHold > 0) {
    expectRetx(0, /*timeout=*/true);
  }
  qp.enterHrnrBlock(/*backoffUs=*/0);
  expectRetx(
      qp.getNextDataPacketToSend(), selectedBeforeHold, /*timeout=*/true);
  EXPECT_EQ(lossReports_, 0u)
      << "an HRNR probe must not report loss, even if it empties the retry queue";

  qp.cancelHrnrBackoff();
  ASSERT_EQ(flow_->getNumPendingRetxPackets(), burst())
      << "precondition: ending the HRNR hold requeues the outstanding frames";
  EXPECT_EQ(rtoLosses_, selectedBeforeHold)
      << "ending the hold reports only retries selected before HRNR";
  ASSERT_NE(otherFlow->getNextPacketToSend(), nullptr);
  ASSERT_EQ(otherFlow->prepareRetxPacketsIfAny(true), 1u)
      << "precondition: a later timeout retries the other flow's HRNR frame";
  ASSERT_NE(otherFlow->getNextPacketToSend(), nullptr);
  ASSERT_TRUE(sendQueuedRetransmissions())
      << "precondition: the sender selects the requeued frames";
  for (uint16_t acked = 0; acked + 1 < kFrames; ++acked) {
    flow_->processAckPacket(cumulativeAck(acked));
    ASSERT_TRUE(sendQueuedRetransmissions())
        << "precondition: the sender selects each continuation retry";
  }
  EXPECT_EQ(resentFsns_.size(), kFrames)
      << "the resumed sender must retry the whole outstanding window";
  ASSERT_EQ(flow_->prepareRetxPacketsIfAny(true), 1)
      << "precondition: a later timeout queues the last frame held by HRNR";
  expectRetx(kFrames - 1, /*timeout=*/true);
  EXPECT_EQ(rtoLosses_ + outOfOrderLosses_, selectedBeforeHold)
      << "later timeouts and continuation must not charge the HRNR frames";

  postWqeHelper(
      &qp,
      {.workType = Wqe::WorkType::kSend,
       .msgSizeBytes = 1,
       .address = payload_.data()});
  ASSERT_NE(flow_->getNextPacketToSend(), nullptr);
  flow_->processAckPacket(cumulativeAck(kFrames - 1));
  ASSERT_EQ(flow_->prepareRetxPacketsIfAny(true), 1)
      << "precondition: only the frame sent after the hold is unacked";
  expectRetx(kFrames, /*timeout=*/true);
  EXPECT_EQ(rtoLosses_, selectedBeforeHold + 1u)
      << "HRNR exempts the outstanding frames, so fresh frames still count";
}

TEST_P(RtoRetransmissionTest, DiscardedBurstTailReportsOnlySelectedLoss) {
  countLosses();
  ASSERT_EQ(flow_->prepareRetxPacketsIfAny(true), burst())
      << "precondition: a timeout queues the burst before selection";
  expectRetx(0, /*timeout=*/true);
  flow_->processAckPacket(cumulativeAck(kFrames - 1));
  EXPECT_EQ(flow_->getNextPacketToSend(), nullptr)
      << "a cumulative ACK makes the rest of the queued retries stale";
  EXPECT_EQ(rtoLosses_, 1u)
      << "discarding stale retries must report the selected prefix alone";

  postWqeHelper(
      &qp,
      {.workType = Wqe::WorkType::kSend,
       .msgSizeBytes = 2u * mtu,
       .address = payload_.data()});
  ASSERT_NE(flow_->getNextPacketToSend(), nullptr);
  ASSERT_NE(flow_->getNextPacketToSend(), nullptr);
  ASSERT_EQ(
      flow_->prepareRetxPacketsIfAny(true), std::min<uint16_t>(burst(), 2))
      << "precondition: a second timeout queues retries of fresh frames";
  expectRetx(kFrames, /*timeout=*/true);
  flow_->purgeRetxPktsToSend();
  EXPECT_EQ(rtoLosses_, 2u)
      << "purging must report the selected retry without charging the tail";
}

TEST_P(RtoRetransmissionTest, DroppedRetransmissionChargesNoLoss) {
  countLosses();
  ASSERT_EQ(flow_->prepareRetxPacketsIfAny(true), burst())
      << "precondition: the timeout queues the configured burst";
  // Frame 0 is cumulatively acked and frame 1 selectively, so a queued
  // retransmission of either is dropped rather than sent.
  BitVector<AckHeader::kAckTrackerBits> sack;
  sack.setBit(0);
  flow_->processAckPacket(
      AckHeader::AckHeaderBuilder()
          .setCumulativeFsn(fsn(0))
          .setMaxRcvdFsn(fsn(1))
          .setFsnBitVector(sack)
          .setAckStatus(AckStatus::ACK_OUT_OF_ORDER)
          .setTimestamp(0)
          .build());
  ASSERT_TRUE(sendQueuedRetransmissions())
      << "precondition: the sender sends the retransmissions left queued";
  ASSERT_FALSE(resentFsns_.contains(fsn(0)) || resentFsns_.contains(fsn(1)))
      << "precondition: the acked frames' retransmissions are dropped";

  EXPECT_EQ(rtoLosses_ + outOfOrderLosses_, resentFsns_.size())
      << "only a retransmission actually sent may charge a loss";
}

INSTANTIATE_TEST_SUITE_P(
    CountsAndWrap,
    RtoRetransmissionTest,
    Values(
        std::pair{0u, uint16_t{0}},
        std::pair{1u, uint16_t{0}},
        std::pair{2u, uint16_t{0}},
        std::pair{9u, uint16_t{0}},
        std::pair{0u, uint16_t{65534}},
        std::pair{1u, uint16_t{65534}},
        std::pair{2u, uint16_t{65534}},
        std::pair{9u, uint16_t{65534}}),
    [](const auto& info) {
      return "Count" + std::to_string(info.param.first) + "Base" +
          std::to_string(info.param.second);
    });

TEST(
    RetxPacketQueueTest,
    OutOfOrderInsertsMaintainWrappingFsnOrderAndMembership) {
  RetxPacketQueue queue;
  for (uint16_t fsn :
       {uint16_t{65530},
        uint16_t{65531},
        uint16_t{65532},
        uint16_t{65533},
        uint16_t{0}}) {
    ASSERT_TRUE(queue.insert(makeRetxPacket(fsn, /*isTimeout=*/false)))
        << "precondition: seed FSNs enter the queue";
  }
  for (int i = 0; i < 4; ++i) {
    ASSERT_NE(queue.popFront(), nullptr);
  }

  for (uint16_t fsn :
       {uint16_t{2},
        uint16_t{65535},
        uint16_t{5},
        uint16_t{65534},
        uint16_t{1},
        uint16_t{8},
        uint16_t{4},
        uint16_t{7},
        uint16_t{3}}) {
    EXPECT_TRUE(queue.insert(makeRetxPacket(fsn, /*isTimeout=*/false)))
        << "an unqueued FSN (" << fsn
        << ") must be admitted as a new retransmission";
  }

  const std::vector<uint16_t> expected{65534, 65535, 0, 1, 2, 3, 4, 5, 7, 8};
  for (uint16_t fsn : expected) {
    EXPECT_TRUE(queue.contains(fsn))
        << "a currently queued FSN (" << fsn
        << ") must be recognized so callers suppress a second queued copy";
  }
  EXPECT_FALSE(queue.contains(65533))
      << "a frame before the wrapped front must remain eligible for retransmission rather than aliasing a queued retry";
  EXPECT_FALSE(queue.contains(6))
      << "an unqueued hole inside the active span must remain eligible for retransmission";
  EXPECT_FALSE(queue.contains(9))
      << "a frame past the wrapped back must remain eligible for retransmission";
  EXPECT_FALSE(queue.contains(32768))
      << "an antipodal FSN outside the active span must not alias a queued retry";

  std::vector<uint16_t> popped;
  while (!queue.empty()) {
    auto pkt = queue.popFront();
    ASSERT_NE(pkt, nullptr);
    popped.push_back(pkt->getDataHeader().getFsn());
  }
  EXPECT_EQ(popped, expected)
      << "recovery must send older FSNs first across 65535-to-0 wraparound";
  EXPECT_EQ(queue.popFront(), nullptr)
      << "the transmit visit must stop when no queued retry remains";
}

TEST(RetxPacketQueueTest, DuplicateInsertPreservesExistingPacket) {
  RetxPacketQueue queue;
  ASSERT_TRUE(queue.insert(makeRetxPacket(100, /*isTimeout=*/false)))
      << "precondition: front packet at FSN 100 is queued";
  ASSERT_TRUE(queue.insert(makeRetxPacket(200, /*isTimeout=*/true)))
      << "precondition: middle packet at FSN 200 is queued";
  ASSERT_TRUE(queue.insert(makeRetxPacket(300, /*isTimeout=*/false)))
      << "precondition: back packet at FSN 300 is queued";

  EXPECT_FALSE(queue.insert(makeRetxPacket(100, /*isTimeout=*/true)))
      << "a duplicate front FSN must not add another retry or loss debit";
  EXPECT_FALSE(queue.insert(makeRetxPacket(200, /*isTimeout=*/false)))
      << "a duplicate middle FSN must not add another retry or loss debit";
  EXPECT_FALSE(queue.insert(makeRetxPacket(300, /*isTimeout=*/true)))
      << "a duplicate back FSN must not add another retry or loss debit";
  EXPECT_EQ(queue.size(), 3u)
      << "suppressing duplicate FSNs must not inflate queued retry occupancy";

  std::vector<std::pair<uint16_t, bool>> popped;
  while (!queue.empty()) {
    auto pkt = queue.popFront();
    ASSERT_NE(pkt, nullptr);
    popped.emplace_back(
        pkt->getDataHeader().getFsn(), pkt->getDataHeader().getIsTimeout());
  }
  const std::vector<std::pair<uint16_t, bool>> expected{
      {100, false}, {200, true}, {300, false}};
  EXPECT_EQ(popped, expected)
      << "rejecting a duplicate must preserve the recovery classification and order of queued retries";
}

TEST(RetxPacketQueueTest, RejectsSpanAtOrBeyondHalfRing) {
  RetxPacketQueue queue;
  ASSERT_TRUE(queue.insert(makeRetxPacket(0, /*isTimeout=*/false)))
      << "precondition: initial packet at FSN 0 is queued";
  EXPECT_DEATH(
      std::ignore = queue.insert(makeRetxPacket(32768, /*isTimeout=*/false)),
      "newSpan")
      << "a span of 0x8000 is antipodal and has no strict half-ring FSN order";

  RetxPacketQueue wrappedQueue;
  ASSERT_TRUE(wrappedQueue.insert(makeRetxPacket(10, /*isTimeout=*/false)))
      << "precondition: initial packet at FSN 10 is queued";
  ASSERT_TRUE(wrappedQueue.insert(makeRetxPacket(0, /*isTimeout=*/false)))
      << "precondition: FSN 0 extends the queue front to [0, 10]";
  EXPECT_DEATH(
      std::ignore =
          wrappedQueue.insert(makeRetxPacket(32775, /*isTimeout=*/false)),
      "newSpan")
      << "extending the front past a 0x7fff span breaks strict half-ring FSN ordering";
}

} // namespace libsoftmetaroce
