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

#include <atomic>
#include <thread>
#include <vector>

#include <folly/Executor.h>
#include <folly/coro/GmockHelpers.h>
#include <folly/coro/Task.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>

#include <libsoftmetaroce/CompletionQueue.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/EgressPacket.h>
#include <libsoftmetaroce/HighResTimer.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/QpArbiter.h>
#include <libsoftmetaroce/modifier/Modifier.h>
#include <libsoftmetaroce/test/LimitedTestSender.h>
#include <libsoftmetaroce/test/MockCongestionController.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>
#include <libsoftmetaroce/test/OneSge.h>

using namespace testing;
namespace libsoftmetaroce {

static std::
    pair<std::unique_ptr<folly::AsyncUDPSocket>, std::unique_ptr<Modifier>>
    mockUDPSocketMaker(folly::EventBase* evb) {
  return std::make_pair(
      std::make_unique<NiceMock<MockUDPSocket>>(evb), nullptr);
}

folly::coro::movable_task<void>
testRoundRobin(int baseQpNum, int numQps, int numPacketsPerQp) {
  auto remoteAddr = folly::IPAddress("fc00::101");
  auto localAddr = folly::IPAddress("fc00::1");
  HighResTimer retxTimer;
  QpArbiter arbiter;
  const folly::Executor::KeepAlive<> executor;
  MemoryRegions mrs;
  CompletionQueue cq;
  std::vector<std::shared_ptr<Qp>> qps;
  struct ibv_qp ibvQpStorage{};
  struct ibv_qp* ibvQp = &ibvQpStorage;

  LimitedTestSender mockSender(arbiter, mockUDPSocketMaker);

  // Create Qps and add them to the arbiter.
  for (int qpNum = baseQpNum; qpNum < baseQpNum + numQps; ++qpNum) {
    auto qp = std::make_shared<Qp>(
        qpNum, retxTimer, arbiter, executor, mrs, &cq, ibvQp);
    qps.push_back(qp);
    qp->addPortPair(localAddr, remoteAddr);
    qp->setRemoteQpNum(qpNum);
    auto congestionController =
        std::make_unique<NiceMock<MockCongestionController>>();
    auto rawCongestionController = congestionController.get();
    qp->setCongestionController(std::move(congestionController));
    ON_CALL(*rawCongestionController, getAvailableWindowSize(0 /* flowId */))
        .WillByDefault(Return(1));
    qp->setupFlows(1, 1, mockSender);
    EXPECT_EQ(qp->getNumPendingWqes(), 0);
    qp->startProcessingWqes();
  }

  // Shared payload buffer; assumes all qp's use the same mtu.
  const uint32_t length = numPacketsPerQp * qps[0]->getMtu();
  std::unique_ptr<char[]> payload(new char[length]);

  // Post a Wqe to each Qp.
  for (auto& qp : qps) {
    CHECK(qp->postWqe(
        kMetaRoceInitialTag,
        std::make_unique<SendWqe>(
            0 /* workReqId */,
            oneSge(
                payload.get(), /*address*/
                length),
            qp->getMtu())));
  }

  // Poll until WQEs have been processed into Tags.
  for (auto& qp : qps) {
    EXPECT_TRUE(qp->waitForWqesToBePosted(1));
  }

  // waitForAndGetNextPacketToSend() below blocks until a QP is ready, so the
  // round-robin claim loop synchronizes on readiness.

  // Verify that the Qps are serviced in round-robin order.
  std::unique_ptr<EgressPacket> egressPacket;
  int expectedQpNum;
  for (int i = 0; i < numQps * numPacketsPerQp; ++i) {
    egressPacket = co_await arbiter.waitForAndGetNextPacketToSend();
    EXPECT_NE(egressPacket, nullptr)
        << "QpArbiter should have found a packet to send "
        << "or waited until one was ready.";
    if (egressPacket) {
      expectedQpNum = baseQpNum + (i % numQps);
      EXPECT_EQ(egressPacket->qpNum, expectedQpNum)
          << "QpArbiter should have sent a packet #" << i << " from Qp "
          << expectedQpNum << ", but sent from Qp " << egressPacket->qpNum
          << " instead.";
      if (egressPacket->qpNum != expectedQpNum) {
        // if we are out of sync, do not expect to get back on track
        // providing expected packets at the expected time.
        break;
      }
    }
  }

  co_await arbiter.shutdown();
  egressPacket = co_await arbiter.waitForAndGetNextPacketToSend();
  EXPECT_EQ(egressPacket, nullptr)
      << "QpArbiter should not return packets after shutdown.";
}

CO_TEST(QpArbiterTest, DoesRoundRobinOnQpsOneQp) {
  co_await testRoundRobin(
      0 /* baseQpNum */, 1 /* numQps */, 1 /* numPacketsPerQp */);
}

CO_TEST(QpArbiterTest, DoesRoundRobinOnQpsFewQpsWithoutOffset) {
  co_await testRoundRobin(
      0 /* baseQpNum */, 2 /* numQps */, 1 /* numPacketsPerQp */);
}

CO_TEST(QpArbiterTest, DoesRoundRobinOnQpsFewQpsWithOffset) {
  co_await testRoundRobin(
      5 /* baseQpNum */, 2 /* numQps */, 1 /* numPacketsPerQp */);
}

CO_TEST(QpArbiterTest, DoesRoundRobinOnQpsManyQpsWithoutOffset) {
  co_await testRoundRobin(
      0 /* baseQpNum */, 10 /* numQps */, 10 /* numPacketsPerQp */);
}

CO_TEST(QpArbiterTest, DoesRoundRobinOnQpsManyQpsWithOffset) {
  co_await testRoundRobin(
      5 /* baseQpNum */, 10 /* numQps */, 10 /* numPacketsPerQp */);
}

CO_TEST(QpArbiterTest, HandleFaultEagainRemovesQpFromReadySet) {
  QpArbiter arbiter;
  int callCount = 0;
  auto remoteAddr = folly::IPAddress("fc00::1");

  auto* signal = arbiter.addQp(0, [&]() -> std::unique_ptr<EgressPacket> {
    ++callCount;
    BaseHeader::Opcode ackOpcode(BaseHeader::Opcode::OperationType::SEL_ACK);
    // The arbiter never sends the packet, so no socket needs to be resolved.
    return std::make_unique<EgressPacket>(
        std::make_unique<AckPacket>(
            BaseHeader::BaseHeaderBuilder()
                .setOpcode(std::move(ackOpcode))
                .setVersion(kMetaRoceProtocolVersion)
                .setFlowId(0)
                .setDstQp(0)
                .setSrcQp(0)
                .build(),
            AckHeader::AckHeaderBuilder()
                .setAckStatus(AckStatus::ACK)
                .setCumulativeFsn(0)
                .setMaxRcvdFsn(0)
                .setTimestamp(0)
                .setCumulRespDeliveredMsn(0)
                .build()),
        /*socketToSendOn=*/nullptr,
        remoteAddr,
        /*qpNum=*/0,
        EgressPacket::RxmitType::None);
  });
  CO_ASSERT_NE(signal, nullptr);

  // Signal ready and consume one packet.
  signal->postSignal();
  auto pkt = co_await arbiter.waitForAndGetNextPacketToSend();
  CO_ASSERT_NE(pkt, nullptr) << "should get a packet after postSignal";
  EXPECT_EQ(callCount, 1);

  // Simulate EAGAIN: the packet's data was already moved to the socket,
  // so clear it before handing back to the fault handler.
  pkt->packet = nullptr;
  co_await arbiter.handleFaultOnEgress(std::move(pkt), EAGAIN);

  // The QP should no longer be in the ready set.
  EXPECT_FALSE(arbiter.isQpnReady(0))
      << "EAGAIN fault should remove the QP from the ready set";

  // Re-signal and verify the QP can send again.
  signal->postSignal();
  EXPECT_TRUE(arbiter.isQpnReady(0))
      << "QP should be ready again after re-signaling";
  pkt = co_await arbiter.waitForAndGetNextPacketToSend();
  EXPECT_NE(pkt, nullptr) << "should get a packet after re-signaling";
  EXPECT_EQ(callCount, 2);

  co_await arbiter.shutdown();
}

static std::unique_ptr<EgressPacket> makeArbiterTestPacket(uint32_t qpNum) {
  // The arbiter never sends the packet, so no socket needs to be resolved.
  return std::make_unique<EgressPacket>(
      std::make_unique<AckPacket>(
          BaseHeader::BaseHeaderBuilder()
              .setOpcode(
                  BaseHeader::Opcode(
                      BaseHeader::Opcode::OperationType::SEL_ACK))
              .setVersion(kMetaRoceProtocolVersion)
              .setFlowId(0)
              .setDstQp(0)
              .setSrcQp(qpNum)
              .build(),
          AckHeader::AckHeaderBuilder()
              .setAckStatus(AckStatus::ACK)
              .setCumulativeFsn(0)
              .setMaxRcvdFsn(0)
              .setTimestamp(0)
              .setCumulRespDeliveredMsn(0)
              .build()),
      /*socketToSendOn=*/nullptr,
      /*remoteAddr=*/folly::IPAddress(),
      qpNum,
      EgressPacket::RxmitType::None);
}

CO_TEST(QpArbiterTest, PostSignalDeliversViaLockFreeIntake) {
  QpArbiter arbiter;
  constexpr uint32_t kQpNum = 3;
  auto* signal =
      arbiter.addQp(kQpNum, [&]() { return makeArbiterTestPacket(kQpNum); });
  CO_ASSERT_NE(signal, nullptr);

  signal->postSignal();

  auto pkt = co_await arbiter.waitForAndGetNextPacketToSend();
  CO_ASSERT_NE(pkt, nullptr)
      << "postSignal must enqueue the QP on the lock-free intake and make it "
         "selectable once the arbiter drains the intake on its next loop";
  EXPECT_EQ(pkt->qpNum, kQpNum)
      << "the lock-free-signaled QP must be the one serviced";

  co_await arbiter.shutdown();
}

CO_TEST(QpArbiterTest, RemoveQpUnlinksQueuedSignalAndLeavesLiveQpServiced) {
  QpArbiter arbiter;
  constexpr uint32_t kRemovedQpNum = 1; // smaller qpNum is selected first
  constexpr uint32_t kLiveQpNum = 2;
  auto* removedSignal = arbiter.addQp(
      kRemovedQpNum, [&]() { return makeArbiterTestPacket(kRemovedQpNum); });
  auto* liveSignal = arbiter.addQp(
      kLiveQpNum, [&]() { return makeArbiterTestPacket(kLiveQpNum); });
  CO_ASSERT_NE(removedSignal, nullptr);
  CO_ASSERT_NE(liveSignal, nullptr);

  removedSignal->postSignal();
  liveSignal->postSignal();
  arbiter.removeQp(kRemovedQpNum);

  auto pkt = co_await arbiter.waitForAndGetNextPacketToSend();
  CO_ASSERT_NE(pkt, nullptr)
      << "removing a queued QP must leave the live QP selectable";
  EXPECT_EQ(pkt->qpNum, kLiveQpNum)
      << "removing a queued QP must drop its wake and service the live QP";
  EXPECT_EQ(arbiter.getStaleSignalDropCount(), 0u)
      << "draining intake during removeQp clears the removed QP before "
         "selection sees it";

  co_await arbiter.shutdown();
}

CO_TEST(QpArbiterTest, SignalAfterStopServicingQpIsDropped) {
  QpArbiter arbiter;
  constexpr uint32_t kStoppedQpNum = 1; // smaller qpNum is selected first
  constexpr uint32_t kLiveQpNum = 2;
  auto* stoppedSignal = arbiter.addQp(
      kStoppedQpNum, [&]() { return makeArbiterTestPacket(kStoppedQpNum); });
  auto* liveSignal = arbiter.addQp(
      kLiveQpNum, [&]() { return makeArbiterTestPacket(kLiveQpNum); });

  arbiter.stopServicingQp(kStoppedQpNum);
  // Timer callbacks may still signal before removeQp().
  stoppedSignal->postSignal();
  liveSignal->postSignal();

  auto pkt = co_await arbiter.waitForAndGetNextPacketToSend();
  CO_ASSERT_NE(pkt, nullptr)
      << "a signal from a stopped QP must not stall the live QP behind it";
  EXPECT_EQ(pkt->qpNum, kLiveQpNum)
      << "the arbiter no longer services the stopped QP, so its teardown can "
         "proceed without a build reaching into it";
  EXPECT_EQ(arbiter.getStaleSignalDropCount(), 1u)
      << "the stopped QP's signal is dropped and counted like a removed one";
  arbiter.removeQp(kStoppedQpNum);

  co_await arbiter.shutdown();
}

// Overrides nextPacketOrIdle alone, so buildBatch is the interface's.
class PacketsLeftArbiter : public QpArbiter {
 public:
  explicit PacketsLeftArbiter(int packetsLeft) : packetsLeft_{packetsLeft} {}

  std::unique_ptr<EgressPacket> nextPacketOrIdle(uint32_t qpNum) override {
    return packetsLeft_-- > 0 ? makeArbiterTestPacket(qpNum) : nullptr;
  }

 private:
  int packetsLeft_;
};

TEST(QpArbiterTest, DefaultBuildBatchLeavesTheTurnOpen) {
  constexpr uint32_t kQpNum = 1;
  PacketsLeftArbiter arbiter(/*packetsLeft=*/5);

  EXPECT_EQ(
      arbiter.buildBatch(kQpNum, makeArbiterTestPacket(kQpNum), /*batchCap=*/8)
          .size(),
      1u)
      << "the default batch takes no packet from nextPacketOrIdle, which "
         "would end the turn the sender holds until the batch is out";
}

CO_TEST(QpArbiterTest, PostSignalCoalescesFloodAndPreservesOtherQpWake) {
  QpArbiter arbiter;
  constexpr uint32_t kNoisyQpNum = 1;
  constexpr uint32_t kTargetQpNum = 2;
  int noisyVisits = 0;
  auto* noisySignal =
      arbiter.addQp(kNoisyQpNum, [&]() -> std::unique_ptr<EgressPacket> {
        ++noisyVisits;
        return nullptr;
      });
  auto* targetSignal = arbiter.addQp(
      kTargetQpNum, [&]() { return makeArbiterTestPacket(kTargetQpNum); });
  CO_ASSERT_NE(noisySignal, nullptr);
  CO_ASSERT_NE(targetSignal, nullptr);

  for (int i = 0; i < 10000; ++i) {
    noisySignal->postSignal();
  }
  targetSignal->postSignal();

  auto pkt = co_await arbiter.waitForAndGetNextPacketToSend();
  CO_ASSERT_NE(pkt, nullptr)
      << "a signal flood on one QP must not drop a one-shot wake on another QP";
  EXPECT_EQ(pkt->qpNum, kTargetQpNum)
      << "a signal flood on one QP must not starve the target QP";
  EXPECT_EQ(noisyVisits, 1)
      << "duplicate wakes before drain must coalesce into one visit";

  co_await arbiter.shutdown();
}

CO_TEST(QpArbiterTest, PostSignalServicesManyDistinctQpsWithoutOverflow) {
  QpArbiter arbiter;
  constexpr uint32_t kNumQps = 9000;
  std::vector<QpArbiterIface::ReadySignal*> signals;
  signals.reserve(kNumQps);
  std::vector<bool> sent(kNumQps, false);

  for (uint32_t qpNum = 0; qpNum < kNumQps; ++qpNum) {
    auto* signal =
        arbiter.addQp(qpNum, [&, qpNum]() -> std::unique_ptr<EgressPacket> {
          if (sent[qpNum]) {
            return nullptr;
          }
          sent[qpNum] = true;
          return makeArbiterTestPacket(qpNum);
        });
    CO_ASSERT_NE(signal, nullptr);
    signals.push_back(signal);
  }

  for (auto* signal : signals) {
    signal->postSignal();
  }

  for (uint32_t expectedQpNum = 0; expectedQpNum < kNumQps; ++expectedQpNum) {
    auto pkt = co_await arbiter.waitForAndGetNextPacketToSend();
    CO_ASSERT_NE(pkt, nullptr)
        << "intake must retain all " << kNumQps
        << " distinct wakes; stalled at " << expectedQpNum;
    EXPECT_EQ(pkt->qpNum, expectedQpNum)
        << "round-robin fairness must hold across all " << kNumQps << " QPs";
  }

  co_await arbiter.shutdown();
}

CO_TEST(QpArbiterTest, PostSignalDuringEmptyBuildSchedulesAnotherVisit) {
  QpArbiter arbiter;
  constexpr uint32_t kQpNum = 1;
  folly::Baton<> enteredFirstBuild;
  folly::Baton<> signalPosted;
  int visits = 0;
  QpArbiterIface::ReadySignal* signal = nullptr;

  signal = arbiter.addQp(kQpNum, [&]() -> std::unique_ptr<EgressPacket> {
    ++visits;
    if (visits == 1) {
      enteredFirstBuild.post();
      signalPosted.wait();
      return nullptr;
    }
    return makeArbiterTestPacket(kQpNum);
  });
  CO_ASSERT_NE(signal, nullptr);

  std::thread signaler([&] {
    enteredFirstBuild.wait();
    signal->postSignal();
    signalPosted.post();
  });

  signal->postSignal();
  auto pkt = co_await arbiter.waitForAndGetNextPacketToSend();
  signaler.join();

  CO_ASSERT_NE(pkt, nullptr)
      << "a postSignal arriving while a build returns null must schedule a "
         "follow-up visit rather than strand the QP";
  EXPECT_EQ(pkt->qpNum, kQpNum) << "revisit must serve the re-signaled QP";
  EXPECT_EQ(visits, 2) << "racing signal must trigger exactly one revisit";

  co_await arbiter.shutdown();
}

CO_TEST(QpArbiterTest, CoalescedPostSignalPublishesStateToConsumer) {
  QpArbiter arbiter;
  constexpr uint32_t kQpNum = 1;
  int firstProducerValue = 0;
  int coalescedProducerValue = 0;
  int observedFirst = 0;
  int observedCoalesced = 0;

  auto* signal = arbiter.addQp(kQpNum, [&]() -> std::unique_ptr<EgressPacket> {
    observedFirst = firstProducerValue;
    observedCoalesced = coalescedProducerValue;
    return makeArbiterTestPacket(kQpNum);
  });
  CO_ASSERT_NE(signal, nullptr);

  // Poll a relaxed flag and join after the claim so thread::join() does not
  // supply the happens-before edge being tested.
  folly::Baton<> firstQueued;
  std::atomic<bool> secondCoalesced{false};
  std::thread firstProducer([&] {
    firstProducerValue = 11;
    signal->postSignal();
    firstQueued.post();
  });
  std::thread secondProducer([&] {
    firstQueued.wait();
    // Coalesces onto the undrained first signal.
    coalescedProducerValue = 22;
    signal->postSignal();
    secondCoalesced.store(true, std::memory_order_relaxed);
  });

  while (!secondCoalesced.load(std::memory_order_relaxed)) {
    std::this_thread::yield();
  }
  auto pkt = co_await arbiter.waitForAndGetNextPacketToSend();
  firstProducer.join();
  secondProducer.join();

  CO_ASSERT_NE(pkt, nullptr)
      << "coalesced wakes must still deliver a visit to the QP";
  EXPECT_EQ(observedFirst, 11)
      << "first postSignal must publish prior state to the consumer";
  EXPECT_EQ(observedCoalesced, 22)
      << "coalesced postSignal must publish prior state through the coalescing "
         "latch";

  co_await arbiter.shutdown();
}

TEST(QpArbiterTest, IsQpnReadyObservesLockFreePostSignal) {
  QpArbiter arbiter;
  constexpr uint32_t kQpNum = 7;
  auto* signal =
      arbiter.addQp(kQpNum, [&]() { return makeArbiterTestPacket(kQpNum); });
  ASSERT_NE(signal, nullptr);

  ASSERT_FALSE(arbiter.isQpnReady(kQpNum))
      << "precondition: an added QP is not ready before any signal";
  signal->postSignal();
  EXPECT_TRUE(arbiter.isQpnReady(kQpNum))
      << "lock-free signals must be observable through isQpnReady before a "
         "claim drains intake";
}

CO_TEST(QpArbiterTest, ConcurrentPostSignalNeverStrandsOneShotWakes) {
  QpArbiter arbiter;
  constexpr uint32_t kNumNoisyQps = 4;
  constexpr uint32_t kNumTargetQps = 64;
  std::vector<QpArbiterIface::ReadySignal*> noisySignals;
  std::vector<QpArbiterIface::ReadySignal*> targetSignals;
  std::vector<int> payloads(kNumTargetQps, 0);
  std::vector<int> observed(kNumTargetQps, 0);

  for (uint32_t i = 0; i < kNumNoisyQps; ++i) {
    auto* signal = arbiter.addQp(
        i, []() -> std::unique_ptr<EgressPacket> { return nullptr; });
    CO_ASSERT_NE(signal, nullptr);
    noisySignals.push_back(signal);
  }
  for (uint32_t i = 0; i < kNumTargetQps; ++i) {
    const uint32_t qpNum = kNumNoisyQps + i;
    auto* signal =
        arbiter.addQp(qpNum, [&, i, qpNum]() -> std::unique_ptr<EgressPacket> {
          if (observed[i] != 0) {
            return nullptr;
          }
          observed[i] = payloads[i];
          return makeArbiterTestPacket(qpNum);
        });
    CO_ASSERT_NE(signal, nullptr);
    targetSignals.push_back(signal);
  }

  std::atomic<bool> stopFlood{false};
  std::vector<std::thread> flooders;
  flooders.reserve(2);
  for (int t = 0; t < 2; ++t) {
    flooders.emplace_back([&, t] {
      while (!stopFlood.load(std::memory_order_relaxed)) {
        for (uint32_t i = 0; i < kNumNoisyQps; ++i) {
          noisySignals[(i + t) % kNumNoisyQps]->postSignal();
        }
      }
    });
  }

  std::thread targetSignaler([&] {
    for (uint32_t i = 0; i < kNumTargetQps; ++i) {
      payloads[i] = static_cast<int>(i + 1);
      targetSignals[i]->postSignal();
    }
  });

  for (uint32_t claimed = 0; claimed < kNumTargetQps; ++claimed) {
    auto pkt = co_await arbiter.waitForAndGetNextPacketToSend();
    CO_ASSERT_NE(pkt, nullptr)
        << "each one-shot target QP must be claimed under concurrent flood; "
           "claimed "
        << claimed << " of " << kNumTargetQps;
  }

  stopFlood.store(true, std::memory_order_relaxed);
  targetSignaler.join();
  for (auto& flooder : flooders) {
    flooder.join();
  }

  for (uint32_t i = 0; i < kNumTargetQps; ++i) {
    EXPECT_EQ(observed[i], static_cast<int>(i + 1))
        << "target QP " << i << " must observe its published payload";
  }

  co_await arbiter.shutdown();
}

} // namespace libsoftmetaroce
