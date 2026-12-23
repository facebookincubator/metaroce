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

#include <fmt/core.h>
#include <folly/synchronization/Baton.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/ClockSource.h>
#include <libsoftmetaroce/HighResTimer.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/TxFlow.h>
#include <libsoftmetaroce/modifier/Modifier.h>
#include <libsoftmetaroce/test/AckProcessedAt.h>
#include <libsoftmetaroce/test/LimitedTestSender.h>
#include <libsoftmetaroce/test/MockCongestionController.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>
#include <libsoftmetaroce/test/OneSge.h>
#include <libsoftmetaroce/test/QpTestBase.h>
#include <array>
#include <chrono>
#include <condition_variable>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <vector>

DECLARE_bool(libsoftmetaroce_dont_fragment);
DECLARE_bool(libsoftmetaroce_slow_receiver);
DECLARE_uint32(libsoftmetaroce_min_rto_us);

using namespace testing;
namespace libsoftmetaroce {
namespace {

ibv_gid_entry makeUdpEntry() {
  ibv_gid_entry entry{};
  entry.gid_type = kGidTypeMetaRoceUdp;
  return entry;
}

} // namespace

class RtoRepathTest : public QpTestBase, public WithParamInterface<bool> {
 protected:
  enum class AckKind { Cumulative, Sack, Brnr };

  struct Pair {
    uint16_t localId;
    folly::IPAddress local;
    uint16_t remoteId;
    folly::IPAddress remote;
  };

  // Owned markers park after the RTO returns and releases the CC lock. A
  // bootstrap marker parks before any frames arm their timers.
  struct TimerGate {
    void park() {
      std::unique_lock lock(mutex);
      ++parks;
      changed.notify_all();
      changed.wait(lock, [this] { return open || permits >= parks; });
    }

    bool waitPending() {
      std::unique_lock lock(mutex);
      return changed.wait_for(
          lock, std::chrono::seconds(5), [this] { return parks > permits; });
    }

    void permit() {
      std::lock_guard lock(mutex);
      ++permits;
      changed.notify_all();
    }

    void release() {
      std::lock_guard lock(mutex);
      open = true;
      changed.notify_all();
    }

    std::thread::id timerThread;
    std::mutex mutex;
    std::condition_variable changed;
    size_t parks{0};
    size_t permits{0};
    bool open{false};
  };

  void SetUp() override {
    FLAGS_libsoftmetaroce_single_owner_tx = GetParam();
    FLAGS_libsoftmetaroce_rtos_before_repath = 2;
    FLAGS_libsoftmetaroce_min_rto_us = 1000;
    FLAGS_libsoftmetaroce_max_rto_us = 1000;
    FLAGS_libsoftmetaroce_slow_receiver = false;
    FLAGS_libsoftmetaroce_dont_fragment = false;
    QpTestBase::SetUp();
    auto identification = std::make_shared<TimerGate>();
    auto identified = std::make_shared<folly::Baton<>>();
    retxTimer.scheduleTimeout(
        std::chrono::microseconds(0),
        HighResTimer::Callback([identification, identified] {
          identification->timerThread = std::this_thread::get_id();
          identified->post();
        }));
    ASSERT_TRUE(identified->try_wait_for(std::chrono::seconds(5)))
        << "precondition: the public timer callback identifies the gated thread";
    timerThread = identification->timerThread;
    sender = std::make_unique<LimitedTestSender>(
        arbiter,
        [this](folly::EventBase* evb) {
          if (failNextSocketCreation) {
            failNextSocketCreation = false;
            ++socketCreationFailures;
            throw std::runtime_error("injected socket construction failure");
          }
          ++socketCreations;
          auto socket = std::make_unique<NiceMock<MockUDPSocket>>(evb);
          ON_CALL(*socket, bindImpl(_))
              .WillByDefault([this](const folly::SocketAddress& address) {
                boundLocals.push_back(address.getIPAddress());
              });
          ON_CALL(*socket, setDFAndTurnOffPMTU()).WillByDefault([this]() {
            ++dontFragmentSockets;
          });
          return std::make_pair(std::move(socket), std::unique_ptr<Modifier>{});
        },
        LimitedTestSender::kDefaultSendToPort,
        LimitedTestSender::kDisableSendLoop);
    sender->setLimitNumSockets(LimitedTestSender::kMaxSocketsNoLimit);
  }

  void resetQp() {
    if (gate) {
      gate->release();
    }
    testQp.reset();
    retxTimer.fenceCallbacks();
  }

  void TearDown() override {
    resetQp();
    QpTestBase::TearDown();
  }

  bool advanceTimeouts(size_t count) {
    for (size_t i = 0; i < count; ++i) {
      gate->permit();
      if (!gate->waitPending()) {
        return false;
      }
    }
    return true;
  }

  bool sendFrames(uint32_t frames, uint16_t numFlows = 1) {
    if (!postMessage(*testQp, frames * numFlows)) {
      return false;
    }
    for (uint32_t i = 0; i < frames; ++i) {
      for (uint16_t flowId = 0; flowId < numFlows; ++flowId) {
        auto packet = testQp->getTxFlowById(flowId)->getNextPacketToSend();
        if (!packet) {
          ADD_FAILURE() << "precondition: flow " << flowId
                        << " must send frame " << i << " before its RTO";
          return false;
        }
      }
    }
    return gate->waitPending();
  }

  std::vector<Pair> distinctPairs(size_t count = 2) const {
    std::vector<Pair> pairs;
    pairs.reserve(count);
    for (uint16_t i = 0; i < count; ++i) {
      pairs.push_back({i, locals[i], i, remotes[i]});
    }
    return pairs;
  }

  std::unique_ptr<Qp> makeQp(
      const std::vector<Pair>& pairs,
      uint32_t qpNum = 30,
      uint32_t numFlows = 1) {
    auto result = std::make_unique<Qp>(
        qpNum, retxTimer, arbiter, executor, mrs, &cq, &otherIbvQpStorage);
    result->setMtu(mtu);
    result->setRemoteQpNum(0);
    result->configureWatchdogInterval(std::chrono::hours(1));
    gate = std::make_shared<TimerGate>();
    gate->timerThread = timerThread;
    auto cc = std::make_unique<NiceMock<MockCongestionController>>();
    congestionController = cc.get();
    ON_CALL(*cc, getAvailableWindowSize(_))
        .WillByDefault([state = gate, timer = &retxTimer](uint16_t) {
          if (std::this_thread::get_id() != state->timerThread) {
            return uint16_t{100};
          }
          // The wheel queues a zero-duration marker without invoking it inline.
          // The outer RTO returns before this marker can park the timer thread.
          timer->scheduleTimeout(
              std::chrono::microseconds(0),
              HighResTimer::Callback([state] { state->park(); }));
          return uint16_t{0};
        });
    result->setCongestionController(std::move(cc));
    const auto entry = makeUdpEntry();
    for (const auto& pair : pairs) {
      result->addPortPair(
          pair.localId, pair.local, entry, pair.remoteId, pair.remote);
    }
    result->setupFlows(numFlows, 0, *sender);
    retxTimer.scheduleTimeout(
        std::chrono::microseconds(0),
        HighResTimer::Callback([state = gate] { state->park(); }));
    const bool bootstrapped = gate->waitPending();
    EXPECT_TRUE(bootstrapped)
        << "precondition: the bootstrap marker parks before any frame arms an RTO";
    if (!bootstrapped) {
      gate->release();
    }
    return result;
  }

  bool postMessage(Qp& target, uint32_t frames) {
    const int pendingBeforePost = static_cast<int>(target.getNumPendingWqes());
    auto wqe = std::make_unique<SendWqe>(
        23, oneSge(payload.data(), frames * mtu), mtu);
    return target.postWqe(kMetaRoceInitialTag, std::move(wqe)) &&
        processWqes(&target, pendingBeforePost + 1, /*numRWqes=*/0);
  }

  auto route(const TxFlow& flow) const {
    return std::make_tuple(
        sender->getAddressFromSocketId(flow.getSocketId()),
        flow.getRemoteAddr(),
        flow.getSocketId());
  }

  void expectPacketRoute(
      const EgressPacket& packet,
      const TxFlow& flow,
      const std::pair<folly::IPAddress, folly::IPAddress>& expectedEndpoints)
      const {
    EXPECT_EQ(
        std::make_pair(
            sender->getAddressFromSocketId(flow.getSocketId()),
            packet.remoteAddr),
        expectedEndpoints)
        << "retransmissions must use the selected configured endpoints";
    EXPECT_EQ(
        packet.socketToSendOn,
        sender->getSendSocket(flow.getSocketId(), EgressPacket::Kind::Data))
        << "retransmissions must use the source socket selected for the flow";
  }

  void expectRepeatedVisitPreservesRoute(TxFlow& flow) {
    const auto selectedRoute = route(flow);
    (void)flow.getNextPacketToSend();
    EXPECT_EQ(route(flow), selectedRoute)
        << "the sender must apply RTO repathing only once per observed timeout count";
  }

  AckHeader makePartialAck(AckKind ackKind) const {
    BitVector<AckHeader::kAckTrackerBits> sackBits;
    BitVector<AckHeader::kAckTrackerBits> rnrBits;
    if (ackKind == AckKind::Sack) {
      sackBits.setBit(2);
    } else if (ackKind == AckKind::Brnr) {
      rnrBits.setBit(2);
    }
    const auto ackStatus = ackKind == AckKind::Brnr ? AckStatus::BRNR
        : ackKind == AckKind::Sack ? AckStatus::ACK_OUT_OF_ORDER
                                   : AckStatus::ACK;
    auto ackBuilder =
        AckHeader::AckHeaderBuilder()
            .setTag(kMetaRoceInitialTag)
            .setCumulativeFsn(ackKind == AckKind::Cumulative ? 0 : UINT16_MAX)
            .setMaxRcvdFsn(ackKind == AckKind::Cumulative ? 0 : 2)
            .setAckStatus(ackStatus)
            .setCumulRespDeliveredMsn(0)
            .setFsnBitVector(sackBits)
            .setRnrBitVector(rnrBits)
            .setTimestamp(getNowNs() - kNsPerUs);
    if (ackKind == AckKind::Brnr) {
      ackBuilder.setRnrBackoffTimeExp(kBrnrBackoffTimeExp);
    }
    return std::move(ackBuilder).build();
  }

  void applyAck(Qp& target, const AckHeader& ack) {
    if (target.usesSingleOwnerRxRing()) {
      {
        const Qp::ReceiveLock receiveGuard(target.receiveLock());
        target.enqueueReceivedAck(0, ack, steadyNowNs(), receiveGuard);
      }
      target.applyHandedOffAcks();
    } else {
      auto inlineGuard = target.lockForInlineAckApply();
      target.getTxFlowById(0)->processAckPacket(
          ack, simulatedProcessedAtNs(ack.getTimestamp()));
    }
  }

  gflags::FlagSaver flagSaver;
  std::thread::id timerThread;
  std::shared_ptr<TimerGate> gate;
  const std::array<folly::IPAddress, 4> locals{
      folly::IPAddress("fc00::1"),
      folly::IPAddress("fc00::2"),
      folly::IPAddress("fc00::3"),
      folly::IPAddress("fc00::4")};
  const std::array<folly::IPAddress, 4> remotes{
      folly::IPAddress("fc00::101"),
      folly::IPAddress("fc00::102"),
      folly::IPAddress("fc00::103"),
      folly::IPAddress("fc00::104")};
  // QP teardown reaches its WQEs and Sender, including the captured counter.
  std::vector<char> payload = std::vector<char>(4096 * 16);
  size_t socketCreations{0};
  size_t dontFragmentSockets{0};
  size_t socketCreationFailures{0};
  bool failNextSocketCreation{false};
  std::vector<folly::IPAddress> boundLocals;
  std::unique_ptr<LimitedTestSender> sender;
  std::unique_ptr<Qp> testQp;
  // Owned by testQp.
  NiceMock<MockCongestionController>* congestionController{nullptr};
};

TEST_P(RtoRepathTest, EntropyAppliesOncePerObservedTimeoutCount) {
  testQp = makeQp(distinctPairs(1));
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: an outstanding frame arms the entropy recovery timer";
  const auto original = route(*flow);
  const auto configuredEndpoints = std::make_pair(locals[0], remotes[0]);

  ASSERT_TRUE(advanceTimeouts(1))
      << "the below-threshold callback must return before the sender visits";
  auto belowThreshold = flow->getNextPacketToSend();
  ASSERT_TRUE(belowThreshold)
      << "the sender must retransmit outstanding data below the entropy threshold";
  EXPECT_EQ(route(*flow), original)
      << "a below-threshold sender visit must preserve the route and source entropy";

  ASSERT_TRUE(advanceTimeouts(1))
      << "the threshold callback must return before observing timer-owned work";
  EXPECT_EQ(route(*flow), original)
      << "the timer must leave threshold entropy selection to the sender";
  auto thresholdPacket = flow->getNextPacketToSend();
  ASSERT_TRUE(thresholdPacket)
      << "the threshold sender visit must construct a retransmission";
  EXPECT_NE(flow->getSocketId(), std::get<2>(original))
      << "the threshold sender visit must vary UDP source-port entropy";
  expectPacketRoute(*thresholdPacket, *flow, configuredEndpoints);
  const auto thresholdRoute = route(*flow);
  expectRepeatedVisitPreservesRoute(*flow);

  ASSERT_TRUE(advanceTimeouts(3))
      << "coalesced callbacks must return before the sender consumes their count";
  EXPECT_EQ(route(*flow), thresholdRoute)
      << "coalesced timer callbacks must preserve the sender-owned route";
  auto coalescedPacket = flow->getNextPacketToSend();
  ASSERT_TRUE(coalescedPacket)
      << "the sender must retransmit outstanding data after coalesced callbacks";
  EXPECT_NE(flow->getSocketId(), std::get<2>(thresholdRoute))
      << "a newly observed coalesced timeout count must vary source-port entropy";
  expectPacketRoute(*coalescedPacket, *flow, configuredEndpoints);
  expectRepeatedVisitPreservesRoute(*flow);
}

TEST_P(RtoRepathTest, EntropyAcquisitionFailureRetriesOnlyAfterNewTimeout) {
  testQp = makeQp(distinctPairs(1));
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_EQ(testQp->usesSingleOwnerRxRing(), GetParam())
      << "precondition: the QP uses the requested ACK application mode";
  ASSERT_TRUE(postMessage(*testQp, 1))
      << "precondition: an outstanding frame is needed to drive entropy recovery";
  ASSERT_TRUE(testQp->getNextPacketToSend())
      << "precondition: the frame must be sent before it can time out";
  ASSERT_TRUE(gate->waitPending())
      << "precondition: the timer must park before advancing the timeout count";
  const auto original = route(*flow);
  const auto configuredEndpoints = std::make_pair(locals[0], remotes[0]);
  const auto creationsBefore = socketCreations;
  failNextSocketCreation = true;

  ASSERT_TRUE(advanceTimeouts(2))
      << "entropy acquisition must follow complete threshold timer callbacks";
  std::unique_ptr<EgressPacket> retransmission;
  ASSERT_NO_THROW(retransmission = testQp->getNextPacketToSend())
      << "entropy acquisition failure must not escape the sender visit";
  ASSERT_TRUE(retransmission)
      << "entropy acquisition failure must not suppress outstanding retransmissions";
  EXPECT_EQ(socketCreationFailures, 1u)
      << "the retransmission must survive an actual socket construction exception";
  EXPECT_EQ(socketCreations, creationsBefore)
      << "the failed acquisition must not retry construction within the same visit";
  EXPECT_EQ(route(*flow), original)
      << "the failed acquisition must retain the complete usable old route";
  EXPECT_EQ(retransmission->rxmitType, EgressPacket::RxmitType::Rto)
      << "socket acquisition failure must preserve timer-driven retransmission";
  expectPacketRoute(*retransmission, *flow, configuredEndpoints);

  for (int visit = 0; visit < 3; ++visit) {
    (void)testQp->getNextPacketToSend();
  }
  EXPECT_EQ(socketCreations, creationsBefore)
      << "repeated visits must not retry acquisition for a consumed timeout count";
  EXPECT_EQ(route(*flow), original)
      << "repeated visits must preserve the old route until another timeout";

  ASSERT_TRUE(advanceTimeouts(1))
      << "a new timer callback must permit another entropy acquisition attempt";
  auto renewedPacket = testQp->getNextPacketToSend();
  ASSERT_TRUE(renewedPacket)
      << "a new timeout must retransmit the frame after the acquisition failure";
  EXPECT_GT(socketCreations, creationsBefore)
      << "a new timeout must permit construction after the one-shot failure";
  EXPECT_NE(flow->getSocketId(), std::get<2>(original))
      << "a successful acquisition after a new timeout must vary source entropy";
  expectPacketRoute(*renewedPacket, *flow, configuredEndpoints);
}

TEST_P(RtoRepathTest, AcceptedAcksResetEntropyConsumption) {
  for (const auto ackKind :
       {AckKind::Cumulative, AckKind::Sack, AckKind::Brnr}) {
    SCOPED_TRACE(static_cast<int>(ackKind));
    resetQp();
    testQp = makeQp(distinctPairs(1));
    auto* flow = testQp->getTxFlowById(0);
    ASSERT_NE(flow, nullptr);
    ASSERT_EQ(testQp->usesSingleOwnerRxRing(), GetParam())
        << "precondition: ACKs use the requested owner or inline application mode";
    ASSERT_TRUE(sendFrames(4))
        << "precondition: each ACK needs sent frames and must leave data unacked";
    ASSERT_EQ(testQp->getHrnrState(), HrnrState::NORMAL_TX)
        << "precondition: ACK application must not synchronously cancel HRNR timers";
    const auto originalSocket = flow->getSocketId();
    const auto configuredEndpoints = std::make_pair(locals[0], remotes[0]);
    ASSERT_TRUE(advanceTimeouts(3))
        << "the first entropy selection must follow three complete timer callbacks";
    auto entropyPacket = flow->getNextPacketToSend();
    ASSERT_TRUE(entropyPacket)
        << "the sender must expose the consumed timeout count on a retransmission";
    ASSERT_NE(flow->getSocketId(), originalSocket)
        << "precondition: the ACK follows a consumed count that selected new entropy";
    const auto entropyRoute = route(*flow);
    expectPacketRoute(*entropyPacket, *flow, configuredEndpoints);

    const auto ack = makePartialAck(ackKind);
    applyAck(*testQp, ack);
    EXPECT_EQ(route(*flow), entropyRoute)
        << "an accepted ACK must retain the route while resetting timeout consumption";
    ASSERT_TRUE(flow->hasUnackedData())
        << "precondition: accepted ACKs leave frames to drive a new timeout run";

    ASSERT_TRUE(advanceTimeouts(3))
        << "three new callbacks must repeat the consumed count without a sender visit";
    EXPECT_EQ(route(*flow), entropyRoute)
        << "timer callbacks after an ACK must leave entropy selection to the sender";
    auto renewedPacket = flow->getNextPacketToSend();
    ASSERT_TRUE(renewedPacket)
        << "the sender must retransmit the frames left unacked after the ACK";
    EXPECT_NE(flow->getSocketId(), std::get<2>(entropyRoute))
        << "an accepted ACK must allow a repeated timeout count to select entropy again";
    expectPacketRoute(*renewedPacket, *flow, configuredEndpoints);
  }
}

TEST_P(RtoRepathTest, DontFragmentCoversEntropySockets) {
  FLAGS_libsoftmetaroce_dont_fragment = true;
  testQp = makeQp(distinctPairs(1));
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: an outstanding frame arms the entropy recovery timer";
  EXPECT_EQ(dontFragmentSockets, socketCreations)
      << "every initial data and ack socket must drop oversize packets rather "
         "than fragment them";
  const auto creationsBefore = socketCreations;

  ASSERT_TRUE(advanceTimeouts(2))
      << "precondition: the threshold timeouts must complete before the "
         "sender visits";
  ASSERT_TRUE(flow->getNextPacketToSend())
      << "precondition: the threshold sender visit retransmits the frame";
  ASSERT_GT(socketCreations, creationsBefore)
      << "precondition: the threshold visit creates an entropy socket";

  EXPECT_EQ(dontFragmentSockets, socketCreations)
      << "a socket created by a repath must drop oversize packets like the "
         "initial sockets, or the sender fragments again after its first "
         "repath";
}

TEST_P(RtoRepathTest, DontFragmentOffLeavesSocketsUntouched) {
  testQp = makeQp(distinctPairs(1));
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: sending a frame creates the initial sockets";
  ASSERT_GT(socketCreations, 0u)
      << "precondition: the sender created at least one socket";

  EXPECT_EQ(dontFragmentSockets, 0u)
      << "the flag defaults off, so sockets keep the host's path MTU "
         "discovery";
}

TEST_P(RtoRepathTest, DisabledAndOversizedThresholdPreserveRoute) {
  for (const uint32_t threshold : {0u, std::numeric_limits<uint32_t>::max()}) {
    SCOPED_TRACE(threshold);
    resetQp();
    FLAGS_libsoftmetaroce_rtos_before_repath = threshold;
    testQp = makeQp(distinctPairs());
    auto* flow = testQp->getTxFlowById(0);
    ASSERT_NE(flow, nullptr);
    ASSERT_TRUE(sendFrames(1))
        << "precondition: an unacked frame keeps genuine timeouts armed";
    const auto original = route(*flow);
    const auto creationsBefore = socketCreations;
    for (int i = 0; i < 5; ++i) {
      ASSERT_TRUE(advanceTimeouts(1))
          << "route preservation must be observed after each real timeout";
      ASSERT_TRUE(flow->getNextPacketToSend())
          << "disabled or oversized thresholds must still retransmit data";
      EXPECT_EQ(route(*flow), original)
          << "disabled or unreachable thresholds must preserve routing after "
          << i + 1 << " timeouts";
    }
    EXPECT_EQ(socketCreations, creationsBefore)
        << "disabled or oversized thresholds must not allocate entropy sockets";
  }
}

TEST_P(RtoRepathTest, DisabledFlowDoesNotApplyRtoRepath) {
  testQp = makeQp(distinctPairs());
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: a sent frame keeps timeouts armed after disabling the flow";
  flow->stopSending();
  const auto original = route(*flow);
  const auto creationsBefore = socketCreations;

  ASSERT_TRUE(advanceTimeouts(3))
      << "the disabled flow must receive actual post-threshold timeouts";
  EXPECT_EQ(flow->getNextPacketToSend(), nullptr)
      << "a disabled flow must not emit packets during RTO recovery";
  EXPECT_EQ(route(*flow), original)
      << "a disabled flow must not apply pending routing changes";
  EXPECT_EQ(socketCreations, creationsBefore)
      << "a disabled flow must not acquire recovery sockets";
}

TEST_P(RtoRepathTest, SinglePairPreservesEndpoints) {
  testQp = makeQp(distinctPairs(1));
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: an outstanding frame is needed to drive RTO recovery";
  const auto originalSocket = flow->getSocketId();
  for (const uint16_t count : {1, 2, 3}) {
    ASSERT_TRUE(advanceTimeouts(1))
        << "each real timeout must finish before retransmission";
    ASSERT_TRUE(flow->getNextPacketToSend())
        << "an unanswered frame must keep retransmitting on its configured pair";
    EXPECT_EQ(flow->getRemoteAddr(), remotes[0])
        << "a pinned flow must retain its only configured destination";
    EXPECT_EQ(sender->getAddressFromSocketId(flow->getSocketId()), locals[0])
        << "a pinned flow may vary UDP entropy but must retain its local address";
    if (count == 2) {
      EXPECT_NE(flow->getSocketId(), originalSocket)
          << "a single configured pair still permits source-port entropy changes";
    }
  }
}

TEST_P(RtoRepathTest, TimeoutPublishesWorkOnlyWithOutstandingFrames) {
  testQp = makeQp(distinctPairs());
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  const auto original = route(*flow);
  const auto creationsBefore = socketCreations;
  for (int i = 0; i < 3; ++i) {
    flow->restartRetransmissionTimerForTest();
    ASSERT_TRUE(advanceTimeouts(1))
        << "the owned marker must park after the explicitly armed idle callback returns";
    EXPECT_EQ(flow->getNumPendingRetxPackets(), 0u)
        << "idle callbacks must not publish retransmission work";
  }
  EXPECT_EQ(route(*flow), original)
      << "idle timer callbacks must preserve the route for future work";
  EXPECT_EQ(socketCreations, creationsBefore)
      << "a timer callback must leave socket acquisition to the owner";
  ASSERT_TRUE(postMessage(*testQp, 1))
      << "precondition: new work must become sendable after the idle callbacks";
  auto first = flow->getNextPacketToSend();
  ASSERT_TRUE(first)
      << "idle callbacks must not prevent the next message from being sent";
  EXPECT_EQ(route(*flow), original)
      << "new work must not inherit a repath from idle timeout callbacks";
  EXPECT_EQ(
      first->socketToSendOn,
      sender->getSendSocket(std::get<2>(original), EgressPacket::Kind::Data))
      << "the first new packet must use the original source socket";

  ASSERT_TRUE(gate->waitPending())
      << "the first actual send must autoarm a gated RTO callback";
  ASSERT_TRUE(advanceTimeouts(1))
      << "the first outstanding callback must return before the owner visits";
  auto belowThreshold = flow->getNextPacketToSend();
  ASSERT_TRUE(belowThreshold)
      << "the first outstanding callback must publish a retransmission";
  EXPECT_EQ(route(*flow), original)
      << "idle callbacks must not consume the next work's RTO allowance";
  ASSERT_TRUE(advanceTimeouts(1))
      << "the second outstanding callback must return before the owner visits";
  ASSERT_GT(flow->getNumPendingRetxPackets(), 0u)
      << "the timer must make outstanding data ready for retransmission";
  EXPECT_EQ(route(*flow), original)
      << "positive RTO callbacks must queue work while retaining the owner-held route";
  EXPECT_EQ(socketCreations, creationsBefore)
      << "positive timer callbacks must not allocate source-port entropy sockets";
  auto retransmission = flow->getNextPacketToSend();
  ASSERT_TRUE(retransmission)
      << "the owner must send the timer's queued retransmission";
  EXPECT_EQ(retransmission->rxmitType, EgressPacket::RxmitType::Rto)
      << "timer-to-owner handoff must preserve the retransmission's RTO classification";
  EXPECT_NE(flow->getSocketId(), std::get<2>(original))
      << "the owner must apply the published threshold before assembling the packet";
  EXPECT_EQ(retransmission->remoteAddr, std::get<1>(original))
      << "the first threshold crossing must retransmit to the original destination";
  EXPECT_EQ(
      retransmission->socketToSendOn,
      sender->getSendSocket(flow->getSocketId(), EgressPacket::Kind::Data))
      << "the retransmission must use the owner-selected entropy socket";
}

TEST_P(RtoRepathTest, EntropyThenPairMovesOnEachTimeout) {
  testQp = makeQp(distinctPairs());
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(8))
      << "precondition: actual frames arm the timer before owner observations";
  const auto original = route(*flow);
  const auto originalRemote = flow->getRemoteAddr();
  const size_t originalPair = originalRemote == remotes[0] ? 0 : 1;
  const size_t alternatePair = 1 - originalPair;

  ASSERT_TRUE(advanceTimeouts(1))
      << "the first callback must return before the owner visits";
  auto beforeThreshold = flow->getNextPacketToSend();
  ASSERT_TRUE(beforeThreshold)
      << "the flow must emit the work used to observe its route";
  EXPECT_EQ(route(*flow), original)
      << "RTOs below the threshold must leave both endpoints and entropy intact";

  ASSERT_TRUE(advanceTimeouts(1))
      << "the threshold callback must return before the owner visits";
  auto entropyPacket = flow->getNextPacketToSend();
  ASSERT_TRUE(entropyPacket)
      << "the threshold visit must emit a packet with its selected entropy";
  EXPECT_NE(flow->getSocketId(), std::get<2>(original))
      << "the first threshold crossing must vary UDP source-port entropy";
  expectPacketRoute(
      *entropyPacket,
      *flow,
      std::make_pair(locals[originalPair], remotes[originalPair]));
  const auto afterEntropyCreations = socketCreations;
  expectRepeatedVisitPreservesRoute(*flow);
  EXPECT_EQ(socketCreations, afterEntropyCreations)
      << "a repeated snapshot must not acquire another socket";

  ASSERT_TRUE(advanceTimeouts(1))
      << "the post-threshold callback must return before the owner visits";
  auto pairPacket = flow->getNextPacketToSend();
  ASSERT_TRUE(pairPacket)
      << "the post-threshold visit must expose the moved route on a packet";
  expectPacketRoute(
      *pairPacket,
      *flow,
      std::make_pair(locals[alternatePair], remotes[alternatePair]));
  expectRepeatedVisitPreservesRoute(*flow);

  for (const size_t nextPair : {originalPair, alternatePair, originalPair}) {
    SCOPED_TRACE(nextPair);
    ASSERT_TRUE(advanceTimeouts(1))
        << "each later RTO must permit another configured pair move";
    auto laterPacket = flow->getNextPacketToSend();
    ASSERT_TRUE(laterPacket)
        << "continued recovery must retransmit data on the next selected pair";
    EXPECT_EQ(
        std::make_pair(
            sender->getAddressFromSocketId(flow->getSocketId()),
            laterPacket->remoteAddr),
        std::make_pair(locals[nextPair], remotes[nextPair]))
        << "unanswered RTOs must keep moving the complete configured pair";
    expectRepeatedVisitPreservesRoute(*flow);
  }
}

TEST_P(RtoRepathTest, CoalescedTimeoutsApplyOneEntropyThenPair) {
  testQp = makeQp(distinctPairs());
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: an actual frame arms the timer before owner observations";
  const auto original = route(*flow);
  const size_t originalPair = flow->getRemoteAddr() == remotes[0] ? 0 : 1;
  const auto creationsBefore = socketCreations;
  boundLocals.clear();

  ASSERT_TRUE(advanceTimeouts(7))
      << "coalesced callbacks must return before the owner consumes their work";
  (void)flow->getNextPacketToSend();
  EXPECT_EQ(flow->getRemoteAddr(), remotes[1 - originalPair])
      << "an owner that coalesces RTOs must move the configured pair immediately";
  EXPECT_EQ(
      sender->getAddressFromSocketId(flow->getSocketId()),
      locals[1 - originalPair])
      << "coalescing must preserve a configured source/destination pair";
  EXPECT_EQ(socketCreations - creationsBefore, 4u)
      << "the owner must acquire one entropy socket and one new-local socket, "
         "each with data and ACK traffic classes";
  const std::vector<folly::IPAddress> expectedBindings{
      locals[originalPair],
      locals[originalPair],
      locals[1 - originalPair],
      locals[1 - originalPair]};
  EXPECT_EQ(boundLocals, expectedBindings)
      << "a coalesced visit must vary entropy on the old local address before "
         "acquiring the alternate pair's socket";
  const auto moved = route(*flow);
  expectRepeatedVisitPreservesRoute(*flow);
  EXPECT_NE(moved, original)
      << "coalesced RTOs must produce an observable route change";
}

TEST_P(RtoRepathTest, SameLocalMovePreservesEntropySocket) {
  testQp =
      makeQp({{0, locals[0], 0, remotes[0]}, {0, locals[0], 1, remotes[1]}});
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: actual data arms the same-local flow's timer";
  const auto originalSocket = flow->getSocketId();
  const auto originalRemote = flow->getRemoteAddr();
  ASSERT_TRUE(advanceTimeouts(2))
      << "the threshold must be reached by genuine callbacks";
  (void)flow->getNextPacketToSend();
  ASSERT_NE(flow->getSocketId(), originalSocket)
      << "precondition: the local address has two sockets to alternate entropy";
  const auto creationsAfterEntropy = socketCreations;

  ASSERT_TRUE(advanceTimeouts(1))
      << "the post-threshold callback must finish before same-local selection";
  (void)flow->getNextPacketToSend();
  EXPECT_NE(flow->getRemoteAddr(), originalRemote)
      << "sharing a local endpoint must not prevent a configured pair move";
  EXPECT_EQ(flow->getSocketId(), originalSocket)
      << "the same-local move must retain the socket selected by entropy rotation";
  EXPECT_EQ(socketCreations, creationsAfterEntropy)
      << "a same-local move must not perform a new-local socket acquisition";
  const auto movedRemote = flow->getRemoteAddr();
  ASSERT_TRUE(advanceTimeouts(1))
      << "a later RTO must permit another same-local pair move";
  (void)flow->getNextPacketToSend();
  EXPECT_EQ(flow->getRemoteAddr(), originalRemote)
      << "same-local recovery must continue moving between configured destinations";
  EXPECT_NE(flow->getRemoteAddr(), movedRemote)
      << "a successful pair move must not stop recovery on later RTOs";
}

TEST_P(RtoRepathTest, RepeatedTimeoutsVisitEveryConfiguredPair) {
  testQp = makeQp(
      {{0, locals[0], 0, remotes[0]},
       {1, locals[1], 1, remotes[1]},
       {0, locals[0], 2, remotes[2]},
       {2, locals[2], 3, remotes[3]}},
      8);
  constexpr size_t kNumPairs = 4;
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: an actual frame arms the configured-pair recovery timer";
  const auto original = route(*flow);
  const auto initialEndpoints = std::make_pair(locals[0], remotes[0]);
  ASSERT_EQ(
      std::make_pair(std::get<0>(original), std::get<1>(original)),
      initialEndpoints)
      << "precondition: the flow starts on pair zero";

  ASSERT_TRUE(advanceTimeouts(2))
      << "the entropy threshold must follow two complete timer callbacks";
  EXPECT_EQ(route(*flow), original)
      << "the timer must leave threshold entropy selection to the sender";
  auto entropyOnly = flow->getNextPacketToSend();
  ASSERT_TRUE(entropyOnly)
      << "the threshold sender visit must retransmit the outstanding frame";
  EXPECT_NE(flow->getSocketId(), std::get<2>(original))
      << "the first threshold crossing must vary UDP source-port entropy";
  expectPacketRoute(*entropyOnly, *flow, initialEndpoints);
  expectRepeatedVisitPreservesRoute(*flow);

  std::vector<std::pair<folly::IPAddress, folly::IPAddress>> visited{
      initialEndpoints};
  for (size_t priorMoves = 0; priorMoves < 2 * kNumPairs; ++priorMoves) {
    SCOPED_TRACE(priorMoves);
    const auto oldRoute = route(*flow);
    ASSERT_TRUE(advanceTimeouts(1))
        << "each configured-pair move must follow a complete timer callback";
    EXPECT_EQ(route(*flow), oldRoute)
        << "timer callbacks must leave configured-pair selection to the sender";
    auto packet = flow->getNextPacketToSend();
    ASSERT_TRUE(packet)
        << "continued recovery must retransmit on every configured pair";
    const auto endpoints = std::make_pair(
        sender->getAddressFromSocketId(flow->getSocketId()),
        packet->remoteAddr);
    expectPacketRoute(*packet, *flow, endpoints);
    EXPECT_NE(endpoints, visited.back())
        << "an unanswered RTO past the threshold must move the flow off the "
           "pair that is not answering";
    visited.push_back(endpoints);
    expectRepeatedVisitPreservesRoute(*flow);
  }
  for (size_t first = 0; first + kNumPairs <= visited.size(); ++first) {
    const std::set<std::pair<folly::IPAddress, folly::IPAddress>> window(
        visited.begin() + first, visited.begin() + first + kNumPairs);
    EXPECT_EQ(window.size(), kNumPairs)
        << "moves starting at " << first << " must try every configured pair "
        << "before returning to one, or a working pair can go untried";
  }
}

TEST(FailoverPairTest, AFlowTriesEveryPairBeforeRepeatingOne) {
  for (uint32_t numPairs = 2; numPairs <= 8; ++numPairs) {
    for (uint32_t firstChoice = 0; firstChoice < 8; ++firstChoice) {
      for (uint16_t original = 0; original < numPairs; ++original) {
        SCOPED_TRACE(
            fmt::format(
                "{} pairs, first choice {}, from pair {}",
                numPairs,
                firstChoice,
                original));
        std::vector<uint16_t> visited{original};
        for (uint32_t priorMoves = 0; priorMoves < 3 * numPairs; ++priorMoves) {
          const uint16_t next = TxFlow::selectFailoverPair(
              original, visited.back(), priorMoves, numPairs, firstChoice);
          EXPECT_NE(next, visited.back())
              << "a move must leave the pair that is not answering";
          visited.push_back(next);
        }
        for (size_t first = 0; first + numPairs <= visited.size(); ++first) {
          const std::set<uint16_t> window(
              visited.begin() + first, visited.begin() + first + numPairs);
          EXPECT_EQ(window.size(), numPairs)
              << "moves starting at " << first << " must try every pair "
              << "before returning to one";
        }
      }
    }
  }
}

TEST(FailoverPairTest, FlowsLeavingOnePairFromSeveralQpsSpread) {
  for (uint32_t numPairs = 3; numPairs <= 8; ++numPairs) {
    for (uint16_t pair = 0; pair < numPairs; ++pair) {
      // A QP whose pair rotation is base starts its flow (pair - base) on
      // pair, and chooses with base plus that flow's index divided by the
      // pair count, which is base here.
      std::set<uint16_t> destinations;
      for (uint32_t base = 0; base < numPairs; ++base) {
        destinations.insert(
            TxFlow::selectFailoverPair(pair, pair, 0, numPairs, base));
      }
      EXPECT_GT(destinations.size(), 1)
          << numPairs << " pairs: flows leaving pair " << pair
          << " from several QPs must not all fail over to one pair, which "
             "would carry their load on top of its own";
    }
  }
}

TEST(FailoverPairTest, FlowsLeavingOnePairCanReachEveryOtherPair) {
  for (uint32_t numPairs = 2; numPairs <= 8; ++numPairs) {
    for (uint16_t pair = 0; pair < numPairs; ++pair) {
      std::set<uint16_t> destinations;
      for (uint32_t firstChoice = 0; firstChoice < numPairs; ++firstChoice) {
        destinations.insert(
            TxFlow::selectFailoverPair(pair, pair, 0, numPairs, firstChoice));
      }
      EXPECT_EQ(destinations.size(), numPairs - 1)
          << numPairs << " pairs: traffic leaving pair " << pair
          << " must be able to reach every other pair, or the pairs it never "
             "reaches carry none of the failed pair's load";
    }
  }
}

TEST(FailoverPairTest, FlowsOfOneQpSharingAPairSpread) {
  for (uint32_t numPairs = 3; numPairs <= 8; ++numPairs) {
    for (uint32_t base = 0; base < numPairs; ++base) {
      for (uint32_t flowId = 0; flowId < numPairs; ++flowId) {
        // Flows flowId and flowId + numPairs start on the same pair, and
        // their first choices differ by one.
        const auto pair = static_cast<uint16_t>((base + flowId) % numPairs);
        EXPECT_NE(
            TxFlow::selectFailoverPair(pair, pair, 0, numPairs, base),
            TxFlow::selectFailoverPair(pair, pair, 0, numPairs, base + 1))
            << numPairs << " pairs, rotation " << base << ": flows " << flowId
            << " and " << flowId + numPairs << " share pair " << pair
            << " and must not fail over to the same pair";
      }
    }
  }
}

TEST_P(RtoRepathTest, SocketCapacityFailureRetriesOnlyAfterNewTimeout) {
  sender->setLimitNumSockets(1);
  testQp = makeQp(distinctPairs());
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: actual data arms the capacity-limited flow's timer";
  const auto original = route(*flow);
  const size_t originalPair = flow->getRemoteAddr() == remotes[0] ? 0 : 1;
  const auto creationsBefore = socketCreations;

  ASSERT_TRUE(advanceTimeouts(3))
      << "socket recovery must follow actual post-threshold callbacks";
  EXPECT_NO_THROW((void)flow->getNextPacketToSend())
      << "a missing new-local socket at capacity must not escape the send path";
  EXPECT_EQ(route(*flow), original)
      << "socket acquisition failure must retain the complete usable old route";
  EXPECT_EQ(socketCreations, creationsBefore)
      << "the full Sender must not create a socket during failed pair acquisition";

  sender->setLimitNumSockets(LimitedTestSender::kMaxSocketsNoLimit);
  (void)flow->getNextPacketToSend();
  EXPECT_EQ(route(*flow), original)
      << "raising capacity must not retry an already consumed timeout snapshot";
  EXPECT_EQ(socketCreations, creationsBefore)
      << "the same failed snapshot must not retry entropy after capacity changes";

  ASSERT_TRUE(advanceTimeouts(1))
      << "a new actual timeout must permit the capacity retry";
  (void)flow->getNextPacketToSend();
  EXPECT_EQ(flow->getRemoteAddr(), remotes[1 - originalPair])
      << "a later RTO must retry a pair move that never succeeded";
  EXPECT_EQ(
      sender->getAddressFromSocketId(flow->getSocketId()),
      locals[1 - originalPair])
      << "a successful retry must acquire the destination pair's local socket";
}

TEST_P(RtoRepathTest, AcceptedAcksResetTimeoutConsumption) {
  for (const auto ackKind :
       {AckKind::Cumulative, AckKind::Sack, AckKind::Brnr}) {
    SCOPED_TRACE(static_cast<int>(ackKind));
    resetQp();
    testQp = makeQp(distinctPairs());
    auto* flow = testQp->getTxFlowById(0);
    ASSERT_NE(flow, nullptr);
    ASSERT_EQ(testQp->usesSingleOwnerRxRing(), GetParam())
        << "precondition: ACKs use the requested owner or inline application mode";
    ASSERT_TRUE(sendFrames(4))
        << "precondition: ACKs need sent frames and must leave other frames unacked";
    ASSERT_EQ(testQp->getHrnrState(), HrnrState::NORMAL_TX)
        << "precondition: ACK application must not synchronously cancel HRNR timers";
    const auto originalRemote = flow->getRemoteAddr();
    ASSERT_TRUE(advanceTimeouts(3))
        << "the first pair move must follow three complete timer callbacks";
    (void)flow->getNextPacketToSend();
    ASSERT_NE(flow->getRemoteAddr(), originalRemote)
        << "precondition: an ACK must follow a consumed post-threshold timeout";
    const auto movedRemote = flow->getRemoteAddr();

    const auto ack = makePartialAck(ackKind);
    applyAck(*testQp, ack);
    EXPECT_EQ(flow->getRemoteAddr(), movedRemote)
        << "an accepted ACK must reset the timeout count while retaining the selected pair";

    // The next visit observes the same count as before the ACK, so resetting
    // timeout consumption is necessary to apply the new RTOs.
    ASSERT_TRUE(flow->hasUnackedData())
        << "precondition: accepted ACKs leave data to drive the next RTO run";
    ASSERT_TRUE(advanceTimeouts(3))
        << "the reset timeout count must advance through three new callbacks";
    (void)flow->getNextPacketToSend();
    EXPECT_EQ(flow->getRemoteAddr(), originalRemote)
        << "accepted ACKs must allow a repeated timeout count to move the pair again";
  }
}

TEST_P(RtoRepathTest, RedundantAckDoesNotRestartThresholdWait) {
  testQp = makeQp(distinctPairs());
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(4))
      << "precondition: a redundant ACK requires a sent frame and leaves others unacked";
  ASSERT_EQ(testQp->getHrnrState(), HrnrState::NORMAL_TX)
      << "precondition: ACK application must not synchronously cancel HRNR timers";
  AckHeader advancing = AckHeader::AckHeaderBuilder()
                            .setCumulativeFsn(0)
                            .setMaxRcvdFsn(0)
                            .setAckStatus(AckStatus::ACK)
                            .setTimestamp(getNowNs() - kNsPerUs)
                            .build();
  applyAck(*testQp, advancing);
  ASSERT_TRUE(flow->hasUnackedData())
      << "precondition: the advancing ACK leaves frames to drive RTO recovery";
  const auto originalRemote = flow->getRemoteAddr();
  ASSERT_TRUE(advanceTimeouts(3))
      << "the pair move must follow three complete timer callbacks";
  auto pairPacket = flow->getNextPacketToSend();
  ASSERT_TRUE(pairPacket)
      << "the owner must retransmit a frame the advancing ACK left unacked";
  const auto* dataPacket =
      dynamic_cast<const DataPacket*>(pairPacket->packet.get());
  ASSERT_NE(dataPacket, nullptr);
  EXPECT_EQ(dataPacket->getDataHeader().getFsn(), 1)
      << "the advancing ACK must retire frame zero before redundant-ACK recovery";
  ASSERT_NE(flow->getRemoteAddr(), originalRemote)
      << "precondition: the redundant ACK follows a consumed successful pair move";
  const auto movedRemote = flow->getRemoteAddr();

  advancing.setTimestamp(getNowNs() - kNsPerUs);
  applyAck(*testQp, advancing);
  ASSERT_TRUE(advanceTimeouts(1))
      << "the next RTO after a redundant ACK must remain above the threshold";
  (void)flow->getNextPacketToSend();
  EXPECT_EQ(flow->getRemoteAddr(), originalRemote)
      << "a redundant ACK below sndUna must not delay the next configured pair move";
  EXPECT_NE(flow->getRemoteAddr(), movedRemote)
      << "recovery must continue searching after a redundant ACK";
}

TEST_P(RtoRepathTest, ApsRestoreSuppressedButDownFailoverRemainsActive) {
  testQp = makeQp(distinctPairs(), 8);
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: actual data arms the APS flow's timer";
  ASSERT_EQ(flow->getRemoteAddr(), remotes[0])
      << "precondition: pair 0 is the original pair used by the APS recovery check";
  testQp->updateRemoteActivePortSet(0x3);
  ASSERT_TRUE(advanceTimeouts(3))
      << "APS recovery must observe a pair move driven by actual timeouts";
  (void)flow->getNextPacketToSend();
  ASSERT_EQ(flow->getRemoteAddr(), remotes[1])
      << "RTO application must precede APS processing and survive original-port recovery";
  (void)flow->getNextPacketToSend();
  EXPECT_EQ(flow->getRemoteAddr(), remotes[1])
      << "APS recovery must not undo a successful RTO move on later owner visits";

  ASSERT_TRUE(advanceTimeouts(1))
      << "another RTO must continue searching despite advertised port availability";
  (void)flow->getNextPacketToSend();
  EXPECT_EQ(flow->getRemoteAddr(), remotes[0])
      << "continued RTO recovery must allow another configured pair move";
  ASSERT_TRUE(advanceTimeouts(1))
      << "further unanswered RTOs must keep searching";
  (void)flow->getNextPacketToSend();
  ASSERT_EQ(flow->getRemoteAddr(), remotes[1])
      << "APS restoration must not undo the next RTO-driven pair move";

  testQp->updateRemoteActivePortSet(0x1);
  (void)flow->getNextPacketToSend();
  EXPECT_EQ(flow->getRemoteAddr(), remotes[0])
      << "APS must still move a flow off a down port during RTO recovery";
}

TEST_P(RtoRepathTest, RepathedRetransmissionsChargeEachFrameOnce) {
  constexpr uint16_t kFrames = 3;
  testQp = makeQp(distinctPairs(1));
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  // The first timeout's retransmissions charge each frame once. The second
  // timeout reaches the repath threshold and resends the same frames on a new
  // path, which charges none of them again.
  EXPECT_CALL(
      *congestionController,
      onPacketLoss(
          0,
          CongestionController::LossEvent{
              .numLostPackets = kFrames,
              .lossType = CongestionController::LossEvent::LossType::RTO}))
      .Times(1);
  ASSERT_TRUE(sendFrames(kFrames))
      << "precondition: outstanding frames arm the retransmission timer";
  const auto originalSocket = flow->getSocketId();

  for (int timeout = 0; timeout < 2; ++timeout) {
    ASSERT_TRUE(advanceTimeouts(1))
        << "the timeout must return before the sender visits";
    while (flow->getNumPendingRetxPackets() > 0) {
      ASSERT_TRUE(flow->getNextPacketToSend())
          << "precondition: the sender sends each retransmission the timeout "
             "queued";
    }
  }
  EXPECT_NE(flow->getSocketId(), originalSocket)
      << "the second timeout's retransmissions must take a new path, or the "
         "repath is not what this case covers";
}

TEST_P(RtoRepathTest, RtoFailoverReusesBoundChannelWhenNewSocketCreationFails) {
  testQp = makeQp(distinctPairs(2), /*qpNum=*/8, /*numFlows=*/2);
  auto* const flow0 = testQp->getTxFlowById(0);
  auto* const flow1 = testQp->getTxFlowById(1);
  ASSERT_NE(flow0, nullptr);
  ASSERT_NE(flow1, nullptr);
  ASSERT_EQ(flow0->getRemoteAddr(), remotes[0])
      << "precondition: flow 0 starts on pair 0";
  ASSERT_EQ(flow1->getRemoteAddr(), remotes[1])
      << "precondition: flow 1 starts on pair 1 and binds a channel on local 1";
  const uint16_t boundLocal1Socket = flow1->getSocketId();

  ASSERT_TRUE(sendFrames(1, /*numFlows=*/1))
      << "precondition: one outstanding frame on flow 0 arms its RTO timer";

  // Reach the threshold (2 RTOs) so local 0 creates its alternate entropy
  // socket before injecting creation failure on the pair-failover RTO (3rd).
  ASSERT_TRUE(advanceTimeouts(2))
      << "precondition: flow 0 reaches the RTO repath threshold";
  ASSERT_TRUE(flow0->getNextPacketToSend())
      << "precondition: threshold RTO emits with rotated source port on local 0";

  const size_t creationsBefore = socketCreations;
  failNextSocketCreation = true;
  ASSERT_TRUE(advanceTimeouts(1))
      << "third RTO must fire to trigger port-pair failover";
  auto packet = flow0->getNextPacketToSend();
  ASSERT_TRUE(packet && packet->packet)
      << "flow 0 must emit on the failover port pair";
  EXPECT_EQ(packet->remoteAddr, remotes[1])
      << "RTO port-pair failover must move onto pair 1 even when new socket "
         "creation would fail";
  EXPECT_EQ(flow0->getSocketId(), boundLocal1Socket)
      << "RTO port-pair failover must reuse the channel already bound on "
         "local 1";
  EXPECT_EQ(socketCreations, creationsBefore)
      << "reusing an existing channel on local 1 must not create another "
         "socket";
  EXPECT_EQ(socketCreationFailures, 0u)
      << "reusing an existing channel must not attempt a failing socket bind";
}

TEST_P(RtoRepathTest, RtoSelectedPairSurvivesAcceptedAckWithActivePortSet) {
  testQp = makeQp(distinctPairs(), 8);
  auto* const flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(2))
      << "precondition: outstanding frames arm the RTO timer";
  ASSERT_EQ(flow->getRemoteAddr(), remotes[0])
      << "precondition: flow 0 starts on original pair 0";

  // Both ports report UP in APS (silent in-network failure on pair 0).
  testQp->updateRemoteActivePortSet(0x3);
  ASSERT_TRUE(advanceTimeouts(3))
      << "precondition: three RTOs move flow 0 from pair 0 to pair 1";
  ASSERT_TRUE(flow->getNextPacketToSend())
      << "precondition: retransmission applies the RTO move";
  ASSERT_EQ(flow->getRemoteAddr(), remotes[1])
      << "precondition: RTO repath moved flow 0 onto pair 1";

  // An accepted ACK resets consecutiveRtosWithoutAck_ to 0; APS must not snap
  // the RTO-moved flow back onto original pair 0 on the next send.
  applyAck(*testQp, makePartialAck(AckKind::Cumulative));
  ASSERT_TRUE(sendFrames(1))
      << "follow-up send after accepted ACK must transmit cleanly";
  EXPECT_EQ(flow->getRemoteAddr(), remotes[1])
      << "an RTO-moved flow must remain on its working alternate pair after an "
         "accepted ACK while APS still reports both ports up";

  // If the working alternate port later goes down in APS, APS failover must
  // still move off it.
  testQp->updateRemoteActivePortSet(0x1);
  ASSERT_TRUE(sendFrames(1))
      << "follow-up send must still transmit after pair 1 goes down in APS";
  EXPECT_EQ(flow->getRemoteAddr(), remotes[0])
      << "APS failover must still move off a down alternate port";
}

TEST_P(RtoRepathTest, ChainedFailoverAfterRtoMoveDoesNotRestoreOriginal) {
  // Part 1: RTO moves off original pair P0 to P1; then P0 and P1 both go down
  // so APS chains P1 -> P2. When P0 recovers, APS must not restore P0 because
  // the flow originally left P0 via RTO repath rather than APS failover.
  constexpr uint64_t kT0Ns = 1'000'000;
  constexpr uint64_t kT1Ns = 2'000'000;
  constexpr uint64_t kAfterDebounceNs = 100'000'000;

  testQp = makeQp(distinctPairs(3), /*qpNum=*/12);
  auto* flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_TRUE(sendFrames(2))
      << "precondition: outstanding frames arm the RTO timer";
  const auto origIdx = flow->getRemotePortIdx();
  testQp->updateRemoteActivePortSet(0x7, kT0Ns);
  ASSERT_TRUE(advanceTimeouts(3))
      << "precondition: three RTOs move flow 0 off its original pair";
  ASSERT_TRUE(flow->getNextPacketToSend())
      << "precondition: retransmission applies the RTO move";
  const auto rtoIdx = flow->getRemotePortIdx();
  ASSERT_NE(rtoIdx, origIdx)
      << "precondition: RTO repath moved flow 0 onto an alternate pair";

  applyAck(*testQp, makePartialAck(AckKind::Cumulative));
  uint16_t thirdIdx = 0;
  for (uint16_t p = 0; p < 3; ++p) {
    if (p != origIdx && p != rtoIdx) {
      thirdIdx = p;
      break;
    }
  }
  const uint16_t onlyThird = static_cast<uint16_t>(1u << thirdIdx);
  testQp->updateRemoteActivePortSet(onlyThird, kT1Ns);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: APS failover chains from the RTO pair to the only "
         "active pair";
  ASSERT_EQ(flow->getRemotePortIdx(), thirdIdx)
      << "precondition: flow 0 failed over onto the third pair";

  // Original pair recovers past the remote-port debounce window; flow must
  // remain on third.
  const uint16_t thirdAndOrig =
      static_cast<uint16_t>(onlyThird | (1u << origIdx));
  testQp->updateRemoteActivePortSet(thirdAndOrig, kAfterDebounceNs);
  ASSERT_EQ(testQp->getRemoteActivePortSet(), thirdAndOrig)
      << "precondition: original pair recovery must clear debounce so "
         "restoreOriginalOnceActive_ is what suppresses restoration";
  ASSERT_TRUE(sendFrames(1))
      << "follow-up send must transmit cleanly after original pair recovers";
  EXPECT_EQ(flow->getRemotePortIdx(), thirdIdx)
      << "chained APS failover from an RTO-selected pair must not restore the "
         "original pair that RTO repath abandoned";

  // Part 2: Contrast with chained APS failover starting from an inactive
  // original pair (P0 -> P1 -> P2); when P0 recovers, APS must restore P0.
  resetQp();
  testQp = makeQp(distinctPairs(3), /*qpNum=*/12);
  flow = testQp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  const auto apsOrig = flow->getRemotePortIdx();
  testQp->updateRemoteActivePortSet(
      static_cast<uint16_t>(0x7 & ~(1u << apsOrig)), kT0Ns);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: APS moves flow 0 off inactive original pair";
  const auto apsFirst = flow->getRemotePortIdx();
  ASSERT_NE(apsFirst, apsOrig)
      << "precondition: APS failover left the inactive original pair";

  uint16_t apsThird = 0;
  for (uint16_t p = 0; p < 3; ++p) {
    if (p != apsOrig && p != apsFirst) {
      apsThird = p;
      break;
    }
  }
  testQp->updateRemoteActivePortSet(
      static_cast<uint16_t>(1u << apsThird), kT1Ns);
  ASSERT_TRUE(sendFrames(1))
      << "precondition: chained APS failover moves to the third pair";
  ASSERT_EQ(flow->getRemotePortIdx(), apsThird)
      << "precondition: chained APS failover landed on the third pair";

  testQp->updateRemoteActivePortSet(0x7, kAfterDebounceNs);
  ASSERT_EQ(testQp->getRemoteActivePortSet(), 0x7)
      << "precondition: remote APS recovery must clear debounce before "
         "checking restoration";
  ASSERT_TRUE(sendFrames(1))
      << "follow-up send must restore original pair after chained APS failover";
  EXPECT_EQ(flow->getRemotePortIdx(), apsOrig)
      << "chained APS failover off an inactive original pair must still "
         "restore the original pair once active";
}

INSTANTIATE_TEST_SUITE_P(OwnershipModes, RtoRepathTest, Bool());

} // namespace libsoftmetaroce
