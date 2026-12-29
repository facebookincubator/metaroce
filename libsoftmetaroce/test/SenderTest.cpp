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

#include <folly/Executor.h>
#include <folly/MPMCQueue.h>
#include <folly/ScopeGuard.h>
#include <folly/container/F14Set.h>
#include <folly/coro/Baton.h>
#include <folly/executors/ManualExecutor.h>
#include <folly/synchronization/Baton.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/ClockSource.h>
#include <libsoftmetaroce/CompletionQueue.h>
#include <libsoftmetaroce/ConcurrentQpArbiter.h>
#include <libsoftmetaroce/EgressProfile.h>
#include <libsoftmetaroce/HighResTimer.h>
#include <libsoftmetaroce/MemoryRegions.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/QpArbiter.h>
#include <libsoftmetaroce/RcnRateHint.h>
#include <libsoftmetaroce/SendChannelPool.h>
#include <libsoftmetaroce/Sender.h>
#include <libsoftmetaroce/TxFlow.h>
#include <libsoftmetaroce/codec/BitVector.h>
#include <libsoftmetaroce/modifier/DuplicateModifier.h>
#include <libsoftmetaroce/modifier/Modifier.h>
#include <libsoftmetaroce/modifier/ReorderModifier.h>
#include <libsoftmetaroce/test/LimitedTestSender.h>
#include <libsoftmetaroce/test/MockCongestionController.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>
#include <libsoftmetaroce/test/OneSge.h>
#include <libsoftmetaroce/test/SourcePortRecorder.h>
#include <libsoftmetaroce/test/TxTimerSuppressor.h>
#include <array>
#include <memory>
#include <set>
#include <thread>
#include <tuple>
#include <vector>

// NOLINTNEXTLINE(facebook-hte-PreventUseOfDeclareGflag)
DECLARE_bool(libsoftmetaroce_slow_receiver);

using namespace testing;
namespace libsoftmetaroce {

constexpr uint16_t kMetaRoceSendToPort = 0xace;

static std::
    pair<std::unique_ptr<folly::AsyncUDPSocket>, std::unique_ptr<Modifier>>
    mockUDPSocketMaker(folly::EventBase* evb) {
  return std::make_pair(
      std::make_unique<NiceMock<MockUDPSocket>>(evb), nullptr);
}

class SenderTest : public Test {
 protected:
  void SetUp() override {
    createQp();
  }
  void TearDown() override {
    qp = nullptr;
  }

  void createQp() {
    // The arbiter takes each QP number once, so the old QP must go first.
    qp = nullptr;
    qp = std::make_unique<Qp>(
        10,
        retxTimer,
        arbiter,
        executor,
        mrs,
        &cq,
        &ibvQpStorage,
        &rcnRateHint_);
    qp->addPortPair(localAddr, remoteAddr);
    qp->setRemoteQpNum(100);
    qp->setMtu(1000);
    auto congestionController =
        std::make_unique<NiceMock<MockCongestionController>>();
    rawCongestionController = congestionController.get();
    qp->setCongestionController(std::move(congestionController));
  }

  // Helper function to create a test sender with paths already set up.
  // Tests that drive packet generation deterministically on the test thread
  // pass kDisableSendLoop so no consumer thread races their TxFlow accesses.
  std::unique_ptr<LimitedTestSender> createTestSenderWithFlows(
      const std::function<std::pair<
          std::unique_ptr<folly::AsyncUDPSocket>,
          std::unique_ptr<Modifier>>(folly::EventBase*)>& socketMaker =
          mockUDPSocketMaker,
      bool disableSendLoop = false) {
    auto sender = std::make_unique<LimitedTestSender>(
        arbiter, socketMaker, kMetaRoceSendToPort, disableSendLoop);
    qp->setupFlows(1, 1, *sender);
    return sender;
  }

  // Helper function to get the mock socket from a sender
  MockUDPSocket* getTestSocket(LimitedTestSender* sender) {
    auto socketId = sender->selectSendChannelId(localAddr, ibv_gid_entry{});
    return dynamic_cast<MockUDPSocket*>(sender->getSocketById(socketId));
  }

  // A sender without a send loop or the test sender's one-socket limit.
  std::unique_ptr<LimitedTestSender> createUnlimitedTestSender() {
    auto sender = std::make_unique<LimitedTestSender>(
        arbiter,
        mockUDPSocketMaker,
        kMetaRoceSendToPort,
        LimitedTestSender::kDisableSendLoop);
    sender->setLimitNumSockets(LimitedTestSender::kMaxSocketsNoLimit);
    return sender;
  }

  // Struct to hold payload for WQE - keeps payload alive
  struct TestWqePayload {
    std::unique_ptr<char[]> payload;
    int frames;
    uint32_t length;
  };

  // Helper function to create and post a test WQE
  TestWqePayload createAndPostTestWqe(
      int frames,
      uint8_t tag = kMetaRoceInitialTag,
      uint64_t workReqId = 0) {
    const uint32_t length = frames * qp->getMtu();
    auto payload = std::make_unique<char[]>(length);
    CHECK(qp->postWqe(
        tag,
        std::make_unique<SendWqe>(
            workReqId, oneSge(payload.get(), length), qp->getMtu())));
    return TestWqePayload{std::move(payload), frames, length};
  }

  // Helper function to set up tx state with the specified number of sent
  // packets
  void setupTxStateWithSentPackets(
      TxFlow* flow,
      Wqe* wqe,
      uint16_t numFrames,
      uint16_t mtu) {
    auto& txState = flow->getTxState();
    for (uint16_t i = 0; i < numFrames; ++i) {
      const uint32_t posn = wqe->allocateNextPosn();
      txState.tracker.emplace_back(
          PacketId(wqe, 0, posn, mtu), Flow::FsnState::UNACKED);
    }
    txState.sndNxt = numFrames;
  }

  HighResTimer retxTimer;
  QpArbiter arbiter;
  const folly::Executor::KeepAlive<> executor;
  MemoryRegions mrs;
  folly::IPAddress localAddr{"fc00::1"};
  folly::IPAddress remoteAddr{"fc00::101"};
  RcnRateHint rcnRateHint_{FLAGS_libsoftmetaroce_nic_rate_gbps};
  std::unique_ptr<Qp> qp;
  CompletionQueue cq;
  MockCongestionController* rawCongestionController{nullptr};
  struct ibv_qp ibvQpStorage{};
};

/*
 * Creates up to kMaxNumSockets sockets by calling getNextSocketIdToAssign()
 * and checks whether the returned Id is assigned before.
 */
TEST_F(SenderTest, InitAndGetNextSocketId) {
  folly::F14FastSet<uint16_t> assignedSocketIds;
  LimitedTestSender sender(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kEnableSendLoop);
  sender.setLimitNumSockets(LimitedTestSender::kMaxSocketsNoLimit);
  for (auto i = 0; i < Sender::kMaxNumSockets; i++) {
    auto socketId = sender.selectSendChannelId(localAddr, ibv_gid_entry{});
    EXPECT_FALSE(assignedSocketIds.contains(socketId));
    assignedSocketIds.insert(socketId);
  }
  EXPECT_EQ(assignedSocketIds.size(), Sender::kMaxNumSockets);
  EXPECT_TRUE(assignedSocketIds.contains(
      sender.selectSendChannelId(localAddr, ibv_gid_entry{})));
}

TEST_F(SenderTest, AtCapacityChannelSelectionRotatesRoundRobinPerAddress) {
  LimitedTestSender sender(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kDisableSendLoop);
  sender.setLimitNumSockets(4);

  const folly::IPAddress addrA("fc00::1");
  const folly::IPAddress addrB("fc00::2");
  const ibv_gid_entry gid{};

  // First four fill the 4-channel pool (0, 2 on addrA; 1, 3 on addrB).
  EXPECT_EQ(sender.selectSendChannelId(addrA, gid), 0u)
      << "first selection on addrA must allocate channel 0";
  EXPECT_EQ(sender.selectSendChannelId(addrB, gid), 1u)
      << "first selection on addrB must allocate channel 1";
  EXPECT_EQ(sender.selectSendChannelId(addrA, gid), 2u)
      << "second selection on addrA must allocate channel 2";
  EXPECT_EQ(sender.selectSendChannelId(addrB, gid), 3u)
      << "second selection on addrB must allocate channel 3";

  // Subsequent selections at capacity reuse each address's channels in
  // round-robin order and wrap cleanly.
  EXPECT_EQ(sender.selectSendChannelId(addrA, gid), 0u)
      << "at capacity, addrA must wrap to its first channel for balanced reuse";
  EXPECT_EQ(sender.selectSendChannelId(addrB, gid), 1u)
      << "at capacity, addrB must wrap to its first channel for balanced reuse";
  EXPECT_EQ(sender.selectSendChannelId(addrA, gid), 2u)
      << "subsequent reuse on addrA must advance to its second channel";
  EXPECT_EQ(sender.selectSendChannelId(addrB, gid), 3u)
      << "subsequent reuse on addrB must advance to its second channel";
  EXPECT_EQ(sender.selectSendChannelId(addrA, gid), 0u)
      << "reuse on addrA must wrap back to its first channel after a full pass";
}

TEST_F(SenderTest, RepathSpreadsFlowsLeavingSameChannelAcrossAlternatives) {
  auto sender = createUnlimitedTestSender();
  std::array<uint16_t, 4> group{};
  for (uint16_t& id : group) {
    id = sender->selectSendChannelId(localAddr, ibv_gid_entry{});
  }
  const uint16_t leaving = group.front();
  std::set<uint16_t> alternatives;
  for (int i = 0; i < 3; ++i) {
    const uint16_t alt = sender->getAlternateSocket(leaving);
    EXPECT_NE(alt, leaving)
        << "repathing must move the flow off its current channel";
    EXPECT_EQ(sender->getAddressFromSocketId(alt), localAddr)
        << "repathing must stay on the flow's local address";
    alternatives.insert(alt);
  }
  EXPECT_EQ(alternatives.size(), 3u)
      << "three repaths leaving the same channel in a four-channel group must "
         "spread across all three distinct alternatives";
}

TEST_F(SenderTest, ConcurrentSocketCreationAndSelectionAreRaceFree) {
  constexpr unsigned int kSocketLimit = 4;
  constexpr int kAssigners = 4;
  constexpr int kAssignmentsEach = 200;
  const std::array<folly::IPAddress, 2> localAddrs{
      folly::IPAddress("fc00::1"), folly::IPAddress("fc00::2")};
  LimitedTestSender sender(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kDisableSendLoop);
  sender.setLimitNumSockets(kSocketLimit);
  std::array<uint16_t, 2> seeded{};
  for (size_t i = 0; i < localAddrs.size(); ++i) {
    seeded[i] = sender.selectSendChannelId(localAddrs[i], ibv_gid_entry{});
  }

  folly::MPMCQueue<uint16_t> handedOff(kAssigners * kAssignmentsEach);
  std::thread reader([&] {
    for (int read = 0; read < kAssigners * kAssignmentsEach; ++read) {
      uint16_t socketId = 0;
      handedOff.blockingRead(socketId);
      EXPECT_LT(socketId, kSocketLimit)
          << "the limit caps how many sockets concurrent assignments create";
      EXPECT_NE(
          sender.getSendSocket(socketId, EgressPacket::Kind::Data), nullptr)
          << "an id handed over after its assignment names a built socket";
    }
  });
  std::vector<std::thread> assigners;
  assigners.reserve(kAssigners);
  for (int a = 0; a < kAssigners; ++a) {
    assigners.emplace_back([&, a] {
      uint16_t socketId = seeded[a % seeded.size()];
      for (int i = 0; i < kAssignmentsEach; ++i) {
        socketId = (i % 2 == 0) ? sender.selectSendChannelId(
                                      localAddrs[(a + i) % 2], ibv_gid_entry{})
                                : sender.getAlternateSocket(socketId);
        handedOff.blockingWrite(socketId);
      }
    });
  }
  for (auto& assigner : assigners) {
    assigner.join();
  }
  reader.join();
}

TEST_F(SenderTest, RepathAtTheSocketLimitKeepsItsSocket) {
  LimitedTestSender sender(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kDisableSendLoop);
  sender.setLimitNumSockets(1);
  const uint16_t socketId =
      sender.selectSendChannelId(localAddr, ibv_gid_entry{});

  EXPECT_EQ(sender.getAlternateSocket(socketId), socketId)
      << "with one socket allowed, a repath has no other socket to move to";
  EXPECT_THROW(sender.getSocketById(socketId + 1), std::out_of_range)
      << "the socket limit caps the sockets a repath creates, as it caps "
         "those a new assignment creates";
}

TEST_F(SenderTest, RepathStaysOnItsLocalAddress) {
  auto sender = createUnlimitedTestSender();
  const folly::IPAddress otherAddr{"fc00::2"};
  std::set<uint16_t> localSockets;
  for (int i = 0; i < 3; ++i) {
    localSockets.insert(
        sender->selectSendChannelId(localAddr, ibv_gid_entry{}));
    sender->selectSendChannelId(otherAddr, ibv_gid_entry{});
  }
  const uint16_t first = *localSockets.begin();
  uint16_t current = first;
  std::set<uint16_t> visited{first};
  for (size_t i = 0; i < 3 * localSockets.size(); ++i) {
    const uint16_t next = sender->getAlternateSocket(current);
    EXPECT_NE(next, current)
        << "an available alternative must change the flow's source-port entropy";
    EXPECT_EQ(sender->getAddressFromSocketId(next), localAddr)
        << "changing the local address would leave the configured port pair";
    visited.insert(next);
    current = next;
  }
  EXPECT_EQ(visited, localSockets)
      << "repathing must use every socket on its address without crossing to "
         "another address";
  EXPECT_EQ(current, first)
      << "each complete cycle must reuse the first source port only after "
         "trying the other ports on the address";
}

TEST_F(SenderTest, RepathCreatesOnItsAddressWhenAlone) {
  auto sender = createUnlimitedTestSender();
  const uint16_t only = sender->selectSendChannelId(localAddr, ibv_gid_entry{});
  const folly::IPAddress otherAddr{"fc00::2"};
  const std::set<uint16_t> existing{
      only,
      sender->selectSendChannelId(otherAddr, ibv_gid_entry{}),
      sender->selectSendChannelId(otherAddr, ibv_gid_entry{})};

  const uint16_t created = sender->getAlternateSocket(only);
  EXPECT_FALSE(existing.contains(created))
      << "a lone socket needs a new source port on its own address to repath";
  EXPECT_EQ(sender->getAddressFromSocketId(created), localAddr)
      << "a socket on another address would form an unconfigured port pair";
}

TEST_F(SenderTest, RepathAtLimitKeepsItsLocalAddress) {
  auto sender = createUnlimitedTestSender();
  sender->setLimitNumSockets(3);
  const uint16_t only = sender->selectSendChannelId(localAddr, ibv_gid_entry{});
  const folly::IPAddress otherAddr{"fc00::2"};
  sender->selectSendChannelId(otherAddr, ibv_gid_entry{});
  sender->selectSendChannelId(otherAddr, ibv_gid_entry{});

  EXPECT_EQ(sender->getAlternateSocket(only), only)
      << "when no same-address alternative can be created, the flow must keep "
         "its configured port pair";
}

TEST_F(SenderTest, RtoMovesTheWholePairAfterEntropy) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_slow_receiver = false;
  FLAGS_libsoftmetaroce_rtos_before_repath = 1;
  qp->setRemoteQpNum(102);
  const folly::IPAddress otherLocalAddr{"fc00::2"};
  const folly::IPAddress otherRemoteAddr{"fc00::102"};
  qp->addPortPair(otherLocalAddr, otherRemoteAddr);
  qp->configureWatchdogInterval(std::chrono::hours(1));
  std::vector<char> payload(qp->getMtu());
  std::mutex mutex;
  std::condition_variable written;
  std::vector<std::tuple<folly::IPAddress, folly::IPAddress, bool>>
      transmissions;
  using AddressPair = std::pair<folly::IPAddress, folly::IPAddress>;
  std::vector<AddressPair> routeChanges;
  const std::vector<AddressPair> expectedRouteChanges{
      {localAddr, remoteAddr},
      {otherLocalAddr, otherRemoteAddr},
      {localAddr, remoteAddr},
      {otherLocalAddr, otherRemoteAddr}};
  std::set<uint16_t> sourcePorts;
  auto socketMaker = [&](folly::EventBase* evb) {
    auto socket = std::make_unique<NiceMock<MockUDPSocket>>(evb);
    auto boundAddress = std::make_shared<folly::SocketAddress>();
    ON_CALL(*socket, bindImpl(_))
        .WillByDefault([boundAddress](const folly::SocketAddress& address) {
          *boundAddress = address;
        });
    ON_CALL(*socket, write(_, _))
        .WillByDefault([&, boundAddress](
                           const folly::SocketAddress& destination,
                           const std::unique_ptr<folly::IOBuf>& buf) {
          std::lock_guard<std::mutex> lock(mutex);
          folly::io::Cursor cursor(buf.get());
          BaseHeader baseHeader(cursor);
          DataHeader dataHeader(cursor);
          transmissions.emplace_back(
              boundAddress->getIPAddress(),
              destination.getIPAddress(),
              dataHeader.getIsTimeout());
          const AddressPair pair{
              boundAddress->getIPAddress(), destination.getIPAddress()};
          if (routeChanges.empty() || routeChanges.back() != pair) {
            routeChanges.push_back(pair);
          }
          sourcePorts.insert(boundAddress->getPort());
          written.notify_one();
          return buf->computeChainDataLength();
        });
    return std::make_pair(std::move(socket), nullptr);
  };
  auto sender = std::make_unique<LimitedTestSender>(
      arbiter,
      socketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kEnableSendLoop);
  sender->setLimitNumSockets(LimitedTestSender::kMaxSocketsNoLimit);
  SCOPE_EXIT {
    qp = nullptr;
    sender = nullptr;
  };
  qp->setupFlows(2, 2, *sender);
  sender->selectSendChannelId(localAddr, ibv_gid_entry{});
  auto* flow = qp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  ASSERT_EQ(flow->getLocalPortIdx(), 0)
      << "precondition: the flow must start on the first configured pair";
  ASSERT_EQ(sender->getAddressFromSocketId(flow->getSocketId()), localAddr)
      << "precondition: the initial socket must match the pair's local address";
  ON_CALL(*rawCongestionController, getAvailableWindowSize(0))
      .WillByDefault(Return(1));
  ASSERT_TRUE(qp->postWqe(
      kMetaRoceInitialTag,
      std::make_unique<SendWqe>(
          0, oneSge(payload.data(), payload.size()), qp->getMtu())))
      << "precondition: an outstanding frame is needed to drive RTO repathing";
  qp->startProcessingWqes();
  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(written.wait_for(lock, std::chrono::seconds(30), [&] {
      return routeChanges.size() >= expectedRouteChanges.size();
    })) << "unanswered retransmissions must keep moving between configured pairs";
  }
  qp = nullptr;
  sender = nullptr;

  const std::set<std::pair<folly::IPAddress, folly::IPAddress>> configuredPairs{
      {localAddr, remoteAddr}, {otherLocalAddr, otherRemoteAddr}};
  for (size_t i = 0; i < transmissions.size(); ++i) {
    const auto& [source, destination, isTimeout] = transmissions[i];
    EXPECT_TRUE(configuredPairs.contains({source, destination}))
        << "RTO recovery must change the source and destination as a configured "
           "pair, never combine addresses from different pairs";
    EXPECT_EQ(isTimeout, i != 0)
        << "each repeat of the unanswered frame must identify timeout recovery";
  }
  ASSERT_GE(routeChanges.size(), expectedRouteChanges.size())
      << "continued RTOs must produce further pair moves without an ACK or APS update";
  routeChanges.resize(expectedRouteChanges.size());
  EXPECT_EQ(routeChanges, expectedRouteChanges)
      << "each later RTO must continue searching after a successful pair move";
  EXPECT_GT(sourcePorts.size(), 1u)
      << "the test must observe source-port changes rather than a pinned flow";
}

TEST_F(SenderTest, AckSocketCyclesThroughSameAddressSockets) {
  auto sender = createUnlimitedTestSender();
  const uint16_t first =
      sender->selectSendChannelId(localAddr, ibv_gid_entry{});
  sender->selectSendChannelId(localAddr, ibv_gid_entry{});
  sender->selectSendChannelId(localAddr, ibv_gid_entry{});

  const uint16_t next = sender->getAlternateAckSocket(first);
  const uint16_t after = sender->getAlternateAckSocket(next);
  EXPECT_EQ((std::set<uint16_t>{first, next, after}).size(), 3u)
      << "successive changes give the ACK a source port it has not used yet";
  EXPECT_EQ(sender->getAlternateAckSocket(after), first)
      << "the ACK returns to its first socket only after using each other "
         "socket on the address";
}

TEST_F(SenderTest, AckSocketCreatesOnItsAddressWhenAlone) {
  auto sender = createUnlimitedTestSender();
  const uint16_t only = sender->selectSendChannelId(localAddr, ibv_gid_entry{});
  sender->selectSendChannelId(folly::IPAddress{"fc00::2"}, ibv_gid_entry{});

  const uint16_t created = sender->getAlternateAckSocket(only);
  EXPECT_NE(created, only)
      << "a lone socket cannot change the ACK source port, so one is created";
  EXPECT_EQ(sender->getAddressFromSocketId(created), localAddr)
      << "the ACK keeps the flow's local address while its source port moves";
}

TEST_F(SenderTest, AckSocketAtLimitKeepsCurrent) {
  LimitedTestSender sender(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kDisableSendLoop);
  sender.setLimitNumSockets(1);
  const uint16_t socketId =
      sender.selectSendChannelId(localAddr, ibv_gid_entry{});

  EXPECT_EQ(sender.getAlternateAckSocket(socketId), socketId)
      << "with one socket allowed and no alternative, the ACK keeps its "
         "socket";
}

TEST_F(SenderTest, SendSocketsTakeSuccessivePortsInTheSpecRange) {
  SourcePortRecorder ports;
  LimitedTestSender sender(
      arbiter,
      ports.socketMaker(),
      kMetaRoceSendToPort,
      LimitedTestSender::kDisableSendLoop);
  sender.selectSendChannelId(localAddr, ibv_gid_entry{});

  ASSERT_EQ(ports.bound.size(), 2u)
      << "precondition: one socket id binds a data and an ACK socket";
  EXPECT_GE(ports.bound[0], SourcePortCounter::kFirstPort)
      << "source ports come from the range 49152-65535";
  const auto nextPort = ports.bound[0] == 65535 ? SourcePortCounter::kFirstPort
                                                : ports.bound[0] + 1;
  EXPECT_EQ(ports.bound[1], nextPort == 64206 ? 64207 : nextPort)
      << "the sender's sockets share one counter, so the ACK socket takes the "
         "next port available to TX";
}

/*
 * Tests the number of packets sents (ie number of calls to mockSocket.write and
 * mockCongestionController.onPacketSent) when a send WQE is posted.
 */
TEST_F(SenderTest, SendLoop) {
  auto sender = createTestSenderWithFlows();
  auto socket = getTestSocket(sender.get());

  // create a path
  const auto flowId = 0;
  ON_CALL(*rawCongestionController, getAvailableWindowSize(flowId))
      .WillByDefault(Return(1));

  EXPECT_CALL(*rawCongestionController, onPacketSent(flowId))
      .Times(AtLeast(11)); // 11 packets, the rest are retransmissions

  std::mutex mtx;
  std::condition_variable cv;
  int writeCount = 0;
  EXPECT_CALL(*socket, write(_, _))
      .Times(AtLeast(11)) // 11 packets, the rest are retransmissions
      .WillRepeatedly([&](const folly::SocketAddress&,
                          const std::unique_ptr<folly::IOBuf>& buf) {
        std::lock_guard<std::mutex> lock(mtx);
        if (++writeCount == 11) {
          cv.notify_one();
        }
        return buf.get()->computeChainDataLength();
      });

  const int frames = 10; // plus one partial
  const uint32_t length = frames * qp->getMtu() + 1;
  std::unique_ptr<char[]> payload(new char[length]);
  ASSERT_TRUE(qp->postWqe(
      kMetaRoceInitialTag,
      std::make_unique<SendWqe>(
          0 /* workReqId */,
          oneSge(
              payload.get(), /*address*/
              length),
          qp->getMtu())));
  qp->startProcessingWqes();

  {
    std::unique_lock<std::mutex> lock(mtx);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(30), [&writeCount] {
      return writeCount >= 11;
    })) << "timed out waiting for the send loop to transmit 11 packets";
  }
  sender = nullptr;
}

/*
 * Tests the number of retransmission packets sents when an ack with a hole in
 * SACK is processed.
 */
TEST_F(SenderTest, SendRetxPacketsDueToLoss) {
  // Drive retransmission generation on the test thread: with the send loop
  // disabled, processAckPacket and the getNextPacketToSend pump below run
  // serially with no consumer thread racing TxFlow state.
  auto sender = createTestSenderWithFlows(
      mockUDPSocketMaker, LimitedTestSender::kDisableSendLoop);
  // create a path; we have sent five packets (fsn=0..4), una is 0.
  // acked from remote side is -1 (not yet acked zero)
  const auto mtu = qp->getMtu();
  const auto flowId = 0;
  auto flow = qp->getTxFlowById(flowId);

  const int frames = 5;
  const uint32_t length = frames * qp->getMtu();
  std::unique_ptr<char[]> payload(new char[length]);
  auto wqe = std::make_unique<SendWqe>(
      0 /* workReqId */,
      oneSge(
          payload.get(), /*address*/
          length),
      qp->getMtu());

  wqe->setMsn(0);
  wqe->setCsn(0);
  auto& txState = flow->getTxState();
  EXPECT_EQ(txState.sndUna, 0) << "new txstate should have fsn 0 unacked";
  EXPECT_EQ(txState.maxAckdFsn, UINT16_MAX) << "max acked should be -1";

  setupTxStateWithSentPackets(flow, wqe.get(), frames, mtu);

  // Only send retransmission packets
  ON_CALL(*rawCongestionController, getAvailableWindowSize(flowId))
      .WillByDefault(Return(0));

  // 1, 2, and 3 are lost;  this ack says 0 and 4 are received.
  BitVector<AckHeader::kAckTrackerBits> fsnBitVector;
  fsnBitVector.setBit(3); // packet 4 is acked out of order
  EXPECT_FALSE(fsnBitVector.getBit(0))
      << "bitvector should be initialized false";
  EXPECT_FALSE(fsnBitVector.getBit(1))
      << "bitvector should be initialized false";
  EXPECT_FALSE(fsnBitVector.getBit(2))
      << "bitvector should be initialized false";
  const AckHeader ackHeader = AckHeader::AckHeaderBuilder()
                                  .setCumulativeFsn(0)
                                  .setMaxRcvdFsn(4)
                                  .setAckStatus(AckStatus::ACK_OUT_OF_ORDER)
                                  .setFsnBitVector(fsnBitVector)
                                  .setTimestamp(0)
                                  .build();

  EXPECT_CALL(
      *rawCongestionController,
      onPacketAck(
          flowId,
          AllOf(
              Field(
                  &CongestionController::AckEvent::numAckedPackets,
                  Eq(static_cast<uint16_t>(2))),
              Field(
                  &CongestionController::AckEvent::numAckedPacketsWithCE,
                  Eq(static_cast<uint16_t>(0))),
              // smoothedQpRttNs is the estRttNs before updateRtt()
              Field(
                  &CongestionController::AckEvent::smoothedQpRttNs,
                  Eq(RttEstimate::kInitialEstRttNs)),
              // rcnDesiredRateGbps defaults to kDefaultRateHintGbps (>=
              // kMinRateHintGbps)
              Field(
                  &CongestionController::AckEvent::rcnDesiredRateGbps,
                  Ge(kMinRateHintGbps)))))
      .Times(1);
  EXPECT_CALL(
      *rawCongestionController,
      onPacketLoss(
          flowId,
          CongestionController::LossEvent{
              .numLostPackets = 3,
              .lossType =
                  CongestionController::LossEvent::LossType::OutOfOrder}))
      .Times(1);

  flow->processAckPacket(ackHeader);

  EXPECT_EQ(txState.sndUna, (uint16_t)(1))
      << "tx state Una should be 1 because cumulative acked 0.";
  EXPECT_GE(*txState.sndCur.rlock(), (uint16_t)(2))
      << "tx state should advance Cur to at least 2, retransmitting.";
  EXPECT_EQ(txState.maxAckdFsn, (uint16_t)(4))
      << "tx state should advance maxAckdFsn to 4.";
  EXPECT_EQ(txState.tracker.size(), (uint16_t)(4))
      << "tx state tracker window should decrease to 4.";

  // The hole (fsns 1,2,3) should be queued for retransmission. Pump them out
  // on the test thread; the window is 0, so only retransmissions are produced.
  std::set<uint16_t> retransmitted;
  for (int i = 0; i < frames && retransmitted.size() < 3; ++i) {
    auto egressPacket = qp->getNextPacketToSend();
    if (!egressPacket || !egressPacket->packet) {
      break;
    }
    auto* dataPacket = dynamic_cast<DataPacket*>(egressPacket->packet.get());
    ASSERT_NE(dataPacket, nullptr)
        << "a retransmission should be a data packet";
    const auto& dataHeader = dataPacket->getDataHeader();
    EXPECT_TRUE(dataHeader.getIsRetransmit())
        << "each packet should be a marked retransmission.";
    EXPECT_FALSE(dataHeader.getIsTimeout())
        << "no packet should be a retransmission by timeout.";
    retransmitted.insert(dataHeader.getFsn());
  }
  EXPECT_EQ(retransmitted, (std::set<uint16_t>{1, 2, 3}))
      << "the SACK holes (fsns 1, 2, 3) should be retransmitted.";

  qp = nullptr;
  sender = nullptr;
}

/* Walk through the transmission and reception of N x 4KB frames, where ACKs
 * are synthesized. This is meant to confirm that all the packets are sent and
 * no sequence numbers (e.g., -1) are accidentally made special cases.
 */
TEST_F(SenderTest, SendNFrames) {
  for (const int frames : {1, 2, 65536 /* max message size of 256MB */}) {
    SCOPED_TRACE(frames);
    createQp();
    const auto mtu = 4096;
    const auto flowId = 0;

    qp->setMtu(mtu);

    // Keep all TxFlow state on the test thread: no send loop, and the transmit
    // timers pinned so the retransmission timer never fires mid-transfer.
    ScopedSuppressedTxTimers suppressTimers;

    ON_CALL(*rawCongestionController, getAvailableWindowSize(_))
        .WillByDefault(Return(1));
    EXPECT_CALL(*rawCongestionController, onPacketSent(flowId)).Times(frames);
    // unclear how many acks we'll get.
    EXPECT_CALL(*rawCongestionController, onPacketAck(flowId, _))
        .Times(AnyNumber());
    EXPECT_CALL(*rawCongestionController, onFlowAdded(flowId)).Times(1);
    EXPECT_CALL(*rawCongestionController, getAvailableWindowSize(flowId))
        .Times(AnyNumber());

    auto sender = createTestSenderWithFlows(
        mockUDPSocketMaker, LimitedTestSender::kDisableSendLoop);

    // qp->postWqe will set the first send wqe sequence numbers based on
    // these initial sequence number values.
    const uint16_t msn = 2;
    const uint16_t csn = 1;
    ASSERT_TRUE(qp->getTag(kMetaRoceInitialTag)->setNextMsn(msn))
        << "precondition: the send must start from the test sequence numbers";
    ASSERT_TRUE(qp->getTag(kMetaRoceInitialTag)->setNextCsn(csn))
        << "precondition: the send must start from the test sequence numbers";
    auto flow = qp->getTxFlowById(flowId);

    const uint32_t length = frames * qp->getMtu();
    std::unique_ptr<char[]> payload(new char[length]);
    auto wqe = std::make_unique<SendWqe>(
        0 /*workReqId*/,
        oneSge(
            payload.get(), /*address*/
            length),
        mtu);
    auto& txState = flow->getTxState();
    ASSERT_TRUE(qp->postWqe(kMetaRoceInitialTag, std::move(wqe)))
        << "precondition: the queue pair accepts the send, or there are no "
           "frames to pump";
    EXPECT_EQ(txState.sndUna, 0) << "new txstate should have fsn 0 unacked";
    EXPECT_EQ(txState.maxAckdFsn, UINT16_MAX) << "max acked should be -1";

    qp->startProcessingWqes();
    ASSERT_TRUE(qp->waitForWqesToBePosted(1))
        << "precondition: the send reaches its tag before the frames are "
           "pumped";

    // Pump each packet out and ack the fsn just produced, all on the test
    // thread.
    uint16_t lastAckFsn = 0xffff;
    for (int sent = 0; sent < frames; ++sent) {
      auto egressPacket = qp->getNextPacketToSend();
      ASSERT_TRUE(egressPacket && egressPacket->packet)
          << "expected packet " << sent + 1 << " of " << frames;
      auto* packet = dynamic_cast<DataPacket*>(egressPacket->packet.get());
      ASSERT_NE(packet, nullptr) << "sent packet should be a data packet";
      const auto& baseHeader = packet->getBaseHeader();
      EXPECT_EQ(baseHeader.getDstQp(), 100) << "Sent packet validation failure";
      EXPECT_EQ(baseHeader.getSrcQp(), 10) << "Sent packet validation failure";
      const auto& dataHeader = packet->getDataHeader();
      EXPECT_EQ(dataHeader.getMsn(), msn) << "Sent packet validation failure";
      EXPECT_EQ(dataHeader.getCsn(), csn) << "Sent packet validation failure";

      const auto fsn = dataHeader.getFsn();
      const auto timestamp = dataHeader.getTimestamp();
      const AckHeader ackHeader = AckHeader::AckHeaderBuilder()
                                      .setCumulativeFsn(fsn)
                                      .setMaxRcvdFsn(fsn)
                                      .setAckStatus(AckStatus::ACK)
                                      .setTimestamp(timestamp)
                                      .build();
      const auto nowNs = getNowNs();
      flow->processAckPacket(ackHeader, nowNs);
      lastAckFsn = fsn;

      auto rttNs = flow->computeRttNs(timestamp, nowNs);
      if (rttNs < 64 * (txState.rtt.estRttNs + txState.rtt.mdevRttNs)) {
        EXPECT_TRUE(after(txState.sndUna, fsn))
            << "tx state should accept ack " << fsn << " and advance Una "
            << txState.sndUna;
      }
    }
    EXPECT_EQ(lastAckFsn, static_cast<uint16_t>(frames - 1))
        << "all " << frames << " frames should have been produced and acked";

    qp = nullptr;
    sender = nullptr;
  }
}

namespace {
// Drive the QP until it offers no packet, returning the data packets admitted.
std::vector<std::unique_ptr<struct EgressPacket>> collectAdmittedPackets(
    Qp& qp) {
  auto nextPacket = [&qp]() -> std::unique_ptr<struct EgressPacket> {
    auto egressPacket = qp.getNextPacketToSend();
    if (egressPacket == nullptr || egressPacket->packet == nullptr) {
      return nullptr;
    }
    return egressPacket;
  };
  std::vector<std::unique_ptr<struct EgressPacket>> admitted;
  for (auto egressPacket = nextPacket(); egressPacket != nullptr;
       egressPacket = nextPacket()) {
    if (egressPacket->packet->getBaseHeader().getOpcode().isData()) {
      admitted.push_back(std::move(egressPacket));
    }
  }
  return admitted;
}

// The bytes the send path charges the pacer for one packet: its encoded size.
uint64_t chargedWireBytes(const struct EgressPacket& egressPacket) {
  return egressPacket.packet->getSizeBytes();
}

const DataHeader& dataHeaderOf(const struct EgressPacket& egressPacket) {
  return CHECK_NOTNULL(dynamic_cast<DataPacket*>(egressPacket.packet.get()))
      ->getDataHeader();
}

// Returns the ack a receiver sends when it holds every frame through
// `cumulativeFsn` and the `received` frame, but none between them.
AckHeader sackAck(uint16_t cumulativeFsn, const DataHeader& received) {
  return AckHeader::AckHeaderBuilder()
      .setTag(kMetaRoceInitialTag)
      .setCumulativeFsn(cumulativeFsn)
      .setMaxRcvdFsn(received.getFsn())
      .setAckStatus(AckStatus::ACK)
      .setTimestamp(received.getTimestamp())
      .build();
}
} // namespace

TEST_F(SenderTest, PacingHoldsNewDataPastBurst) {
  // Keep all TxFlow state on the test thread: no send loop, and the transmit
  // timers pinned so the retransmission timer never fires mid-transfer.
  ScopedSuppressedTxTimers suppressTimers;

  ON_CALL(*rawCongestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100000));
  auto sender = createTestSenderWithFlows(
      mockUDPSocketMaker, LimitedTestSender::kDisableSendLoop);

  constexpr uint64_t kRateBytesPerSec = 1250;
  constexpr uint32_t kBurstBytes = 4096;
  qp->setRateLimit(
      QpPacer::RateLimit{
          .rateBytesPerSec = kRateBytesPerSec, .burstBytes = kBurstBytes});

  constexpr int kFrames = 32;
  auto wqePayload = createAndPostTestWqe(kFrames);
  qp->startProcessingWqes();
  ASSERT_TRUE(qp->waitForWqesToBePosted(1))
      << "precondition: the send must reach its Tag, or there is no work to "
         "hold";

  auto admitted = collectAdmittedPackets(*qp);
  ASSERT_FALSE(admitted.empty())
      << "precondition: the burst must admit packets, or the hold below is "
         "vacuous";
  // The burst admits floor(burst / packet) packets plus one, since the check
  // runs before the build. At ~825 ms per packet, no pacing time passes during
  // the loop above.
  EXPECT_EQ(
      admitted.size(), kBurstBytes / chargedWireBytes(*admitted.front()) + 1)
      << "the burst plus the one packet admitted before its size is known is the "
         "most the ceiling allows at once";

  for (int i = 0; i < 10; ++i) {
    auto egressPacket = qp->getNextPacketToSend();
    EXPECT_TRUE(egressPacket == nullptr || egressPacket->packet == nullptr)
        << "the hold must persist: no time has passed for the clock to "
           "advance";
  }

  EXPECT_TRUE(retxTimer.isScheduled(qp->getPacingTimerCallback()))
      << "a fully held visit must arm the wake timer, or idleness after a "
         "hold waits on unrelated work";
}

TEST_F(SenderTest, PacingTimerReleasesHeldNewData) {
  // Keep all TxFlow state on the test thread: no send loop, and the transmit
  // timers pinned so the retransmission timer never fires mid-transfer.
  ScopedSuppressedTxTimers suppressTimers;

  ON_CALL(*rawCongestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100000));
  auto sender = createTestSenderWithFlows(
      mockUDPSocketMaker, LimitedTestSender::kDisableSendLoop);

  qp->setRateLimit(
      QpPacer::RateLimit{.rateBytesPerSec = 1250, .burstBytes = 4096});

  constexpr int kFrames = 32;
  auto wqePayload = createAndPostTestWqe(kFrames);
  qp->startProcessingWqes();
  ASSERT_TRUE(qp->waitForWqesToBePosted(1))
      << "precondition: the send must reach its Tag, or there is no work to "
         "hold";

  auto admitted = collectAdmittedPackets(*qp);
  ASSERT_FALSE(admitted.empty())
      << "precondition: the burst must admit packets, or the hold below is "
         "vacuous";
  auto held = qp->getNextPacketToSend();
  ASSERT_TRUE(held == nullptr || held->packet == nullptr)
      << "precondition: the burst must be exhausted, or the release below "
         "releases no hold";

  // Tests cannot move the protocol clock, so raise the rate: the rescaled wait
  // ends the hold without a sleep.
  qp->setRateLimit(
      QpPacer::RateLimit{.rateBytesPerSec = 1'000'000'000, .burstBytes = 4096});

  // Fire the wake the held visit armed, then read: the visit it triggers must
  // release new data.
  (*qp->getPacingTimerCallback())();
  std::unique_ptr<struct EgressPacket> released;
  for (int i = 0; i < 10000 && released == nullptr; ++i) {
    auto egressPacket = qp->getNextPacketToSend();
    if (egressPacket != nullptr && egressPacket->packet != nullptr) {
      released = std::move(egressPacket);
    }
  }
  ASSERT_TRUE(released != nullptr)
      << "a held queue pair with no other traffic relies on this wake to "
         "send again; the raised rate must have expired the hold";
  EXPECT_EQ(released->rxmitType, EgressPacket::RxmitType::None)
      << "no frame was lost, so the released packet must be new data rather "
         "than a retransmission";
}

TEST_F(SenderTest, ZeroBurstTakesOneSendBatch) {
  ScopedSuppressedTxTimers suppressTimers;

  ON_CALL(*rawCongestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100000));
  constexpr uint32_t kSendBatch = 8;
  auto sender = std::make_unique<LimitedTestSender>(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kDisableSendLoop,
      kSendBatch);
  qp->setupFlows(1, 1, *sender);

  qp->setRateLimit(
      QpPacer::RateLimit{.rateBytesPerSec = 1250, .burstBytes = 0});

  constexpr int kFrames = 96;
  auto wqePayload = createAndPostTestWqe(kFrames);
  qp->startProcessingWqes();
  ASSERT_TRUE(qp->waitForWqesToBePosted(1))
      << "precondition: the send must reach its Tag, or there is no work to "
         "hold";

  auto admitted = collectAdmittedPackets(*qp);
  ASSERT_FALSE(admitted.empty())
      << "precondition: the default burst must admit packets, or the count "
         "below is vacuous";
  EXPECT_EQ(
      admitted.size(),
      kSendBatch * qp->getMtu() / chargedWireBytes(*admitted.front()) + 1)
      << "a zero burst must take one send batch of full-size frames, so a "
         "paced queue pair still fills a send batch rather than splitting it "
         "across pacer wakes";
}

TEST_F(SenderTest, ARateLimitSetBeforeTheFlowsTakesTheirSendBatch) {
  qp->setRateLimit(
      QpPacer::RateLimit{.rateBytesPerSec = 1250, .burstBytes = 0});
  constexpr uint32_t kSendBatch = 8;
  auto sender = std::make_unique<LimitedTestSender>(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kDisableSendLoop,
      kSendBatch);
  qp->setupFlows(1, 1, *sender);

  EXPECT_EQ(qp->getEffectiveRateLimit().burstBytes, kSendBatch * qp->getMtu())
      << "a limit installed before the flows must take its default burst from "
         "their send batch, or it keeps the burst of a one-packet batch";
}

TEST_F(SenderTest, PacingHoldDoesNotGateLossRecovery) {
  ScopedSuppressedTxTimers suppressTimers;

  ON_CALL(*rawCongestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100000));
  auto sender = createTestSenderWithFlows(
      mockUDPSocketMaker, LimitedTestSender::kDisableSendLoop);

  qp->setRateLimit(
      QpPacer::RateLimit{.rateBytesPerSec = 1250, .burstBytes = 4096});

  constexpr int kFrames = 8;
  auto wqePayload = createAndPostTestWqe(kFrames);
  qp->startProcessingWqes();
  ASSERT_TRUE(qp->waitForWqesToBePosted(1))
      << "precondition: the send must reach its Tag, or the loss below has no "
         "frame to recover";

  auto admitted = collectAdmittedPackets(*qp);
  ASSERT_EQ(admitted.size(), 4u)
      << "precondition: the burst must admit four frames and hold the other "
         "four, so the loss below is recovered while new data is held";
  auto* flow = qp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);

  // The second admitted frame is lost.
  const uint16_t lostFsn = dataHeaderOf(*admitted[1]).getFsn();
  flow->processAckPacket(
      sackAck(dataHeaderOf(*admitted[0]).getFsn(), dataHeaderOf(*admitted[2])));
  ASSERT_GT(flow->getNumPendingRetxPackets(), 0u)
      << "precondition: the SACK hole must queue the lost frame for "
         "retransmission";

  auto egressPacket = qp->getNextPacketToSend();
  ASSERT_TRUE(egressPacket && egressPacket->packet)
      << "a retransmission held behind new data would stall loss recovery; it "
         "is charged instead, so the average rate still holds";
  EXPECT_EQ(dataHeaderOf(*egressPacket).getFsn(), lostFsn)
      << "the released packet must be the lost frame; new data stays held "
         "until the pacer's next send time";
  EXPECT_FALSE(qp->getTag(kMetaRoceInitialTag)->isInErrorState())
      << "a paced hold must not fail the work it is holding";

  auto held = qp->getNextPacketToSend();
  EXPECT_TRUE(held == nullptr || held->packet == nullptr)
      << "with loss recovery drained, only the pacer holds new data";
}

TEST_F(SenderTest, PacingReachesRetransmissionsOnOtherFlows) {
  ScopedSuppressedTxTimers suppressTimers;

  ON_CALL(*rawCongestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100000));
  // Rotation is the controller's default: each send advances to the next
  // flow, spreading the burst across both flows, two frames each.
  auto sender = std::make_unique<LimitedTestSender>(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kDisableSendLoop);
  qp->setupFlows(2, 2, *sender);

  qp->setRateLimit(
      QpPacer::RateLimit{.rateBytesPerSec = 1250, .burstBytes = 4096});

  constexpr int kFrames = 8;
  auto wqePayload = createAndPostTestWqe(kFrames);
  qp->startProcessingWqes();
  ASSERT_TRUE(qp->waitForWqesToBePosted(1))
      << "precondition: the send must reach its Tag, or the loss below has no "
         "frame to recover";

  auto admitted = collectAdmittedPackets(*qp);
  ASSERT_EQ(admitted.size(), 4u)
      << "precondition: the burst must admit four frames and hold the rest, "
         "so the loss below is recovered while new data is held";
  std::vector<const DataHeader*> flow1Frames;
  for (const auto& egressPacket : admitted) {
    if (egressPacket->packet->getBaseHeader().getFlowId() == 1) {
      flow1Frames.push_back(&dataHeaderOf(*egressPacket));
    }
  }
  ASSERT_EQ(flow1Frames.size(), 2u)
      << "precondition: rotation must put two of the admitted frames on flow "
         "1, so a lost first frame leaves a SACK hole";
  auto* flow1 = qp->getTxFlowById(1);
  ASSERT_NE(flow1, nullptr);

  // Flow 1's first frame is lost, so the receiver holds no frame of flow 1
  // cumulatively.
  const uint16_t lostFsn = flow1Frames[0]->getFsn();
  const uint16_t noneCumulative = lostFsn - 1;
  flow1->processAckPacket(sackAck(noneCumulative, *flow1Frames[1]));
  ASSERT_GT(flow1->getNumPendingRetxPackets(), 0u)
      << "precondition: the SACK hole must queue flow 1's lost frame for "
         "retransmission";

  auto egressPacket = qp->getNextPacketToSend();
  ASSERT_TRUE(egressPacket && egressPacket->packet)
      << "the pacer holds the QP's new data, so the visit must rotate past "
         "flow 0 to flow 1's exempt retransmission";
  EXPECT_EQ(egressPacket->packet->getBaseHeader().getFlowId(), 1)
      << "only flow 1 has loss to recover while the pacer holds new data";
  EXPECT_EQ(dataHeaderOf(*egressPacket).getFsn(), lostFsn)
      << "the released packet must be flow 1's lost frame";
}

TEST_F(SenderTest, RcnHintFromFramelessAckPacesTheQp) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_rcn_pacing_multiplier = 2;
  ScopedSuppressedTxTimers suppressTimers;

  ON_CALL(*rawCongestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100000));
  auto sender = createTestSenderWithFlows(
      mockUDPSocketMaker, LimitedTestSender::kDisableSendLoop);

  constexpr int kFrames = 8;
  auto wqePayload = createAndPostTestWqe(kFrames);
  qp->startProcessingWqes();
  ASSERT_TRUE(qp->waitForWqesToBePosted(1))
      << "precondition: the send must reach its Tag, or the acks below "
         "acknowledge no frames";
  auto admitted = collectAdmittedPackets(*qp);
  ASSERT_EQ(admitted.size(), 8u)
      << "precondition: with no limit installed the whole WQE must go, so "
         "the sack below can open a hole";
  auto* flow = qp->getTxFlowById(0);
  ASSERT_NE(flow, nullptr);
  auto* firstPacket = dynamic_cast<DataPacket*>(admitted.front()->packet.get());
  ASSERT_NE(firstPacket, nullptr);
  const uint32_t sentTsNs = firstPacket->getDataHeader().getTimestamp();

  // Sack frames 4 and 5 while leaving the frontier unacked: maxAckdFsn runs
  // ahead of sndUna, which is what lets the next ack return no frames.
  BitVector<AckHeader::kAckTrackerBits> sackAhead;
  sackAhead.setBit(3);
  sackAhead.setBit(4);
  flow->processAckPacket(
      AckHeader::AckHeaderBuilder()
          .setTag(kMetaRoceInitialTag)
          .setCumulativeFsn(0)
          .setMaxRcvdFsn(5)
          .setFsnBitVector(sackAhead)
          .setAckStatus(AckStatus::ACK)
          .setTimestamp(sentTsNs)
          .setRateHints(0)
          .build());
  EXPECT_FALSE(qp->isRateLimited())
      << "a zero hint is reserved, so the setup ack must leave the pacer "
         "unlimited";

  // This ack covers only frame 1, unacked but below the acked frontier: it
  // returns no frames, yet still reports the receiver's latest share.
  flow->processAckPacket(
      AckHeader::AckHeaderBuilder()
          .setTag(kMetaRoceInitialTag)
          .setCumulativeFsn(0)
          .setMaxRcvdFsn(1)
          .setAckStatus(AckStatus::ACK)
          .setTimestamp(sentTsNs)
          .setRateHints(100)
          .build());
  EXPECT_TRUE(qp->isRateLimited())
      << "a frameless ack must still move the hint, or a quiet receiver's "
         "share change would never reach the pacer";
  const auto effective = qp->getEffectiveRateLimit();
  EXPECT_EQ(effective.rateBytesPerSec, 25'000'000'000ULL)
      << "the hint must be scaled from Gbps to bytes and by the multiplier, "
         "or the queue pair paces at a share the receiver never reported";
  EXPECT_EQ(effective.burstBytes, qp->getSender().getSendBatch() * qp->getMtu())
      << "an RCN-only ceiling takes the default burst, one send batch of "
         "full-size frames, so pacing does not split a send batch";
}

TEST_F(SenderTest, NakDoesNotClearRcnHint) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_rcn_pacing_multiplier = 2;
  ScopedSuppressedTxTimers suppressTimers;
  ON_CALL(*rawCongestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100000));
  auto sender = std::make_unique<LimitedTestSender>(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kDisableSendLoop);
  // The NAK goes to flow 1 because the sender ignores a flow ID NAK for flow 0.
  qp->setupFlows(2, 2, *sender);
  auto wqePayload = createAndPostTestWqe(1);
  qp->startProcessingWqes();
  ASSERT_TRUE(qp->waitForWqesToBePosted(1))
      << "precondition: the send must reach its Tag, or the NAK names no frame";
  auto* flow = qp->getTxFlowById(1);
  ASSERT_NE(flow, nullptr);
  auto sent = flow->getNextPacketToSend();
  ASSERT_NE(sent, nullptr);
  const DataHeader& nackedFrame = dataHeaderOf(*sent);

  qp->updateRcnHintGbps(100);
  ASSERT_TRUE(qp->isRateLimited())
      << "precondition: the hint must program the pacer before the NAK";
  flow->processAckPacket(
      AckHeader::AckHeaderBuilder()
          .setTag(kMetaRoceInitialTag)
          .setCumulativeFsn(nackedFrame.getFsn())
          .setMaxRcvdFsn(nackedFrame.getFsn())
          .setCumulRespDeliveredMsn(nackedFrame.getMsn())
          .setAckStatus(AckStatus::NAK_FLOW_ID_ERROR)
          .setTimestamp(nackedFrame.getTimestamp())
          .setRateHints(0)
          .build());
  EXPECT_TRUE(qp->isRateLimited())
      << "a NAK's zero hint is reserved, so error handling must leave the "
         "installed ceiling alone";
  EXPECT_EQ(qp->getEffectiveRateLimit().rateBytesPerSec, 25'000'000'000ULL)
      << "the NAK must leave the earlier hint's ceiling in place";
}

TEST_F(SenderTest, ZeroMultiplierDisablesRcnTerm) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_rcn_pacing_multiplier = 0;
  qp->updateRcnHintGbps(100);
  EXPECT_EQ(qp->getEffectiveRateLimit().rateBytesPerSec, 0ULL)
      << "multiplier 0 disables the RCN term: hints arrive but the pacer "
         "stays unlimited";
}

TEST_F(SenderTest, DefaultMultiplierAppliesRcnTerm) {
  // Reads the shipped default, so this test leaves the flag unset.
  qp->updateRcnHintGbps(100);
  EXPECT_EQ(qp->getEffectiveRateLimit().rateBytesPerSec, 25'000'000'000ULL)
      << "the multiplier defaults to 2, so hints pace a queue pair without "
         "configuration";
}

TEST_F(SenderTest, EffectiveRateIsMinOfVerbsAndRcn) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_rcn_pacing_multiplier = 2;

  qp->setRateLimit(
      QpPacer::RateLimit{.rateBytesPerSec = 1'000'000'000, .burstBytes = 4096});
  qp->updateRcnHintGbps(100); // 25 GB/s: above the verbs limit.
  auto effective = qp->getEffectiveRateLimit();
  EXPECT_EQ(effective.rateBytesPerSec, 1'000'000'000ULL)
      << "the ceiling is the lower input, or a generous hint would override "
         "the limit the caller installed";
  EXPECT_EQ(effective.burstBytes, 4096u)
      << "the caller's max_burst_sz must apply while its rate binds";

  qp->setRateLimit(
      QpPacer::RateLimit{
          .rateBytesPerSec = 100'000'000'000ULL, .burstBytes = 8192});
  qp->updateRcnHintGbps(1); // 250 MB/s: below the verbs limit.
  effective = qp->getEffectiveRateLimit();
  EXPECT_EQ(effective.rateBytesPerSec, 250'000'000ULL)
      << "the ceiling is the lower input, or a generous caller limit would "
         "ignore the receiver's reported share";
  EXPECT_EQ(effective.burstBytes, 8192u)
      << "the caller's max_burst_sz must hold while the RCN term sets the "
         "rate, or a hint would discard it";
}

TEST_F(SenderTest, RcnTermTakesTheBurstOfAnUnlimitedVerbsLimit) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_rcn_pacing_multiplier = 2;

  qp->setRateLimit(
      QpPacer::RateLimit{.rateBytesPerSec = 0, .burstBytes = 4096});
  qp->updateRcnHintGbps(1);
  const auto effective = qp->getEffectiveRateLimit();
  EXPECT_EQ(effective.rateBytesPerSec, 250'000'000ULL)
      << "a zero caller rate lifts only the caller's ceiling, so the RCN term "
         "must still pace";
  EXPECT_EQ(effective.burstBytes, 4096u)
      << "the caller's max_burst_sz describes the receiver whichever input "
         "sets the rate, so a zero caller rate must not discard it";
}

TEST_F(SenderTest, RcnDeactivationRestoresVerbsLimit) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_rcn_pacing_multiplier = 2;

  qp->setRateLimit(
      QpPacer::RateLimit{
          .rateBytesPerSec = 100'000'000'000ULL, .burstBytes = 4096});
  qp->updateRcnHintGbps(1); // 250 MB/s: below the caller's limit.
  ASSERT_EQ(qp->getEffectiveRateLimit().rateBytesPerSec, 250'000'000ULL)
      << "precondition: the RCN term must bind before deactivation, or "
         "restoring the caller's limit cannot be observed";
  qp->updateRcnActiveState(1);
  qp->checkRcnActiveOnWqeCompletion();
  EXPECT_EQ(qp->getEffectiveRateLimit().rateBytesPerSec, 100'000'000'000ULL)
      << "clearing the hint must restore the caller's limit, or the queue "
         "pair stays at the receiver's stale share";

  qp->setRateLimit(QpPacer::RateLimit{.rateBytesPerSec = 0, .burstBytes = 0});
  qp->updateRcnHintGbps(50);
  ASSERT_TRUE(qp->isRateLimited())
      << "precondition: the hint must program the pacer before deactivation";
  qp->updateRcnActiveState(1);
  qp->checkRcnActiveOnWqeCompletion();
  EXPECT_EQ(qp->getEffectiveRateLimit().rateBytesPerSec, 0ULL)
      << "with no caller limit, a stale hint must not keep pacing a queue "
         "pair the receiver stopped limiting";
}

TEST_F(SenderTest, MinSleepFollowsTimerResolution) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_rcn_pacing_multiplier = 2;

  qp->updateRcnHintGbps(100);
  EXPECT_EQ(qp->getEffectiveRateLimit().minSleepNs, retxTimer.minResolutionNs())
      << "an implicit burst takes the timer's minimum wake resolution so "
         "pacing waits shorter than a timer tick do not arm wake timers";
  EXPECT_EQ(retxTimer.minResolutionNs(), 200'000ULL)
      << "a system-clock HighResTimer reports the wheel timer's 200 us tick "
         "interval";

  qp->setRateLimit(
      QpPacer::RateLimit{.rateBytesPerSec = 0, .burstBytes = 4096});
  EXPECT_EQ(qp->getEffectiveRateLimit().minSleepNs, retxTimer.minResolutionNs())
      << "an explicit verbs burst still stacks with the timer's minimum wake "
         "resolution so short waits do not stall on a coarse timer";
}

TEST_F(SenderTest, MinSleepFlagOverridesTimerResolution) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_pacer_min_sleep_us = 50;

  qp->setRateLimit(
      QpPacer::RateLimit{.rateBytesPerSec = 1'000'000'000, .burstBytes = 4096});
  EXPECT_EQ(qp->getEffectiveRateLimit().minSleepNs, 50'000ULL)
      << "a nonzero flag sets min sleep in place of the timer resolution";
}

TEST_F(SenderTest, SendLoopWithDropModifier) {
  const auto mockUDPSocketMakerWModifier = [](folly::EventBase* evb) {
    // modification_times = 1000 to ensure all the retx will be dropped as well
    const auto jsonStr = R"({
        "name": "test_modifier",
        "type": "drop",
        "filter": {
            "direction": "tx",
            "packet_type": "data",
            "fields": {"fsn": 2, "path_id": 0, "dst_qp": 100}
        },
        "modification_times": 1000
    })";

    auto modifierConfig =
        ModifierConfig::buildModifierConfigFromJson(folly::parseJson(jsonStr));
    auto modifier = std::make_unique<DropModifier>(std::move(modifierConfig));
    return std::make_pair(
        std::make_unique<NiceMock<MockUDPSocket>>(evb), std::move(modifier));
  };

  auto sender = createTestSenderWithFlows(mockUDPSocketMakerWModifier);
  auto socket = getTestSocket(sender.get());

  // create a path
  const auto flowId = 0;

  ON_CALL(*rawCongestionController, getAvailableWindowSize(flowId))
      .WillByDefault(Return(1));

  const int frames = 11;
  auto wqePayload = createAndPostTestWqe(frames);
  std::mutex mtx;
  std::condition_variable cv;
  folly::F14FastSet<uint16_t> sentFsns;

  EXPECT_CALL(*socket, write(_, _))
      .Times(AtLeast(10))
      .WillRepeatedly(
          [&](const folly::SocketAddress&,
              const std::unique_ptr<folly::IOBuf>& buf) {
            folly::io::Cursor cursor(buf.get());

            BaseHeader baseHeader(cursor);

            DataHeader dataHeader(cursor);
            const auto fsn = dataHeader.getFsn();
            EXPECT_NE(fsn, 2)
                << "Packet with fsn=2 has to be dropped by the modifier";
            {
              std::lock_guard<std::mutex> lock(mtx);
              sentFsns.insert(fsn);
              cv.notify_one();
            }
            return buf.get()->computeChainDataLength();
          });

  qp->startProcessingWqes();

  // Poll until WQEs have been processed into Tags.
  ASSERT_TRUE(qp->waitForWqesToBePosted(1));

  {
    std::unique_lock<std::mutex> lock(mtx);
    while (sentFsns.size() != 10) { // 11 fsns except fsn = 2
      cv.wait(lock, [&sentFsns]() { return sentFsns.size() == 10; });
    }
  }

  sender = nullptr;
}

std::string sequenceToString(std::deque<uint16_t> dq) {
  std::string ret;
  for (auto it = dq.begin(); it != dq.end(); ++it) {
    if (it != dq.begin()) {
      ret += " ";
    }
    ret += fmt::format("{}", *it);
  }
  return ret;
}
/*
 * This tests sends 10 packets on a single path and use reorder modifier to
 * delay sending packet with fsn=3. This tests verifies that fsn=4 is sent right
 * after fsn=2 and fsn=3 is eventually sent.
 */
TEST_F(SenderTest, SendLoopWithTimeBasedReorderModifier) {
  const int kExpectedDelayUs = 3000; // update in value below.
  const auto mockUDPSocketMakerWModifier = [](folly::EventBase* evb) {
    // modification_times = 5; retx would be delayed as well.
    // delay is 3ms since few-ms delays are possible
    // in stress testing
    const auto jsonStr = R"({
        "name": "test_modifier",
        "type": "reorder",
        "filter": {
            "direction": "tx",
            "packet_type": "data",
            "fields": {"fsn": 3, "path_id": 0, "dst_qp": 100}
        },
        "modification_times": 5,
        "distance": {
            "unit": "time_us",
            "value": 3000
        }
    })";

    auto modifierConfig =
        ModifierConfig::buildModifierConfigFromJson(folly::parseJson(jsonStr));
    auto modifier =
        std::make_unique<ReorderModifier>(std::move(modifierConfig));
    return std::make_pair(
        std::make_unique<NiceMock<MockUDPSocket>>(evb), std::move(modifier));
  };

  auto sender = createTestSenderWithFlows(mockUDPSocketMakerWModifier);
  auto socket = getTestSocket(sender.get());

  // create a path
  const auto flowId = 0;
  ON_CALL(*rawCongestionController, getAvailableWindowSize(flowId))
      .WillByDefault(Return(1));

  const int frames = 10;
  auto wqePayload = createAndPostTestWqe(frames);

  std::mutex mtx;
  std::condition_variable cv;
  folly::F14FastSet<uint16_t> sentFsns;
  std::deque<uint16_t> actualSendOrderFsns = {};

  // The test will confirm that delayed packet 3 doesn't appear
  // before start of experiment plus delay in microseconds.
  std::chrono::microseconds startUs;

  uint16_t lastSentFsn = static_cast<uint16_t>(-1);
  EXPECT_CALL(*socket, write(_, _))
      .Times(AtLeast(10))
      .WillRepeatedly([&](const folly::SocketAddress&,
                          const std::unique_ptr<folly::IOBuf>& buf) {
        folly::io::Cursor cursor(buf.get());

        BaseHeader baseHeader(cursor);

        DataHeader dataHeader(cursor);

        const auto fsn = dataHeader.getFsn();

        std::lock_guard<std::mutex> lock(mtx);
        actualSendOrderFsns.push_back(fsn);

        if (fsn == 3) {
          // confirm that fsn 3 was sent at least delay after start.
          const auto nowUs =
              std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::high_resolution_clock::now().time_since_epoch());
          const auto delayUs = (nowUs - startUs).count();
          // 0.9x tolerance for timer jitter
          EXPECT_GT(delayUs, 0.9 * kExpectedDelayUs)
              << " fsn 3 should not arrive before " << kExpectedDelayUs
              << "us after start; received ("
              << sequenceToString(actualSendOrderFsns) << ")";
        }
        sentFsns.insert(fsn);
        lastSentFsn = fsn;
        if (sentFsns.size() >= 10) {
          cv.notify_one();
        }
        return buf.get()->computeChainDataLength();
      });

  startUs = std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::high_resolution_clock::now().time_since_epoch());

  qp->startProcessingWqes();

  // Poll until WQEs have been processed into Tags.
  ASSERT_TRUE(qp->waitForWqesToBePosted(1));

  {
    std::unique_lock<std::mutex> lock(mtx);
    while (sentFsns.size() != 10) {
      cv.wait(lock, [&sentFsns]() { return sentFsns.size() == 10; });
    }
  }

  // the LimitedTestSender in this test has a time based reorder modifier; the
  // timer must be destroyed or cancelled to prevent it from firing
  // after the test completes.
  sender = nullptr;
}

/*
 * This tests sends 10 packets on a single path and use reorder modifier to
 * delay sending packet with fsn=3 by 3 packets. Then it verifies that fsn=3
 * is sent right after fsn=6.
 */
TEST_F(SenderTest, SendLoopWithPacketBasedReorderModifier) {
  const auto mockUDPSocketMakerWModifier = [](folly::EventBase* evb) {
    const auto jsonStr = R"({
        "name": "test_modifier",
        "type": "reorder",
        "filter": {
            "direction": "tx",
            "packet_type": "data",
            "fields": {"fsn": 3, "path_id": 0, "dst_qp": 100}
        },
        "modification_times": 5,
        "distance": {
            "unit": "packet",
            "value": 3
        }
    })";

    auto modifierConfig =
        ModifierConfig::buildModifierConfigFromJson(folly::parseJson(jsonStr));
    auto modifier =
        std::make_unique<ReorderModifier>(std::move(modifierConfig));
    return std::make_pair(
        std::make_unique<NiceMock<MockUDPSocket>>(evb), std::move(modifier));
  };
  auto sender = createTestSenderWithFlows(mockUDPSocketMakerWModifier);
  auto socket = getTestSocket(sender.get());

  // create a path
  const auto flowId = 0;
  ON_CALL(*rawCongestionController, getAvailableWindowSize(flowId))
      .WillByDefault(Return(1));

  const int frames = 10;
  auto wqePayload = createAndPostTestWqe(frames);

  std::mutex mtx;
  std::condition_variable cv;
  std::deque<uint16_t> expectedSendOrderFsns = {0, 1, 2, 4, 5, 6, 3, 7, 8, 9};
  std::deque<uint16_t> actualSendOrderFsns = {};
  folly::F14FastSet<uint16_t> sentFsns;

  EXPECT_CALL(*socket, write(_, _))
      .Times(AtLeast(10))
      .WillRepeatedly([&](const folly::SocketAddress&,
                          const std::unique_ptr<folly::IOBuf>& buf) {
        folly::io::Cursor cursor(buf.get());

        BaseHeader baseHeader(cursor);

        DataHeader dataHeader(cursor);
        const auto fsn = dataHeader.getFsn();

        {
          std::lock_guard<std::mutex> lock(mtx);

          actualSendOrderFsns.push_back(fsn);
          // ignore retransmissions when comparing order to expected.
          if (!sentFsns.contains(fsn)) {
            sentFsns.insert(fsn);
            if (expectedSendOrderFsns.size() > 0) {
              EXPECT_EQ(fsn, expectedSendOrderFsns.front())
                  << "Actual order: (" << sequenceToString(actualSendOrderFsns)
                  << ") Remaining expected: ("
                  << sequenceToString(expectedSendOrderFsns) << ")";
              ;
              expectedSendOrderFsns.pop_front();
            }
          } else {
            EXPECT_TRUE(dataHeader.getIsRetransmit())
                << "we have already seen fsn " << fsn
                << " but the packet was not marked as a retransmission";
          }
          cv.notify_one();
        }
        return buf.get()->computeChainDataLength();
      });

  // start wqe processing only after the mock is in place.
  qp->startProcessingWqes();

  // Poll until WQEs have been processed into Tags.
  ASSERT_TRUE(qp->waitForWqesToBePosted(1));

  {
    std::unique_lock<std::mutex> lock(mtx);
    while (expectedSendOrderFsns.size() != 0) {
      cv.wait(lock, [&expectedSendOrderFsns]() {
        return expectedSendOrderFsns.size() == 0;
      });
    }
  }
  sender = nullptr;
}

/*
 * This test sends 10 packets on a single path and uses duplicate modifier to
 * duplicate packets with a delay. It verifies that the original packets are
 * sent immediately and the duplicates are sent after the delay.
 */
TEST_F(SenderTest, SendLoopWithDuplicateModifier) {
  const int kExpectedDelayUs = 3000;
  const auto mockUDPSocketMakerWModifier = [](folly::EventBase* evb) {
    const auto jsonStr = R"({
        "name": "test_modifier",
        "type": "duplicate",
        "filter": {
            "direction": "tx",
            "packet_type": "data",
            "fields": {"fsn": 3, "path_id": 0, "dst_qp": 100}
        },
        "modification_times": 1,
        "delay_us": 3000
    })";

    auto modifierConfig =
        ModifierConfig::buildModifierConfigFromJson(folly::parseJson(jsonStr));
    auto modifier =
        std::make_unique<DuplicateModifier>(std::move(modifierConfig));
    return std::make_pair(
        std::make_unique<NiceMock<MockUDPSocket>>(evb), std::move(modifier));
  };

  auto sender = createTestSenderWithFlows(mockUDPSocketMakerWModifier);
  auto socket = getTestSocket(sender.get());

  // create a path
  const auto flowId = 0;
  ON_CALL(*rawCongestionController, getAvailableWindowSize(flowId))
      .WillByDefault(Return(1));

  const int frames = 10;
  auto wqePayload = createAndPostTestWqe(frames);

  std::mutex mtx;
  std::condition_variable cv;
  folly::F14FastSet<uint16_t> sentFsns;
  std::map<uint16_t, std::vector<std::chrono::microseconds>> fsnTimestamps;

  EXPECT_CALL(*socket, write(_, _))
      .Times(
          AtLeast(11)) // At least 10 original packets + 1 duplicate for fsn=3
      .WillRepeatedly([&](const folly::SocketAddress&,
                          const std::unique_ptr<folly::IOBuf>& buf) {
        folly::io::Cursor cursor(buf.get());

        BaseHeader baseHeader(cursor);

        DataHeader dataHeader(cursor);

        const auto fsn = dataHeader.getFsn();
        const auto nowUs =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::high_resolution_clock::now().time_since_epoch());

        std::lock_guard<std::mutex> lock(mtx);
        sentFsns.insert(fsn);
        fsnTimestamps[fsn].push_back(nowUs);

        // If we've seen fsn=3 twice (original + duplicate)
        if (fsn == 3 && fsnTimestamps[fsn].size() == 2) {
          // Verify the duplicate was sent after the delay
          const auto delayUs =
              (fsnTimestamps[fsn][1] - fsnTimestamps[fsn][0]).count();
          EXPECT_GT(
              delayUs,
              0.9 * kExpectedDelayUs) // Reduced from 0.9 to 0.35
              << "Duplicate packet for fsn=3 should arrive at least "
              << (0.9 * kExpectedDelayUs) << "us after the original";
        }
        if (fsnTimestamps[3].size() == 2 && fsnTimestamps.size() == 10) {
          // we're done, both a duplicate for fsn=3 has been seen, and
          // all the packets have arrived.
          cv.notify_one();
        }
        return buf.get()->computeChainDataLength();
      });

  qp->startProcessingWqes();

  // Poll until WQEs have been processed into Tags.
  ASSERT_TRUE(qp->waitForWqesToBePosted(1));

  {
    std::unique_lock<std::mutex> lock(mtx);
    // Wait until we've seen the duplicate for fsn=3
    cv.wait_for(
        lock,
        std::chrono::milliseconds(kExpectedDelayUs * 10 / 1000),
        [&fsnTimestamps]() { return fsnTimestamps[3].size() >= 2; });

    // Verify we got the duplicate
    EXPECT_GE(fsnTimestamps[3].size(), 2)
        << "Expected to see fsn=3 at least twice (original + duplicate)";
  }

  // The LimitedTestSender in this test has a duplicate modifier with a timer;
  // the timer must be destroyed or cancelled to prevent it from firing
  // after the test completes.
  sender = nullptr;
}

/*
 * Tests that getNextSocketIdToAssignFromAddrs() properly cycles through local
 * addresses for socket creation when creating multiple sockets.
 */
TEST_F(SenderTest, MultipleAddressesRoundRobinSocketCreation) {
  const folly::IPAddress addr1("fc00::10");
  const folly::IPAddress addr2("fc00::20");
  const folly::IPAddress addr3("fc00::30");

  std::vector<folly::IPAddress> localAddrs = {addr1, addr2, addr3};

  // Create a custom socket maker that tracks which addresses are used
  struct TestSocketMaker {
    std::vector<folly::IPAddress> usedAddresses;

    std::pair<std::unique_ptr<folly::AsyncUDPSocket>, std::unique_ptr<Modifier>>
    operator()(folly::EventBase* evb) {
      return std::make_pair(
          std::make_unique<NiceMock<MockUDPSocket>>(evb), nullptr);
    }
  };

  TestSocketMaker testSocketMaker;

  // Use a lambda that captures testSocketMaker to track socket creation
  auto socketMakerWithTracking = [&testSocketMaker](folly::EventBase* evb) {
    return testSocketMaker(evb);
  };

  LimitedTestSender sender(
      arbiter,
      socketMakerWithTracking,
      kMetaRoceSendToPort,
      LimitedTestSender::kEnableSendLoop);
  sender.setLimitNumSockets(LimitedTestSender::kMaxSocketsNoLimit);

  // Create several sockets
  std::vector<uint16_t> socketIds;
  for (int i = 0; i < 2 * Sender::kMaxNumSockets; i++) {
    auto socketId = sender.selectSendChannelId(
        localAddrs[i % localAddrs.size()], ibv_gid_entry{});
    socketIds.push_back(socketId);
  }

  // Verify all socket IDs are unique until we hit the max
  std::set<uint16_t> uniqueSocketIds(socketIds.begin(), socketIds.end());
  EXPECT_EQ(uniqueSocketIds.size(), static_cast<int>(Sender::kMaxNumSockets));
}

/*
 * Tests that when socket limit is reached, getNextSocketIdToAssignFromAddrs()
 * returns a socket bound to one of the provided addresses.
 */
TEST_F(SenderTest, SocketLimitReturnsBoundAddress) {
  const folly::IPAddress addr1("fc00::10");
  const folly::IPAddress addr2("fc00::20");
  const folly::IPAddress addr3("fc00::30");
  const folly::IPAddress addr4("fc00::40");

  std::vector<folly::IPAddress> initialAddrs = {addr1, addr2, addr3};
  std::vector<folly::IPAddress> newAddrs = {
      addr2, addr4}; // addr2 overlaps, addr4 is new

  LimitedTestSender sender(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kEnableSendLoop);
  sender.setLimitNumSockets(LimitedTestSender::kMaxSocketsNoLimit);

  // First, create enough sockets to reach the limit using addr1, addr2, addr3
  std::vector<uint16_t> initialSocketIds;
  for (int i = 0; i < Sender::kMaxNumSockets; i++) {
    auto socketId = sender.selectSendChannelId(
        initialAddrs[i % initialAddrs.size()], ibv_gid_entry{});
    initialSocketIds.push_back(socketId);
  }

  // Verify we created exactly kMaxNumSockets unique sockets
  std::set<uint16_t> uniqueInitialIds(
      initialSocketIds.begin(), initialSocketIds.end());
  EXPECT_EQ(uniqueInitialIds.size(), static_cast<int>(Sender::kMaxNumSockets));

  // Now when we request a socket with newAddrs (containing addr2 and addr4),
  // it should return a socket bound to addr2 (since addr2 was used in initial
  // creation)
  auto socketIdForNewAddrs0 =
      sender.selectSendChannelId(newAddrs[0], ibv_gid_entry{});

  // The returned socket ID should be one of the existing sockets (<
  // kMaxNumSockets)
  EXPECT_LT(socketIdForNewAddrs0, Sender::kMaxNumSockets);

  // Attempting to create another socket with a new address should throw an
  // exception
  EXPECT_THROW(
      sender.selectSendChannelId(newAddrs[1], ibv_gid_entry{}),
      std::length_error)
      << "a full socket table with no socket on the address cannot serve that "
         "address, and the length error lets a verbs caller report ENOSPC";
}

/*
 * Test EAGAIN handling.  Start a wqe with 2 frames; drop the first
 * due to EAGAIN.  Expect transmission after rto.  When RTO fires in
 * fast start, it may not yield a retransmission because we could have
 * sent the next frame.  It might be reasonable to leave fast start on
 * EAGAIN, so this test is not picky about whether first or second
 * packet is sent.
 */
TEST_F(SenderTest, SendEagain) {
  // The slow-receiver default seeds mdev at 250ms, making the first RTO a
  // second; this test waits for a retransmission, not for that RTT model.
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_slow_receiver = false;
  auto sender = createTestSenderWithFlows();
  auto socket = getTestSocket(sender.get());

  // create a path
  const auto flowId = 0;
  ON_CALL(*rawCongestionController, getAvailableWindowSize(flowId))
      .WillByDefault(Return(1));

  std::mutex mtx;
  std::condition_variable cv;
  folly::F14FastSet<uint16_t> sentFsns;

  EXPECT_CALL(*socket, write(_, _))
      .Times(AtLeast(2))
      .WillOnce([&](const folly::SocketAddress&,
                    const std::unique_ptr<folly::IOBuf>&) {
        LOG(INFO) << "returning with EAGAIN";
        errno = EAGAIN;
        return -1;
      })
      .WillRepeatedly([&](const folly::SocketAddress&,
                          const std::unique_ptr<folly::IOBuf>& buf) {
        folly::io::Cursor cursor(buf.get());

        BaseHeader baseHeader(cursor);

        DataHeader dataHeader(cursor);

        const auto fsn = dataHeader.getFsn();
        LOG(INFO) << "writing success fsn:" << fsn;
        {
          std::lock_guard<std::mutex> lock(mtx);
          sentFsns.insert(fsn);
          cv.notify_one();
        }
        return buf.get()->computeChainDataLength();
      });

  const int frames = 2;
  auto wqePayload = createAndPostTestWqe(frames);
  // Stops the send loop before the state its callbacks touch is destroyed.
  SCOPE_EXIT {
    sender = nullptr;
  };

  qp->startProcessingWqes();

  // busy loop until wqe is processed from wqQueue to sendWqeQueue.
  while (qp->getNumPendingWqes() == 0) {
  }

  const int kRunForSeconds = 20;
  auto start = std::chrono::steady_clock::now();
  {
    std::unique_lock<std::mutex> lock(mtx);
    while (std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::steady_clock::now() - start)
                   .count() < kRunForSeconds &&
           sentFsns.size() == 0) {
      cv.wait_for(lock, std::chrono::seconds(kRunForSeconds), [&sentFsns]() {
        return sentFsns.size() >= 1;
      });
    }
  }
}

/*
 * Test EAGAIN handling.  Start a wqe with 2 frames; drop the second
 * due to EAGAIN.  Expect transmission after rto.  To make rto retransmit
 * the second frame, we synthesize an ack for the first.
 */
TEST_F(SenderTest, SendEagainSecond) {
  // The slow-receiver default seeds mdev at 250ms, making the first RTO a
  // second; this test waits for a retransmission, not for that RTT model.
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_slow_receiver = false;
  auto sender = createTestSenderWithFlows();
  auto socket = getTestSocket(sender.get());

  // create a path
  const auto flowId = 0;
  ON_CALL(*rawCongestionController, getAvailableWindowSize(flowId))
      .WillByDefault(Return(1));
  auto flow = qp->getTxFlowById(flowId);

  std::mutex mtx;
  std::condition_variable cv;
  folly::F14FastSet<uint16_t> sentFsns;

  auto deliver = [&](const folly::SocketAddress&,
                     const std::unique_ptr<folly::IOBuf>& buf) {
    folly::io::Cursor cursor(buf.get());

    BaseHeader baseHeader(cursor);

    DataHeader dataHeader(cursor);

    const auto fsn = dataHeader.getFsn();

    // need to ack 0 to prevent getting stuck retransmitting zero.
    if (fsn == 0) {
      const AckHeader ackHeader = AckHeader::AckHeaderBuilder()
                                      .setCumulativeFsn(0)
                                      .setMaxRcvdFsn(0)
                                      .setAckStatus(AckStatus::ACK)
                                      .setTimestamp(dataHeader.getTimestamp())
                                      .build();
      flow->processAckPacket(ackHeader);
    }
    LOG(INFO) << "writing success fsn:" << fsn;
    {
      std::lock_guard<std::mutex> lock(mtx);
      sentFsns.insert(fsn);
      cv.notify_one();
    }
    return buf.get()->computeChainDataLength();
  };

  EXPECT_CALL(*socket, write(_, _))
      // fsn=0 with success, fsn=1 with eagain, fsn=1 with success.
      .Times(AtLeast(3))
      .WillOnce(deliver)
      .WillOnce([&](const folly::SocketAddress&,
                    const std::unique_ptr<folly::IOBuf>&) {
        LOG(INFO) << "returning with EAGAIN";
        errno = EAGAIN;
        return -1;
      })
      .WillRepeatedly(deliver);

  const int frames = 2;
  auto wqePayload = createAndPostTestWqe(frames);
  // Stops the send loop before the state its callbacks touch is destroyed.
  SCOPE_EXIT {
    sender = nullptr;
  };

  qp->startProcessingWqes();

  // busy loop until wqe is processed from wqQueue to sendWqeQueue.
  while (qp->getNumPendingWqes() == 0) {
  }

  const int kRunForSeconds = 20;
  auto start = std::chrono::steady_clock::now();
  {
    std::unique_lock<std::mutex> lock(mtx);
    while (std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::steady_clock::now() - start)
                   .count() < kRunForSeconds &&
           sentFsns.size() < 2) {
      cv.wait_for(lock, std::chrono::seconds(kRunForSeconds), [&sentFsns]() {
        return sentFsns.size() >= 2;
      });
    }
  }
}

/*
 * Test that processAckPacket accepts a one-second-old ACK when
 * FLAGS_libsoftmetaroce_slow is set to true.
 */
TEST_F(SenderTest, ProcessAckPacketAcceptsOldAckWhenSlowFlagIsTrue) {
  bool originalSlowFlag = FLAGS_libsoftmetaroce_slow_receiver;
  FLAGS_libsoftmetaroce_slow_receiver = true;

  // Pure processAckPacket unit test: no send loop, so the test thread owns all
  // TxFlow state.
  auto sender = createTestSenderWithFlows(
      mockUDPSocketMaker, LimitedTestSender::kDisableSendLoop);

  const auto flowId = 0;
  auto flow = qp->getTxFlowById(flowId);

  // Verify that with FLAGS_libsoftmetaroce_slow set and before any packets
  // are sent or ACKs received, computeRtoIntervalUs returns 1-2 seconds
  uint32_t rtoUs = flow->computeRtoIntervalUs();
  EXPECT_GE(rtoUs, 1'000'000)
      << "RTO should be at least 1 second with slow flag";
  EXPECT_LE(rtoUs, 2'000'000)
      << "RTO should be at most 2 seconds with slow flag";

  const auto mtu = qp->getMtu();

  const int frames = 5;
  const uint32_t length = frames * mtu;
  std::unique_ptr<char[]> payload(new char[length]);
  auto wqe = std::make_unique<SendWqe>(
      0 /* workReqId */,
      oneSge(
          payload.get(), /*address*/
          length),
      mtu);

  wqe->setMsn(0);
  wqe->setCsn(0);
  auto& txState = flow->getTxState();

  setupTxStateWithSentPackets(flow, wqe.get(), frames, mtu);
  txState.sndUna = 0;

  // Create an ACK with a timestamp from 1 second ago
  const uint32_t nowNs = getNowNs();
  const uint32_t oldTimestampNs = nowNs - 1'000'000'000;

  const AckHeader ackHeader = AckHeader::AckHeaderBuilder()
                                  .setTag(kMetaRoceInitialTag)
                                  .setCumulativeFsn(frames - 1)
                                  .setMaxRcvdFsn(frames - 1)
                                  .setAckStatus(AckStatus::ACK)
                                  .setTimestamp(oldTimestampNs)
                                  .build();

  // Process the ACK with FLAGS_libsoftmetaroce_slow = true
  flow->processAckPacket(ackHeader);

  EXPECT_EQ(txState.sndUna, frames)
      << "sndUna should advance to 5 because all 5 packets (fsn 0-4) should be "
         "ACKed when FLAGS_libsoftmetaroce_slow is true";

  EXPECT_EQ(txState.tracker.size(), 0)
      << "tracker should be empty after all packets are ACKed";

  FLAGS_libsoftmetaroce_slow_receiver = originalSlowFlag;

  qp = nullptr;
  sender = nullptr;
}

/*
 * Test that processAckPacket ignores a one-second-old ACK when
 * FLAGS_libsoftmetaroce_slow_receiver is set to false.
 */
TEST_F(SenderTest, ProcessAckPacketIgnoresOldAckWhenSlowFlagIsFalse) {
  bool originalSlowFlag = FLAGS_libsoftmetaroce_slow_receiver;
  FLAGS_libsoftmetaroce_slow_receiver = false;

  // Pure processAckPacket unit test: no send loop, so the test thread owns all
  // TxFlow state.
  auto sender = createTestSenderWithFlows(
      mockUDPSocketMaker, LimitedTestSender::kDisableSendLoop);

  const auto flowId = 0;
  auto flow = qp->getTxFlowById(flowId);
  const auto mtu = qp->getMtu();

  const int frames = 5;
  const uint32_t length = frames * mtu;
  std::unique_ptr<char[]> payload(new char[length]);
  auto wqe = std::make_unique<SendWqe>(
      0 /* workReqId */,
      oneSge(
          payload.get(), /*address*/
          length),
      mtu);

  wqe->setMsn(0);
  wqe->setCsn(0);
  auto& txState = flow->getTxState();

  setupTxStateWithSentPackets(flow, wqe.get(), frames, mtu);
  txState.sndUna = 0;

  // Create an ACK with a timestamp from 1 second ago
  const uint32_t nowNs = getNowNs();
  const uint32_t oldTimestampNs = nowNs - 1'000'000'000;

  const AckHeader ackHeader = AckHeader::AckHeaderBuilder()
                                  .setTag(kMetaRoceInitialTag)
                                  .setCumulativeFsn(4)
                                  .setMaxRcvdFsn(4)
                                  .setAckStatus(AckStatus::ACK)
                                  .setTimestamp(oldTimestampNs)
                                  .build();

  // Process the ACK with FLAGS_libsoftmetaroce_slow = false
  flow->processAckPacket(ackHeader);

  EXPECT_EQ(txState.sndUna, 0)
      << "sndUna should remain 0 because the ACK should be ignored when "
         "FLAGS_libsoftmetaroce_slow is false";

  EXPECT_EQ(txState.tracker.size(), frames)
      << "tracker should still contain all 5 packets when ACK is ignored";

  FLAGS_libsoftmetaroce_slow_receiver = originalSlowFlag;

  qp = nullptr;
  sender = nullptr;
}

// Each test starts with kFrames frames in flight, slow-receiver mode off, and
// no RTT sample.
class StaleAckTest : public SenderTest {
 protected:
  static constexpr uint16_t kFrames = 5;

  void SetUp() override {
    SenderTest::SetUp();
    FLAGS_libsoftmetaroce_slow_receiver = false;
    sender_ = createTestSenderWithFlows(
        mockUDPSocketMaker, LimitedTestSender::kDisableSendLoop);
    flow_ = qp->getTxFlowById(0);
    ASSERT_NE(flow_, nullptr);
    const auto mtu = qp->getMtu();
    payload_ = std::make_unique<char[]>(kFrames * mtu);
    wqe_ = std::make_unique<SendWqe>(
        0 /* workReqId */, oneSge(payload_.get(), kFrames * mtu), mtu);
    wqe_->setMsn(0);
    wqe_->setCsn(0);
    setupTxStateWithSentPackets(flow_, wqe_.get(), kFrames, mtu);
  }

  // Processes an ack of every fsn through cumulativeFsn, echoing a timestamp
  // rttNs before now.
  void ackThrough(uint16_t cumulativeFsn, uint32_t rttNs) {
    const uint32_t nowNs = getNowNs();
    flow_->processAckPacket(
        AckHeader::AckHeaderBuilder()
            .setTag(kMetaRoceInitialTag)
            .setCumulativeFsn(cumulativeFsn)
            .setMaxRcvdFsn(cumulativeFsn)
            .setAckStatus(AckStatus::ACK)
            .setTimestamp(nowNs - rttNs)
            .build(),
        nowNs);
  }

  static uint64_t maxRtoLimitNs() {
    return uint64_t{4} * FLAGS_libsoftmetaroce_max_rto_us * kNsPerUs;
  }

  uint64_t rttLimitNs() {
    const auto& txState = flow_->getTxState();
    return (uint64_t{txState.rtt.estRttNs} + txState.rtt.mdevRttNs) *
        kStaleAckRttMultiplier;
  }

  std::string estimatorState() {
    const auto& txState = flow_->getTxState();
    return fmt::format(
        "srtt {}ns, mdev {}ns, sampled {}, sndUna {}",
        txState.rtt.estRttNs,
        txState.rtt.mdevRttNs,
        txState.rtt.sampled,
        txState.sndUna);
  }

  gflags::FlagSaver flagSaver_;
  std::unique_ptr<LimitedTestSender> sender_;
  TxFlow* flow_{nullptr};
  std::unique_ptr<char[]> payload_;
  std::unique_ptr<SendWqe> wqe_;
};

TEST_F(StaleAckTest, FirstAckOlderThanInitialRttLimitSeedsTheEstimator) {
  constexpr uint32_t kRttNs = 300'000'000;
  ASSERT_GT(kRttNs, rttLimitNs())
      << "precondition: the RTT limit from the initial srtt and mdev, "
      << rttLimitNs() << "ns, is shorter than this ack's RTT";
  ASSERT_LT(kRttNs, maxRtoLimitNs())
      << "precondition: the max-RTO limit, " << maxRtoLimitNs()
      << "ns, accepts this ack";

  ackThrough(kFrames - 1, kRttNs);

  const auto& txState = flow_->getTxState();
  EXPECT_EQ(txState.sndUna, kFrames)
      << "a flow with no RTT sample has to accept an ack within the max-RTO "
         "limit; a discard leaves the initial srtt and mdev in place, and "
         "every later ack as old is discarded the same way; "
      << estimatorState();
  EXPECT_EQ(txState.rtt.estRttNs, kRttNs)
      << "the accepted ack's RTT has to reach the estimator, which on a first "
         "sample sets srtt to it (RFC 6298 2.2) so later acks are judged "
         "against the measured path; "
      << estimatorState();
  EXPECT_EQ(txState.rtt.mdevRttNs, kRttNs / 2)
      << "a first sample sets mdev to half the RTT (RFC 6298 2.2); an initial "
         "mdev left in place keeps the RTT limit partly configured; "
      << estimatorState();
}

TEST_F(StaleAckTest, FirstAckOlderThanMaxRtoLimitIsDiscarded) {
  const auto rttNs = static_cast<uint32_t>(maxRtoLimitNs() + 100'000'000);

  ackThrough(kFrames - 1, rttNs);

  const auto& txState = flow_->getTxState();
  EXPECT_EQ(txState.sndUna, 0)
      << "an ack older than 4 * max RTO may report an fsn from before a wrap, "
         "so the max-RTO limit discards it whether or not the flow has an RTT "
         "sample; "
      << estimatorState();
  EXPECT_FALSE(txState.rtt.sampled)
      << "a discarded ack is dropped whole, including its RTT, which must not "
         "become the flow's first sample; "
      << estimatorState();
}

TEST_F(StaleAckTest, AckOlderThanMeasuredRttLimitIsDiscarded) {
  ackThrough(1, 100'000 /* rttNs */);
  const auto& txState = flow_->getTxState();
  ASSERT_TRUE(txState.rtt.sampled)
      << "precondition: the first ack gives the flow an RTT sample; "
      << estimatorState();
  const uint16_t sndUnaAfterSample = txState.sndUna;

  constexpr uint32_t kRttNs = 50'000'000;
  ASSERT_GT(kRttNs, rttLimitNs())
      << "precondition: the RTT limit from the sample, " << rttLimitNs()
      << "ns, is shorter than this ack's RTT";
  ASSERT_LT(kRttNs, maxRtoLimitNs())
      << "precondition: the max-RTO limit, " << maxRtoLimitNs()
      << "ns, accepts this ack, so only the RTT limit can discard it";

  ackThrough(kFrames - 1, kRttNs);

  EXPECT_EQ(txState.sndUna, sndUnaAfterSample)
      << "once the flow has an RTT sample, the RTT limit is the tighter of the "
         "two and has to discard an ack far older than the measured round "
         "trip; "
      << estimatorState();
}

TEST_F(StaleAckTest, ARepeatedAckIsReportedWithItsRateHintButNotItsMark) {
  constexpr uint32_t kRttNs = 100'000;
  constexpr uint32_t kRateHint = 7;
  ackThrough(0, kRttNs);
  ASSERT_EQ(flow_->getTxState().sndUna, 1)
      << "precondition: the first ack returns fsn 0; " << estimatorState();

  CongestionController::AckEvent reported;
  EXPECT_CALL(*rawCongestionController, onPacketAck(0, _))
      .WillOnce(DoAll(
          SaveArg<1>(&reported), Return(CongestionController::AckResult{})));
  const uint32_t nowNs = getNowNs();
  flow_->processAckPacket(
      AckHeader::AckHeaderBuilder()
          .setTag(kMetaRoceInitialTag)
          .setCumulativeFsn(0)
          .setMaxRcvdFsn(0)
          .setAckStatus(AckStatus::ACK)
          .setCnpCE(1)
          .setRateHints(kRateHint)
          .setTimestamp(nowNs - kRttNs)
          .build(),
      nowNs);

  EXPECT_EQ(reported.numAckedPackets, 0)
      << "the first ack already returned fsn 0, so the repeat returns none";
  EXPECT_EQ(reported.numAckedPacketsWithCE, 0)
      << "a mark on an ack that returns no frames would shrink the window "
         "without advancing it";
  EXPECT_EQ(reported.measuredRttNs, 0)
      << "the repeat times the arrival of no frame, so it carries no RTT "
         "sample";
  EXPECT_EQ(reported.rcnDesiredRateGbps, kRateHint)
      << "a receiver may send an ack only to update its rate hint";
}

TEST_F(StaleAckTest, ARepeatedSelectiveAckTakesNoRttSample) {
  constexpr uint32_t kRttNs = 100'000;
  BitVector<AckHeader::kAckTrackerBits> sack;
  sack.setBit(1);
  const auto selectiveAck = [&sack](uint32_t sentAtNs) {
    return AckHeader::AckHeaderBuilder()
        .setTag(kMetaRoceInitialTag)
        .setCumulativeFsn(0xffff)
        .setMaxRcvdFsn(1)
        .setFsnBitVector(sack)
        .setAckStatus(AckStatus::ACK_OUT_OF_ORDER)
        .setTimestamp(sentAtNs)
        .build();
  };
  uint32_t nowNs = getNowNs();
  flow_->processAckPacket(selectiveAck(nowNs - kRttNs), nowNs);
  const auto& txState = flow_->getTxState();
  ASSERT_TRUE(txState.rtt.sampled)
      << "precondition: the first copy returns fsn 1 and times it; "
      << estimatorState();
  const uint32_t srttNs = txState.rtt.estRttNs;
  const uint32_t latestSampleNs = txState.rtt.latestRttSampleNs;

  nowNs = getNowNs();
  flow_->processAckPacket(selectiveAck(nowNs - 5 * kRttNs), nowNs);

  EXPECT_EQ(txState.rtt.estRttNs, srttNs)
      << "a repeat that returns no frames does not time the arrival of any "
         "frame, so it must not move the smoothed RTT; "
      << estimatorState();
  EXPECT_EQ(txState.rtt.latestRttSampleNs, latestSampleNs)
      << "nor may it set the latest sample that bounds the RTO from below";
}

/*
 * A 1 s max RTO puts the max-RTO limit at 4 s, past the 2^32 ns that srtt +
 * mdev reaches after a first sample of about 2.86 s.
 */
class StaleAckLongMaxRtoTest : public StaleAckTest {
 protected:
  void SetUp() override {
    FLAGS_libsoftmetaroce_max_rto_us = 1'000'000;
    StaleAckTest::SetUp();
  }
};

TEST_F(StaleAckLongMaxRtoTest, RttLimitHoldsWhenSrttPlusMdevPassesUint32) {
  // srtt + mdev after this sample is R + R / 2 = 2^32 ns.
  constexpr uint32_t kFirstRttNs = 2'863'311'531;
  ASSERT_LT(kFirstRttNs, maxRtoLimitNs())
      << "precondition: the max-RTO limit, " << maxRtoLimitNs()
      << "ns, accepts the first ack";
  ackThrough(1, kFirstRttNs);
  const auto& txState = flow_->getTxState();
  ASSERT_GT(uint64_t{txState.rtt.estRttNs} + txState.rtt.mdevRttNs, UINT32_MAX)
      << "precondition: the first sample puts srtt + mdev past 32 bits; "
      << estimatorState();

  ackThrough(kFrames - 1, 100'000 /* rttNs */);

  EXPECT_EQ(txState.sndUna, kFrames)
      << "an ack far younger than the measured round trip has to be accepted; "
         "srtt + mdev summed in 32 bits wraps the RTT limit to zero, which "
         "discards every later ack; "
      << estimatorState();
}

/*
 * Repathing: a flow that keeps timing out without an ack moves to another
 * socket, so its retransmission hashes to a different network path.
 */

TEST_F(SenderTest, SendPathShift) {
  // The slow-receiver default seeds mdev at 250ms, making the first RTO a
  // second; this test waits for a retransmission, not for that RTT model.
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_slow_receiver = false;
  // Track whether we've seen the initial send and the retransmission
  std::mutex mtx;
  std::condition_variable cv;
  bool sawInitialSend = false;
  bool sawRetransmit = false;
  uint16_t initialSocketId = 0;
  uint16_t retransmitSocketId = 0;

  // Create a socket maker that sets up write expectations on all sockets
  Qp* qpPtr = qp.get();
  auto customSocketMaker = [&mtx,
                            &cv,
                            &sawInitialSend,
                            &sawRetransmit,
                            &initialSocketId,
                            &retransmitSocketId,
                            qpPtr](folly::EventBase* evb) {
    auto socket = std::make_unique<NiceMock<MockUDPSocket>>(evb);
    ON_CALL(*socket, write(_, _))
        .WillByDefault([&mtx,
                        &cv,
                        &sawInitialSend,
                        &sawRetransmit,
                        &initialSocketId,
                        &retransmitSocketId,
                        qpPtr](
                           const folly::SocketAddress&,
                           const std::unique_ptr<folly::IOBuf>& buf) {
          folly::io::Cursor cursor(buf.get());
          BaseHeader baseHeader(cursor);
          DataHeader dataHeader(cursor);

          std::lock_guard<std::mutex> lock(mtx);
          if (!sawInitialSend) {
            // First packet - record initial socket ID
            sawInitialSend = true;
            initialSocketId = qpPtr->getTxFlowById(0)->getSocketId();
            VLOG(2) << "Initial send on socketId: " << initialSocketId;
          } else if (
              dataHeader.getIsRetransmit() && dataHeader.getIsTimeout()) {
            // This is a timeout-based retransmission - repath should have
            // occurred
            sawRetransmit = true;
            retransmitSocketId = qpPtr->getTxFlowById(0)->getSocketId();
            VLOG(2) << "Retransmit on socketId: " << retransmitSocketId;
            cv.notify_one();
          }

          return buf.get()->computeChainDataLength();
        });
    return std::make_pair(std::move(socket), nullptr);
  };

  // Need multiple sockets to test repath behavior
  auto sender = std::make_unique<LimitedTestSender>(
      arbiter,
      customSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kEnableSendLoop);
  sender->setLimitNumSockets(LimitedTestSender::kMaxSocketsNoLimit);
  qp->setupFlows(1, 1, *sender);

  // ensure the repath threshold is one RTO
  auto old_libsoftmetaroce_rtos_before_repath =
      FLAGS_libsoftmetaroce_rtos_before_repath;
  FLAGS_libsoftmetaroce_rtos_before_repath = 1;

  constexpr uint16_t flowId = 0; // work with flowId zero
  ON_CALL(*rawCongestionController, getAvailableWindowSize(flowId))
      .WillByDefault(Return(1));

  // one frame is enough to get a RTO
  const int frames = 1;

  // create a Send WQE and post it
  const uint32_t length = frames * qp->getMtu();
  std::unique_ptr<char[]> payload(new char[length]);
  ASSERT_TRUE(qp->postWqe(
      kMetaRoceInitialTag,
      std::make_unique<SendWqe>(
          0 /* workReqId */,
          oneSge(
              payload.get(), /*address*/
              length),
          qp->getMtu())));

  qp->startProcessingWqes();
  ASSERT_TRUE(qp->waitForWqesToBePosted(1)); // waits up to 100ms

  // Wait for the retransmit packet (triggered by RTO)
  {
    std::unique_lock<std::mutex> lock(mtx);
    // Wait up to 5s for the RTO retransmission to occur
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&sawRetransmit] {
      return sawRetransmit;
    })) << "Did not see a timeout retransmission";
  }

  // cancel RTX timers
  const auto ntxflows = qp->getNumTxFlows();
  for (auto flownum = 0; flownum < ntxflows; flownum++) {
    auto txp = qp->getTxFlowById(flownum);
    txp->destroyRetransmissionTimer();
  }

  // verify socket on path changed after RTO (repath occurred)
  ASSERT_NE(initialSocketId, retransmitSocketId)
      << "Socket ID should have changed after RTO repath";

  sender = nullptr;

  // restore original flags
  FLAGS_libsoftmetaroce_rtos_before_repath =
      old_libsoftmetaroce_rtos_before_repath;
}

/*
 * Verifies that for a given logical socketId the data and ACK CoS sockets
 * are distinct underlying sockets. This is the structural invariant that
 * lets the sendLoop pick the correct CoS without per-packet setsockopt.
 */
TEST_F(SenderTest, PerCosSocketsAreDistinct) {
  auto sender = createTestSenderWithFlows();
  const auto socketId = sender->selectSendChannelId(localAddr, ibv_gid_entry{});
  const auto* const dataSock =
      sender->getSocketById(socketId, EgressPacket::Kind::Data);
  const auto* const ackSock =
      sender->getSocketById(socketId, EgressPacket::Kind::Ack);
  EXPECT_NE(dataSock, nullptr)
      << "Data CoS socket should exist for every logical socketId";
  EXPECT_NE(ackSock, nullptr)
      << "ACK CoS socket should exist for every logical socketId";
  EXPECT_NE(dataSock, ackSock)
      << "Data and ACK CoS sockets must be distinct so each can carry "
         "its own TOS without per-packet setsockopt";
}

namespace {
// Builds a minimal SEL_ACK EgressPacket for routing tests. Only `kind` and
// `socketToSendOn` are inspected by the sendLoop; the contents of the AckHeader
// are placeholder values.
std::unique_ptr<EgressPacket> makeAckEgressPacket(
    const uint32_t qpNum,
    const uint16_t flowId,
    WireChannel* socket,
    folly::IPAddress remoteAddr) {
  return std::make_unique<EgressPacket>(
      std::make_unique<AckPacket>(
          BaseHeader::BaseHeaderBuilder()
              .setOpcode(
                  BaseHeader::Opcode(
                      BaseHeader::Opcode::OperationType::SEL_ACK))
              .setVersion(kMetaRoceProtocolVersion)
              .setFlowId(flowId)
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
      socket,
      std::move(remoteAddr),
      qpNum,
      EgressPacket::RxmitType::None);
}
} // namespace

// An EgressPacket with kind=Ack must be written to the ACK CoS socket
// only, never to the data CoS socket.
TEST_F(SenderTest, AckPacketRoutesToAckSocket) {
  // The fixture's `qp` was registered with `arbiter` in SetUp(). Drop it
  // so the only QP the arbiter knows about is the synthetic one below.
  qp = nullptr;

  auto sender = std::make_unique<LimitedTestSender>(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kEnableSendLoop);
  sender->setLimitNumSockets(LimitedTestSender::kMaxSocketsNoLimit);
  const auto socketId = sender->selectSendChannelId(localAddr, ibv_gid_entry{});

  auto* const dataSock = dynamic_cast<MockUDPSocket*>(
      sender->getSocketById(socketId, EgressPacket::Kind::Data));
  auto* const ackSock = dynamic_cast<MockUDPSocket*>(
      sender->getSocketById(socketId, EgressPacket::Kind::Ack));
  ASSERT_NE(dataSock, nullptr);
  ASSERT_NE(ackSock, nullptr);

  // The data socket must never see this ACK packet.
  EXPECT_CALL(*dataSock, write(_, _)).Times(0);

  // The ACK socket should see exactly one write. Post a baton on arrival
  // so the test thread can wait deterministically.
  folly::Baton<> ackWritten;
  EXPECT_CALL(*ackSock, write(_, _))
      .Times(1)
      .WillOnce([&](const folly::SocketAddress&,
                    const std::unique_ptr<folly::IOBuf>& buf) {
        ackWritten.post();
        return buf->computeChainDataLength();
      });

  // Register a synthetic QP whose first call yields one kind=Ack packet
  // and subsequent calls return nullptr. The sendLoop coroutine will
  // pick it up, route via socketForKind(...), and write it.
  constexpr uint32_t kSyntheticQpNum = 7;
  constexpr uint16_t kSyntheticFlowId = 0;
  bool delivered = false;
  auto* signal =
      arbiter.addQp(kSyntheticQpNum, [&]() -> std::unique_ptr<EgressPacket> {
        if (delivered) {
          return nullptr;
        }
        delivered = true;
        return makeAckEgressPacket(
            kSyntheticQpNum,
            kSyntheticFlowId,
            sender->getSendSocket(socketId, EgressPacket::Kind::Ack),
            remoteAddr);
      });
  ASSERT_NE(signal, nullptr);
  signal->postSignal();

  EXPECT_TRUE(ackWritten.try_wait_for(std::chrono::seconds(2)))
      << "ACK packet was not written to the ACK socket within 2s";

  sender = nullptr; // Tear down sendLoop before the baton goes out of scope.
}

TEST_F(SenderTest, SingleOwnerTxRingNotAllocatedWhenFlagOff) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_single_owner_tx = false;

  // The ring is allocated at setupFlows from the flag, so bring a fresh QP
  // through it with the flag off.
  qp = nullptr;
  qp = std::make_unique<Qp>(
      10, retxTimer, arbiter, executor, mrs, &cq, &ibvQpStorage);
  qp->addPortPair(localAddr, remoteAddr);
  auto sender = createTestSenderWithFlows(
      mockUDPSocketMaker, LimitedTestSender::kDisableSendLoop);

  EXPECT_FALSE(qp->usesSingleOwnerRxRing())
      << "without single_owner_tx the QP must not allocate the ACK ring, so the "
         "receiver keeps applying ACKs inline";
}

/*
 * The QP-wide lock exists for the mode where the receiver applies ACKs itself,
 * and the sender's visit takes it on every pass. With the hand-off ring there
 * is no second writer to exclude, so the visit must find nothing to take: that
 * is what keeps the default path free of it.
 */
TEST_F(SenderTest, InlineAckLockIsEngagedOnlyWhenTheReceiverAppliesAcks) {
  gflags::FlagSaver flagSaver;

  // The ring is allocated at setupFlows, so each mode needs its own QP.
  FLAGS_libsoftmetaroce_single_owner_tx = true;
  qp = nullptr;
  qp = std::make_unique<Qp>(
      10, retxTimer, arbiter, executor, mrs, &cq, &ibvQpStorage);
  qp->addPortPair(localAddr, remoteAddr);
  auto sender = createTestSenderWithFlows(
      mockUDPSocketMaker, LimitedTestSender::kDisableSendLoop);
  EXPECT_FALSE(qp->lockForInlineAckApply().owns_lock())
      << "with the hand-off ring the sender owns transmit state alone, so its "
         "visit must not pay for a lock with nothing to exclude";

  FLAGS_libsoftmetaroce_single_owner_tx = false;
  qp = nullptr;
  qp = std::make_unique<Qp>(
      10, retxTimer, arbiter, executor, mrs, &cq, &ibvQpStorage);
  EXPECT_TRUE(qp->lockForInlineAckApply().owns_lock())
      << "without the ring a receiver applies ACKs itself, so the visit must "
         "take the lock that keeps the two apart";
}

TEST_F(SenderTest, SingleOwnerTxEnqueuedAckIsAppliedBySenderDrain) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_single_owner_tx = true;

  // The flag above keeps the ring allocated regardless of the default; rebuild
  // the QP to wire the send-loop-disabled sender below (the test thread must be
  // the ring's sole consumer). Reset first so the old QP leaves the arbiter.
  qp = nullptr;
  qp = std::make_unique<Qp>(
      10, retxTimer, arbiter, executor, mrs, &cq, &ibvQpStorage);
  qp->addPortPair(localAddr, remoteAddr);
  qp->setRemoteQpNum(100);
  qp->setMtu(1000);
  qp->setCongestionController(
      std::make_unique<NiceMock<MockCongestionController>>());

  // No send loop: the test thread is the sole consumer of the SPSC ACK ring
  // (it drives getNextPacketToSend directly); a background sender draining the
  // ring concurrently would violate the single-consumer contract.
  auto sender = std::make_unique<LimitedTestSender>(
      arbiter,
      mockUDPSocketMaker,
      kMetaRoceSendToPort,
      LimitedTestSender::kDisableSendLoop);
  qp->setupFlows(1, 1, *sender);
  const uint16_t flowId = 0;
  auto* flow = qp->getTxFlowById(flowId);

  EXPECT_TRUE(qp->usesSingleOwnerRxRing())
      << "single_owner_tx must allocate the ACK ring by setupFlows so the "
         "receiver hands ACKs off instead of applying them inline";

  const uint16_t frames = 5;
  const uint32_t length = frames * qp->getMtu();
  std::unique_ptr<char[]> payload(new char[length]);
  auto wqe =
      std::make_unique<SendWqe>(0, oneSge(payload.get(), length), qp->getMtu());
  wqe->setMsn(0);
  wqe->setCsn(0);
  auto& txState = flow->getTxState();
  setupTxStateWithSentPackets(flow, wqe.get(), frames, qp->getMtu());
  txState.sndUna = 0;

  const AckHeader ackHeader = AckHeader::AckHeaderBuilder()
                                  .setTag(kMetaRoceInitialTag)
                                  .setCumulativeFsn(frames - 1)
                                  .setMaxRcvdFsn(frames - 1)
                                  .setAckStatus(AckStatus::ACK)
                                  .setTimestamp(getNowNs())
                                  .build();

  // Hand the ACK to the QP the way the receiver does: a steady-clock receipt
  // time already in the past, so the receipt-to-process wait is positive.
  {
    const Qp::ReceiveLock recvGuard(qp->receiveLock());
    qp->enqueueReceivedAck(flowId, ackHeader, steadyNowNs() - 1000, recvGuard);
  }

  EXPECT_EQ(txState.sndUna, 0)
      << "enqueueReceivedAck must defer application: the receiver hands the ACK "
         "off without touching TX state";

  // The deferred ACK is applied when the sender drains what was handed off.
  qp->applyHandedOffAcks();

  EXPECT_EQ(txState.sndUna, frames)
      << "the sender drain must apply the deferred ACK, advancing sndUna to all "
         "5 frames -- the same TX state the inline processAckPacket path reaches";
  EXPECT_EQ(txState.tracker.size(), 0)
      << "tracker should be empty once the drained ACK acks every in-flight frame";

  qp = nullptr;
  sender = nullptr;
}

TEST(SendChannelPoolTest, SelectsLeastUsedPairForTheAddressAtCapacity) {
  SourcePortRecorder ports;
  SendChannelPool pool(ports.socketMaker());
  pool.setMaxChannels(3);
  const folly::IPAddress addrA("fc00::1");
  const folly::IPAddress addrB("fc00::2");
  const ibv_gid_entry gid{};
  const auto firstA = pool.selectChannelId(addrA, gid);
  const auto secondA = pool.selectChannelId(addrA, gid);
  const auto onlyB = pool.selectChannelId(addrB, gid);
  ASSERT_NE(firstA, secondA)
      << "precondition: two distinct pairs are available on the first address";

  EXPECT_EQ(pool.selectChannelId(addrB, gid), onlyB)
      << "at capacity, selection must reuse a pair on the requested address";
  const auto firstSelection = pool.selectChannelId(addrA, gid);
  const auto secondSelection = pool.selectChannelId(addrA, gid);
  EXPECT_THAT(
      (std::array{firstSelection, secondSelection}),
      UnorderedElementsAre(firstA, secondA))
      << "charging the first selection must make the other pair least used";
}

TEST(SendChannelPoolTest, AllocatesPerCosPairsAndReusesAtCapacity) {
  SourcePortRecorder ports;
  SendChannelPool pool(ports.socketMaker(), /*parallelSend=*/false);
  pool.setMaxChannels(2);

  const folly::IPAddress addrA("fc00::1");
  const folly::IPAddress addrB("fc00::2");

  const uint16_t idA = pool.selectChannelId(addrA, ibv_gid_entry{});
  const uint16_t idB = pool.selectChannelId(addrB, ibv_gid_entry{});
  EXPECT_NE(idA, idB)
      << "distinct allocations under capacity must receive distinct ids";
  EXPECT_EQ(pool.getAddressFromChannelId(idA), addrA)
      << "channel id must map back to the local address it was bound to";
  EXPECT_EQ(pool.getAddressFromChannelId(idB), addrB)
      << "channel id must map back to the local address it was bound to";

  EXPECT_NE(
      pool.getChannel(idA, EgressPacket::Kind::Data),
      pool.getChannel(idA, EgressPacket::Kind::Ack))
      << "each channel id must own separate data and ACK wire channels";

  EXPECT_EQ(pool.selectChannelId(addrA, ibv_gid_entry{}), idA)
      << "at capacity, a lookup for an existing address must reuse its "
         "channel";
  EXPECT_THROW(
      pool.selectChannelId(folly::IPAddress("fc00::3"), ibv_gid_entry{}),
      std::length_error)
      << "at capacity, an address with no bound channel must fail cleanly";
  EXPECT_EQ(ports.bound.size(), 4u)
      << "two channel pairs bind four UDP source ports (data + ACK each)";
  for (const uint16_t port : ports.bound) {
    EXPECT_GE(port, SourcePortCounter::kFirstPort)
        << "bound source ports must stay in the 49152-65535 range";
  }
}

TEST(SendChannelPoolTest, AlternateChannelCreatesThenRotates) {
  SourcePortRecorder ports;
  SendChannelPool pool(ports.socketMaker(), /*parallelSend=*/false);
  pool.setMaxChannels(2);
  const folly::IPAddress addr("fc00::1");

  const uint16_t first = pool.selectChannelId(addr, ibv_gid_entry{});
  const uint16_t second = pool.getAlternateAckChannel(first);
  ASSERT_NE(second, first)
      << "when capacity remains and one channel exists on the address, "
         "asking for an alternate must create a second channel";
  EXPECT_EQ(pool.getAlternateChannel(second), first)
      << "at capacity, asking for an alternate must rotate to the other "
         "channel on the same address";
  EXPECT_EQ(pool.getAlternateAckChannel(first), second)
      << "ACK alternate lookup must rotate across existing channels without "
         "creating past capacity";
  EXPECT_THROW(pool.getSocketByIdForTest(2), std::out_of_range)
      << "an unallocated channel id must throw out_of_range";
}

TEST(SendChannelPoolTest, LazyAlternateKeepsTheOriginalUdpProfile) {
  constexpr uint32_t kTestGidType = 0xFFFF'FF00;
  static std::vector<uint32_t> interfaces;
  static const bool registered = [] {
    auto profile = defaultEgressRegistry().getProfile(kGidTypeMetaRoceUdp);
    profile.makeEncapsulation =
        [makeEncapsulation =
             std::move(profile.makeEncapsulation)](const ibv_gid_entry& entry) {
          interfaces.push_back(entry.ndev_ifindex);
          return makeEncapsulation(entry);
        };
    return defaultEgressRegistry().registerProfile(
        kTestGidType, std::move(profile));
  }();
  ASSERT_TRUE(registered)
      << "precondition: a distinct UDP profile can observe the GID entry";
  interfaces.clear();

  SourcePortRecorder ports;
  SendChannelPool pool(ports.socketMaker());
  pool.setMaxChannels(2);
  const folly::IPAddress addr("fc00::1");
  const ibv_gid_entry gid{.gid_type = kTestGidType, .ndev_ifindex = 7};
  const auto first = pool.selectChannelId(addr, gid);
  ASSERT_THAT(interfaces, ElementsAre(7u, 7u))
      << "precondition: the initial DATA and ACK channels use the test profile";
  interfaces.clear();

  const auto alternate = pool.getAlternateAckChannel(first);

  EXPECT_NE(alternate, first)
      << "the single-pair group has room to create an alternate";
  EXPECT_THAT(interfaces, ElementsAre(7u, 7u))
      << "repath must build both alternate channels with the original profile "
         "and interface";
}

TEST(SendChannelPoolTest, SetMaxChannelsCapsSubsequentAllocations) {
  SourcePortRecorder ports;
  SendChannelPool pool(ports.socketMaker());
  pool.setMaxChannels(1);

  const folly::IPAddress addr("fc00::1");
  const uint16_t id = pool.selectChannelId(addr, ibv_gid_entry{});
  EXPECT_EQ(pool.getAlternateChannel(id), id)
      << "with maxChannels set to 1, alternate lookup must keep the single "
         "channel";

  pool.setMaxChannels(2);
  EXPECT_NE(pool.getAlternateChannel(id), id)
      << "raising maxChannels must allow creating a second channel";
}

TEST(SendChannelPoolTest, AlternateChannelRotatesOnFdFreeUdpBackend) {
  std::vector<uint16_t> boundPorts;
  class FdFreeUdpDatagramSocket final : public DatagramSocket {
   public:
    explicit FdFreeUdpDatagramSocket(std::vector<uint16_t>& boundPorts)
        : boundPorts_(boundPorts) {}
    void resumeRead(ReadHandler*) override {}
    void pauseRead() override {}
    ssize_t write(const folly::SocketAddress&, std::unique_ptr<folly::IOBuf>)
        override {
      return 0;
    }
    void bind(const folly::SocketAddress& address) override {
      boundPorts_.push_back(address.getPort());
    }
    void close() override {}

   private:
    std::vector<uint16_t>& boundPorts_;
  };

  SendChannelPool pool(
      [&boundPorts](folly::EventBase*) -> DatagramSocketWithModifier {
        return {std::make_unique<FdFreeUdpDatagramSocket>(boundPorts), nullptr};
      },
      /*parallelSend=*/false);
  pool.setMaxChannels(2);

  const folly::IPAddress addr("fc00::1");
  const uint16_t first = pool.selectChannelId(addr, ibv_gid_entry{});
  ASSERT_EQ(pool.getSocketByIdForTest(first), nullptr)
      << "precondition: fd-free backend has no AsyncUDPSocket";

  const uint16_t second = pool.getAlternateChannel(first);
  ASSERT_NE(second, first)
      << "alternate data channel selection must still allocate a second "
         "channel on a UDP-profile fd-free backend when getSocket() is null";
  EXPECT_EQ(pool.getAlternateAckChannel(second), first)
      << "alternate ACK channel selection must rotate across existing fd-free "
         "UDP channels";

  ASSERT_EQ(boundPorts.size(), 4u)
      << "two channel pairs bind four UDP source ports (data + ACK each)";
  EXPECT_EQ(std::set<uint16_t>(boundPorts.begin(), boundPorts.end()).size(), 4u)
      << "rotating channels must bind distinct source ports";
}

TEST(SenderSendWaiterTest, WaitsBeforeClaimingAndTimestampingFrame) {
  class RecordingDatagramSocket final : public DatagramSocket {
   public:
    explicit RecordingDatagramSocket(size_t& writeCount)
        : writeCount_(writeCount) {}
    void resumeRead(ReadHandler*) override {}
    void pauseRead() override {}
    ssize_t write(
        const folly::SocketAddress&,
        std::unique_ptr<folly::IOBuf> data) override {
      ++writeCount_;
      return static_cast<ssize_t>(data->computeChainDataLength());
    }
    void bind(const folly::SocketAddress&) override {}
    void close() override {}

   private:
    size_t& writeCount_;
  };

  size_t writeCount = 0;
  QpArbiter arbiter, ackArbiter;
  folly::ManualExecutor executor;
  folly::coro::Baton gate;
  int waitCalls = 0;
  Sender sender(
      arbiter,
      ackArbiter,
      [&writeCount](folly::EventBase*) -> DatagramSocketWithModifier {
        return {std::make_unique<RecordingDatagramSocket>(writeCount), nullptr};
      },
      Sender::kDefaultSendToPort,
      /*numSendingThreads=*/1,
      /*sendBatch=*/4,
      folly::getKeepAliveToken(executor),
      [&gate, &waitCalls]() -> folly::coro::movable_task<bool> {
        ++waitCalls;
        if (waitCalls == 1) {
          co_await gate;
          co_return true;
        }
        co_return false;
      });

  const folly::IPAddress localAddr("fc00::1");
  const folly::IPAddress remoteAddr("fc00::2");
  const uint16_t socketId =
      sender.selectSendChannelId(localAddr, ibv_gid_entry{});
  WireChannel* channel =
      sender.getSendSocket(socketId, EgressPacket::Kind::Data);
  ASSERT_NE(channel, nullptr);

  uint32_t currentTick = 10;
  uint32_t stampedTick = 0;
  int claimCalls = 0;
  auto* ready =
      arbiter.addQp(10, [&]() -> std::unique_ptr<struct EgressPacket> {
        ++claimCalls;
        if (claimCalls > 1) {
          return nullptr;
        }
        stampedTick = currentTick;
        auto pkt = std::make_unique<DataPacket>(
            BaseHeader::BaseHeaderBuilder()
                .setOpcode(
                    BaseHeader::Opcode(BaseHeader::Opcode::OperationType::SEND))
                .setVersion(kMetaRoceProtocolVersion)
                .setFlowId(0)
                .setDstQp(20)
                .setSrcQp(10)
                .build(),
            DataHeader::DataHeaderBuilder()
                .setFsn(0)
                .setUna(0)
                .setTag(0)
                .setPosn(0)
                .setMsn(1)
                .setCsn(0)
                .setTimestamp(stampedTick)
                .build(),
            nullptr,
            0);
        return std::make_unique<struct EgressPacket>(
            std::move(pkt),
            channel,
            remoteAddr,
            10,
            EgressPacket::RxmitType::None);
      });
  ASSERT_NE(ready, nullptr);
  ready->postSignal();

  executor.drain();
  EXPECT_EQ(waitCalls, 1)
      << "the send loop must enter the waiter on the supplied executor";
  EXPECT_EQ(claimCalls, 0)
      << "a closed send waiter must stop the loop before claiming or building "
         "a frame";
  EXPECT_EQ(writeCount, 0u)
      << "no frame may be written while the send waiter holds the loop";

  currentTick = 42;
  gate.post();
  executor.drain();

  EXPECT_EQ(claimCalls, 1)
      << "opening the send waiter must allow the loop to claim the ready frame";
  EXPECT_EQ(stampedTick, 42u)
      << "the frame must be built and stamped after the gate opens, not before";
  EXPECT_EQ(writeCount, 1u)
      << "the claimed frame must be written to the channel backend";
  EXPECT_EQ(waitCalls, 2)
      << "after one frame, the loop must re-enter the waiter before claiming "
         "again";
  EXPECT_EQ(sender.getSendBatch(), 1u)
      << "a send waiter must force one packet per claim";
  folly::coro::blockingWait(ackArbiter.shutdown());
  executor.drain();
  arbiter.removeQp(10);
}

TEST(SenderSendWaiterTest, FalseWaiterEndsLoopWithoutClaiming) {
  QpArbiter arbiter, ackArbiter;
  folly::ManualExecutor executor;
  int claimCalls = 0;
  auto* ready = arbiter.addQp(
      10, [&claimCalls]() -> std::unique_ptr<struct EgressPacket> {
        ++claimCalls;
        return nullptr;
      });
  ASSERT_NE(ready, nullptr);
  ready->postSignal();

  Sender sender(
      arbiter,
      ackArbiter,
      defaultUdpDatagramSocketMaker(),
      Sender::kDefaultSendToPort,
      /*numSendingThreads=*/1,
      /*sendBatch=*/1,
      folly::getKeepAliveToken(executor),
      []() -> folly::coro::movable_task<bool> { co_return false; });

  executor.drain();
  EXPECT_EQ(claimCalls, 0)
      << "returning false from the send waiter must stop the loop before "
         "claiming from the arbiter";
  folly::coro::blockingWait(ackArbiter.shutdown());
  executor.drain();
  arbiter.removeQp(10);
}

TEST(SenderSendWaiterTest, ParallelSenderDrainsDataAndAckArbiters) {
  std::atomic<size_t> dataWrites{0};
  std::atomic<size_t> ackWrites{0};
  folly::Baton<> dataDone;
  folly::Baton<> ackDone;

  class CountingDatagramSocket final : public DatagramSocket {
   public:
    CountingDatagramSocket(
        std::atomic<size_t>& writes,
        folly::Baton<>& done,
        size_t target)
        : writes_(writes), done_(done), target_(target) {}
    void resumeRead(ReadHandler*) override {}
    void pauseRead() override {}
    ssize_t write(
        const folly::SocketAddress&,
        std::unique_ptr<folly::IOBuf> data) override {
      if (writes_.fetch_add(1, std::memory_order_acq_rel) + 1 == target_) {
        done_.post();
      }
      return static_cast<ssize_t>(data->computeChainDataLength());
    }
    void bind(const folly::SocketAddress&) override {}
    void close() override {}

   private:
    std::atomic<size_t>& writes_;
    folly::Baton<>& done_;
    size_t target_;
  };

  // Declared before Sender so callbacks and arbiters outlive ~Sender's join
  // even if an assertion returns early.
  ConcurrentQpArbiter dataArbiter;
  QpArbiter ackArbiter;
  const folly::IPAddress remoteAddr("fc00::2");
  WireChannel* dataChannel = nullptr;
  WireChannel* ackChannel = nullptr;
  int dataRemaining = 2;
  int ackRemaining = 2;
  size_t socketsMade = 0;

  Sender sender(
      dataArbiter,
      ackArbiter,
      [&](folly::EventBase*) -> DatagramSocketWithModifier {
        // SendChannelPool makes Data first (even), then Ack (odd) per channel.
        const bool isAck = (socketsMade++ % 2) == 1;
        return {
            std::make_unique<CountingDatagramSocket>(
                isAck ? ackWrites : dataWrites,
                isAck ? ackDone : dataDone,
                /*target=*/2),
            nullptr};
      },
      Sender::kDefaultSendToPort,
      /*numSendingThreads=*/2u,
      /*sendBatch=*/1u);

  const folly::IPAddress localAddr("fc00::1");
  const uint16_t socketId =
      sender.selectSendChannelId(localAddr, ibv_gid_entry{});
  dataChannel = sender.getSendSocket(socketId, EgressPacket::Kind::Data);
  ackChannel = sender.getSendSocket(socketId, EgressPacket::Kind::Ack);
  ASSERT_NE(dataChannel, nullptr);
  ASSERT_NE(ackChannel, nullptr);

  auto makeFrame = [&remoteAddr](WireChannel* channel, uint32_t timestamp) {
    auto pkt = std::make_unique<DataPacket>(
        BaseHeader::BaseHeaderBuilder()
            .setOpcode(
                BaseHeader::Opcode(BaseHeader::Opcode::OperationType::SEND))
            .setVersion(kMetaRoceProtocolVersion)
            .setFlowId(0)
            .setDstQp(20)
            .setSrcQp(10)
            .build(),
        DataHeader::DataHeaderBuilder()
            .setFsn(0)
            .setUna(0)
            .setTag(0)
            .setPosn(0)
            .setMsn(1)
            .setCsn(0)
            .setTimestamp(timestamp)
            .build(),
        nullptr,
        0);
    return std::make_unique<struct EgressPacket>(
        std::move(pkt), channel, remoteAddr, 10, EgressPacket::RxmitType::None);
  };

  auto* dataReady = dataArbiter.addQp(
      10, [&, makeFrame]() -> std::unique_ptr<struct EgressPacket> {
        if (dataRemaining-- <= 0) {
          return nullptr;
        }
        return makeFrame(dataChannel, 1);
      });
  auto* ackReady = ackArbiter.addQp(
      10, [&, makeFrame]() -> std::unique_ptr<struct EgressPacket> {
        if (ackRemaining-- <= 0) {
          return nullptr;
        }
        return makeFrame(ackChannel, 2);
      });
  ASSERT_NE(dataReady, nullptr);
  ASSERT_NE(ackReady, nullptr);

  dataReady->postSignal();
  ackReady->postSignal();

  ASSERT_TRUE(dataDone.try_wait_for(std::chrono::seconds(5)))
      << "parallel data send threads must drain the data arbiter";
  ASSERT_TRUE(ackDone.try_wait_for(std::chrono::seconds(5)))
      << "the ACK send thread must drain the ACK arbiter";
  EXPECT_EQ(dataWrites.load(), 2u) << "data loop must emit all queued frames";
  EXPECT_EQ(ackWrites.load(), 2u) << "ACK loop must emit all queued frames";
}

TEST(
    SendChannelPoolTest,
    TrySelectChannelIdReusesExistingChannelBeforeCreating) {
  SourcePortRecorder ports;
  auto baseMaker = ports.socketMaker();
  bool failCreation = false;
  size_t makerCalls = 0;
  SendChannelPool pool(
      [&failCreation, &makerCalls, baseMaker = std::move(baseMaker)](
          folly::EventBase* evb) {
        ++makerCalls;
        if (failCreation) {
          throw std::runtime_error("injected socket creation failure");
        }
        return baseMaker(evb);
      },
      /*parallelSend=*/false);
  pool.setMaxChannels(4);

  const folly::IPAddress addrA("fc00::1");
  const folly::IPAddress addrB("fc00::2");
  const folly::IPAddress addrC("fc00::3");
  const ibv_gid_entry gid{};

  const uint16_t idA = pool.selectChannelId(addrA, gid);
  const size_t makerCallsAfterA = makerCalls;

  failCreation = true;
  EXPECT_EQ(pool.trySelectChannelId(addrA, gid), idA)
      << "trySelectChannelId must reuse an already-bound channel on addrA even "
         "below capacity when creating a new socket would fail";
  EXPECT_EQ(makerCalls, makerCallsAfterA)
      << "reusing an existing channel must not invoke the socket maker";
  EXPECT_EQ(pool.trySelectChannelId(addrB, gid), std::nullopt)
      << "creation failure on an unbound address must return nullopt without "
         "throwing";

  failCreation = false;
  const auto createdB = pool.trySelectChannelId(addrB, gid);
  ASSERT_TRUE(createdB.has_value())
      << "unbound address must create a channel when capacity allows";
  EXPECT_NE(*createdB, idA)
      << "the newly bound channel on addrB must be distinct from addrA";
  EXPECT_EQ(pool.getAddressFromChannelId(*createdB), addrB)
      << "the newly bound channel must map to addrB";

  pool.setMaxChannels(2);
  EXPECT_EQ(pool.trySelectChannelId(addrC, gid), std::nullopt)
      << "at capacity, an unbound address must return nullopt without throwing";
}

TEST(
    SendChannelPoolTest,
    TrySelectChannelIdDistinguishesProfilesAtSameAddress) {
  constexpr uint32_t kProfileAGidType = 0xFFFF'FF10;
  constexpr uint32_t kProfileBGidType = 0xFFFF'FF11;
  static std::vector<std::pair<uint32_t, uint32_t>> createdProfiles;
  static const bool registered = [] {
    auto makeProfile = [](uint32_t gidType) {
      auto profile = defaultEgressRegistry().getProfile(kGidTypeMetaRoceUdp);
      profile.makeEncapsulation =
          [gidType, makeEncapsulation = std::move(profile.makeEncapsulation)](
              const ibv_gid_entry& entry) {
            createdProfiles.emplace_back(gidType, entry.ndev_ifindex);
            return makeEncapsulation(entry);
          };
      return defaultEgressRegistry().registerProfile(
          gidType, std::move(profile));
    };
    return makeProfile(kProfileAGidType) && makeProfile(kProfileBGidType);
  }();
  ASSERT_TRUE(registered)
      << "precondition: two distinct UDP profiles can observe GID entries";
  createdProfiles.clear();

  SourcePortRecorder ports;
  SendChannelPool pool(ports.socketMaker(), /*parallelSend=*/false);
  pool.setMaxChannels(4);

  const folly::IPAddress sharedAddr("fc00::1");
  const ibv_gid_entry gidA{.gid_type = kProfileAGidType, .ndev_ifindex = 1};
  const ibv_gid_entry gidB{.gid_type = kProfileBGidType, .ndev_ifindex = 1};
  const ibv_gid_entry gidAOtherIf{
      .gid_type = kProfileAGidType, .ndev_ifindex = 2};

  const uint16_t idA = pool.selectChannelId(sharedAddr, gidA);
  createdProfiles.clear();

  const auto idB = pool.trySelectChannelId(sharedAddr, gidB);
  ASSERT_TRUE(idB.has_value())
      << "a different gid_type at the same IP must create a matching channel "
         "when capacity allows";
  EXPECT_NE(*idB, idA)
      << "trySelectChannelId must not reuse a channel from another gid_type at "
         "the same IP";
  EXPECT_THAT(
      createdProfiles,
      ElementsAre(
          std::pair{kProfileBGidType, 1u}, std::pair{kProfileBGidType, 1u}))
      << "both DATA and ACK channels must be built with profile B";

  createdProfiles.clear();
  const auto idAOtherIf = pool.trySelectChannelId(sharedAddr, gidAOtherIf);
  ASSERT_TRUE(idAOtherIf.has_value())
      << "a different ndev_ifindex at the same IP must create a matching "
         "channel when capacity allows";
  EXPECT_NE(*idAOtherIf, idA)
      << "trySelectChannelId must not reuse a channel from another "
         "ndev_ifindex at the same IP";
  EXPECT_THAT(
      createdProfiles,
      ElementsAre(
          std::pair{kProfileAGidType, 2u}, std::pair{kProfileAGidType, 2u}))
      << "both DATA and ACK channels must be built with interface 2";

  createdProfiles.clear();
  EXPECT_EQ(pool.trySelectChannelId(sharedAddr, gidA), idA)
      << "matching (localAddr, gid_type, ndev_ifindex) must reuse its bound "
         "channel";
  EXPECT_TRUE(createdProfiles.empty())
      << "exact endpoint match must reuse without building another channel";

  pool.setMaxChannels(3);
  const ibv_gid_entry gidBOtherIf{
      .gid_type = kProfileBGidType, .ndev_ifindex = 2};
  EXPECT_THROW(pool.selectChannelId(sharedAddr, gidBOtherIf), std::length_error)
      << "at capacity, selectChannelId must reject an unmatched profile and "
         "interface at sharedAddr";
  EXPECT_EQ(pool.trySelectChannelId(sharedAddr, gidBOtherIf), std::nullopt)
      << "at capacity, trySelectChannelId must return nullopt for an unmatched "
         "profile and interface at sharedAddr";
}

TEST(SendChannelPoolTest, BuiltInUdpReusesChannelAcrossDifferentIfindexes) {
  SourcePortRecorder ports;
  SendChannelPool pool(ports.socketMaker(), /*parallelSend=*/false);
  pool.setMaxChannels(1);

  const folly::IPAddress sharedAddr("fc00::1");
  const ibv_gid_entry udpIf1{
      .gid_type = kGidTypeMetaRoceUdp, .ndev_ifindex = 1};
  const ibv_gid_entry udpIf2{
      .gid_type = kGidTypeMetaRoceUdp, .ndev_ifindex = 2};
  const ibv_gid_entry unknownFallbackIf3{.gid_type = 0, .ndev_ifindex = 3};

  const uint16_t id = pool.selectChannelId(sharedAddr, udpIf1);
  EXPECT_EQ(pool.selectChannelId(sharedAddr, udpIf2), id)
      << "at capacity, built-in UDP setup must reuse the bound IP channel "
         "across different ndev_ifindex values";
  EXPECT_EQ(pool.trySelectChannelId(sharedAddr, udpIf2), id)
      << "built-in UDP failover must reuse the bound IP channel across "
         "different ndev_ifindex values";
  EXPECT_EQ(pool.trySelectChannelId(sharedAddr, unknownFallbackIf3), id)
      << "unregistered gid_type falling back to built-in UDP must share its "
         "canonical IP channel";
}

} // namespace libsoftmetaroce
