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

#include <folly/IPAddress.h>
#include <folly/SocketAddress.h>
#include <folly/Synchronized.h>
#include <folly/container/F14Map.h>
#include <folly/io/IOBufQueue.h>
#include <folly/io/async/AsyncSocketException.h>
#include <folly/io/async/EventBase.h>
#include <gflags/gflags.h>
#include <gmock/gmock-actions.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/ControlSender.h>
#include <libsoftmetaroce/Ecn.h>
#include <libsoftmetaroce/IngressPacket.h>
#include <libsoftmetaroce/PingController.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/Receiver.h>
#include <libsoftmetaroce/SocketReceiveLoop.h>
#include <libsoftmetaroce/UdpEncapsulation.h>
#include <libsoftmetaroce/codec/BaseHeader.h>
#include <libsoftmetaroce/codec/DataHeader.h>
#include <libsoftmetaroce/codec/Packet.h>
#include <libsoftmetaroce/modifier/Modifier.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>
#include <atomic>
#include <cstring>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

using namespace testing;

namespace libsoftmetaroce {
namespace {

constexpr uint16_t kMetaRoceBindToPort = 0xace;
constexpr uint16_t kMetaRoceSendToPort = 0xace;

std::pair<std::unique_ptr<folly::AsyncUDPSocket>, std::unique_ptr<Modifier>>
mockUDPSocketMaker(folly::EventBase* evb) {
  return std::make_pair(
      std::make_unique<NiceMock<MockUDPSocket>>(evb), nullptr);
}

std::unique_ptr<DataPacket> buildTestDataPacket(
    uint32_t srcQp,
    uint32_t dstQp,
    uint16_t flowId,
    uint16_t fsn,
    uint16_t msn) {
  auto baseHeader =
      BaseHeader::BaseHeaderBuilder()
          .setOpcode(
              BaseHeader::Opcode(BaseHeader::Opcode::OperationType::SEND))
          .setVersion(kMetaRoceProtocolVersion)
          .setFlowId(flowId)
          .setDstQp(dstQp)
          .setSrcQp(srcQp)
          .build();
  auto dataHeader = DataHeader::DataHeaderBuilder()
                        .setFsn(fsn)
                        .setUna(fsn)
                        .setPosn(0)
                        .setMsn(msn)
                        .build();
  return std::make_unique<DataPacket>(
      std::move(baseHeader), std::move(dataHeader));
}

std::unique_ptr<folly::IOBuf> frameForUdp(const Packet& packet) {
  folly::IOBufQueue framed{folly::IOBufQueue::cacheChainLength()};
  {
    folly::io::QueueAppender appender(&framed, packet.getSizeBytes());
    packet.serialize(appender);
  }
  UdpEncapsulation udpEncap;
  udpEncap.frameOutgoing(framed, std::nullopt);
  auto wireBytes = framed.move();
  wireBytes->coalesce();
  return wireBytes;
}

class TrackingMockSocket : public NiceMock<MockUDPSocket> {
 public:
  TrackingMockSocket(
      folly::EventBase* evb,
      std::vector<folly::SocketAddress>& boundAddresses,
      std::vector<folly::EventBase*>& socketEventBases)
      : NiceMock<MockUDPSocket>(evb),
        boundAddresses_(boundAddresses),
        socketEventBases_(socketEventBases) {
    socketEventBases_.push_back(evb);
    ON_CALL(*this, bindImpl(::testing::_))
        .WillByDefault([this](const folly::SocketAddress& address) {
          boundAddresses_.push_back(address);
        });
  }

 private:
  std::vector<folly::SocketAddress>& boundAddresses_;
  std::vector<folly::EventBase*>& socketEventBases_;
};

// A receive modifier that holds the packet so a test can release it from a
// thread other than the reader thread.
class HoldingReceiveModifier final : public Modifier {
 public:
  explicit HoldingReceiveModifier(folly::Function<void()>& release)
      : Modifier(
            std::make_unique<ModifierConfig>(
                ModifierConfig::ModifierType::Unknown,
                ModifierConfig::ModifierFilter(
                    ModifierConfig::ModifierFilter::Direction::Rx,
                    ModifierConfig::ModifierFilter::PacketType::Data,
                    folly::F14FastMap<std::string, FieldConditions>{}),
                /*modificationTimes=*/std::nullopt)),
        release_(release) {}

  ssize_t modifyTxPacket(SendPacketFn&, std::unique_ptr<TxPacketWithMetadata>)
      override {
    ADD_FAILURE() << "the modifier only acts on receive";
    return -1;
  }

  void modifyRxPacket(
      ReceivePacketFn& receivePacketFn,
      std::unique_ptr<IngressPacket> ingressPacket) override {
    release_ = [&receivePacketFn, held = std::move(ingressPacket)]() mutable {
      receivePacketFn(std::move(held));
    };
  }

  void onPacketSent() override {}

  [[nodiscard]] bool mayDeferReceive() const noexcept override {
    return true;
  }

 private:
  folly::Function<void()>& release_;
};

class SocketReceiveLoopTest : public ::testing::Test {
 protected:
  SocketReceiveLoop::SocketMaker makeTrackingSocketMaker() {
    return [this](folly::EventBase* evb) {
      return std::make_pair(
          std::make_unique<TrackingMockSocket>(
              evb, boundAddresses_, socketEventBases_),
          nullptr);
    };
  }

  std::unique_ptr<Receiver> makeReceiver(
      Receiver::ReplySender replySender = {}) {
    if (!replySender) {
      replySender = [](const folly::IPAddress&,
                       const ibv_gid_entry&,
                       const folly::SocketAddress&,
                       std::unique_ptr<Packet>) {};
    }
    return std::make_unique<Receiver>(
        qpNumToQp_,
        *pingController_,
        kMetaRoceSendToPort,
        std::move(replySender));
  }

  folly::Synchronized<folly::F14FastMap<uint32_t, std::unique_ptr<Qp>>>
      qpNumToQp_;
  std::unique_ptr<ControlSender> controlSender_{
      std::make_unique<ControlSender>(mockUDPSocketMaker)};
  std::unique_ptr<PingController> pingController_{
      std::make_unique<PingController>(*controlSender_, kMetaRoceSendToPort)};
  std::vector<folly::SocketAddress> boundAddresses_;
  std::vector<folly::EventBase*> socketEventBases_;
};

TEST_F(SocketReceiveLoopTest, CreateLoopWithMultipleAddresses) {
  std::vector<folly::IPAddress> localAddrs = {
      folly::IPAddress("fc00::1"),
      folly::IPAddress("fc00::2"),
      folly::IPAddress("fc00::3"),
  };

  auto receiver = makeReceiver();
  auto loop = std::make_unique<SocketReceiveLoop>(
      localAddrs, *receiver, makeTrackingSocketMaker(), kMetaRoceBindToPort);

  EXPECT_TRUE(loop->hasLocalAddress(folly::IPAddress("fc00::1")))
      << "the loop must track every local address passed at construction";
  EXPECT_TRUE(loop->hasLocalAddress(folly::IPAddress("fc00::2")))
      << "the loop must track every local address passed at construction";
  EXPECT_TRUE(loop->hasLocalAddress(folly::IPAddress("fc00::3")))
      << "the loop must track every local address passed at construction";
  EXPECT_FALSE(loop->hasLocalAddress(folly::IPAddress("fc00::99")))
      << "an address not bound on the loop must report absent";

  ASSERT_EQ(boundAddresses_.size(), 3u)
      << "one receive socket must be bound per local address";
  std::set<std::string> expectedAddrs = {"fc00::1", "fc00::2", "fc00::3"};
  std::set<std::string> actualAddrs;
  for (const auto& addr : boundAddresses_) {
    EXPECT_EQ(addr.getPort(), kMetaRoceBindToPort)
        << "every receive socket must bind the configured MetaRoCE port";
    actualAddrs.insert(addr.getIPAddress().str());
  }
  EXPECT_EQ(actualAddrs, expectedAddrs)
      << "each configured GID address must have its own bound socket";

  ASSERT_EQ(socketEventBases_.size(), 3u)
      << "precondition: tracking recorded an EventBase for each socket";
  for (auto* evb : socketEventBases_) {
    EXPECT_EQ(evb, socketEventBases_[0])
        << "with one reader thread, all local addresses share one EventBase";
  }
}

TEST_F(SocketReceiveLoopTest, CreateLoopWithSingleAddress) {
  auto receiver = makeReceiver();
  auto loop = std::make_unique<SocketReceiveLoop>(
      folly::IPAddress("fc00::1"),
      *receiver,
      makeTrackingSocketMaker(),
      kMetaRoceBindToPort);

  EXPECT_TRUE(loop->hasLocalAddress(folly::IPAddress("fc00::1")))
      << "the loop must track its single local address";
  EXPECT_FALSE(loop->hasLocalAddress(folly::IPAddress("fc00::2")))
      << "an unbound address must report absent";

  ASSERT_EQ(boundAddresses_.size(), 1u)
      << "single-address construction binds one receive socket";
  EXPECT_EQ(boundAddresses_[0].getIPAddress().str(), "fc00::1")
      << "the socket must bind the requested local address";
  EXPECT_EQ(boundAddresses_[0].getPort(), kMetaRoceBindToPort)
      << "the socket must bind the configured MetaRoCE port";
}

TEST_F(SocketReceiveLoopTest, AddLocalAddressDynamically) {
  auto trackingSocketMaker = makeTrackingSocketMaker();
  auto receiver = makeReceiver();
  auto loop = std::make_unique<SocketReceiveLoop>(
      folly::IPAddress("fc00::1"),
      *receiver,
      trackingSocketMaker,
      kMetaRoceBindToPort);

  ASSERT_EQ(boundAddresses_.size(), 1u)
      << "precondition: initial construction binds one socket";

  loop->addLocalAddress(
      folly::IPAddress("fc00::2"), trackingSocketMaker, kMetaRoceBindToPort);

  EXPECT_TRUE(loop->hasLocalAddress(folly::IPAddress("fc00::1")))
      << "existing addresses remain registered after adding another";
  EXPECT_TRUE(loop->hasLocalAddress(folly::IPAddress("fc00::2")))
      << "the added address must become registered on the loop";
  ASSERT_EQ(boundAddresses_.size(), 2u)
      << "adding a new address must bind a second socket";
  EXPECT_EQ(socketEventBases_[0], socketEventBases_[1])
      << "with one reader thread, dynamically added sockets share its EventBase";
}

TEST_F(SocketReceiveLoopTest, AddDuplicateAddressIsNoOp) {
  auto trackingSocketMaker = makeTrackingSocketMaker();
  auto receiver = makeReceiver();
  auto loop = std::make_unique<SocketReceiveLoop>(
      folly::IPAddress("fc00::1"),
      *receiver,
      trackingSocketMaker,
      kMetaRoceBindToPort);

  ASSERT_EQ(boundAddresses_.size(), 1u)
      << "precondition: initial construction binds one socket";

  loop->addLocalAddress(
      folly::IPAddress("fc00::1"), trackingSocketMaker, kMetaRoceBindToPort);

  EXPECT_TRUE(loop->hasLocalAddress(folly::IPAddress("fc00::1")))
      << "re-adding an existing address keeps it registered";
  EXPECT_EQ(boundAddresses_.size(), 1u)
      << "re-adding an already-bound address must not open a duplicate socket";
}

TEST_F(
    SocketReceiveLoopTest,
    AReplyLeavesFromTheLocalAddressThePacketArrivedOn) {
  const folly::IPAddress ipv6Local("fc00::1");
  const folly::IPAddress ipv4Local("10.0.0.1");
  std::vector<folly::AsyncUDPSocket::ReadCallback*> callbacks;
  auto capturingSocketMaker = [&callbacks](folly::EventBase* evb) {
    auto socket = std::make_unique<NiceMock<MockUDPSocket>>(evb);
    ON_CALL(*socket, resumeRead(_))
        .WillByDefault([&callbacks](folly::AsyncUDPSocket::ReadCallback* cb) {
          callbacks.push_back(cb);
        });
    return std::make_pair(
        std::unique_ptr<folly::AsyncUDPSocket>(std::move(socket)), nullptr);
  };

  folly::Synchronized<
      std::vector<std::pair<folly::IPAddress, folly::SocketAddress>>>
      sentReplies;
  auto receiver = makeReceiver([&sentReplies](
                                   const folly::IPAddress& localAddr,
                                   const ibv_gid_entry&,
                                   const folly::SocketAddress& dest,
                                   std::unique_ptr<Packet>) {
    sentReplies.wlock()->emplace_back(localAddr, dest);
  });
  SocketReceiveLoop loop(
      std::vector<folly::IPAddress>{ipv6Local, ipv4Local},
      *receiver,
      capturingSocketMaker,
      kMetaRoceBindToPort);
  ASSERT_EQ(callbacks.size(), 2u)
      << "precondition: both local addresses register a read callback";

  auto wireBytes = frameForUdp(*buildTestDataPacket(
      /*srcQp=*/123, /*dstQp=*/456, /*flowId=*/0, /*fsn=*/10, /*msn=*/20));
  const folly::SocketAddress ipv4Peer("10.0.0.2", 50000);
  loop.readerEventBaseForTest().runInEventBaseThreadAndWait([&]() {
    void* buf = nullptr;
    size_t len = 0;
    callbacks[1]->getReadBuffer(&buf, &len);
    ASSERT_GE(len, wireBytes->length())
        << "precondition: socket read buffer holds the test packet";
    std::memcpy(buf, wireBytes->data(), wireBytes->length());
    folly::AsyncUDPSocket::ReadCallback::OnDataAvailableParams params;
    params.tos = kEcnECT0;
    callbacks[1]->onDataAvailable(
        ipv4Peer, wireBytes->length(), /*truncated=*/false, params);
  });

  auto replies = sentReplies.rlock();
  ASSERT_EQ(replies->size(), 1u)
      << "a data packet for an unknown QP must produce an HRNR reply";
  EXPECT_EQ((*replies)[0].first, ipv4Local)
      << "the reply must leave from the IPv4 local address the packet arrived "
         "on rather than the first address registered on the loop";
  EXPECT_EQ(
      (*replies)[0].second,
      folly::SocketAddress(ipv4Peer.getIPAddress(), kMetaRoceSendToPort))
      << "the HRNR must target the peer's MetaRoCE receive port";
}

TEST_F(SocketReceiveLoopTest, ConstructorThrowsOnBindFailureInsteadOfAborting) {
  auto receiver = makeReceiver();
  auto failingSocketMaker = [](folly::EventBase* evb) {
    auto socket = std::make_unique<NiceMock<MockUDPSocket>>(evb);
    ON_CALL(*socket, bindImpl(::testing::_))
        .WillByDefault(
            ::testing::Throw(
                folly::AsyncSocketException(
                    folly::AsyncSocketException::NOT_OPEN,
                    "test: address already in use",
                    98 /*EADDRINUSE*/)));
    return std::make_pair(
        std::unique_ptr<folly::AsyncUDPSocket>(std::move(socket)), nullptr);
  };

  EXPECT_THROW(
      SocketReceiveLoop(
          folly::IPAddress("fc00::1"),
          *receiver,
          failingSocketMaker,
          kMetaRoceBindToPort),
      folly::AsyncSocketException)
      << "bind failure should propagate as an exception, not abort";
}

TEST_F(
    SocketReceiveLoopTest,
    ABindFailureOnALaterReaderThrowsWithNoReaderLeftRunning) {
  gflags::FlagSaver saver;
  gflags::SetCommandLineOption("libsoftmetaroce_recv_threads", "4");
  auto receiver = makeReceiver();
  constexpr int kReadersBoundBeforeTheFailure = 2;
  std::atomic<int> socketsMade{0};
  auto laterFailingSocketMaker = [&socketsMade](folly::EventBase* evb) {
    auto socket = std::make_unique<NiceMock<MockUDPSocket>>(evb);
    if (socketsMade.fetch_add(1) == kReadersBoundBeforeTheFailure) {
      ON_CALL(*socket, bindImpl(::testing::_))
          .WillByDefault(
              ::testing::Throw(
                  folly::AsyncSocketException(
                      folly::AsyncSocketException::NOT_OPEN,
                      "test: address already in use",
                      98 /*EADDRINUSE*/)));
    }
    return std::make_pair(
        std::unique_ptr<folly::AsyncUDPSocket>(std::move(socket)), nullptr);
  };

  EXPECT_THROW(
      SocketReceiveLoop(
          folly::IPAddress("fc00::1"),
          *receiver,
          laterFailingSocketMaker,
          kMetaRoceBindToPort),
      folly::AsyncSocketException)
      << "a bind failing after earlier readers bound reaches the caller; a "
         "reader thread left joinable as the loop unwinds would terminate "
         "the process instead";
  EXPECT_EQ(socketsMade.load(), kReadersBoundBeforeTheFailure + 1)
      << "the failure stops construction, so no reader after the failing one "
         "is set up";
}

TEST_F(SocketReceiveLoopTest, ADrainRightAfterConstructionWaitsForTheReaders) {
  gflags::FlagSaver saver;
  gflags::SetCommandLineOption("libsoftmetaroce_recv_threads", "8");
  auto receiver = makeReceiver();
  // Each round drains before its reader threads have had time to start their
  // loops, which is when a loop not yet running could be taken for this one.
  constexpr int kRounds = 20;
  int drained = 0;
  for (int round = 0; round < kRounds; ++round) {
    SocketReceiveLoop loop(
        folly::IPAddress("fc00::1"),
        *receiver,
        mockUDPSocketMaker,
        kMetaRoceBindToPort);
    loop.drainInFlightReceives();
    ++drained;
  }
  EXPECT_EQ(drained, kRounds)
      << "a drain from the constructing thread runs on no reader, so it waits "
         "for each reader's loop to start rather than aborting before it does";
}

TEST_F(
    SocketReceiveLoopTest,
    APacketReleasedOffTheReaderThreadGetsItsReplyThroughTheReplySender) {
  folly::Function<void()> releaseHeldPacket;
  folly::AsyncUDPSocket::ReadCallback* readCallback = nullptr;
  auto deferringSocketMaker = [&releaseHeldPacket,
                               &readCallback](folly::EventBase* evb) {
    auto socket = std::make_unique<NiceMock<MockUDPSocket>>(evb);
    ON_CALL(*socket, resumeRead(_))
        .WillByDefault(
            [&readCallback](folly::AsyncUDPSocket::ReadCallback* cb) {
              readCallback = cb;
            });
    return std::make_pair(
        std::unique_ptr<folly::AsyncUDPSocket>(std::move(socket)),
        std::unique_ptr<Modifier>(
            std::make_unique<HoldingReceiveModifier>(releaseHeldPacket)));
  };

  std::vector<folly::SocketAddress> replyDestinations;
  auto receiver = makeReceiver(
      [&replyDestinations](
          const folly::IPAddress&,
          const ibv_gid_entry&,
          const folly::SocketAddress& dest,
          std::unique_ptr<Packet>) { replyDestinations.push_back(dest); });
  SocketReceiveLoop loop(
      folly::IPAddress("fc00::1"),
      *receiver,
      deferringSocketMaker,
      kMetaRoceBindToPort);
  ASSERT_NE(readCallback, nullptr)
      << "precondition: the receive loop installs a read callback on its socket";

  auto wireBytes = frameForUdp(*buildTestDataPacket(
      /*srcQp=*/123, /*dstQp=*/456, /*flowId=*/0, /*fsn=*/10, /*msn=*/20));
  const folly::SocketAddress peer("fc00::9", 50001);
  loop.readerEventBaseForTest().runInEventBaseThreadAndWait([&]() {
    void* buf = nullptr;
    size_t len = 0;
    readCallback->getReadBuffer(&buf, &len);
    ASSERT_GE(len, wireBytes->length())
        << "precondition: socket read buffer holds the test packet";
    std::memcpy(buf, wireBytes->data(), wireBytes->length());
    folly::AsyncUDPSocket::ReadCallback::OnDataAvailableParams params;
    params.tos = kEcnECT0;
    readCallback->onDataAvailable(
        peer, wireBytes->length(), /*truncated=*/false, params);
  });
  ASSERT_TRUE(releaseHeldPacket)
      << "precondition: the receive modifier holds the packet for later "
         "delivery";

  // Release off the reader thread.
  releaseHeldPacket();

  ASSERT_EQ(replyDestinations.size(), 1u)
      << "a packet released off the reader thread must still emit its HRNR "
         "reply";
  EXPECT_EQ(
      replyDestinations[0],
      folly::SocketAddress(peer.getIPAddress(), kMetaRoceSendToPort))
      << "the HRNR must target the peer's MetaRoCE receive port";
}

} // namespace
} // namespace libsoftmetaroce
