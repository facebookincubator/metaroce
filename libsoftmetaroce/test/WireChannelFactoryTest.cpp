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

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/DatagramSocket.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <libsoftmetaroce/WireProfiles.h>
#include <libsoftmetaroce/codec/BaseHeader.h>
#include <libsoftmetaroce/codec/DataHeader.h>
#include <libsoftmetaroce/codec/Packet.h>
#include <libsoftmetaroce/modifier/Modifier.h>
#include <stdexcept>
#include <vector>

namespace libsoftmetaroce {

namespace {

class RecordingDatagramSocket final : public DatagramSocket {
 public:
  void resumeRead(ReadHandler*) override {}
  void pauseRead() override {}
  ssize_t write(
      const folly::SocketAddress& dest,
      std::unique_ptr<folly::IOBuf> data) override {
    const size_t len = data->computeChainDataLength();
    writtenDestinations.push_back(dest);
    writtenSizes.push_back(len);
    return static_cast<ssize_t>(len);
  }
  void bind(const folly::SocketAddress& address) override {
    boundAddress = address;
  }
  void close() override {}

  folly::SocketAddress boundAddress;
  std::vector<folly::SocketAddress> writtenDestinations;
  std::vector<size_t> writtenSizes;
};

class ConsumingTxModifier final : public Modifier {
 public:
  ConsumingTxModifier()
      : Modifier(
            std::make_unique<ModifierConfig>(
                ModifierConfig::ModifierType::Drop,
                ModifierConfig::ModifierFilter(
                    ModifierConfig::ModifierFilter::Direction::Tx,
                    ModifierConfig::ModifierFilter::PacketType::Data,
                    folly::F14FastMap<std::string, FieldConditions>{}),
                /*modificationTimes=*/std::nullopt)) {}

  ssize_t modifyTxPacket(
      SendPacketFn&,
      std::unique_ptr<TxPacketWithMetadata> txPacketData) override {
    consumedDestinations.push_back(txPacketData->remoteSocketAddr);
    consumedPackets.push_back(std::move(txPacketData->packet));
    return 1;
  }
  void modifyRxPacket(
      ReceivePacketFn& receiveFn,
      std::unique_ptr<IngressPacket> ingress) override {
    receiveFn(std::move(ingress));
  }
  void onPacketSent() override {}

  std::vector<folly::SocketAddress> consumedDestinations;
  std::vector<std::unique_ptr<Packet>> consumedPackets;
};

std::unique_ptr<DataPacket> makeSampleDataPacket() {
  return std::make_unique<DataPacket>(
      BaseHeader::BaseHeaderBuilder()
          .setOpcode(
              BaseHeader::Opcode(BaseHeader::Opcode::OperationType::SEND))
          .setVersion(kMetaRoceProtocolVersion)
          .setFlowId(0)
          .setDstQp(10)
          .setSrcQp(20)
          .build(),
      DataHeader::DataHeaderBuilder()
          .setFsn(1)
          .setUna(0)
          .setTag(0)
          .setPosn(0)
          .setMsn(0)
          .setCsn(0)
          .setTimestamp(1)
          .build(),
      nullptr,
      0);
}

ibv_gid_entry makeUdpEntry() {
  ibv_gid_entry entry{};
  entry.gid_type = kGidTypeMetaRoceUdp;
  // Set a global IPv6 address (not link-local).
  inet_pton(AF_INET6, "2001:db8::1", entry.gid.raw);
  return entry;
}

DatagramSocketMaker defaultSocketMaker() {
  return defaultUdpDatagramSocketMaker();
}

// No interface carries this, so passing it shows the UDP policy does not
// consult the value at all.
constexpr uint16_t kMtuNoInterfaceCarries = 65535;

} // namespace

TEST(MakeWireChannel, UdpEntryCreatesSocket) {
  folly::EventBase evb;
  const auto entry = makeUdpEntry();
  auto socket = makeWireChannel(&evb, entry, defaultSocketMaker());
  ASSERT_NE(socket, nullptr) << "UDP entry should produce a valid WireChannel";
  // UDP sockets expose the underlying AsyncUDPSocket via getSocket().
  EXPECT_NE(socket->getSocket(), nullptr)
      << "UDP-backed socket should have a non-null AsyncUDPSocket";
  socket->close();
}

TEST(MakeWireChannel, DefaultEntryCreatesUdpSocket) {
  folly::EventBase evb;
  const ibv_gid_entry entry{};
  auto socket = makeWireChannel(&evb, entry, defaultSocketMaker());
  ASSERT_NE(socket, nullptr) << "zero gid_type should fall through to UDP path";
  EXPECT_NE(socket->getSocket(), nullptr)
      << "default entry should create a UDP-backed socket";
  socket->close();
}

// The Ethernet path (kGidTypeMetaRoceEthernet) requires CAP_NET_RAW for
// AF_PACKET socket creation. It is tested end-to-end by the vmtests
// (lsmr_ethernet, lsmr_ethernet_multiplane) which run as root.

TEST(MakeWireChannel, InvalidIfindexThrows) {
  // This test bypasses verbs construction, so install the Ethernet profile
  // explicitly; otherwise lookup falls back to UDP.
  installWireProfiles();
  folly::EventBase evb;
  ibv_gid_entry entry{};
  entry.gid_type = kGidTypeMetaRoceEthernet;
  // A well-formed link-local gid leaves the ifindex as the entry's only defect.
  inet_pton(AF_INET6, "fe80::211:22ff:fe33:4455", entry.gid.raw);
  entry.ndev_ifindex = 99999;
  EXPECT_THROW(
      makeWireChannel(&evb, entry, defaultSocketMaker()), std::runtime_error)
      << "unresolvable ifindex should throw";
}

TEST(MakeWireChannel, FdFreeDatagramSocketWritesFramedBytes) {
  folly::EventBase evb;
  const auto entry = makeUdpEntry();
  const folly::SocketAddress dest("2001:db8::2", 0xace);

  RecordingDatagramSocket* backendPtr = nullptr;
  auto channel = makeWireChannel(
      &evb,
      entry,
      [&backendPtr](folly::EventBase*) -> DatagramSocketWithModifier {
        auto backend = std::make_unique<RecordingDatagramSocket>();
        backendPtr = backend.get();
        return {std::move(backend), nullptr};
      });
  ASSERT_NE(channel, nullptr);
  ASSERT_NE(backendPtr, nullptr);
  EXPECT_FALSE(channel->isRaw())
      << "a UDP GID entry must stay non-raw with an fd-free DatagramSocket";
  EXPECT_EQ(channel->getSocket(), nullptr)
      << "an fd-free DatagramSocket must not wrap an AsyncUDPSocket";
  EXPECT_GT(channel->write(dest, makeSampleDataPacket()), 0)
      << "an unmodified write on an fd-free channel must serialize and reach "
         "the supplied DatagramSocket";
  ASSERT_EQ(backendPtr->writtenDestinations.size(), 1u)
      << "one write must emit one datagram to the backend";
  EXPECT_EQ(backendPtr->writtenDestinations[0], dest)
      << "the datagram must preserve the requested destination";
  EXPECT_GT(backendPtr->writtenSizes[0], 0u)
      << "the backend must receive non-empty framed bytes";
  channel->close();
}

TEST(MakeWireChannel, FdFreeDatagramSocketAppliesTxModifier) {
  folly::EventBase evb;
  const auto entry = makeUdpEntry();
  const folly::SocketAddress dest("2001:db8::2", 0xace);

  RecordingDatagramSocket* backendPtr = nullptr;
  ConsumingTxModifier* modifierPtr = nullptr;
  auto channel = makeWireChannel(
      &evb,
      entry,
      [&backendPtr,
       &modifierPtr](folly::EventBase*) -> DatagramSocketWithModifier {
        auto backend = std::make_unique<RecordingDatagramSocket>();
        backendPtr = backend.get();
        auto modifier = std::make_unique<ConsumingTxModifier>();
        modifierPtr = modifier.get();
        return {std::move(backend), std::move(modifier)};
      });
  ASSERT_NE(channel, nullptr);
  ASSERT_NE(backendPtr, nullptr);
  ASSERT_NE(modifierPtr, nullptr);
  channel->write(dest, makeSampleDataPacket());
  EXPECT_TRUE(backendPtr->writtenDestinations.empty())
      << "a TX modifier consuming the packet must prevent any byte write to "
         "the fd-free backend";
  ASSERT_EQ(modifierPtr->consumedDestinations.size(), 1u)
      << "the TX modifier must receive the packet";
  EXPECT_EQ(modifierPtr->consumedDestinations[0], dest)
      << "the TX modifier must receive the destination address";
  channel->close();
}

TEST(MakeWireChannel, NullDatagramSocketThrows) {
  folly::EventBase evb;
  EXPECT_THROW(
      makeWireChannel(
          &evb,
          makeUdpEntry(),
          [](folly::EventBase*) -> DatagramSocketWithModifier {
            return {nullptr, nullptr};
          }),
      std::invalid_argument)
      << "a factory returning a null DatagramSocket must be rejected at "
         "channel creation";
}

TEST(MakeWireChannel, WrapUdpSocketMakerPreservesMutableStateAcrossCalls) {
  folly::EventBase evb;
  const auto entry = makeUdpEntry();
  std::vector<int> observedCalls;
  const DatagramSocketMaker statefulMaker = wrapUdpSocketMaker(
      [calls = 0, &observedCalls](
          folly::EventBase* loop) mutable -> UdpSocketWithModifier {
        observedCalls.push_back(++calls);
        return {std::make_unique<folly::AsyncUDPSocket>(loop), nullptr};
      });

  auto first = makeWireChannel(&evb, entry, statefulMaker);
  auto second = makeWireChannel(&evb, entry, statefulMaker);
  ASSERT_NE(first, nullptr);
  ASSERT_NE(second, nullptr);
  first->close();
  second->close();

  const std::vector<int> expected{1, 2};
  EXPECT_EQ(observedCalls, expected)
      << "wrapUdpSocketMaker() must invoke the wrapped factory without copying "
         "it per call, so mutable factory state advances";
}

TEST(ValidateMtuForEntry, ReachesTheDefaultRegistrysUdpPolicy) {
  ibv_gid_entry entry{};
  entry.gid_type = kGidTypeMetaRoceUdp;

  EXPECT_TRUE(validateMtuForEntry(entry, kMtuNoInterfaceCarries))
      << "the production entry point should resolve the UDP policy through the "
         "default registry";
}

} // namespace libsoftmetaroce
