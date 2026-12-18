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
#include <folly/portability/GMock.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/ControlSender.h>
#include <libsoftmetaroce/SourcePortCounter.h>
#include <libsoftmetaroce/UdpDatagramSocket.h>
#include <libsoftmetaroce/codec/AckHeader.h>
#include <libsoftmetaroce/codec/BaseHeader.h>
#include <libsoftmetaroce/codec/Packet.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>
#include <libsoftmetaroce/test/SourcePortRecorder.h>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>

using namespace testing;

namespace libsoftmetaroce {
namespace {

std::unique_ptr<AckPacket> makeHrnrPacket() {
  return std::make_unique<AckPacket>(
      BaseHeader::BaseHeaderBuilder()
          .setOpcode(
              BaseHeader::Opcode(BaseHeader::Opcode::OperationType::SEL_ACK))
          .setVersion(kMetaRoceProtocolVersion)
          .setFlowId(0)
          .setDstQp(7)
          .setSrcQp(42)
          .build(),
      AckHeader::AckHeaderBuilder()
          .setAckStatus(AckStatus::HRNR)
          .setCumulativeFsn(0)
          .setMaxRcvdFsn(0)
          .setCumulRespDeliveredMsn(0)
          .setTimestamp(0)
          .setRnrBackoffTimeExp(kDefaultRnrBackoffTimeExp)
          .build());
}

TEST(ControlSenderTest, ReusesOneChannelPerLocalAddress) {
  std::vector<folly::SocketAddress> boundAddrs;
  int writes = 0;
  ControlSender sockets([&](folly::EventBase* evb) {
    auto sock = std::make_unique<NiceMock<MockUDPSocket>>(evb);
    ON_CALL(*sock, bindImpl(_))
        .WillByDefault([&boundAddrs](const folly::SocketAddress& addr) {
          boundAddrs.push_back(addr);
        });
    ON_CALL(*sock, write(_, _))
        .WillByDefault([&writes](
                           const folly::SocketAddress&,
                           const std::unique_ptr<folly::IOBuf>& buf) {
          ++writes;
          return static_cast<ssize_t>(buf->computeChainDataLength());
        });
    return DatagramSocketWithModifier{
        std::make_unique<UdpDatagramSocket>(std::move(sock)), nullptr};
  });

  const folly::IPAddress addrA("fc00::1");
  const folly::IPAddress addrB("10.0.0.1");
  const folly::SocketAddress destV6("fc00::2", 0xace);
  const folly::SocketAddress destV4("10.0.0.2", 0xace);

  EXPECT_GT(sockets.send(addrA, ibv_gid_entry{}, destV6, makeHrnrPacket()), 0)
      << "the first send on an IPv6 address must create and write to its channel";
  EXPECT_GT(sockets.send(addrA, ibv_gid_entry{}, destV6, makeHrnrPacket()), 0)
      << "a second send on the same local address must reuse the existing channel";
  EXPECT_GT(sockets.send(addrB, ibv_gid_entry{}, destV4, makeHrnrPacket()), 0)
      << "a send on an IPv4 address must create a separate channel bound to it";

  ASSERT_EQ(boundAddrs.size(), 2u)
      << "each distinct local address creates one send channel, reused across "
         "later sends";
  EXPECT_EQ(boundAddrs[0].getIPAddress(), addrA)
      << "the first channel must bind the IPv6 local address";
  EXPECT_GE(boundAddrs[0].getPort(), SourcePortCounter::kFirstPort)
      << "control channels must bind source ports in the 49152-65535 range";
  EXPECT_EQ(boundAddrs[1].getIPAddress(), addrB)
      << "the second channel must bind the IPv4 local address";
  EXPECT_EQ(writes, 3)
      << "every send must reach the channel bound to its local address";
}

TEST(ControlSenderTest, PrepareChannelBindsOnceAndReusesOnSend) {
  std::vector<folly::SocketAddress> boundAddrs;
  int writes = 0;
  ControlSender sockets([&](folly::EventBase* evb) {
    auto sock = std::make_unique<NiceMock<MockUDPSocket>>(evb);
    ON_CALL(*sock, bindImpl(_))
        .WillByDefault([&boundAddrs](const folly::SocketAddress& addr) {
          boundAddrs.push_back(addr);
        });
    ON_CALL(*sock, write(_, _))
        .WillByDefault([&writes](
                           const folly::SocketAddress&,
                           const std::unique_ptr<folly::IOBuf>& buf) {
          ++writes;
          return static_cast<ssize_t>(buf->computeChainDataLength());
        });
    return DatagramSocketWithModifier{
        std::make_unique<UdpDatagramSocket>(std::move(sock)), nullptr};
  });

  const folly::IPAddress localAddr("fc00::1");
  const folly::SocketAddress dest("fc00::2", 0xace);

  sockets.prepareChannel(localAddr);
  ASSERT_EQ(boundAddrs.size(), 1u)
      << "prepareChannel must bind a control channel ahead of the first reply";
  EXPECT_EQ(boundAddrs[0].getIPAddress(), localAddr)
      << "the prepared control channel must bind the requested local address";
  EXPECT_GE(boundAddrs[0].getPort(), SourcePortCounter::kFirstPort)
      << "the prepared control channel must bind a port in the TX range";

  sockets.prepareChannel(localAddr);
  EXPECT_EQ(boundAddrs.size(), 1u)
      << "repeating prepareChannel on the same address must reuse the channel";

  EXPECT_GT(sockets.send(localAddr, ibv_gid_entry{}, dest, makeHrnrPacket()), 0)
      << "sending on a prepared address must write to the prepared channel";
  EXPECT_EQ(boundAddrs.size(), 1u)
      << "the first send after prepareChannel must not bind a second channel";
  EXPECT_EQ(writes, 1) << "the send must reach the prepared control channel";
}

TEST(ControlSenderTest, SendReplyDoesNotThrowOnBindFailure) {
  ControlSender sockets([](folly::EventBase* evb) {
    auto sock = std::make_unique<NiceMock<MockUDPSocket>>(evb);
    ON_CALL(*sock, bindImpl(_))
        .WillByDefault(Throw(std::runtime_error("simulated bind failure")));
    return DatagramSocketWithModifier{
        std::make_unique<UdpDatagramSocket>(std::move(sock)), nullptr};
  });

  EXPECT_NO_THROW(sockets.sendReply(
      folly::IPAddress("fc00::1"),
      ibv_gid_entry{},
      folly::SocketAddress("fc00::2", 0xace),
      makeHrnrPacket()))
      << "receiver reply paths are noexcept and must not propagate socket "
         "bind failures";
}

} // namespace
} // namespace libsoftmetaroce
