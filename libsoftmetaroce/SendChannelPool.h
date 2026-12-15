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

#include <folly/IPAddress.h>
#include <folly/Synchronized.h>
#include <folly/Utility.h>
#include <folly/io/async/AsyncUDPSocket.h>
#include <folly/io/async/EventBase.h>
#include <infiniband/verbs.h>
#include <libsoftmetaroce/EgressPacket.h>
#include <libsoftmetaroce/SourcePortCounter.h>
#include <libsoftmetaroce/WireChannel.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <unordered_set>
#include <utility>
#include <vector>

namespace libsoftmetaroce {

/*
 * Manages the pool of send channels assigned to QPs via
 * getChannelIdFromAddress().
 *
 * Each logical channelId backs two physical sender channels: one for data
 * packets and one for ACK / control packets. Each channel has its IP TOS /
 * Traffic Class set once at creation from FLAGS_libsoftmetaroce_{data,ack}_dscp
 * shifted into the upper 6 bits, with ECT(0) OR'd into the lower 2 (ECN) bits.
 * ESUN framing uses FLAGS_libsoftmetaroce_esun_{data,ack}_cos to set its
 * three-bit CoS independently of IP DSCP, also once at creation.
 */
class SendChannelPool : public folly::NonCopyableNonMovable {
 public:
  constexpr static uint16_t kMaxChannels = 128;

  explicit SendChannelPool(
      DatagramSocketMaker socketMaker,
      bool parallelSend = false);

  SendChannelPool(SendChannelPool&&) = delete;
  SendChannelPool& operator=(SendChannelPool&&) = delete;

  ~SendChannelPool();

  // Caps how many channels this pool may create (clamped to
  // [1, kMaxChannels]). Takes effect for subsequent allocations.
  void setMaxChannels(size_t maxChannels);

  /*
   * Creates up to kMaxChannels channels and binds them. Returns the next
   * channel Id, in a round robin fashion, to be used by a flow.
   */
  // Non-virtual convenience overload for callers that do not have an entry.
  uint16_t getChannelIdFromAddress(const folly::IPAddress& localAddr) {
    return getChannelIdFromAddress(localAddr, ibv_gid_entry{});
  }

  uint16_t getChannelIdFromAddress(
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& entry);

  // Lock-free hot path: channels_ is fixed storage.
  WireChannel* getChannel(uint16_t channelId, EgressPacket::Kind kind) {
    return channelForKind(channels_[channelId], kind);
  }

  /*
   * Return the local address for a given channelId
   */
  folly::IPAddress getAddressFromChannelId(const uint16_t channelId);

  // Return a same-address alternative, creating one if allowed, or channelId.
  // At capacity, reuse an existing channel; new-channel construction may throw.
  [[nodiscard]] uint16_t getAlternateChannel(const uint16_t channelId);

  /*
   * Return the next channel on channelId's local address, so successive calls
   * cycle through that address's channels; each binds its own UDP source port,
   * which changes the ACK entropy. Where channelId is alone on its address,
   * creates another there if the channel limit allows. Returns channelId for a
   * raw transport or when no alternative is available.
   */
  [[nodiscard]] uint16_t getAlternateAckChannel(uint16_t channelId);

  // This is for testing purpose only.
  folly::AsyncUDPSocket* getSocketByIdForTest(
      uint16_t channelId,
      EgressPacket::Kind kind = EgressPacket::Kind::Data) {
    const auto assignment = channelAssignment_.lock();
    if (channelId >= assignment->channelCount) {
      throw std::out_of_range("channel id not found");
    }
    // Channel creation populates both per-CoS entries or throws.
    return CHECK_NOTNULL(channelForKind(channels_[channelId], kind))
        ->getSocket();
  }

 private:
  struct AddressChannels {
    folly::IPAddress localAddr;
    // The first pair's GID is used to create an alternate while it is alone.
    ibv_gid_entry firstGid;
    std::unordered_set<uint16_t> channelIds;
  };

  // What decides which channel a flow is given, or whether a new one is made.
  struct ChannelAssignment {
    // Indexed by channel id.
    std::array<uint32_t, kMaxChannels> flowsPerChannel{};
    std::vector<AddressChannels> addressChannels;
    SourcePortCounter sourcePorts;
    // How many entries of channels_ are built.
    uint16_t channelCount{0};
    size_t maxChannels{kMaxChannels};
  };
  using LockedChannelAssignment =
      folly::Synchronized<ChannelAssignment, std::mutex>::LockedPtr;

  // Holds the pair of per-CoS sender channels
  struct PerCosChannels {
    std::unique_ptr<WireChannel> data;
    std::unique_ptr<WireChannel> ack;
  };

  static WireChannel* channelForKind(
      const PerCosChannels& perCosChannels,
      EgressPacket::Kind kind) {
    return kind == EgressPacket::Kind::Ack ? perCosChannels.ack.get()
                                           : perCosChannels.data.get();
  }

  [[nodiscard]] uint16_t getAlternateChannelImpl(
      uint16_t channelId,
      EgressPacket::Kind kind);

  static const AddressChannels& getAddressChannelsFromChannelId(
      const LockedChannelAssignment& assignment,
      uint16_t channelId);

  static uint16_t getLeastUsedChannelId(
      LockedChannelAssignment& assignment,
      const folly::IPAddress& localAddr);

  bool hasRoomForChannel(const LockedChannelAssignment& assignment) const;

  /*
   * Helper method to build one channel per CoS class (data and ACK), each bound
   * to localAddr with its own source port from the assignment, and sets each
   * channel's TOS once at creation time so per-packet setsockopt calls are not
   * required.
   */
  uint16_t createChannelWithLocalAddr(
      LockedChannelAssignment& assignment,
      folly::IPAddress localAddr,
      const ibv_gid_entry& entry);

  PerCosChannels makeChannelPair(
      SourcePortCounter& sourcePorts,
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& entry);

  // Injected dependencies.
  const DatagramSocketMaker socketMaker_;

  // Configuration.
  // True when N>=2 send loops run; enables the per-channel write mutex.
  const bool parallelSend_{false};

  // Runtime state.
  // Declared before channels_ so channels are destroyed before the EventBase.
  folly::EventBase evb_;
  // Serializes channel-set creation/selection across the verbs-setup and
  // retx-timer repath threads; getChannel() stays lock-free.
  folly::Synchronized<ChannelAssignment, std::mutex> channelAssignment_;
  // Indexed by channelId; an entry is built under channelAssignment_ before its
  // id is returned.
  std::array<PerCosChannels, kMaxChannels> channels_;
};

} // namespace libsoftmetaroce
