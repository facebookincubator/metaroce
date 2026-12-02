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
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace libsoftmetaroce {

/*
 * Manages the pool of send sockets assigned to QPs via
 * getSocketIdFromAddress().
 *
 * Each logical socketId backs two physical sender sockets: one for data packets
 * and one for ACK / control packets. Each socket has its IP TOS / Traffic Class
 * set once at creation from FLAGS_libsoftmetaroce_{data,ack}_dscp shifted into
 * the upper 6 bits, with ECT(0) OR'd into the lower 2 (ECN) bits.
 * ESUN framing uses FLAGS_libsoftmetaroce_esun_{data,ack}_cos to set its
 * three-bit CoS independently of IP DSCP, also once at creation.
 */
class SendChannelPool : public folly::NonCopyableNonMovable {
 public:
  constexpr static uint16_t kMaxNumSockets = 128;

  explicit SendChannelPool(
      std::function<std::pair<
          std::unique_ptr<folly::AsyncUDPSocket>,
          std::unique_ptr<Modifier>>(folly::EventBase*)> socketMaker,
      bool parallelSend = false);

  SendChannelPool(SendChannelPool&&) = delete;
  SendChannelPool& operator=(SendChannelPool&&) = delete;

  ~SendChannelPool();

  // Caps how many sockets this pool may create (clamped to
  // [1, kMaxNumSockets]). Takes effect for subsequent allocations.
  void setSocketLimit(size_t limit);

  /*
   * Creates up to kMaxNumSockets sockets and binds them. Returns the next
   * socket Id, in a round robin fashion, to be used by a flow.
   */
  // Non-virtual convenience overload for callers that do not have an entry.
  uint16_t getSocketIdFromAddress(const folly::IPAddress& localAddr) {
    return getSocketIdFromAddress(localAddr, ibv_gid_entry{});
  }

  uint16_t getSocketIdFromAddress(
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& entry);

  // Lock-free hot path: sockets_ is fixed storage.
  WireChannel* getSendSocket(uint16_t socketId, EgressPacket::Kind kind) {
    return socketForKind(sockets_[socketId], kind);
  }

  /*
   * Return the local address for a given socketId
   */
  folly::IPAddress getAddressFromSocketId(const uint16_t socketId);

  // Return a same-address alternative, creating one if allowed, or socketId.
  // At capacity, reuse an existing socket; new-socket construction may throw.
  [[nodiscard]] uint16_t getAlternateSocket(const uint16_t socketId);

  /*
   * Return the next socket on socketId's local address, so successive calls
   * cycle through that address's sockets; each binds its own UDP source port,
   * which changes the ACK entropy. Where socketId is alone on its address,
   * creates another there if the socket limit allows. Returns socketId on a
   * raw transport or when it cannot create one.
   */
  [[nodiscard]] uint16_t getAlternateAckSocket(uint16_t socketId);

  // This is for testing purpose only.
  folly::AsyncUDPSocket* getSocketById(
      uint16_t socketId,
      EgressPacket::Kind kind = EgressPacket::Kind::Data) {
    const auto assignment = socketAssignment_.lock();
    if (socketId >= assignment->socketCount) {
      throw std::out_of_range("socket id not found");
    }
    // Socket creation populates both per-CoS entries or throws.
    return CHECK_NOTNULL(socketForKind(sockets_[socketId], kind))->getSocket();
  }

 private:
  // What decides which socket a flow is given, or whether a new one is made.
  struct SocketAssignment {
    // Indexed by socket id.
    std::array<uint32_t, kMaxNumSockets> flowsPerSocket{};
    std::unordered_map<folly::IPAddress, std::unordered_set<uint16_t>>
        localAddrToSocketIds;
    SourcePortCounter sourcePorts;
    // How many entries of sockets_ are built.
    uint16_t socketCount{0};
    size_t maxSockets{kMaxNumSockets};
  };
  using LockedSocketAssignment =
      folly::Synchronized<SocketAssignment, std::mutex>::LockedPtr;

  // Holds the pair of per-CoS sender sockets
  struct PerCosSockets {
    std::unique_ptr<WireChannel> data;
    std::unique_ptr<WireChannel> ack;
  };

  static WireChannel* socketForKind(
      const PerCosSockets& perCosSockets,
      EgressPacket::Kind kind) {
    return kind == EgressPacket::Kind::Ack ? perCosSockets.ack.get()
                                           : perCosSockets.data.get();
  }

  [[nodiscard]] uint16_t getAlternateSocketImpl(
      uint16_t socketId,
      EgressPacket::Kind kind);

  static const folly::IPAddress& getAddressFromSocketIdLocked(
      const LockedSocketAssignment& assignment,
      const uint16_t socketId);

  static uint16_t getLeastUsedSocketId(
      LockedSocketAssignment& assignment,
      const folly::IPAddress& localAddr);

  bool hasRoomForSocket(const LockedSocketAssignment& assignment) const;

  /*
   * Helper method to build one socket per CoS class (data and ACK), each bound
   * to localAddr with its own source port from the assignment, and sets each
   * socket's TOS once at creation time so per-packet setsockopt calls are not
   * required.
   */
  uint16_t createSocketWithLocalAddr(
      LockedSocketAssignment& assignment,
      folly::IPAddress localAddr,
      const ibv_gid_entry& entry);

  // Injected dependencies.
  std::function<std::pair<
      std::unique_ptr<folly::AsyncUDPSocket>,
      std::unique_ptr<Modifier>>(folly::EventBase*)>
      socketMaker_;

  // Configuration.
  // True when N>=2 send loops run; enables the per-socket write mutex.
  const bool parallelSend_{false};

  // Runtime state.
  // Declared before sockets_ so sockets are destroyed before the EventBase.
  folly::EventBase evb_;
  // Serializes socket-set creation/selection across the verbs-setup and
  // retx-timer repath threads; getSendSocket() stays lock-free.
  folly::Synchronized<SocketAssignment, std::mutex> socketAssignment_;
  // Indexed by socketId; an entry is built under socketAssignment_ before its
  // id is returned.
  std::array<PerCosSockets, kMaxNumSockets> sockets_;
};

} // namespace libsoftmetaroce
