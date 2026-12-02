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

#include <folly/Function.h>
#include <folly/Synchronized.h>
#include <folly/Utility.h>
#include <folly/io/async/AsyncUDPSocket.h>
#include <folly/io/async/EventBase.h>
#include <gflags/gflags_declare.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/Ecn.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/RxFlow.h>
#include <libsoftmetaroce/TxFlow.h>
#include <libsoftmetaroce/WireChannel.h>
#include <libsoftmetaroce/codec/BaseHeader.h>
#include <libsoftmetaroce/codec/DataHeader.h>
#include <libsoftmetaroce/codec/PingHeader.h>
#include <atomic>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

DECLARE_uint32(libsoftmetaroce_recv_threads);

namespace libsoftmetaroce {

class PingController;
class SocketReceiveLoop;

inline constexpr uint8_t kHrnrBackoffTimeExp = kDefaultRnrBackoffTimeExp;

class Receiver : public folly::NonCopyableNonMovable {
 public:
  // Must support concurrent invocation and must not throw.
  using ReplySender = folly::Function<void(
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& gidEntry,
      const folly::SocketAddress& dest,
      std::unique_ptr<Packet> reply)>;

  Receiver(
      folly::Synchronized<folly::F14FastMap<uint32_t, std::unique_ptr<Qp>>>&
          qpNumToQp,
      PingController& pingController,
      uint16_t metaRoceSendToPort,
      ReplySender replySender,
      const std::atomic<uint16_t>* activePortSet = nullptr);

  // Constructor for multiple local addresses (multi-GID support). Owns an
  // internal SocketReceiveLoop for those addresses.
  explicit Receiver(
      std::vector<folly::IPAddress> localAddrs,
      folly::Synchronized<folly::F14FastMap<uint32_t, std::unique_ptr<Qp>>>&
          qpNumToQp,
      const std::function<std::pair<
          std::unique_ptr<folly::AsyncUDPSocket>,
          std::unique_ptr<Modifier>>(folly::EventBase*)>& socketMaker,
      const uint16_t metaRoceBindToPort,
      const uint16_t metaRoceSendToPort,
      PingController& pingController,
      ReplySender replySender,
      const ibv_gid_entry& gidEntry = ibv_gid_entry{},
      const std::atomic<uint16_t>* activePortSet = nullptr);

  // Legacy constructor for single local address (backwards compatibility).
  explicit Receiver(
      folly::IPAddress localAddr,
      folly::Synchronized<folly::F14FastMap<uint32_t, std::unique_ptr<Qp>>>&
          qpNumToQp,
      const std::function<std::pair<
          std::unique_ptr<folly::AsyncUDPSocket>,
          std::unique_ptr<Modifier>>(folly::EventBase*)>& socketMaker,
      const uint16_t metaRoceBindToPort,
      const uint16_t metaRoceSendToPort,
      PingController& pingController,
      ReplySender replySender,
      const ibv_gid_entry& gidEntry = ibv_gid_entry{},
      const std::atomic<uint16_t>* activePortSet = nullptr);

  Receiver(Receiver&&) = delete;
  Receiver& operator=(Receiver&&) = delete;

  ~Receiver();

  // Supports concurrent calls, runs on the caller's thread, and sends any
  // reply through the reply sender before returning. A caller destroying a Qp
  // must first remove it from the map and wait for in-flight calls to return.
  void onPacket(
      std::unique_ptr<IngressPacket> ingressPacket,
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& gidEntry) noexcept;

  void addLocalAddress(
      folly::IPAddress localAddr,
      const std::function<std::pair<
          std::unique_ptr<folly::AsyncUDPSocket>,
          std::unique_ptr<Modifier>>(folly::EventBase*)>& socketMaker,
      const uint16_t metaRoceBindToPort,
      const ibv_gid_entry& entry = ibv_gid_entry{});

  bool hasLocalAddress(const folly::IPAddress& addr) const;

  void drainInFlightReceives();

  [[nodiscard]] uint64_t getUnsupportedVersionDiscardCount() const {
    return unsupportedVersionDiscards_.load(std::memory_order_relaxed);
  }

  [[nodiscard]] uint64_t getSrcQpMismatchDiscardCount() const {
    return srcQpMismatchDiscards_.load(std::memory_order_relaxed);
  }

  folly::EventBase& readerEventBaseForTest(size_t index = 0);

  // Test-only: delivers a decoded packet as if it arrived on localAddr.
  void processIngressForTest(
      std::unique_ptr<IngressPacket> ingressPacket,
      const folly::IPAddress& localAddr = {},
      const ibv_gid_entry& gidEntry = {}) noexcept {
    onPacket(
        std::move(ingressPacket),
        localAddr.empty() ? defaultLocalAddr_ : localAddr,
        gidEntry);
  }

 private:
  // Returns nullptr when there is no such queue pair. The result stays valid
  // after the map lock is released: a Qp is destroyed only after it leaves the
  // map and in-flight onPacket() calls return.
  Qp* findQp(uint32_t qpn);

  // Sends a NAK, HRNR, or ping reply to the MetaRoCE port of the packet's
  // source from localAddr. A null reply sends nothing.
  void writeReply(
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& gidEntry,
      const folly::SocketAddress& sourceSocketAddress,
      std::unique_ptr<Packet> reply) noexcept;

  struct DataPacketInfoForNak {
    uint16_t tagNum;
    uint16_t fsn;
    uint16_t msn;
    uint32_t timestamp;
  };

  DataPacketInfoForNak extractPacketInfo(const Packet& packet);

  BaseHeader createReplyBaseHeader(const BaseHeader& rxBaseHeader);

  // Returns nullptr for an HRNR on a non-data packet.
  std::unique_ptr<AckPacket> makeNak(
      const Packet& packet,
      AckStatus ackStatus,
      std::optional<uint8_t> rnrBackoffTimeExp = std::nullopt,
      std::optional<uint16_t> flowCount = std::nullopt);

  std::unique_ptr<AckPacket> makePreparedNak(
      const Packet& packet,
      AckHeader ackHeader);

  std::unique_ptr<AckPacket> makeFlowIdNak(
      const Packet& packet,
      uint16_t flowCount);

  std::unique_ptr<AckPacket> makeInvalidRequestNak(const Packet& packet);

  std::unique_ptr<AckPacket> makeHrnr(const Packet& packet);

  std::unique_ptr<PingPacket> makePingResponse(
      std::unique_ptr<PingPacket> pingPacket,
      const folly::IPAddress& requesterAddress);

  // Injected dependencies.
  // Owned by MetaRoceVerbs.
  folly::Synchronized<folly::F14FastMap<uint32_t, std::unique_ptr<Qp>>>&
      qpNumToQp_;
  // Required PingController for dispatching ping responses.
  PingController& pingController_;
  ReplySender replySender_;
  // Points to MetaRoceVerbs::activePortSet_ when multiport is active.
  const std::atomic<uint16_t>* activePortSet_{nullptr};

  // Configuration.
  const uint16_t metaRoceSendToPort_; // for naks we send without state.

  // Runtime state.
  // Owned receive loop when constructed with local addresses; reset in
  // ~Receiver() before other members are destroyed so reader threads stop
  // first.
  std::unique_ptr<SocketReceiveLoop> receiveLoop_;

  // Counters.
  std::atomic<uint64_t> unsupportedVersionDiscards_{0};
  std::atomic<uint64_t> srcQpMismatchDiscards_{0};

  // Test-only support.
  folly::IPAddress defaultLocalAddr_;

  [[nodiscard]] uint16_t loadActivePortSet() const {
    return activePortSet_ ? activePortSet_->load(std::memory_order_relaxed) : 0;
  }
};

} // namespace libsoftmetaroce
