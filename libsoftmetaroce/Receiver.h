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
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

DECLARE_uint32(libsoftmetaroce_recv_threads);

namespace libsoftmetaroce {

class PingController;

inline constexpr uint8_t kHrnrBackoffTimeExp = kDefaultRnrBackoffTimeExp;

class Receiver : public folly::NonCopyableNonMovable {
 public:
  // Must support concurrent invocation and must not throw.
  using ReplySender = folly::Function<void(
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& gidEntry,
      const folly::SocketAddress& dest,
      std::unique_ptr<Packet> reply)>;

  // Constructor for multiple local addresses (multi-GID support). With
  // libsoftmetaroce_recv_threads > 1, packets spread across reader threads and
  // a per-QP lock serializes each QP's receive state.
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

  // Add a new local address to listen on. Must be called before the receiver
  // is fully started (i.e., during initialization).
  void addLocalAddress(
      folly::IPAddress localAddr,
      const std::function<std::pair<
          std::unique_ptr<folly::AsyncUDPSocket>,
          std::unique_ptr<Modifier>>(folly::EventBase*)>& socketMaker,
      const uint16_t metaRoceBindToPort,
      const ibv_gid_entry& entry = ibv_gid_entry{});

  // Check if this receiver is listening on the given address.
  bool hasLocalAddress(const folly::IPAddress& addr) const;

  // Wait out any in-flight receive callback on every reader thread, so a caller
  // that removed a QP from the map can destroy it without racing a reader. Call
  // from off the reader threads.
  void drainInFlightReceives();

  [[nodiscard]] uint64_t getUnsupportedVersionDiscardCount() const {
    return unsupportedVersionDiscards_.load(std::memory_order_relaxed);
  }

  [[nodiscard]] uint64_t getSrcQpMismatchDiscardCount() const {
    return srcQpMismatchDiscards_.load(std::memory_order_relaxed);
  }

  // Test-only: a reader's EventBase, so tests drive the receive path on the
  // thread that owns the reader sockets (matching production).
  folly::EventBase& readerEventBaseForTest(size_t index = 0) {
    return readerThreads_[index].evb;
  }

  // Test-only: delivers a decoded packet as if it arrived on localAddr.
  void processIngressForTest(
      std::unique_ptr<IngressPacket> ingressPacket,
      const folly::IPAddress& localAddr = {},
      const ibv_gid_entry& gidEntry = {}) noexcept {
    processIngress(
        std::move(ingressPacket),
        localAddr.empty() && !localAddrs_.empty() ? localAddrs_.front()
                                                  : localAddr,
        gidEntry);
  }

 private:
  // Null when there is no such queue pair. The result stays valid after the map
  // lock is released: teardown drains the readers before destroying a Qp.
  Qp* findQp(uint32_t qpn);

  // Per-packet receive processing (QP lookup, RxFlow, ACK/NAK), on a reader
  // thread. With multiple readers a per-QP lock serializes a QP's processing.
  void processIngress(
      std::unique_ptr<IngressPacket> ingressPacket,
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& gidEntry) noexcept;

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

  // One receive thread: its own EventBase/thread and one SO_REUSEPORT socket
  // per local GID. libsoftmetaroce_recv_threads=N makes N of these, all binding
  // the same ports so the kernel load-balances a GID's reads across them.
  struct ReaderThread {
    folly::EventBase evb;
    std::thread thread;
    // One socket per local GID (address), all on this thread's EventBase.
    std::vector<std::unique_ptr<WireChannel>> sockets;
  };

  // Helper to create and bind a socket for a given local address on a reader.
  void createSocketForAddress(
      ReaderThread& reader,
      folly::IPAddress localAddr,
      const std::function<std::pair<
          std::unique_ptr<folly::AsyncUDPSocket>,
          std::unique_ptr<Modifier>>(folly::EventBase*)>& socketMaker,
      const uint16_t metaRoceBindToPort,
      const ibv_gid_entry& entry);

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

  // Configuration. localAddrs_ is appended to after construction, so not const.
  std::vector<folly::IPAddress> localAddrs_; // all local ipv6 addresses/gids
  const uint16_t metaRoceSendToPort_; // for naks we send without state.

  // Runtime state.

  // An EventBase cannot be moved and a deque never relocates; [0] always
  // exists, [1..] only when libsoftmetaroce_recv_threads > 1.
  std::deque<ReaderThread> readerThreads_;

  // Caches readerThreads_.size() > 1.
  bool multiReader_{false};

  // A modifier's timer thread costs the reader threads their exclusion just as
  // a second reader would. Set per reader; multiReader_ short-circuits it.
  bool modifierDefersReceive_{false};

  // Counters.
  std::atomic<uint64_t> unsupportedVersionDiscards_{0};
  std::atomic<uint64_t> srcQpMismatchDiscards_{0};

  [[nodiscard]] uint16_t loadActivePortSet() const {
    return activePortSet_ ? activePortSet_->load(std::memory_order_relaxed) : 0;
  }
};

} // namespace libsoftmetaroce
