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

#include <folly/CancellationToken.h>
#include <folly/Executor.h>
#include <folly/Function.h>
#include <folly/Utility.h>
#include <folly/coro/AsyncScope.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/io/async/AsyncUDPSocket.h>
#include <folly/io/async/EventBase.h>
#include <infiniband/verbs.h>
#include <libsoftmetaroce/EgressPacket.h>
#include <libsoftmetaroce/QpArbiterIface.h>
#include <libsoftmetaroce/SendChannelPool.h>
#include <libsoftmetaroce/WireChannel.h>
#include <atomic>
#include <functional>
#include <memory>
#include <vector>

namespace libsoftmetaroce {
/*
 * Runs the send loop(s) over QpArbiterIface and delegates send-socket
 * management to an owned SendChannelPool.
 */
class Sender : public folly::NonCopyableNonMovable {
 public:
  constexpr static uint16_t kMaxNumSockets = SendChannelPool::kMaxChannels;
  constexpr static uint16_t kDefaultSendToPort = 0xace; // will be replaced

  // Awaited before each arbiter claim; returning false ends the send loop.
  using SendWaiter = folly::Function<folly::coro::Task<bool>()>;

  explicit Sender(
      QpArbiterIface& arbiter,
      DatagramSocketMaker socketMaker,
      uint16_t sendToPort = kDefaultSendToPort,
      uint32_t numSendingThreads = 1,
      uint32_t sendBatch = 1,
      folly::Executor::KeepAlive<> sendExecutor = {},
      SendWaiter waitToSend = {},
      QpArbiterIface* FOLLY_NULLABLE ackArbiter = nullptr,
      SendWaiter waitToSendAck = {})
      : Sender(
            arbiter,
            std::move(socketMaker),
            sendToPort,
            true,
            numSendingThreads,
            sendBatch,
            std::move(sendExecutor),
            std::move(waitToSend),
            ackArbiter,
            std::move(waitToSendAck)) {}

  explicit Sender(
      QpArbiterIface& arbiter,
      uint16_t sendToPort = kDefaultSendToPort,
      uint32_t numSendingThreads = 1)
      : Sender(
            arbiter,
            defaultUdpDatagramSocketMaker(),
            sendToPort,
            true,
            numSendingThreads) {}

  Sender(Sender&&) = delete;
  Sender& operator=(Sender&&) = delete;

  virtual ~Sender();

  /*
   * Creates up to kMaxNumSockets sockets and binds them. Returns the next
   * socket Id, in a round robin fashion, to be used by a flow.
   */
  // Non-virtual convenience overload for callers that do not have an entry.
  uint16_t getSocketIdFromAddress(const folly::IPAddress& localAddr) {
    return channelPool_.getChannelIdFromAddress(localAddr);
  }

  uint16_t getSocketIdFromAddress(
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& entry) {
    return channelPool_.getChannelIdFromAddress(localAddr, entry);
  }

  // Lock-free hot path: delegates to SendChannelPool::getChannel().
  WireChannel* getSendSocket(uint16_t socketId, EgressPacket::Kind kind) {
    return channelPool_.getChannel(socketId, kind);
  }

  /*
   * Return the local address for a given socketId
   */
  folly::IPAddress getAddressFromSocketId(const uint16_t socketId) {
    return channelPool_.getAddressFromChannelId(socketId);
  }

  // Return a same-address alternative, creating one if allowed, or socketId.
  // At capacity, reuse an existing socket; new-socket construction may throw.
  [[nodiscard]] uint16_t getAlternateSocket(const uint16_t socketId) {
    return channelPool_.getAlternateChannel(socketId);
  }

  /*
   * Return the next socket on socketId's local address, so successive calls
   * cycle through that address's sockets; each binds its own UDP source port,
   * which changes the ACK entropy. Where socketId is alone on its address,
   * creates another there if the socket limit allows. Returns socketId on a
   * raw transport or when it cannot create one.
   */
  [[nodiscard]] uint16_t getAlternateAckSocket(uint16_t socketId) {
    return channelPool_.getAlternateAckChannel(socketId);
  }

  // The per-turn send cap, so a QP can bound how long it holds one tx flow.
  [[nodiscard]] uint32_t getSendBatch() const {
    return waitToSend_ ? 1u : sendBatch_;
  }

  // This is for testing purpose only.
  folly::AsyncUDPSocket* getSocketById(
      uint16_t socketId,
      EgressPacket::Kind kind = EgressPacket::Kind::Data) {
    return channelPool_.getSocketByIdForTest(socketId, kind);
  }

 protected:
  // Caps how many sockets this sender may create (clamped to
  // [1, kMaxNumSockets]). Takes effect for subsequent allocations.
  void setSocketLimit(size_t limit) {
    channelPool_.setMaxChannels(limit);
  }

  // Join asyncScope_ before it is destroyed (folly AsyncScope contract).
  // noexcept: these should not throw, and a throw during teardown or
  // construction failure could only make things worse.
  void shutdownAndJoinSendLoops() noexcept;

  /*
   * Protected constructor used by test subclasses (e.g., LimitedTestSender)
   * to control whether the send loops are started. When startSendLoop
   * is false, the Sender can be used purely for socket management without the
   * automatic packet sending behavior, allowing tests to manually control
   * packet transmission via getNextPacketToSend().
   */
  explicit Sender(
      QpArbiterIface& arbiter,
      DatagramSocketMaker socketMaker,
      uint16_t sendToPort,
      bool startSendLoop,
      uint32_t numSendingThreads = 1,
      uint32_t sendBatch = 1,
      folly::Executor::KeepAlive<> sendExecutor = {},
      SendWaiter waitToSend = {},
      QpArbiterIface* FOLLY_NULLABLE ackArbiter = nullptr,
      SendWaiter waitToSendAck = {});

  // Runs until the arbiter shuts down or the send waiter returns false.
  folly::coro::Task<void> sendLoop(
      QpArbiterIface& arbiter,
      SendWaiter& waitToSend);

  // Yield the claimed QP for a fair turn; if the ready queue is full, keep
  // sending its packets in place rather than dropping it.
  folly::coro::Task<bool> yieldForAnotherTurn(
      QpArbiterIface& arbiter,
      uint32_t qpNum);

  // Send a short batch while we own this QP: fewer ready-queue round-trips and
  // better cache locality, bounded by batchLimit so other QPs still progress
  // and shutdown waits at most one short batch of non-blocking sends.
  folly::coro::Task<bool> sendClaimedBatch(
      QpArbiterIface& arbiter,
      uint32_t qpNum,
      std::unique_ptr<struct EgressPacket> first,
      uint32_t batchLimit);

  // Whether two adjacent packets belong to the same emit run.
  using SameRunFn =
      bool (*)(const struct EgressPacket&, const struct EgressPacket&);
  // Emits one run; the coalescing form (writeGSO or sendmmsg) is the emitter's
  // choice.
  using EmitRunFn = folly::coro::Task<bool> (Sender::*)(
      QpArbiterIface&,
      std::vector<std::unique_ptr<struct EgressPacket>>&,
      size_t,
      size_t);

  // Build the whole batch before locking, so the per-socket write lock covers
  // only the emit.
  folly::coro::Task<bool> sendClaimedBatchInRuns(
      QpArbiterIface& arbiter,
      uint32_t qpNum,
      std::unique_ptr<struct EgressPacket> first,
      SameRunFn sameRun,
      EmitRunFn emitRunFn);

  // Under sendmmsg the batch is first grouped by socket. Returns true if a run
  // faulted. No run after a faulted one is sent.
  folly::coro::Task<bool> emitInRuns(
      QpArbiterIface& arbiter,
      std::vector<std::unique_ptr<struct EgressPacket>>& batch,
      SameRunFn sameRun,
      EmitRunFn emitRunFn);

  // Packets that may share one GSO datagram: same send socket (which implies
  // the CoS), destination, framed size, and retransmit type. GSO segments are
  // uniform, go to one destination (one gsoDest_), and share one cmsg/TOS.
  static bool sameGsoRun(
      const struct EgressPacket& a,
      const struct EgressPacket& b) {
    // The arbiter supplies frames before run formation; emission moves them.
    return a.socketToSendOn == b.socketToSendOn &&
        a.remoteAddr == b.remoteAddr && a.rxmitType == b.rxmitType &&
        CHECK_NOTNULL(a.packet.get())->getSizeBytes() ==
        CHECK_NOTNULL(b.packet.get())->getSizeBytes();
  }

  // Emit one same-run group: per-packet unless the run holds more than one
  // packet, none a retransmit (which carries a per-packet cmsg), and the socket
  // supports GSO -- then as writeGSO calls each capped at kMaxGsoBytes/
  // kGsoMaxSegments so the kernel never sees an over-size datagram (EMSGSIZE).
  folly::coro::Task<bool> emitRun(
      QpArbiterIface& arbiter,
      std::vector<std::unique_ptr<struct EgressPacket>>& batch,
      size_t runStart,
      size_t runEnd);

  // Packets that may share one sendmmsg call: same send socket (which implies
  // the CoS) and retransmit type. Datagram sizes may differ.
  static bool sameMmsgRun(
      const struct EgressPacket& a,
      const struct EgressPacket& b) {
    return a.socketToSendOn == b.socketToSendOn && a.rxmitType == b.rxmitType;
  }

  // Emit one same-run group: per-packet unless the run holds more than one
  // packet, none a retransmit (which carries a per-packet cmsg), and the socket
  // supports writem -- then as one sendmmsg holding the per-socket write lock.
  folly::coro::Task<bool> emitMmsgRun(
      QpArbiterIface& arbiter,
      std::vector<std::unique_ptr<struct EgressPacket>>& batch,
      size_t runStart,
      size_t runEnd);

  /*
   * Write one built packet to its socket. Returns true if the write faulted
   * (already handed to `arbiter` via handleFaultOnEgress).
   */
  folly::coro::Task<bool> writeEgress(
      std::unique_ptr<struct EgressPacket> egressPacket) {
    return writeEgress(arbiter_, std::move(egressPacket));
  }
  folly::coro::Task<bool> writeEgress(
      QpArbiterIface& arbiter,
      std::unique_ptr<struct EgressPacket> egressPacket);

  // Injected dependencies (arbiters owned by MetaRoceVerbs).
  QpArbiterIface& arbiter_;
  QpArbiterIface* const ackArbiter_{nullptr};
  SendWaiter waitToSend_;
  SendWaiter waitToSendAck_;

  // Configuration.
  // True when N>=2 send loops run; gates the per-socketId write lock.
  const bool parallelSend_{false};
  // Coalesce each turn's batch into GSO writes (--libsoftmetaroce_send=gso).
  const bool gsoEnabled_{false};
  // Coalesce each turn's batch into one sendmmsg
  // (--libsoftmetaroce_send=sendmmsg).
  const bool sendmmsgEnabled_{false};
  // Max packets a send loop sends from one claimed QP per turn (1 = one per
  // claim); >1 amortizes the ready-queue round-trip and improves cache
  // locality.
  const uint32_t sendBatch_{1};
  const uint16_t sendToPort_;

  // Runtime state.
  // Declared before asyncScope_ and sendExecutors_ so send loops join before
  // sockets are closed and destroyed.
  SendChannelPool channelPool_;
  folly::coro::AsyncScope asyncScope_;
  folly::CancellationSource cancellationSource_;
  // One dedicated executor per parallel send loop (empty in single-send mode).
  // Outlives the send loops, which ~Sender joins before these are destroyed.
  std::vector<std::unique_ptr<folly::CPUThreadPoolExecutor>> sendExecutors_;
  // Optional send-egress timing (--libsoftmetaroce_profile_send_egress): the
  // per-socket write-lock wait vs the socket->write() (sendmsg) cost in the
  // per-packet writeEgress path only; batched send modes are not timed. Logged
  // at teardown.
  std::atomic<uint64_t> sendLockWaitNs_{0};
  std::atomic<uint64_t> sendWriteNs_{0};
  std::atomic<uint64_t> sendWriteCount_{0};
};

} // namespace libsoftmetaroce
