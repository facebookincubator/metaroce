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

#include <libsoftmetaroce/Sender.h>

#include <folly/ScopeGuard.h>
#include <folly/coro/BlockingWait.h>
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include <libsoftmetaroce/ClockSource.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/WireChannel.h>
#include <algorithm>
#include <cerrno>
#include <stdexcept>
#include <string>

namespace libsoftmetaroce {

namespace {
bool socketsAlreadyAdjacent(
    const std::vector<std::unique_ptr<struct EgressPacket>>& batch) {
  for (auto run = batch.begin(); run != batch.end();) {
    const WireChannel* const socket = (*run)->socketToSendOn;
    const auto onSocket = [socket](const auto& packet) {
      return packet->socketToSendOn == socket;
    };
    const auto runEnd = std::find_if_not(run, batch.end(), onSocket);
    if (std::any_of(runEnd, batch.end(), onSocket)) {
      return false;
    }
    run = runEnd;
  }
  return true;
}

// Makes each socket's packets adjacent, sockets in the order they first appear.
// Stable, so the packets on one socket keep their build order.
void groupBySocket(std::vector<std::unique_ptr<struct EgressPacket>>& batch) {
  const bool keepOrder =
      std::any_of(batch.begin(), batch.end(), [](const auto& packet) {
        return packet->keepBuildOrder;
      });
  if (keepOrder || socketsAlreadyAdjacent(batch)) {
    return;
  }
  std::vector<std::unique_ptr<struct EgressPacket>> grouped;
  grouped.reserve(batch.size());
  // A moved-from slot is null, which marks its packet as already grouped.
  for (size_t i = 0; i < batch.size(); ++i) {
    if (batch[i]) {
      const WireChannel* const socket = batch[i]->socketToSendOn;
      for (size_t j = i; j < batch.size(); ++j) {
        if (batch[j] && batch[j]->socketToSendOn == socket) {
          grouped.push_back(std::move(batch[j]));
        }
      }
    }
  }
  batch.swap(grouped);
}
} // namespace

Sender::~Sender() {
  shutdownAndJoinSendLoops();

  if (FLAGS_libsoftmetaroce_profile_send_egress) {
    const uint64_t writes = sendWriteCount_.load(std::memory_order_relaxed);
    if (writes > 0) {
      const uint64_t lockWaitNs =
          sendLockWaitNs_.load(std::memory_order_relaxed);
      const uint64_t writeNs = sendWriteNs_.load(std::memory_order_relaxed);
      const uint64_t lockPlusWriteNs = lockWaitNs + writeNs;
      const double lockWaitPct = lockPlusWriteNs > 0
          ? 100.0 * static_cast<double>(lockWaitNs) /
              static_cast<double>(lockPlusWriteNs)
          : 0.0;
      LOG(INFO) << "send-egress profile: writes=" << writes
                << " avgWrite=" << (writeNs / writes)
                << "ns avgLockWait=" << (lockWaitNs / writes)
                << "ns lockWait=" << lockWaitPct << "% of (lock+write)";
    }
  }
}

void Sender::shutdownAndJoinSendLoops() noexcept {
  cancellationSource_.requestCancellation();
  folly::coro::blockingWait([this]() -> folly::coro::Task<> {
    co_await arbiter_.shutdown();
    if (ackArbiter_ != nullptr) {
      co_await ackArbiter_->shutdown();
    }
    co_await asyncScope_.joinAsync();
  }());
}

Sender::Sender(
    QpArbiterIface& arbiter,
    DatagramSocketMaker socketMaker,
    uint16_t sendToPort,
    bool startSendLoop,
    uint32_t numSendingThreads,
    uint32_t sendBatch,
    folly::Executor::KeepAlive<> sendExecutor,
    SendWaiter waitToSend,
    QpArbiterIface* FOLLY_NULLABLE ackArbiter,
    SendWaiter waitToSendAck)
    : arbiter_(arbiter),
      ackArbiter_(ackArbiter),
      waitToSend_(std::move(waitToSend)),
      waitToSendAck_(std::move(waitToSendAck)),
      parallelSend_{numSendingThreads >= 2},
      gsoEnabled_{FLAGS_libsoftmetaroce_send == "gso"},
      sendmmsgEnabled_{FLAGS_libsoftmetaroce_send == "sendmmsg"},
      sendBatch_{sendBatch},
      sendToPort_{sendToPort},
      // In single-consumer mode the data and ACK loops write to disjoint
      // Kind::Data and Kind::Ack channels, so only parallelSend_ shares a
      // socket across send loops.
      channelPool_(std::move(socketMaker), parallelSend_) {
  // The gflag validator enforces this, but a direct caller could pass 0.
  CHECK_GE(numSendingThreads, 1u);
  CHECK(!parallelSend_ || (!sendExecutor && !waitToSend_ && !waitToSendAck_))
      << "custom send executor and send waiter require single-consumer mode";
  CHECK(!waitToSendAck_ || ackArbiter_ != nullptr)
      << "waitToSendAck requires an ACK arbiter";
  if (startSendLoop) {
    if (parallelSend_) {
      // Create the executors before adding any coroutine: a throw here then
      // leaves asyncScope_ empty, so a ctor failure needs no drain.
      for (uint32_t i = 0; i < numSendingThreads; ++i) {
        sendExecutors_.push_back(
            std::make_unique<folly::CPUThreadPoolExecutor>(
                1,
                std::make_shared<folly::NamedThreadFactory>(
                    "lsmrSend" + std::to_string(i))));
      }
      if (ackArbiter_ != nullptr) {
        sendExecutors_.push_back(
            std::make_unique<folly::CPUThreadPoolExecutor>(
                1,
                std::make_shared<folly::NamedThreadFactory>("lsmrAckSend0")));
      }
      try {
        for (uint32_t i = 0; i < numSendingThreads; ++i) {
          asyncScope_.add(co_withExecutor(
              sendExecutors_[i].get(),
              folly::coro::co_withCancellation(
                  cancellationSource_.getToken(),
                  sendLoop(arbiter_, waitToSend_))));
        }
        if (ackArbiter_ != nullptr) {
          asyncScope_.add(co_withExecutor(
              sendExecutors_[numSendingThreads].get(),
              folly::coro::co_withCancellation(
                  cancellationSource_.getToken(),
                  sendLoop(*ackArbiter_, waitToSendAck_))));
        }
      } catch (...) {
        // Constructor failure skips ~Sender; join any loops already started.
        shutdownAndJoinSendLoops();
        throw;
      }
    } else {
      folly::Executor::KeepAlive<> loopExecutor = sendExecutor
          ? std::move(sendExecutor)
          : folly::getGlobalCPUExecutor();
      try {
        asyncScope_.add(co_withExecutor(
            loopExecutor,
            folly::coro::co_withCancellation(
                cancellationSource_.getToken(),
                sendLoop(arbiter_, waitToSend_))));
        if (ackArbiter_ != nullptr) {
          asyncScope_.add(co_withExecutor(
              std::move(loopExecutor),
              folly::coro::co_withCancellation(
                  cancellationSource_.getToken(),
                  sendLoop(*ackArbiter_, waitToSendAck_))));
        }
      } catch (...) {
        // Constructor failure skips ~Sender; join any loops already started.
        shutdownAndJoinSendLoops();
        throw;
      }
    }
  }
}

folly::coro::Task<void> Sender::sendLoop(
    QpArbiterIface& arbiter,
    SendWaiter& waitToSend) {
  const bool useMmsg = !waitToSend && sendmmsgEnabled_;
  const bool useGso = !waitToSend && gsoEnabled_;
  const uint32_t batchLimit = waitToSend ? 1u : sendBatch_;
  while (true) {
    co_await folly::coro::co_safe_point;
    if (waitToSend && !co_await waitToSend()) {
      co_return;
    }
    QpArbiterIface::ClaimedPacket claimed =
        co_await arbiter.claimNextPacketToSend();
    if (!claimed.packet) {
      co_return; // shutdown: an empty claim tells this consumer to exit.
    }
    // Assert: a claim always holds a built frame, so a null inner packet
    // is an arbiter bug rather than the empty claim that signals shutdown.
    DCHECK(claimed.packet->packet) << "claimed packet holds no frame";
    // The chosen sendClaimedBatch* helper sends this QP's batch and yields
    // the QP, or keeps sending in place on a full ready queue.
    bool faulted;
    if (useMmsg) {
      faulted = co_await sendClaimedBatchInRuns(
          arbiter,
          claimed.qpNum,
          std::move(claimed.packet),
          &Sender::sameMmsgRun,
          &Sender::emitMmsgRun);
    } else if (useGso) {
      faulted = co_await sendClaimedBatchInRuns(
          arbiter,
          claimed.qpNum,
          std::move(claimed.packet),
          &Sender::sameGsoRun,
          &Sender::emitRun);
    } else {
      faulted = co_await sendClaimedBatch(
          arbiter, claimed.qpNum, std::move(claimed.packet), batchLimit);
    }
    (void)faulted;
  }
}

folly::coro::Task<bool> Sender::yieldForAnotherTurn(
    QpArbiterIface& arbiter,
    uint32_t qpNum) {
  std::unique_ptr<struct EgressPacket> next;
  while (!arbiter.reenqueueQp(qpNum) &&
         (next = arbiter.nextPacketOrIdle(qpNum)) != nullptr) {
    if (co_await writeEgress(arbiter, std::move(next))) {
      co_return true;
    }
  }
  co_return false;
}

folly::coro::Task<bool> Sender::sendClaimedBatch(
    QpArbiterIface& arbiter,
    uint32_t qpNum,
    std::unique_ptr<struct EgressPacket> first,
    uint32_t batchLimit) {
  bool faulted = co_await writeEgress(arbiter, std::move(first));
  std::unique_ptr<struct EgressPacket> next;
  uint32_t sent = 1;
  for (; !faulted && sent < batchLimit &&
       (next = arbiter.nextPacketOrIdle(qpNum)) != nullptr;
       ++sent) {
    faulted = co_await writeEgress(arbiter, std::move(next));
  }
  const bool ranDry = !faulted && sent < batchLimit;
  if (faulted || ranDry) {
    co_return faulted;
  }
  co_return co_await yieldForAnotherTurn(arbiter, qpNum);
}

folly::coro::Task<bool> Sender::sendClaimedBatchInRuns(
    QpArbiterIface& arbiter,
    uint32_t qpNum,
    std::unique_ptr<struct EgressPacket> first,
    SameRunFn sameRun,
    EmitRunFn emitRunFn) {
  // The turn lasts until the batch is sent, so no other send thread can send a
  // flow's later frames ahead of this batch.
  std::vector<std::unique_ptr<struct EgressPacket>> batch =
      arbiter.buildBatch(qpNum, std::move(first), sendBatch_);
  const bool ranDry = batch.size() < sendBatch_;
  if (co_await emitInRuns(arbiter, batch, sameRun, emitRunFn)) {
    co_return true;
  }
  if (ranDry) {
    // Usually settles the QP. A packet readied during the send is a full batch
    // of one.
    std::unique_ptr<struct EgressPacket> readied =
        arbiter.nextPacketOrIdle(qpNum);
    if (!readied) {
      co_return false;
    }
    if (co_await writeEgress(arbiter, std::move(readied))) {
      co_return true;
    }
  }
  co_return co_await yieldForAnotherTurn(arbiter, qpNum);
}

folly::coro::Task<bool> Sender::emitInRuns(
    QpArbiterIface& arbiter,
    std::vector<std::unique_ptr<struct EgressPacket>>& batch,
    SameRunFn sameRun,
    EmitRunFn emitRunFn) {
  // gso already builds a run per flow, holding the flow while it can send.
  if (sendmmsgEnabled_) {
    groupBySocket(batch);
  }
  for (size_t runStart = 0; runStart < batch.size();) {
    size_t runEnd = runStart + 1;
    while (runEnd < batch.size() && sameRun(*batch[runStart], *batch[runEnd])) {
      ++runEnd;
    }
    // A faulting run already parked the QP, so stop there.
    if (co_await (this->*emitRunFn)(arbiter, batch, runStart, runEnd)) {
      co_return true;
    }
    runStart = runEnd;
  }
  co_return false;
}

folly::coro::Task<bool> Sender::emitRun(
    QpArbiterIface& arbiter,
    std::vector<std::unique_ptr<struct EgressPacket>>& batch,
    size_t runStart,
    size_t runEnd) {
  // Every claimed egress packet has a resolved send socket.
  auto& socket = *CHECK_NOTNULL(batch[runStart]->socketToSendOn);
  // getGSO() is read unlocked with no unsynchronized writer: gsoUnsupported_
  // is atomic, and modifier_ is set at construction and cleared only in
  // close(), which runs after these send loops drain.
  const bool useGso = (runEnd - runStart) > 1 &&
      batch[runStart]->rxmitType == EgressPacket::RxmitType::None &&
      socket.getGSO() >= 0;
  if (!useGso) {
    for (size_t k = runStart; k < runEnd; ++k) {
      if (co_await writeEgress(arbiter, std::move(batch[k]))) {
        co_return true;
      }
    }
    co_return false;
  }
  // Same-run packets are equal size, so a fixed segment count fits the byte
  // budget; a longer run becomes several writeGSO calls.
  const size_t segBytes =
      std::max<size_t>(1, batch[runStart]->packet->getSizeBytes());
  const size_t maxSegs = std::max<size_t>(
      1, std::min<size_t>(kGsoMaxSegments, kMaxGsoBytes / segBytes));
  for (size_t chunk = runStart; chunk < runEnd; chunk += maxSegs) {
    const size_t end = std::min(runEnd, chunk + maxSegs);
    ssize_t written = 0;
    int writeErrno = 0;
    {
      // AsyncUDPSocket is not thread-safe; serialize the GSO frame+write on
      // this socket when senders share it; a no-op lock for a single sender.
      auto lock = socket.lockForWrite();
      socket.beginGsoBatch();
      try {
        for (size_t k = chunk; k < end; ++k) {
          socket.write(
              folly::SocketAddress(batch[k]->remoteAddr, sendToPort_),
              std::move(batch[k]->packet));
        }
        // flushGsoBatch performs the send and reports a throwing syscall as a
        // failed write, so no exception escapes to strand the claimed QP.
        written = socket.flushGsoBatch();
        // Read errno immediately after the flush, before any later call can
        // overwrite the thread-local value.
        writeErrno = errno;
      } catch (const std::exception& ex) {
        // A throw must not escape without releasing the QP; treat it as a
        // fault, mirroring writeEgress.
        socket.abortGsoBatch();
        written = -1;
        writeErrno = EIO;
        LOG(WARNING) << "GSO accumulate threw, treating as egress fault: "
                     << ex.what();
      } catch (...) {
        socket.abortGsoBatch();
        written = -1;
        writeErrno = EIO;
        LOG(DFATAL)
            << "GSO accumulate threw a non-std exception, treating as fault";
      }
    }
    if (written <= 0) {
      // Only a buffer-full EAGAIN is transient (keep GSO, park the QP); any
      // other non-positive result -- a real errno or an unexpected 0 --
      // disables GSO so we fall back to per-packet instead of retrying GSO.
      const bool bufferFull = written < 0 && writeErrno == EAGAIN;
      if (!bufferFull && socket.disableGso()) {
        LOG(WARNING) << "GSO write failed (written=" << written
                     << " errno=" << writeErrno
                     << "); falling back to per-packet writes";
      }
      // Report EAGAIN even for a real errno so handleFaultOnEgress parks the
      // QP instead of LOG(FATAL)-ing; GSO is now off, so a real error
      // resurfaces on the per-packet fallback and the RTO covers the drop.
      // batch[chunk]'s frame was already moved into the GSO batch above, so
      // its packet is null here; the handler re-enqueues by qpNum.
      co_await arbiter.handleFaultOnEgress(std::move(batch[chunk]), EAGAIN);
      co_return true;
    }
  }
  co_return false;
}

folly::coro::Task<bool> Sender::emitMmsgRun(
    QpArbiterIface& arbiter,
    std::vector<std::unique_ptr<struct EgressPacket>>& batch,
    size_t runStart,
    size_t runEnd) {
  // Every claimed egress packet has a resolved send socket.
  auto& socket = *CHECK_NOTNULL(batch[runStart]->socketToSendOn);
  const bool useMmsg = (runEnd - runStart) > 1 &&
      batch[runStart]->rxmitType == EgressPacket::RxmitType::None &&
      socket.canBatchWritem();
  if (!useMmsg) {
    for (size_t k = runStart; k < runEnd; ++k) {
      if (co_await writeEgress(arbiter, std::move(batch[k]))) {
        co_return true;
      }
    }
    co_return false;
  }
  int sent = 0;
  {
    // AsyncUDPSocket is not thread-safe; serialize the writem on this socket
    // when senders share it; a no-op lock for a single sender.
    auto lock = socket.lockForWrite();
    socket.beginWritemBatch();
    try {
      for (size_t k = runStart; k < runEnd; ++k) {
        socket.write(
            folly::SocketAddress(batch[k]->remoteAddr, sendToPort_),
            std::move(batch[k]->packet));
      }
      sent = socket.flushWritemBatch();
    } catch (const std::exception& ex) {
      // A throw must not escape without releasing the QP; treat it as a
      // fault, mirroring writeEgress.
      socket.abortWritemBatch();
      sent = -1;
      LOG(WARNING) << "writem accumulate threw, treating as egress fault: "
                   << ex.what();
    } catch (...) {
      socket.abortWritemBatch();
      sent = -1;
      LOG(DFATAL)
          << "writem accumulate threw a non-std exception, treating as fault";
    }
  }
  if (sent <= 0) {
    // sendmmsg does not return 0 for a non-empty batch, so only -1 is
    // expected; the consumed frames recover via the retransmit timer.
    // flushWritemBatch already logged the failing errno.
    co_await arbiter.handleFaultOnEgress(std::move(batch[runStart]), EAGAIN);
    co_return true;
  }
  if (static_cast<size_t>(sent) < runEnd - runStart) {
    // Partial sendmmsg: the unsent tail's IOBufs are already consumed, so
    // fault the first unsent packet to re-service the QP; the dropped tail
    // recovers via the retransmit timer.
    co_await arbiter.handleFaultOnEgress(
        std::move(batch[runStart + sent]), EAGAIN);
    co_return true;
  }
  co_return false;
}

folly::coro::Task<bool> Sender::writeEgress(
    QpArbiterIface& arbiter,
    std::unique_ptr<struct EgressPacket> egressPacket) {
  // writeEgress receives only claimed egress packets.
  auto& egress = *CHECK_NOTNULL(egressPacket.get());
  // Every claimed egress packet has a resolved send socket.
  auto& socket = *CHECK_NOTNULL(egress.socketToSendOn);
  ssize_t written = 0;
  int writeErrno = 0;
  // Only the parallel path takes the per-socket lock, so the lock-wait sample
  // is meaningful only then; skip profiling in single-consumer runs.
  const bool profileEgress =
      FLAGS_libsoftmetaroce_profile_send_egress && parallelSend_;
  // Reads the clock only while profiling, so the disabled path stays a plain
  // write with no added clock reads.
  const auto sampleNs = [profileEgress]() -> uint64_t {
    return profileEgress ? steadyNowNs() : 0;
  };
  const uint64_t beforeLockNs = sampleNs();
  uint64_t afterLockNs = 0;
  uint64_t beforeWriteNs = 0;
  uint64_t afterWriteNs = 0;
  {
    // AsyncUDPSocket is not thread-safe; serialize the cmsg-set + write on
    // this socket so parallel senders servicing QPs that share it do not
    // race. Released before the fault co_await below; a no-op lock in single
    // send.
    auto sockLk = socket.lockForWrite();
    afterLockNs = sampleNs();
    // A Fast retransmit lowers the packet's hop limit via a non-default cmsg;
    // the func persists on this socket, which is shared across QPs.
    const bool fastRetx = egress.rxmitType == EgressPacket::RxmitType::Fast;
    if (fastRetx) {
      socket.setAdditionalCmsgsFunc(([]() {
        folly::SocketCmsgMap map;
        map[{IPPROTO_IPV6, IPV6_HOPLIMIT}] = kFastRetransmitHopLimit;
        return map;
      }));
    }
    // Restore on every exit path, incl. a throwing write(): a leaked
    // fast-retransmit hop limit would corrupt later sends on this shared
    // socket.
    SCOPE_EXIT {
      if (fastRetx) {
        socket.setAdditionalCmsgsFunc(([]() { return folly::none; }));
      }
    };
    // Build the destination first: a temporary destroyed between write() and
    // the errno snapshot below could clobber errno.
    const folly::SocketAddress dest(egress.remoteAddr, sendToPort_);
    beforeWriteNs = sampleNs();
    try {
      written = socket.write(dest, std::move(egress.packet));
      // Snapshot write()'s errno now: a later call could overwrite the
      // thread-local errno before the fault handler below reads it.
      writeErrno = errno;
    } catch (const std::exception& ex) {
      // A throwing write() must not escape: it would unwind sendLoop before
      // the QP is returned and strand the claimed QP. Treat it as a fault so
      // the arbiter parks the QP and the send loop survives.
      written = -1;
      writeErrno = EIO;
      LOG(WARNING) << "socket->write() threw, treating as egress fault: "
                   << ex.what();
    } catch (...) {
      // A non-std::exception throwable is unexpected (likely a programming
      // error); surface it in dev/test via DFATAL, but keep the same
      // don't-strand contract in prod.
      written = -1;
      writeErrno = EIO;
      LOG(DFATAL)
          << "socket->write() threw a non-std exception, treating as fault";
    }
    afterWriteNs = sampleNs();
  }
  // Record profiling outside the critical section so the atomics do not
  // extend the hold time and inflate the lock-wait they measure.
  if (profileEgress) {
    sendLockWaitNs_.fetch_add(
        afterLockNs - beforeLockNs, std::memory_order_relaxed);
    sendWriteNs_.fetch_add(
        afterWriteNs - beforeWriteNs, std::memory_order_relaxed);
    sendWriteCount_.fetch_add(1, std::memory_order_relaxed);
  }
  if (written <= 0) {
    // The packet was std::move()d above. Ensure the fault handler doesn't use
    // it.
    egress.packet = nullptr;
    co_await arbiter.handleFaultOnEgress(std::move(egressPacket), writeErrno);
    co_return true;
  }
  co_return false;
}

} // namespace libsoftmetaroce
