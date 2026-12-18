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

#include <libsoftmetaroce/TxFlow.h>

#include <bitset>

#include <folly/lang/Switch.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <libsoftmetaroce/ClockSource.h>
#include <libsoftmetaroce/EgressPacket.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/RnrState.h>
#include <libsoftmetaroce/Tag.h>
#include <libsoftmetaroce/TagSet.h>
#include <libsoftmetaroce/WrappingCompare.h>
#include <libsoftmetaroce/codec/Header.h>
#include <libsoftmetaroce/congestion_control/CongestionController.h>
#include <exception>
#include <limits>
#include <unordered_map>

DEFINE_uint32(
    libsoftmetaroce_rtos_before_repath,
    1,
    "Try to repath (change entropy) if this many RTOs have occurred on a socket");

DEFINE_uint32(
    libsoftmetaroce_rto_retransmission_count,
    0,
    "Maximum oldest unacknowledged packets retransmitted per RTO; 0 sends all");

DEFINE_uint32(
    libsoftmetaroce_linear_rto_retries,
    1,
    "Number of consecutive RTO timeouts that keep the base RTO before "
    "exponential back-off begins (0 backs off from the first timeout).");

DECLARE_uint32(libsoftmetaroce_min_rto_us);
DEFINE_bool(
    libsoftmetaroce_slow_receiver,
    true,
    "apply settings that accommodate a slow receiver: ignore staleness of "
    "acks, seed a 250ms RTT deviation prior, and cap RTO at 2s unless "
    "--libsoftmetaroce_max_rto_us is explicitly set.");

DEFINE_uint32(
    libsoftmetaroce_initial_est_rtt_us,
    200,
    "Smoothed RTT a new flow assumes before its first RTT sample. With "
    "--libsoftmetaroce_initial_mdev_rtt_us this fixes the cold-start RTO, "
    "which is estRtt + 4*mdev.");

DEFINE_uint32(
    libsoftmetaroce_initial_mdev_rtt_us,
    1000,
    "RTT mean deviation a new flow assumes before its first RTT sample. Left "
    "unset, --libsoftmetaroce_slow_receiver supplies 250ms instead, holding "
    "the cold-start RTO near a second; setting this takes precedence.");

DEFINE_uint32(
    libsoftmetaroce_rto_rho_us,
    0,
    "Rho, added to srtt + 4*mdev in the retransmission timeout, in "
    "microseconds.");

namespace {
// Both initial-estimate flags reach their uint32_t nanosecond fields as
// `value * kNsPerUs`, which wraps rather than saturating. Reject the value at
// parse time so no conversion site has to re-check it.
bool validateInitialRttUs(const char* flagname, uint32_t valueUs) {
  constexpr uint32_t kMaxUs =
      std::numeric_limits<uint32_t>::max() / libsoftmetaroce::kNsPerUs;
  if (valueUs > kMaxUs) {
    LOG(ERROR) << flagname << "=" << valueUs << "us exceeds the maximum "
               << kMaxUs << "us; converting it to nanoseconds would overflow";
    return false;
  }
  return true;
}
} // namespace

DEFINE_validator(libsoftmetaroce_initial_est_rtt_us, &validateInitialRttUs);
DEFINE_validator(libsoftmetaroce_initial_mdev_rtt_us, &validateInitialRttUs);
DEFINE_validator(libsoftmetaroce_rto_rho_us, &validateInitialRttUs);

namespace libsoftmetaroce {

namespace {

// Convert fatal NAK AckStatus to the corresponding WorkCompletionStatus.
WorkCompletionStatus ackStatusToWorkCompletionStatus(AckStatus ackStatus) {
  FOLLY_NON_EXHAUSTIVE_SWITCH({
    switch (ackStatus) {
      case AckStatus::NAK_INVALID_REQUEST:
        return kWrRemInvReqErr;
      case AckStatus::NAK_OPERATIONAL_ERROR:
        return kWrRemOpsErr;
      case AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR:
        return kWrRemAccErr;
      case AckStatus::RESERVED:
        return kWcGenErr;
      default:
        LOG(DFATAL) << "Unexpected AckStatus for error completion: "
                    << static_cast<int>(ackStatus);
        return kWcGenErr;
    }
  });
}

// Slow-receiver mode raises the RTO ceiling unless the operator set one.
uint64_t resolveMaxRtoNs(uint64_t defaultMaxRtoNs) {
  const bool maxRtoIsDefault =
      gflags::GetCommandLineFlagInfoOrDie("libsoftmetaroce_max_rto_us")
          .is_default;
  return FLAGS_libsoftmetaroce_slow_receiver && maxRtoIsDefault
      ? kSlowReceiverMaxRtoNs
      : defaultMaxRtoNs;
}

} // namespace

uint32_t resolveInitialMdevRttNs() {
  // Slow-receiver mode supplies a prior, so an operator who set a mdev wins.
  if (FLAGS_libsoftmetaroce_slow_receiver &&
      gflags::GetCommandLineFlagInfoOrDie("libsoftmetaroce_initial_mdev_rtt_us")
          .is_default) {
    return kSlowReceiverMdevRttNs;
  }
  return FLAGS_libsoftmetaroce_initial_mdev_rtt_us * kNsPerUs;
}

TxFlow::TxFlow(
    Qp& qp,
    uint16_t flowId,
    uint16_t socketId,
    Timer* qpRetxTimer,
    uint16_t portPairIdx,
    SackRetransmissionConfig sackRetxConfig,
    uint32_t initialMdevRttNs)
    : Flow(qp, flowId, socketId, portPairIdx),
      qpRetxTimer_{qpRetxTimer},
      sackRetxConfig_{sackRetxConfig},
      minRtoNs_{uint64_t{FLAGS_libsoftmetaroce_min_rto_us} * kNsPerUs},
      maxRtoNs_{resolveMaxRtoNs(kDefaultMaxRtoNs)},
      rhoNs_{FLAGS_libsoftmetaroce_rto_rho_us * kNsPerUs} {
  retxTimerCallback_ =
      std::make_unique<Timer::Callback>([this]() { onRtoWake(); });
  txState_.rtt.estRttNs = FLAGS_libsoftmetaroce_initial_est_rtt_us * kNsPerUs;
  txState_.rtt.mdevRttNs = initialMdevRttNs;

  VLOG(2) << "TxFlow Initialized, flowId: " << flowId
          << " socketId: " << socketId_
          << " repath-thresh: " << FLAGS_libsoftmetaroce_rtos_before_repath;
  LOG_FIRST_N(INFO, 1) << "SackRetransmissionMode: "
                       << toStringView(sackRetxConfig_.mode)
                       << " fraction: " << sackRetxConfig_.fraction;
}

TxFlow::TxFlow(TxFlow&& other) noexcept
    // Copy base intentionally: moving it would trigger use-after-move on
    // the subclass members accessed below.
    // NOLINTNEXTLINE(performance-move-constructor-init)
    : Flow(other),
      qpRetxTimer_{other.qpRetxTimer_},
      sackRetxConfig_{other.sackRetxConfig_},
      minRtoNs_{other.minRtoNs_},
      maxRtoNs_{other.maxRtoNs_},
      rhoNs_{other.rhoNs_},
      txState_{std::move(other.txState_)},
      consecutiveRtosWithoutAck_{other.consecutiveRtosWithoutAck_.load()},
      rtoExpiryNs_{other.rtoExpiryNs_},
      retxTimerRunning_{false},
      lastConsumedRtoCount_{other.lastConsumedRtoCount_},
      sourcePortChangePending_{other.sourcePortChangePending_} {
  other.qpRetxTimer_ = nullptr;
}

TxFlow::~TxFlow() {
  destroyRetransmissionTimer();
  if (txState_.sndUna != txState_.sndNxt) {
    LOG(WARNING) << "destroying flow with unacked data in flight";
    txState_.sndUna = txState_.sndNxt;
  }
  auto lockedRetx = retxPktsToSend_.wlock();
  if (!lockedRetx->empty()) {
    LOG(WARNING) << "destroying flow with pending retransmissions";
    lockedRetx->clear();
  }
}

uint32_t TxFlow::computeRtoIntervalUs() const {
  const auto rtos = static_cast<uint32_t>(consecutiveRtosWithoutAck_);
  const auto linearRetries = FLAGS_libsoftmetaroce_linear_rto_retries;
  const unsigned int exponent = rtos > linearRetries
      ? std::min(kMaxRtoBackoffExponent, rtos - linearRetries)
      : 0;
  const uint64_t baseRtoNs = txState_.rtt.sampled
      ? txState_.rtt.baseRtoNs(rhoNs_)
      : qp_.getQpRttEstimate().baseRtoNs(rhoNs_);
  const auto rtoNs =
      std::max(minRtoNs_, std::min(baseRtoNs << exponent, maxRtoNs_));
  // Round up so sub-microsecond remainders never produce a timeout shorter
  // than the computed nanosecond RTO.
  return static_cast<uint32_t>((rtoNs + kNsPerUs - 1) / kNsPerUs);
}

void TxFlow::onRtoWake() {
  if (qp_.isTearingDown()) {
    return;
  }
  if (!qpRetxTimer_) {
    LOG(ERROR)
        << "RTO handler invoked after timer destruction; this is an error, timers should be destroyed before QP teardown";
    return;
  }

  {
    // sndUna, sndNxt, rtoExpiryNs_, retxTimerRunning_ and
    // consecutiveRtosWithoutAck_ change only under sndCur.
    auto lockedSndCur = txState_.sndCur.wlock();
    // A send moved the expiry later after this wake was scheduled.
    if (!rtoExpired(lockedSndCur)) {
      scheduleRtoWake(lockedSndCur);
      return;
    }

    // If we can still send new data (CC window available, not HRNR blocked,
    // and have WQEs ready), skip retransmission and just signal to send.
    // This avoids wasteful retransmission when we simply haven't had CPU
    // time to send due to other transmissions or local contention.
    if (qp_.getHrnrState() != HrnrState::HRNR_PROBING &&
        qp_.getHrnrState() != HrnrState::HRNR_BLOCKED_TX &&
        qp_.congestionController_ &&
        qp_.congestionController_->getAvailableWindowSize(flowId_) > 0 &&
        static_cast<uint16_t>(txState_.sndNxt - txState_.sndUna) <
            kRtoSkipWindowThreshold) {
      if (qp_.tagSet_.findNextWqe(false /* intendToSend */).has_value()) {
        auto rtoUs = computeRtoIntervalUs();
        // The QP may be out of the ready set (see handleFaultOnEgress), and a
        // dropped signal for an unsent WQE with no frame outstanding behind it
        // leaves no other path to retry it.
        resetRtoExpiry(lockedSndCur);
        scheduleRtoWake(lockedSndCur);
        lockedSndCur.unlock();
        LOG_FIRST_N(INFO, 20)
            << "RTO expired (rto=" << rtoUs << "us) for qp "
            << qp_.getLocalQpNum() << " flow " << flowId_
            << " but can still send (window="
            << qp_.congestionController_->getAvailableWindowSize(flowId_)
            << "); rescheduling";
        qp_.signalReadyAsync();
        return;
      }
    }

    if (txState_.sndUna == txState_.sndNxt) {
      retxTimerRunning_ = false;
      return;
    }
    // The first RTO retransmits; only a later one may fail the work.
    const bool retransmissionWentUnacked = consecutiveRtosWithoutAck_ > 0;
    if (retransmissionWentUnacked && qp_.hasWatchdogExpired()) {
      retxTimerRunning_ = false;
      lockedSndCur.unlock();
      qp_.processWatchdogExpiryAsync();
      return;
    }
    ++consecutiveRtosWithoutAck_;
  }

  VLOG(2) << "RTO expired for qp: " << qp_.getLocalQpNum()
          << " flow: " << flowId_ << ". HRNR state is " << qp_.getHrnrState()
          << " una: " << txState_.sndUna << " nxt: " << txState_.sndNxt;
  prepareRetxPacketsIfAny(true /*isRtoEvent*/);

  auto lockedSndCur = txState_.sndCur.wlock();
  if (txState_.sndUna != txState_.sndNxt) {
    resetRtoExpiry(lockedSndCur);
  } else if (rtoExpired(lockedSndCur)) {
    retxTimerRunning_ = false;
    return;
  }
  scheduleRtoWake(lockedSndCur);
}

void TxFlow::restartRetransmissionTimerForTest() {
  auto lockedSndCur = txState_.sndCur.wlock();
  resetRtoExpiry(lockedSndCur);
  scheduleRtoWake(lockedSndCur);
}

void TxFlow::setRtoExpiryNsForTest(uint64_t expiryNs) {
  auto lockedSndCur = txState_.sndCur.wlock();
  rtoExpiryNs_ = expiryNs;
}

uint64_t TxFlow::getRtoExpiryNsForTest() const {
  auto lockedSndCur = txState_.sndCur.rlock();
  return rtoExpiryNs_;
}

uint64_t TxFlow::rtoExpiryFrom(uint64_t nowNs) const {
  return nowNs + uint64_t{computeRtoIntervalUs()} * kNsPerUs;
}

void TxFlow::resetRtoExpiry(const SndCurWriteLock& /*sndCurHeld*/) {
  rtoExpiryNs_ = rtoExpiryFrom(getNowNs64());
}

void TxFlow::resetRtoExpiryAndArmIfSooner(const SndCurWriteLock& sndCurHeld) {
  const uint64_t previousExpiryNs = rtoExpiryNs_;
  resetRtoExpiry(sndCurHeld);
  if (!retxTimerRunning_ || rtoExpiryNs_ < previousExpiryNs) {
    scheduleRtoWake(sndCurHeld);
  }
}

bool TxFlow::rtoExpired(const SndCurWriteLock& /*sndCurHeld*/) const {
  return getNowNs64() >= rtoExpiryNs_;
}

void TxFlow::scheduleRtoWake(const SndCurWriteLock& /*sndCurHeld*/) {
  if (qp_.isTearingDown() || !qpRetxTimer_ || !retxTimerCallback_) {
    retxTimerRunning_ = false;
    return;
  }
  retxTimerRunning_ = true;
  const uint64_t nowNs = getNowNs64();
  // A protocol clock step back, or an ACK that shrank the RTO, can leave the
  // expiry more than one RTO ahead.
  rtoExpiryNs_ = std::min(rtoExpiryNs_, rtoExpiryFrom(nowNs));
  const uint64_t untilExpiryUs = rtoExpiryNs_ > nowNs
      ? (rtoExpiryNs_ - nowNs + kNsPerUs - 1) / kNsPerUs
      : 0;
  qpRetxTimer_->scheduleTimeout(
      std::chrono::microseconds(untilExpiryUs), retxTimerCallback_.get());
}

void TxFlow::destroyRetransmissionTimer() {
  if (qpRetxTimer_ && retxTimerCallback_) {
    auto cb = retxTimerCallback_.get();
    auto holder = std::move(retxTimerCallback_);
    retxTimerCallback_ = nullptr;
    qpRetxTimer_->cancelCallback(cb);
  }
  qpRetxTimer_ = nullptr;
}

void TxFlow::releaseCanceledRetransmissionTimer() {
  retxTimerCallback_.reset();
  qpRetxTimer_ = nullptr;
}

std::optional<uint16_t> TxFlow::getTrackerOffset(
    uint16_t fsn,
    const SndCurWriteLock& /*sndCurHeld*/) const {
  const uint16_t offset = fsn - txState_.sndUna;
  if (before(fsn, txState_.sndUna) || offset >= txState_.tracker.size()) {
    return std::nullopt;
  }
  return offset;
}

std::unique_ptr<DataPacket> TxFlow::popQueuedRetxPacket() {
  return retxPktsToSend_.wlock()->popFront();
}

std::unique_ptr<DataPacket> TxFlow::tryGetRetransmissionPacket(
    const SndCurWriteLock& sndCurHeld) {
  // Popped before the tag is taken: the queueing path owns a tag and then
  // takes this deque, so taking them the other way round here would deadlock.
  for (auto retxPacket = popQueuedRetxPacket(); retxPacket != nullptr;
       retxPacket = popQueuedRetxPacket()) {
    // snd_una is cumulative and says nothing about the frames behind it: one
    // selectively acked is delivered, and its WQE may since have been freed.
    const uint16_t fsn = retxPacket->getDataHeader().getFsn();
    const auto offsetInTracker = getTrackerOffset(fsn, sndCurHeld);
    if (!offsetInTracker.has_value()) {
      VLOG(2) << "Dropping queued retx packet for qp: " << qp_.getLocalQpNum()
              << " fsn: " << fsn << " which the tracker no longer holds";
      continue;
    }
    auto& trackerEntry = txState_.tracker.at(*offsetInTracker);
    const bool isLocalDropReplay =
        std::exchange(trackerEntry.localDropQueued, false);
    if (trackerEntry.isResolved()) {
      VLOG(2) << "Dropping queued retx packet for qp: " << qp_.getLocalQpNum()
              << " fsn: " << fsn << " whose frame is already resolved";
      continue;
    }
    const auto& trackerId = trackerEntry.id;
    bool stopRetransmitting = false;
    {
      Tag& tag = qp_.existingTag(trackerId.tagNum);
      auto tagGuard = tag.scopedLock();
      stopRetransmitting =
          tag.mustStopRetransmitting(*CHECK_NOTNULL(trackerId.wqe), tagGuard);
    }
    if (stopRetransmitting) {
      VLOG(2) << "Dropping queued retx packet for qp: " << qp_.getLocalQpNum()
              << " fsn: " << fsn
              << " whose work request has no posn left to send";
      // The frame stays outstanding, and the scan that abandons it runs when
      // the RTO expires.
      resetRtoExpiryAndArmIfSooner(sndCurHeld);
      continue;
    }

    bool batchFull = false;
    if (!isLocalDropReplay && !trackerEntry.lossAccounted &&
        qp_.congestionController_ &&
        qp_.getHrnrState() == HrnrState::NORMAL_TX) {
      trackerEntry.lossAccounted = true;
      auto& pending = retxPacket->getDataHeader().getIsTimeout()
          ? txState_.chargedRtoLosses
          : txState_.chargedOutOfOrderLosses;
      batchFull = ++pending == std::numeric_limits<uint16_t>::max();
    }
    if (batchFull || retxPktsToSend_.rlock()->empty()) {
      reportSelectedLosses(sndCurHeld);
    }

    resetRtoExpiryAndArmIfSooner(sndCurHeld);
    retxPacket->getDataHeader().setTimestamp(nonZeroWireTimestamp(getNowNs()));
    VLOG(1) << "Sending retx packet for qp: " << qp_.getLocalQpNum()
            << " fsn: " << retxPacket->getDataHeader().getFsn()
            << " msn: " << retxPacket->getDataHeader().getMsn()
            << " posn: " << retxPacket->getDataHeader().getPosn()
            << " flow: " << flowId_;

    return retxPacket;
  }
  reportSelectedLosses(sndCurHeld);
  return nullptr;
}

void TxFlow::purgeRetxPktsToSend() {
  auto lockedSndCur = txState_.sndCur.wlock();
  retxPktsToSend_.wlock()->clear();
  for (auto& entry : txState_.tracker) {
    entry.localDropQueued = false;
  }
  reportSelectedLosses(lockedSndCur);
}

void TxFlow::reportSelectedLosses(const SndCurWriteLock& /*sndCurHeld*/) {
  if ((txState_.chargedOutOfOrderLosses == 0 &&
       txState_.chargedRtoLosses == 0) ||
      qp_.getHrnrState() != HrnrState::NORMAL_TX) {
    return;
  }
  using LossType = CongestionController::LossEvent::LossType;
  for (auto [charged, lossType] :
       {std::pair{&txState_.chargedOutOfOrderLosses, LossType::OutOfOrder},
        std::pair{&txState_.chargedRtoLosses, LossType::RTO}}) {
    if (*charged > 0 && qp_.congestionController_) {
      qp_.congestionController_->onPacketLoss(
          flowId_,
          CongestionController::LossEvent{
              .numLostPackets = *charged, .lossType = lossType});
    }
    *charged = 0;
  }
}

std::unique_ptr<struct EgressPacket> TxFlow::tryGetNewPacketFromWqe() {
  std::unique_ptr<DataPacket> packet;
  bool noOldFrames = false;
  SenderWake tagErrorWake = SenderWake::NOT_NEEDED;
  {
    // Acquire sndCur before findNextWqe (which acquires the Tag semaphore) so
    // the send path takes locks in sndCur->Tag order, matching the retransmit
    // path.
    auto lockedSndCur = txState_.sndCur.wlock();
    if (auto heldWqe = qp_.tagSet_.findNextWqe(true /* intendToSend */)) {
      Wqe& wqe = heldWqe->wqe;
      Tag& tag = heldWqe->tagHeld.tag();
      if (!tag.isInErrorState()) {
        try {
          noOldFrames = txState_.sndUna == txState_.sndNxt;
          packet = getNextPacketToSendFromWqe(*heldWqe, lockedSndCur);
          VLOG(2) << "TxFlow::tryGetNewPacketFromWqe() found a packet on WQE";
          tag.markProbeSentIfBlockedMsn(wqe, heldWqe->tagHeld);
        } catch (const OversizeWqeException& ex) {
          LOG(ERROR) << "Oversize WQE error: " << ex.what();
          {
            auto retirementGuard = tag.lockForWqeRetirement();
            // Handling this one work request here does not prove the tag has
            // no other pending work, so the sweep still has to run.
            tagErrorWake = qp_.enterTagError(tag, heldWqe->tagHeld);
            // Not one packet of this message was sent, so it is accounted for
            // in full here. sndCur and the Tag are both already held, in that
            // order.
            uint32_t abandonedCount = wqe.markFailing(kLocalLenErr);
            abandonedCount +=
                tag.markPendingWqesFailing(kWrFlushErr, heldWqe->tagHeld);
            qp_.subtractUnsentPosns(abandonedCount);
            tag.flushPendingReceiveWqesInError(retirementGuard);
            tag.completeSettledFailedWqes(retirementGuard);
          }
        }
      } else {
        // The WQEs live on until the tracker entries holding their frames
        // resolve; the posns abandoned here come off the unsent count now.
        qp_.subtractUnsentPosns(tag.failPendingWqesIfInError(heldWqe->tagHeld));
        VLOG(2)
            << "TxFlow::tryGetNewPacketFromWqe() error state - no packet returned";
      }
    } else {
      VLOG(2) << "TxFlow::tryGetNewPacketFromWqe() invalid WQE";
    }
  }
  // Waking the sender can block, so it waits until the scope above has
  // dropped the Tag and sndCur.
  qp_.wakeSenderAfterTagError(tagErrorWake);
  if (!packet) {
    return nullptr;
  }
  applyRtoRepath();
  maybeFailoverPort();
  if (noOldFrames) {
    applyPendingSourcePortChange();
  }
  return std::make_unique<struct EgressPacket>(
      std::move(packet),
      qp_.getSender().getSendSocket(socketId_, EgressPacket::Kind::Data),
      getRemoteAddr(),
      qp_.getLocalQpNum(),
      EgressPacket::RxmitType::None);
}

std::unique_ptr<struct EgressPacket> TxFlow::getNextPacketToSend() {
  if (disabled_) {
    VLOG(2) << "TxFlow::getNextPacketToSend() flow " << flowId_
            << " is disabled due to NAK_FLOW_ID_ERROR";
    return nullptr;
  }

  maybeFailoverPort();

  // sndCur is held across the attempt so the tracker can be consulted, in the
  // sndCur->retx order the queueing code uses.
  std::unique_ptr<DataPacket> retxPacket;
  {
    auto lockedSndCur = txState_.sndCur.wlock();
    retxPacket = tryGetRetransmissionPacket(lockedSndCur);
  }
  if (retxPacket) {
    applyRtoRepath();
    maybeFailoverPort();
    return std::make_unique<struct EgressPacket>(
        std::move(retxPacket),
        qp_.getSender().getSendSocket(socketId_, EgressPacket::Kind::Data),
        getRemoteAddr(),
        qp_.getLocalQpNum(),
        consecutiveRtosWithoutAck_ ? EgressPacket::RxmitType::Rto
                                   : EgressPacket::RxmitType::Fast);
  }

  if (qp_.congestionController_ &&
      qp_.congestionController_->getAvailableWindowSize(flowId_) == 0) {
    VLOG(2) << "TxFlow: cannot return a pkt to send due to zero window";
    return nullptr;
  }

  if (auto newPacket = tryGetNewPacketFromWqe()) {
    return newPacket;
  }

  VLOG(2) << "TxFlow::getNextPacketToSend() found no packet to send";
  return nullptr;
}

bool TxFlow::hasUnackedData() const {
  auto lockedSndCur = txState_.sndCur.rlock();
  return after(txState_.sndNxt, txState_.sndUna);
}

/*
 * Build a packet to send from specified WQE+tag. Set RTX timer and
 * update CC.
 *
 * The caller must supply a WQE eligible to send. Returns a packet; an oversize
 * WQE throws OversizeWqeException instead.
 *
 * Caller (e.g., tryGetNewPacketFromWqe) must hold sndCur.wlock().
 */
std::unique_ptr<DataPacket> TxFlow::getNextPacketToSendFromWqe(
    const Tag::HeldWqe& heldWqe,
    const SndCurWriteLock& sndCurHeld) {
  Wqe& wqe = heldWqe.wqe;
  const uint8_t tagNum = heldWqe.tagHeld.tag().getTagNum();
  auto posn = wqe.allocateNextPosn();
  qp_.tagSet_.decrementUnsentPosns();
  const uint32_t sendPayloadSize = wqe.canHaveSendPayload()
      ? wqe.getPosnPayloadSizeBytes(posn, qp_.getMtu())
      : 0;

  VLOG(2) << "TxFlow::getNextPacketToSendFromWqe: Sending data fsn: "
          << txState_.sndNxt << " msn: " << wqe.getMsn().value()
          << " posn: " << posn << " flow: " << flowId_
          << " payload(bytes): " << sendPayloadSize
          << " tagnum: " << static_cast<uint32_t>(tagNum);

  // holding sndCur write lock
  txState_.tracker.push_back(
      {PacketId(&wqe, tagNum, posn, sendPayloadSize),
       FsnState::UNACKED,
       false,
       false});

  resetRtoExpiryAndArmIfSooner(sndCurHeld);

  uint32_t qwndAfterSend = 0;
  if (qp_.congestionController_) {
    qwndAfterSend = qp_.congestionController_->onPacketSentAndGetQwnd(flowId_);
  }

  uint32_t rateHints = computeRateHints(qwndAfterSend);

  std::unique_ptr<DataPacket> dataPacket = qp_.buildDataPacket(
      flowId_,
      qp_.getLocalQpNum(),
      qp_.getRemoteQpNum(),
      tagNum,
      txState_.sndNxt++,
      txState_.sndUna,
      wqe,
      posn,
      wqe.makeSendPayloadView(posn, qp_.getMtu(), sendPayloadSize),
      false, // not a retransmission
      false, // not a retransmission by timeout
      rateHints);

  // High-water inflight window (sndNxt - sndUna) for the QP-teardown BDP
  // estimate; both are mutated only under the sndCur write lock held here.
  const uint16_t inflightFsns = txState_.sndNxt - txState_.sndUna;
  txState_.maxInflightFsns = std::max(txState_.maxInflightFsns, inflightFsns);
  return dataPacket;
} // getNextPacketToSendFromWqe

void TxFlow::exemptOutstandingFramesFromLossReports() {
  const auto lockedSndCur = txState_.sndCur.wlock();
  for (auto& entry : txState_.tracker) {
    if (entry.isUnacked()) {
      entry.lossAccounted = true;
    }
  }
}

void TxFlow::processHrnrPacket(const AckHeader& hrnr) {
  qp_.incrementHrnrPacketsReceived();
  uint32_t rnrBackoffTime = hrnr.computeRnrBackoffTimeUs();
  VLOG(1) << "Received HRNR, pausing qp: " << qp_.getLocalQpNum() << " for "
          << rnrBackoffTime << " us";
  qp_.enterHrnrBlock(rnrBackoffTime);
}

void TxFlow::processBrnrPacket(
    const AckHeader& brnr,
    const std::unordered_map<uint8_t, uint16_t>& minBrnrMsnByTag) {
  // A BRNR that blocks no new frame is a no-op: re-arming the pause on the
  // receiver's repeated NAKs would only defer the probe that clears it.
  if (minBrnrMsnByTag.empty()) {
    return;
  }

  // Without a timer to arm, no callback can resume the pause.
  if (!qpRetxTimer_ || !qp_.getBrnrTimerCallback()) {
    return;
  }
  const uint32_t rnrBackoffTime = brnr.computeRnrBackoffTimeUs();

  for (const auto& [tagNum, minBrnrMsn] : minBrnrMsnByTag) {
    Tag& tag = qp_.existingTag(tagNum);
    auto tagGuard = tag.scopedLock();
    tag.brnr().blockAt(minBrnrMsn);
    VLOG(1) << "Received BRNR, pausing qp: " << qp_.getLocalQpNum()
            << " tag: " << (uint32_t)tagNum
            << " from msn: " << tag.getBrnrFirstBlockedMsn().value_or(-1)
            << " for " << rnrBackoffTime << " us";
  }

  // Schedule after setting the blocked state so it cannot fire prematurely.
  qp_.retxTimer_.scheduleTimeout(
      std::chrono::microseconds(rnrBackoffTime), qp_.getBrnrTimerCallback());
}

void TxFlow::processNakFlowIdError(SndCurWriteLock sndCurHeld) {
  // processAckPacket discards a flow ID NAK for flow 0.
  CHECK_NE(flowId_, 0);
  LOG(ERROR) << "Received NAK_FLOW_ID_ERROR for qp: " << qp_.getLocalQpNum()
             << " flow: " << flowId_;

  // Release all posns for frames that have been sent
  // Note: signalReadyAsync() must be called OUTSIDE the sndCur lock to avoid
  // deadlock with the arbiter which holds arbiterMutex_ while calling
  // getNextPacketToSend() which acquires sndCur.
  int numReleasedForRetry = 0;
  std::bitset<kMetaRoceTagCount> tagsWithAbandonedFrames;
  {
    auto lockedSndCur = std::move(sndCurHeld);
    for (auto& trackerEntry : txState_.tracker) {
      if (trackerEntry.isResolved()) {
        // A resolved frame's wqe pointer may already be freed.
        continue;
      }
      const auto& trackerId = trackerEntry.id;
      // The work request's failing state, and the frame status it decides,
      // are written under the Tag, so read and act on them under it.
      auto tagGuard = qp_.existingTag(trackerId.tagNum).scopedLock();
      Wqe& wqe = *CHECK_NOTNULL(trackerId.wqe);
      if (!wqe.isFrameAllocated(trackerId.posn)) {
        continue;
      }
      const bool served = wqe.hasBeenServed();
      if (served) {
        LOG_FIRST_N(ERROR, 10)
            << "qp " << qp_.getLocalQpNum() << " flow " << flowId_
            << " was rejected after the peer served a read or atomic sent on "
            << "it; a peer cannot both refuse the request and have served it";
      }
      if (wqe.isFailing() || served) {
        // Handing the frame back offers it to another flow, and neither a
        // failing message nor a served read or atomic has any posn to send.
        wqe.abandonFrame(trackerId.posn);
        tagsWithAbandonedFrames.set(trackerId.tagNum);
      } else {
        wqe.releaseFrame(trackerId.posn);
        qp_.tagSet_.addUnsentPosns(1);
        numReleasedForRetry++;
      }
    }
    disableAndNotifyCongestionControl(lockedSndCur);
    // Destroy the retransmission timer to prevent further retransmissions
    destroyRetransmissionTimer();
    // Do not process these tracker entries again if we see another
    // flow id error nak.
    txState_.tracker.clear();
    // Advance sndUna to sndNxt since we've released all frames
    txState_.sndUna = txState_.sndNxt;
  } // Release sndCur lock before calling signalReadyAsync()

  // The NAK is itself proof the responder is alive, so the HRNR block can go.
  qp_.cancelHrnrBackoff();

  qp_.retireTagsWithAbandonedFrames(tagsWithAbandonedFrames);

  // Only work that can still be sent is worth waking the sender for.
  if (numReleasedForRetry) {
    LOG(ERROR) << "Released " << numReleasedForRetry
               << " frames for retry and disabled flow; signaling qp ready for "
                  "transmission.";
    qp_.signalReadyAsync();
  }
}

std::optional<TxFlow::MessageId> TxFlow::getOutstandingFrameMessage(
    uint16_t fsn,
    const SndCurWriteLock& sndCurHeld) const {
  const auto offsetInTracker = getTrackerOffset(fsn, sndCurHeld);
  if (!offsetInTracker.has_value()) {
    return std::nullopt;
  }
  const auto& entry = txState_.tracker.at(*offsetInTracker);
  if (entry.isResolved()) {
    return std::nullopt;
  }
  // A tracker entry leaves UNACKED only under sndCur, and a work request is
  // retired only after it does, so an entry still UNACKED points to a WQE no
  // thread can be freeing. Work type and msn are fixed before publication.
  const auto& id = entry.id;
  const Wqe& wqe = *CHECK_NOTNULL(id.wqe);
  return MessageId{
      .tagNum = id.tagNum,
      .msn = wqe.getMsn().value(),
      .isResponse = wqe.isVirtual()};
}

void TxFlow::processNakFatalError(
    const AckHeader& ack,
    SndCurWriteLock sndCurHeld) {
  // Fails all the tag's work, each kind where it lives: the send the NAK
  // identifies, the rest of the sends and the virtual ones in
  // markPendingWqesFailing(), the receives in flushPendingReceiveWqesInError().

  Tag* const nackedTag = qp_.getTag(ack.getTag());
  if (nackedTag == nullptr) {
    LOG_FIRST_N(WARNING, 10)
        << "discarding fatal NAK for unknown Tag: " << (uint32_t)ack.getTag();
    return;
  }

  const auto nackedMessage =
      getOutstandingFrameMessage(ack.getCumulativeFsn(), sndCurHeld);
  sndCurHeld.unlock();

  Tag& tag = *nackedTag;

  // The Tag semaphore is what excludes the tx path from the WQEs being marked.
  // No call here holds sndCur, so the lock order is respected.
  SenderWake tagErrorWake = SenderWake::NOT_NEEDED;
  {
    auto tagGuard = tag.scopedLock();
    auto retirementGuard = tag.lockForWqeRetirement();
    const uint16_t failedMsn = ack.getCumulRespDeliveredMsn();
    const bool nackedFrameIsResponse = nackedMessage.has_value() &&
        nackedMessage->tagNum == ack.getTag() && nackedMessage->isResponse;
    const bool msnWasNeverIssued =
        !nackedFrameIsResponse && !before(failedMsn, tag.getNextMsn());
    if (msnWasNeverIssued) {
      // Erroring on it would let one bad packet fail every work request the
      // tag holds.
      LOG_FIRST_N(ERROR, 10)
          << "qp " << qp_.getLocalQpNum() << " tag "
          << static_cast<uint32_t>(ack.getTag()) << " discarding a fatal NAK "
          << "for msn " << failedMsn << ", never issued; next is "
          << tag.getNextMsn();
      return;
    }
    Wqe* failedWqe = nackedFrameIsResponse
        ? nullptr
        : tag.getPendingWqe(failedMsn, retirementGuard);

    const bool failureAlreadyMarked =
        failedWqe != nullptr && failedWqe->isFailing();
    if (failureAlreadyMarked) {
      return;
    }
    // Past the return above, so the bound counts tags that failed rather than
    // the frames the peer NAKs for one of them.
    LOG_FIRST_N(ERROR, 10) << "Received fatal NAK (status="
                           << static_cast<int>(ack.getAckStatus())
                           << ") for qp: " << qp_.getLocalQpNum()
                           << " flow: " << flowId_
                           << " tag: " << (uint32_t)ack.getTag();
    // The error state is published under the tag, so the wake it returns is
    // issued after this scope.
    tagErrorWake = qp_.enterTagError(tag, tagGuard);
    const auto nakStatus = ackStatusToWorkCompletionStatus(ack.getAckStatus());

    uint32_t abandonedCount = 0;
    // A work request that cannot take this status -- gone, or already holding
    // one of its own -- hands it to the earliest that can, so it still reaches
    // a client. Either way one work request reports it and the rest flush.
    if (failedWqe == nullptr ||
        failedWqe->getCompletionStatusOverride().has_value()) {
      LOG_FIRST_N(WARNING, 10)
          << "fatal NAK for "
          << (nackedFrameIsResponse ? "the read response to initiator msn "
                                    : "msn ")
          << failedMsn
          << " which cannot report it on qp: " << qp_.getLocalQpNum()
          << " tag: " << (uint32_t)ack.getTag();
      abandonedCount += tag.markPendingWqesFailing(nakStatus, tagGuard);
    } else {
      abandonedCount += failedWqe->markFailing(nakStatus);
      abandonedCount += tag.markPendingWqesFailing(kWrFlushErr, tagGuard);
    }
    qp_.subtractUnsentPosns(abandonedCount);

    // No message will ever fill these now. The WQE-retirement guard above is
    // what serializes this against the other users of the bound-receive map.
    tag.flushPendingReceiveWqesInError(retirementGuard);

    // A work request with no frame in flight is already fully accounted for and
    // has no ack coming to complete it.
    tag.completeSettledFailedWqes(retirementGuard);
  }
  qp_.wakeSenderAfterTagError(tagErrorWake);
}

void TxFlow::abandonFramesOfFailingWqes(
    std::bitset<kMetaRoceTagCount>& tagsWithAbandonedFrames) {
  auto lockedSndCur = txState_.sndCur.wlock();
  for (auto& trackerEntry : txState_.tracker) {
    // A resolved entry's wqe pointer may already be freed.
    if (!trackerEntry.isResolved()) {
      const auto& trackerId = trackerEntry.id;
      // The states read below are written under the Tag.
      auto tagGuard = qp_.existingTag(trackerId.tagNum).scopedLock();
      Wqe& wqe = *CHECK_NOTNULL(trackerId.wqe);
      const bool wqeIsDoneWithTheFrame = wqe.isFailing() || wqe.hasBeenServed();
      if (wqe.isFrameAllocated(trackerId.posn) && wqeIsDoneWithTheFrame) {
        wqe.abandonFrame(trackerId.posn);
        // A later sack must not reach a work request this abandonment may
        // have retired.
        trackerEntry.state = FsnState::ABANDONED;
        tagsWithAbandonedFrames.set(trackerId.tagNum);
      }
    }
  }
}

void TxFlow::processAckPacket(const AckHeader& ack) {
  processAckPacket(ack, getNowNs());
}

void TxFlow::processAckPacket(const AckHeader& ack, uint32_t nowNs) {
  // RTT is measured at the ACK's processing time (nowNs).
  DCHECK(nowNs != ack.getTimestamp() || ack.getTimestamp() == 0)
      << "nowNs (" << nowNs << ") must be the ACK processing time, not the "
      << "echoed send timestamp -- equal-and-nonzero implies a zero-RTT caller "
      << "bug";
  if (disabled_) {
    VLOG(2) << "TxFlow::processAckPacket() flow " << flowId_
            << " is disabled, ignoring ACK";
    return;
  }

  uint16_t numNewlyLost = 0;
  uint16_t numPosnDeallocated = 0;
  uint16_t numRetiredAbandonedFrames = 0;
  uint16_t numFramesReturnedToCc = 0;
  std::vector<PacketId> newlyAckedPkts;
  VLOG(1) << "Received an ACK for qp: " << qp_.getLocalQpNum()
          << " flow: " << flowId_
          << " AckStatus: " << static_cast<int>(ack.getAckStatus())
          << " with cfsn " << ack.getCumulativeFsn()
          << " maxRcvdFsn: " << ack.getMaxRcvdFsn()
          << " cumulativeRespDeliveredMsn: " << ack.getCumulRespDeliveredMsn();

  if (ack.isFrameIdentifyingNak()) {
    // Only a NAK takes sndCur here, so an ack still takes it once.
    auto lockedSndCur = txState_.sndCur.wlock();
    const auto nackedMessage =
        getOutstandingFrameMessage(ack.getCumulativeFsn(), lockedSndCur);
    if (!nackedMessage.has_value()) {
      LOG_FIRST_N(WARNING, 10)
          << "discarding " << ack.getAckStatus() << " on qp "
          << qp_.getLocalQpNum() << " flow " << flowId_ << " for fsn "
          << ack.getCumulativeFsn() << ", which is not outstanding";
      return;
    }
    if (nackedMessage->tagNum != ack.getTag() ||
        nackedMessage->msn != ack.getCumulRespDeliveredMsn()) {
      LOG_FIRST_N(ERROR, 10)
          << ack.getAckStatus() << " carries tag " << (uint32_t)ack.getTag()
          << " msn " << ack.getCumulRespDeliveredMsn() << ", but its fsn "
          << ack.getCumulativeFsn() << " was sent for tag "
          << (uint32_t)nackedMessage->tagNum << " msn " << nackedMessage->msn
          << " on qp " << qp_.getLocalQpNum() << " flow " << flowId_
          << "; discarding it";
      return;
    }

    if (ack.getAckStatus() == AckStatus::NAK_FLOW_ID_ERROR) {
      if (flowId_ == 0) {
        LOG_FIRST_N(ERROR, 10) << "ignoring a flow ID NAK for flow 0 on qp "
                               << qp_.getLocalQpNum();
        return;
      }
      processNakFlowIdError(std::move(lockedSndCur));
      reportAckReturningNoFrames(ack);
      return;
    }

    if (ack.getAckStatus() == AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR ||
        ack.getAckStatus() == AckStatus::NAK_OPERATIONAL_ERROR ||
        ack.getAckStatus() == AckStatus::NAK_INVALID_REQUEST ||
        ack.getAckStatus() == AckStatus::RESERVED) {
      processNakFatalError(ack, std::move(lockedSndCur));
      return;
    }
  }

  // Spec 8.5.5: only the in-order ack, the out-of-order ack and the BRNR carry
  // a cumulative cdmsn, and the Tag field is what scopes it.
  if (const AckStatus status = ack.getAckStatus(); status == AckStatus::ACK ||
      status == AckStatus::ACK_OUT_OF_ORDER || status == AckStatus::BRNR) {
    // A tag this QP does not have scopes no cdmsn, and the per-flow fsn
    // acknowledgment below still applies.
    if (Tag* const tag = qp_.getTag(ack.getTag()); tag != nullptr) {
      const uint16_t nextMsn = [&ackedTag = *tag] {
        auto tagGuard = ackedTag.scopedLock();
        return ackedTag.getNextMsn();
      }();
      if (const uint16_t cdmsn = ack.getCumulRespDeliveredMsn();
          !before(cdmsn, nextMsn)) {
        LOG_FIRST_N(ERROR, 10)
            << "qp " << qp_.getLocalQpNum() << " tag "
            << static_cast<uint32_t>(ack.getTag())
            << " discarding an ack whose cdmsn " << cdmsn
            << " is at or after the next transmit msn " << nextMsn;
        return;
      }
    }
  }

  // With 256 packets per rtt, there should be 256 rtts before wrap of the 16bit
  // fsn.  any ack that arrives more than 64 rtts late should not be trusted.
  // Treat the rtt as srtt+mdev to be permissive for the first few acks, since
  // those are not excessively delayed.
  // Data packets never send timestamp 0; a zero timestamp on an ACK means the
  // receiver did not echo a send time. Accept the ACK while bypassing the
  // timestamp-based age check and RTT updates so it does not skew RTT.
  const auto rttNs = computeRttNs(ack.getTimestamp(), nowNs);
  if (ack.getTimestamp()) {
    const uint64_t maxRtoLimitNs = uint64_t{kDefaultMaxRtoNs} << 2;
    const uint64_t rttLimitNs =
        (uint64_t{txState_.rtt.estRttNs} + txState_.rtt.mdevRttNs) *
        kStaleAckRttMultiplier;
    // srtt and mdev hold configured initial values until the first RTT sample.
    const bool rttLimitApplies =
        txState_.rtt.sampled && rttLimitNs < maxRtoLimitNs;
    const uint64_t ageLimitNs = rttLimitApplies ? rttLimitNs : maxRtoLimitNs;
    if (rttNs > ageLimitNs) {
      if (!FLAGS_libsoftmetaroce_slow_receiver) {
        const std::string limit = rttLimitApplies
            ? fmt::format(
                  "{} * (srtt {}us + mdev {}us)",
                  kStaleAckRttMultiplier,
                  txState_.rtt.estRttNs / 1000,
                  txState_.rtt.mdevRttNs / 1000)
            : "4 * max rto";
        LOG(WARNING) << "Discarding " << rttNs / 1000 << "us old ack of cfsn "
                     << ack.getCumulativeFsn() << ", over the " << limit
                     << " limit of " << ageLimitNs / 1000 << "us"
                     << (txState_.rtt.sampled ? "" : " before any rtt sample")
                     << ", to protect against wrapped sequence.";
        return;
      } else {
        LOG_FIRST_N(WARNING, 1)
            << "Inhibiting stale ack discard rule with rtt of " << rttNs / 1000
            << "us";
      }
    }
  }

  if (before(ack.getMaxRcvdFsn(), txState_.sndUna)) {
    // The ack is redundant: will not advance sndUna and will not
    // tell us about packets newly received. (It tells us
    // that a stale packet left the network and this could be an
    // indication to wake up and consider sending, but that is
    // not here.)
    reportAckReturningNoFrames(ack);
    if (before(ack.getMaxRcvdFsn(), (uint16_t)(txState_.sndUna - 1))) {
      // an ack that is particularly stale is a sign of reordering
      // of acks; this ack has worse information than we already have.
      LOG_FIRST_N(WARNING, 10) << fmt::format(
          "discarding stale ack on flow {} because max {} is before {} "
          "while cfsn is {} and ts={}. Ack reordering is likely.",
          flowId_,
          ack.getMaxRcvdFsn(),
          txState_.sndUna,
          ack.getCumulativeFsn(),
          ack.getTimestamp());
    }
    // else, an ack that is just before snd una may be a repeated
    // ack for a spurious retransmission.  no need to log, no need
    // to process further..
    return;
  }

  if (!before(ack.getCumulativeFsn(), txState_.sndNxt)) {
    LOG(WARNING) << "discarding impossible ack";
    return;
  }

  if (before(ack.getMaxRcvdFsn(), ack.getCumulativeFsn())) {
    LOG(WARNING) << "discarding invalid ack";
    return;
  }

  // Discard malicious or buggy acks where max is impossibly large
  // (receiver claims to have received packets we haven't sent yet)
  if (!before(ack.getMaxRcvdFsn(), txState_.sndNxt)) {
    LOG_FIRST_N(ERROR, 5)
        << "POTENTIAL MALFUNCTION! Discarding malicious packet. Receiver is claiming to have received "
        << ack.getMaxRcvdFsn() << " on flow " << flowId_
        << " even though snd nxt is " << txState_.sndNxt;
    return;
  }

  // A frame cannot simultaneously have been received and rejected for RNR.
  // Reject the whole malformed ACK before applying its cumulative field or
  // changing any tracker/WQE state; choosing either bit after partial ACK
  // processing can strand the replacement behind an inconsistent window.
  uint16_t ackVectorBits =
      static_cast<uint16_t>(ack.getMaxRcvdFsn() - ack.getCumulativeFsn());
  if (ackVectorBits > AckHeader::kAckTrackerBits) {
    ackVectorBits = AckHeader::kAckTrackerBits;
  }
  for (uint16_t idx = 0; idx < ackVectorBits; ++idx) {
    if (ack.getFsnBitVector().getBit(idx) &&
        ack.getRnrBitVector().getBit(idx)) {
      LOG_FIRST_N(ERROR, 1)
          << "Discarding ack that set both BRNR and SACK for one frame.";
      return;
    }
  }

  // An HRNR's fsn fields both carry the soliciting packet's fsn, so the
  // staleness guards above apply to it too.
  if (ack.isHrnr()) {
    processHrnrPacket(ack);
    reportAckReturningNoFrames(ack);
    return;
  }

  // Highest acked MSN and lowest BRNR'd MSN per tag, keyed on the tag of each
  // frame recovered from the tracker. The ACK's Tag field only scopes the
  // CDMSN, so its FSN acknowledgment is applied even when that tag is unknown.
  std::unordered_map<uint8_t, uint16_t> highestAckedMsnByTag;
  std::unordered_map<uint8_t, uint16_t> minBrnrMsnByTag;
  auto recordHighestAckedMsn = [&highestAckedMsnByTag](const PacketId& id) {
    const uint16_t msn = CHECK_NOTNULL(id.wqe)->getMsn().value();
    auto it = highestAckedMsnByTag.find(id.tagNum);
    if (it == highestAckedMsnByTag.end()) {
      highestAckedMsnByTag.emplace(id.tagNum, msn);
    } else if (before(it->second, msn)) {
      it->second = msn;
    }
  };
  bool shouldSackRetransmit = false;
  bool partialRto = false;
  // Tags whose frames are abandoned below, to complete outside the lock.
  std::bitset<kMetaRoceTagCount> tagsWithAbandonedFrames;
  {
    auto lockedSndCur = txState_.sndCur.wlock();
    // an fsn has been cumulatively acked relative to what we know if
    // cumulativeFsn >= una.
    if (!before((unsigned short)(ack.getCumulativeFsn()), txState_.sndUna)) {
      // Find cumulatively ACKed packets
      uint16_t cumulativelyAcked = ack.getCumulativeFsn() + 1 - txState_.sndUna;
      CHECK_GE(txState_.tracker.size(), cumulativelyAcked)
          << "ack cfsn: " << ack.getCumulativeFsn()
          << " una: " << txState_.sndUna;
      for (uint16_t i = 0; i < cumulativelyAcked; ++i) {
        // Iterate over cumulatively acked FSNs
        const auto& frontEntry = txState_.tracker.front();
        if (frontEntry.isUnacked()) {
          // Newly acked FSN
          newlyAckedPkts.push_back(frontEntry.id);
          recordHighestAckedMsn(frontEntry.id);
        } else if (frontEntry.isAbandoned()) {
          numRetiredAbandonedFrames++;
        }
        // A BRNR'd or abandoned frame is resolved already. Its WQE may have
        // completed and been freed, so it must not be reached for through the
        // tracker, and acknowledging its posn again would double-resolve it.

        // No need to keep track of this FSN anymore
        txState_.tracker.pop_front();
      }

      txState_.sndUna = ack.getCumulativeFsn() + 1;
    }

    consecutiveRtosWithoutAck_ = 0;
    lastConsumedRtoCount_ = 0;

    // With large windows or during retransmission, the maxRcvdFsn may
    // be more than 256 fsn's past lastContiguousFsn. Count this case
    // and only consider the first (valid) 256 bits.
    const uint16_t bitsInSack = ackVectorBits;

    // Set to true if current and all previous FSNs are either
    // acked or RNR'd.  This is used to determine if we can
    // advance sndUna
    bool stillContiguous = true;
    // Additional FSNs that sndUna can be advanced to
    uint16_t advanceSndUnaBy = 0;

    // Update tracker and find newly SACKed packets
    for (uint16_t idxInPacket = txState_.sndUna - ack.getCumulativeFsn() - 1,
                  idxInTracker = 0;
         idxInPacket < bitsInSack;
         ++idxInPacket, ++idxInTracker) {
      uint16_t fsn = ack.getCumulativeFsn() + 1 + idxInPacket;
      bool isFrameSacked = ack.getFsnBitVector().getBit(idxInPacket);
      bool isFrameBrnr = ack.getRnrBitVector().getBit(idxInPacket);
      CHECK_LT(idxInTracker, txState_.tracker.size())
          << "would out_of_range error looking at tx tracker where "
          << idxInTracker << "is too large for flow " << flowId_;
      auto& trackerEntry = txState_.tracker[idxInTracker];
      const auto& trackerId = trackerEntry.id;
      // A resolved frame's wqe pointer may already be freed, and a late sack
      // must not resolve it twice.
      bool isAlreadyResolved = trackerEntry.isResolved();
      bool unacked = !isFrameSacked && !isAlreadyResolved;

      if (isFrameBrnr && !isAlreadyResolved) {
        // This FSN is exlpicitly BRNR'd
        // The work request's failing state, and the frame status it decides,
        // are written under the Tag, so read and act on them under it.
        Tag& brnrTag = qp_.existingTag(trackerId.tagNum);
        auto tagGuard = brnrTag.scopedLock();
        Wqe& wqe = *CHECK_NOTNULL(trackerId.wqe);
        const bool frameIsAllocated = wqe.isFrameAllocated(trackerId.posn);
        const bool served = frameIsAllocated && wqe.hasBeenServed();
        if (served) {
          LOG_FIRST_N(ERROR, 10)
              << "qp " << qp_.getLocalQpNum() << " received a BRNR on flow "
              << flowId_ << " for a read or atomic the peer had already "
              << "served";
        }
        if (frameIsAllocated && (wqe.isFailing() || served)) {
          // Nothing to gain by waiting out the RNR: the message is failing,
          // or the response is already here.
          wqe.abandonFrame(trackerId.posn);
          trackerEntry.state = FsnState::ABANDONED;
          tagsWithAbandonedFrames.set(trackerId.tagNum);
        } else {
          if (frameIsAllocated) {
            // If this frame has not been deallocated, do so
            wqe.releaseFrame(trackerId.posn);
            qp_.tagSet_.addUnsentPosns(1);
            numPosnDeallocated++;
          }
          CHECK(wqe.getMsn().has_value())
              << "WQE in tracker does not have an MSN set.";
          uint16_t msn = wqe.getMsn().value();
          const bool coveredByCancel = wqe.getCsn().has_value() &&
              brnrTag.brnr().cancelCovers(
                  wqe.getCsn().value(), nowNs, qp_.getEstQpRttNs());
          if (!coveredByCancel) {
            auto [it, inserted] =
                minBrnrMsnByTag.try_emplace(trackerId.tagNum, msn);
            if (inserted) {
              LOG_FIRST_N(INFO, 1000)
                  << "Received a BRNR for Tag: " << (uint32_t)trackerId.tagNum
                  << " msn: " << msn;
            } else if (before(msn, it->second)) {
              // Keep the lowest BRNR'd MSN seen for this tag.
              it->second = msn;
            }
          }
          trackerEntry.state = FsnState::BRNR;
        }
      } else if (isFrameSacked && !isAlreadyResolved) {
        // First time this FSN is ACKed. The state write below is what stops a
        // later ack appending it again, so an fsn enters newlyAckedPkts once.
        newlyAckedPkts.push_back(trackerId);
        trackerEntry.state = FsnState::ACKED;
        recordHighestAckedMsn(trackerId);
      } else if (unacked && after(fsn, txState_.maxAckdFsn)) {
        // If we have a hole after txState_.maxAckdFsn, it's a newly detected
        // loss
        numNewlyLost++;
      }
      if (stillContiguous) {
        if (isFrameSacked || isFrameBrnr || trackerEntry.isAbandoned()) {
          // If we have a contiguous ack/rnr sequence, we can advance sndUna
          // (this is because we've already acked all the packets up to
          // sndUna, so we can advance sndUna to the first FSN after the
          // contiguous ack/rnr sequence)
          advanceSndUnaBy++;
        } else {
          // After the first FSN that is not acked/rnr'd, we can't advance
          // sndUna any further
          stillContiguous = false;
        }
      }
    }

    txState_.sndUna += advanceSndUnaBy;
    for (int i = 0; i < advanceSndUnaBy; ++i) {
      if (txState_.tracker.front().isAbandoned()) {
        // An abandoned frame leaves the window at retirement, which is here,
        // where the tracker drops it.
        numRetiredAbandonedFrames++;
      }
      // No need to keep track of this FSN anymore
      txState_.tracker.pop_front();
    }
    *lockedSndCur =
        after(txState_.sndUna, *lockedSndCur) ? txState_.sndUna : *lockedSndCur;
    numRetiredAbandonedFrames += retireResolvedFramesAtWindowHead(lockedSndCur);

    txState_.maxAckdFsn = after(ack.getMaxRcvdFsn(), txState_.maxAckdFsn)
        ? ack.getMaxRcvdFsn()
        : txState_.maxAckdFsn;

    bool hasSackHoles = after(txState_.maxAckdFsn, *lockedSndCur);
    shouldSackRetransmit =
        hasSackHoles && isAllowedToFastRetransmit(lockedSndCur);
    partialRto = txState_.rtoRecoveryEnd &&
        before(*lockedSndCur, *txState_.rtoRecoveryEnd);
    if (!partialRto) {
      txState_.rtoRecoveryEnd.reset();
    }

    // An abandoned frame leaves the window exactly as a BRNR'd one does, and
    // that already counts here: the sender waits for neither.
    numFramesReturnedToCc =
        newlyAckedPkts.size() + numPosnDeallocated + numRetiredAbandonedFrames;
    // An ack that returns no frames does not time the arrival of any frame.
    if (numFramesReturnedToCc > 0) {
      updateRtt(ack.getTimestamp(), nowNs);
      if (retxTimerRunning_ && txState_.sndUna != txState_.sndNxt) {
        const uint64_t nowNs64 = getNowNs64();
        const auto remainingWaitNs =
            static_cast<int64_t>(rtoExpiryNs_) - static_cast<int64_t>(nowNs64);
        const auto newWaitNs = int64_t{computeRtoIntervalUs()} * kNsPerUs;
        const bool wouldHalveRemainingWait = newWaitNs * 2 <= remainingWaitNs;
        if (wouldHalveRemainingWait) {
          rtoExpiryNs_ = nowNs64 + static_cast<uint64_t>(newWaitNs);
          scheduleRtoWake(lockedSndCur);
        }
      }
    }
  } // end scope holding sndCur lock

  qp_.retireTagsWithAbandonedFrames(tagsWithAbandonedFrames);

  // processBrnrPacket takes the tag lock, so call it outside the sndCur block.
  if (ack.isBrnr()) {
    processBrnrPacket(ack, minBrnrMsnByTag);
  }

  // Capture QP-level smoothed RTT before its update
  const auto smoothedQpRttNsBeforeUpdate = getQp().getEstQpRttNs();
  if (numFramesReturnedToCc > 0) {
    if (ack.getTimestamp() != 0) {
      getQp().updateQpRtt(rttNs);
      VLOG(1) << "packet_rtt qp=" << qp_.getLocalQpNum()
              << " flow_id=" << flowId_ << " socket_id=" << socketId_
              << " cfsn=" << ack.getCumulativeFsn()
              << " max_rcvd_fsn=" << ack.getMaxRcvdFsn() << " rtt_ns=" << rttNs
              << " send_ts_ns=" << ack.getTimestamp() << " now_ns=" << nowNs;
    }
  }
  CongestionController& cc =
      *CHECK_NOTNULL(getQp().congestionController_.get());

  if (numNewlyLost > 0) {
    LOG_FIRST_N(INFO, 50) << "Received an ack on flow " << flowId_
                          << " with numNewlyLost/Acked/RNRd: " << numNewlyLost
                          << "/" << newlyAckedPkts.size() << "/"
                          << numPosnDeallocated << " with una..max "
                          << txState_.sndUna << ".." << txState_.maxAckdFsn
                          << " rtt: " << rttNs / 1000 << "us"
                          << " fwnd: " << cc.getFwnd(flowId_);
  }
  if (numPosnDeallocated > 0) {
    LOG_FIRST_N(INFO, 50) << "Received an ack on qp: "
                          << getQp().getLocalQpNum()
                          << " with BRNR and deallocated: "
                          << numPosnDeallocated << " posns across "
                          << minBrnrMsnByTag.size() << " tag(s)";
  }
  if (partialRto ? !newlyAckedPkts.empty()
                 : shouldSackRetransmit || numPosnDeallocated > 0) {
    prepareRetxPacketsIfAny(
        false, partialRto ? static_cast<uint32_t>(newlyAckedPkts.size()) : 0);
  }

  if (numFramesReturnedToCc > 0) {
    const auto result = cc.onPacketAck(
        flowId_,
        CongestionController::AckEvent{
            .numAckedPackets = numFramesReturnedToCc,
            .numAckedPacketsWithCE = ack.getCnpCE(),
            .measuredRttNs = rttNs,
            .smoothedQpRttNs = smoothedQpRttNsBeforeUpdate,
            .rcnDesiredRateGbps = ack.getRateHints(),
            .sendPending = qp_.getUnsentPosnCount() > 0,
        });
    if (result.changeSourcePort) {
      sourcePortChangePending_ = true;
    }
  } else {
    reportAckReturningNoFrames(ack);
  }

  // Outside the frame-return branch above: every accepted ack carries the hint.
  qp_.updateRcnHintGbps(ack.getRateHints());

  // A BRNR advances sndUna without any newly-acked frames, so the clears below
  // must still run.
  if (!newlyAckedPkts.empty()) {
    getQp().checkForTxMessageCompletion(newlyAckedPkts);
    if (getQp().hasPendingWqes()) {
      qp_.signalReadyAsync();
    }
  }
  // Exit RNR backoff now that the tracker reflects the ack, so a freshly-acked
  // packet is not re-queued for retransmission as we cancel. HRNR is whole-QP:
  // any ack proves the receiver is responsive, so clear it once.
  qp_.cancelHrnrBackoff();
  bool resumedAnyTag = false;
  // BRNR is per-tag and independent of HRNR: clear a tag's block only once an
  // acked outbound MSN reaches that tag's own first-blocked MSN.
  for (const auto& [tagNum, ackedMsn] : highestAckedMsnByTag) {
    // A BRNR for this tag takes precedence over accepted sibling fragments
    // carried by the same ACK; it does not prove the refused buffer is ready.
    if (minBrnrMsnByTag.contains(tagNum)) {
      continue;
    }
    Tag& tag = qp_.existingTag(tagNum);
    // Checked and cleared under one hold: the BRNR timer moves this backoff
    // under the same Tag.
    auto tagGuard = tag.scopedLock();
    if (isBlockedMsn(tag, ackedMsn)) {
      tag.brnr().resume();
      resumedAnyTag = true;
    }
  }
  if (resumedAnyTag) {
    qp_.signalReadyAsync();
  }
}

uint16_t TxFlow::retireResolvedFramesAtWindowHead(
    SndCurWriteLock& lockedSndCur) {
  uint16_t retiredCount = 0;
  uint16_t abandonedCount = 0;
  while (!txState_.tracker.empty() && txState_.tracker.front().isResolved()) {
    if (txState_.tracker.front().isAbandoned()) {
      abandonedCount++;
    }
    txState_.tracker.pop_front();
    retiredCount++;
  }
  if (retiredCount == 0) {
    return abandonedCount;
  }

  txState_.sndUna += retiredCount;
  *lockedSndCur =
      after(txState_.sndUna, *lockedSndCur) ? txState_.sndUna : *lockedSndCur;
  VLOG(1) << "Retired " << retiredCount
          << " resolved frame(s) on qp: " << qp_.getLocalQpNum()
          << " flow: " << flowId_ << " advancing una to " << txState_.sndUna;
  return abandonedCount;
}

Wqe* FOLLY_NULLABLE TxFlow::liveRetxWqeOrAbandon(
    uint16_t fsn,
    TxState::TrackerState& ts,
    std::bitset<kMetaRoceTagCount>& tagsWithAbandonedFrames,
    const Tag::ScopedLock& tagGuard,
    const SndCurWriteLock& /*sndCurHeld*/) {
  // A Tag marked for deletion still retransmits its outstanding frames. The
  // Tag stays until the QP is torn down.
  //
  // Tested before any use of ts.id.wqe, which may already have completed
  // and been freed once its frame is resolved.
  if (ts.isResolved()) {
    return nullptr;
  }

  // Unacknowledged, so this frame is unresolved and its WQE still alive.
  // Only the frame: a read's response posns have state of their own.
  Wqe& retxWqe = *CHECK_NOTNULL(ts.id.wqe);
  if (tagGuard.tag().mustStopRetransmitting(retxWqe, tagGuard)) {
    VLOG(1) << "Abandoning frame qp: " << qp_.getLocalQpNum() << " fsn: " << fsn
            << " Tag: " << (uint32_t)ts.id.tagNum
            << " msn: " << retxWqe.getMsn().value_or(-1)
            << " posn: " << ts.id.posn << " flow: " << flowId_;
    retxWqe.abandonFrame(ts.id.posn);
    ts.state = FsnState::ABANDONED;
    tagsWithAbandonedFrames.set(ts.id.tagNum);
    return nullptr;
  }
  return &retxWqe;
}

bool TxFlow::retainPendingRetxOrAbandonFrame(
    uint16_t fsn,
    TxState::TrackerState& ts,
    std::bitset<kMetaRoceTagCount>& tagsWithAbandonedFrames,
    const SndCurWriteLock& sndCurHeld) {
  auto tagGuard = qp_.existingTag(ts.id.tagNum).scopedLock();
  return liveRetxWqeOrAbandon(
             fsn, ts, tagsWithAbandonedFrames, tagGuard, sndCurHeld) != nullptr;
}

bool TxFlow::enqueueRetxFrame(
    uint16_t fsn,
    const TxState::TrackerState& ts,
    Wqe& retxWqe,
    uint32_t retxRateHints,
    bool isTimeout,
    const Tag::ScopedLock& tagGuard,
    const SndCurWriteLock& /*sndCurHeld*/) {
  if (retxPktsToSend_.rlock()->contains(fsn)) {
    return false;
  }
  Tag& tag = tagGuard.tag();

  // A blocked msn still retransmits: either answer retires the frame.
  if (isBlockedMsn(tag, retxWqe.getMsn().value())) {
    // Sending it makes it a probe whatever the backoff was doing: a
    // verdict on this msn is now outstanding.
    tag.brnr().probeSent();
  }
  VLOG(1) << "Prepare retx packet qp: " << qp_.getLocalQpNum()
          << " fsn: " << fsn << " Tag: " << (uint32_t)ts.id.tagNum
          << " msn: " << retxWqe.getMsn().value_or(-1)
          << " posn: " << ts.id.posn
          << " csn: " << retxWqe.getCsn().value_or(-1) << " flow: " << flowId_
          << " isRTO: " << isTimeout << " HRNR state: " << qp_.getHrnrState()
          << " BRNR state: " << tag.getBrnrState();

  auto retxPacket = qp_.buildDataPacket(
      flowId_,
      qp_.getLocalQpNum(),
      qp_.getRemoteQpNum(),
      ts.id.tagNum,
      fsn,
      txState_.sndUna,
      retxWqe,
      ts.id.posn,
      retxWqe.makeSendPayloadView(ts.id.posn, qp_.getMtu(), ts.id.sizeBytes),
      /*isRetransmit=*/true,
      /*isTimeout=*/isTimeout,
      retxRateHints);
  return retxPktsToSend_.wlock()->insert(std::move(retxPacket));
}

bool TxFlow::enqueueRetxOrAbandonFrame(
    uint16_t fsn,
    TxState::TrackerState& ts,
    uint32_t retxRateHints,
    bool isTimeout,
    std::bitset<kMetaRoceTagCount>& tagsWithAbandonedFrames,
    const SndCurWriteLock& sndCurHeld) {
  auto tagGuard = qp_.existingTag(ts.id.tagNum).scopedLock();
  Wqe* const retxWqePtr = liveRetxWqeOrAbandon(
      fsn, ts, tagsWithAbandonedFrames, tagGuard, sndCurHeld);
  if (retxWqePtr == nullptr) {
    return false;
  }
  return enqueueRetxFrame(
      fsn, ts, *retxWqePtr, retxRateHints, isTimeout, tagGuard, sndCurHeld);
}

void TxFlow::onFramesAbandoned(
    uint16_t numRetiredAbandonedFrames,
    const std::bitset<kMetaRoceTagCount>& tagsWithAbandonedFrames) {
  if (numRetiredAbandonedFrames > 0 && qp_.congestionController_) {
    // Not acknowledged, but they leave the window the same way, and the acked
    // count is what returns it. No reply arrived, so there is no sample.
    qp_.congestionController_->onPacketAck(
        flowId_,
        CongestionController::AckEvent{
            .numAckedPackets = numRetiredAbandonedFrames,
            .numAckedPacketsWithCE = 0,
            .measuredRttNs = 0,
            .smoothedQpRttNs = qp_.getEstQpRttNs()});
  }

  qp_.retireTagsWithAbandonedFrames(tagsWithAbandonedFrames);
}

uint16_t TxFlow::prepareRetxPacketsIfAny(
    bool isRtoEvent,
    uint32_t newlyAckedDuringRto) {
  if (!hasUnackedData()) {
    return 0;
  }
  uint16_t retxCount = 0;
  const uint32_t maxRetxPackets = isRtoEvent
      ? FLAGS_libsoftmetaroce_rto_retransmission_count
      : newlyAckedDuringRto;
  uint16_t numRetiredAbandonedFrames = 0;
  uint32_t retxRateHints = computeRateHints(
      qp_.congestionController_ ? qp_.congestionController_->getQwnd() : 0);
  // Tags whose frames are abandoned below, to complete outside the lock.
  std::bitset<kMetaRoceTagCount> tagsWithAbandonedFrames;
  {
    auto lockedSndCur = txState_.sndCur.wlock();
    const bool hasPending = !retxPktsToSend_.rlock()->empty();
    if (isRtoEvent) {
      // reset sndCur to sndUna so that the unacked packets that were
      // retransmitted because of out-of-order can be retransmitted again.
      *lockedSndCur = txState_.sndUna;
      txState_.rtoRecoveryEnd = maxRetxPackets > 0
          ? std::optional<uint16_t>{txState_.sndNxt}
          : std::nullopt;
    }

    // In case of RTO, all packets we've sent (and haven't been acked) may be
    // lost. For SACK retransmission with windowed modes, limit the cursor to
    // base on mode, retransmitting only packets outside the
    // reordering tolerance window.
    const auto cursorLimit = isRtoEvent ? txState_.sndNxt
        : newlyAckedDuringRto > 0
        ? txState_.rtoRecoveryEnd.value_or(txState_.sndUna)
        : sackRetxCursorLimit(lockedSndCur);
    uint32_t selectedInBurst = 0;
    for (; before(*lockedSndCur, cursorLimit); (*lockedSndCur)++) {
      // If sndCur is before cursorLimit and it is not acked, it can be
      // assumed lost.
      uint16_t offsetInTracker = *lockedSndCur - txState_.sndUna;
      DCHECK_LT(offsetInTracker, kMaxTrackerSize);
      auto& ts = txState_.tracker.at(offsetInTracker);
      if (hasPending && retxPktsToSend_.rlock()->contains(*lockedSndCur)) {
        if (!retainPendingRetxOrAbandonFrame(
                *lockedSndCur, ts, tagsWithAbandonedFrames, lockedSndCur)) {
          continue;
        }
      } else {
        if (!enqueueRetxOrAbandonFrame(
                *lockedSndCur,
                ts,
                retxRateHints,
                /*isTimeout=*/isRtoEvent,
                tagsWithAbandonedFrames,
                lockedSndCur)) {
          continue;
        }
        ++retxCount;
      }
      if (isRtoEvent && qp_.getHrnrState() == HrnrState::HRNR_PROBING) {
        // In HRNR_PROBING, queue only a single packet as the probe and wait for
        // the next backoff or a sign of life (ACK/RNR-cancel).
        VLOG(2) << "Queueing a single probe packet after RTO";
        break;
      }
      if (maxRetxPackets > 0 && ++selectedInBurst >= maxRetxPackets) {
        ++(*lockedSndCur);
        break;
      }
    }
    numRetiredAbandonedFrames = retireResolvedFramesAtWindowHead(lockedSndCur);
    if (txState_.rtoRecoveryEnd &&
        !before(*lockedSndCur, *txState_.rtoRecoveryEnd)) {
      txState_.rtoRecoveryEnd.reset();
    }
  }
  onFramesAbandoned(numRetiredAbandonedFrames, tagsWithAbandonedFrames);

  // Signal even when retxCount == 0: EAGAIN leaves the QP out of the ready set
  // expecting RTO to put it back, without depending on an ack arriving.
  qp_.signalReadyAsync();
  return retxCount;
}

void TxFlow::requeueLocallyDroppedFrame(uint16_t fsn) {
  if (qp_.isTearingDown()) {
    return;
  }
  const uint32_t retxRateHints = computeRateHints(
      qp_.congestionController_ ? qp_.congestionController_->getQwnd() : 0);
  bool queued = false;
  {
    auto lockedSndCur = txState_.sndCur.wlock();
    if (disabled_) {
      return;
    }
    const auto offsetInTracker = getTrackerOffset(fsn, lockedSndCur);
    if (!offsetInTracker.has_value()) {
      return;
    }
    auto& ts = txState_.tracker.at(*offsetInTracker);
    if (ts.isResolved()) {
      return;
    }
    Tag& tag = qp_.existingTag(ts.id.tagNum);
    auto tagGuard = tag.scopedLock();
    Wqe& retxWqe = *CHECK_NOTNULL(ts.id.wqe);
    // Leave frame abandonment and window retirement to the TX owner.
    if (tag.mustStopRetransmitting(retxWqe, tagGuard)) {
      return;
    }
    queued = enqueueRetxFrame(
        fsn,
        ts,
        retxWqe,
        retxRateHints,
        /*isTimeout=*/false,
        tagGuard,
        lockedSndCur);
    if (queued) {
      ts.localDropQueued = true;
    }
  }
  if (queued) {
    qp_.signalReadyAsync();
  }
}

std::optional<SackRetransmissionMode> parseSackRetransmissionMode(
    std::string_view mode) {
  if (mode == "immediate") {
    return SackRetransmissionMode::IMMEDIATE;
  } else if (mode == "never") {
    return SackRetransmissionMode::NEVER;
  } else if (mode == "count_based_pwnd") {
    return SackRetransmissionMode::COUNT_BASED_PWND;
  } else if (mode == "distance_based_pwnd") {
    return SackRetransmissionMode::DISTANCE_BASED_PWND;
  }
  return std::nullopt;
}

std::string_view toStringView(SackRetransmissionMode mode) {
  switch (mode) {
    case SackRetransmissionMode::IMMEDIATE:
      return "immediate";
    case SackRetransmissionMode::NEVER:
      return "never";
    case SackRetransmissionMode::COUNT_BASED_PWND:
      return "count_based_pwnd";
    case SackRetransmissionMode::DISTANCE_BASED_PWND:
      return "distance_based_pwnd";
  }
  // unreachable; satisfies -Wreturn-type
  LOG(FATAL) << "unhandled SackRetransmissionMode: " << static_cast<int>(mode);
}

uint16_t TxFlow::countSackedPackets(uint16_t sndCur) const {
  uint16_t startOffset = sndCur + 1 - txState_.sndUna;
  CHECK_LE(startOffset, txState_.tracker.size());
  return static_cast<uint16_t>(std::count_if(
      std::next(txState_.tracker.begin(), startOffset),
      txState_.tracker.end(),
      [](const auto& t) { return t.isAcked(); }));
}

bool TxFlow::isAllowedToFastRetransmit(
    const SndCurWriteLock& lockedSndCur) const {
  switch (sackRetxConfig_.mode) {
    case SackRetransmissionMode::IMMEDIATE:
      return true;
    case SackRetransmissionMode::NEVER:
      return false;
    case SackRetransmissionMode::COUNT_BASED_PWND: {
      auto fwnd = getQp().congestionController_->getFwnd(flowId_);
      return countSackedPackets(*lockedSndCur) >
          fwnd * sackRetxConfig_.fraction;
    }
    case SackRetransmissionMode::DISTANCE_BASED_PWND: {
      auto fwnd = getQp().congestionController_->getFwnd(flowId_);
      return static_cast<uint16_t>(txState_.maxAckdFsn - *lockedSndCur) >
          fwnd * sackRetxConfig_.fraction;
    }
  }
  // unreachable; satisfies -Wreturn-type
  LOG(FATAL) << "unhandled SackRetransmissionMode: "
             << static_cast<int>(sackRetxConfig_.mode);
}

uint16_t TxFlow::sackRetxCursorLimit(const SndCurWriteLock& sndCurHeld) const {
  if (sackRetxConfig_.mode == SackRetransmissionMode::NEVER ||
      !after(txState_.maxAckdFsn, *sndCurHeld)) {
    // A contiguous ACK or BRNR advances sndUna (and sndCur) to maxAckdFsn + 1
    // when no SACK holes follow; return sndUna (there is no frame to
    // retransmit by SACK).
    return txState_.sndUna;
  }
  if (sackRetxConfig_.mode == SackRetransmissionMode::IMMEDIATE) {
    return txState_.maxAckdFsn;
  }

  const auto fwnd = getQp().congestionController_->getFwnd(flowId_);
  DCHECK_LE(fwnd, kMaxFwnd)
      << "flow window exceeds kMaxFwnd (" << kMaxFwnd << ")";
  DCHECK(
      sackRetxConfig_.fraction >= 0.0 &&
      sackRetxConfig_.fraction <= kMaxSackRetxFraction)
      << "SACK retransmission fraction " << sackRetxConfig_.fraction
      << " must be in [0, " << kMaxSackRetxFraction << "]";
  const auto window = static_cast<uint16_t>(fwnd * sackRetxConfig_.fraction);
  LOG_FIRST_N(INFO, 50) << "sackRetxCursorLimit flowId=" << flowId_
                        << " fwnd=" << fwnd << " window=" << window
                        << " maxAckdFsn=" << txState_.maxAckdFsn
                        << " sndUna=" << txState_.sndUna;

  switch (sackRetxConfig_.mode) {
    case SackRetransmissionMode::IMMEDIATE:
    case SackRetransmissionMode::NEVER:
      break;
    case SackRetransmissionMode::DISTANCE_BASED_PWND: {
      const uint16_t span =
          static_cast<uint16_t>(txState_.maxAckdFsn - txState_.sndUna);
      if (span <= window) {
        return txState_.sndUna;
      }
      return static_cast<uint16_t>(txState_.maxAckdFsn - window);
    }
    case SackRetransmissionMode::COUNT_BASED_PWND: {
      // Walk backwards from maxAckdFsn past the `window` ACKed entries inside
      // the reordering tolerance window. Everything before the cursor has
      // enough SACKed evidence to be considered lost; everything at or after it
      // may still be in flight.
      uint16_t ackedSeen = 0;
      // Equivalent to NEVER: cursor at sndUna means no retransmission.
      uint16_t cursorLimit = txState_.sndUna;
      uint16_t endOffset = txState_.maxAckdFsn - txState_.sndUna;
      for (uint16_t i = endOffset; i > 0; --i) {
        if (txState_.tracker.at(i).isAcked()) {
          if (++ackedSeen > window) {
            cursorLimit = static_cast<uint16_t>(txState_.sndUna + i);
            break;
          }
        }
      }
      return cursorLimit;
    }
  }
  // unreachable; satisfies -Wreturn-type
  LOG(FATAL) << "unhandled SackRetransmissionMode: "
             << static_cast<int>(sackRetxConfig_.mode);
}

[[nodiscard]] uint32_t TxFlow::computeRttNs(
    uint32_t timestampNs,
    uint32_t nowNs) const {
  return nowNs - timestampNs;
}

void TxFlow::updateRtt(uint32_t timestampNs, uint32_t nowNs) {
  if (timestampNs == 0) {
    LOG(ERROR) << "Timestamp is not set in the received ack";
    return;
  }
  txState_.rtt.update(computeRttNs(timestampNs, nowNs));
}

[[nodiscard]] bool TxFlow::isBlockedMsn(const Tag& tag, uint16_t msn) const {
  return tag.brnr().state() != BrnrState::NORMAL_TX &&
      tag.brnr().isBlockedMsn(msn);
}

[[nodiscard]] uint32_t TxFlow::computeRateHints(uint32_t qwnd) const {
  if (qp_.congestionController_ && qp_.tagSet_.getUnsentPosnCount() < qwnd) {
    return 0;
  }
  // Only the sign is used: updateRcnActiveState activates RCN on a nonzero hint
  // and deactivates on zero, ignoring the magnitude -- so a fixed value
  // suffices.
  return kDefaultRateHintGbps;
}

void TxFlow::stopSending() {
  const auto lockedSndCur = txState_.sndCur.wlock();
  // Congestion control sees each flow leave service once.
  if (!disabled_) {
    disableAndNotifyCongestionControl(lockedSndCur);
  }
}

void TxFlow::disableAndNotifyCongestionControl(
    const SndCurWriteLock& sndCurHeld) {
  reportSelectedLosses(sndCurHeld);
  // An HRNR hold can defer a loss report past the life of this flow.
  txState_.chargedOutOfOrderLosses = 0;
  txState_.chargedRtoLosses = 0;
  disabled_ = true;
  if (qp_.congestionController_) {
    qp_.congestionController_->onFlowDisabled(flowId_);
  }
}

void TxFlow::reportAckReturningNoFrames(const AckHeader& ack) {
  if (!qp_.congestionController_) {
    return;
  }
  // An HRNR's rate hint field is reserved, and a flow ID NAK's holds the
  // supported flow count.
  const AckStatus status = ack.getAckStatus();
  const bool carriesRateHint = status == AckStatus::ACK ||
      status == AckStatus::ACK_OUT_OF_ORDER || status == AckStatus::BRNR;
  qp_.congestionController_->onPacketAck(
      flowId_,
      CongestionController::AckEvent{
          .numAckedPackets = 0,
          .numAckedPacketsWithCE = 0,
          .measuredRttNs = 0,
          .smoothedQpRttNs = getQp().getEstQpRttNs(),
          .rcnDesiredRateGbps = carriesRateHint ? ack.getRateHints() : 0u,
          .sendPending = qp_.getUnsentPosnCount() > 0,
      });
}

// The caller serializes this helper with ACK resets, already holding
// Qp::txStateLock_ when ACKs are applied inline.
void TxFlow::applyRtoRepath() {
  const uint16_t rtoCount = consecutiveRtosWithoutAck_.load();
  if (rtoCount == lastConsumedRtoCount_) {
    return;
  }
  lastConsumedRtoCount_ = rtoCount;
  const auto threshold = FLAGS_libsoftmetaroce_rtos_before_repath;
  if (threshold == kRtxRepathDisabledSentinel || rtoCount < threshold) {
    return;
  }

  changeSourcePort("RTO");

  if (rtoCount > threshold) {
    tryMoveToFailoverPortPair(rtoCount - threshold - 1);
  }
}

void TxFlow::applyPendingSourcePortChange() {
  if (!sourcePortChangePending_) {
    return;
  }
  changeSourcePort("ECN");
}

void TxFlow::changeSourcePort(const char* reason) {
  const auto oldSocketId = socketId_;
  try {
    const auto alternateSocket = qp_.getSender().getAlternateSocket(socketId_);
    if (alternateSocket != socketId_) {
      socketId_ = alternateSocket;
      sourcePortChangePending_ = false;
    }
    VLOG(2) << "QP " << qp_.getLocalQpNum() << " flow " << flowId_ << ": "
            << reason << " socket " << oldSocketId << " -> " << socketId_;
  } catch (const std::exception& ex) {
    LOG_FIRST_N(WARNING, 10) << "QP " << qp_.getLocalQpNum() << " flow "
                             << flowId_ << ": could not change " << reason
                             << " source-port entropy: " << ex.what();
  }
}

void TxFlow::tryMoveToFailoverPortPair(uint32_t priorMoves) {
  const auto numPairs = static_cast<uint32_t>(qp_.portPairs_.size());
  // Every live flow retains at least one configured port pair.
  CHECK_GT(numPairs, 0);
  if (numPairs == 1) {
    return;
  }
  const auto oldPairIdx = portPairIdx_;
  const auto newPairIdx = selectFailoverPair(
      originalPortPairIdx_,
      oldPairIdx,
      priorMoves,
      numPairs,
      qp_.getPortPairRotation() + flowId_ / numPairs);
  const auto& oldPair = qp_.portPairs_.at(oldPairIdx);
  const auto& newPair = qp_.portPairs_.at(newPairIdx);
  if (newPair.localPortIdx != oldPair.localPortIdx) {
    const auto& newLocalPort = qp_.localPorts_.at(newPair.localPortIdx);
    try {
      socketId_ = qp_.getSender().selectSendChannelId(
          newLocalPort.addr, newLocalPort.gid);
    } catch (const std::exception& ex) {
      LOG_FIRST_N(WARNING, 10)
          << "QP " << qp_.getLocalQpNum() << " flow " << flowId_
          << ": could not acquire a socket for RTO pair " << newPairIdx << ": "
          << ex.what();
      return;
    }
  }
  portPairIdx_ = newPairIdx;
  LOG(INFO) << "QP " << qp_.getLocalQpNum() << " flow " << flowId_
            << ": RTO move from pair " << oldPairIdx << " (local "
            << oldPair.localPortIdx << ", remote " << oldPair.remotePortIdx
            << ") to " << newPairIdx << " (local " << newPair.localPortIdx
            << ", remote " << newPair.remotePortIdx << ")";
}

uint16_t TxFlow::selectFailoverPair(
    uint16_t originalPairIdx,
    uint16_t currentPairIdx,
    uint32_t priorMoves,
    uint32_t numPairs,
    uint32_t firstChoice) {
  CHECK_GE(numPairs, 2u);
  const uint32_t numAlternatives = numPairs - 1;
  auto pairForMove = [originalPairIdx, numPairs, numAlternatives, firstChoice](
                         uint32_t move) {
    const uint32_t step = move % numPairs;
    if (step == numAlternatives) {
      return originalPairIdx;
    }
    const uint32_t distanceBelow = 1 + (firstChoice + step) % numAlternatives;
    return static_cast<uint16_t>(
        (originalPairIdx + numPairs - distanceBelow) % numPairs);
  };
  const uint16_t pairIdx = pairForMove(priorMoves);
  return pairIdx == currentPairIdx ? pairForMove(priorMoves + 1) : pairIdx;
}

uint16_t TxFlow::findAlternatePortPair(
    uint16_t localActivePortSet,
    uint16_t remoteActivePortSet,
    bool sameLocalOnly) const {
  const auto pairIdx = portPairIdx_;
  const auto& pair = qp_.portPairs_.at(pairIdx);
  const auto numPairs = qp_.portPairs_.size();
  auto isEligible = [this,
                     &pair,
                     localActivePortSet,
                     remoteActivePortSet,
                     sameLocalOnly](size_t idx) {
    const auto& candidate = qp_.portPairs_.at(idx);
    if (sameLocalOnly && candidate.localPortIdx != pair.localPortIdx) {
      return false;
    }
    const bool localUp = localActivePortSet == 0 ||
        qp_.isLocalPortActive(candidate.localPortIdx, localActivePortSet);
    const bool remoteUp = remoteActivePortSet == 0 ||
        qp_.isRemotePortActive(candidate.remotePortIdx, remoteActivePortSet);
    return localUp && remoteUp;
  };
  size_t eligibleCount = 0;
  for (size_t offset = 1; offset < numPairs; ++offset) {
    if (isEligible((pairIdx + offset) % numPairs)) {
      ++eligibleCount;
    }
  }
  if (eligibleCount == 0) {
    return std::numeric_limits<uint16_t>::max();
  }
  // Quotient separates flows sharing a pair when eligibleCount divides
  // numPairs.
  size_t survivorIndex =
      (qp_.getPortPairRotation() + flowId_ / numPairs + flowId_ % numPairs) %
      eligibleCount;
  for (size_t offset = 1; offset < numPairs; ++offset) {
    const auto candidateIdx =
        static_cast<uint16_t>((pairIdx + offset) % numPairs);
    if (isEligible(candidateIdx) && survivorIndex-- == 0) {
      return candidateIdx;
    }
  }
  return std::numeric_limits<uint16_t>::max();
}

void TxFlow::maybeFailoverPort() {
  const auto localAps = qp_.getLocalActivePortSet();
  const auto remoteAps = qp_.getRemoteActivePortSet();
  if (localAps == 0 && remoteAps == 0) {
    return;
  }
  auto isPairActive = [this, localAps, remoteAps](const Qp::PortPair& cand) {
    const bool localUp =
        localAps == 0 || qp_.isLocalPortActive(cand.localPortIdx, localAps);
    const bool remoteUp =
        remoteAps == 0 || qp_.isRemotePortActive(cand.remotePortIdx, remoteAps);
    return localUp && remoteUp;
  };
  const auto pairIdx = portPairIdx_;
  const auto& pair = qp_.portPairs_.at(pairIdx);
  const auto& originalPair = qp_.portPairs_.at(originalPortPairIdx_);
  // RTO-selected pairs take precedence over automatic restoration until an
  // accepted ACK.
  if (consecutiveRtosWithoutAck_ == 0 && pairIdx != originalPortPairIdx_ &&
      isPairActive(originalPair)) {
    portPairIdx_ = originalPortPairIdx_;
    socketId_ = originalSocketId_;
    LOG(INFO) << "QP " << qp_.getLocalQpNum() << " flow " << flowId_
              << ": restored to original pair " << originalPortPairIdx_
              << " (local " << originalPair.localPortIdx << ", remote "
              << originalPair.remotePortIdx << ")";
    return;
  }

  if (isPairActive(pair)) {
    return;
  }

  // Choose another configured pair whose local and remote ports are active.
  // Prefer preserving the current local port when it is still up.
  const bool currentLocalUp =
      localAps == 0 || qp_.isLocalPortActive(pair.localPortIdx, localAps);
  auto newPairIdx = std::numeric_limits<uint16_t>::max();
  if (currentLocalUp) {
    newPairIdx =
        findAlternatePortPair(localAps, remoteAps, /*sameLocalOnly=*/true);
  }
  if (newPairIdx == std::numeric_limits<uint16_t>::max()) {
    newPairIdx =
        findAlternatePortPair(localAps, remoteAps, /*sameLocalOnly=*/false);
  }
  if (newPairIdx == std::numeric_limits<uint16_t>::max()) {
    return;
  }

  const auto& newPair = qp_.portPairs_.at(newPairIdx);
  if (newPair.localPortIdx != pair.localPortIdx) {
    const auto& newLocalPort = qp_.localPorts_.at(newPair.localPortIdx);
    try {
      socketId_ = qp_.getSender().selectSendChannelId(
          newLocalPort.addr, newLocalPort.gid);
    } catch (const std::exception& ex) {
      VLOG(2) << "QP " << qp_.getLocalQpNum() << " flow " << flowId_
              << ": unable to acquire socket for APS failover to pair "
              << newPairIdx << ": " << ex.what();
      return;
    }
  }
  portPairIdx_ = newPairIdx;
  LOG(INFO) << "QP " << qp_.getLocalQpNum() << " flow " << flowId_
            << ": failover from pair " << pairIdx << " (local "
            << pair.localPortIdx << ", remote " << pair.remotePortIdx << ") to "
            << newPairIdx << " (local " << newPair.localPortIdx << ", remote "
            << newPair.remotePortIdx << ")";
}

} // namespace libsoftmetaroce
