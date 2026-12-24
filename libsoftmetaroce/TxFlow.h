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

#include <gflags/gflags_declare.h>

#include <folly/Synchronized.h>
#include <folly/synchronization/RelaxedAtomic.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/Flow.h>
#include <libsoftmetaroce/PacketId.h>
#include <libsoftmetaroce/RetxPacketQueue.h>
#include <libsoftmetaroce/RingDeque.h>
#include <libsoftmetaroce/RttEstimate.h>
#include <libsoftmetaroce/Sender.h>
#include <libsoftmetaroce/Tag.h>
#include <libsoftmetaroce/Timer.h>
#include <libsoftmetaroce/Wqe.h>
#include <libsoftmetaroce/codec/AckHeader.h>
#include <libsoftmetaroce/codec/Packet.h>
#include <bitset>
#include <deque>
#include <memory>
#include <optional>
#include <string_view>
#include <unordered_map>

DECLARE_uint32(libsoftmetaroce_max_rto_us);
DECLARE_uint32(libsoftmetaroce_rtos_before_repath);
DECLARE_uint32(libsoftmetaroce_rto_retransmission_count);
inline constexpr uint32_t kRtxRepathDisabledSentinel = 0;

namespace libsoftmetaroce {

// Controls when SACK-detected losses trigger retransmission.
enum class SackRetransmissionMode {
  IMMEDIATE, // Retransmit as soon as loss is detected (default)
  NEVER, // Suppress SACK retransmission; only RTO retransmits
  COUNT_BASED_PWND, // Retransmit when SACKed count > fraction × fwnd
  DISTANCE_BASED_PWND, // Retransmit when FSN distance > fraction × fwnd
};

// Configuration for SACK-based retransmission behavior, passed to TxFlow.
struct SackRetransmissionConfig {
  SackRetransmissionMode mode{SackRetransmissionMode::IMMEDIATE};
  double fraction{1.0}; // Threshold multiplier for COUNT/DISTANCE modes

  bool operator==(const SackRetransmissionConfig&) const = default;
};

std::optional<SackRetransmissionMode> parseSackRetransmissionMode(
    std::string_view mode);
std::string_view toStringView(SackRetransmissionMode mode);
// Resolves the initial RTT mean deviation prior in nanoseconds (honoring
// slow-receiver mode when --libsoftmetaroce_initial_mdev_rtt_us is unset).
uint32_t resolveInitialMdevRttNs();

// RTO ceiling and initial RTT deviation prior for transmit flows.
struct TxTimingConfig {
  uint64_t maxRtoNs{0};
  uint32_t initialMdevRttNs{0};

  bool operator==(const TxTimingConfig&) const = default;

  [[nodiscard]] static TxTimingConfig fromFlags();
};

class Qp;
struct EgressPacket;
class DataPacket;

class TxFlow : public Flow {
 public:
  using SndCurWriteLock = folly::Synchronized<uint16_t>::WLockedPtr;

  struct TxState {
    explicit TxState() = default;

    struct TrackerState {
      PacketId id;
      FsnState state;
      // Counted as lost or exempt until the frame retires.
      bool lossAccounted;
      // Queued retry came from onLocalEgressDrop, so dequeue skips loss debit.
      bool localDropQueued;
      constexpr bool isAcked() const {
        return state == FsnState::ACKED;
      }
      constexpr bool isUnacked() const {
        return state == FsnState::UNACKED;
      }
      constexpr bool isBrnr() const {
        return state == FsnState::BRNR;
      }
      constexpr bool isResolved() const {
        return state != FsnState::UNACKED;
      }
      // An abandoned frame: the sender stopped waiting on it. Its WQE may
      // already have completed, so the entry must not be followed to it.
      constexpr bool isAbandoned() const {
        return state == FsnState::ABANDONED;
      }
    };
    RttEstimate rtt;
    uint16_t sndNxt{0}; // Next FSN to be sent
    uint16_t sndUna{0}; // Next FSN to be (in-order) ACKed
    uint16_t maxAckdFsn{UINT16_MAX};
    folly::Synchronized<uint16_t> sndCur{0}; // Next packet to be retransmitted
    std::optional<uint16_t> rtoRecoveryEnd;
    RingDeque<TrackerState> tracker;
    // Batch selected retransmissions by loss type for congestion control.
    uint16_t chargedOutOfOrderLosses{0};
    uint16_t chargedRtoLosses{0};

    // Instrumentation only: per-QP teardown diagnostics.
    uint16_t maxInflightFsns{0}; // High-water sndNxt - sndUna window.
  };

  explicit TxFlow(
      Qp& qp,
      uint16_t flowId,
      uint16_t socketId,
      Timer* qpRetxTimer,
      uint16_t portPairIdx,
      SackRetransmissionConfig sackRetxConfig = {},
      TxTimingConfig timingConfig = TxTimingConfig::fromFlags());

  TxFlow(TxFlow&& other) noexcept;

  TxFlow(const TxFlow& other) = delete;
  TxFlow& operator=(const TxFlow&) = delete;
  TxFlow& operator=(TxFlow&& other) = delete;

  void restartRetransmissionTimerForTest();
  void destroyRetransmissionTimer();
  // Cancellation must have completed and all scheduling producers stopped.
  void releaseCanceledRetransmissionTimer();

  ~TxFlow();

  [[nodiscard]] uint32_t computeRtoIntervalUs() const;

  // The pair an RTO move takes a flow to. Each lap of numPairs moves tries
  // every other pair once, starting firstChoice pairs below the original, then
  // returns to the original pair.
  [[nodiscard]] static uint16_t selectFailoverPair(
      uint16_t originalPairIdx,
      uint16_t currentPairIdx,
      uint32_t priorMoves,
      uint32_t numPairs,
      uint32_t firstChoice);

  // Return a retransmission or window-eligible new data packet, or nullptr if
  // none is ready. Caller must serialize TX visits and ACK application; hold
  // Qp::txStateLock_ when ACKs are applied inline.
  [[nodiscard]] std::unique_ptr<struct EgressPacket> getNextPacketToSend();

  // Returns after(sndNxt, sndUna), safely holding the sndCur lock.
  [[nodiscard]] bool hasUnackedData() const;

  // Process an ACK at the current instant -- the common path. Never concurrent
  // with the send path: an inline-ACK receiver takes Qp::txStateLock_, and a
  // handed-off ACK is applied on the sender's own thread.
  void processAckPacket(const AckHeader& ack);
  // Overload for a caller that already holds "now" (to share one clock read
  // with instrumentation) or drives a specific RTT in a test. nowNs is the
  // processing instant (the RTT sample is nowNs - ack timestamp).
  void processAckPacket(const AckHeader& ack, uint32_t nowNs);

  // If we receive an HRNR. we need to pause the whole QP.
  void processHrnrPacket(const AckHeader& hrnr);
  void exemptOutstandingFramesFromLossReports();

  // If we receive a BRNR, pause each BRNR'd frame's own tag at its
  // first-blocked MSN. Each frame's tag comes from the tracker
  // (minBrnrMsnByTag), so a BRNR spanning several tags pauses each of them.
  void processBrnrPacket(
      const AckHeader& brnr,
      const std::unordered_map<uint8_t, uint16_t>& minBrnrMsnByTag);

  // If we receive NAK_FLOW_ID_ERROR, release all frames and disable the flow.
  // Takes ownership of this flow's held sndCur write lock and releases it
  // before waking the sender.
  void processNakFlowIdError(SndCurWriteLock sndCurHeld);

  // Handle fatal NAK errors (NAK_ADDRESS_INVALID_ACCESS_ERROR,
  // NAK_OPERATIONAL_ERROR or NAK_INVALID_REQUEST). Marks the work requests of
  // the NAK's tag failing and reports them as their packets settle, leaving
  // the other tags sharing this flow untouched. Takes ownership of this flow's
  // held sndCur write lock and releases it before taking the Tag.
  void processNakFatalError(const AckHeader& ack, SndCurWriteLock sndCurHeld);

  // Called when either a loss by out-of-order is detected upon processing
  // an ACK or when retransmission timer expires. Returns the number of
  // packets queued for retransmission.
  uint16_t prepareRetxPacketsIfAny(bool isRtoEvent);

  void requeueLocallyDroppedFrame(uint16_t fsn);

  [[nodiscard]] uint32_t computeRttNs(uint32_t timestampNs, uint32_t nowNs)
      const;
  // Caller must serialize with TX visits and hold sndCur, except for an
  // exclusively owned, quiescent flow.
  void updateRtt(uint32_t timestampNs, uint32_t nowNs);

  [[nodiscard]] uint16_t getSocketId() const {
    return socketId_;
  }

  TxState& getTxState() {
    return txState_;
  }

  // For testing; except this leaked into Hrnr handling.
  [[nodiscard]] size_t getNumPendingRetxPackets() const {
    return retxPktsToSend_.rlock()->size();
  }

  // For testing.
  [[nodiscard]] Timer::Callback* getRetxTimerCallback() const {
    return retxTimerCallback_.get();
  }
  void setRtoExpiryNsForTest(uint64_t expiryNs);
  [[nodiscard]] uint64_t getRtoExpiryNsForTest() const;

  void purgeRetxPktsToSend();

  // Adds affected tag IDs to the bitset, preserving existing marks.
  // After processing all flows, the caller retires settled WQEs for those tags.
  void abandonFramesOfFailingWqes(
      std::bitset<kMetaRoceTagCount>& tagsWithAbandonedFrames);

  // Takes this flow out of service without touching the tracker: it sends no
  // new data and ignores further acks, but the frames already on it are left
  // for the retransmission scan to resolve rather than abandoned here.
  void stopSending();

  [[nodiscard]] bool isBlockedMsn(const Tag& tag, uint16_t msn) const;

 private:
  // Body of retxTimerCallback_, so it runs on the timer thread.
  void onRtoWake();
  [[nodiscard]] uint64_t rtoExpiryFrom(uint64_t nowNs) const;
  void resetRtoExpiry(const SndCurWriteLock& sndCurHeld);
  void resetRtoExpiryAndArmIfSooner(const SndCurWriteLock& sndCurHeld);
  [[nodiscard]] bool rtoExpired(const SndCurWriteLock& sndCurHeld) const;
  void scheduleRtoWake(const SndCurWriteLock& sndCurHeld);

  // Socket selection requires sndCur, Tag and TagSet locks to be released.
  void applyRtoRepath();
  void prepareDataRoute();
  void applyPendingSourcePortChange();
  void changeSourcePort(const char* reason);
  void tryMoveToFailoverPortPair(uint32_t priorMoves);
  [[nodiscard]] bool isCurrentLocalPortDown() const;

  void disableAndNotifyCongestionControl(const SndCurWriteLock& sndCurHeld);

  enum class RetxTrigger { kRtoExpiry, kRtoContinuation, kSack };
  void continueRtoRecovery(uint32_t newlyAckedCount);
  uint16_t prepareRetxBurst(RetxTrigger trigger, uint32_t newlyAckedCount);

  [[nodiscard]] Wqe* FOLLY_NULLABLE liveRetxWqeOrAbandon(
      uint16_t fsn,
      TxState::TrackerState& ts,
      std::bitset<kMetaRoceTagCount>& tagsWithAbandonedFrames,
      const Tag::ScopedLock& tagGuard,
      const SndCurWriteLock& sndCurHeld);
  [[nodiscard]] bool retainPendingRetxOrAbandonFrame(
      uint16_t fsn,
      TxState::TrackerState& ts,
      std::bitset<kMetaRoceTagCount>& tagsWithAbandonedFrames,
      const SndCurWriteLock& sndCurHeld);
  [[nodiscard]] bool enqueueRetxFrame(
      uint16_t fsn,
      const TxState::TrackerState& ts,
      Wqe& retxWqe,
      uint32_t retxRateHints,
      bool isTimeout,
      const Tag::ScopedLock& tagGuard,
      const SndCurWriteLock& sndCurHeld);
  [[nodiscard]] bool enqueueRetxOrAbandonFrame(
      uint16_t fsn,
      TxState::TrackerState& ts,
      uint32_t retxRateHints,
      bool isTimeout,
      std::bitset<kMetaRoceTagCount>& tagsWithAbandonedFrames,
      const SndCurWriteLock& sndCurHeld);
  // Caller must release sndCur and any Tag lock before calling.
  void onFramesAbandoned(
      uint16_t numRetiredAbandonedFrames,
      const std::bitset<kMetaRoceTagCount>& tagsWithAbandonedFrames);

  void reportAckReturningNoFrames(const AckHeader& ack);

  // Computes rate hints based on unsent POSN count vs qwnd.
  // Returns 0 if unsent < qwnd (near end of transfer), else
  // kDefaultRateHintGbps. `qwnd` includes this packet because `onPacketSent()`
  // may change the window.
  [[nodiscard]] uint32_t computeRateHints(uint32_t qwnd) const;
  // Caller must hold sndCur.wlock(): this advances sndCur-guarded state.
  std::unique_ptr<DataPacket> getNextPacketToSendFromWqe(
      const Tag::HeldWqe& heldWqe,
      const SndCurWriteLock& sndCurHeld);

  // Move the window past the frames at its head that are resolved -- acked,
  // BRNR'd or abandoned. Leaving any of them stalls snd_una behind work that
  // is already resolved.
  // Returns how many of the retired frames were abandoned rather than
  // acknowledged; the caller returns their share of the window.
  uint16_t retireResolvedFramesAtWindowHead(SndCurWriteLock& lockedSndCur);

  // Offset of an fsn within the tracker, empty when it falls outside the
  // window.
  [[nodiscard]] std::optional<uint16_t> getTrackerOffset(
      uint16_t fsn,
      const SndCurWriteLock& sndCurHeld) const;

  // One queued retransmission, or nullptr if none is waiting. Takes the queue
  // lock alone, so the caller can ask under the Tag whether the frame is still
  // worth sending.
  std::unique_ptr<DataPacket> popQueuedRetxPacket();
  // Returns the next queued retransmission worth sending, discarding those
  // whose frame is already resolved or whose work must stop being
  // retransmitted, or nullptr when none is left.
  std::unique_ptr<DataPacket> tryGetRetransmissionPacket(
      const SndCurWriteLock& sndCurHeld);
  void reportSelectedLosses(const SndCurWriteLock& sndCurHeld);

  // A message: an msn within a tag. Value-typed on purpose, so resolving a
  // frame hands out no Wqe* to be followed once sndCur is dropped.
  struct MessageId {
    uint8_t tagNum{0};
    // A response's msn is the initiator's, which a NAK of the response reports.
    uint16_t msn{0};
    bool isResponse{false};
  };
  // Resolves an FSN to the message that sent it, under this flow's held sndCur
  // write lock. Empty once the frame is no longer outstanding.
  [[nodiscard]] std::optional<MessageId> getOutstandingFrameMessage(
      uint16_t fsn,
      const SndCurWriteLock& sndCurHeld) const;

  // Helper function to try getting a new packet from work queue element
  std::unique_ptr<struct EgressPacket> tryGetNewPacketFromWqe();

  // Count ACKED entries in the tracker in the range (sndCur, maxAckdFsn].
  uint16_t countSackedPackets(uint16_t sndCur) const;

  // Check whether SACK-based retransmission should trigger based on the
  // configured SackRetransmissionMode.
  bool isAllowedToFastRetransmit(const SndCurWriteLock& lockedSndCur) const;

  // Compute the cursor limit for SACK-triggered retransmission.
  // IMMEDIATE: retransmit all unacked up to maxAckdFsn.
  // COUNT/DISTANCE_BASED_PWND: retransmit only packets outside the
  // reordering tolerance window (maxAckdFsn - fwnd*fraction).
  uint16_t sackRetxCursorLimit(const SndCurWriteLock& sndCurHeld) const;

  // Injected dependency.
  Timer* qpRetxTimer_;

  // Configuration.
  const SackRetransmissionConfig sackRetxConfig_;
  const uint64_t minRtoNs_;
  const uint64_t maxRtoNs_;
  const uint32_t rhoNs_;

  // Protocol / runtime state.
  TxState txState_;
  folly::relaxed_atomic<uint16_t> consecutiveRtosWithoutAck_{0};
  // Guarded by sndCur.
  uint64_t rtoExpiryNs_{0};
  bool retxTimerRunning_{false};
  // With queued ACKs, sender visits serialize access to this count.
  // With inline ACKs, Qp::txStateLock_ guards reads and writes.
  uint16_t lastConsumedRtoCount_{0}; // Last RTO count processed by repathing.
  bool sourcePortChangePending_{false};
  folly::Synchronized<RetxPacketQueue> retxPktsToSend_;
  std::unique_ptr<Timer::Callback> retxTimerCallback_;
  bool disabled_{false};

  friend class QpTest_AFencedSendDoesNotStopTheRtoRetransmittingItsPrior_Test;
  friend class QpTest_ARetransmissionQueuedBeforeTheFailureIsNotSent_Test;
  friend class QpTest_CountSackedPacketsDirectWrap_Test;
  friend class QpTest_RtoWithQueuedPacketsKeepsTimerArmed_Test;
  friend class QpTest_RtoRequeuesQpAfterEagain_Test;
};

} // namespace libsoftmetaroce
