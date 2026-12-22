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

#include <folly/MapUtil.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <libsoftmetaroce/ClockSource.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/PingController.h>
#include <libsoftmetaroce/Receiver.h>
#include <mutex>

DEFINE_uint32(
    libsoftmetaroce_hrnr_backoff_time_exp,
    libsoftmetaroce::kHrnrBackoffTimeExp,
    "Backoff time exponent advertised in HRNR replies (0-15).");

static bool validateHrnrBackoffTimeExp(const char* /*name*/, uint32_t value) {
  return value <= libsoftmetaroce::kMaxRnrBackoffTimeExp;
}
DEFINE_validator(
    libsoftmetaroce_hrnr_backoff_time_exp,
    &validateHrnrBackoffTimeExp);

namespace libsoftmetaroce {

Receiver::Receiver(
    folly::Synchronized<folly::F14FastMap<uint32_t, std::unique_ptr<Qp>>>&
        qpNumToQp,
    PingController& pingController,
    const uint16_t metaRoceSendToPort,
    ReplySender replySender,
    const std::atomic<uint16_t>* activePortSet)
    : qpNumToQp_(qpNumToQp),
      pingController_(pingController),
      replySender_(std::move(replySender)),
      activePortSet_(activePortSet),
      metaRoceSendToPort_{metaRoceSendToPort} {
  CHECK(replySender_) << "a Receiver needs a reply sender for NAK, HRNR, and "
                         "ping replies";
}

Qp* Receiver::findQp(uint32_t qpn) {
  auto locked = qpNumToQp_.rlock();
  auto it = locked->find(qpn);
  return it == locked->end() ? nullptr : it->second.get();
}

void Receiver::onPacket(
    std::unique_ptr<IngressPacket> ingressPacket,
    const folly::IPAddress& localAddr,
    const ibv_gid_entry& gidEntry) noexcept {
  IngressPacket& ingress = *CHECK_NOTNULL(ingressPacket.get());
  const Packet& packet = *CHECK_NOTNULL(ingress.packet.get());
  const auto& rxBaseHeader = packet.getBaseHeader();
  const auto& opcode = rxBaseHeader.getOpcode();

  if (!opcode.isMetaRoce()) {
    VLOG(1) << "Dropping packet with non-MetaRoCE BTH prefix: " << opcode;
    return;
  }

  if (rxBaseHeader.getVersion() != kMetaRoceProtocolVersion) {
    unsupportedVersionDiscards_.fetch_add(1, std::memory_order_relaxed);
    LOG_FIRST_N(WARNING, 10) << "discarding packet with version "
                             << static_cast<int>(rxBaseHeader.getVersion());
    return;
  }

  Qp* maybeQp = nullptr;
  std::unique_ptr<Packet> reply;
  // check for control packets and handle them early, as we may want to treat
  // errors (e.g. in QP lookup) differently
  if (opcode.isControl()) {
    reply = onControlPacket(ingress);
  } else {
    const auto qpn = rxBaseHeader.getDstQp();
    if (qpn & kQpTagMask) {
      LOG_FIRST_N(WARNING, 1)
          << "libsoftmetaroce will not assign qpn's larger than 24 bits, "
          << "reserving the highest bits to hold tag numbers. Receiving a "
          << "packet with destination qpn outside the valid range indicates "
          << "an error in the sender. qpn=0x" << std::hex << qpn;
    }

    maybeQp = findQp(qpn);
    if (maybeQp == nullptr) {
      VLOG(1) << "dst qp: " << qpn << " not found";
      reply = makeHrnr(packet);
    } else {
      reply = onQpPacket(*maybeQp, ingress);
    }
  }

  if (reply) {
    const auto* ackReply = dynamic_cast<const AckPacket*>(reply.get());
    const bool isHrnr = ackReply != nullptr &&
        ackReply->getAckHeader().getAckStatus() == AckStatus::HRNR;
    writeReply(
        localAddr, gidEntry, ingress.sourceSocketAddress, std::move(reply));
    if (maybeQp != nullptr && isHrnr) {
      maybeQp->onStartupHrnrSent();
    }
  }
}

std::unique_ptr<PingPacket> Receiver::onControlPacket(
    IngressPacket& ingress) noexcept {
  const Packet& packet = *CHECK_NOTNULL(ingress.packet.get());
  const auto qpn = packet.getBaseHeader().getDstQp();
  VLOG(1) << "Received CONTROL packet";
  const ControlPacket& controlPacket =
      *CHECK_NOTNULL(dynamic_cast<const ControlPacket*>(&packet));
  auto controlHeader = controlPacket.getControlHeader();
  switch (controlHeader.getType()) {
    case ControlPacketType::PING: {
      auto pingPacket = dynamic_cast<PingPacket*>(ingress.packet.release());
      DCHECK(pingPacket);
      VLOG(1) << "Received PING on qp: " << qpn;
      return makePingResponse(
          std::unique_ptr<PingPacket>(pingPacket),
          ingress.sourceSocketAddress.getIPAddress());
    }
    case ControlPacketType::PING_RESPONSE: {
      const PingPacket& pingPacket =
          *CHECK_NOTNULL(dynamic_cast<const PingPacket*>(&controlPacket));
      auto pingHeader = pingPacket.getPingHeader();
      VLOG(1) << "Received PING_RESPONSE with Ping ID: "
              << controlHeader.getPingId() << ", errorState: "
              << static_cast<int>(pingHeader.getErrorState());
      pingController_.handlePingResponse(
          controlHeader.getPingId(), pingHeader.getErrorState());
      return nullptr;
    }
    default:
      LOG(ERROR) << "Received unknown Control Packet with type : "
                 << static_cast<uint16_t>(controlHeader.getType());
      return nullptr;
  }
}

std::unique_ptr<Packet> Receiver::onQpPacket(
    Qp& qp,
    const IngressPacket& ingress) noexcept {
  const QpReceiveLock recvGuard(qp.receiveLock());

  const Packet& packet = *CHECK_NOTNULL(ingress.packet.get());
  const auto& rxBaseHeader = packet.getBaseHeader();
  const auto& opcode = rxBaseHeader.getOpcode();
  const auto qpn = rxBaseHeader.getDstQp();
  const bool isData = opcode.isData();
  if (isData && !qp.hasCompletedReceiveSetup()) {
    if (qp.hasTagInInit()) {
      LOG_FIRST_N(INFO, 10)
          << "qp: " << qpn << " is not ready to receive yet, sending HRNR.";
      return makeHrnr(packet);
    }
    // RTR may be published while the receiver waits for the tag state lock.
    if (!qp.hasCompletedReceiveSetup()) {
      return nullptr;
    }
  }
  const uint32_t srcQp = rxBaseHeader.getSrcQp();
  const uint32_t expectedRemoteQp = qp.getRemoteQpNum();
  if (srcQp != expectedRemoteQp) {
    srcQpMismatchDiscards_.fetch_add(1, std::memory_order_relaxed);
    LOG_FIRST_N(WARNING, 10)
        << "discarding packet on qp " << qpn << " with source qp " << srcQp
        << " not matching expected remote qp " << expectedRemoteQp;
    return nullptr;
  }

  std::unique_ptr<Packet> reply;
  if (opcode.isAnAck()) {
    onAck(qp, packet, recvGuard);
  } else if (isData) {
    reply = onData(qp, ingress, recvGuard);
  } else if (opcode.isRnrCancel()) {
    onRnrCancel(qp, packet, recvGuard);
  } else {
    LOG(ERROR) << "Received unsupported opcode: " << opcode << " on qp: " << qpn
               << ", sending NAK Invalid Request";
    reply = makeInvalidRequestNak(packet);
  }
  return reply;
}

void Receiver::onAck(
    Qp& qp,
    const Packet& packet,
    const QpReceiveLock& receiveLockHeld) noexcept {
  if (!qp.hasCompletedReceiveSetup()) {
    // No data has been sent yet, so this ACK is not for this QP.
    return;
  }
  const auto& rxBaseHeader = packet.getBaseHeader();
  const auto flowId = rxBaseHeader.getFlowId();
  if (flowId >= qp.getNumTxFlows()) {
    LOG(WARNING) << "ack for unknown flow id: " << flowId
                 << " on qp: " << rxBaseHeader.getDstQp();
    return;
  }
  const AckPacket& ackPacket =
      *CHECK_NOTNULL(dynamic_cast<const AckPacket*>(&packet));
  auto rxAckHeader = ackPacket.getAckHeader();

  VLOG(2) << "Ack received for flow id:" << flowId
          << " cfsn: " << rxAckHeader.getCumulativeFsn()
          << " maxRcvdFsn: " << rxAckHeader.getMaxRcvdFsn();

  if (qp.usesSingleOwnerRxRing()) {
    // Hand the ACK to the sender (the TX-state owner) to apply at the QP's
    // arbiter visit. The receipt time is for the receipt-to-process
    // diagnostic, so it is on the steady clock; RTT is measured against the
    // echoed protocol timestamp when the ACK is applied. The receiver does
    // not touch TX state in this mode.
    qp.enqueueReceivedAck(flowId, rxAckHeader, steadyNowNs(), receiveLockHeld);
  } else {
    // Applied here, on transmit state the sender writes at its own visit;
    // the QP-wide lock is what keeps the two from doing so at once.
    auto inlineAckGuard = qp.lockForInlineAckApply();
    qp.updateRemoteActivePortSet(rxAckHeader.getActivePortSet());
    CHECK_NOTNULL(qp.getTxFlowById(flowId))->processAckPacket(rxAckHeader);
  }
}

std::unique_ptr<AckPacket> Receiver::onData(
    Qp& qp,
    const IngressPacket& ingress,
    const QpReceiveLock& /*receiveLockHeld*/) noexcept {
  const Packet& packet = *CHECK_NOTNULL(ingress.packet.get());
  const auto& rxBaseHeader = packet.getBaseHeader();
  const auto qpn = rxBaseHeader.getDstQp();

  RxFlow* rxFlow = qp.getRxFlowById(rxBaseHeader.getFlowId());
  if (!rxFlow) {
    const auto numRxFlows = static_cast<uint16_t>(qp.getNumRxFlows());
    VLOG(1) << "flow id: " << rxBaseHeader.getFlowId()
            << " not found for qp: " << qpn << " with " << numRxFlows
            << " flows";
    return makeFlowIdNak(packet, numRxFlows);
  }

  auto dataPacket = dynamic_cast<DataPacket const* const>(&packet);
  DCHECK(dataPacket);

  auto maybeAck = rxFlow->processDataPacket(dataPacket, ingress.tos);
  if (maybeAck) {
    maybeAck->setActivePortSet(loadActivePortSet());
    const AckStatus ackStatus = maybeAck->getAckStatus();
    if (ackStatus == AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR ||
        ackStatus == AckStatus::NAK_INVALID_REQUEST ||
        ackStatus == AckStatus::NAK_OPERATIONAL_ERROR) {
      // Validation failed and the tag it carries is now in error; send the
      // fatal NAK immediately rather than through the coalescing pending-ack
      // slot, which a later ack could overwrite.
      return makePreparedNak(packet, std::move(maybeAck.value()));
    }
    VLOG(2) << "Ack prepared for flow id: " << rxFlow->getFlowId()
            << " cfsn: " << maybeAck.value().getCumulativeFsn()
            << " maxRcvdFsn: " << maybeAck.value().getMaxRcvdFsn();
    rxFlow->setPendingAck(
        std::move(maybeAck.value()), ingress.sourceSocketAddress.getPort());
  }
  return nullptr;
}

void Receiver::onRnrCancel(
    Qp& qp,
    const Packet& packet,
    const QpReceiveLock& receiveLockHeld) noexcept {
  const auto qpn = packet.getBaseHeader().getDstQp();
  const RnrCancelPacket& rnrCancel =
      *CHECK_NOTNULL(dynamic_cast<const RnrCancelPacket*>(&packet));
  auto rnrCancelHeader = rnrCancel.getRnrCancelHeader();
  // Tags can be added until flows exist, and applyRnrCancel reads them
  // unlocked. Before then the QP has sent no data, so it holds no RNR block.
  if (!qp.hasCompletedReceiveSetup()) {
    VLOG(1) << "rnr cancel before flows exist on qp: " << qpn;
    return;
  }
  if (!qp.containsTag(rnrCancelHeader.getTag())) {
    LOG(WARNING) << "rnr cancel for unknown tag: "
                 << (int)rnrCancelHeader.getTag() << " on qp: " << qpn;
    return;
  }
  if (qp.usesSingleOwnerRxRing()) {
    // The cancel stays ordered behind an HRNR that may still be on the ring.
    qp.enqueueReceivedRnrCancel(rnrCancelHeader, receiveLockHeld);
  } else {
    auto inlineAckGuard = qp.lockForInlineAckApply();
    qp.applyRnrCancel(
        rnrCancelHeader.getTag(), rnrCancelHeader.getPostedCsn(), getNowNs());
  }
}

Receiver::DataPacketInfoForNak Receiver::extractPacketInfo(
    const Packet& packet) {
  const auto& rxBaseHeader = packet.getBaseHeader();
  if (rxBaseHeader.getOpcode().isData()) {
    DataPacket const& dataPacket =
        *CHECK_NOTNULL(dynamic_cast<DataPacket const* const>(&packet));
    auto dataHeader = dataPacket.getDataHeader();
    return {
        dataHeader.getTag(),
        dataHeader.getFsn(),
        dataHeader.getMsn(),
        dataHeader.getTimestamp()};
  }
  return {0, 0, 0, 0};
}

BaseHeader Receiver::createReplyBaseHeader(const BaseHeader& rxBaseHeader) {
  using OperationType = BaseHeader::Opcode::OperationType;
  return BaseHeader::BaseHeaderBuilder()
      .setOpcode(BaseHeader::Opcode(OperationType::SEL_ACK))
      .setVersion(kMetaRoceProtocolVersion)
      .setFlowId(rxBaseHeader.getFlowId())
      .setDstQp(rxBaseHeader.getSrcQp())
      .setSrcQp(rxBaseHeader.getDstQp())
      .build();
}

std::unique_ptr<AckPacket> Receiver::makeNak(
    const Packet& packet,
    AckStatus ackStatus,
    std::optional<uint8_t> rnrBackoffTimeExp,
    std::optional<uint16_t> flowCount) {
  const auto& rxBaseHeader = packet.getBaseHeader();

  if (ackStatus == AckStatus::HRNR && !rxBaseHeader.getOpcode().isData()) {
    VLOG(1) << "HRNR packet is not sent for non-data packet type: "
            << rxBaseHeader.getOpcode();
    return nullptr;
  }

  auto dataPacketInfo = extractPacketInfo(packet);
  AckHeader::AckHeaderBuilder ackHeaderBuilder =
      AckHeader::AckHeaderBuilder()
          .setTag(dataPacketInfo.tagNum)
          .setCumulativeFsn(dataPacketInfo.fsn)
          .setMaxRcvdFsn(dataPacketInfo.fsn)
          .setTimestamp(dataPacketInfo.timestamp)
          .setAckStatus(ackStatus)
          .setCumulRespDeliveredMsn(dataPacketInfo.msn)
          .setActivePortSet(loadActivePortSet())
          .setRateHints(/* reserved on nak */ 0);

  if (rnrBackoffTimeExp) {
    ackHeaderBuilder.setRnrBackoffTimeExp(*rnrBackoffTimeExp);
  }

  if (ackStatus == AckStatus::NAK_FLOW_ID_ERROR) {
    CHECK(flowCount.has_value());
    CHECK_NE(flowCount.value(), 0);
    ackHeaderBuilder.setRateHints(flowCount.value());
  }

  return makePreparedNak(packet, std::move(ackHeaderBuilder).build());
}

std::unique_ptr<AckPacket> Receiver::makePreparedNak(
    const Packet& packet,
    AckHeader ackHeader) {
  return std::make_unique<AckPacket>(
      createReplyBaseHeader(packet.getBaseHeader()), std::move(ackHeader));
}

void Receiver::writeReply(
    const folly::IPAddress& localAddr,
    const ibv_gid_entry& gidEntry,
    const folly::SocketAddress& sourceSocketAddress,
    std::unique_ptr<Packet> reply) noexcept {
  if (!reply) {
    return;
  }
  folly::SocketAddress dest = sourceSocketAddress;
  dest.setPort(metaRoceSendToPort_);
  replySender_(localAddr, gidEntry, dest, std::move(reply));
}

std::unique_ptr<AckPacket> Receiver::makeFlowIdNak(
    const Packet& packet,
    uint16_t flowCount) {
  return makeNak(packet, AckStatus::NAK_FLOW_ID_ERROR, std::nullopt, flowCount);
}

std::unique_ptr<AckPacket> Receiver::makeInvalidRequestNak(
    const Packet& packet) {
  return makeNak(
      packet, AckStatus::NAK_INVALID_REQUEST, std::nullopt, std::nullopt);
}

std::unique_ptr<AckPacket> Receiver::makeHrnr(const Packet& packet) {
  return makeNak(
      packet,
      AckStatus::HRNR,
      static_cast<uint8_t>(FLAGS_libsoftmetaroce_hrnr_backoff_time_exp),
      std::nullopt);
}

std::unique_ptr<PingPacket> Receiver::makePingResponse(
    std::unique_ptr<PingPacket> ownedPingPacket,
    const folly::IPAddress& requesterAddress) {
  PingPacket& pingPacket = *CHECK_NOTNULL(ownedPingPacket.get());
  const auto& baseHeader = pingPacket.getBaseHeader();
  const auto& pingHeader = pingPacket.getPingHeader();
  auto pingTag = pingHeader.getTag();
  auto pingFlowId = baseHeader.getFlowId();
  auto pingQpn = baseHeader.getDstQp();
  auto pingSupportedFlowCount = pingHeader.getSupportedFlowCount();

  auto errorState = PingErrorState::NO_ERROR;

  Qp* qp = nullptr;
  {
    auto lockedMap = qpNumToQp_.rlock();
    auto* qpPtr = folly::get_ptr(*lockedMap, pingQpn);
    if (qpPtr) {
      qp = qpPtr->get();
    }
  }
  // Guards the QP reads below against a concurrent data packet mutating the
  // same QP (see onPacket).
  std::unique_lock<std::mutex> recvGuard;
  if (qp != nullptr) {
    recvGuard = std::unique_lock<std::mutex>(qp->receiveLock());
  }
  const uint32_t receiveFlowCount =
      qp != nullptr && qp->hasCompletedReceiveSetup() ? qp->getNumRxFlows() : 0;
  if (!qp) {
    errorState = PingErrorState::QP_NOT_PRESENT_OR_UNKNOWN;
  } else if (!qp->containsTag(pingTag)) {
    errorState = PingErrorState::TAG_NOT_ASSOCIATED_WITH_QP;
  } else if (!qp->getRemoteAddrs().contains(requesterAddress)) {
    errorState = PingErrorState::SOURCE_ADDRESS_NOT_ASSOCIATED_WITH_QP;
  } else if (
      pingFlowId >= pingSupportedFlowCount || pingFlowId >= receiveFlowCount) {
    errorState = PingErrorState::FLOW_ID_UNSUPPORTED_OR_TOO_LARGE;
  }

  // The response travels back the way the request came, so its queue pairs are
  // the request's the other way round, as an acknowledgment's are.
  auto& responseBaseHeader = pingPacket.getBaseHeader();
  const uint32_t requesterQpn = responseBaseHeader.getSrcQp();
  responseBaseHeader.setSrcQp(responseBaseHeader.getDstQp());
  responseBaseHeader.setDstQp(requesterQpn);

  pingPacket.getControlHeader().setType(
      static_cast<uint16_t>(ControlPacketType::PING_RESPONSE));
  pingPacket.getPingHeader().setErrorState(errorState);
  pingPacket.getPingHeader().setSupportedFlowCount(receiveFlowCount);
  pingPacket.getPingHeader().setActivePortSet(loadActivePortSet());

  return ownedPingPacket;
}

} // namespace libsoftmetaroce
