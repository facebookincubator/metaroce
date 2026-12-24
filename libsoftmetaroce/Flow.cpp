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

#include <libsoftmetaroce/Flow.h>

#include <glog/logging.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/Sender.h>
#include <bitset>

namespace libsoftmetaroce {

std::optional<Flow::AlternateRoute> Flow::selectAlternateRoute(
    const Qp& qp,
    uint16_t flowId,
    uint16_t pairIdx,
    uint16_t socketId,
    LocalPortReadiness localAps,
    uint16_t remoteAps,
    bool allowStaleRemote) {
  const auto& pair = qp.portPairs_.at(pairIdx);
  const auto numPairs = qp.portPairs_.size();
  if (numPairs <= 1) {
    return std::nullopt;
  }

  std::bitset<kMaxPorts> unavailableChannels;
  auto trySelect = [&](bool sameLocalOnly,
                       bool requireRemoteUp) -> std::optional<AlternateRoute> {
    auto isEligible = [&](size_t idx) {
      const auto& candidate = qp.portPairs_[idx];
      return (!sameLocalOnly || candidate.localPortIdx == pair.localPortIdx) &&
          qp.isPortPairActive(
              static_cast<uint16_t>(idx),
              localAps,
              requireRemoteUp ? remoteAps : 0);
    };
    size_t eligibleCount = 0;
    for (size_t offset = 1; offset < numPairs; ++offset) {
      eligibleCount += isEligible((pairIdx + offset) % numPairs);
    }
    if (eligibleCount == 0) {
      return std::nullopt;
    }
    // Quotient separates flows sharing a pair when eligibleCount divides
    // numPairs.
    size_t survivorIndex =
        (qp.getPortPairRotation() + flowId / numPairs + flowId % numPairs) %
        eligibleCount;
    size_t firstOffset = 1;
    for (; firstOffset < numPairs; ++firstOffset) {
      if (isEligible((pairIdx + firstOffset) % numPairs) &&
          survivorIndex-- == 0) {
        break;
      }
    }
    for (size_t step = 0; step < numPairs; ++step) {
      const auto candidateIdx =
          static_cast<uint16_t>((pairIdx + firstOffset + step) % numPairs);
      if (candidateIdx == pairIdx || !isEligible(candidateIdx)) {
        continue;
      }
      const auto& candidate = qp.portPairs_[candidateIdx];
      if (candidate.localPortIdx == pair.localPortIdx) {
        return AlternateRoute{candidateIdx, socketId};
      }
      if (unavailableChannels.test(candidate.localPortIdx)) {
        continue;
      }
      const auto& localPort = qp.localPorts_.at(candidate.localPortIdx);
      if (const auto selected = qp.getSender().trySelectSendChannelId(
              localPort.addr, localPort.gid)) {
        return AlternateRoute{candidateIdx, *selected};
      }
      unavailableChannels.set(candidate.localPortIdx);
    }
    return std::nullopt;
  };

  // Prefer preserving the current local port when it is still active.
  if (qp.isLocalPortEligibleForFailover(pair.localPortIdx, localAps)) {
    if (auto route =
            trySelect(/*sameLocalOnly=*/true, /*requireRemoteUp=*/true)) {
      return route;
    }
  }
  if (auto route =
          trySelect(/*sameLocalOnly=*/false, /*requireRemoteUp=*/true)) {
    return route;
  }
  if (allowStaleRemote && remoteAps != 0) {
    // An idle peer may not send another advertisement after its port comes up.
    return trySelect(/*sameLocalOnly=*/false, /*requireRemoteUp=*/false);
  }
  return std::nullopt;
}

void Flow::maybeFailoverPort() {
  const auto localAps = qp_.localPortReadiness();
  const auto remoteAps = qp_.getRemoteActivePortSet();
  maybeFailoverPort(localAps, remoteAps, /*allowStaleRemote=*/true);
}

void Flow::maybeFailoverPort(
    LocalPortReadiness localAps,
    uint16_t remoteAps,
    bool allowStaleRemote) {
  if (!localAps.authoritative && localAps.mask == 0 && remoteAps == 0) {
    return;
  }
  const auto pairIdx = portPairIdx_;
  const auto& originalPair = qp_.portPairs_.at(originalPortPairIdx_);
  if (restoreOriginalOnceActive_ && pairIdx != originalPortPairIdx_ &&
      qp_.isPortPairActive(originalPortPairIdx_, localAps, remoteAps)) {
    portPairIdx_ = originalPortPairIdx_;
    socketId_ = originalSocketId_;
    restoreOriginalOnceActive_ = false;
    VLOG(1) << "QP " << qp_.getLocalQpNum() << " flow " << flowId_
            << ": restored to original pair " << originalPortPairIdx_
            << " (local " << originalPair.localPortIdx << ", remote "
            << originalPair.remotePortIdx << ")";
    return;
  }

  if (qp_.isPortPairActive(pairIdx, localAps, remoteAps)) {
    return;
  }

  if (const auto nextRoute = selectAlternateRoute(
          qp_,
          flowId_,
          pairIdx,
          socketId_,
          localAps,
          remoteAps,
          allowStaleRemote &&
              qp_.isLocalPortKnownDown(getLocalPortIdx(), localAps))) {
    applyPortFailover(*nextRoute);
  }
}

void Flow::applyPortFailover(AlternateRoute route) {
  const auto pairIdx = portPairIdx_;
  const auto& pair = qp_.portPairs_.at(pairIdx);
  const auto& newPair = qp_.portPairs_.at(route.portPairIdx);
  socketId_ = route.socketId;
  portPairIdx_ = route.portPairIdx;
  if (pairIdx == originalPortPairIdx_) {
    restoreOriginalOnceActive_ = true;
  }
  VLOG(1) << "QP " << qp_.getLocalQpNum() << " flow " << flowId_
          << ": failover from pair " << pairIdx << " (local "
          << pair.localPortIdx << ", remote " << pair.remotePortIdx << ") to "
          << route.portPairIdx << " (local " << newPair.localPortIdx
          << ", remote " << newPair.remotePortIdx << ")";
}

} // namespace libsoftmetaroce
