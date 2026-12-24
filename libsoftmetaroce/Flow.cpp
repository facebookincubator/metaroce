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

namespace libsoftmetaroce {

std::optional<Flow::AlternateRoute> Flow::selectAlternateRoute(
    const Qp& qp,
    uint16_t flowId,
    uint16_t pairIdx,
    uint16_t socketId,
    LocalPortReadiness localAps,
    uint16_t remoteAps) {
  return AlternateRouteSearch{qp, flowId, pairIdx, socketId, localAps}.select(
      remoteAps);
}

std::optional<Flow::AlternateRoute> Flow::AlternateRouteSearch::select(
    uint16_t remoteAps) {
  const auto& pair = qp_.portPairs_.at(pairIdx_);
  const auto numPairs = qp_.portPairs_.size();
  if (numPairs <= 1) {
    return std::nullopt;
  }

  auto trySelect = [&](bool sameLocalOnly) -> std::optional<AlternateRoute> {
    auto isEligible = [&](size_t idx) {
      const auto& candidate = qp_.portPairs_[idx];
      return (!sameLocalOnly || candidate.localPortIdx == pair.localPortIdx) &&
          qp_.isPortPairActive(
              static_cast<uint16_t>(idx), localAps_, remoteAps);
    };
    size_t eligibleCount = 0;
    for (size_t offset = 1; offset < numPairs; ++offset) {
      eligibleCount += isEligible((pairIdx_ + offset) % numPairs);
    }
    if (eligibleCount == 0) {
      return std::nullopt;
    }
    // Quotient separates flows sharing a pair when eligibleCount divides
    // numPairs.
    size_t survivorIndex =
        (qp_.getPortPairRotation() + flowId_ / numPairs + flowId_ % numPairs) %
        eligibleCount;
    size_t firstOffset = 1;
    for (; firstOffset < numPairs; ++firstOffset) {
      if (isEligible((pairIdx_ + firstOffset) % numPairs) &&
          survivorIndex-- == 0) {
        break;
      }
    }
    for (size_t step = 0; step < numPairs; ++step) {
      const auto candidateIdx =
          static_cast<uint16_t>((pairIdx_ + firstOffset + step) % numPairs);
      if (candidateIdx == pairIdx_ || !isEligible(candidateIdx)) {
        continue;
      }
      const auto& candidate = qp_.portPairs_[candidateIdx];
      if (candidate.localPortIdx == pair.localPortIdx) {
        return AlternateRoute{candidateIdx, socketId_};
      }
      if (unavailableChannels_.test(candidate.localPortIdx)) {
        continue;
      }
      const auto& localPort = qp_.localPorts_.at(candidate.localPortIdx);
      if (const auto selected = qp_.getSender().trySelectSendChannelId(
              localPort.addr, localPort.gid)) {
        return AlternateRoute{candidateIdx, *selected};
      }
      unavailableChannels_.set(candidate.localPortIdx);
    }
    return std::nullopt;
  };

  // Prefer preserving the current local port when it is still active.
  if (qp_.isLocalPortEligibleForFailover(pair.localPortIdx, localAps_)) {
    if (auto route = trySelect(/*sameLocalOnly=*/true)) {
      return route;
    }
  }
  return trySelect(/*sameLocalOnly=*/false);
}

void Flow::maybeFailoverPort(LocalPortReadiness localAps, uint16_t remoteAps) {
  if (keepOrRestoreRoute(localAps, remoteAps)) {
    return;
  }
  if (const auto route = selectAlternateRoute(
          qp_, flowId_, portPairIdx_, socketId_, localAps, remoteAps)) {
    applyPortFailover(*route);
  }
}

bool Flow::keepOrRestoreRoute(LocalPortReadiness localAps, uint16_t remoteAps) {
  if (!localAps.authoritative && localAps.mask == 0 && remoteAps == 0) {
    return true;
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
    return true;
  }
  return qp_.isPortPairActive(pairIdx, localAps, remoteAps);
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
