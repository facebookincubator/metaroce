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
    uint16_t localAps,
    uint16_t remoteAps) {
  const auto& pair = qp.portPairs_.at(pairIdx);
  const auto numPairs = qp.portPairs_.size();
  if (numPairs <= 1) {
    return std::nullopt;
  }

  auto trySelect = [&](bool sameLocalOnly) -> std::optional<AlternateRoute> {
    auto isEligible = [&](size_t idx) {
      if (sameLocalOnly &&
          qp.portPairs_.at(idx).localPortIdx != pair.localPortIdx) {
        return false;
      }
      return qp.isPortPairActive(
          static_cast<uint16_t>(idx), localAps, remoteAps);
    };
    size_t eligibleCount = 0;
    for (size_t offset = 1; offset < numPairs; ++offset) {
      if (isEligible((pairIdx + offset) % numPairs)) {
        ++eligibleCount;
      }
    }
    if (eligibleCount == 0) {
      return std::nullopt;
    }
    // Quotient separates flows sharing a pair when eligibleCount divides
    // numPairs.
    size_t survivorIndex =
        (qp.getPortPairRotation() + flowId / numPairs + flowId % numPairs) %
        eligibleCount;
    for (size_t offset = 1; offset < numPairs; ++offset) {
      const auto candidateIdx =
          static_cast<uint16_t>((pairIdx + offset) % numPairs);
      if (!isEligible(candidateIdx) || survivorIndex-- != 0) {
        continue;
      }
      const auto& cand = qp.portPairs_.at(candidateIdx);
      uint16_t nextSocketId = socketId;
      if (cand.localPortIdx != pair.localPortIdx) {
        const auto& newLocalPort = qp.localPorts_.at(cand.localPortIdx);
        const auto selected = qp.getSender().trySelectSendChannelId(
            newLocalPort.addr, newLocalPort.gid);
        if (!selected.has_value()) {
          return std::nullopt;
        }
        nextSocketId = *selected;
      }
      return AlternateRoute{
          .portPairIdx = candidateIdx,
          .socketId = nextSocketId,
      };
    }
    return std::nullopt;
  };

  // Prefer preserving the current local port when it is still active.
  const bool currentLocalUp =
      localAps == 0 || qp.isLocalPortActive(pair.localPortIdx, localAps);
  if (currentLocalUp) {
    if (auto route = trySelect(/*sameLocalOnly=*/true)) {
      return route;
    }
  }
  return trySelect(/*sameLocalOnly=*/false);
}

void Flow::maybeFailoverPort() {
  const auto localAps = qp_.getLocalActivePortSet();
  const auto remoteAps = qp_.getRemoteActivePortSet();
  maybeFailoverPort(localAps, remoteAps);
}

void Flow::maybeFailoverPort(uint16_t localAps, uint16_t remoteAps) {
  if (localAps == 0 && remoteAps == 0) {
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
          qp_, flowId_, pairIdx, socketId_, localAps, remoteAps)) {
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
