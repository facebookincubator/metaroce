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
#include <limits>

namespace libsoftmetaroce {

uint16_t Flow::findAlternatePortPair(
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

void Flow::maybeFailoverPort() {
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
  if (restoreOriginalOnceActive_ && pairIdx != originalPortPairIdx_ &&
      isPairActive(originalPair)) {
    portPairIdx_ = originalPortPairIdx_;
    socketId_ = originalSocketId_;
    restoreOriginalOnceActive_ = false;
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
    const auto selected = qp_.getSender().trySelectSendChannelId(
        newLocalPort.addr, newLocalPort.gid);
    if (!selected.has_value()) {
      return;
    }
    socketId_ = *selected;
  }
  portPairIdx_ = newPairIdx;
  if (pairIdx == originalPortPairIdx_) {
    restoreOriginalOnceActive_ = true;
  }
  LOG(INFO) << "QP " << qp_.getLocalQpNum() << " flow " << flowId_
            << ": failover from pair " << pairIdx << " (local "
            << pair.localPortIdx << ", remote " << pair.remotePortIdx << ") to "
            << newPairIdx << " (local " << newPair.localPortIdx << ", remote "
            << newPair.remotePortIdx << ")";
}

} // namespace libsoftmetaroce
