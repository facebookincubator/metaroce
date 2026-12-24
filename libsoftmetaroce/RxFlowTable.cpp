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

#include <libsoftmetaroce/RxFlowTable.h>

#include <glog/logging.h>
#include <libsoftmetaroce/EgressPacket.h>
#include <libsoftmetaroce/Qp.h>
#include <algorithm>
#include <utility>

namespace libsoftmetaroce {

void RxFlowTable::reserve(uint32_t rxFlowCount) {
  flows_.wlock()->reserve(rxFlowCount);
}

void RxFlowTable::setup(std::vector<uint16_t> initialAckSocketIds) {
  auto flows = flows_.wlock();
  CHECK(flows->empty() && initialAckSocketIds_.empty())
      << "RxFlowTable::setup() must run at most once";
  flows->resize(initialAckSocketIds.size());
  initialAckSocketIds_ = std::move(initialAckSocketIds);
}

RxFlow* FOLLY_NULLABLE RxFlowTable::getOrCreate(uint16_t flowId) {
  if (flowId >= size()) {
    return nullptr;
  }
  {
    auto flows = flows_.rlock();
    if (RxFlow* const existing = (*flows)[flowId].get()) {
      return existing;
    }
  }

  auto flows = flows_.wlock();
  if (RxFlow* const existing = (*flows)[flowId].get()) {
    return existing;
  }
  (*flows)[flowId] = std::make_unique<RxFlow>(
      qp_,
      flowId,
      initialAckSocketIds_[flowId],
      qp_.portPairIdxForFlow(flowId));
  return (*flows)[flowId].get();
}

std::optional<RxFlowTable::AckRoute> RxFlowTable::rnrCancelRoute() const {
  if (empty()) {
    return std::nullopt;
  }
  const uint16_t flowId = nextFlowIdToAckOn_;
  RxFlow* flow = nullptr;
  {
    auto flows = flows_.rlock();
    flow = (*flows)[flowId].get();
  }
  if (flow != nullptr) {
    if (!flow->prepareAckRoute()) {
      return std::nullopt;
    }
    return AckRoute{
        .flowId = flowId,
        .socketId = flow->getSocketId(),
        .remoteAddr = flow->getRemoteAddr(),
    };
  }

  uint16_t pairIdx = qp_.portPairIdxForFlow(flowId);
  uint16_t socketId = initialAckSocketIds_[flowId];
  const auto localAps = qp_.getLocalActivePortSet();
  const auto remoteAps = qp_.getRemoteActivePortSet();
  if (!qp_.isPortPairActive(pairIdx, localAps, remoteAps)) {
    auto alt = Flow::selectAlternateRoute(
        qp_, flowId, pairIdx, socketId, localAps, remoteAps);
    if (!alt && !qp_.isPortPairActive(pairIdx, localAps, /*remoteAps=*/0)) {
      alt = RxFlow::selectLocalAckFallback(
          qp_, flowId, pairIdx, socketId, localAps, remoteAps);
      if (!alt) {
        return std::nullopt;
      }
    }
    if (alt) {
      pairIdx = alt->portPairIdx;
      socketId = alt->socketId;
    }
  }
  const uint16_t remotePortIdx = qp_.getPortPair(pairIdx).remotePortIdx;
  return AckRoute{
      .flowId = flowId,
      .socketId = socketId,
      .remoteAddr = qp_.getRemotePortAddr(remotePortIdx),
  };
}

RxFlow* FOLLY_NULLABLE
RxFlowTable::findReadyFlowFrom(uint16_t startFlowId) const {
  auto flows = flows_.rlock();
  const size_t flowCount = flows->size();
  DCHECK_LT(startFlowId, flowCount);
  for (size_t id = startFlowId; id < flowCount; ++id) {
    if (RxFlow* const flow = (*flows)[id].get();
        flow != nullptr && flow->hasPendingAck()) {
      return flow;
    }
  }
  for (size_t id = 0; id < startFlowId; ++id) {
    if (RxFlow* const flow = (*flows)[id].get();
        flow != nullptr && flow->hasPendingAck()) {
      return flow;
    }
  }
  return nullptr;
}

std::unique_ptr<struct EgressPacket> RxFlowTable::nextAckToSend() {
  const uint32_t flowCount = size();
  for (uint32_t attempt = 0; attempt < flowCount; ++attempt) {
    RxFlow* const readyFlow = findReadyFlowFrom(nextFlowIdToAckOn_);
    if (readyFlow == nullptr) {
      return nullptr;
    }
    nextFlowIdToAckOn_ =
        static_cast<uint16_t>((readyFlow->getFlowId() + 1) % flowCount);
    if (auto pkt = readyFlow->getNextAckToSend(); pkt && pkt->packet) {
      return pkt;
    }
  }
  return nullptr;
}

uint32_t RxFlowTable::allocatedCountForTest() const {
  auto flows = flows_.rlock();
  return static_cast<uint32_t>(std::count_if(
      flows->begin(), flows->end(), [](const std::unique_ptr<RxFlow>& flow) {
        return flow != nullptr;
      }));
}

} // namespace libsoftmetaroce
