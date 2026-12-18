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

namespace libsoftmetaroce {

void RxFlowTable::reserve(uint32_t rxFlowCount) {
  flows_.reserve(rxFlowCount);
}

void RxFlowTable::setup(const std::vector<uint16_t>& initialAckSocketIds) {
  CHECK(flows_.empty()) << "RxFlowTable::setup() must run at most once";
  const auto rxFlowCount = static_cast<uint32_t>(initialAckSocketIds.size());
  flows_.reserve(rxFlowCount);
  for (uint32_t flowId = 0; flowId < rxFlowCount; ++flowId) {
    flows_.emplace_back(
        qp_,
        static_cast<uint16_t>(flowId),
        initialAckSocketIds[flowId],
        qp_.portPairIdxForFlow(flowId));
  }
}

RxFlow* FOLLY_NULLABLE RxFlowTable::find(uint16_t flowId) {
  if (flowId >= flows_.size()) {
    return nullptr;
  }
  return &flows_[flowId];
}

std::optional<RxFlowTable::AckRoute> RxFlowTable::rnrCancelRoute() const {
  if (flows_.empty()) {
    return std::nullopt;
  }
  const uint16_t flowId = nextFlowIdToAckOn_;
  const RxFlow& flow = flows_[flowId];
  return AckRoute{
      .flowId = flowId,
      .socketId = flow.getSocketId(),
      .remoteAddr = flow.getRemoteAddr(),
  };
}

RxFlow* FOLLY_NULLABLE RxFlowTable::findReadyFlowFrom(uint16_t startFlowId) {
  const size_t flowCount = flows_.size();
  DCHECK_LT(startFlowId, flowCount);
  for (size_t id = startFlowId; id < flowCount; ++id) {
    if (flows_[id].hasPendingAck()) {
      return &flows_[id];
    }
  }
  for (size_t id = 0; id < startFlowId; ++id) {
    if (flows_[id].hasPendingAck()) {
      return &flows_[id];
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

} // namespace libsoftmetaroce
