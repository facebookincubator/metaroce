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

void RxFlowTable::setup(Qp& qp, const std::vector<uint16_t>& ackSocketIds) {
  CHECK(flows_.empty()) << "RxFlowTable::setup() must run at most once";
  const auto rxFlowCount = static_cast<uint32_t>(ackSocketIds.size());
  flows_.reserve(rxFlowCount);
  for (uint32_t flowId = 0; flowId < rxFlowCount; ++flowId) {
    flows_.emplace_back(
        qp,
        static_cast<uint16_t>(flowId),
        ackSocketIds[flowId],
        qp.portPairIdxForFlow(flowId));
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

std::unique_ptr<struct EgressPacket> RxFlowTable::nextAckToSend() {
  for (size_t i = 0; i < flows_.size(); ++i) {
    auto egressPacket = flows_[nextFlowIdToAckOn_].getNextAckToSend();
    nextFlowIdToAckOn_ =
        static_cast<uint16_t>((nextFlowIdToAckOn_ + 1) % flows_.size());
    if (egressPacket && egressPacket->packet) {
      return egressPacket;
    }
  }
  return nullptr;
}

} // namespace libsoftmetaroce
