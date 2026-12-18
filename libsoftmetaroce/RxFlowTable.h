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

#include <folly/CppAttributes.h>
#include <folly/IPAddress.h>
#include <libsoftmetaroce/RxFlow.h>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace libsoftmetaroce {

struct EgressPacket;
class Qp;

// Receive-flow table for one Qp, owning the per-flow RxFlow instances and the
// round-robin cursor for outbound ACKs and RNR-Cancels.
class RxFlowTable {
 public:
  struct AckRoute {
    uint16_t flowId{0};
    uint16_t socketId{0};
    folly::IPAddress remoteAddr;
  };

  explicit RxFlowTable(Qp& qp) noexcept : qp_(qp) {}
  RxFlowTable(const RxFlowTable&) = delete;
  RxFlowTable& operator=(const RxFlowTable&) = delete;
  RxFlowTable(RxFlowTable&&) = delete;
  RxFlowTable& operator=(RxFlowTable&&) = delete;
  ~RxFlowTable() = default;

  void reserve(uint32_t rxFlowCount);
  void setup(const std::vector<uint16_t>& initialAckSocketIds);

  [[nodiscard]] bool empty() const noexcept {
    return flows_.empty();
  }

  [[nodiscard]] uint32_t size() const noexcept {
    return static_cast<uint32_t>(flows_.size());
  }

  // Returns nullptr when flowId >= size().
  [[nodiscard]] RxFlow* FOLLY_NULLABLE find(uint16_t flowId);

  // Caller must own the Qp's ACK-egress turn; rnrCancelRoute returns
  // std::nullopt when size() == 0.
  [[nodiscard]] std::optional<AckRoute> rnrCancelRoute() const;
  [[nodiscard]] std::unique_ptr<struct EgressPacket> nextAckToSend();

 private:
  [[nodiscard]] RxFlow* FOLLY_NULLABLE findReadyFlowFrom(uint16_t startFlowId);

  Qp& qp_;
  std::vector<RxFlow> flows_;
  uint16_t nextFlowIdToAckOn_{0};
};

} // namespace libsoftmetaroce
