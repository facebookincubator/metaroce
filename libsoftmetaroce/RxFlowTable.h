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
#include <folly/Synchronized.h>
#include <libsoftmetaroce/RxFlow.h>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace libsoftmetaroce {

struct EgressPacket;
class Qp;

// Lazy receive-flow table for one Qp, constructing each RxFlow on first access.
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
  void setup(std::vector<uint16_t> initialAckSocketIds);

  [[nodiscard]] bool empty() const noexcept {
    return initialAckSocketIds_.empty();
  }

  [[nodiscard]] uint32_t size() const noexcept {
    return static_cast<uint32_t>(initialAckSocketIds_.size());
  }

  // Returns nullptr when flowId >= size(), creating the flow on first access.
  // Returned pointers remain valid until this table is destroyed.
  [[nodiscard]] RxFlow* FOLLY_NULLABLE getOrCreate(uint16_t flowId);

  // The caller must own the QP's ACK-egress turn. Returns no route when
  // there are no configured receive flows or no usable local port.
  [[nodiscard]] std::optional<AckRoute> rnrCancelRoute() const;
  [[nodiscard]] std::unique_ptr<struct EgressPacket> nextAckToSend();

  [[nodiscard]] uint32_t allocatedCountForTest() const;

 private:
  [[nodiscard]] RxFlow* FOLLY_NULLABLE
  findReadyFlowFrom(uint16_t startFlowId) const;

  // Injected dependencies.
  Qp& qp_;

  // Runtime state.
  // Populated once in setup().
  std::vector<uint16_t> initialAckSocketIds_;
  // Leaf r/w lock; released before RxFlow::getNextAckToSend().
  folly::Synchronized<std::vector<std::unique_ptr<RxFlow>>> flows_;
  // Owned by the Qp's ACK-egress turn.
  uint16_t nextFlowIdToAckOn_{0};
};

} // namespace libsoftmetaroce
