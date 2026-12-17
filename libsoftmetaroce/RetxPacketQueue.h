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

#include <glog/logging.h>
#include <libsoftmetaroce/RingDeque.h>
#include <libsoftmetaroce/WrappingCompare.h>
#include <libsoftmetaroce/codec/Packet.h>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>

namespace libsoftmetaroce {

// Queue of DataPacket retransmissions ordered by wrapping FSN (before(a, b)),
// holding at most one packet per FSN within a half-ring span (< 0x8000).
// Empty instances occupy 16 bytes inline and allocate no heap storage.
class RetxPacketQueue {
 public:
  [[nodiscard]] bool empty() const noexcept {
    return ring_.empty();
  }

  [[nodiscard]] size_t size() const noexcept {
    return ring_.size();
  }

  void clear() noexcept {
    ring_.clear();
  }

  [[nodiscard]] std::unique_ptr<DataPacket> popFront() noexcept {
    if (ring_.empty()) {
      return nullptr;
    }
    auto packet = std::move(ring_.front());
    ring_.pop_front();
    return packet;
  }

  [[nodiscard]] bool contains(uint16_t fsn) const noexcept {
    if (ring_.empty()) {
      return false;
    }
    const uint16_t frontFsn = packetFsn(ring_.front());
    const uint16_t span =
        static_cast<uint16_t>(packetFsn(ring_.back()) - frontFsn);
    const uint16_t offset = static_cast<uint16_t>(fsn - frontFsn);
    if (offset > span) {
      return false;
    }
    const auto it = lowerBound(frontFsn, offset);
    return it != ring_.end() && packetFsn(*it) == fsn;
  }

  // Inserts `packet` in FSN order, or keeps the existing entry and returns
  // false if that FSN is already queued.
  [[nodiscard]] bool insert(std::unique_ptr<DataPacket> packet) {
    CHECK_NOTNULL(packet.get());
    const uint16_t fsn = packetFsn(packet);
    if (ring_.empty()) {
      ring_.emplace_back(std::move(packet));
      return true;
    }

    const uint16_t frontFsn = packetFsn(ring_.front());
    const uint16_t backFsn = packetFsn(ring_.back());
    const uint16_t newSpan = before(fsn, frontFsn)
        ? static_cast<uint16_t>(backFsn - fsn)
        : static_cast<uint16_t>(fsn - frontFsn);
    CHECK_LT(newSpan, 0x8000u);

    if (before(backFsn, fsn)) {
      ring_.emplace_back(std::move(packet));
      return true;
    }

    const size_t pos = before(fsn, frontFsn)
        ? 0
        : static_cast<size_t>(
              lowerBound(frontFsn, static_cast<uint16_t>(fsn - frontFsn)) -
              std::as_const(ring_).begin());
    if (packetFsn(ring_[pos]) == fsn) {
      return false;
    }

    ring_.emplace_back(nullptr);
    for (size_t i = ring_.size() - 1; i > pos; --i) {
      ring_[i] = std::move(ring_[i - 1]);
    }
    ring_[pos] = std::move(packet);
    return true;
  }

 private:
  [[nodiscard]] static uint16_t packetFsn(
      const std::unique_ptr<DataPacket>& packet) noexcept {
    return packet->getDataHeader().getFsn();
  }

  // With span < 0x8000, frontFsn-relative uint16_t offsets order the queue
  // strictly across 65535-to-0 wraparound.
  [[nodiscard]] RingDeque<std::unique_ptr<DataPacket>>::const_iterator
  lowerBound(uint16_t frontFsn, uint16_t offset) const noexcept {
    return std::lower_bound(
        ring_.begin(),
        ring_.end(),
        offset,
        [frontFsn](
            const std::unique_ptr<DataPacket>& elem, uint16_t targetOffset) {
          return static_cast<uint16_t>(packetFsn(elem) - frontFsn) <
              targetOffset;
        });
  }

  RingDeque<std::unique_ptr<DataPacket>> ring_;
};

static_assert(
    sizeof(RetxPacketQueue) == sizeof(RingDeque<std::unique_ptr<DataPacket>>));

} // namespace libsoftmetaroce
