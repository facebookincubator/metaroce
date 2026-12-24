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

#include <atomic>
#include <cstdint>
#include <optional>

namespace libsoftmetaroce {

struct LocalPortReadiness {
  uint16_t mask{0};
  bool authoritative{false};

  [[nodiscard]] bool isKnownDown(std::optional<uint8_t> bit) const noexcept {
    return authoritative && bit.has_value() &&
        (mask & (uint16_t{1} << *bit)) == 0;
  }
};

class LocalActivePortSet {
 public:
  LocalActivePortSet() = default;
  explicit LocalActivePortSet(uint16_t knownMask) noexcept
      : encoded_(kAuthoritativeBit | knownMask) {}

  void setAdvisoryMask(uint16_t mask) noexcept {
    encoded_.store(mask, std::memory_order_relaxed);
  }

  // Returns true on the first live report with a ready port, or when a live
  // report says an inactive port came up. Live zero holds all mapped ports.
  bool set(uint16_t mask) noexcept {
    const uint32_t prev =
        encoded_.exchange(kAuthoritativeBit | mask, std::memory_order_relaxed);
    const bool wasAuthoritative = (prev & kAuthoritativeBit) != 0;
    const uint16_t prevMask = static_cast<uint16_t>(prev);
    return mask != 0 && (!wasAuthoritative || (mask & ~prevMask) != 0);
  }

  [[nodiscard]] LocalPortReadiness snapshot() const noexcept {
    const uint32_t raw = encoded_.load(std::memory_order_relaxed);
    return {static_cast<uint16_t>(raw), (raw & kAuthoritativeBit) != 0};
  }

  [[nodiscard]] std::optional<uint16_t> knownMask() const noexcept {
    const auto report = snapshot();
    return report.authoritative ? std::optional{report.mask} : std::nullopt;
  }

  // The wire does not distinguish unknown from all-down.
  [[nodiscard]] uint16_t wireMask() const noexcept {
    return snapshot().mask;
  }

 private:
  static constexpr uint32_t kAuthoritativeBit = uint32_t{1} << 16;
  std::atomic<uint32_t> encoded_{0};
};

} // namespace libsoftmetaroce
