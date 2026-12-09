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

#include <libsoftmetaroce/Constants.h>
#include <algorithm>
#include <cstdint>

namespace libsoftmetaroce {

struct RttEstimate {
  static constexpr uint16_t kDefaultInverseLog2Alpha = 4;
  static constexpr uint16_t kDefaultInverseLog2Beta = 4;
  static constexpr uint32_t kInitialEstRttNs = 200'000;

  uint32_t estRttNs{kInitialEstRttNs};
  uint32_t mdevRttNs{kInitialMdevRttNs};
  uint32_t latestRttSampleNs{0};
  bool sampled{false};

  void update(uint32_t rttNs) noexcept {
    latestRttSampleNs = rttNs;
    // RFC 6298 section 2.2: seed srtt and mdev from the first RTT sample.
    if (!sampled) {
      sampled = true;
      estRttNs = rttNs;
      mdevRttNs = rttNs / 2;
      return;
    }
    const uint32_t absoluteError =
        rttNs >= estRttNs ? rttNs - estRttNs : estRttNs - rttNs;
    const auto diff = static_cast<int64_t>(rttNs) - estRttNs;
    estRttNs += diff >> kDefaultInverseLog2Alpha;
    mdevRttNs -= mdevRttNs >> kDefaultInverseLog2Beta;
    mdevRttNs += absoluteError >> kDefaultInverseLog2Beta;
  }

  [[nodiscard]] uint64_t baseRtoNs(uint32_t rhoNs) const noexcept {
    return std::max(
        uint64_t{estRttNs} + (uint64_t{mdevRttNs} << 2) + rhoNs,
        uint64_t{latestRttSampleNs});
  }
};

} // namespace libsoftmetaroce
