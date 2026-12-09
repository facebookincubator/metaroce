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

#include <libsoftmetaroce/RcnRateHint.h>

#include <cstdint>

DEFINE_uint32(
    libsoftmetaroce_nic_rate_gbps,
    100,
    "NIC rate for RCN rate hints, from 0 through 32,000 Gbps.");
static bool validateNicRateGbps(const char*, uint32_t nicRateGbps) {
  return nicRateGbps <= 32'000;
}
DEFINE_validator(libsoftmetaroce_nic_rate_gbps, &validateNicRateGbps);

DEFINE_uint32(
    libsoftmetaroce_rcn_pacing_multiplier,
    2,
    "Per-QP RCN pacing multiplier: the send pacer also caps the rate at "
    "multiplier times the latest RCN hint; 0 disables the RCN term.");
