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

#include <infiniband/verbs.h>
#ifdef RDMA_GEN_OSS
#include "rdma_gen/transport/IRdmaVerbs.h"
#else
#include "neteng/ai/common/IRdmaVerbs.h"
#endif

namespace facebook::neteng::ai::rdma_unit_shim {

// Returns the verbs instance for the test device.
IRdmaVerbs& verbs();

// Installs the context ops for CQ notification and SRQ receive posting.
void installOptionalOps(ibv_context_ops& ops);

} // namespace facebook::neteng::ai::rdma_unit_shim
