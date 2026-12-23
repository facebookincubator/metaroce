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

#include "ibv_shim.h"

#include <libsoftmetaroce/MetaRoceVerbs.h>

namespace {

libsoftmetaroce::MetaRoceVerbs& lsmrVerbs() {
  // The verbs instance lives for the whole test run, including threads still
  // using it on process exit.
  static auto* verbs = new libsoftmetaroce::MetaRoceVerbs();
  return *verbs;
}

int postSrqRecv(ibv_srq* srq, ibv_recv_wr* wr, ibv_recv_wr** bad) {
  return lsmrVerbs().ibv_post_srq_recv(srq, wr, bad);
}

int reqNotifyCq(ibv_cq* cq, int solicitedOnly) {
  return lsmrVerbs().ibv_req_notify_cq(cq, solicitedOnly);
}

} // namespace

namespace facebook::neteng::ai::rdma_unit_shim {

IRdmaVerbs& verbs() {
  return lsmrVerbs();
}

void installOptionalOps(ibv_context_ops& ops) {
  ops.post_srq_recv = postSrqRecv;
  ops.req_notify_cq = reqNotifyCq;
}

} // namespace facebook::neteng::ai::rdma_unit_shim

extern "C" {

// ibv_reg_mr can expand to either symbol depending on the access flags.
ibv_mr* __wrap_ibv_reg_mr_iova2(
    ibv_pd* pd,
    void* addr,
    size_t length,
    uint64_t /*iova*/,
    unsigned access) {
  return lsmrVerbs().ibv_reg_mr_internal(
      pd, addr, length, static_cast<int>(access));
}

ibv_mr* __wrap_ibv_reg_mr_iova(
    ibv_pd* pd,
    void* addr,
    size_t length,
    uint64_t /*iova*/,
    int access) {
  return lsmrVerbs().ibv_reg_mr_internal(pd, addr, length, access);
}

int __wrap_ibv_get_cq_event(
    ibv_comp_channel* channel,
    ibv_cq** cq,
    void** cqContext) {
  return lsmrVerbs().ibv_get_cq_event(channel, cq, cqContext);
}

void __wrap_ibv_ack_cq_events(ibv_cq* cq, unsigned int nevents) {
  lsmrVerbs().ibv_ack_cq_events(cq, nevents);
}

ibv_srq* __wrap_ibv_create_srq(ibv_pd* pd, ibv_srq_init_attr* attr) {
  return lsmrVerbs().ibv_create_srq(pd, attr);
}

int __wrap_ibv_modify_srq(ibv_srq* srq, ibv_srq_attr* attr, int mask) {
  return lsmrVerbs().ibv_modify_srq(srq, attr, mask);
}

int __wrap_ibv_query_srq(ibv_srq* srq, ibv_srq_attr* attr) {
  return lsmrVerbs().ibv_query_srq(srq, attr);
}

int __wrap_ibv_destroy_srq(ibv_srq* srq) {
  return lsmrVerbs().ibv_destroy_srq(srq);
}

int __wrap_ibv_get_async_event(ibv_context* context, ibv_async_event* event) {
  return lsmrVerbs().ibv_get_async_event(context, event);
}

void __wrap_ibv_ack_async_event(ibv_async_event* event) {
  lsmrVerbs().ibv_ack_async_event(event);
}

} // extern "C"
