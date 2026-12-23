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

#include <sys/mman.h>

using facebook::neteng::ai::rdma_unit_shim::installOptionalOps;
using facebook::neteng::ai::rdma_unit_shim::verbs;

extern "C" {

void* __real_mmap(
    void* addr,
    size_t length,
    int prot,
    int flags,
    int fd,
    off_t offset);

// The emulated device accesses these buffers on the CPU.
void* __wrap_mmap(
    void* addr,
    size_t length,
    int prot,
    int flags,
    int fd,
    off_t offset) {
  return __real_mmap(addr, length, prot, flags & ~MAP_LOCKED, fd, offset);
}

// Inline datapath verbs dispatch through these context ops rather than a
// libibverbs symbol that the linker can wrap.
static int postSend(ibv_qp* qp, ibv_send_wr* wr, ibv_send_wr** bad) {
  return verbs().ibv_post_send(qp, wr, bad);
}

static int postRecv(ibv_qp* qp, ibv_recv_wr* wr, ibv_recv_wr** bad) {
  return verbs().ibv_post_recv(qp, wr, bad);
}

static int pollCq(ibv_cq* cq, int numEntries, ibv_wc* wc) {
  return verbs().ibv_poll_cq(cq, numEntries, wc);
}

ibv_device** __wrap_ibv_get_device_list(int* numDevices) {
  int deviceCount = 0;
  ibv_device** list = verbs().ibv_get_device_list(&deviceCount);
  if (numDevices != nullptr) {
    *numDevices = deviceCount;
  }
  return list;
}

void __wrap_ibv_free_device_list(ibv_device** list) {
  verbs().ibv_free_device_list(list);
}

ibv_context* __wrap_ibv_open_device(ibv_device* device) {
  auto* context = verbs().ibv_open_device(device);
  if (context != nullptr) {
    context->ops.post_send = postSend;
    context->ops.post_recv = postRecv;
    context->ops.poll_cq = pollCq;
    installOptionalOps(context->ops);
    // Select the wrappable legacy ibv_query_port path instead of the extended
    // context operation.
    context->abi_compat = nullptr;
  }
  return context;
}

int __wrap_ibv_close_device(ibv_context* context) {
  return verbs().ibv_close_device(context);
}

int __wrap_ibv_query_device(ibv_context* context, ibv_device_attr* attr) {
  return verbs().ibv_query_device(context, attr);
}

int __wrap_ibv_query_port(
    ibv_context* context,
    uint8_t port,
    ibv_port_attr* attr) {
  return verbs().ibv_query_port(context, port, attr);
}

int __wrap_ibv_query_gid(
    ibv_context* context,
    uint8_t port,
    int index,
    ibv_gid* gid) {
  return verbs().ibv_query_gid(context, port, index, gid);
}

ibv_pd* __wrap_ibv_alloc_pd(ibv_context* context) {
  auto* pd = verbs().ibv_alloc_pd(context);
  if (pd != nullptr) {
    pd->context = context;
  }
  return pd;
}

int __wrap_ibv_dealloc_pd(ibv_pd* pd) {
  return verbs().ibv_dealloc_pd(pd);
}

ibv_mr* __wrap_ibv_reg_mr(ibv_pd* pd, void* addr, size_t length, int access) {
  return verbs().ibv_reg_mr_internal(pd, addr, length, access);
}

int __wrap_ibv_dereg_mr(ibv_mr* mr) {
  return verbs().ibv_dereg_mr(mr);
}

ibv_comp_channel* __wrap_ibv_create_comp_channel(ibv_context* context) {
  return verbs().ibv_create_comp_channel(context);
}

int __wrap_ibv_destroy_comp_channel(ibv_comp_channel* channel) {
  return verbs().ibv_destroy_comp_channel(channel);
}

ibv_cq* __wrap_ibv_create_cq(
    ibv_context* context,
    int cqe,
    void* cqContext,
    ibv_comp_channel* channel,
    int compVector) {
  auto* cq =
      verbs().ibv_create_cq(context, cqe, cqContext, channel, compVector);
  if (cq != nullptr) {
    cq->context = context;
  }
  return cq;
}

int __wrap_ibv_destroy_cq(ibv_cq* cq) {
  return verbs().ibv_destroy_cq(cq);
}

ibv_qp* __wrap_ibv_create_qp(ibv_pd* pd, ibv_qp_init_attr* attr) {
  auto* qp = verbs().ibv_create_qp(pd, attr);
  if (qp != nullptr) {
    qp->context = pd->context;
  }
  return qp;
}

int __wrap_ibv_destroy_qp(ibv_qp* qp) {
  return verbs().ibv_destroy_qp(qp);
}

int __wrap_ibv_modify_qp(ibv_qp* qp, ibv_qp_attr* attr, int mask) {
  return verbs().ibv_modify_qp(qp, attr, mask);
}

int __wrap_ibv_query_qp(
    ibv_qp* qp,
    ibv_qp_attr* attr,
    int mask,
    ibv_qp_init_attr* initAttr) {
  return verbs().ibv_query_qp(qp, attr, mask, initAttr);
}

} // extern "C"
