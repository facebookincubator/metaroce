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

#include <fmt/format.h>
#include <folly/IPAddressV6.h>
#include <folly/init/Init.h>
#include <folly/memory/MallctlHelper.h>
#include <gflags/gflags.h>
#include <glog/logging.h>

#include <libsoftmetaroce/DatagramSocket.h>
#include <libsoftmetaroce/MetaRoceVerbs.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/RxFlow.h>
#include <libsoftmetaroce/TxFlow.h>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <vector>

DEFINE_uint32(qps, 1000, "Queue pairs to bring up to RTS and hold live");
DEFINE_uint32(
    ports,
    8,
    "Port pairs per queue pair (up to kMaxPorts; mirrors multiport NICs)");
DEFINE_uint32(
    active_rx_flows,
    0,
    "Receive flows to touch per QP after bring-up (0 measures idle QPs)");

using libsoftmetaroce::DatagramSocket;
using libsoftmetaroce::DatagramSocketWithModifier;
using libsoftmetaroce::MetaRoceVerbs;

namespace {

class NullDatagramSocket final : public DatagramSocket {
 public:
  void resumeRead(ReadHandler*) override {}
  void pauseRead() override {}
  ssize_t write(const folly::SocketAddress&, std::unique_ptr<folly::IOBuf>)
      override {
    return 0;
  }
  void bind(const folly::SocketAddress&) override {}
  void close() override {}
};

DatagramSocketWithModifier nullSocketMaker(folly::EventBase*) {
  return {std::make_unique<NullDatagramSocket>(), nullptr};
}

constexpr int kCqEntries = 1024;
constexpr uint32_t kMaxSendWr = 64;
constexpr uint32_t kMaxRecvWr = 64;
constexpr uint32_t kRemoteQpNumBase = 100;

std::optional<uint64_t> readProcStatusKb(const std::string& field) {
  std::ifstream in("/proc/self/status");
  if (!in.is_open()) {
    return std::nullopt;
  }
  std::string line;
  const std::string prefix = field + ":";
  while (std::getline(in, line)) {
    if (line.rfind(prefix, 0) == 0) {
      try {
        return std::stoull(line.substr(prefix.size()));
      } catch (...) {
        return std::nullopt;
      }
    }
  }
  return std::nullopt;
}

std::optional<uint64_t> readJemallocAllocatedBytes() {
  if (!folly::usingJEMalloc()) {
    return std::nullopt;
  }
  try {
    uint64_t epoch = 1;
    folly::mallctlReadWrite("epoch", &epoch, epoch);
    size_t allocated = 0;
    folly::mallctlRead("stats.allocated", &allocated);
    return static_cast<uint64_t>(allocated);
  } catch (...) {
    return std::nullopt;
  }
}

std::vector<ibv_gid_entry> makeGidTable(uint32_t portCount) {
  std::vector<ibv_gid_entry> table;
  table.reserve(portCount);
  for (uint32_t p = 0; p < portCount; ++p) {
    ibv_gid_entry entry{};
    const folly::IPAddressV6 addr(fmt::format("fc00::1:{}", p + 1));
    std::memcpy(entry.gid.raw, addr.bytes(), sizeof(entry.gid.raw));
    entry.gid_type = IBV_GID_TYPE_ROCE_V2;
    entry.gid_index = p;
    entry.port_num = 1;
    entry.ndev_ifindex = p + 1;
    table.push_back(entry);
  }
  return table;
}

struct MemorySnapshot {
  std::optional<uint64_t> rssBytes;
  std::optional<uint64_t> jemallocBytes;
};

MemorySnapshot takeSnapshot() {
  const auto rssKb = readProcStatusKb("VmRSS");
  return MemorySnapshot{
      .rssBytes = rssKb ? std::optional<uint64_t>(*rssKb * 1024) : std::nullopt,
      .jemallocBytes = readJemallocAllocatedBytes(),
  };
}

std::string formatDelta(
    const std::string& label,
    const std::optional<uint64_t>& before,
    const std::optional<uint64_t>& after,
    uint32_t qps) {
  if (!before || !after) {
    return fmt::format("{}=unavailable", label);
  }
  const int64_t delta =
      static_cast<int64_t>(*after) - static_cast<int64_t>(*before);
  return fmt::format(
      "{}_MiB={:.2f} ({:.0f} B/QP)",
      label,
      delta / (1024.0 * 1024.0),
      static_cast<double>(delta) / qps);
}

} // namespace

int main(int argc, char** argv) {
  const folly::Init init(&argc, &argv);
  CHECK_GT(FLAGS_qps, 0u);
  CHECK_GT(FLAGS_ports, 0u);
  CHECK_LE(FLAGS_ports, libsoftmetaroce::kMaxPorts);

  // Silence per-QP INFO logs during bring-up so timing reflects allocation
  // cost.
  FLAGS_minloglevel = google::GLOG_WARNING;

  auto verbs = std::make_unique<MetaRoceVerbs>(libsoftmetaroce::VerbsRuntime{
      .gidTable = makeGidTable(FLAGS_ports),
      .socketMaker = nullSocketMaker,
      .receiveLoops = libsoftmetaroce::ReceiveLoops::OMIT,
  });

  int numDevices = 0;
  struct ibv_device** deviceList = verbs->ibv_get_device_list(&numDevices);
  CHECK_GT(numDevices, 0);
  struct ibv_context* context = verbs->ibv_open_device(deviceList[0]);
  verbs->ibv_free_device_list(deviceList);
  CHECK(context != nullptr);

  struct ibv_cq* cq =
      verbs->ibv_create_cq(context, kCqEntries, nullptr, nullptr, 0);
  CHECK(cq != nullptr);
  struct ibv_pd* pd = verbs->ibv_alloc_pd(context);
  CHECK(pd != nullptr);

  std::vector<struct ibv_qp*> qps;
  qps.reserve(FLAGS_qps);

  auto bringUpOne = [&](uint32_t idx) -> struct ibv_qp* {
    ibv_qp_init_attr initAttr{};
    initAttr.send_cq = cq;
    initAttr.recv_cq = cq;
    initAttr.qp_type = IBV_QPT_RC;
    initAttr.cap.max_send_wr = kMaxSendWr;
    initAttr.cap.max_recv_wr = kMaxRecvWr;
    initAttr.cap.max_send_sge = 1;
    initAttr.cap.max_recv_sge = 1;
    struct ibv_qp* qp = verbs->ibv_create_qp(pd, &initAttr);
    CHECK(qp != nullptr);

    ibv_qp_attr attr{};
    attr.dest_qp_num = kRemoteQpNumBase + idx;
    attr.path_mtu = IBV_MTU_4096;
    attr.qp_state = IBV_QPS_INIT;
    for (uint32_t p = 0; p < FLAGS_ports; ++p) {
      const folly::IPAddressV6 peer(fmt::format("fc00::2:{}", p + 1));
      std::memcpy(
          attr.ah_attr.grh.dgid.raw,
          peer.bytes(),
          sizeof(attr.ah_attr.grh.dgid.raw));
      attr.ah_attr.grh.sgid_index = static_cast<uint8_t>(p);
      const int mask = p == 0
          ? (IBV_QP_DEST_QPN | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_STATE)
          : IBV_QP_AV;
      CHECK_EQ(verbs->ibv_modify_qp(qp, &attr, mask), 0);
    }
    attr.qp_state = IBV_QPS_RTR;
    CHECK_EQ(verbs->ibv_modify_qp(qp, &attr, IBV_QP_STATE), 0);
    attr.qp_state = IBV_QPS_RTS;
    CHECK_EQ(verbs->ibv_modify_qp(qp, &attr, IBV_QP_STATE), 0);
    if (FLAGS_active_rx_flows > 0) {
      auto* const liveQp = CHECK_NOTNULL(verbs->getQpByNum(qp->qp_num));
      const uint32_t toTouch =
          std::min(FLAGS_active_rx_flows, liveQp->getNumRxFlows());
      for (uint32_t flowId = 0; flowId < toTouch; ++flowId) {
        CHECK_NOTNULL(liveQp->getRxFlowById(static_cast<uint16_t>(flowId)));
      }
    }
    return qp;
  };

  // Warm up one QP so one-time process and verbs setup stays outside the delta.
  struct ibv_qp* warmup = bringUpOne(0);
  const auto* warmupQp = CHECK_NOTNULL(verbs->getQpByNum(warmup->qp_num));
  const uint32_t actualTxFlows = warmupQp->getNumTxFlows();
  const uint32_t actualRxFlows = warmupQp->getNumRxFlows();
  CHECK_EQ(verbs->ibv_destroy_qp(warmup), 0);

  const MemorySnapshot before = takeSnapshot();
  const auto t0 = std::chrono::steady_clock::now();
  for (uint32_t i = 0; i < FLAGS_qps; ++i) {
    qps.push_back(bringUpOne(i + 1));
  }
  const auto t1 = std::chrono::steady_clock::now();
  const MemorySnapshot after = takeSnapshot();

  const auto t2 = std::chrono::steady_clock::now();
  for (struct ibv_qp* qp : qps) {
    CHECK_EQ(verbs->ibv_destroy_qp(qp), 0);
  }
  const auto t3 = std::chrono::steady_clock::now();

  CHECK_EQ(verbs->ibv_dealloc_pd(pd), 0);
  CHECK_EQ(verbs->ibv_destroy_cq(cq), 0);
  CHECK_EQ(verbs->ibv_close_device(context), 0);

  const double bringUpMs =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double teardownMs =
      std::chrono::duration<double, std::milli>(t3 - t2).count();

  fmt::print(
      "sizeof(Qp)={} sizeof(TxFlow)={} sizeof(RxFlow)={}\n",
      sizeof(libsoftmetaroce::Qp),
      sizeof(libsoftmetaroce::TxFlow),
      sizeof(libsoftmetaroce::RxFlow));
  fmt::print(
      "qps={} ports={} txflows={} rxflows={} active_rx_flows={} "
      "single_owner_tx={} "
      "cq_entries={} send_wr={} recv_wr={} bringup_ms={:.1f} teardown_ms={:.1f}\n",
      FLAGS_qps,
      FLAGS_ports,
      actualTxFlows,
      actualRxFlows,
      std::min(FLAGS_active_rx_flows, actualRxFlows),
      FLAGS_libsoftmetaroce_single_owner_tx ? "true" : "false",
      kCqEntries,
      kMaxSendWr,
      kMaxRecvWr,
      bringUpMs,
      teardownMs);
  fmt::print(
      "{} {}\n",
      formatDelta("rss_delta", before.rssBytes, after.rssBytes, FLAGS_qps),
      formatDelta(
          "jemalloc_delta",
          before.jemallocBytes,
          after.jemallocBytes,
          FLAGS_qps));
  return 0;
}
