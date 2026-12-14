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
#include <folly/portability/GMock.h>
#include <gflags/gflags.h>
#include <glog/logging.h>

#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/MetaRoceVerbs.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/TxFlow.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <ctime>
#include <memory>
#include <set>
#include <utility>
#include <vector>

DEFINE_uint32(qps, 24, "Queue pairs to bring up on IPv6 loopback in sequence");
DEFINE_bool(
    mock_sockets,
    false,
    "Use mock UDP sockets, which never call bind(2)");
DEFINE_bool(
    prestart_receiver,
    false,
    "Start the receive loops on IPv4 loopback before measuring IPv6 setup");
DEFINE_bool(
    time_receive_setup_separately,
    false,
    "Time IPv6 receive setup before bringing up the first queue pair");
DEFINE_bool(each, false, "Also print both transitions for every queue pair");

using libsoftmetaroce::MetaRoceVerbs;
using libsoftmetaroce::Modifier;
using ::testing::NiceMock;

namespace {

constexpr int kCqEntries = 10;
constexpr uint32_t kRemoteQpNum = 10;

const folly::IPAddressV6 kMeasuredAddress("::1");

enum Step { kCreate, kInit, kRtr, kRts, kSteps };
constexpr const char* kStepNames[kSteps] = {
    "create",
    "RESET->INIT",
    "INIT->RTR",
    "RTR->RTS"};

struct Sample {
  double wallUs;
  double cpuUs;
};

double threadCpuUs() {
  struct timespec ts{};
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
  return ts.tv_sec * 1e6 + ts.tv_nsec / 1e3;
}

template <typename F>
Sample timed(F&& step) {
  const auto wall0 = std::chrono::steady_clock::now();
  const double cpu0 = threadCpuUs();
  step();
  const double cpuUs = threadCpuUs() - cpu0;
  const std::chrono::duration<double, std::micro> wall =
      std::chrono::steady_clock::now() - wall0;
  return {wall.count(), cpuUs};
}

std::pair<std::unique_ptr<folly::AsyncUDPSocket>, std::unique_ptr<Modifier>>
mockUDPSocketMaker(folly::EventBase* evb) {
  return std::make_pair(
      std::make_unique<NiceMock<libsoftmetaroce::MockUDPSocket>>(evb), nullptr);
}

ibv_gid_entry udpGid(const folly::IPAddressV6& address) {
  ibv_gid_entry entry{};
  std::memcpy(entry.gid.raw, address.bytes(), sizeof(entry.gid.raw));
  entry.gid_type = libsoftmetaroce::kGidTypeMetaRoceUdp;
  return entry;
}

std::unique_ptr<MetaRoceVerbs> makeVerbs() {
  libsoftmetaroce::VerbsRuntime runtime{
      .gidTable = std::vector{udpGid(kMeasuredAddress)}};
  if (FLAGS_mock_sockets) {
    runtime.socketMaker =
        libsoftmetaroce::wrapUdpSocketMaker(mockUDPSocketMaker);
  } else {
    runtime.socketMaker = libsoftmetaroce::defaultUdpDatagramSocketMaker();
  }
  return std::make_unique<MetaRoceVerbs>(std::move(runtime));
}

struct Device {
  explicit Device(MetaRoceVerbs& verbs) : verbs(verbs) {
    int numDevices = 0;
    struct ibv_device** deviceList = verbs.ibv_get_device_list(&numDevices);
    CHECK_GT(numDevices, 0);
    context = verbs.ibv_open_device(deviceList[0]);
    verbs.ibv_free_device_list(deviceList);
    CHECK(context != nullptr);
    cq = verbs.ibv_create_cq(context, kCqEntries, nullptr, nullptr, 0);
    CHECK(cq != nullptr) << "create_cq failed, errno " << errno;
    pd = verbs.ibv_alloc_pd(context);
    CHECK(pd != nullptr) << "alloc_pd failed, errno " << errno;
  }

  ~Device() {
    for (struct ibv_qp* qp : qps) {
      CHECK_EQ(verbs.ibv_destroy_qp(qp), 0);
    }
    CHECK_EQ(verbs.ibv_dealloc_pd(pd), 0);
    CHECK_EQ(verbs.ibv_destroy_cq(cq), 0);
    CHECK_EQ(verbs.ibv_close_device(context), 0);
  }

  MetaRoceVerbs& verbs;
  struct ibv_context* context = nullptr;
  struct ibv_cq* cq = nullptr;
  struct ibv_pd* pd = nullptr;
  std::vector<struct ibv_qp*> qps;
};

std::array<Sample, kSteps> bringUpOne(Device& dev) {
  std::array<Sample, kSteps> samples{};
  struct ibv_qp* qp = nullptr;
  samples[kCreate] = timed([&] {
    struct ibv_qp_init_attr initAttr{};
    initAttr.send_cq = dev.cq;
    initAttr.recv_cq = dev.cq;
    initAttr.qp_type = IBV_QPT_RC;
    qp = dev.verbs.ibv_create_qp(dev.pd, &initAttr);
  });
  CHECK(qp != nullptr) << "create_qp failed, errno " << errno;
  dev.qps.push_back(qp);

  struct ibv_qp_attr attr{};
  attr.qp_state = IBV_QPS_INIT;
  samples[kInit] = timed(
      [&] { CHECK_EQ(dev.verbs.ibv_modify_qp(qp, &attr, IBV_QP_STATE), 0); });

  attr = {};
  attr.qp_state = IBV_QPS_RTR;
  attr.path_mtu = IBV_MTU_4096;
  attr.dest_qp_num = MetaRoceVerbs::combineQpAndTag(kRemoteQpNum, 0);
  attr.ah_attr.is_global = 1;
  attr.ah_attr.grh.sgid_index = 0;
  std::memcpy(
      attr.ah_attr.grh.dgid.raw,
      kMeasuredAddress.bytes(),
      sizeof(attr.ah_attr.grh.dgid.raw));
  samples[kRtr] = timed([&] {
    const int ret = dev.verbs.ibv_modify_qp(
        qp,
        &attr,
        IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN |
            IBV_QP_RQ_PSN);
    CHECK_EQ(ret, 0) << "INIT->RTR failed, errno " << errno;
  });

  attr = {};
  attr.qp_state = IBV_QPS_RTS;
  samples[kRts] = timed([&] {
    CHECK_EQ(
        dev.verbs.ibv_modify_qp(qp, &attr, IBV_QP_STATE | IBV_QP_SQ_PSN), 0);
  });
  return samples;
}

double median(std::vector<double> values) {
  std::sort(values.begin(), values.end());
  return (values[(values.size() - 1) / 2] + values[values.size() / 2]) / 2;
}

struct FlowSummary {
  uint32_t txFlows;
  uint32_t rxFlows;
  std::vector<uint32_t> channelsCreated;
};

FlowSummary inspectFlows(Device& dev) {
  auto qpFor = [&dev](const ibv_qp& qp) -> libsoftmetaroce::Qp& {
    return *CHECK_NOTNULL(
        dev.verbs.getQpByNum(MetaRoceVerbs::qpAndTagToQp(qp.qp_num)));
  };
  const auto& first = qpFor(*dev.qps.front());
  FlowSummary flows{first.getNumTxFlows(), first.getNumRxFlows(), {}};
  // The pool starts empty and no traffic triggers repathing. The first
  // appearance of a channel ID marks its creation.
  std::set<uint16_t> seenChannels;
  for (const auto* handle : dev.qps) {
    auto& qp = qpFor(*handle);
    CHECK_EQ(qp.getNumTxFlows(), flows.txFlows);
    CHECK_EQ(qp.getNumRxFlows(), flows.rxFlows);
    uint32_t created = 0;
    for (uint16_t id = 0; id < flows.txFlows; ++id) {
      const auto& flow = *CHECK_NOTNULL(qp.getTxFlowById(id));
      created += seenChannels.insert(flow.getSocketId()).second;
    }
    flows.channelsCreated.push_back(created);
  }
  return flows;
}

void reportSamples(const std::vector<Sample>& samples) {
  std::vector<double> wall;
  std::vector<double> cpu;
  for (const auto& sample : samples) {
    wall.push_back(sample.wallUs);
    cpu.push_back(sample.cpuUs);
  }
  fmt::print(
      "n={}: median {:.1f} us wall, {:.1f} us caller CPU; max {:.1f} us wall\n",
      samples.size(),
      median(wall),
      median(cpu),
      *std::max_element(wall.begin(), wall.end()));
}

void report(
    const std::vector<std::array<Sample, kSteps>>& runs,
    const FlowSummary& flows) {
  fmt::print(
      "{} TX flows, {} RX flows per QP; first QP creates {} send channel pairs\n",
      flows.txFlows,
      flows.rxFlows,
      flows.channelsCreated.front());
  for (int step = 0; step < kSteps; ++step) {
    const Sample& first = runs.front()[step];
    fmt::print(
        "{:<11} first {:8.1f} us wall {:8.1f} us caller CPU\n",
        kStepNames[step],
        first.wallUs,
        first.cpuUs);
    std::vector<Sample> later;
    for (size_t i = 1; i < runs.size(); ++i) {
      later.push_back(runs[i][step]);
    }
    if (!later.empty()) {
      fmt::print("{:<11} later ", kStepNames[step]);
      reportSamples(later);
    }
  }
  std::vector<Sample> creation;
  std::vector<Sample> mixed;
  std::vector<Sample> reuse;
  for (size_t i = 1; i < runs.size(); ++i) {
    const auto created = flows.channelsCreated[i];
    auto& group = created == 0     ? reuse
        : created == flows.txFlows ? creation
                                   : mixed;
    group.push_back(runs[i][kRtr]);
  }
  if (!creation.empty()) {
    fmt::print("INIT->RTR later (all send channel pairs created) ");
    reportSamples(creation);
  }
  if (!mixed.empty()) {
    fmt::print("INIT->RTR later (created and reused send channel pairs) ");
    reportSamples(mixed);
  }
  if (!reuse.empty()) {
    fmt::print("INIT->RTR later (all send channel pairs reused) ");
    reportSamples(reuse);
  }
  if (FLAGS_each) {
    for (size_t i = 0; i < runs.size(); ++i) {
      const auto& rtr = runs[i][kRtr];
      const auto& rts = runs[i][kRts];
      fmt::print(
          "QP {:3} INIT->RTR {:.1f} us wall {:.1f} us caller CPU; "
          "RTR->RTS {:.1f} us wall {:.1f} us caller CPU; "
          "send channel assignments: {} created, {} reused\n",
          i,
          rtr.wallUs,
          rtr.cpuUs,
          rts.wallUs,
          rts.cpuUs,
          flows.channelsCreated[i],
          flows.txFlows - flows.channelsCreated[i]);
    }
  }
}

void startReceiver(MetaRoceVerbs& verbs, const folly::IPAddressV6& address) {
  const auto entry = udpGid(address);
  (void)verbs.getReceiveLoop(MetaRoceVerbs::gidEntryToIPAddress(entry), entry);
}

} // namespace

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  CHECK_GT(FLAGS_qps, 0);
  FLAGS_libsoftmetaroce_bind_to_port = 0;
  // Owned here, so its sender and receiver threads stop before folly's
  // singletons shut down.
  std::unique_ptr<MetaRoceVerbs> verbs;
  const Sample construction = timed([&] { verbs = makeVerbs(); });
  Device dev(*verbs);
  fmt::print(
      "{} UDP sockets on ::1; ephemeral primary and fixed alternate receiver "
      "port; no work requests posted\n",
      FLAGS_mock_sockets ? "Mock" : "Real");
  fmt::print(
      "Verbs construction: {:.1f} us wall {:.1f} us caller CPU; "
      "device, CQ and PD ready before QP creation\n",
      construction.wallUs,
      construction.cpuUs);
  if (FLAGS_prestart_receiver) {
    startReceiver(*verbs, folly::IPAddressV6("::ffff:127.0.0.1"));
    fmt::print(
        "Receive loops prestarted on 127.0.0.1; send pool still empty\n");
  }
  if (FLAGS_time_receive_setup_separately) {
    const auto sample = timed([&] { startReceiver(*verbs, kMeasuredAddress); });
    fmt::print(
        "Receive setup on ::1 before QP creation: {:.1f} us wall "
        "{:.1f} us caller CPU\n",
        sample.wallUs,
        sample.cpuUs);
  } else {
    fmt::print("First INIT->RTR includes receive setup on ::1\n");
  }
  std::vector<std::array<Sample, kSteps>> runs;
  runs.reserve(FLAGS_qps);
  dev.qps.reserve(FLAGS_qps);
  for (uint32_t i = 0; i < FLAGS_qps; ++i) {
    runs.push_back(bringUpOne(dev));
  }
  report(runs, inspectFlows(dev));
  return 0;
}
