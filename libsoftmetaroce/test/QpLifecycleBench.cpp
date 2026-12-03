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

// Queue-pair creation and destruction through the verbs, in batches of 32K,
// plus configured-QP teardown before sending, with armed timers, or after RTO
// expiry. Each case times creation or destruction while preparation is untimed.

#include <fmt/format.h>
#include <folly/Benchmark.h>
#include <folly/Executor.h>
#include <folly/coro/BlockingWait.h>
#include <folly/init/Init.h>
#include <folly/portability/GMock.h>
#include <folly/synchronization/Baton.h>
#include <gflags/gflags_declare.h>

#include <libsoftmetaroce/CompletionQueue.h>
#include <libsoftmetaroce/HighResTimer.h>
#include <libsoftmetaroce/MemoryRegions.h>
#include <libsoftmetaroce/MetaRoceVerbs.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/QpArbiter.h>
#include <libsoftmetaroce/TxFlow.h>
#include <libsoftmetaroce/congestion_control/StaticQwnd.h>
#include <libsoftmetaroce/test/LimitedTestSender.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>
#include <libsoftmetaroce/test/OneSge.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <vector>

// NOLINTNEXTLINE(facebook-hte-PreventUseOfDeclareGflag)
DECLARE_uint32(libsoftmetaroce_min_rto_us);

using namespace libsoftmetaroce;
using ::testing::NiceMock;

namespace {

constexpr size_t kQueuePairs = 32768;
constexpr int kCqEntries = 10;

std::pair<std::unique_ptr<folly::AsyncUDPSocket>, std::unique_ptr<Modifier>>
mockUDPSocketMaker(folly::EventBase* evb) {
  return std::make_pair(
      std::make_unique<NiceMock<libsoftmetaroce::MockUDPSocket>>(evb), nullptr);
}

struct Device {
  Device() {
    CHECK(cq != nullptr) << "create_cq failed, errno " << errno;
    CHECK(pd != nullptr) << "alloc_pd failed, errno " << errno;
  }

  ~Device() {
    CHECK_EQ(verbs.ibv_dealloc_pd(pd), 0);
    CHECK_EQ(verbs.ibv_destroy_cq(cq), 0);
  }

  libsoftmetaroce::MetaRoceVerbs verbs{mockUDPSocketMaker};
  struct ibv_context context{};
  struct ibv_cq* cq =
      verbs.ibv_create_cq(&context, kCqEntries, nullptr, nullptr, 0);
  struct ibv_pd* pd = verbs.ibv_alloc_pd(&context);
};

std::vector<struct ibv_qp*> createQueuePairs(Device& dev) {
  struct ibv_qp_init_attr attr{};
  attr.send_cq = dev.cq;
  attr.recv_cq = dev.cq;
  attr.qp_type = IBV_QPT_RC;
  std::vector<struct ibv_qp*> qps;
  qps.reserve(kQueuePairs);
  for (size_t i = 0; i < kQueuePairs; ++i) {
    struct ibv_qp* qp = dev.verbs.ibv_create_qp(dev.pd, &attr);
    CHECK(qp != nullptr) << "create " << i << " failed, errno " << errno;
    qps.push_back(qp);
  }
  return qps;
}

void destroyQueuePairs(Device& dev, const std::vector<struct ibv_qp*>& qps) {
  for (struct ibv_qp* qp : qps) {
    CHECK_EQ(dev.verbs.ibv_destroy_qp(qp), 0);
  }
}

unsigned create32kQueuePairs(Device& dev, unsigned iters) {
  for (unsigned i = 0; i < iters; ++i) {
    std::vector<struct ibv_qp*> qps = createQueuePairs(dev);
    folly::BenchmarkSuspender suspend;
    destroyQueuePairs(dev, qps);
  }
  return iters;
}

unsigned destroy32kQueuePairs(Device& dev, unsigned iters) {
  for (unsigned i = 0; i < iters; ++i) {
    std::vector<struct ibv_qp*> qps;
    {
      folly::BenchmarkSuspender suspend;
      qps = createQueuePairs(dev);
    }
    destroyQueuePairs(dev, qps);
  }
  return iters;
}

enum class TeardownState { Unused, Armed, Expired };

struct TeardownEnvironment {
  static constexpr uint16_t kMtu = 1024;

  explicit TeardownEnvironment(uint16_t flowCount)
      : flowCount{flowCount},
        payload(static_cast<size_t>(flowCount) * kMtu, 'x') {}

  const uint16_t flowCount;
  HighResTimer timer;
  QpArbiter arbiter;
  const folly::Executor::KeepAlive<> executor;
  MemoryRegions mrs;
  CompletionQueue cq;
  ibv_qp ibvQp{};
  std::vector<char> payload;
  uint64_t writtenFrames{0};
  LimitedTestSender sender{
      arbiter,
      [this](folly::EventBase* evb) {
        auto socket = std::make_unique<NiceMock<MockUDPSocket>>(evb);
        ON_CALL(*socket, write(::testing::_, ::testing::_))
            .WillByDefault([this](
                               const folly::SocketAddress&,
                               const std::unique_ptr<folly::IOBuf>& buffer) {
              ++writtenFrames;
              return static_cast<ssize_t>(buffer->computeChainDataLength());
            });
        return std::make_pair(
            std::unique_ptr<folly::AsyncUDPSocket>(std::move(socket)),
            std::unique_ptr<Modifier>{});
      },
      Sender::kDefaultSendToPort,
      LimitedTestSender::kDisableSendLoop};

  std::unique_ptr<Qp> create(uint32_t qpNum) {
    auto qp =
        std::make_unique<Qp>(qpNum, timer, arbiter, executor, mrs, &cq, &ibvQp);
    qp->addPortPair(folly::IPAddress("fc00::1"), folly::IPAddress("fc00::101"));
    qp->setRemoteQpNum(100);
    qp->setMtu(kMtu);
    qp->setCongestionController(std::make_unique<StaticQwnd>(128));
    qp->setupFlows(flowCount, 1, &sender);
    const bool configured =
        qp->existingTag(kMetaRoceInitialTag)
            .setReceiveSequenceNumbers({.nextMsn = 1, .nextCsn = 0});
    CHECK(configured) << "ACKs need configured receive sequence numbers";
    qp->startProcessingWqes();
    return qp;
  }

  void sendAndAck(Qp& qp, uint64_t workReqId) {
    const bool posted = qp.postWqe(
        kMetaRoceInitialTag,
        std::make_unique<SendWqe>(workReqId, oneSge(payload), kMtu));
    CHECK(posted) << "the benchmark must have work to transmit";
    const bool processed = qp.waitForWqesToBePosted(1, std::chrono::seconds(5));
    CHECK(processed) << "the posted work must reach packet selection";
    std::vector<AckHeader> acks;
    acks.reserve(flowCount);
    const uint64_t beforeWritten = writtenFrames;
    for (uint16_t id = 0; id < flowCount; ++id) {
      auto* flow = qp.getTxFlowById(id);
      auto packet = flow->getNextPacketToSend();
      CHECK(packet != nullptr) << "every TX flow must transmit a frame";
      const auto* data = dynamic_cast<DataPacket*>(packet->packet.get());
      CHECK(data != nullptr) << "the post must produce a data frame";
      acks.push_back(
          AckHeader::AckHeaderBuilder()
              .setTag(kMetaRoceInitialTag)
              .setCumulativeFsn(data->getDataHeader().getFsn())
              .setMaxRcvdFsn(data->getDataHeader().getFsn())
              .setAckStatus(AckStatus::ACK)
              .setCumulRespDeliveredMsn(data->getDataHeader().getMsn())
              .setTimestamp(data->getDataHeader().getTimestamp())
              .build());
      const ssize_t written = packet->socketToSendOn->write(
          folly::SocketAddress(packet->remoteAddr, Sender::kDefaultSendToPort),
          std::move(packet->packet));
      CHECK_GT(written, 0) << "an ACK must follow a transmitted request";
    }
    CHECK_EQ(writtenFrames - beforeWritten, flowCount)
        << "every configured flow must reach the mock wire";
    for (uint16_t id = 0; id < flowCount; ++id) {
      auto* flow = qp.getTxFlowById(id);
      flow->processAckPacket(acks[id]);
      CHECK(!flow->hasUnackedData()) << "all transmitted frames must be ACKed";
    }
    CHECK_EQ(cq.getNumCompletedWqes(), 1)
        << "the ACKs must complete exactly the posted work request";
    const auto completion = folly::coro::blockingWait(cq.pollCq());
    CHECK_EQ(completion.status, kSuccess)
        << "flushed or timed-out work is not an active success sample";
    CHECK_EQ(completion.workReqId, workReqId);
  }

  void checkTimers(Qp& qp, bool armed) {
    uint64_t earliestExpiryNs = UINT64_MAX;
    for (uint16_t id = 0; id < flowCount; ++id) {
      auto* flow = qp.getTxFlowById(id);
      const bool scheduled = timer.isScheduled(flow->getRetxTimerCallback());
      CHECK_EQ(scheduled, armed)
          << "flow " << id << " must enter teardown in the requested state";
      earliestExpiryNs =
          std::min(earliestExpiryNs, flow->getRtoExpiryNsForTest());
    }
    if (armed) {
      const uint64_t nowNs = getNowNs64();
      CHECK_GT(earliestExpiryNs, nowNs)
          << "all RTO deadlines must remain ahead of the armed measurement";
    }
  }

  void waitForRtoExpiry(Qp& qp) {
    uint64_t latestExpiryNs = 0;
    for (uint16_t id = 0; id < flowCount; ++id) {
      latestExpiryNs = std::max(
          latestExpiryNs, qp.getTxFlowById(id)->getRtoExpiryNsForTest());
    }
    const uint64_t nowNs = getNowNs64();
    const uint64_t untilExpiryUs = latestExpiryNs > nowNs
        ? (latestExpiryNs - nowNs + kNsPerUs - 1) / kNsPerUs
        : 0;
    folly::Baton<> passedExpiry;
    // A callback scheduled after the latest RTO deadline lets those timers
    // expire naturally. The fence waits for callback execution to finish.
    timer.scheduleTimeout(
        std::chrono::microseconds(untilExpiryUs + 2000),
        HighResTimer::Callback([&passedExpiry] { passedExpiry.post(); }));
    const bool passed = passedExpiry.try_wait_for(std::chrono::seconds(5));
    CHECK(passed) << "the timer thread must run the post-expiry callback";
    timer.fenceCallbacks();
    checkTimers(qp, false);
  }
};

void destroyConfiguredQueuePairs(
    unsigned iters,
    uint16_t flowCount,
    TeardownState state) {
  folly::BenchmarkSuspender suspend;
  TeardownEnvironment env(flowCount);
  for (unsigned i = 0; i < iters; ++i) {
    auto qp = env.create(1000 + i);
    if (state == TeardownState::Unused) {
      env.checkTimers(*qp, /*armed=*/false);
    } else {
      env.sendAndAck(*qp, i);
      env.checkTimers(*qp, /*armed=*/true);
      if (state == TeardownState::Expired) {
        env.waitForRtoExpiry(*qp);
      }
    }
    suspend.dismiss();
    qp.reset();
    suspend.rehire();
  }
}

} // namespace

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  // Armed timers must outlast sending, ACK processing, and state checks.
  FLAGS_libsoftmetaroce_min_rto_us =
      std::max(FLAGS_libsoftmetaroce_min_rto_us, 50000u);
  FLAGS_libsoftmetaroce_max_rto_us = std::max(
      FLAGS_libsoftmetaroce_max_rto_us, FLAGS_libsoftmetaroce_min_rto_us);
  // Owned here, so its sender and receiver threads stop before folly's
  // singletons shut down.
  Device dev;
  folly::addBenchmark(__FILE__, "create32kQueuePairs", [&dev](unsigned iters) {
    return create32kQueuePairs(dev, iters);
  });
  folly::addBenchmark(__FILE__, "destroy32kQueuePairs", [&dev](unsigned iters) {
    return destroy32kQueuePairs(dev, iters);
  });
  const std::array states{
      std::pair{"Unused", TeardownState::Unused},
      std::pair{"Armed", TeardownState::Armed},
      std::pair{"Expired", TeardownState::Expired}};
  for (const auto& [name, state] : states) {
    for (const uint16_t flows : std::array<uint16_t, 4>{1, 4, 16, 64}) {
      folly::addBenchmark(
          __FILE__,
          fmt::format("destroy{}Qp{}TxFlows", name, flows),
          [flows, state](unsigned iters) {
            destroyConfiguredQueuePairs(iters, flows, state);
            return iters;
          });
    }
  }
  folly::runBenchmarks();
  return 0;
}
