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

// Microbenchmark for placing packets on the receive path, where each packet's
// payload is copied into the region its write targets.

#include <folly/Benchmark.h>
#include <folly/Executor.h>
#include <folly/IPAddress.h>
#include <folly/init/Init.h>
#include <folly/io/async/AsyncUDPSocket.h>
#include <folly/portability/GMock.h>

#include <libsoftmetaroce/CompletionQueue.h>
#include <libsoftmetaroce/Ecn.h>
#include <libsoftmetaroce/HighResTimer.h>
#include <libsoftmetaroce/MemoryRegions.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/QpArbiter.h>
#include <libsoftmetaroce/RxFlow.h>
#include <libsoftmetaroce/codec/BaseHeader.h>
#include <libsoftmetaroce/codec/DataHeader.h>
#include <libsoftmetaroce/codec/Packet.h>
#include <libsoftmetaroce/codec/ReadWriteHeader.h>
#include <libsoftmetaroce/test/LimitedTestSender.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>

#include <algorithm>
#include <memory>
#include <vector>

using namespace libsoftmetaroce;
using ::testing::NiceMock;

namespace {

constexpr uint16_t kMtu = 4096;
constexpr uint16_t kSendToPort = 0xace;
constexpr uint32_t kLocalQpNum = 10;
constexpr uint32_t kRemoteQpNum = 100;
constexpr uint16_t kWriteMsn = 1;

std::pair<std::unique_ptr<folly::AsyncUDPSocket>, std::unique_ptr<Modifier>>
mockUDPSocketMaker(folly::EventBase* evb) {
  return std::make_pair(
      std::make_unique<NiceMock<MockUDPSocket>>(evb), nullptr);
}

// One write of `packets` posns into a registered region, its packets built
// ahead; the timed loop places them in order.
struct ReceiveBenchFixture {
  HighResTimer retxTimer;
  QpArbiter arbiter;
  const folly::Executor::KeepAlive<> executor;
  MemoryRegions mrs;
  CompletionQueue cq;
  struct ibv_qp ibvQp{};
  std::vector<char> region;
  std::vector<char> payload;
  std::unique_ptr<LimitedTestSender> sender;
  std::unique_ptr<Qp> qp;
  RxFlow* flow{nullptr};
  std::vector<std::unique_ptr<DataPacket>> packets;

  explicit ReceiveBenchFixture(
      uint16_t packetCount,
      uint32_t rxFlowCount = 1,
      uint16_t activeFlowCount = 1,
      uint16_t firstFlowId = 0)
      : region(static_cast<size_t>(packetCount) * kMtu), payload(kMtu, 'x') {
    qp = std::make_unique<Qp>(
        kLocalQpNum, retxTimer, arbiter, executor, mrs, &cq, &ibvQp);
    qp->setIbvQpState(IBV_QPS_INIT);
    qp->setMtu(kMtu);
    qp->addPortPair(folly::IPAddress("fc00::1"), folly::IPAddress("fc00::101"));
    qp->setRemoteQpNum(kRemoteQpNum);
    sender = std::make_unique<LimitedTestSender>(
        arbiter,
        mockUDPSocketMaker,
        kSendToPort,
        LimitedTestSender::kDisableSendLoop);
    qp->setupFlows(1, rxFlowCount, *sender);
    const bool configured =
        qp->getTag(kMetaRoceInitialTag)
            ->setReceiveSequenceNumbers({.nextMsn = kWriteMsn, .nextCsn = 0});
    CHECK(configured) << "the write is numbered against this sequence";
    qp->setIbvQpState(IBV_QPS_RTR);
    qp->setIbvQpState(IBV_QPS_RTS);
    for (uint16_t f = 0; f < activeFlowCount; ++f) {
      CHECK_NOTNULL(qp->getRxFlowById(static_cast<uint16_t>(firstFlowId + f)));
    }
    flow = CHECK_NOTNULL(qp->getRxFlowById(firstFlowId));
    const uint32_t rkey =
        CHECK_NOTNULL(mrs.reg_mr(
                          nullptr,
                          region.data(),
                          region.size(),
                          IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE))
            ->rkey;
    std::vector<uint16_t> nextFsn(activeFlowCount, 0);
    for (uint16_t posn = 0; posn < packetCount; ++posn) {
      const uint16_t flowOffset = posn % activeFlowCount;
      const uint16_t flowId = static_cast<uint16_t>(firstFlowId + flowOffset);
      packets.push_back(
          buildWritePacket(posn, flowId, nextFsn[flowOffset]++, rkey));
    }
  }

  std::unique_ptr<DataPacket> buildWritePacket(
      uint16_t posn,
      uint16_t flowId,
      uint16_t fsn,
      uint32_t rkey) const {
    const BaseHeader baseHeader =
        BaseHeader::BaseHeaderBuilder()
            .setSrcQp(kRemoteQpNum)
            .setDstQp(kLocalQpNum)
            .setFlowId(flowId)
            .setOpcode(
                BaseHeader::Opcode(BaseHeader::Opcode::OperationType::WRITE))
            .setVersion(0)
            .build();
    const DataHeader dataHeader = DataHeader::DataHeaderBuilder()
                                      .setFsn(fsn)
                                      .setUna(fsn)
                                      .setPosn(posn)
                                      .setMsn(kWriteMsn)
                                      .setTimestamp(0)
                                      .setAckRequest(true)
                                      .build();
    const ReadWriteHeader readWriteHeader(
        reinterpret_cast<uint64_t>(region.data()),
        rkey,
        static_cast<uint32_t>(region.size()));
    return std::make_unique<ReadWritePacket>(
        baseHeader, dataHeader, readWriteHeader, payload.data(), kMtu);
  }
};

// The flow-level receive path: validation, placement, and the ack each
// packet asks for.
void flowPlaceWritePackets(unsigned n, int packets) {
  for (unsigned i = 0; i < n; ++i) {
    folly::BenchmarkSuspender suspender;
    ReceiveBenchFixture fx(static_cast<uint16_t>(packets));
    suspender.dismiss();
    for (const auto& packet : fx.packets) {
      folly::doNotOptimizeAway(
          fx.flow->processDataPacket(packet.get(), kEcnECT0));
    }
    suspender.rehire();
    CHECK(
        std::all_of(
            fx.region.begin(),
            fx.region.end(),
            [](char c) { return c == 'x'; }))
        << "every packet must be placed, or this benchmark is timing "
           "refusals rather than the receive path";
  }
}

void runQpLookupPlaceAndAckScan(
    unsigned n,
    uint16_t activeFlows,
    uint16_t firstFlowId) {
  constexpr uint16_t kPackets = 64;
  constexpr uint32_t kConfiguredRxFlows = 64;
  for (unsigned i = 0; i < n; ++i) {
    folly::BenchmarkSuspender suspender;
    ReceiveBenchFixture fx(
        kPackets, kConfiguredRxFlows, activeFlows, firstFlowId);
    suspender.dismiss();
    for (const auto& packet : fx.packets) {
      const uint16_t flowId = packet->getBaseHeader().getFlowId();
      {
        const Qp::ReceiveLock receiveLock(fx.qp->receiveLock());
        RxFlow* const rxFlow = CHECK_NOTNULL(fx.qp->getRxFlowById(flowId));
        auto maybeAck = rxFlow->processDataPacket(packet.get(), kEcnECT0);
        if (maybeAck) {
          rxFlow->setPendingAck(
              std::move(*maybeAck), /*ingressSourcePort=*/1000);
        }
      }
      folly::doNotOptimizeAway(fx.qp->getNextAckOrRnrCancelToSend());
    }
    suspender.rehire();
    CHECK(
        std::all_of(
            fx.region.begin(),
            fx.region.end(),
            [](char c) { return c == 'x'; }))
        << "every packet must be placed, or this benchmark is timing "
           "refusals rather than the receive path";
  }
}

void qpLookupPlaceAndAckScan(unsigned n, int activeFlows) {
  runQpLookupPlaceAndAckScan(n, static_cast<uint16_t>(activeFlows), 0);
}

void qpLookupPlaceAndAckScanHighFlow(unsigned n, int flowId) {
  runQpLookupPlaceAndAckScan(
      n, /*activeFlows=*/1, static_cast<uint16_t>(flowId));
}

} // namespace

BENCHMARK_PARAM(flowPlaceWritePackets, 16)
BENCHMARK_PARAM(flowPlaceWritePackets, 64)
BENCHMARK_PARAM(flowPlaceWritePackets, 256)
BENCHMARK_PARAM(qpLookupPlaceAndAckScan, 1)
BENCHMARK_PARAM(qpLookupPlaceAndAckScan, 8)
BENCHMARK_PARAM(qpLookupPlaceAndAckScan, 64)
BENCHMARK_PARAM(qpLookupPlaceAndAckScanHighFlow, 63)

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  folly::runBenchmarks();
  return 0;
}
