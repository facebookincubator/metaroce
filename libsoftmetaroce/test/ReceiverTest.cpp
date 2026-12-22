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

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <latch>
#include <limits>
#include <optional>
#include <set>
#include <string_view>
#include <thread>
#include <tuple>
#include <vector>

#include <folly/Executor.h>
#include <folly/ScopeGuard.h>
#include <folly/Synchronized.h>
#include <folly/container/F14Map.h>
#include <folly/coro/BlockingWait.h>
#include <folly/io/Cursor.h>
#include <folly/io/IOBufQueue.h>
#include <folly/io/async/EventBase.h>
#include <folly/synchronization/Baton.h>
#include <gflags/gflags.h>
#include <gmock/gmock-actions.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/ClockSource.h>
#include <libsoftmetaroce/CompletionQueue.h>
#include <libsoftmetaroce/ControlSender.h>
#include <libsoftmetaroce/Ecn.h>
#include <libsoftmetaroce/EgressPacket.h>
#include <libsoftmetaroce/Encapsulation.h>
#include <libsoftmetaroce/HighResTimer.h>
#include <libsoftmetaroce/IngressPacket.h>
#include <libsoftmetaroce/PingController.h>
#include <libsoftmetaroce/ProtocolCompatibility.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/Receiver.h>
#include <libsoftmetaroce/SharedReceiveQueue.h>
#include <libsoftmetaroce/UdpDatagramSocket.h>
#include <libsoftmetaroce/WireChannel.h>
#include <libsoftmetaroce/codec/AckHeader.h>
#include <libsoftmetaroce/codec/AtomicHeader.h>
#include <libsoftmetaroce/codec/BaseHeader.h>
#include <libsoftmetaroce/codec/DataHeader.h>
#include <libsoftmetaroce/codec/MetaRoceCodec.h>
#include <libsoftmetaroce/codec/Packet.h>
#include <libsoftmetaroce/modifier/Modifier.h>
#include <libsoftmetaroce/test/LimitedTestSender.h>
#include <libsoftmetaroce/test/MockCongestionController.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>
#include <libsoftmetaroce/test/OneSge.h>
#include <libsoftmetaroce/test/PostToTag.h>
#include <libsoftmetaroce/test/SourcePortRecorder.h>

DECLARE_bool(libsoftmetaroce_slow_receiver);

using namespace testing;
using testing::AtLeast;
namespace libsoftmetaroce {

static DatagramSocketWithModifier mockUDPSocketMaker(folly::EventBase* evb) {
  return {
      std::make_unique<UdpDatagramSocket>(
          std::make_unique<NiceMock<MockUDPSocket>>(evb)),
      nullptr};
}

namespace {
constexpr uint16_t kMetaRoceSendToPort = 0xace;
constexpr char kHrnrBackoffTimeExpFlag[] =
    "libsoftmetaroce_hrnr_backoff_time_exp";
// Away from zero, so a case must use the base its receives were given.
constexpr uint16_t kFixtureRxCsn = 101;
// The two ingress UDP source ports the ACK source-port cases move between.
constexpr uint16_t kIngressSourcePortA = 40000;
constexpr uint16_t kIngressSourcePortB = 40001;

class PayloadOnlyEncapsulation final : public Encapsulation {
 public:
  size_t frameOutgoing(folly::IOBufQueue&, std::optional<uint32_t>) noexcept
      override {
    return 0;
  }

  std::optional<IngressMetadata> deframeIncoming(
      std::unique_ptr<folly::IOBuf>&) noexcept override {
    return IngressMetadata{};
  }

  size_t payloadSize(const folly::io::Cursor& cursor) const noexcept override {
    return cursor.totalLength();
  }
};

// Helper function to build a data packet for testing
std::unique_ptr<DataPacket> buildTestDataPacket(
    uint32_t srcQp,
    uint32_t dstQp,
    uint16_t flowId,
    uint16_t fsn,
    uint16_t msn,
    uint8_t tag = 0,
    uint16_t posn = 0,
    const void* payload = nullptr,
    uint32_t payloadSize = 0,
    BaseHeader::Opcode::OperationType opType =
        BaseHeader::Opcode::OperationType::SEND,
    std::optional<uint32_t> maybeImmData = std::nullopt,
    uint8_t padding = 0,
    // The csn the fixture's first posted receive takes.
    uint16_t csn = kFixtureRxCsn,
    // The sender's snd.una; defaults to this packet's own fsn.
    std::optional<uint16_t> una = std::nullopt) {
  BaseHeader::Opcode opCode(opType);
  const BaseHeader baseHeader = BaseHeader::BaseHeaderBuilder()
                                    .setSrcQp(srcQp)
                                    .setDstQp(dstQp)
                                    .setFlowId(flowId)
                                    .setOpcode(std::move(opCode))
                                    .setVersion(0)
                                    .build();

  // Get current timestamp
  const auto nowNs = static_cast<uint32_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::high_resolution_clock::now().time_since_epoch())
          .count());

  const DataHeader dataHeader = DataHeader::DataHeaderBuilder()
                                    .setFsn(fsn)
                                    .setUna(una.value_or(fsn))
                                    .setPosn(posn)
                                    .setMsn(msn)
                                    .setCsn(csn)
                                    .setTag(tag)
                                    .setTimestamp(nowNs)
                                    .setAckRequest(true)
                                    .setPadding(padding)
                                    .build();

  return std::make_unique<DataPacket>(
      baseHeader, dataHeader, payload, payloadSize, maybeImmData);
}

// An atomic ack carries its value in the AtomicAckHeader, which the receiver
// reaches by a dynamic_cast, so a plain DataPacket will not stand in.
std::unique_ptr<AtomicAckPacket> buildTestAtomicAckPacket(
    uint32_t srcQp,
    uint32_t dstQp,
    uint16_t flowId,
    uint16_t fsn,
    uint16_t msn,
    uint64_t origRemoteData) {
  BaseHeader::Opcode opCode(BaseHeader::Opcode::OperationType::ATOMIC_ACK_RESP);
  const BaseHeader baseHeader = BaseHeader::BaseHeaderBuilder()
                                    .setSrcQp(srcQp)
                                    .setDstQp(dstQp)
                                    .setFlowId(flowId)
                                    .setOpcode(std::move(opCode))
                                    .setVersion(0)
                                    .build();

  const auto nowNs = static_cast<uint32_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::high_resolution_clock::now().time_since_epoch())
          .count());

  const DataHeader dataHeader = DataHeader::DataHeaderBuilder()
                                    .setFsn(fsn)
                                    .setUna(fsn)
                                    .setPosn(0)
                                    .setMsn(msn)
                                    .setTag(0)
                                    .setTimestamp(nowNs)
                                    .setAckRequest(true)
                                    .build();

  return std::make_unique<AtomicAckPacket>(
      baseHeader, dataHeader, AtomicAckHeader(origRemoteData));
}

// Builds the packet the parser produces for an opcode it cannot decode. The
// tests below drive the receiver via simulateReceivePacket, which bypasses the
// parser, so they must construct this type directly.
std::unique_ptr<UnsupportedPacket> buildTestUnsupportedPacket(
    uint32_t srcQp,
    uint32_t dstQp,
    uint16_t flowId,
    uint16_t fsn,
    uint16_t msn,
    uint8_t tag,
    BaseHeader::Opcode::OperationType opType) {
  const BaseHeader baseHeader = BaseHeader::BaseHeaderBuilder()
                                    .setSrcQp(srcQp)
                                    .setDstQp(dstQp)
                                    .setFlowId(flowId)
                                    .setOpcode(BaseHeader::Opcode(opType))
                                    .setVersion(0)
                                    .build();
  const DataHeader dataHeader = DataHeader::DataHeaderBuilder()
                                    .setFsn(fsn)
                                    .setUna(fsn)
                                    .setPosn(0)
                                    .setMsn(msn)
                                    .setTag(tag)
                                    .setAckRequest(true)
                                    .build();
  return std::make_unique<UnsupportedPacket>(baseHeader, dataHeader);
}

// Helper function to build a data packet for testing
std::unique_ptr<DataPacket> buildTestWritePacket(
    uint32_t srcQp,
    uint32_t dstQp,
    uint16_t flowId,
    uint16_t fsn,
    uint16_t msn,
    uint64_t remoteAddress,
    uint32_t remoteKey,
    char* payload,
    int length, // of both payload and write
    BaseHeader::Opcode::OperationType opType =
        BaseHeader::Opcode::OperationType::WRITE,
    uint16_t posn = 0,
    std::optional<uint32_t> maybeImmData = std::nullopt,
    // Defaults to a single-packet message; pass a larger total to describe one
    // packet of several.
    std::optional<int> messageLength = std::nullopt,
    std::optional<uint16_t> una = std::nullopt,
    // The receive a write with immediate consumes; a plain write takes none.
    uint16_t csn = 0) {
  BaseHeader::Opcode opCode(opType);
  const BaseHeader baseHeader = BaseHeader::BaseHeaderBuilder()
                                    .setSrcQp(srcQp)
                                    .setDstQp(dstQp)
                                    .setFlowId(flowId)
                                    .setOpcode(std::move(opCode))
                                    .setVersion(0)
                                    .build();

  // Get current timestamp
  const auto nowNs = static_cast<uint32_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::high_resolution_clock::now().time_since_epoch())
          .count());

  const DataHeader dataHeader = DataHeader::DataHeaderBuilder()
                                    .setFsn(fsn)
                                    .setUna(una.value_or(fsn))
                                    .setPosn(posn)
                                    .setMsn(msn)
                                    .setCsn(csn)
                                    .setTimestamp(nowNs)
                                    .setAckRequest(true)
                                    .build();

  const ReadWriteHeader readWriteHeader(
      remoteAddress, remoteKey, messageLength.value_or(length));

  return std::make_unique<ReadWritePacket>(
      baseHeader, dataHeader, readWriteHeader, payload, length, maybeImmData);
}

// The operand every atomic built here carries, so a case can recognize the
// result: what a fetch-add adds.
constexpr uint64_t kTestAtomicOperand = 42;

std::unique_ptr<AtomicPacket> buildTestAtomicPacket(
    uint32_t srcQp,
    uint32_t dstQp,
    uint16_t flowId,
    uint16_t fsn,
    uint16_t msn,
    uint64_t remoteAddr,
    uint32_t rkey,
    BaseHeader::Opcode::OperationType opType =
        BaseHeader::Opcode::OperationType::ATOMIC_FETCH_ADD,
    uint16_t posn = 0,
    std::optional<uint16_t> una = std::nullopt) {
  BaseHeader::Opcode opCode(opType);
  const BaseHeader baseHeader = BaseHeader::BaseHeaderBuilder()
                                    .setSrcQp(srcQp)
                                    .setDstQp(dstQp)
                                    .setFlowId(flowId)
                                    .setOpcode(std::move(opCode))
                                    .setVersion(0)
                                    .build();

  const auto nowNs = static_cast<uint32_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::high_resolution_clock::now().time_since_epoch())
          .count());

  const DataHeader dataHeader = DataHeader::DataHeaderBuilder()
                                    .setFsn(fsn)
                                    .setUna(una.value_or(fsn))
                                    .setPosn(posn)
                                    .setMsn(msn)
                                    .setTimestamp(nowNs)
                                    .setAckRequest(true)
                                    .build();

  AtomicHeader atomicHeader(
      remoteAddr, rkey, kTestAtomicOperand, /*compareData=*/0);

  return std::make_unique<AtomicPacket>(baseHeader, dataHeader, atomicHeader);
}

// A read request carries no payload; its header identifies the region to read.
std::unique_ptr<DataPacket> buildTestReadRequestPacket(
    uint32_t srcQp,
    uint32_t dstQp,
    uint16_t flowId,
    uint16_t fsn,
    uint16_t msn,
    uint64_t remoteAddress,
    uint32_t remoteKey,
    int readLength,
    std::optional<uint16_t> una = std::nullopt) {
  return buildTestWritePacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      remoteAddress,
      remoteKey,
      /*payload=*/nullptr,
      /*length=*/0,
      BaseHeader::Opcode::OperationType::READ,
      /*posn=*/0,
      /*maybeImmData=*/std::nullopt,
      readLength,
      una);
}

} // namespace

class MockHrnrReceiver {
 public:
  explicit MockHrnrReceiver(
      folly::IPAddress localAddr,
      folly::Synchronized<folly::F14FastMap<uint32_t, std::unique_ptr<Qp>>>&
          qpNumToQp,
      PingController& pingController,
      ControlSender& controlSender)
      : localAddr_(std::move(localAddr)),
        receiver_(
            std::make_unique<Receiver>(
                qpNumToQp,
                pingController,
                kMetaRoceSendToPort,
                controlSender.makeReplySender())) {}

  void simulateReceivePacket(
      std::unique_ptr<Packet> packet,
      uint8_t tos,
      uint16_t sourcePort = 12345) {
    folly::SocketAddress sourceAddr("2001:db8::1", sourcePort);
    auto ingressPacket = std::make_unique<IngressPacket>(
        IngressPacket{std::move(packet), sourceAddr, tos});
    receiver_->onPacket(std::move(ingressPacket), localAddr_, ibv_gid_entry{});
  }

  [[nodiscard]] const Receiver& receiver() const {
    return *receiver_;
  }

 private:
  folly::IPAddress localAddr_;
  std::unique_ptr<Receiver> receiver_;
};

class ReceiverTest : public ::testing::Test {
 protected:
  void SetUp() override {
    evb_ = std::make_unique<folly::EventBase>();
    mockSocket_ = std::make_unique<NiceMock<MockUDPSocket>>(evb_.get());

    createReceiver();

    retxTimer = std::make_shared<HighResTimer>();
    arbiter = std::make_shared<QpArbiter>();
    cq = std::make_shared<CompletionQueue>();

    buildQp();
  }

  // Builds the fixture's QP, configured and then run, as a client's is.
  void buildQp(
      SharedReceiveQueue* FOLLY_NULLABLE sharedReceiveQueue = nullptr,
      DatagramSocketMaker maker = mockUDPSocketMaker,
      unsigned socketLimit = 2,
      uint32_t rxFlowCount = 1,
      uint16_t remotePortCount = 1) {
    // A tag is added before RTR, so a case rebuilding the queue pair starts it
    // over from where a client's begins.
    ibvQpStorage.state = IBV_QPS_RESET;
    auto qp = std::make_unique<Qp>(
        kFixtureQpNum,
        *retxTimer,
        *arbiter,
        executor,
        mrs,
        cq.get(),
        &ibvQpStorage,
        /*rcnRateHint=*/nullptr,
        /*sqSigAll=*/false,
        /*maxInlineData=*/0,
        kMaxQpWorkRequests,
        kMaxQpWorkRequests,
        sharedReceiveQueue);
    qp->setIbvQpState(IBV_QPS_INIT);
    qp->setMtu(4096);
    const std::array<folly::IPAddress, 2> remoteAddrs{
        folly::IPAddress("fc00::101"), folly::IPAddress("fc00::102")};
    CHECK_LE(remotePortCount, remoteAddrs.size());
    for (uint16_t remotePort = 0; remotePort < remotePortCount; ++remotePort) {
      qp->addPortPair(folly::IPAddress("fc00::1"), remoteAddrs[remotePort]);
    }
    qp->setRemoteQpNum(srcQp);
    // Create a path with ID 0 for the QP
    mockSender_ =
        std::make_shared<LimitedTestSender>(*arbiter, std::move(maker));
    mockSender_->setLimitNumSockets(socketLimit);
    qp->setupFlows(1, rxFlowCount, *mockSender_);
    const bool configured = qp->getTag(kMetaRoceInitialTag)
                                ->setReceiveSequenceNumbers(
                                    {.nextMsn = msn, .nextCsn = kFixtureRxCsn});
    CHECK(configured) << "the queue pair must carry the sequencing the cases "
                         "are written against";
    qp->setIbvQpState(IBV_QPS_RTR);
    qp->setIbvQpState(IBV_QPS_RTS);
    // Add the QP to the qp map
    qpNumToQp_.wlock()->emplace(kFixtureQpNum, std::move(qp));
  }

  void TearDown() override {
    // Clean up in the right order to avoid lifecycle issues
    qpNumToQp_.wlock()->clear();
    mockSender_.reset();
    mockReceiver_.reset();

    // Keep the shared components alive until the end
    retxTimer.reset();
    arbiter.reset();
    cq.reset();

    // Explicitly reset the mockReceiver_ first to ensure proper destruction
    // order
    mockReceiver_.reset();

    mockSocket_.reset();

    // Clean up the EventBase
    evb_.reset();
  }

  void createReceiver() {
    mockReceiver_ = std::make_unique<MockHrnrReceiver>(
        folly::IPAddress("fc00::1"),
        qpNumToQp_,
        *pingController_,
        *controlSender_);
  }

  // Map of QP numbers to QPs (empty for testing missing QP scenario)
  folly::Synchronized<folly::F14FastMap<uint32_t, std::unique_ptr<Qp>>>
      qpNumToQp_;

  // Owned mock socket that receives forwarded control writes.
  std::unique_ptr<NiceMock<MockUDPSocket>> mockSocket_;

  // EventBase for the mock socket
  std::unique_ptr<folly::EventBase> evb_;

  // Shared control sender; forwards writes so expectations set on
  // mockSocket_ see them.
  std::unique_ptr<ControlSender> controlSender_{
      std::make_unique<ControlSender>([this](folly::EventBase* evb) {
        auto socket = std::make_unique<NiceMock<MockUDPSocket>>(evb);
        ON_CALL(*socket, write(_, _))
            .WillByDefault([this](
                               const folly::SocketAddress& dest,
                               const std::unique_ptr<folly::IOBuf>& buf) {
              return mockSocket_->write(dest, buf);
            });
        return DatagramSocketWithModifier{
            std::make_unique<UdpDatagramSocket>(std::move(socket)),
            std::unique_ptr<Modifier>()};
      })};

  // PingController for the receiver
  std::unique_ptr<PingController> pingController_{
      std::make_unique<PingController>(*controlSender_, kMetaRoceSendToPort)};

  // The mock receiver under test
  std::unique_ptr<MockHrnrReceiver> mockReceiver_;

  // The queue pair the fixture builds. `dstQp` is what a case addresses, which
  // a case addressing a queue pair the map has none of reassigns.
  static constexpr uint32_t kFixtureQpNum = 456;
  static constexpr uint16_t kFixtureCdmsn = 20;

  uint32_t srcQp = 123;
  uint32_t dstQp = kFixtureQpNum;
  uint16_t flowId = 0;
  uint16_t fsn = 10;
  // The first msn the responder expects, so a case sending this one lands in
  // order and one past it waits for it.
  uint16_t msn = kFixtureCdmsn + 1;

  std::shared_ptr<HighResTimer> retxTimer;
  std::shared_ptr<QpArbiter> arbiter;
  const folly::Executor::KeepAlive<> executor;
  std::shared_ptr<CompletionQueue> cq;
  std::shared_ptr<LimitedTestSender> mockSender_;
  MemoryRegions mrs;
  struct ibv_qp ibvQpStorage{};
  // Must be declared in the fixture so that it is destroyed with the qp.
  struct ibv_qp secondTagIbvQpStorage{};

  // Posts a read on the fixture's tag and answers with the tx msn it took.
  // `registeredSize` is the region registered for the response, possibly short.
  uint16_t postReadWqe(
      void* buffer,
      uint32_t size,
      uint32_t registeredSize,
      uint64_t workReqId = 42) {
    auto lockedMap = qpNumToQp_.rlock();
    const auto* qp = lockedMap->at(dstQp).get();
    auto tag = qp->getTag(kMetaRoceInitialTag);
    const uint16_t readMsn = tag->getNextMsn();
    const uint32_t lkey =
        mrs.reg_mr(nullptr, buffer, registeredSize, IBV_ACCESS_LOCAL_WRITE)
            ->lkey;
    auto readWqe = std::make_unique<ReadWriteWqe>(
        Wqe::WorkType::kRead,
        workReqId,
        oneSge(buffer, size, lkey),
        qp->getMtu(),
        /*remoteAddress=*/0x1000,
        /*rkey=*/1,
        /*send_flags=*/IBV_SEND_SIGNALED);
    postToTag(*tag, std::move(readWqe), qp->getMtu());
    return readMsn;
  }

  // Posts a fetch-and-add on the fixture's tag and returns the tx msn it took.
  // The result lands in `buffer`, registered for local write.
  uint16_t postAtomicWqe(void* buffer, uint64_t workReqId) {
    auto lockedMap = qpNumToQp_.rlock();
    const auto* qp = lockedMap->at(dstQp).get();
    auto tag = qp->getTag(kMetaRoceInitialTag);
    const uint16_t atomicMsn = tag->getNextMsn();
    const uint32_t lkey = mrs.reg_mr(
                                 nullptr,
                                 buffer,
                                 kAtomicOperationSizeBytes,
                                 IBV_ACCESS_LOCAL_WRITE)
                              ->lkey;
    auto atomicWqe = std::make_unique<AtomicWqe>(
        Wqe::WorkType::kAtomicFetchAdd,
        workReqId,
        LocalSge{
            .address = buffer,
            .length = kAtomicOperationSizeBytes,
            .lkey = lkey,
        },
        qp->getMtu(),
        /*remoteAddress=*/0x1000,
        /*rkey=*/1,
        /*swapOrAddData=*/1,
        /*compareData=*/0,
        /*send_flags=*/IBV_SEND_SIGNALED);
    postToTag(*tag, std::move(atomicWqe), qp->getMtu());
    return atomicMsn;
  }

  // Posts a read that scatters into `buffers`, each registered for local
  // write under its own key except the one at `unregisteredIndex`.
  uint16_t postSegmentedReadWqe(
      const std::vector<folly::MutableByteRange>& buffers,
      std::optional<size_t> unregisteredIndex = std::nullopt) {
    auto lockedMap = qpNumToQp_.rlock();
    const auto* qp = lockedMap->at(dstQp).get();
    auto tag = qp->getTag(kMetaRoceInitialTag);
    const uint16_t readMsn = tag->getNextMsn();
    LocalSges localSges;
    for (size_t i = 0; i < buffers.size(); ++i) {
      const folly::MutableByteRange buffer = buffers[i];
      const uint32_t lkey = i == unregisteredIndex
          ? 0xbadbad
          : mrs.reg_mr(
                   nullptr,
                   buffer.data(),
                   buffer.size(),
                   IBV_ACCESS_LOCAL_WRITE)
                ->lkey;
      localSges.push_back(
          {.address = buffer.data(),
           .length = static_cast<uint32_t>(buffer.size()),
           .lkey = lkey});
    }
    auto readWqe = std::make_unique<ReadWriteWqe>(
        Wqe::WorkType::kRead,
        /*workReqId=*/42,
        std::move(localSges),
        qp->getMtu(),
        /*remoteAddress=*/0x1000,
        /*rkey=*/1);
    postToTag(*tag, std::move(readWqe), qp->getMtu());
    return readMsn;
  }

  // Returns the region registered for the buffer, or null for a zero-length
  // receive, which has none.
  struct ibv_mr* postReceiveWqe(
      void* buffer,
      uint32_t bufferSize,
      uint64_t workReqId = 42,
      uint8_t tagNum = kMetaRoceInitialTag) {
    auto lockedMap = qpNumToQp_.rlock();
    auto* qp = lockedMap->at(dstQp).get();
    auto tag = qp->getTag(tagNum);
    // Carry a real lkey so the arriving message validates against the buffer; a
    // zero-length receive has none to register.
    struct ibv_mr* const mr = (buffer != nullptr && bufferSize > 0)
        ? mrs.reg_mr(
              nullptr,
              buffer,
              bufferSize,
              IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE)
        : nullptr;
    const uint32_t lkey = mr != nullptr ? mr->lkey : 0;
    auto rwqe = std::make_unique<ReceiveWqe>(
        workReqId, oneSge(buffer, bufferSize, lkey), qp->getMtu());
    postToTag(*tag, std::move(rwqe), qp->getMtu());
    return mr;
  }

  // Delivers packet `posn` of a plain write filling `region`, one 4 KiB packet
  // of `fill` bytes per posn, on consecutive fsns.
  void simulatePlainWritePacket(
      std::vector<char>& region,
      uint32_t rkey,
      uint16_t posn,
      char fill) {
    constexpr uint32_t kPacketLength = 4096;
    std::vector<char> payload(kPacketLength, fill);
    mockReceiver_->simulateReceivePacket(
        buildTestWritePacket(
            srcQp,
            dstQp,
            flowId,
            static_cast<uint16_t>(fsn + posn),
            msn,
            reinterpret_cast<uint64_t>(region.data()),
            rkey,
            payload.data(),
            kPacketLength,
            BaseHeader::Opcode::OperationType::WRITE,
            posn,
            /*maybeImmData=*/std::nullopt,
            static_cast<int>(region.size())),
        kEcnECT0);
  }

  void receiveAck(uint16_t ackFlowId, const AckHeader& ackHeader) {
    const BaseHeader baseHeader =
        BaseHeader::BaseHeaderBuilder()
            .setOpcode(
                BaseHeader::Opcode(BaseHeader::Opcode::OperationType::SEL_ACK))
            .setVersion(kMetaRoceProtocolVersion)
            .setFlowId(ackFlowId)
            .setDstQp(dstQp)
            .setSrcQp(srcQp)
            .build();
    mockReceiver_->simulateReceivePacket(
        std::make_unique<AckPacket>(baseHeader, ackHeader), kEcnECT0);
  }

  // Returns RESERVED where the responder queues no ack for the packet.
  AckStatus ackStatusAfter(std::unique_ptr<Packet> packet) {
    mockReceiver_->simulateReceivePacket(std::move(packet), kEcnECT0);
    auto lockedMap = qpNumToQp_.rlock();
    auto egressPacket =
        lockedMap->at(dstQp)->getRxFlowById(flowId)->getNextAckToSend();
    EXPECT_NE(egressPacket, nullptr)
        << "the responder should answer every packet of the message";
    auto* ackPacket = egressPacket == nullptr
        ? nullptr
        : dynamic_cast<AckPacket*>(egressPacket->packet.get());
    EXPECT_NE(ackPacket, nullptr)
        << "the responder's answer should be an acknowledgment";
    return ackPacket == nullptr ? AckStatus::RESERVED
                                : ackPacket->getAckHeader().getAckStatus();
  }

  static AckStatus replyStatus(const std::unique_ptr<folly::IOBuf>& buf) {
    folly::io::Cursor cursor(buf.get());
    BaseHeader baseHeader(cursor);
    AckHeader ackHeader(cursor);
    return ackHeader.getAckStatus();
  }

  void expectReplyStatus(AckStatus expected, std::string reason) {
    EXPECT_CALL(*mockSocket_, write(_, _))
        .WillOnce([expected, reason = std::move(reason)](
                      const folly::SocketAddress&,
                      const std::unique_ptr<folly::IOBuf>& buf) {
          EXPECT_EQ(replyStatus(buf), expected) << reason;
          return buf->computeChainDataLength();
        });
  }

  void recordReplyStatuses(std::vector<AckStatus>& statuses) {
    EXPECT_CALL(*mockSocket_, write(_, _))
        .Times(AnyNumber())
        .WillRepeatedly([&statuses](
                            const folly::SocketAddress&,
                            const std::unique_ptr<folly::IOBuf>& buf) {
          statuses.push_back(replyStatus(buf));
          return buf->computeChainDataLength();
        });
  }
};

/*
 * Tests the HRNR (Host Receiver Not Ready) mechanism when the receiver
 * doesn't have a QP for the incoming packet.
 *
 * This test verifies that when the Receiver receives a data packet for a QP
 * that doesn't exist, it sends an HRNR response back to the sender.
 *
 * The test checks:
 * 1. The HRNR packet is sent back to the source address
 * 2. The HRNR packet has the correct fields set (AckStatus::HRNR)
 * 3. The HRNR packet has the correct backoff time exponent
 */
TEST_F(ReceiverTest, SendHrnrForMissingQp) {
  dstQp = 1138; // not existing
  auto dataPacket = buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn);

  // Expect a write call to the socket with an HRNR packet
  EXPECT_CALL(*mockSocket_, write(_, _))
      .WillOnce([&](const folly::SocketAddress& sockAddr,
                    const std::unique_ptr<folly::IOBuf>& buf) {
        // Parse the packet from the IOBuf
        folly::io::Cursor cursor(buf.get());
        BaseHeader baseHeader(cursor);

        // Verify it's an ACK packet with the right opcode
        EXPECT_TRUE(baseHeader.getOpcode().isAnAck());

        // Verify the base header fields
        EXPECT_EQ(baseHeader.getSrcQp(), dstQp);
        EXPECT_EQ(baseHeader.getDstQp(), srcQp);
        EXPECT_EQ(baseHeader.getFlowId(), flowId);
        // Read the ACK header
        AckHeader ackHeader(cursor);

        // Verify the ACK header fields
        EXPECT_EQ(ackHeader.getAckStatus(), AckStatus::HRNR);
        EXPECT_EQ(ackHeader.getCumulativeFsn(), fsn);
        EXPECT_EQ(ackHeader.getMaxRcvdFsn(), fsn);
        EXPECT_EQ(ackHeader.getCumulRespDeliveredMsn(), msn);
        EXPECT_EQ(ackHeader.getRnrBackoffTimeExp(), kHrnrBackoffTimeExp);
        EXPECT_EQ(ackHeader.getRateHints(), 0u)
            << "the rate hint is reserved on an HRNR, and a reserved field a "
               "later revision may define must leave here as zero";

        // Confirm sent toward the metaroce port.
        EXPECT_EQ(sockAddr.getPort(), kMetaRoceSendToPort);
        EXPECT_EQ(sockAddr.describe(), "[2001:db8::1]:2766");

        return buf->computeChainDataLength();
      });

  //   Simulate receiving the data packet
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);
}

TEST_F(ReceiverTest, InitQpSendsHrnrToTheIncomingSourceQp) {
  qpNumToQp_.wlock()->clear();
  ibvQpStorage.state = IBV_QPS_RESET;
  auto qp = std::make_unique<Qp>(
      dstQp, *retxTimer, *arbiter, executor, mrs, cq.get(), &ibvQpStorage);
  qp->setIbvQpState(IBV_QPS_INIT);
  ASSERT_EQ(ibvQpStorage.state, IBV_QPS_INIT)
      << "precondition: the destination QP is in INIT";
  const auto unconfiguredRemoteQp = qp->getRemoteQpNum();
  auto* const initQp = qp.get();
  qpNumToQp_.wlock()->emplace(dstQp, std::move(qp));

  for (const auto configuredRemoteQp : {unconfiguredRemoteQp, srcQp + 1}) {
    SCOPED_TRACE(configuredRemoteQp);
    ASSERT_NE(configuredRemoteQp, srcQp)
        << "precondition: the stored QP number differs from the initiator's";
    initQp->setRemoteQpNum(configuredRemoteQp);

    std::unique_ptr<folly::IOBuf> reply;
    EXPECT_CALL(*mockSocket_, write(_, _))
        .WillOnce([&reply](
                      const folly::SocketAddress&,
                      const std::unique_ptr<folly::IOBuf>& buf) {
          reply = buf->clone();
          return buf->computeChainDataLength();
        });
    mockReceiver_->simulateReceivePacket(
        buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn), kEcnECT0);

    ASSERT_TRUE(reply) << "the initiator needs an HRNR to back off until RTR";
    folly::io::Cursor cursor(reply.get());
    const BaseHeader baseHeader(cursor);
    ASSERT_TRUE(baseHeader.getOpcode().isAnAck())
        << "an HRNR must be encoded as an ACK packet";
    EXPECT_EQ(AckHeader(cursor).getAckStatus(), AckStatus::HRNR)
        << "the reply must keep the send eligible for retry after bring-up";
    EXPECT_EQ(baseHeader.getDstQp(), srcQp)
        << "the HRNR must reach the QP that sent the data";
    EXPECT_EQ(baseHeader.getSrcQp(), dstQp)
        << "the initiator must recognize the HRNR as coming from its peer";
  }
  EXPECT_EQ(mockReceiver_->receiver().getSrcQpMismatchDiscardCount(), 0)
      << "data that gets an HRNR is not discarded as a source-QP mismatch";
}

TEST_F(ReceiverTest, HrnrRepliesAdvertiseConfiguredBackoff) {
  gflags::FlagSaver flagSaver;
  ASSERT_FALSE(
      gflags::SetCommandLineOption(kHrnrBackoffTimeExpFlag, "5").empty())
      << "precondition: the responder can be configured to advertise 160 us";
  createReceiver();

  qpNumToQp_.wlock()->clear();
  ibvQpStorage.state = IBV_QPS_RESET;
  auto qp = std::make_unique<Qp>(
      dstQp, *retxTimer, *arbiter, executor, mrs, cq.get(), &ibvQpStorage);
  qp->setIbvQpState(IBV_QPS_INIT);
  qpNumToQp_.wlock()->emplace(dstQp, std::move(qp));

  std::vector<std::unique_ptr<folly::IOBuf>> replies;
  EXPECT_CALL(*mockSocket_, write(_, _))
      .Times(2)
      .WillRepeatedly([&replies](
                          const folly::SocketAddress&,
                          const std::unique_ptr<folly::IOBuf>& buf) {
        replies.push_back(buf->clone());
        return buf->computeChainDataLength();
      });
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn), kEcnECT0);
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(srcQp, dstQp + 1, flowId, fsn, msn), kEcnECT0);

  ASSERT_EQ(replies.size(), 2u)
      << "both the INIT QP and the missing QP must elicit backoff replies";
  for (const auto& reply : replies) {
    folly::io::Cursor cursor(reply.get());
    const BaseHeader baseHeader(cursor);
    SCOPED_TRACE(baseHeader.getSrcQp());
    ASSERT_TRUE(baseHeader.getOpcode().isAnAck())
        << "an HRNR backoff must travel in an ACK packet";
    const AckHeader ackHeader(cursor);
    EXPECT_EQ(ackHeader.getAckStatus(), AckStatus::HRNR)
        << "the peer can retry when its destination becomes ready";
    EXPECT_EQ(ackHeader.getRnrBackoffTimeExp(), 5)
        << "the peer must be told to wait for the configured duration";
  }
}

TEST(ReceiverFlagsTest, HrnrBackoffExponentRejectsReservedValues) {
  gflags::FlagSaver flagSaver;
  EXPECT_FALSE(
      gflags::SetCommandLineOption(kHrnrBackoffTimeExpFlag, "0").empty())
      << "a responder can advertise zero backoff";
  EXPECT_FALSE(
      gflags::SetCommandLineOption(kHrnrBackoffTimeExpFlag, "15").empty())
      << "a responder can advertise the largest defined backoff";
  EXPECT_TRUE(
      gflags::SetCommandLineOption(kHrnrBackoffTimeExpFlag, "16").empty())
      << "a responder must not advertise a reserved backoff encoding";
}

/*
 * Tests the NAK Flow ID Error mechanism when the receiver has a QP but
 * the flow ID in the incoming packet doesn't exist.
 *
 * This test verifies that when the Receiver receives a data packet for a QP
 * that exists but with a flow ID that doesn't exist, it sends a NAK with
 * AckStatus::NAK_FLOW_ID_ERROR back to the sender.
 *
 * The test checks:
 * 1. The NAK packet is sent back to the source address
 * 2. The NAK packet has the correct fields set (AckStatus::NAK_FLOW_ID_ERROR)
 * 3. The NAK packet has the correct FSN, MSN, and timestamp values
 */
TEST_F(ReceiverTest, SendNakForNonExistentFlow) {
  // Create a data packet for the existing QP but with non-existent flow ID (1)
  const uint16_t flowId = 1; // This flow doesn't exist (only flow 0 exists)
  auto dataPacket = buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn);

  // Expect a write call to the socket with a NAK Flow ID Error packet
  EXPECT_CALL(*mockSocket_, write(_, _))
      .WillOnce([&](const folly::SocketAddress& sockAddr,
                    const std::unique_ptr<folly::IOBuf>& buf) {
        // Parse the packet from the IOBuf
        folly::io::Cursor cursor(buf.get());
        BaseHeader baseHeader(cursor);

        // Verify it's an ACK packet with the right opcode
        EXPECT_TRUE(baseHeader.getOpcode().isAnAck());

        // Verify the base header fields
        EXPECT_EQ(baseHeader.getSrcQp(), dstQp);
        EXPECT_EQ(baseHeader.getDstQp(), srcQp);
        EXPECT_EQ(baseHeader.getFlowId(), flowId);

        // Read the ACK header
        AckHeader ackHeader(cursor);

        // Verify the ACK header fields
        EXPECT_EQ(ackHeader.getAckStatus(), AckStatus::NAK_FLOW_ID_ERROR);
        EXPECT_EQ(ackHeader.getCumulativeFsn(), fsn);
        EXPECT_EQ(ackHeader.getMaxRcvdFsn(), fsn);
        EXPECT_EQ(ackHeader.getRateHints(), 1u)
            << "a flow-ID NAK redefines the rate hint field as the flow count "
               "this responder supports, so zeroing it as reserved would "
               "withhold the one number the sender needs to recover";

        // Confirm sent toward the metaroce port.
        EXPECT_EQ(sockAddr.getPort(), kMetaRoceSendToPort);
        EXPECT_EQ(sockAddr.describe(), "[2001:db8::1]:2766");

        return buf->computeChainDataLength();
      });

  // Simulate receiving the data packet
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);
}

TEST_F(ReceiverTest, DataArrivingDuringSetupFlowsSendsHrnrNotFlowIdNak) {
  constexpr uint32_t kRaceQpn = 791;
  constexpr uint32_t kFlowCount = 64;
  constexpr uint16_t kLastFlow = kFlowCount - 1;
  constexpr int kIterations = 50;
  std::atomic<int> hrnrCount{0};
  std::atomic<int> flowIdNakCount{0};
  EXPECT_CALL(*mockSocket_, write(_, _))
      .WillRepeatedly([&](const folly::SocketAddress&,
                          const std::unique_ptr<folly::IOBuf>& buf) {
        const AckStatus status = replyStatus(buf);
        if (status == AckStatus::HRNR) {
          hrnrCount.fetch_add(1, std::memory_order_relaxed);
        } else if (status == AckStatus::NAK_FLOW_ID_ERROR) {
          flowIdNakCount.fetch_add(1, std::memory_order_relaxed);
        }
        return buf->computeChainDataLength();
      });

  for (int i = 0; i < kIterations; ++i) {
    SCOPED_TRACE(i);
    LimitedTestSender mockSender(*arbiter, mockUDPSocketMaker);
    mockSender.setLimitNumSockets(2);
    struct ibv_qp raceIbvQp{};
    auto raceQp = std::make_unique<Qp>(
        kRaceQpn, *retxTimer, *arbiter, executor, mrs, cq.get(), &raceIbvQp);
    raceQp->setIbvQpState(IBV_QPS_INIT);
    raceQp->setMtu(4096);
    raceQp->addPortPair(
        folly::IPAddress("fc00::1"), folly::IPAddress("fc00::101"));
    raceQp->setRemoteQpNum(srcQp);
    const bool configured =
        raceQp->getTag(kMetaRoceInitialTag)
            ->setReceiveSequenceNumbers(
                {.nextMsn = kFixtureCdmsn + 1, .nextCsn = kFixtureRxCsn});
    ASSERT_TRUE(configured)
        << "precondition: the queue pair must hold the sequencing the "
           "packets are written against";
    auto congestionController =
        std::make_unique<NiceMock<MockCongestionController>>();
    ON_CALL(*congestionController, getAvailableWindowSize(_))
        .WillByDefault(Return(100));
    raceQp->setCongestionController(std::move(congestionController));
    auto* qpRawPtr = raceQp.get();
    qpNumToQp_.wlock()->emplace(kRaceQpn, std::move(raceQp));

    std::atomic<bool> setupDone{false};
    std::thread setup([&] {
      qpRawPtr->setupFlows(kFlowCount, kFlowCount, mockSender);
      qpRawPtr->setIbvQpState(IBV_QPS_RTR);
      setupDone.store(true, std::memory_order_relaxed);
    });
    std::thread reader([&] {
      while (!setupDone.load(std::memory_order_relaxed)) {
        mockReceiver_->simulateReceivePacket(
            buildTestDataPacket(srcQp, kRaceQpn, kLastFlow, fsn, msn),
            kEcnECT0);
      }
    });
    setup.join();
    reader.join();
    EXPECT_EQ(qpRawPtr->getNumRxFlows(), kFlowCount)
        << "setup must publish every receive flow it was asked to build";
    EXPECT_NE(qpRawPtr->getRxFlowById(kLastFlow), nullptr)
        << "the last receive flow must be reachable once setup completes";
    qpNumToQp_.wlock()->erase(kRaceQpn);
  }
  EXPECT_EQ(flowIdNakCount.load(std::memory_order_relaxed), 0)
      << "a flow-ID NAK during setup disables a flow that is about to exist "
         "on the sender, whose repathed frames the receiver then sees twice";
  EXPECT_GT(hrnrCount.load(std::memory_order_relaxed), 0)
      << "at least one packet must land during setup, or the race was not "
         "exercised";
}

TEST_F(ReceiverTest, AnAckForAFlowTheQpDoesNotHaveIsDropped) {
  gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_single_owner_tx = false;
  qpNumToQp_.wlock()->clear();
  buildQp();
  Qp* const qp = qpNumToQp_.rlock()->at(dstQp).get();
  ASSERT_FALSE(qp->usesSingleOwnerRxRing())
      << "precondition: the receiver applies each ack itself, so the receive "
         "path reaches the flow lookup";
  ASSERT_EQ(qp->getRemoteActivePortSet(), 0)
      << "precondition: the QP knows of no active remote port, so an applied "
         "ack would change the set";

  receiveAck(
      qp->getNumTxFlows(),
      AckHeader::AckHeaderBuilder()
          .setCumulativeFsn(0)
          .setMaxRcvdFsn(0)
          .setAckStatus(AckStatus::ACK)
          .setActivePortSet(1)
          .setTimestamp(0)
          .build());

  EXPECT_EQ(qp->getRemoteActivePortSet(), 0)
      << "an ack for a flow the QP lacks fails packet validation, so the QP "
         "should drop it without aborting and change no transmit state";
}

TEST_F(ReceiverTest, ANonAdvancingAckCanUpdateTheActivePortSet) {
  gflags::FlagSaver flagSaver;
  // The age criterion discards only with the slow-receiver allowance off.
  FLAGS_libsoftmetaroce_slow_receiver = false;
  constexpr uint16_t kBothRemotePortsActive = 0x3;
  constexpr uint16_t kReportedPortSet = 0x1;
  constexpr uint16_t kFrames = 3;

  // An in-order ack whose CumulativeFSN and MaxFSN are both `fsn`.
  auto ack = [](uint16_t sendMsn, uint16_t fsn, uint16_t activePortSet) {
    return AckHeader::AckHeaderBuilder()
        .setTag(kMetaRoceInitialTag)
        .setAckStatus(AckStatus::ACK)
        .setCumulativeFsn(fsn)
        .setMaxRcvdFsn(fsn)
        .setCumulRespDeliveredMsn(static_cast<uint16_t>(sendMsn - 1))
        .setActivePortSet(activePortSet)
        .setTimestamp(0);
  };

  // Each case's ack restates snd.una - 1 as both FSNs, acknowledging no data,
  // and reports remote port 1 down.
  struct NonAdvancingAck {
    std::string_view discardedAs;
    uint32_t echoedTimestampNs;
  };
  const std::vector<NonAdvancingAck> nonAdvancingAcks{
      {"stale", 0},
      {"older than the age limit", getNowNs() - 2 * kOneSecondNs},
  };

  for (const bool singleOwner : {false, true}) {
    for (const NonAdvancingAck& nonAdvancingAck : nonAdvancingAcks) {
      SCOPED_TRACE(
          ::testing::Message() << "singleOwner=" << singleOwner << ": "
                               << nonAdvancingAck.discardedAs);
      FLAGS_libsoftmetaroce_single_owner_tx = singleOwner;
      qpNumToQp_.wlock()->clear();
      buildQp(
          /*sharedReceiveQueue=*/nullptr,
          mockUDPSocketMaker,
          /*socketLimit=*/2,
          /*rxFlowCount=*/1,
          /*remotePortCount=*/2);
      Qp* const qp = qpNumToQp_.rlock()->at(dstQp).get();
      ASSERT_EQ(qp->usesSingleOwnerRxRing(), singleOwner)
          << "precondition: the receiver applies each ack itself or hands it "
             "to the sender, as the flag selects";
      auto congestionController =
          std::make_unique<NiceMock<MockCongestionController>>();
      ON_CALL(*congestionController, getAvailableWindowSize(_))
          .WillByDefault(Return(100));
      qp->setCongestionController(std::move(congestionController));
      // Stand in for the sender's visit, which applies an ack the receiver
      // handed off.
      auto receiveAndApply = [this, qp](const AckHeader& ackHeader) {
        receiveAck(flowId, ackHeader);
        qp->applyHandedOffAcks();
      };

      auto tag = qp->getTag(kMetaRoceInitialTag);
      const uint16_t sendMsn = tag->getNextMsn();
      std::vector<char> payload(kFrames * qp->getMtu());
      postToTag(
          *tag,
          std::make_unique<SendWqe>(
              /*workReqId=*/7, oneSge(payload), qp->getMtu()),
          qp->getMtu());
      std::optional<uint16_t> firstFsn;
      for (uint16_t i = 0; i < kFrames; ++i) {
        auto egress = qp->getNextPacketToSend();
        ASSERT_NE(egress, nullptr) << "precondition: the send puts all "
                                   << kFrames << " frames on the wire";
        const auto* dataPacket =
            dynamic_cast<DataPacket*>(egress->packet.get());
        ASSERT_NE(dataPacket, nullptr);
        firstFsn = firstFsn.value_or(dataPacket->getDataHeader().getFsn());
      }

      // The first frame is acknowledged, so snd.una - 1 is its fsn.
      receiveAndApply(ack(sendMsn, *firstFsn, kBothRemotePortsActive).build());
      ASSERT_EQ(qp->getRemoteActivePortSet(), kBothRemotePortsActive)
          << "precondition: both remote ports are active, so a port set "
             "reporting one down changes the set";

      receiveAndApply(ack(sendMsn, *firstFsn, kReportedPortSet)
                          .setTimestamp(nonAdvancingAck.echoedTimestampNs)
                          .build());
      EXPECT_EQ(qp->getRemoteActivePortSet(), kReportedPortSet)
          << "the sender applies the active port set of an ack that "
             "acknowledges no data, though it discards the ack as "
          << nonAdvancingAck.discardedAs
          << ", so a peer can report a port down without acknowledging data";
    }
  }
}

TEST_F(ReceiverTest, APacketFromAnotherSourceQpIsDiscardedSilently) {
  constexpr uint32_t kSize = 64;
  char recvBuffer[kSize] = {};
  postReceiveWqe(recvBuffer, kSize);
  char payload[kSize];
  std::memset(payload, 'S', kSize);

  EXPECT_CALL(*mockSocket_, write(_, _)).Times(0);

  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp + 1,
          dstQp,
          flowId,
          fsn,
          msn,
          /*tag=*/0,
          /*posn=*/0,
          payload,
          kSize),
      kEcnECT0);

  {
    auto lockedMap = qpNumToQp_.rlock();
    EXPECT_EQ(
        lockedMap->at(dstQp)->getRxFlowById(flowId)->getNextAckToSend(),
        nullptr)
        << "the responder should not acknowledge a packet from a queue pair "
           "it is not connected to";
  }
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "the responder should deliver nothing from that packet";
  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "the responder should leave the queue pair running";
  EXPECT_EQ(mockReceiver_->receiver().getSrcQpMismatchDiscardCount(), 1)
      << "the responder discards this without a reply, so the count is how a "
         "stale or misdirected peer sending here can be found";

  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          /*tag=*/0,
          /*posn=*/0,
          payload,
          kSize),
      kEcnECT0);
  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "the same fsn from the connected queue pair should still be "
         "delivered, so the discarded packet consumed none of the flow's or "
         "the message's state";
  EXPECT_EQ(std::memcmp(recvBuffer, payload, kSize), 0)
      << "the responder should scatter the connected queue pair's data";
  EXPECT_EQ(mockReceiver_->receiver().getSrcQpMismatchDiscardCount(), 1)
      << "a packet from the connected queue pair should not be counted as "
         "discarded";
}

TEST_F(ReceiverTest, APacketWithANonzeroVersionIsDiscardedAndCounted) {
  constexpr uint32_t kSize = 64;
  char recvBuffer[kSize] = {};
  postReceiveWqe(recvBuffer, kSize);
  char payload[kSize];
  std::memset(payload, 'V', kSize);

  EXPECT_CALL(*mockSocket_, write(_, _)).Times(0);

  auto versionedPacket = buildTestDataPacket(
      srcQp, dstQp, flowId, fsn, msn, /*tag=*/0, /*posn=*/0, payload, kSize);
  versionedPacket->getBaseHeader().setVersion(1);
  mockReceiver_->simulateReceivePacket(std::move(versionedPacket), kEcnECT0);

  EXPECT_EQ(mockReceiver_->receiver().getUnsupportedVersionDiscardCount(), 1)
      << "A packet with a nonzero version must be counted";
  {
    auto lockedMap = qpNumToQp_.rlock();
    EXPECT_EQ(
        lockedMap->at(dstQp)->getRxFlowById(flowId)->getNextAckToSend(),
        nullptr)
        << "the responder should not acknowledge a packet of a version it "
           "does not implement";
  }
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "the responder should deliver nothing from that packet";
  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "the responder should leave the queue pair running";

  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          /*tag=*/0,
          /*posn=*/0,
          payload,
          kSize),
      kEcnECT0);
  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "the same fsn at version zero should still be delivered, so the "
         "discarded packet consumed none of the flow's or the message's state";
  EXPECT_EQ(mockReceiver_->receiver().getUnsupportedVersionDiscardCount(), 1)
      << "a version-zero packet should not be counted as discarded";
}

TEST_F(ReceiverTest, AReadOfARegionWithoutRemoteReadGetsAnAddressNak) {
  constexpr uint32_t kSize = 64;
  char region[kSize] = {};
  auto* mr = mrs.reg_mr(
      nullptr, region, kSize, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(mr, nullptr);

  expectReplyStatus(
      AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR,
      "a read of a region without remote read access must be refused");
  mockReceiver_->simulateReceivePacket(
      buildTestReadRequestPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          reinterpret_cast<uint64_t>(region),
          mr->rkey,
          kSize),
      kEcnECT0);
}

/*
 * Tests the NAK Address Error mechanism.
 */
TEST_F(ReceiverTest, SendNakAddressError) {
  uint64_t remoteAddr = 1; // bad
  uint32_t remoteKey = 1;
  char buffer[20] = {};
  auto dataPacket = buildTestWritePacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      remoteAddr,
      remoteKey,
      buffer,
      sizeof(buffer));
  const uint8_t sentTag = dataPacket->getDataHeader().getTag();

  // Expect a write call to the socket with an address error NAK packet
  EXPECT_CALL(*mockSocket_, write(_, _))
      .WillOnce([&](const folly::SocketAddress& sockAddr,
                    const std::unique_ptr<folly::IOBuf>& buf) {
        // Parse the packet from the IOBuf
        folly::io::Cursor cursor(buf.get());
        BaseHeader baseHeader(cursor);

        // Verify it's an ACK packet with the right opcode
        EXPECT_TRUE(baseHeader.getOpcode().isAnAck());

        // Verify the base header fields
        EXPECT_EQ(baseHeader.getSrcQp(), dstQp);
        EXPECT_EQ(baseHeader.getDstQp(), srcQp);
        EXPECT_EQ(baseHeader.getFlowId(), flowId);

        // Read the ACK header
        AckHeader ackHeader(cursor);

        // Verify the ACK header fields
        EXPECT_EQ(
            ackHeader.getAckStatus(),
            AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR);
        EXPECT_EQ(ackHeader.getCumulativeFsn(), fsn);
        EXPECT_EQ(ackHeader.getMaxRcvdFsn(), fsn);

        EXPECT_EQ(ackHeader.getCumulRespDeliveredMsn(), msn)
            << "spec 8.5.5: on a NAK this field carries the msn of the errored "
               "message rather than a cumulative value";
        EXPECT_EQ(ackHeader.getTag(), sentTag)
            << "spec 8.5.5: a NAK reporting an errored msn must carry that "
               "message's tag";

        // Confirm sent toward the metaroce port.
        EXPECT_EQ(sockAddr.getPort(), kMetaRoceSendToPort);
        EXPECT_EQ(sockAddr.describe(), "[2001:db8::1]:2766");

        return buf->computeChainDataLength();
      });

  // Simulate receiving the data packet
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);
}

/*
 * A request that fails validation puts its own tag in error. Its sends stay
 * alive until the sender marks them failing: the tx tracker holds raw pointers
 * to those requests, so freeing one here leaves the frame it is carrying
 * pointing to a dead work request.
 */
TEST_F(ReceiverTest, ValidationFailureLeavesTheTrackedSendWqeAlive) {
  auto* qp = qpNumToQp_.rlock()->at(dstQp).get();
  auto* txFlow = qp->getTxFlowById(flowId);
  ASSERT_NE(txFlow, nullptr);

  // A send from this tag is already on the wire.
  std::array<char, 4096> payload{};
  auto sendWqe = std::make_unique<SendWqe>(
      /*workReqId=*/7, oneSge(payload), qp->getMtu());
  Wqe* inFlightWqe = sendWqe.get();
  auto tag = qp->getTag(kMetaRoceInitialTag);
  postToTag(*tag, std::move(sendWqe), qp->getMtu());
  auto& txState = txFlow->getTxState();
  txState.tracker.emplace_back(
      PacketId(
          inFlightWqe,
          kMetaRoceInitialTag,
          inFlightWqe->allocateNextPosn(),
          qp->getMtu()),
      Flow::FsnState::UNACKED);
  txState.sndNxt = txState.sndUna + 1;

  expectReplyStatus(
      AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR,
      "a write targeting an unregistered memory region must be refused");
  mockReceiver_->simulateReceivePacket(
      buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          /*remoteAddress=*/1,
          /*remoteKey=*/1,
          payload.data(),
          20),
      kEcnECT0);

  EXPECT_TRUE(tag->isInErrorState())
      << "a request that fails validation must put its own tag in error";
  // Ownership first: the dereference below is only safe while the tag still
  // holds the work request, so a failure here has to stop the test.
  ASSERT_EQ(tag->getNumPendingWqes(), 1)
      << "the tag must still own the send the tracker points to; freeing it "
         "here leaves that frame pointing to freed memory";
  EXPECT_EQ(txState.tracker.size(), 1u)
      << "the shared tx tracker must keep the frame it is carrying; clearing "
         "it strands that packet with no entry left to acknowledge it";
  EXPECT_FALSE(inFlightWqe->isFailing())
      << "an unrelated send is not this thread's to write: its posn state is "
         "the sender's, and this runs on the receive path";

  // Stand in for the sender's arbiter visit.
  std::ignore = qp->getNextPacketToSend();

  EXPECT_TRUE(inFlightWqe->isFailing())
      << "the sender marks it failing, rather than completing it, since its "
         "packet may still be on the wire";
  EXPECT_EQ(txState.tracker.size(), 1u)
      << "marking the work failing must not retire its frame; only an ack for "
         "that frame or the retransmission scan may";
}

/*
 * The retransmission timer can fire between the validation failure and the
 * sender's visit. The failure is driven through the receive path, so the scan
 * meets the work requests that path really left behind -- which is what
 * catches a receiver that freed the ones the tracker still points to.
 */
TEST_F(ReceiverTest, AnRtoBeforeTheSendersVisitAbandonsTheErroredTagsFrame) {
  auto* qp = qpNumToQp_.rlock()->at(dstQp).get();
  auto* txFlow = qp->getTxFlowById(flowId);
  ASSERT_NE(txFlow, nullptr);

  // A send from this tag is already on the wire.
  std::array<char, 4096> payload{};
  auto sendWqe = std::make_unique<SendWqe>(
      /*workReqId=*/7, oneSge(payload), qp->getMtu());
  Wqe* inFlightWqe = sendWqe.get();
  auto tag = qp->getTag(kMetaRoceInitialTag);
  postToTag(*tag, std::move(sendWqe), qp->getMtu());
  auto& txState = txFlow->getTxState();
  txState.tracker.emplace_back(
      PacketId(
          inFlightWqe,
          kMetaRoceInitialTag,
          inFlightWqe->allocateNextPosn(),
          qp->getMtu()),
      Flow::FsnState::UNACKED);
  txState.sndNxt = txState.sndUna + 1;
  const uint16_t sndUnaBefore = txState.sndUna;

  expectReplyStatus(
      AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR,
      "a write targeting an unregistered memory region must be refused");
  mockReceiver_->simulateReceivePacket(
      buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          /*remoteAddress=*/1,
          /*remoteKey=*/1,
          payload.data(),
          20),
      kEcnECT0);
  ASSERT_TRUE(tag->isInErrorState())
      << "the failure has to have reached the tag for the window under test to "
         "exist at all";
  ASSERT_FALSE(inFlightWqe->isFailing())
      << "and the sender must not have visited yet, or the scan would be "
         "reading the work request's own state rather than the tag's";

  const auto retxCount = txFlow->prepareRetxPacketsIfAny(/*isRtoEvent=*/true);

  EXPECT_EQ(retxCount, 0)
      << "the tag's work is about to be failed, so its frame must not go "
         "back on the wire for a message the client is being told failed";
  EXPECT_EQ(txState.sndUna, sndUnaBefore + 1)
      << "and the frame has to retire off the head of the window, or the "
         "work request waits on an acknowledgement no one is going to send";
  EXPECT_TRUE(txState.tracker.empty())
      << "which leaves no entry behind it in the tracker";

  // The sender's visit follows.
  std::ignore = qp->getNextPacketToSend();

  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "with its last frame retired the work request must report, since "
         "failing it is only useful if the client hears about it";
}

/*
 * A write-with-immediate spans two packets, and the requestor describes them
 * inconsistently: the first arrives as a plain WRITE, which makes the responder
 * create a virtual receive for the message, and the second arrives as
 * WRITE_IMM_P, which reports on a receive the client posted. One message cannot
 * be both, and the second packet must not be applied to the WQE the first
 * created.
 */
TEST_F(ReceiverTest, AWriteThenWriteWithImmediateOnOneMsnIsRejected) {
  // Two MTUs, so the region covers the whole message the packets describe and
  // the responder has no address error to reject them for instead.
  constexpr uint32_t kRecvBufferSize = 2 * 4096;
  char recvBuffer[kRecvBufferSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  auto* mr = mrs.reg_mr(
      nullptr,
      recvBuffer,
      kRecvBufferSize,
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(mr, nullptr)
      << "the write has to target a registered region, or the responder "
         "rejects it for an address error before reaching the check under test";

  // A full MTU: a packet that is not the message's last must carry one, or the
  // responder rejects it for its length before reaching the check under test.
  std::array<char, 4096> payload{};
  auto* qp = qpNumToQp_.rlock()->at(dstQp).get();
  auto tag = qp->getTag(kMetaRoceInitialTag);

  // The message's first packet, carrying the opcode of a plain write.
  mockReceiver_->simulateReceivePacket(
      buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          reinterpret_cast<uint64_t>(recvBuffer),
          mr->rkey,
          payload.data(),
          payload.size(),
          BaseHeader::Opcode::OperationType::WRITE,
          /*posn=*/0,
          /*maybeImmData=*/std::nullopt,
          /*messageLength=*/2 * qp->getMtu()),
      kEcnECT0);
  ASSERT_FALSE(tag->isInErrorState())
      << "a plain write is well formed on its own, so the tag has to still be "
         "running for the second packet to be what fails it";

  // The second packet claims the same message is a write with immediate.
  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "one message cannot be both a plain write and a write with immediate");
  mockReceiver_->simulateReceivePacket(
      buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          fsn + 1,
          msn,
          reinterpret_cast<uint64_t>(recvBuffer),
          mr->rkey,
          payload.data(),
          payload.size(),
          BaseHeader::Opcode::OperationType::WRITE_IMM_P,
          /*posn=*/1,
          /*maybeImmData=*/0xABCD,
          /*messageLength=*/2 * qp->getMtu()),
      kEcnECT0);

  EXPECT_TRUE(tag->isInErrorState())
      << "the responder must reject a requestor that describes one message two "
         "ways, rather than applying the immediate to the receive the first "
         "packet invented";
}

TEST_F(ReceiverTest, ASendOrWriteOnAReadWithImmediatesMsnIsRefused) {
  constexpr uint32_t kMtu = 4096;
  struct FollowOn {
    const char* name;
    BaseHeader::Opcode::OperationType opType;
  };
  constexpr std::array<FollowOn, 3> kFollowOns{{
      {"SEND", BaseHeader::Opcode::OperationType::SEND},
      {"WRITE", BaseHeader::Opcode::OperationType::WRITE},
      {"WRITE_IMM_P", BaseHeader::Opcode::OperationType::WRITE_IMM_P},
  }};

  std::vector<char> readSource(kMtu, 0);
  auto* readMr = mrs.reg_mr(
      nullptr, readSource.data(), readSource.size(), IBV_ACCESS_REMOTE_READ);
  ASSERT_NE(readMr, nullptr);
  std::vector<char> writeTarget(kMtu, 0);
  auto* writeMr = mrs.reg_mr(
      nullptr,
      writeTarget.data(),
      writeTarget.size(),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(writeMr, nullptr);
  std::vector<char> payload(kMtu, '\xAA');

  std::vector<AckStatus> replies;
  recordReplyStatuses(replies);

  for (const uint32_t receiveSize : {64u, 0u}) {
    for (const FollowOn& followOn : kFollowOns) {
      SCOPED_TRACE(
          ::testing::Message()
          << "a " << receiveSize << "-byte receive, then a " << followOn.name);
      qpNumToQp_.wlock()->clear();
      buildQp();
      replies.clear();
      std::vector<char> receiveAndBeyond(receiveSize + kMtu, 0);
      postReceiveWqe(
          receiveSize == 0 ? nullptr : receiveAndBeyond.data(), receiveSize);
      auto* tag = qpNumToQp_.rlock()->at(dstQp)->getTag(kMetaRoceInitialTag);
      ASSERT_NE(tag, nullptr);

      mockReceiver_->simulateReceivePacket(
          buildTestWritePacket(
              srcQp,
              dstQp,
              flowId,
              fsn,
              msn,
              reinterpret_cast<uint64_t>(readSource.data()),
              readMr->rkey,
              /*payload=*/nullptr,
              /*length=*/0,
              BaseHeader::Opcode::OperationType::READ_IMM_P,
              /*posn=*/0,
              /*maybeImmData=*/0xABCD,
              /*messageLength=*/kMtu,
              /*una=*/std::nullopt,
              /*csn=*/kFixtureRxCsn),
          kEcnECT0);
      ASSERT_TRUE(replies.empty() && !tag->isInErrorState())
          << "precondition: the responder accepts the read with immediate, "
             "which binds the posted receive";

      std::unique_ptr<DataPacket> followOnPacket =
          followOn.opType == BaseHeader::Opcode::OperationType::SEND
          ? buildTestDataPacket(
                srcQp,
                dstQp,
                flowId,
                fsn + 1,
                msn,
                kMetaRoceInitialTag,
                /*posn=*/0,
                payload.data(),
                kMtu,
                followOn.opType)
          : buildTestWritePacket(
                srcQp,
                dstQp,
                flowId,
                fsn + 1,
                msn,
                reinterpret_cast<uint64_t>(writeTarget.data()),
                writeMr->rkey,
                payload.data(),
                kMtu,
                followOn.opType,
                /*posn=*/0,
                BaseHeader::Opcode(followOn.opType).hasImmData()
                    ? std::optional<uint32_t>{0xABCD}
                    : std::nullopt,
                /*messageLength=*/std::nullopt,
                /*una=*/std::nullopt,
                /*csn=*/kFixtureRxCsn);
      mockReceiver_->simulateReceivePacket(std::move(followOnPacket), kEcnECT0);

      EXPECT_EQ(replies, std::vector<AckStatus>{AckStatus::NAK_INVALID_REQUEST})
          << "the receive reports on the read, so the responder must reject "
             "a send's or write's packet on the read's msn";
      EXPECT_TRUE(tag->isInErrorState())
          << "the responder must fail the tag, so the client learns from the "
             "flushed receive that its message did not complete";
      if (receiveSize != 0) {
        EXPECT_TRUE(
            std::all_of(
                receiveAndBeyond.begin() + receiveSize,
                receiveAndBeyond.end(),
                [](char byte) { return byte == 0; }))
            << "the responder must write no byte past the posted receive; "
               "that memory belongs to the client, outside any region it "
               "registered";
      }
    }
  }
}

TEST_F(
    ReceiverTest,
    AReadWithImmediateOnAnotherReadWithImmediatesMsnIsRefused) {
  constexpr uint32_t kMtu = 4096;
  postReceiveWqe(/*buffer=*/nullptr, /*bufferSize=*/0);
  std::vector<char> readSource(kMtu, 0);
  auto* readMr = mrs.reg_mr(
      nullptr, readSource.data(), readSource.size(), IBV_ACCESS_REMOTE_READ);
  ASSERT_NE(readMr, nullptr);
  auto* tag = qpNumToQp_.rlock()->at(dstQp)->getTag(kMetaRoceInitialTag);
  ASSERT_NE(tag, nullptr);

  std::vector<AckStatus> replies;
  recordReplyStatuses(replies);

  mockReceiver_->simulateReceivePacket(
      buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          reinterpret_cast<uint64_t>(readSource.data()),
          readMr->rkey,
          /*payload=*/nullptr,
          /*length=*/0,
          BaseHeader::Opcode::OperationType::READ_IMM_P,
          /*posn=*/0,
          /*maybeImmData=*/0xABCD,
          /*messageLength=*/kMtu,
          /*una=*/std::nullopt,
          /*csn=*/kFixtureRxCsn),
      kEcnECT0);
  ASSERT_TRUE(replies.empty() && !tag->isInErrorState())
      << "precondition: the responder accepts the read with immediate, which "
         "binds the posted receive";

  mockReceiver_->simulateReceivePacket(
      buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          fsn + 1,
          msn,
          reinterpret_cast<uint64_t>(readSource.data()),
          readMr->rkey,
          /*payload=*/nullptr,
          /*length=*/0,
          BaseHeader::Opcode::OperationType::READ_IMM_P,
          /*posn=*/0,
          /*maybeImmData=*/0xABCD,
          /*messageLength=*/kMtu,
          /*una=*/std::nullopt,
          /*csn=*/kFixtureRxCsn),
      kEcnECT0);

  EXPECT_EQ(replies, std::vector<AckStatus>{AckStatus::NAK_INVALID_REQUEST})
      << "the msn already belongs to the first read with immediate, so the "
         "requester learns the second one is refused";
  EXPECT_TRUE(tag->isInErrorState())
      << "the responder must fail the tag rather than give the first read "
         "with immediate's receive to a second one";
}

TEST_F(
    ReceiverTest,
    AReadWithImmediateOnASendOrWriteWithImmediatesMsnIsRefused) {
  constexpr uint32_t kMtu = 4096;
  constexpr uint32_t kFullPacketPlus64Bytes = kMtu + 64;
  struct FirstOperation {
    const char* name;
    BaseHeader::Opcode::OperationType firstPacket;
    BaseHeader::Opcode::OperationType lastPacket;
  };
  constexpr std::array<FirstOperation, 2> kFirstOperations{{
      {"SEND",
       BaseHeader::Opcode::OperationType::SEND,
       BaseHeader::Opcode::OperationType::SEND},
      {"WRITE_IMM",
       BaseHeader::Opcode::OperationType::WRITE_IMM,
       BaseHeader::Opcode::OperationType::WRITE_IMM_P},
  }};

  std::vector<char> readSource(2 * kMtu, 0);
  auto* readMr = mrs.reg_mr(
      nullptr, readSource.data(), readSource.size(), IBV_ACCESS_REMOTE_READ);
  ASSERT_NE(readMr, nullptr);
  std::vector<char> payload(kMtu, '\xAA');

  std::vector<AckStatus> replies;
  recordReplyStatuses(replies);

  for (const FirstOperation& first : kFirstOperations) {
    SCOPED_TRACE(first.name);
    qpNumToQp_.wlock()->clear();
    buildQp();
    replies.clear();
    std::vector<char> receiveAndBeyond(kFullPacketPlus64Bytes + kMtu, 0);
    const bool isSend =
        first.firstPacket == BaseHeader::Opcode::OperationType::SEND;
    // A write with immediate scatters to its own registered region and takes
    // a zero-length receive only to report on it.
    uint32_t writeKey = 0;
    if (isSend) {
      postReceiveWqe(receiveAndBeyond.data(), kFullPacketPlus64Bytes);
    } else {
      postReceiveWqe(/*buffer=*/nullptr, /*bufferSize=*/0);
      auto* writeMr = mrs.reg_mr(
          nullptr,
          receiveAndBeyond.data(),
          kFullPacketPlus64Bytes,
          IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
      ASSERT_NE(writeMr, nullptr);
      writeKey = writeMr->rkey;
    }
    auto buildFirstOperationPacket =
        [this, isSend, writeKey, &payload, &receiveAndBeyond](
            uint16_t packetFsn,
            BaseHeader::Opcode::OperationType opType,
            uint16_t posn) -> std::unique_ptr<DataPacket> {
      if (isSend) {
        return buildTestDataPacket(
            srcQp,
            dstQp,
            flowId,
            packetFsn,
            msn,
            kMetaRoceInitialTag,
            posn,
            payload.data(),
            kMtu,
            opType);
      }
      return buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          packetFsn,
          msn,
          reinterpret_cast<uint64_t>(receiveAndBeyond.data()),
          writeKey,
          payload.data(),
          kMtu,
          opType,
          posn,
          BaseHeader::Opcode(opType).hasImmData()
              ? std::optional<uint32_t>{0xABCD}
              : std::nullopt,
          /*messageLength=*/static_cast<int>(kFullPacketPlus64Bytes),
          /*una=*/std::nullopt,
          /*csn=*/kFixtureRxCsn);
    };
    auto* tag = qpNumToQp_.rlock()->at(dstQp)->getTag(kMetaRoceInitialTag);
    ASSERT_NE(tag, nullptr);

    mockReceiver_->simulateReceivePacket(
        buildFirstOperationPacket(fsn, first.firstPacket, /*posn=*/0),
        kEcnECT0);
    ASSERT_TRUE(replies.empty() && !tag->isInErrorState())
        << "precondition: the responder accepts the first packet, which binds "
           "the posted receive";

    mockReceiver_->simulateReceivePacket(
        buildTestWritePacket(
            srcQp,
            dstQp,
            flowId,
            fsn + 1,
            msn,
            reinterpret_cast<uint64_t>(readSource.data()),
            readMr->rkey,
            /*payload=*/nullptr,
            /*length=*/0,
            BaseHeader::Opcode::OperationType::READ_IMM_P,
            /*posn=*/0,
            /*maybeImmData=*/0xABCD,
            /*messageLength=*/2 * kMtu,
            /*una=*/std::nullopt,
            /*csn=*/kFixtureRxCsn),
        kEcnECT0);
    EXPECT_EQ(replies, std::vector<AckStatus>{AckStatus::NAK_INVALID_REQUEST})
        << "the receive reports on the first operation, so the responder must "
           "reject a read with immediate on that operation's msn";
    EXPECT_TRUE(tag->isInErrorState())
        << "the responder must fail the tag, so the client learns from the "
           "flushed receive that its message did not complete";

    mockReceiver_->simulateReceivePacket(
        buildFirstOperationPacket(fsn + 2, first.lastPacket, /*posn=*/1),
        kEcnECT0);
    EXPECT_TRUE(
        std::all_of(
            receiveAndBeyond.begin() + kFullPacketPlus64Bytes,
            receiveAndBeyond.end(),
            [](char byte) { return byte == 0; }))
        << "the responder must write no byte past the message's destination; "
           "that memory belongs to the client, outside any region it "
           "registered";
  }
}

/*
 * Tests that when a WRITE packet arrives with a message length that exceeds
 * the registered memory region, the receiver generates a
 * NAK_ADDRESS_INVALID_ACCESS_ERROR and transitions the QP to error state.
 */
TEST_F(ReceiverTest, SendNakAddressErrorForWritePosnOutOfRange) {
  // Register a memory region of 4096 bytes (one MTU).
  char regionBuffer[4096] = {};
  auto* mr = mrs.reg_mr(
      nullptr,
      regionBuffer,
      sizeof(regionBuffer),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(mr, nullptr);

  // Message length of 8192 requires 2 posns at 4096-byte MTU, but the
  // registered region is only 4096 bytes — posn 1 is out of range.
  constexpr int kMessageLength = 8192;
  std::vector<char> payload(kMessageLength, 0);
  auto dataPacket = buildTestWritePacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      (uint64_t)regionBuffer,
      mr->rkey,
      payload.data(),
      kMessageLength);

  expectReplyStatus(
      AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR,
      "a write past the end of the registered region must be refused");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state when a WRITE targets memory "
         "beyond the registered region";
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "flush should not produce spurious completions when no WQEs are pending";
}

/*
 * Tests that when a SEND packet arrives with a posn whose byte offset exceeds
 * the posted receive WQE's buffer, the receiver generates a
 * NAK_INVALID_REQUEST (spec 5.5) and transitions the QP to error state.
 */
TEST_F(ReceiverTest, SendNakInvalidRequestForSendPosnOutOfRange) {
  constexpr uint32_t kRecvBufferSize = 100;
  char recvBuffer[kRecvBufferSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  // Posn 1 at MTU 4096 starts at byte offset 4096, far beyond 100 bytes.
  constexpr uint16_t kOutOfRangePosn = 1;
  auto dataPacket = buildTestDataPacket(
      srcQp, dstQp, flowId, fsn, msn, /*tag=*/0, kOutOfRangePosn);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "a send posn that starts beyond the posted receive buffer must be "
      "rejected");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state when a SEND posn exceeds "
         "the receive WQE buffer";
  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "the pending receive WQE should be flushed on length error";
  auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.status, kWrFlushErr)
      << "flushed WQE should complete with flush error status";
  EXPECT_EQ(cqe.workReqId, 42)
      << "flushed completion should correspond to the posted receive WQE";
}

/*
 * Tests that when a SEND packet carries a payload larger than the posted
 * receive WQE buffer, the receiver generates a NAK_INVALID_REQUEST (spec 5.5)
 * and transitions the QP to error state.
 */
TEST_F(ReceiverTest, SendNakInvalidRequestForOversizedSendPayload) {
  constexpr uint32_t kRecvBufferSize = 100;
  char recvBuffer[kRecvBufferSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  // 200-byte payload at posn 0 overflows the 100-byte receive buffer.
  constexpr uint32_t kPayloadSize = 200;
  char payload[kPayloadSize] = {};
  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kPayloadSize);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "a send larger than the posted receive buffer must be rejected");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state when a SEND payload exceeds "
         "the receive WQE buffer";
  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "the pending receive WQE should be flushed on length error";
  auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.status, kWrFlushErr)
      << "flushed WQE should complete with flush error status";
  EXPECT_EQ(cqe.workReqId, 42)
      << "flushed completion should correspond to the posted receive WQE";
}

/*
 * Tests that when a SEND packet's last POSN carries fewer payload bytes than
 * the receive WQE expects, the receiver generates a NAK_INVALID_REQUEST
 * (spec 5.5).  This catches senders whose message size differs from the
 * receiver's posted buffer — the last POSN's payload must be exactly
 * messageSizeBytes - lastPosn * mtu.
 */
TEST_F(ReceiverTest, SendNakInvalidRequestForUndersizedLastPosnPayload) {
  // 5000-byte recv buffer at MTU 4096 → 2 POSNs:
  //   POSN 0: expects 4096 bytes
  //   POSN 1: expects 5000 - 4096 = 904 bytes
  constexpr uint32_t kRecvBufferSize = 5000;
  char recvBuffer[kRecvBufferSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  // Send POSN 0 with the correct MTU-sized payload — should succeed silently.
  constexpr uint32_t kMtuPayload = 4096;
  char posn0Payload[kMtuPayload] = {};
  auto posn0Packet = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      posn0Payload,
      kMtuPayload);
  mockReceiver_->simulateReceivePacket(std::move(posn0Packet), kEcnECT0);
  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "correctly-sized POSN 0 should not trigger an error";

  // Send POSN 1 with 900 bytes instead of the expected 904.
  constexpr uint32_t kUndersizedPayload = 900;
  char posn1Payload[kUndersizedPayload] = {};
  auto posn1Packet = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      /*fsn=*/fsn + 1,
      msn,
      /*tag=*/0,
      /*posn=*/1,
      posn1Payload,
      kUndersizedPayload);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "a plain SEND carries no end-of-message marker, so its last posn must "
      "fill the rest of the posted receive buffer");
  mockReceiver_->simulateReceivePacket(std::move(posn1Packet), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state when the last POSN payload is "
         "smaller than the WQE expects";
  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "the pending receive WQE should be flushed on length error";
  auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.status, kWrFlushErr)
      << "flushed WQE should complete with flush error status";
  EXPECT_EQ(cqe.workReqId, 42)
      << "flushed completion should correspond to the posted receive WQE";
}

TEST_F(ReceiverTest, SendImmCompletesBeforeReceiveWqeIsFull) {
  constexpr uint32_t kRecvBufferSize = 4096;
  constexpr uint32_t kPayloadSize = 128;
  constexpr uint32_t kImmData = 0x12345678;
  char recvBuffer[kRecvBufferSize] = {};
  char payload[kPayloadSize];
  std::memset(payload, 'S', sizeof(payload));
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kPayloadSize,
      BaseHeader::Opcode::OperationType::SEND_IMM_P,
      kImmData);
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "a terminal send shorter than the receive buffer should be accepted";
  EXPECT_EQ(std::memcmp(recvBuffer, payload, kPayloadSize), 0)
      << "the receiver should deliver the short send payload";
  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "SEND_IMM_P should complete the receive WQE at its final POSN";
  const auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.status, kSuccess)
      << "the short SEND_IMM_P should complete successfully";
  EXPECT_EQ(cqe.sizeBytes, kPayloadSize)
      << "the completion should report delivered bytes, not receive capacity";
  EXPECT_EQ(cqe.maybeImmData, kImmData)
      << "the receive completion should carry SEND_IMM_P immediate data";
  EXPECT_EQ(cqe.opcode, IBV_WC_RECV)
      << "send with immediate should retain the receive completion opcode";
}

TEST_F(ReceiverTest, CompletionSizeRespectsDisclosedPadding) {
  constexpr uint32_t kRecvBufferSize = 4;
  constexpr uint32_t kPayloadSize = 1;
  constexpr uint8_t kPadding = 3;
  constexpr uint32_t kImmData = 0x12345678;
  char recvBuffer[kRecvBufferSize] = {};
  char payload[kPayloadSize] = {'S'};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  auto wirePacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kPayloadSize,
      BaseHeader::Opcode::OperationType::SEND_IMM_P,
      kImmData,
      kPadding);
  folly::IOBufQueue wireBytes{folly::IOBufQueue::cacheChainLength()};
  folly::io::QueueAppender appender(&wireBytes, wirePacket->getSizeBytes());
  wirePacket->serialize(appender);
  auto buffer = wireBytes.move();
  folly::io::Cursor cursor(buffer.get());
  const PayloadOnlyEncapsulation encapsulation;
  const MetaRoceCodec codec;

  auto decodedPacket = codec.parse(cursor, encapsulation);
  ASSERT_NE(decodedPacket, nullptr);
  mockReceiver_->simulateReceivePacket(std::move(decodedPacket), kEcnECT0);

  EXPECT_EQ(std::memcmp(recvBuffer, payload, kPayloadSize), 0)
      << "the receiver should deliver only the application payload";
  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "the terminal packet should complete the posted receive WQE";
  const auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.status, kSuccess)
      << "the padded send should complete successfully";
  EXPECT_EQ(cqe.sizeBytes, kPayloadSize)
      << "disclosed padding should not inflate the completion size";
  EXPECT_EQ(cqe.maybeImmData, kImmData)
      << "decoding padding should preserve the immediate data";
  EXPECT_EQ(cqe.opcode, IBV_WC_RECV)
      << "the padded send should produce a receive completion";
}

TEST_F(ReceiverTest, SendLastCompletesBeforeReceiveWqeIsFull) {
  constexpr uint32_t kRecvBufferSize = 4096;
  constexpr uint32_t kPayloadSize = 128;
  char recvBuffer[kRecvBufferSize] = {};
  char payload[kPayloadSize];
  std::memset(payload, 'S', sizeof(payload));
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kPayloadSize,
      BaseHeader::Opcode::OperationType::SEND_LAST);
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "a terminal send shorter than the receive buffer should be accepted";
  EXPECT_EQ(std::memcmp(recvBuffer, payload, kPayloadSize), 0)
      << "the receiver should deliver the short send payload";
  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "SEND_LAST should complete the receive WQE at its final POSN";
  const auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.status, kSuccess)
      << "the short SEND_LAST should complete successfully";
  EXPECT_EQ(cqe.sizeBytes, kPayloadSize)
      << "the completion should report delivered bytes, not receive capacity";
  EXPECT_FALSE(cqe.maybeImmData.has_value())
      << "SEND_LAST should not add immediate data to the completion";
  EXPECT_EQ(cqe.opcode, IBV_WC_RECV)
      << "SEND_LAST should produce an ordinary receive completion";
}

TEST_F(ReceiverTest, OutOfOrderSendImmWaitsForPrecedingPosns) {
  constexpr uint32_t kMtu = 4096;
  constexpr uint32_t kFinalPayloadSize = 128;
  constexpr uint32_t kRecvBufferSize = 3 * kMtu;
  constexpr uint32_t kDeliveredSize = kMtu + kFinalPayloadSize;
  constexpr uint32_t kImmData = 0x87654321;
  char recvBuffer[kRecvBufferSize] = {};
  char firstPayload[kMtu];
  char finalPayload[kFinalPayloadSize];
  std::memset(firstPayload, 'A', sizeof(firstPayload));
  std::memset(finalPayload, 'B', sizeof(finalPayload));
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  auto finalPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/1,
      finalPayload,
      kFinalPayloadSize,
      BaseHeader::Opcode::OperationType::SEND_IMM_P,
      kImmData);
  mockReceiver_->simulateReceivePacket(std::move(finalPacket), kEcnECT0);

  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "the final marker should wait for every preceding POSN";

  auto duplicateFinalPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/1,
      finalPayload,
      kFinalPayloadSize,
      BaseHeader::Opcode::OperationType::SEND_IMM_P,
      kImmData);
  mockReceiver_->simulateReceivePacket(
      std::move(duplicateFinalPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "an exact FSN retransmission of the final packet should be ignored";
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "a duplicate final packet should not complete the missing POSN";

  auto firstPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      /*fsn=*/fsn + 1,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      firstPayload,
      kMtu);
  mockReceiver_->simulateReceivePacket(std::move(firstPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "an out-of-order final marker should leave the QP operational";
  EXPECT_EQ(std::memcmp(recvBuffer, firstPayload, kMtu), 0)
      << "the receiver should deliver the preceding POSN";
  EXPECT_EQ(std::memcmp(recvBuffer + kMtu, finalPayload, kFinalPayloadSize), 0)
      << "the receiver should preserve the previously delivered final POSN";
  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "the receive should complete once every POSN through the marker arrives";
  const auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.status, kSuccess)
      << "the out-of-order short send should complete successfully";
  EXPECT_EQ(cqe.sizeBytes, kDeliveredSize)
      << "the completion should report the marker-defined message length";
  EXPECT_EQ(cqe.maybeImmData, kImmData)
      << "the completion should retain the final packet's immediate data";
}

TEST_F(ReceiverTest, OutOfOrderSendLastWaitsForPrecedingPosns) {
  constexpr uint32_t kMtu = 4096;
  constexpr uint32_t kFinalPayloadSize = 128;
  constexpr uint32_t kRecvBufferSize = 3 * kMtu;
  constexpr uint32_t kDeliveredSize = kMtu + kFinalPayloadSize;
  char recvBuffer[kRecvBufferSize] = {};
  char firstPayload[kMtu];
  char finalPayload[kFinalPayloadSize];
  std::memset(firstPayload, 'A', sizeof(firstPayload));
  std::memset(finalPayload, 'B', sizeof(finalPayload));
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  auto finalPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/1,
      finalPayload,
      kFinalPayloadSize,
      BaseHeader::Opcode::OperationType::SEND_LAST);
  mockReceiver_->simulateReceivePacket(std::move(finalPacket), kEcnECT0);

  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "the final marker should wait for every preceding POSN";

  auto firstPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      /*fsn=*/fsn + 1,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      firstPayload,
      kMtu);
  mockReceiver_->simulateReceivePacket(std::move(firstPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "an out-of-order final marker should leave the QP operational";
  EXPECT_EQ(std::memcmp(recvBuffer, firstPayload, kMtu), 0)
      << "the receiver should deliver the preceding POSN";
  EXPECT_EQ(std::memcmp(recvBuffer + kMtu, finalPayload, kFinalPayloadSize), 0)
      << "the receiver should preserve the previously delivered final POSN";
  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "the receive should complete once every POSN through the marker arrives";
  const auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.status, kSuccess)
      << "the out-of-order short send should complete successfully";
  EXPECT_EQ(cqe.sizeBytes, kDeliveredSize)
      << "the completion should report the marker-defined message length";
  EXPECT_FALSE(cqe.maybeImmData.has_value())
      << "SEND_LAST should not add immediate data to the completion";
}

/*
 * A frame above rcv.nxt arrives twice before the gap below it fills. The
 * second arrival is a duplicate even though rcv.nxt has not passed it.
 */
TEST_F(ReceiverTest, ARepeatedOutOfOrderFrameIsDeliveredOnce) {
  constexpr uint32_t kMtu = 4096;
  constexpr uint32_t kFinalPayloadSize = 128;
  char recvBuffer[2 * kMtu] = {};
  char firstPayload[kMtu];
  char finalPayload[kFinalPayloadSize];
  // The receiver dedups on flow and fsn alone, so a repeat with other bytes
  // is still the same frame, and writing it shows in the buffer.
  char repeatPayload[kFinalPayloadSize];
  std::memset(firstPayload, 'A', sizeof(firstPayload));
  std::memset(finalPayload, 'B', sizeof(finalPayload));
  std::memset(repeatPayload, 'C', sizeof(repeatPayload));
  postReceiveWqe(recvBuffer, sizeof(recvBuffer));

  // An una of `fsn` keeps rcv.nxt at `fsn`, leaving the gap open.
  auto finalPacket = [&](const char* payload) {
    return buildTestDataPacket(
        srcQp,
        dstQp,
        flowId,
        static_cast<uint16_t>(fsn + 1),
        msn,
        /*tag=*/0,
        /*posn=*/1,
        payload,
        kFinalPayloadSize,
        BaseHeader::Opcode::OperationType::SEND_LAST,
        /*maybeImmData=*/std::nullopt,
        /*padding=*/0,
        kFixtureRxCsn,
        /*una=*/fsn);
  };
  auto ackAfter =
      [this](std::unique_ptr<Packet> packet) -> std::optional<AckHeader> {
    mockReceiver_->simulateReceivePacket(std::move(packet), kEcnECT0);
    const auto egressPacket = qpNumToQp_.rlock()
                                  ->at(dstQp)
                                  ->getRxFlowById(flowId)
                                  ->getNextAckToSend();
    const auto* ackPacket = egressPacket == nullptr
        ? nullptr
        : dynamic_cast<AckPacket*>(egressPacket->packet.get());
    return ackPacket == nullptr
        ? std::nullopt
        : std::optional<AckHeader>(ackPacket->getAckHeader());
  };

  ASSERT_TRUE(ackAfter(finalPacket(finalPayload)).has_value())
      << "precondition: the receiver acks the out-of-order frame";
  const auto duplicateAck = ackAfter(finalPacket(repeatPayload));

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "the receiver must re-ack a repeated frame without failing the QP";
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "the repeated frame must not stand in for the missing posn";
  ASSERT_TRUE(duplicateAck.has_value())
      << "the receiver must answer the repeated frame, because its sender "
         "retransmits until an ack arrives";
  BitVector<AckHeader::kAckTrackerBits> receivedAboveGap;
  receivedAboveGap.setBit(1);
  EXPECT_EQ(duplicateAck->getAckStatus(), AckStatus::ACK_OUT_OF_ORDER)
      << "the ack must report the gap that remains";
  EXPECT_EQ(duplicateAck->getCumulativeFsn(), static_cast<uint16_t>(fsn - 1))
      << "the repeated frame must not advance the cumulative fsn past the gap";
  EXPECT_EQ(duplicateAck->getFsnBitVector(), receivedAboveGap)
      << "the ack must still report the frame above the gap as received, or "
         "its sender retransmits the frame again";

  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          /*tag=*/0,
          /*posn=*/0,
          firstPayload,
          kMtu),
      kEcnECT0);

  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "filling the gap must complete the message exactly once";
  EXPECT_EQ(folly::coro::blockingWait(cq->pollCq()).status, kSuccess)
      << "the message must complete as if its final frame arrived once";
  EXPECT_EQ(std::memcmp(recvBuffer + kMtu, finalPayload, kFinalPayloadSize), 0)
      << "the receiver must deliver the frame once, so the repeat must not "
         "overwrite the bytes its first copy placed";
}

/*
 * Tests that when an atomic request arrives with a misaligned target address
 * (not 8-byte aligned), the receiver generates NAK_INVALID_REQUEST per
 * spec 5.5 ("Invalid Atomic Request") and transitions the QP to error state.
 */
TEST_F(ReceiverTest, SendNakInvalidRequestForMisalignedAtomic) {
  // Address 1 is not 8-byte aligned.
  constexpr uint64_t kMisalignedAddr = 1;
  constexpr uint32_t kAnyRkey = 42;
  auto dataPacket = buildTestAtomicPacket(
      srcQp, dstQp, flowId, fsn, msn, kMisalignedAddr, kAnyRkey);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "an atomic must target an 8-byte-aligned address (spec 5.5)");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state when an atomic target is misaligned";
}

/*
 * Tests that when an atomic request arrives with a valid (8-byte aligned)
 * target address but an invalid rkey, the receiver generates
 * NAK_ADDRESS_INVALID_ACCESS_ERROR (MR validation failure).
 */
TEST_F(ReceiverTest, SendNakAddressErrorForAtomicBadRkey) {
  // Address 8 is aligned, but rkey 0xBAD won't match any registered MR.
  constexpr uint64_t kAlignedAddr = 8;
  constexpr uint32_t kBadRkey = 0xBAD;
  auto dataPacket = buildTestAtomicPacket(
      srcQp, dstQp, flowId, fsn, msn, kAlignedAddr, kBadRkey);

  expectReplyStatus(
      AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR,
      "an atomic whose rkey matches no registered region must be refused");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state when an atomic rkey is invalid";
}

/*
 * An atomic reaches the responder's memory by rkey, so the region must carry
 * IBV_ACCESS_REMOTE_ATOMIC. This is the case the permission check exists for:
 * the region is registered and the address aligned, so nothing but the missing
 * permission stands between the request and the responder's memory.
 */
TEST_F(ReceiverTest, SendNakAddressErrorForAtomicOnRegionWithoutRemoteAtomic) {
  char regionBuffer[8] __attribute__((aligned(8))) = {};
  auto* mr = mrs.reg_mr(
      nullptr,
      regionBuffer,
      sizeof(regionBuffer),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(mr, nullptr);

  auto dataPacket = buildTestAtomicPacket(
      srcQp, dstQp, flowId, fsn, msn, (uint64_t)regionBuffer, mr->rkey);

  expectReplyStatus(
      AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR,
      "an atomic on a region without remote atomic access must be refused");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "an atomic on a region that never granted remote atomic must be "
         "refused, not executed against the client's memory";
}

/*
 * A region that grants remote atomic has its fetch-add executed against it.
 */
TEST_F(ReceiverTest, AnAtomicOnARegionThatGrantsItIsExecuted) {
  uint64_t regionValue = 0;
  auto* mr = mrs.reg_mr(
      nullptr,
      &regionValue,
      sizeof(regionValue),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_ATOMIC);
  ASSERT_NE(mr, nullptr);

  // The ack the responder sends back is not what this case is about.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AnyNumber());

  mockReceiver_->simulateReceivePacket(
      buildTestAtomicPacket(
          srcQp, dstQp, flowId, fsn, msn, (uint64_t)&regionValue, mr->rkey),
      kEcnECT0);

  EXPECT_EQ(regionValue, kTestAtomicOperand)
      << "the responder must add the operand to the client's memory; leaving "
         "it unchanged means the atomic was turned away or dropped";
  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "the region granted remote atomic, so the responder must serve the "
         "request rather than error the queue pair";
}

// The atomic arrives on the next fsn, so the flow delivers it and the missing
// earlier msn is the only thing holding it.
TEST_F(ReceiverTest, AnAtomicWaitsForEveryEarlierMsnToBeDelivered) {
  uint64_t regionValue = 0;
  auto* mr = mrs.reg_mr(
      nullptr,
      &regionValue,
      sizeof(regionValue),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_ATOMIC);
  ASSERT_NE(mr, nullptr);

  constexpr uint32_t kRecvBufferSize = 64;
  char recvBuffer[kRecvBufferSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  // The ack the responder sends back is not what this case is about.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AnyNumber());

  {
    auto lockedMap = qpNumToQp_.rlock();
    const uint16_t cdmsn =
        lockedMap->at(dstQp)->getTag(kMetaRoceInitialTag)->getCDMSN();
    ASSERT_EQ(static_cast<uint16_t>(cdmsn + 1), msn)
        << "precondition: the responder is waiting for msn " << msn
        << ", so an atomic at the msn after it has exactly one earlier message "
           "to wait on";
  }

  mockReceiver_->simulateReceivePacket(
      buildTestAtomicPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          static_cast<uint16_t>(msn + 1),
          (uint64_t)&regionValue,
          mr->rkey),
      kEcnECT0);

  EXPECT_EQ(regionValue, 0u)
      << "the responder must hold the atomic while an earlier msn is still "
         "undelivered; touching the client's memory now applies it out of the "
         "order the requester issued it";

  // The message the atomic was waiting on, which releases it.
  char payload[kRecvBufferSize] = {};
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          msn,
          /*tag=*/0,
          /*posn=*/0,
          payload,
          kRecvBufferSize),
      kEcnECT0);

  EXPECT_EQ(regionValue, kTestAtomicOperand)
      << "delivering the earlier msn should carry the responder through to the "
         "atomic and run it, now that every msn before it has arrived";
}

TEST_F(ReceiverTest, AReadHoldsNoReceiveCompletionBehindIt) {
  constexpr uint32_t kSize = 64;
  char readSource[kSize] = {};
  auto* readMr = mrs.reg_mr(nullptr, readSource, kSize, IBV_ACCESS_REMOTE_READ);
  ASSERT_NE(readMr, nullptr);
  char recvBuffer[kSize] = {};
  postReceiveWqe(recvBuffer, kSize);

  // The acks the responder sends back are not what this case is about.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AnyNumber());

  mockReceiver_->simulateReceivePacket(
      buildTestReadRequestPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          reinterpret_cast<uint64_t>(readSource),
          readMr->rkey,
          kSize),
      kEcnECT0);
  char payload[kSize] = {};
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          static_cast<uint16_t>(msn + 1),
          /*tag=*/0,
          /*posn=*/0,
          payload,
          kSize),
      kEcnECT0);

  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "the responder should complete the send as soon as it is delivered: "
         "the read ahead of it completed when its request arrived, and the "
         "response still to be sent holds no completion back";
}

TEST_F(ReceiverTest, AReceiveArrivingAheadOfAnEarlierReadWaitsForItsRequest) {
  constexpr uint32_t kSize = 64;
  char readSource[kSize] = {};
  auto* readMr = mrs.reg_mr(nullptr, readSource, kSize, IBV_ACCESS_REMOTE_READ);
  ASSERT_NE(readMr, nullptr);
  char recvBuffer[kSize] = {};
  postReceiveWqe(recvBuffer, kSize);

  // The acks the responder sends back are not what this case is about.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AnyNumber());

  char payload[kSize] = {};
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          static_cast<uint16_t>(msn + 1),
          /*tag=*/0,
          /*posn=*/0,
          payload,
          kSize,
          BaseHeader::Opcode::OperationType::SEND,
          /*maybeImmData=*/std::nullopt,
          /*padding=*/0,
          kFixtureRxCsn,
          /*una=*/fsn),
      kEcnECT0);
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "the responder should hold the send while the read the requester "
         "issued before it has not arrived";

  mockReceiver_->simulateReceivePacket(
      buildTestReadRequestPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          reinterpret_cast<uint64_t>(readSource),
          readMr->rkey,
          kSize),
      kEcnECT0);
  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "the read's request completes the read, which should release the "
         "send waiting behind it";
}

TEST_F(ReceiverTest, AtomicsExecuteInTheOrderTheRequesterIssuedThem) {
  uint64_t regionValue = 0;
  auto* mr = mrs.reg_mr(
      nullptr,
      &regionValue,
      sizeof(regionValue),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_ATOMIC);
  ASSERT_NE(mr, nullptr);

  // The acks and atomic responses are not what this case is about.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AnyNumber());

  // Issued second, arriving first.
  mockReceiver_->simulateReceivePacket(
      buildTestAtomicPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          static_cast<uint16_t>(msn + 1),
          reinterpret_cast<uint64_t>(&regionValue),
          mr->rkey,
          BaseHeader::Opcode::OperationType::ATOMIC_FETCH_ADD,
          /*posn=*/0,
          /*una=*/fsn),
      kEcnECT0);
  // Issued first: swaps in the operand only where the word still holds zero.
  mockReceiver_->simulateReceivePacket(
      buildTestAtomicPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          reinterpret_cast<uint64_t>(&regionValue),
          mr->rkey,
          BaseHeader::Opcode::OperationType::ATOMIC_CMP_SWP),
      kEcnECT0);

  EXPECT_EQ(regionValue, 2 * kTestAtomicOperand)
      << "the responder should swap the zero for the operand and then add the "
         "operand to it; a word holding the operand alone means the fetch-add "
         "ran first, in arrival order, and the swap then found no zero";
}

TEST_F(ReceiverTest, AWriteBehindAHeldAtomicIsDeliveredAsItArrives) {
  uint64_t atomicTarget = 0;
  auto* atomicMr = mrs.reg_mr(
      nullptr,
      &atomicTarget,
      sizeof(atomicTarget),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_ATOMIC);
  ASSERT_NE(atomicMr, nullptr);
  constexpr uint32_t kWriteSize = 64;
  char writeTarget[kWriteSize] = {};
  auto* writeMr = mrs.reg_mr(
      nullptr,
      writeTarget,
      kWriteSize,
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(writeMr, nullptr);

  // The acks the responder sends back are not what this case is about.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AnyNumber());

  // msn itself never arrives, so the atomic after it stays held.
  mockReceiver_->simulateReceivePacket(
      buildTestAtomicPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          static_cast<uint16_t>(msn + 1),
          reinterpret_cast<uint64_t>(&atomicTarget),
          atomicMr->rkey),
      kEcnECT0);
  char payload[kWriteSize];
  std::memset(payload, 'W', kWriteSize);
  mockReceiver_->simulateReceivePacket(
      buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          static_cast<uint16_t>(msn + 2),
          reinterpret_cast<uint64_t>(writeTarget),
          writeMr->rkey,
          payload,
          kWriteSize),
      kEcnECT0);

  ASSERT_EQ(atomicTarget, 0u)
      << "precondition: the atomic is still held behind the undelivered msn, "
         "or the write did not arrive behind a held atomic";
  EXPECT_EQ(std::memcmp(writeTarget, payload, kWriteSize), 0)
      << "the responder should write the data into memory as it arrives rather "
         "than hold it until the atomic ahead of it executes";
}

TEST_F(ReceiverTest, PipelinedSendsLandInTheReceivesTheirCsnsMatch) {
  constexpr uint32_t kSize = 64;
  constexpr uint64_t kFirstPosted = 501;
  constexpr uint64_t kSecondPosted = 502;
  char firstBuffer[kSize] = {};
  char secondBuffer[kSize] = {};
  postReceiveWqe(firstBuffer, kSize, kFirstPosted);
  postReceiveWqe(secondBuffer, kSize, kSecondPosted);

  // The acks the responder sends back are not what this case is about.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AnyNumber());

  char secondPayload[kSize];
  std::memset(secondPayload, 'B', kSize);
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          static_cast<uint16_t>(msn + 1),
          /*tag=*/0,
          /*posn=*/0,
          secondPayload,
          kSize,
          BaseHeader::Opcode::OperationType::SEND,
          /*maybeImmData=*/std::nullopt,
          /*padding=*/0,
          static_cast<uint16_t>(kFixtureRxCsn + 1),
          /*una=*/fsn),
      kEcnECT0);
  EXPECT_EQ(std::memcmp(secondBuffer, secondPayload, kSize), 0)
      << "the responder should scatter the second message into the receive "
         "posted second, which its csn matches, even though it arrived first";
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "the responder should hold the second message's completion until "
         "the first message completes";

  char firstPayload[kSize];
  std::memset(firstPayload, 'A', kSize);
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          /*tag=*/0,
          /*posn=*/0,
          firstPayload,
          kSize),
      kEcnECT0);
  EXPECT_EQ(std::memcmp(firstBuffer, firstPayload, kSize), 0)
      << "the responder should scatter the first message into the receive "
         "posted first";

  ASSERT_EQ(cq->getNumCompletedWqes(), 2)
      << "the first message's arrival should complete it and release the "
         "second";
  const auto firstCqe = folly::coro::blockingWait(cq->pollCq());
  const auto secondCqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(firstCqe.workReqId, kFirstPosted)
      << "the message sent first should complete first, on the receive posted "
         "first";
  EXPECT_EQ(secondCqe.workReqId, kSecondPosted)
      << "the message sent second should complete behind it, on the receive "
         "posted second";
}

TEST_F(ReceiverTest, APacketOfAMessageAlreadyAckedIsNotRefused) {
  constexpr uint32_t kPacketSize = 4096;
  constexpr uint32_t kRecvBufferSize = 2 * kPacketSize;
  std::vector<char> recvBuffer(kRecvBufferSize);
  postReceiveWqe(recvBuffer.data(), kRecvBufferSize);
  std::vector<char> payload(kPacketSize, 'P');

  // The acks are read back below.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AnyNumber());

  ASSERT_EQ(
      ackStatusAfter(buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          /*tag=*/0,
          /*posn=*/0,
          payload.data(),
          kPacketSize)),
      AckStatus::ACK)
      << "precondition: the message's first packet finds its receive and is "
         "acked";
  EXPECT_EQ(
      ackStatusAfter(buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          msn,
          /*tag=*/0,
          /*posn=*/1,
          payload.data(),
          kPacketSize)),
      AckStatus::ACK)
      << "the responder should ack the message's second packet: the receive "
         "its first packet found stays matched, so there is nothing to refuse";
}

TEST_F(ReceiverTest, MessagesAcrossAnMsnWrapAreDeliveredAndAcked) {
  msn = 0xFFFF;
  qpNumToQp_.wlock()->clear();
  buildQp();
  constexpr uint32_t kSize = 64;
  std::string region(2 * kSize, '\0');
  auto* mr = mrs.reg_mr(
      nullptr,
      region.data(),
      region.size(),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(mr, nullptr);
  char recvBuffer[kSize] = {};
  postReceiveWqe(recvBuffer, kSize);
  std::vector<AckStatus> replies;
  recordReplyStatuses(replies);

  std::string lastPayload(kSize, 'L');
  std::string wrappedPayload(kSize, 'W');
  const std::string sendPayload(kSize, 'S');
  EXPECT_EQ(
      ackStatusAfter(buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          0xFFFF,
          reinterpret_cast<uint64_t>(region.data()),
          mr->rkey,
          lastPayload.data(),
          kSize)),
      AckStatus::ACK)
      << "the responder should ack the write at the last msn before the wrap";
  EXPECT_EQ(
      ackStatusAfter(buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          0x0000,
          reinterpret_cast<uint64_t>(region.data() + kSize),
          mr->rkey,
          wrappedPayload.data(),
          kSize)),
      AckStatus::ACK)
      << "msn 0 follows msn 0xFFFF, so the responder should ack the write "
         "there rather than BRNR it as a duplicate";
  EXPECT_EQ(
      ackStatusAfter(buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 2),
          0x0001,
          /*tag=*/0,
          /*posn=*/0,
          sendPayload.data(),
          kSize)),
      AckStatus::ACK)
      << "the responder should ack a send after the wrap and give it the "
         "posted receive";

  EXPECT_EQ(region, lastPayload + wrappedPayload)
      << "the responder should place the bytes of both writes";
  EXPECT_EQ(std::string(recvBuffer, kSize), sendPayload)
      << "the responder should scatter the send into the posted receive";
  EXPECT_EQ(
      qpNumToQp_.rlock()->at(dstQp)->getTag(kMetaRoceInitialTag)->getCDMSN(),
      0x0001)
      << "the responder should complete every message through the send in msn "
         "order, so its cumulative delivered msn crosses the wrap";
  EXPECT_TRUE(replies.empty())
      << "the responder should send no NAK for messages across the wrap";
}

TEST_F(ReceiverTest, AMessageMissingOnOneTagHoldsNoCompletionOnAnother) {
  constexpr uint8_t kOtherTag = kMetaRoceInitialTag + 1;
  {
    auto lockedMap = qpNumToQp_.rlock();
    auto* qp = lockedMap->at(dstQp).get();
    // A tag joins in RESET and is brought up afterward.
    qp->addTag(kOtherTag, cq.get(), &secondTagIbvQpStorage);
    ASSERT_TRUE(qp->getTag(kOtherTag)->setReceiveSequenceNumbers(
        {.nextMsn = kFixtureCdmsn + 1, .nextCsn = kFixtureRxCsn}))
        << "precondition: the second tag is numbered like the first, so both "
           "expect the same msn next";
    secondTagIbvQpStorage.state = IBV_QPS_RTS;
  }
  constexpr uint32_t kSize = 64;
  char writeTarget[kSize] = {};
  auto* writeMr = mrs.reg_mr(
      nullptr,
      writeTarget,
      kSize,
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(writeMr, nullptr);
  constexpr uint64_t kOtherTagReceiveId = 77;
  char recvBuffer[kSize] = {};
  postReceiveWqe(recvBuffer, kSize, kOtherTagReceiveId, kOtherTag);

  // The acks the responder sends back are not what this case is about.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AnyNumber());

  // The initial tag receives the message after msn but never msn itself.
  char writePayload[kSize] = {};
  mockReceiver_->simulateReceivePacket(
      buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          static_cast<uint16_t>(msn + 1),
          reinterpret_cast<uint64_t>(writeTarget),
          writeMr->rkey,
          writePayload,
          kSize),
      kEcnECT0);
  char sendPayload[kSize];
  std::memset(sendPayload, 'T', kSize);
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          msn,
          kOtherTag,
          /*posn=*/0,
          sendPayload,
          kSize),
      kEcnECT0);

  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "the responder should complete the other tag's send at once; the "
         "same msn missing on the initial tag is that tag's alone to wait on";
  const auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.tag, kOtherTag)
      << "the completion should be the other tag's, not one the initial tag "
         "reported despite the msn it is missing";
  EXPECT_EQ(cqe.workReqId, kOtherTagReceiveId)
      << "the completion should report the receive posted on the other tag";
  EXPECT_EQ(std::memcmp(recvBuffer, sendPayload, kSize), 0)
      << "the responder should have scattered the send into the other tag's "
         "receive";
}

/*
 * Tests that an atomic request with nonzero POSN is rejected with
 * NAK_INVALID_REQUEST per spec 5.5.  Atomic operations are always
 * single-POSN (8 bytes); a nonzero POSN indicates a malformed request.
 */
TEST_F(ReceiverTest, SendNakInvalidRequestForAtomicNonzeroPosn) {
  char regionBuffer[8] __attribute__((aligned(8))) = {};
  auto* mr = mrs.reg_mr(
      nullptr,
      regionBuffer,
      sizeof(regionBuffer),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(mr, nullptr);
  auto dataPacket = buildTestAtomicPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      (uint64_t)regionBuffer,
      mr->rkey,
      BaseHeader::Opcode::OperationType::ATOMIC_FETCH_ADD,
      /*posn=*/1);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "an atomic occupies a single posn, so a nonzero posn is malformed");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state for atomic with nonzero POSN";
}

/*
 * Tests that when the QP is in ERR state, data packets are rejected with
 * NAK_OPERATIONAL_ERROR.
 */
TEST_F(ReceiverTest, RejectDataForQpInErrorState) {
  qpNumToQp_.rlock()->at(dstQp)->setIbvQpState(IBV_QPS_ERR);
  auto dataPacket = buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn);

  expectReplyStatus(
      AckStatus::NAK_OPERATIONAL_ERROR,
      "a queue pair in the error state cannot accept data");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);
}

TEST_F(ReceiverTest, AQpInErrorStateSendsOneNakPerInterval) {
  qpNumToQp_.rlock()->at(dstQp)->setIbvQpState(IBV_QPS_ERR);
  std::vector<AckStatus> replies;
  recordReplyStatuses(replies);

  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn), kEcnECT0);
  ASSERT_EQ(replies, std::vector<AckStatus>{AckStatus::NAK_OPERATIONAL_ERROR})
      << "precondition: the first packet to the errored QP draws its NAK";

  // Hold the interval open however long the first packet took.
  qpNumToQp_.rlock()
      ->at(dstQp)
      ->getTag(kMetaRoceInitialTag)
      ->holdErrorNaks(std::numeric_limits<uint64_t>::max() / 2);
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(srcQp, dstQp, flowId, fsn + 1, msn + 1), kEcnECT0);
  EXPECT_EQ(replies.size(), 1)
      << "a packet within the interval should draw no second reply";
  EXPECT_EQ(
      qpNumToQp_.rlock()->at(dstQp)->getRxFlowById(flowId)->getNextAckToSend(),
      nullptr)
      << "the discarded packet should leave no ordinary ack queued for the "
         "sender to carry";
}

/*
 * A frame that was already received and acked is retransmitted because the
 * peer lost the ack, not because it needs delivering again. The tag entering
 * error in the meantime does not change what happened to that frame, and
 * re-acking it says only what was already said. Rejecting it would call a
 * request invalid that this side accepted and delivered.
 */
TEST_F(ReceiverTest, AnAlreadyAckedFrameIsReackedAfterItsTagEntersError) {
  // A zero-length receive WQE consumes the zero-payload SEND the helper builds.
  postReceiveWqe(/*buffer=*/nullptr, /*bufferSize=*/0);

  std::vector<AckStatus> replies;
  recordReplyStatuses(replies);

  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn), kEcnECT0);
  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "the first arrival must be delivered, consuming the posted receive "
         "WQE, which is the precondition this test is about";
  replies.clear();

  {
    auto lockedMap = qpNumToQp_.rlock();
    lockedMap->at(dstQp)->getTag(kMetaRoceInitialTag)->getIbvQp().state =
        IBV_QPS_ERR;
  }

  // The same frame again: the peer lost the ack, so it asks for it back.
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn), kEcnECT0);
  // Only a fatal NAK is written to the socket here; an ordinary ack is left in
  // the coalescing slot for the sender to carry.
  EXPECT_EQ(
      std::count(
          replies.begin(), replies.end(), AckStatus::NAK_OPERATIONAL_ERROR),
      0)
      << "the frame was received and acked before the tag entered error, so "
         "the retransmission must not be refused as a request to the errored "
         "tag";
  {
    auto lockedMap = qpNumToQp_.rlock();
    EXPECT_NE(
        lockedMap->at(dstQp)->getRxFlowById(flowId)->getNextAckToSend(),
        nullptr)
        << "and it must still be answered: the peer retransmitted because it "
           "lost the ack, so staying silent leaves it retransmitting";
  }
  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "and it must not be delivered a second time";
}

/*
 * A tag enters error on its own, so data addressed to a healthy tag has to
 * keep being accepted rather than being rejected for its neighbor's error.
 */
TEST_F(ReceiverTest, DataForAHealthyTagIsAcceptedWhileAnotherTagIsInError) {
  constexpr uint8_t kHealthyTag = kMetaRoceInitialTag + 1;
  {
    auto lockedMap = qpNumToQp_.rlock();
    auto* qp = lockedMap->at(dstQp).get();
    // A tag joins in RESET and is brought up afterwards.
    qp->addTag(kHealthyTag, cq.get(), &secondTagIbvQpStorage);
    secondTagIbvQpStorage.state = IBV_QPS_RTS;
    qp->getTag(kMetaRoceInitialTag)->getIbvQp().state = IBV_QPS_ERR;
  }

  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn, kHealthyTag),
      kEcnECT0);

  // The healthy tag has no receive WQE posted, so this is BRNR'd rather than
  // delivered. Either outcome is the tag's own business; what must not happen
  // is the rejection an errored tag's packets get.
  auto lockedMap = qpNumToQp_.rlock();
  auto egressPacket =
      lockedMap->at(dstQp)->getRxFlowById(flowId)->getNextAckToSend();
  ASSERT_NE(egressPacket, nullptr)
      << "precondition: the healthy tag's data must be answered at all, or "
         "there is no verdict here to read";
  auto* ackPacket = dynamic_cast<AckPacket*>(egressPacket->packet.get());
  ASSERT_NE(ackPacket, nullptr)
      << "precondition: the answer carries the status this test reads";
  EXPECT_NE(
      ackPacket->getAckHeader().getAckStatus(),
      AckStatus::NAK_OPERATIONAL_ERROR)
      << "a healthy tag's data must not be rejected because another tag on "
         "the same qp has failed";
}

/*
 * Tests that a plain WRITE packet with zero-byte payload is rejected with
 * NAK_INVALID_REQUEST. Per spec 8.2.3 table "Zero-byte opcodes", plain
 * WRITE is forbidden at zero length (no semantic meaning without payload).
 */
TEST_F(ReceiverTest, SendNakInvalidRequestForZeroPayloadWrite) {
  char regionBuffer[4096] = {};
  auto* mr = mrs.reg_mr(
      nullptr,
      regionBuffer,
      sizeof(regionBuffer),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(mr, nullptr);
  auto dataPacket = buildTestWritePacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      (uint64_t)regionBuffer,
      mr->rkey,
      nullptr,
      0);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "spec 8.2.3 forbids a zero-byte plain write");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state after zero-payload WRITE";
}

TEST_F(ReceiverTest, ASendOnASkippedCsnFailsTheTag) {
  // Sized to the payload below, so the message fills the receive and the
  // responder cannot reject it for its length instead.
  constexpr uint32_t kRecvBufferSize = 20;
  char recvBuffer[kRecvBufferSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);
  postReceiveWqe(recvBuffer, kRecvBufferSize);
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  std::array<char, kRecvBufferSize> payload{};
  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "a send on a csn two past the one the sequence expects must be rejected");
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          /*tag=*/0,
          /*posn=*/0,
          payload.data(),
          payload.size(),
          BaseHeader::Opcode::OperationType::SEND,
          /*maybeImmData=*/std::nullopt,
          /*padding=*/0,
          /*csn=*/kFixtureRxCsn + 2),
      kEcnECT0);

  auto lockedMap = qpNumToQp_.rlock();
  EXPECT_TRUE(
      lockedMap->at(dstQp)->getTag(kMetaRoceInitialTag)->isInErrorState())
      << "the send completed on a csn two past the one the sequence expects, "
         "so the responder fails the tag rather than moving the sequence over "
         "the receives in between";
}

TEST_F(ReceiverTest, AReadAdvancingOverASkippedCsnFailsTheTag) {
  constexpr uint32_t kSize = 20;
  char readSource[kSize] = {};
  auto* readMr = mrs.reg_mr(nullptr, readSource, kSize, IBV_ACCESS_REMOTE_READ);
  ASSERT_NE(readMr, nullptr);
  // Three, so the send below lands on a csn a posted receive took.
  char recvBuffer[kSize] = {};
  postReceiveWqe(recvBuffer, kSize);
  postReceiveWqe(recvBuffer, kSize);
  postReceiveWqe(recvBuffer, kSize);

  // The acks the responder sends back are not what this case is about.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AnyNumber());

  // Behind the read and numbered two csns on, so it binds a receive without
  // completing it and the read below is what runs delivery over it.
  char payload[kSize] = {};
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          static_cast<uint16_t>(msn + 1),
          /*tag=*/0,
          /*posn=*/0,
          payload,
          kSize,
          BaseHeader::Opcode::OperationType::SEND,
          /*maybeImmData=*/std::nullopt,
          /*padding=*/0,
          /*csn=*/kFixtureRxCsn + 2),
      kEcnECT0);

  mockReceiver_->simulateReceivePacket(
      buildTestReadRequestPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          msn,
          reinterpret_cast<uint64_t>(readSource),
          readMr->rkey,
          kSize),
      kEcnECT0);

  auto lockedMap = qpNumToQp_.rlock();
  EXPECT_TRUE(
      lockedMap->at(dstQp)->getTag(kMetaRoceInitialTag)->isInErrorState())
      << "the read takes no receive of its own, but moving delivery past its "
         "msn completes one numbered out of sequence, so the responder fails "
         "the tag rather than leaving that receive with no completion";
}

/*
 * Tests that a WRITE_IMM (non-`_P` variant) packet with zero-byte payload
 * is rejected with NAK_INVALID_REQUEST. Per spec 8.2.3, WRITE_IMM is
 * forbidden at zero length; only the `_P` (Present) variant of WRITE w/imm
 * permits zero-byte payloads.
 */
TEST_F(ReceiverTest, SendNakInvalidRequestForZeroPayloadWriteImm) {
  char regionBuffer[4096] = {};
  auto* mr = mrs.reg_mr(
      nullptr,
      regionBuffer,
      sizeof(regionBuffer),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(mr, nullptr);
  auto dataPacket = buildTestWritePacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      (uint64_t)regionBuffer,
      mr->rkey,
      nullptr,
      0,
      BaseHeader::Opcode::OperationType::WRITE_IMM);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "spec 8.2.3 forbids a zero-byte WRITE_IMM");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state after zero-payload WRITE_IMM";
}

TEST_F(ReceiverTest, ZeroPayloadWriteImmDrawsNoSharedReceive) {
  struct ibv_pd sharedPd{};
  SharedReceiveQueue sharedQueue{
      /*maxWorkRequests=*/2, /*maxSge=*/1, /*protectionDomain=*/sharedPd};
  qpNumToQp_.wlock()->clear();
  buildQp(&sharedQueue);
  // The queue pair holds a reference the shared queue's destructor checks for.
  auto dropTheQueuePair =
      folly::makeGuard([this] { qpNumToQp_.wlock()->clear(); });

  char receiveBuffer[4096] = {};
  ASSERT_TRUE(sharedQueue.tryPost(
      SharedReceive{.workRequestId = 777, .sges = oneSge(receiveBuffer)}))
      << "precondition: the queue holds the receive the immediate would draw";

  char regionBuffer[4096] = {};
  auto* mr = mrs.reg_mr(
      nullptr,
      regionBuffer,
      sizeof(regionBuffer),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(mr, nullptr);

  // A valid RETH, so only the empty payload can reject this request.
  auto dataPacket = buildTestWritePacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      (uint64_t)regionBuffer,
      mr->rkey,
      nullptr,
      0,
      BaseHeader::Opcode::OperationType::WRITE_IMM);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "spec 8.2.3 forbids a zero-byte WRITE_IMM");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(sharedQueue.getNumPosted(), 1u)
      << "a request rejected for carrying no payload reports on nothing, so "
         "drawing a buffer would spend one that the queue pairs still running "
         "could have delivered into";
}

/*
 * A WRITE w/imm message's destination is validated once, from its first
 * packet, and cached on the receive WQE (spec 8.3: the RETH is identical
 * across a message, so the receiver may reuse the already-validated copy). A
 * later packet that carries a different RETH address must not redirect the
 * write: delivery stays at the cached, validated destination, so a misbehaving
 * sender cannot steer payload into memory that was never validated.
 */
TEST_F(ReceiverTest, WriteImmLaterPacketDoesNotRedirectDestination) {
  constexpr uint32_t kMtu = 4096;
  constexpr uint32_t kMessageLen = 2 * kMtu; // two POSNs at this MTU
  constexpr uint32_t kImmData = 0xABCD1234;

  char validatedRegion[kMessageLen] = {};
  char redirectRegion[kMessageLen] = {};
  auto* validatedMr = mrs.reg_mr(
      nullptr,
      validatedRegion,
      sizeof(validatedRegion),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(validatedMr, nullptr);
  auto* redirectMr = mrs.reg_mr(
      nullptr,
      redirectRegion,
      sizeof(redirectRegion),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(redirectMr, nullptr);

  // A write-with-immediate consumes a posted receive WQE; the RETH address
  // takes precedence over the WQE buffer, so a null buffer is sufficient here.
  postReceiveWqe(/*buffer=*/nullptr, /*bufferSize=*/0);

  // The immediate is Present only on the last packet (WRITE_IMM_P); earlier
  // packets of the same message are plain WRITE_IMM and carry no immediate.
  auto makeWritePacket = [&](uint16_t packetFsn,
                             uint16_t posn,
                             uint64_t rethAddr,
                             uint32_t rkey,
                             char* payload,
                             BaseHeader::Opcode::OperationType opType,
                             std::optional<uint32_t> immData) {
    BaseHeader::Opcode opCode(opType);
    BaseHeader baseHeader = BaseHeader::BaseHeaderBuilder()
                                .setSrcQp(srcQp)
                                .setDstQp(dstQp)
                                .setFlowId(flowId)
                                .setOpcode(std::move(opCode))
                                .setVersion(0)
                                .build();
    DataHeader dataHeader = DataHeader::DataHeaderBuilder()
                                .setFsn(packetFsn)
                                .setUna(packetFsn)
                                .setPosn(posn)
                                .setMsn(msn)
                                .setCsn(kFixtureRxCsn)
                                .setTimestamp(0)
                                .setAckRequest(true)
                                .build();
    ReadWriteHeader readWriteHeader(rethAddr, rkey, kMessageLen);
    return std::make_unique<ReadWritePacket>(
        std::move(baseHeader),
        std::move(dataHeader),
        std::move(readWriteHeader),
        payload,
        kMtu,
        immData);
  };

  char posn0Payload[kMtu];
  char posn1Payload[kMtu];
  std::memset(posn0Payload, 0xAA, sizeof(posn0Payload));
  std::memset(posn1Payload, 0xBB, sizeof(posn1Payload));

  // The receiver may emit ACKs; no NAK is expected for this valid message.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AtLeast(0));

  // POSN 0 (WRITE_IMM, no immediate) validates and caches validatedRegion.
  mockReceiver_->simulateReceivePacket(
      makeWritePacket(
          fsn,
          /*posn=*/0,
          (uint64_t)validatedRegion,
          validatedMr->rkey,
          posn0Payload,
          BaseHeader::Opcode::OperationType::WRITE_IMM,
          std::nullopt),
      kEcnECT0);
  // POSN 1 (WRITE_IMM_P, last packet) points its RETH at redirectRegion; the
  // receiver must ignore it and deliver to the cached validated address.
  mockReceiver_->simulateReceivePacket(
      makeWritePacket(
          fsn + 1,
          /*posn=*/1,
          (uint64_t)redirectRegion,
          redirectMr->rkey,
          posn1Payload,
          BaseHeader::Opcode::OperationType::WRITE_IMM_P,
          kImmData),
      kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "a consistent-length WRITE w/imm should be delivered without error";
  EXPECT_EQ(0, std::memcmp(validatedRegion, posn0Payload, kMtu))
      << "POSN 0 payload should land at the validated destination";
  EXPECT_EQ(0, std::memcmp(validatedRegion + kMtu, posn1Payload, kMtu))
      << "POSN 1 must deliver to the cached validated address, not to the "
         "address carried in its own RETH";
  const char zeroRegion[kMessageLen] = {};
  EXPECT_EQ(0, std::memcmp(redirectRegion, zeroRegion, kMessageLen))
      << "the later packet's RETH address must receive no payload";
  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "the WRITE w/imm should complete the posted receive WQE";
}

/*
 * Deregistering the region a write with immediate was validated against stops
 * the message where it stands. The packet arriving after ibv_dereg_mr returns
 * places no byte, the responder NAKs it as it does a write to an rkey it never
 * registered, and the receive the write consumed completes in error. Only the
 * write's tag enters error: a send to another tag of the queue pair is still
 * placed.
 */
TEST_F(ReceiverTest, AWriteImmStopsPlacingOnceItsRegionIsDeregistered) {
  constexpr uint8_t kOtherTag = kMetaRoceInitialTag + 1;
  {
    auto lockedMap = qpNumToQp_.rlock();
    auto* qp = lockedMap->at(dstQp).get();
    // A tag joins in RESET and is brought up afterward.
    qp->addTag(kOtherTag, cq.get(), &secondTagIbvQpStorage);
    ASSERT_TRUE(qp->getTag(kOtherTag)->setReceiveSequenceNumbers(
        {.nextMsn = kFixtureCdmsn + 1, .nextCsn = kFixtureRxCsn}))
        << "precondition: the other tag is numbered like the first, so a send "
           "to it lands in order";
    secondTagIbvQpStorage.state = IBV_QPS_RTS;
  }
  constexpr uint32_t kMtu = 4096;
  constexpr uint32_t kMessageLength = 2 * kMtu;
  constexpr uint32_t kImmData = 0x5eed;
  std::vector<char> region(kMessageLength, 0);
  auto* regionMr = mrs.reg_mr(
      nullptr,
      region.data(),
      region.size(),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(regionMr, nullptr);
  const uint32_t rkey = regionMr->rkey;
  // The write consumes a posted receive but places its payload where its rkey
  // points, so the receive needs no buffer.
  constexpr uint64_t kWriteReceiveId = 61;
  postReceiveWqe(/*buffer=*/nullptr, /*bufferSize=*/0, kWriteReceiveId);

  std::vector<char> firstPayload(kMtu, 'A');
  mockReceiver_->simulateReceivePacket(
      buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          reinterpret_cast<uint64_t>(region.data()),
          rkey,
          firstPayload.data(),
          kMtu,
          BaseHeader::Opcode::OperationType::WRITE_IMM,
          /*posn=*/0,
          /*maybeImmData=*/std::nullopt,
          kMessageLength,
          /*una=*/std::nullopt,
          kFixtureRxCsn),
      kEcnECT0);
  ASSERT_TRUE(
      std::equal(firstPayload.begin(), firstPayload.end(), region.begin()))
      << "precondition: the first packet lands while its region is registered";

  ASSERT_TRUE(mrs.dereg_mr(*regionMr))
      << "precondition: the region is registered, so the client can "
         "deregister it";

  std::vector<char> secondPayload(kMtu, 'B');
  expectReplyStatus(
      AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR,
      "a packet for a deregistered destination is refused as an invalid rkey "
      "is");
  mockReceiver_->simulateReceivePacket(
      buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          msn,
          reinterpret_cast<uint64_t>(region.data()),
          rkey,
          secondPayload.data(),
          kMtu,
          BaseHeader::Opcode::OperationType::WRITE_IMM_P,
          /*posn=*/1,
          kImmData,
          kMessageLength,
          /*una=*/std::nullopt,
          kFixtureRxCsn),
      kEcnECT0);

  EXPECT_TRUE(
      std::all_of(
          region.begin() + kMtu, region.end(), [](char c) { return c == 0; }))
      << "no byte of the message may land in the region once ibv_dereg_mr "
         "has returned";
  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "the write's tag must enter error, as it does for a write to an "
         "rkey that was never registered";
  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "the receive the write consumed must complete, or its client waits "
         "for it forever";
  const auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.workReqId, kWriteReceiveId)
      << "the completion must report the receive the write consumed";
  EXPECT_EQ(cqe.status, kLocalProtErr)
      << "the receive must complete in error: the write it reports never "
         "fully landed";

  EXPECT_NE(secondTagIbvQpStorage.state, IBV_QPS_ERR)
      << "a region deregistered under one tag's message must leave the queue "
         "pair's other tags running";
  constexpr uint32_t kSendSize = 64;
  char otherTagBuffer[kSendSize] = {};
  constexpr uint64_t kOtherTagReceiveId = 62;
  postReceiveWqe(otherTagBuffer, kSendSize, kOtherTagReceiveId, kOtherTag);
  char sendPayload[kSendSize];
  std::memset(sendPayload, 'T', kSendSize);
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 2),
          msn,
          kOtherTag,
          /*posn=*/0,
          sendPayload,
          kSendSize),
      kEcnECT0);
  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "the other tag must still complete the send it receives";
  const auto otherCqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(otherCqe.workReqId, kOtherTagReceiveId)
      << "the completion must report the receive posted on the other tag";
  EXPECT_EQ(otherCqe.status, kSuccess)
      << "the other tag's send must complete as it would with no failure "
         "beside it";
  EXPECT_EQ(std::memcmp(otherTagBuffer, sendPayload, kSendSize), 0)
      << "the other tag's send must be placed in its receive";
}

/*
 * A plain write consumes no receive. Once ibv_dereg_mr returns, its next
 * packet places no byte, the responder NAKs it as it does a write to an rkey it
 * never registered, and no completion is reported.
 */
TEST_F(ReceiverTest, APlainWriteStopsPlacingOnceItsRegionIsDeregistered) {
  std::vector<char> region(2 * 4096, 0);
  auto* regionMr = mrs.reg_mr(
      nullptr,
      region.data(),
      region.size(),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(regionMr, nullptr);
  const uint32_t rkey = regionMr->rkey;

  simulatePlainWritePacket(region, rkey, /*posn=*/0, 'A');
  ASSERT_EQ(region.front(), 'A')
      << "precondition: the first packet lands while its region is registered";
  ASSERT_TRUE(mrs.dereg_mr(*regionMr))
      << "precondition: the region is registered, so the client can "
         "deregister it";

  expectReplyStatus(
      AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR,
      "a packet for a deregistered destination is refused as an invalid rkey "
      "is");
  simulatePlainWritePacket(region, rkey, /*posn=*/1, 'B');

  EXPECT_TRUE(
      std::all_of(
          region.begin() + 4096, region.end(), [](char c) { return c == 0; }))
      << "no byte of the message may land in the region once ibv_dereg_mr "
         "has returned";
  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "the write's tag must enter error, as it does for a write to an "
         "rkey that was never registered";
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "a plain write consumes no receive, so its failure has no "
         "completion to report";
}

/*
 * Registering the same memory again issues a new key. The new registration
 * must not admit a message bound under the old key.
 */
TEST_F(
    ReceiverTest,
    AWriteBoundToADeregisteredKeyStaysRefusedAfterReregistration) {
  std::vector<char> region(2 * 4096, 0);
  constexpr int kAccess = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE;
  auto* regionMr = mrs.reg_mr(nullptr, region.data(), region.size(), kAccess);
  ASSERT_NE(regionMr, nullptr);
  const uint32_t oldRkey = regionMr->rkey;

  simulatePlainWritePacket(region, oldRkey, /*posn=*/0, 'A');
  ASSERT_EQ(region.front(), 'A')
      << "precondition: the first packet lands while its region is registered";
  ASSERT_TRUE(mrs.dereg_mr(*regionMr))
      << "precondition: the region is registered, so the client can "
         "deregister it";
  auto* reregisteredMr =
      mrs.reg_mr(nullptr, region.data(), region.size(), kAccess);
  ASSERT_NE(reregisteredMr, nullptr);
  ASSERT_NE(reregisteredMr->rkey, oldRkey)
      << "precondition: the new registration has a key of its own, or this "
         "case cannot tell the two registrations apart";

  expectReplyStatus(
      AckStatus::NAK_ADDRESS_INVALID_ACCESS_ERROR,
      "the message's rkey identifies no registered region, whatever now "
      "covers its memory");
  simulatePlainWritePacket(region, oldRkey, /*posn=*/1, 'B');

  EXPECT_TRUE(
      std::all_of(
          region.begin() + 4096, region.end(), [](char c) { return c == 0; }))
      << "a write admitted under the old key must not place bytes through the "
         "new registration";
}

/*
 * A send is placed in the receive its client posted, whose buffer is checked
 * once, when the message binds to it. Deregistering that buffer's region stops
 * the send the same way: the packet arriving after ibv_dereg_mr returns places
 * no byte, the responder NAKs it as it does a send it has no writable buffer
 * for, and the receive completes in error.
 */
TEST_F(ReceiverTest, ASendStopsPlacingOnceItsReceiveBufferIsDeregistered) {
  constexpr uint32_t kMtu = 4096;
  constexpr uint32_t kMessageLength = 2 * kMtu;
  std::vector<char> receiveBuffer(kMessageLength, 0);
  constexpr uint64_t kReceiveId = 71;
  struct ibv_mr* const receiveMr =
      postReceiveWqe(receiveBuffer.data(), kMessageLength, kReceiveId);
  ASSERT_NE(receiveMr, nullptr);

  std::vector<char> firstPayload(kMtu, 'A');
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          msn,
          kMetaRoceInitialTag,
          /*posn=*/0,
          firstPayload.data(),
          kMtu),
      kEcnECT0);
  ASSERT_TRUE(
      std::equal(
          firstPayload.begin(), firstPayload.end(), receiveBuffer.begin()))
      << "precondition: the first packet lands while the receive's region is "
         "registered";

  ASSERT_TRUE(mrs.dereg_mr(*receiveMr))
      << "precondition: the region is registered, so the client can "
         "deregister it";

  std::vector<char> secondPayload(kMtu, 'B');
  expectReplyStatus(
      AckStatus::NAK_OPERATIONAL_ERROR,
      "the receive buffer is the responder's own, so its deregistration is an "
      "operational error");
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          msn,
          kMetaRoceInitialTag,
          /*posn=*/1,
          secondPayload.data(),
          kMtu),
      kEcnECT0);

  EXPECT_TRUE(
      std::all_of(
          receiveBuffer.begin() + kMtu,
          receiveBuffer.end(),
          [](char c) { return c == 0; }))
      << "no byte of the send may land in the receive once ibv_dereg_mr has "
         "returned";
  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "the send's tag must enter error, as it does for a send with no "
         "writable buffer";
  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "the receive must complete, or its client waits for it forever";
  const auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.workReqId, kReceiveId)
      << "the completion must report the receive the send was placed in";
  EXPECT_EQ(cqe.status, kLocalProtErr)
      << "the receive must complete in error: the send it reports never "
         "fully landed";
}

/*
 * Tests that a SEND packet with zero-byte payload is accepted. Per spec
 * 8.2.3 table "Zero-byte opcodes", SEND permits zero-byte payloads (used
 * for synchronization barriers and control signaling).
 */
TEST_F(ReceiverTest, AcceptZeroPayloadSend) {
  // Post a zero-length receive WQE to consume the incoming SEND.
  postReceiveWqe(/*buffer=*/nullptr, /*bufferSize=*/0);

  auto dataPacket = buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn);

  // No NAK should be generated; the receiver may emit an ACK on the socket.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AtLeast(0));
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should remain in normal state after zero-payload SEND is "
         "accepted per spec 8.2.3";
  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "the posted recv WQE should complete with the zero-byte SEND";
}

/*
 * Tests that a BRNR (Buffer Receiver Not Ready) ACK is generated when
 * the receiver gets a data packet with an unregistered tag.
 *
 * This exercises the full Receiver -> RxFlow -> BRNR pipeline:
 * 1. Receiver skips tag-dependent operations for the unknown tag
 * 2. RxFlow::processNewDataPacket sets wqe=nullptr, triggering BRNR
 * 3. RxFlow::processDataPacket builds the BRNR ACK
 * 4. The ACK is enqueued on the RxFlow for the sender to retrieve
 */
TEST_F(ReceiverTest, SendBrnrForInvalidTag) {
  // Tag 99 does not exist on QP 456 (only tag 0 is registered by default)
  uint8_t invalidTag = 99;
  auto dataPacket =
      buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn, invalidTag);

  // Simulate receiving the packet — BRNR ACK is enqueued on the RxFlow,
  // not sent directly on the receiver socket.
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  // Dequeue the BRNR ACK from the RxFlow
  auto lockedMap = qpNumToQp_.rlock();
  auto& qp = lockedMap->at(dstQp);
  auto* rxFlow = qp->getRxFlowById(flowId);
  auto egressPacket = rxFlow->getNextAckToSend();
  ASSERT_NE(egressPacket, nullptr)
      << "a BRNR ACK should be enqueued for the invalid tag";

  auto* ackPacket = dynamic_cast<AckPacket*>(egressPacket->packet.get());
  ASSERT_NE(ackPacket, nullptr);

  EXPECT_EQ(ackPacket->getAckHeader().getAckStatus(), AckStatus::BRNR)
      << "invalid tag should produce a BRNR response";
  EXPECT_EQ(
      ackPacket->getAckHeader().getRnrBackoffTimeExp(), kBrnrBackoffTimeExp)
      << "backoff exponent should match kBrnrBackoffTimeExp";
  EXPECT_EQ(ackPacket->getAckHeader().getTag(), 0)
      << "BRNR ACK for an invalid tag should fall back to tag 0";
}

/*
 * Tests that a BRNR ACK is generated when the receiver gets a READ
 * packet with an unregistered tag.  READ operations normally bypass
 * the BRNR path (they don't consume receive WQEs), but an invalid
 * tag should still trigger BRNR regardless of opcode.
 */
TEST_F(ReceiverTest, SendBrnrForInvalidTagRead) {
  uint8_t invalidTag = 99;

  BaseHeader::Opcode opCode(BaseHeader::Opcode::OperationType::READ);
  const BaseHeader baseHeader = BaseHeader::BaseHeaderBuilder()
                                    .setSrcQp(srcQp)
                                    .setDstQp(dstQp)
                                    .setFlowId(flowId)
                                    .setOpcode(std::move(opCode))
                                    .setVersion(0)
                                    .build();

  const auto nowNs = static_cast<uint32_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::high_resolution_clock::now().time_since_epoch())
          .count());

  const DataHeader dataHeader = DataHeader::DataHeaderBuilder()
                                    .setFsn(fsn)
                                    .setUna(fsn)
                                    .setPosn(0)
                                    .setMsn(msn)
                                    .setTag(invalidTag)
                                    .setTimestamp(nowNs)
                                    .setAckRequest(true)
                                    .build();

  // READ requires a ReadWriteHeader; values are irrelevant for invalid-tag path
  const ReadWriteHeader readWriteHeader(0, 0, 0);
  auto dataPacket = std::make_unique<ReadWritePacket>(
      baseHeader, dataHeader, readWriteHeader, nullptr, 0);

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  auto lockedMap = qpNumToQp_.rlock();
  auto& qp = lockedMap->at(dstQp);
  auto* rxFlow = qp->getRxFlowById(flowId);
  auto egressPacket = rxFlow->getNextAckToSend();
  ASSERT_NE(egressPacket, nullptr)
      << "a BRNR ACK should be enqueued for a READ with an invalid tag";

  auto* ackPacket = dynamic_cast<AckPacket*>(egressPacket->packet.get());
  ASSERT_NE(ackPacket, nullptr);

  EXPECT_EQ(ackPacket->getAckHeader().getAckStatus(), AckStatus::BRNR)
      << "READ with invalid tag should produce a BRNR response";
  EXPECT_EQ(
      ackPacket->getAckHeader().getRnrBackoffTimeExp(), kBrnrBackoffTimeExp)
      << "backoff exponent should match kBrnrBackoffTimeExp";
  EXPECT_EQ(ackPacket->getAckHeader().getTag(), 0)
      << "BRNR ACK for an invalid tag should fall back to tag 0";
}

/*
 * Tests that an inbound msn before the receive window (a READ with msn < cdmsn)
 * yields a BRNR, not a fatal NAK or QP error. An out-of-range msn on a
 * deliverable message is answered with an RNR (backoff + retry), leaving the QP
 * operational. A READ is used so the no-receive-WQE BRNR trigger does not fire
 * -- only the before-window msn produces the BRNR.
 */
TEST_F(ReceiverTest, SendBrnrForMsnBeforeWindow) {
  constexpr uint16_t kStaleMsn = 10; // before the fixture's cdmsn

  char readBuf[8] = {};
  auto dataPacket = buildTestWritePacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      kStaleMsn,
      /*remoteAddress=*/0,
      /*remoteKey=*/0,
      readBuf,
      sizeof(readBuf),
      BaseHeader::Opcode::OperationType::READ);

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  auto lockedMap = qpNumToQp_.rlock();
  auto& qp = lockedMap->at(dstQp);
  auto* rxFlow = qp->getRxFlowById(flowId);
  auto egressPacket = rxFlow->getNextAckToSend();
  ASSERT_NE(egressPacket, nullptr)
      << "an out-of-window msn should enqueue a BRNR ACK";
  auto* ackPacket = dynamic_cast<AckPacket*>(egressPacket->packet.get());
  ASSERT_NE(ackPacket, nullptr);
  EXPECT_EQ(ackPacket->getAckHeader().getAckStatus(), AckStatus::BRNR)
      << "an msn before the receive window must yield BRNR, not a fatal NAK or a "
         "QP-fatal error";
  EXPECT_EQ(
      ackPacket->getAckHeader().getRnrBackoffTimeExp(), kBrnrBackoffTimeExp)
      << "BRNR backoff exponent should match kBrnrBackoffTimeExp";
  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "an out-of-window msn must leave the QP operational (recoverable)";
}

/*
 * An out-of-window SEND (msn <= cdmsn) must be BRNR'd before it binds the
 * posted receive WQE to its stale msn; otherwise a stale/replayed SEND steals
 * the WQE the legitimate request needs. SEND is used because its WQE binding
 * (assignInitiatorMsnToReceiveWqeIfNeeded) has no stale-msn guard of its own.
 */
TEST_F(ReceiverTest, OutOfWindowSendDoesNotBindPostedReceiveWqe) {
  constexpr uint32_t kBufSize = 16;
  char recvBuffer[kBufSize] = {};
  postReceiveWqe(recvBuffer, kBufSize);

  char payload[kBufSize];
  std::memset(payload, 'S', kBufSize);
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          /*msn=*/kFixtureCdmsn,
          /*tag=*/0,
          /*posn=*/0,
          payload,
          kBufSize),
      kEcnECT0);

  auto lockedMap = qpNumToQp_.rlock();
  auto& qp = lockedMap->at(dstQp);
  auto* rxFlow = qp->getRxFlowById(flowId);
  auto egressPacket = rxFlow->getNextAckToSend();
  ASSERT_NE(egressPacket, nullptr)
      << "an out-of-window SEND should enqueue a BRNR ACK";
  auto* ackPacket = dynamic_cast<AckPacket*>(egressPacket->packet.get());
  ASSERT_NE(ackPacket, nullptr);
  EXPECT_EQ(ackPacket->getAckHeader().getAckStatus(), AckStatus::BRNR)
      << "an out-of-window SEND must yield BRNR, not bind and deliver";
  EXPECT_EQ(
      qp->getTag(kMetaRoceInitialTag)
          ->getReceiveWqe(
              BaseHeader::Opcode::OperationType::SEND, kFixtureCdmsn),
      nullptr)
      << "the stale SEND must not bind the posted receive WQE to its "
         "out-of-window msn; the WQE must stay available for the real request";
  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "an out-of-window SEND must leave the QP operational";
}

/*
 * An out-of-window WRITE (msn <= cdmsn) must be BRNR'd before it creates a
 * virtual receive WQE. WRITE is the partially-guarded case: createVirtualRWqe
 * self-guards only on `before(msn, cdmsn)` (strictly less-than), so at
 * msn == cdmsn it would otherwise register a virtual receive WQE for an
 * already-delivered msn; the out-of-window gate closes that boundary.
 */
TEST_F(ReceiverTest, OutOfWindowWriteDoesNotCreateVirtualReceiveWqe) {
  char regionBuffer[4096] = {};
  auto* mr = mrs.reg_mr(
      nullptr,
      regionBuffer,
      sizeof(regionBuffer),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(mr, nullptr);

  constexpr int kLen = 64;
  std::vector<char> payload(kLen, 'W');
  mockReceiver_->simulateReceivePacket(
      buildTestWritePacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          /*msn=*/kFixtureCdmsn,
          reinterpret_cast<uint64_t>(regionBuffer),
          mr->rkey,
          payload.data(),
          kLen,
          BaseHeader::Opcode::OperationType::WRITE),
      kEcnECT0);

  auto lockedMap = qpNumToQp_.rlock();
  auto& qp = lockedMap->at(dstQp);
  auto* rxFlow = qp->getRxFlowById(flowId);
  auto egressPacket = rxFlow->getNextAckToSend();
  ASSERT_NE(egressPacket, nullptr)
      << "an out-of-window WRITE should enqueue a BRNR ACK";
  auto* ackPacket = dynamic_cast<AckPacket*>(egressPacket->packet.get());
  ASSERT_NE(ackPacket, nullptr);
  EXPECT_EQ(ackPacket->getAckHeader().getAckStatus(), AckStatus::BRNR)
      << "an out-of-window WRITE at msn == cdmsn must yield BRNR";
  EXPECT_EQ(
      qp->getTag(kMetaRoceInitialTag)
          ->getReceiveWqe(
              BaseHeader::Opcode::OperationType::WRITE, kFixtureCdmsn),
      nullptr)
      << "the out-of-window WRITE must not create a virtual receive WQE at "
         "msn == cdmsn, the boundary createVirtualRWqe's before-guard misses";
  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "an out-of-window WRITE must leave the QP operational";
}

/*
 * Tests that a READ_RESP whose msn matches no pending initiator WQE is
 * discarded (payload dropped, no completion, QP operational) and is not RNR'd
 * -- an RNR would tell the responder to retransmit a response we can never
 * match. An unmatched ATOMIC_ACK_RESP is handled the same.
 */
TEST_F(ReceiverTest, DiscardUnmatchedReadResp) {
  // No READ WQE is posted, so no pending msn matches this response.
  constexpr uint16_t kUnmatchedMsn = 7;
  char respPayload[64] = {};
  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      kUnmatchedMsn,
      /*tag=*/0,
      /*posn=*/0,
      respPayload,
      sizeof(respPayload),
      BaseHeader::Opcode::OperationType::READ_RESP);

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "an unmatched read response must leave the QP operational";
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "an unmatched read response completes no WQE";

  // Any ack that goes out (the FSN is still acked) must not be an RNR.
  auto lockedMap = qpNumToQp_.rlock();
  auto* rxFlow = lockedMap->at(dstQp)->getRxFlowById(flowId);
  auto egressPacket = rxFlow->getNextAckToSend();
  if (egressPacket != nullptr) {
    auto* ackPacket = dynamic_cast<AckPacket*>(egressPacket->packet.get());
    ASSERT_NE(ackPacket, nullptr);
    const auto status = ackPacket->getAckHeader().getAckStatus();
    EXPECT_NE(status, AckStatus::BRNR)
        << "an unmatched read response must be discarded, not BRNR'd";
    EXPECT_NE(status, AckStatus::HRNR)
        << "an unmatched read response must not be HRNR'd either";
  }
}

/*
 * Sends, writes, reads and atomics all draw msns from one sequence, so a
 * response's msn alone can match any of them. A peer answering a send is
 * contradicting the protocol: nothing was asked of it. Delivering anyway would
 * write the response into the send's source buffer, memory the client handed
 * over to be read and never to be written. The frame is dropped without an ack,
 * so the peer is not told it was taken.
 */
TEST_F(ReceiverTest, DiscardAReadRespMatchingASend) {
  constexpr uint32_t kSendSize = 4096;
  std::array<char, kSendSize> sendBuffer{};
  sendBuffer.fill('S');

  uint16_t sendMsn = 0;
  {
    auto lockedMap = qpNumToQp_.rlock();
    auto* qp = lockedMap->at(dstQp).get();
    auto tag = qp->getTag(kMetaRoceInitialTag);
    auto sendWqe = std::make_unique<SendWqe>(
        /*workReqId=*/99, oneSge(sendBuffer), qp->getMtu());
    Wqe* posted = sendWqe.get();
    postToTag(*tag, std::move(sendWqe), qp->getMtu());
    ASSERT_TRUE(posted->getMsn().has_value())
        << "precondition: the send must hold an msn for a response to match";
    sendMsn = posted->getMsn().value();
  }

  std::array<char, kSendSize> respPayload{};
  respPayload.fill('R');
  auto readRespPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      sendMsn,
      /*tag=*/0,
      /*posn=*/0,
      respPayload.data(),
      kSendSize,
      BaseHeader::Opcode::OperationType::READ_RESP);

  mockReceiver_->simulateReceivePacket(std::move(readRespPacket), kEcnECT0);

  std::array<char, kSendSize> untouched{};
  untouched.fill('S');
  EXPECT_EQ(sendBuffer, untouched)
      << "the send's buffer is its source, so a response written into it would "
         "corrupt memory the client only offered to be read";
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "a response the peer had no request for completes nothing";
  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "one contradictory packet is bad input, not a reason to fail the qp";

  // A cumulative ack for earlier frames may still go out; what must not happen
  // is this frame being counted among them.
  auto lockedMap = qpNumToQp_.rlock();
  auto* rxFlow = lockedMap->at(dstQp)->getRxFlowById(flowId);
  auto egressPacket = rxFlow->getNextAckToSend();
  if (egressPacket != nullptr) {
    auto* ackPacket = dynamic_cast<AckPacket*>(egressPacket->packet.get());
    ASSERT_NE(ackPacket, nullptr);
    EXPECT_TRUE(before(ackPacket->getAckHeader().getCumulativeFsn(), fsn))
        << "acking through this frame tells the peer it was taken, and it was "
           "not";
  }
}

/*
 * A write is a ReadWriteWqe, the same class a read uses, so the type assert on
 * the read-response path accepts one and the only barrier left is the local
 * permission check -- which a buffer registered for local write passes. This
 * is the quiet case: no assert fires and the peer's payload lands in the
 * write's source buffer. The work type is what separates them.
 */
TEST_F(ReceiverTest, DiscardAReadRespMatchingAWrite) {
  constexpr uint32_t kWriteSize = 4096;
  std::array<char, kWriteSize> writeBuffer{};
  writeBuffer.fill('W');

  uint16_t writeMsn = 0;
  {
    auto lockedMap = qpNumToQp_.rlock();
    auto* qp = lockedMap->at(dstQp).get();
    auto tag = qp->getTag(kMetaRoceInitialTag);
    auto writeWqe = std::make_unique<ReadWriteWqe>(
        Wqe::WorkType::kWrite,
        /*workReqId=*/77,
        oneSge(
            writeBuffer,
            // Registered for local write, so the permission check cannot be
            // what saves the buffer here.
            mrs.reg_mr(
                   nullptr,
                   writeBuffer.data(),
                   kWriteSize,
                   IBV_ACCESS_LOCAL_WRITE)
                ->lkey),
        qp->getMtu(),
        /*remoteAddress=*/0x2000,
        /*rkey=*/1,
        /*send_flags=*/IBV_SEND_SIGNALED);
    Wqe* posted = writeWqe.get();
    postToTag(*tag, std::move(writeWqe), qp->getMtu());
    ASSERT_TRUE(posted->getMsn().has_value())
        << "precondition: the write must hold an msn for a response to match";
    writeMsn = posted->getMsn().value();
  }

  std::array<char, kWriteSize> respPayload{};
  respPayload.fill('R');
  auto readRespPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      writeMsn,
      /*tag=*/0,
      /*posn=*/0,
      respPayload.data(),
      kWriteSize,
      BaseHeader::Opcode::OperationType::READ_RESP);

  mockReceiver_->simulateReceivePacket(std::move(readRespPacket), kEcnECT0);

  std::array<char, kWriteSize> untouched{};
  untouched.fill('W');
  EXPECT_EQ(writeBuffer, untouched)
      << "the write's buffer holds what the client asked to be sent; a "
         "response written over it changes the data mid-flight";
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "a write asked the peer for no response, so none completes it";
}

/*
 * The atomic-ack branch is the one where a mismatch is undefined rather than
 * merely wrong: it casts the work request found for the msn to AtomicWqe to
 * read the key it writes the responder's value under, and the DCHECK standing
 * over that cast is compiled out of an opt build. A send reaching it is a
 * SendWqe, so the key comes off the wrong object.
 */
TEST_F(ReceiverTest, DiscardAnAtomicAckMatchingASend) {
  constexpr uint32_t kSendSize = 4096;
  std::array<char, kSendSize> sendBuffer{};
  sendBuffer.fill('S');

  uint16_t sendMsn = 0;
  {
    auto lockedMap = qpNumToQp_.rlock();
    auto* qp = lockedMap->at(dstQp).get();
    auto tag = qp->getTag(kMetaRoceInitialTag);
    auto sendWqe = std::make_unique<SendWqe>(
        /*workReqId=*/55, oneSge(sendBuffer), qp->getMtu());
    Wqe* posted = sendWqe.get();
    postToTag(*tag, std::move(sendWqe), qp->getMtu());
    ASSERT_TRUE(posted->getMsn().has_value())
        << "precondition: the send must hold an msn for an atomic ack to match";
    sendMsn = posted->getMsn().value();
  }

  mockReceiver_->simulateReceivePacket(
      buildTestAtomicAckPacket(
          srcQp, dstQp, flowId, fsn, sendMsn, /*origRemoteData=*/0xfeedfaceULL),
      kEcnECT0);

  std::array<char, kSendSize> untouched{};
  untouched.fill('S');
  EXPECT_EQ(sendBuffer, untouched)
      << "the atomic result is written straight to the work request's buffer "
         "address, so a send reaching that write loses the first eight bytes "
         "of what the client asked to be sent";
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "a send asked the peer for no atomic result, so none completes it";
  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "one contradictory packet is bad input, not a reason to fail the qp";
}

/*
 * Reads and atomics also share the msn sequence, so a response of one kind can
 * name an outstanding work request of the other. An atomic ack taken for a read
 * writes eight bytes under a key read off an object that is not an atomic work
 * request; a read response taken for an atomic scatters into the atomic's
 * result buffer. Either response is dropped unacked, and the work request it
 * named stays outstanding until its own response completes it.
 */
TEST_F(ReceiverTest, DiscardReadAndAtomicResponsesMatchingEachOthersRequest) {
  constexpr uint64_t kRequestWrId = 31;
  constexpr uint64_t kAtomicResult = 0xfeedfaceULL;
  using ResultBuffer = std::array<char, kAtomicOperationSizeBytes>;
  ResultBuffer sentinel{};
  sentinel.fill('Z');
  ResultBuffer readData{};
  readData.fill('R');
  ResultBuffer atomicData{};
  std::memcpy(atomicData.data(), &kAtomicResult, sizeof(kAtomicResult));

  for (const bool requestIsRead : {true, false}) {
    SCOPED_TRACE(
        requestIsRead ? "an atomic ack on an outstanding read's msn"
                      : "a read response on an outstanding atomic's msn");
    qpNumToQp_.wlock()->clear();
    buildQp();

    alignas(uint64_t) ResultBuffer buffer = sentinel;
    const uint16_t requestMsn = requestIsRead
        ? postReadWqe(buffer.data(), buffer.size(), buffer.size(), kRequestWrId)
        : postAtomicWqe(buffer.data(), kRequestWrId);

    auto readResp = [&]() -> std::unique_ptr<Packet> {
      return buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          requestMsn,
          /*tag=*/0,
          /*posn=*/0,
          readData.data(),
          readData.size(),
          BaseHeader::Opcode::OperationType::READ_RESP);
    };
    auto atomicAck = [&]() -> std::unique_ptr<Packet> {
      return buildTestAtomicAckPacket(
          srcQp, dstQp, flowId, fsn, requestMsn, kAtomicResult);
    };

    mockReceiver_->simulateReceivePacket(
        requestIsRead ? atomicAck() : readResp(), kEcnECT0);

    EXPECT_EQ(buffer, sentinel)
        << "the buffer belongs to a work request of the other kind, so a "
           "response written there corrupts that work request's result";
    EXPECT_EQ(cq->getNumCompletedWqes(), 0)
        << "a response of the other kind completes no work request, the one "
           "whose msn it named included";
    EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
        << "one contradictory packet is bad input, not a reason to fail the qp";
    {
      auto lockedMap = qpNumToQp_.rlock();
      auto* rxFlow = lockedMap->at(dstQp)->getRxFlowById(flowId);
      auto egressPacket = rxFlow->getNextAckToSend();
      if (egressPacket != nullptr) {
        auto* ackPacket = dynamic_cast<AckPacket*>(egressPacket->packet.get());
        ASSERT_NE(ackPacket, nullptr);
        EXPECT_TRUE(before(ackPacket->getAckHeader().getCumulativeFsn(), fsn))
            << "acking through this frame tells the peer it was taken, and it "
               "was not";
      }
    }

    // The discarded frame left its fsn unreceived, so the right response
    // arrives on the same one.
    mockReceiver_->simulateReceivePacket(
        requestIsRead ? readResp() : atomicAck(), kEcnECT0);

    ASSERT_EQ(cq->getNumCompletedWqes(), 1)
        << "the work request stays outstanding through the discard, so its "
           "own response must still complete it";
    const auto cqe = folly::coro::blockingWait(cq->pollCq());
    EXPECT_EQ(cqe.status, kSuccess)
        << "the discard leaves the work request intact for its own response";
    EXPECT_EQ(cqe.workReqId, kRequestWrId)
        << "the completion reports the work request the response replies to";
    EXPECT_EQ(buffer, requestIsRead ? readData : atomicData)
        << "the work request's own response holds the result the client "
           "asked for";
  }
}

/*
 * Tests that a padded last-posn packet with valid 4-byte alignment is accepted.
 * The receiver should accept the packet without sending a NAK when the payload
 * size is slightly larger than expected but aligns to a 4-byte boundary.
 *
 * Example: expected=101 bytes, actual=104 bytes (3 bytes padding to reach
 * 4-byte alignment)
 */
TEST_F(ReceiverTest, AcceptPaddedLastPosnPacket) {
  // Create a receive buffer of 101 bytes - not 4-byte aligned
  constexpr uint32_t kRecvBufferSize = 101;
  char recvBuffer[kRecvBufferSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  // Send a packet with 104 bytes payload (padded to 4-byte boundary)
  // This should be accepted because:
  // 1. It's the last posn (posn 0 for a sub-MTU message)
  // 2. actualPayloadSize (104) > expectedPayloadSize (101)
  // 3. actualPayloadSize (104) is a multiple of 4
  // 4. actualPayloadSize (104) <= paddedExpectedSize ((101+3) & ~3 = 104)
  constexpr uint32_t kPaddedPayloadSize = 104;
  char payload[kPaddedPayloadSize];
  std::memset(payload, 'X', kRecvBufferSize); // Data
  std::memset(payload + kRecvBufferSize, 0, 3); // Padding bytes

  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kPaddedPayloadSize);

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  // Verify QP is NOT in error state
  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should not enter error state for a valid padded last-posn packet";

  // Verify that only the expected 101 bytes were delivered (padding ignored)
  for (uint32_t i = 0; i < kRecvBufferSize; i++) {
    EXPECT_EQ(recvBuffer[i], 'X')
        << "Byte " << i << " should contain the delivered data";
  }

  // Verify completion was generated
  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "receive WQE should complete successfully";
}

TEST_F(ReceiverTest, PaddingInferenceRequiresZeroPaddingField) {
  constexpr uint32_t kRecvBufferSize = 101;
  constexpr uint32_t kPayloadSize = 104;
  constexpr uint8_t kPadding = 1;
  char recvBuffer[kRecvBufferSize] = {};
  char payload[kPayloadSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kPayloadSize,
      BaseHeader::Opcode::OperationType::SEND,
      std::nullopt,
      kPadding);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "padding inference requires a zero Padding field, so the payload beyond "
      "the disclosed padding is a length error");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "a nonzero Padding field should make any remaining excess payload a "
         "length error";
}

/*
 * Tests that padded packets are only accepted for the last posn, not for
 * intermediate positions which must have exactly MTU bytes.
 */
TEST_F(ReceiverTest, RejectPaddedNonLastPosnPacket) {
  // Create a multi-packet message (5000 bytes at MTU 4096 = 2 POSNs)
  constexpr uint32_t kRecvBufferSize = 5000;
  char recvBuffer[kRecvBufferSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  // Send POSN 0 with 4100 bytes (not exactly MTU, has "padding")
  // This should be rejected because POSN 0 is not the last position
  // and must have exactly MTU (4096) bytes
  constexpr uint32_t kBadPayloadSize = 4100;
  char payload[kBadPayloadSize] = {};
  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kBadPayloadSize);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "a posn before the message's last must carry exactly one MTU");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state when a non-last POSN has wrong size";
}

/*
 * Tests that the receiver rejects packets with too much padding (> 3 bytes)
 * on the last posn. Padding is only allowed up to 3 bytes to reach a 4-byte
 * boundary.
 */
TEST_F(ReceiverTest, RejectExcessivePaddingOnLastPosn) {
  // Create a receive buffer of 100 bytes (already 4-byte aligned)
  constexpr uint32_t kRecvBufferSize = 100;
  char recvBuffer[kRecvBufferSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  // Send a packet with 104 bytes payload - this is 4 bytes more than expected
  // Since expected (100) is already 4-byte aligned, no padding is allowed
  // paddedExpectedSize = (100 + 3) & ~3 = 100, so 104 > 100 is invalid
  constexpr uint32_t kExcessPaddedPayloadSize = 104;
  char payload[kExcessPaddedPayloadSize] = {};
  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kExcessPaddedPayloadSize);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "padding may extend the last posn only to the next 4-byte boundary");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state when padding exceeds 4-byte alignment";
}

/*
 * Tests that the receiver rejects padded packets that don't align to a
 * 4-byte boundary.
 */
TEST_F(ReceiverTest, RejectNonAlignedPaddingOnLastPosn) {
  // Create a receive buffer of 101 bytes
  constexpr uint32_t kRecvBufferSize = 101;
  char recvBuffer[kRecvBufferSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  // Send a packet with 103 bytes payload - this is 2 bytes of padding
  // but 103 is not a multiple of 4, so it should be rejected
  constexpr uint32_t kNonAlignedPayloadSize = 103;
  char payload[kNonAlignedPayloadSize] = {};
  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kNonAlignedPayloadSize);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "a padded last posn must end on a 4-byte boundary");
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should enter error state when padding doesn't reach 4-byte alignment";
}

/*
 * Tests various valid padding amounts (1, 2, and 3 bytes) on the last posn.
 * All should be accepted as long as they result in a 4-byte aligned payload.
 * This test uses 1 byte of padding: expected=103, actual=104.
 */
TEST_F(ReceiverTest, AcceptOneBytePaddingOnLastPosn) {
  constexpr uint32_t kRecvBufferSize = 103;
  char recvBuffer[kRecvBufferSize];
  std::memset(recvBuffer, 0, sizeof(recvBuffer));
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  constexpr uint32_t kPaddedPayloadSize = 104;
  char payload[kPaddedPayloadSize];
  std::memset(payload, 'A', kRecvBufferSize);
  std::memset(payload + kRecvBufferSize, 0, 1); // 1 byte padding

  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kPaddedPayloadSize);

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "1 byte padding (103->104) should be accepted";

  // Verify only 103 bytes were delivered
  for (uint32_t i = 0; i < kRecvBufferSize; i++) {
    EXPECT_EQ(recvBuffer[i], 'A');
  }
}

/*
 * Tests 2 bytes of padding: expected=102, actual=104.
 */
TEST_F(ReceiverTest, AcceptTwoBytePaddingOnLastPosn) {
  constexpr uint32_t kRecvBufferSize = 102;
  char recvBuffer[kRecvBufferSize];
  std::memset(recvBuffer, 0, sizeof(recvBuffer));
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  constexpr uint32_t kPaddedPayloadSize = 104;
  char payload[kPaddedPayloadSize];
  std::memset(payload, 'B', kRecvBufferSize);
  std::memset(payload + kRecvBufferSize, 0, 2); // 2 bytes padding

  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kPaddedPayloadSize);

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "2 bytes padding (102->104) should be accepted";

  for (uint32_t i = 0; i < kRecvBufferSize; i++) {
    EXPECT_EQ(recvBuffer[i], 'B');
  }
}

/*
 * Tests 3 bytes of padding: expected=101, actual=104.
 */
TEST_F(ReceiverTest, AcceptThreeBytePaddingOnLastPosn) {
  constexpr uint32_t kRecvBufferSize = 101;
  char recvBuffer[kRecvBufferSize];
  std::memset(recvBuffer, 0, sizeof(recvBuffer));
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  constexpr uint32_t kPaddedPayloadSize = 104;
  char payload[kPaddedPayloadSize];
  std::memset(payload, 'C', kRecvBufferSize);
  std::memset(payload + kRecvBufferSize, 0, 3); // 3 bytes padding

  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kPaddedPayloadSize);

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "3 bytes padding (101->104) should be accepted";

  for (uint32_t i = 0; i < kRecvBufferSize; i++) {
    EXPECT_EQ(recvBuffer[i], 'C');
  }
}

/*
 * Tests that exact payload size (no padding) still works correctly.
 */
TEST_F(ReceiverTest, AcceptExactPayloadSizeOnLastPosn) {
  constexpr uint32_t kRecvBufferSize = 100;
  char recvBuffer[kRecvBufferSize] = {};
  postReceiveWqe(recvBuffer, kRecvBufferSize);

  char payload[kRecvBufferSize];
  std::memset(payload, 'Z', kRecvBufferSize);

  auto dataPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kRecvBufferSize);

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "Exact payload size should be accepted";
  EXPECT_EQ(cq->getNumCompletedWqes(), 1)
      << "receive WQE should complete successfully";

  for (uint32_t i = 0; i < kRecvBufferSize; i++) {
    EXPECT_EQ(recvBuffer[i], 'Z') << "All bytes should be delivered correctly";
  }
}

/*
 * A read's destination has one local key, so one region has to cover all of it.
 * A region covering only the first fragment cannot serve the read: it reports
 * a protection error, and no byte of the response reaches the buffer --
 * not even the fragment the short region would have admitted.
 */
TEST_F(ReceiverTest, AReadWhoseRegionCoversPartOfItsBufferWritesNoBytes) {
  constexpr uint32_t kFragment = 4096;
  constexpr uint32_t kReadSize = 2 * kFragment;
  char readBuffer[kReadSize];
  std::memset(readBuffer, 'x', kReadSize);

  // The region stops halfway through the destination.
  const uint16_t readMsn = postReadWqe(readBuffer, kReadSize, kFragment);

  // The first fragment arrives: it falls inside the short region, so a
  // fragment-by-fragment check would admit it.
  char payload[kFragment];
  std::memset(payload, 'R', kFragment);
  auto readRespPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      readMsn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kFragment,
      BaseHeader::Opcode::OperationType::READ_RESP);
  mockReceiver_->simulateReceivePacket(std::move(readRespPacket), kEcnECT0);

  const std::string_view scattered(readBuffer, kReadSize);
  const size_t firstByteWritten = scattered.find_first_not_of('x');
  EXPECT_EQ(firstByteWritten, std::string_view::npos)
      << "the read reports a protection error, so no part of the response may "
         "reach the buffer; byte "
      << firstByteWritten << " was written";

  {
    auto lockedMap = qpNumToQp_.rlock();
    EXPECT_TRUE(
        lockedMap->at(dstQp)->getTag(kMetaRoceInitialTag)->isInErrorState())
        << "leaving the buffer alone is only half of it: the tag must enter "
           "error, which is what has the sender fail this read rather than "
           "leave the client waiting on a response that will never land";
  }
}

/*
 * Tests that a READ_RESP packet with valid payload is processed without
 * generating a NAK.  A ReadWriteWqe (kRead) is posted first so that the
 * receiver can look up the destination buffer by MSN.  The test asserts that
 * no NAK is written to the socket and the QP stays out of error state.
 */
TEST_F(ReceiverTest, HandleReadResp) {
  constexpr uint32_t kReadSize = 4096;
  char readBuffer[kReadSize] = {};

  const uint16_t readMsn = postReadWqe(readBuffer, kReadSize, kReadSize);

  // Build a READ_RESP whose payload matches the READ WQE size.
  char payload[kReadSize];
  std::memset(payload, 'R', kReadSize);
  auto readRespPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      readMsn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kReadSize,
      BaseHeader::Opcode::OperationType::READ_RESP);

  // Any socket write would be a NAK — fail the test if one occurs.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(0);

  mockReceiver_->simulateReceivePacket(std::move(readRespPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "QP should not enter error state for a valid READ_RESP";

  // Verify the payload was actually written to the read buffer.
  EXPECT_EQ(std::memcmp(readBuffer, payload, kReadSize), 0)
      << "READ_RESP payload should be written to the read buffer";
}

/*
 * A read posted with several sges takes its response across them in order,
 * each sge validated under its own key.
 */
TEST_F(ReceiverTest, AReadResponseScattersAcrossTheReadsSges) {
  std::vector<uint8_t> first(1000, 'x');
  std::vector<uint8_t> second(2000, 'x');
  std::vector<uint8_t> third(1096, 'x');
  const uint16_t readMsn = postSegmentedReadWqe(
      {folly::MutableByteRange(first.data(), first.size()),
       folly::MutableByteRange(second.data(), second.size()),
       folly::MutableByteRange(third.data(), third.size())});

  std::vector<uint8_t> payload(first.size() + second.size() + third.size());
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<uint8_t>(i % 251);
  }
  auto readRespPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      readMsn,
      /*tag=*/0,
      /*posn=*/0,
      payload.data(),
      static_cast<uint32_t>(payload.size()),
      BaseHeader::Opcode::OperationType::READ_RESP);
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(0);
  mockReceiver_->simulateReceivePacket(std::move(readRespPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "every sge is registered for local write, so the response is valid";
  std::vector<uint8_t> scattered(first);
  scattered.insert(scattered.end(), second.begin(), second.end());
  scattered.insert(scattered.end(), third.begin(), third.end());
  EXPECT_EQ(scattered, payload)
      << "each response byte must land at its offset, whichever sge holds it";
}

/*
 * Each sge's key identifies its own region, so one unregistered sge fails the
 * read even where the others are valid, and no byte reaches any of them.
 */
TEST_F(ReceiverTest, AReadWithOneUnregisteredSgeWritesNoBytes) {
  std::vector<uint8_t> first(1000, 'x');
  std::vector<uint8_t> second(2000, 'x');
  std::vector<uint8_t> third(1096, 'x');
  const uint16_t readMsn = postSegmentedReadWqe(
      {folly::MutableByteRange(first.data(), first.size()),
       folly::MutableByteRange(second.data(), second.size()),
       folly::MutableByteRange(third.data(), third.size())},
      /*unregisteredIndex=*/1);

  std::vector<uint8_t> payload(
      first.size() + second.size() + third.size(), 'R');
  auto readRespPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      readMsn,
      /*tag=*/0,
      /*posn=*/0,
      payload.data(),
      static_cast<uint32_t>(payload.size()),
      BaseHeader::Opcode::OperationType::READ_RESP);
  mockReceiver_->simulateReceivePacket(std::move(readRespPacket), kEcnECT0);

  for (const auto* buffer : {&first, &second, &third}) {
    EXPECT_EQ(
        std::count(buffer->begin(), buffer->end(), 'x'),
        static_cast<std::ptrdiff_t>(buffer->size()))
        << "the read reports a protection error, so no sge may take any of "
           "the response, including the registered ones";
  }
  auto lockedMap = qpNumToQp_.rlock();
  EXPECT_TRUE(
      lockedMap->at(dstQp)->getTag(kMetaRoceInitialTag)->isInErrorState())
      << "a local protection error must put the tag in error";
}

TEST_F(ReceiverTest, ConcurrentReadsCompleteInTheOrderTheyWereIssued) {
  constexpr uint32_t kReadSize = 64;
  constexpr uint64_t kFirstReadId = 61;
  constexpr uint64_t kSecondReadId = 62;
  char firstBuffer[kReadSize] = {};
  char secondBuffer[kReadSize] = {};
  const uint16_t firstMsn =
      postReadWqe(firstBuffer, kReadSize, kReadSize, kFirstReadId);
  const uint16_t secondMsn =
      postReadWqe(secondBuffer, kReadSize, kReadSize, kSecondReadId);

  // The acks the requester sends back are not what this case is about.
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(AnyNumber());

  char secondPayload[kReadSize];
  std::memset(secondPayload, 'B', kReadSize);
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          static_cast<uint16_t>(fsn + 1),
          secondMsn,
          /*tag=*/0,
          /*posn=*/0,
          secondPayload,
          kReadSize,
          BaseHeader::Opcode::OperationType::READ_RESP,
          /*maybeImmData=*/std::nullopt,
          /*padding=*/0,
          kFixtureRxCsn,
          /*una=*/fsn),
      kEcnECT0);
  EXPECT_EQ(std::memcmp(secondBuffer, secondPayload, kReadSize), 0)
      << "the requester should deliver the second read's response as it "
         "arrives";
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "the requester should hold the second read's completion while the "
         "first read is still outstanding";

  char firstPayload[kReadSize];
  std::memset(firstPayload, 'A', kReadSize);
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          dstQp,
          flowId,
          fsn,
          firstMsn,
          /*tag=*/0,
          /*posn=*/0,
          firstPayload,
          kReadSize,
          BaseHeader::Opcode::OperationType::READ_RESP),
      kEcnECT0);

  ASSERT_EQ(cq->getNumCompletedWqes(), 2)
      << "the first read's response should complete it and release the "
         "second";
  const auto firstCqe = folly::coro::blockingWait(cq->pollCq());
  const auto secondCqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(firstCqe.workReqId, kFirstReadId)
      << "the read issued first should complete first";
  EXPECT_EQ(secondCqe.workReqId, kSecondReadId)
      << "the read issued second should complete behind it";
}

/*
 * Regression: a READ_RESP matching a pending read WQE must be delivered even
 * when cdmsn has advanced past the response's (tx-sequence) msn. The before-
 * window BRNR check excludes responses because a response msn is not in the
 * cdmsn sequence; without that exclusion this response would be wrongly BRNR'd
 * and the read WQE would hang.
 */
TEST_F(ReceiverTest, MatchedReadRespDeliveredDespiteAdvancedCdmsn) {
  constexpr uint32_t kReadSize = 4096;
  char readBuffer[kReadSize] = {};
  constexpr uint64_t kReadWrId = 77;

  const uint16_t readMsn =
      postReadWqe(readBuffer, kReadSize, kReadSize, kReadWrId);
  ASSERT_LT(readMsn, kFixtureCdmsn)
      << "precondition: the read's tx msn must fall before the fixture's cdmsn, "
         "or the response below is not the one this case is about";

  char payload[kReadSize];
  std::memset(payload, 'R', kReadSize);
  auto readRespPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      readMsn,
      /*tag=*/0,
      /*posn=*/0,
      payload,
      kReadSize,
      BaseHeader::Opcode::OperationType::READ_RESP);

  mockReceiver_->simulateReceivePacket(std::move(readRespPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "a matched read response must not error the QP";
  EXPECT_EQ(std::memcmp(readBuffer, payload, kReadSize), 0)
      << "the read response payload must be delivered, not BRNR'd, when cdmsn is "
         "past the response's tx msn";
  ASSERT_EQ(cq->getNumCompletedWqes(), 1) << "the read WQE should complete";
  auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.status, kSuccess)
      << "the matched read response should complete the WQE successfully";
  EXPECT_EQ(cqe.workReqId, kReadWrId);
}

/*
 * A matched READ_RESP with an out-of-range posn must be rejected before
 * delivery, not delivered. The response path skips ensureAndValidateWqe, so the
 * shared posn/payload guard before delivery is what stops addressForPosnMtu
 * from CHECK-aborting the receiver on malformed peer input.
 */
TEST_F(ReceiverTest, MatchedReadRespWithOutOfRangePosnIsRejected) {
  constexpr uint32_t kReadSize = 4096; // one posn at 4096-byte MTU
  char readBuffer[kReadSize] = {};
  uint16_t readMsn = 0;
  {
    auto lockedMap = qpNumToQp_.rlock();
    auto* qp = lockedMap->at(dstQp).get();
    auto tag = qp->getTag(kMetaRoceInitialTag);
    readMsn = tag->getNextMsn();
    auto readWqe = std::make_unique<ReadWriteWqe>(
        Wqe::WorkType::kRead,
        /*workReqId=*/88,
        oneSge(readBuffer),
        qp->getMtu(),
        /*remoteAddress=*/0x1000,
        /*rkey=*/1);
    postToTag(*tag, std::move(readWqe), qp->getMtu());
  }

  char payload[kReadSize];
  std::memset(payload, 'R', kReadSize);
  // posn 1 is out of range for a single-posn (4096-byte) read.
  auto readRespPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      readMsn,
      /*tag=*/0,
      /*posn=*/1,
      payload,
      kReadSize,
      BaseHeader::Opcode::OperationType::READ_RESP);

  // Must not CHECK-abort; the malformed response errors the QP instead.
  mockReceiver_->simulateReceivePacket(std::move(readRespPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "a matched READ_RESP with an out-of-range posn must be rejected (tag "
         "moved to error), not delivered through a CHECK-aborting posn";
}

TEST_F(ReceiverTest, HrnrCancelOnBringUpEndToEnd) {
  constexpr uint32_t noFlowsQpn = 790;
  struct ibv_qp noFlowsIbvQp{};
  auto noFlowsQp = std::make_unique<Qp>(
      noFlowsQpn, *retxTimer, *arbiter, executor, mrs, cq.get(), &noFlowsIbvQp);
  noFlowsQp->setMtu(4096);
  noFlowsQp->addPortPair(
      folly::IPAddress("fc00::1"), folly::IPAddress("fc00::101"));
  noFlowsQp->setRemoteQpNum(srcQp);

  auto congestionController =
      std::make_unique<NiceMock<MockCongestionController>>();
  ON_CALL(*congestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100));
  noFlowsQp->setCongestionController(std::move(congestionController));

  auto* qpRawPtr = noFlowsQp.get();
  qpRawPtr->setIbvQpState(IBV_QPS_INIT);
  qpNumToQp_.wlock()->emplace(noFlowsQpn, std::move(noFlowsQp));

  auto dataPacket =
      buildTestDataPacket(srcQp, noFlowsQpn, /*flowId=*/0, fsn, msn);

  expectReplyStatus(
      AckStatus::HRNR,
      "a queue pair in INIT can reach RTR, so the sender must be able to "
      "retry");

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  LimitedTestSender hrnrMockSender(*arbiter, mockUDPSocketMaker);
  qpRawPtr->setupFlows(1, 1, hrnrMockSender);
  EXPECT_EQ(qpRawPtr->getNextPacketToSend(), nullptr)
      << "no cancel leaves before RTR; setup alone must schedule none";

  qpRawPtr->setIbvQpState(IBV_QPS_RTR);

  auto egressPacket = qpRawPtr->getNextPacketToSend();
  ASSERT_TRUE(egressPacket)
      << "RNR cancel packet should be available after the RTR transition";
  auto* rnrCancelPacket =
      dynamic_cast<RnrCancelPacket*>(egressPacket->packet.get());
  ASSERT_NE(rnrCancelPacket, nullptr) << "Packet should be an RnrCancelPacket";

  EXPECT_EQ(rnrCancelPacket->getRnrCancelHeader().getTag(), kMetaRoceInitialTag)
      << "HRNR cancel should target the initial tag";
  EXPECT_EQ(qpRawPtr->getNextPacketToSend(), nullptr)
      << "bring-up sends one cancel; a second visit must find none";
}

TEST_F(ReceiverTest, RtrTransitionSendsNoCancelWithoutPriorHrnr) {
  constexpr uint32_t noHrnrQpn = 793;
  struct ibv_qp noHrnrIbvQp{};
  auto noHrnrQp = std::make_unique<Qp>(
      noHrnrQpn, *retxTimer, *arbiter, executor, mrs, cq.get(), &noHrnrIbvQp);
  noHrnrQp->setMtu(4096);
  noHrnrQp->addPortPair(
      folly::IPAddress("fc00::1"), folly::IPAddress("fc00::101"));
  noHrnrQp->setRemoteQpNum(srcQp);

  auto congestionController =
      std::make_unique<NiceMock<MockCongestionController>>();
  ON_CALL(*congestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100));
  noHrnrQp->setCongestionController(std::move(congestionController));

  auto* qpRawPtr = noHrnrQp.get();
  qpNumToQp_.wlock()->emplace(noHrnrQpn, std::move(noHrnrQp));

  LimitedTestSender noHrnrMockSender(*arbiter, mockUDPSocketMaker);
  qpRawPtr->setupFlows(1, 1, noHrnrMockSender);
  EXPECT_EQ(qpRawPtr->getNextPacketToSend(), nullptr)
      << "no cancel leaves before RTR; setup alone must schedule none";

  qpRawPtr->setIbvQpState(IBV_QPS_INIT);
  qpRawPtr->setIbvQpState(IBV_QPS_RTR);
  EXPECT_EQ(qpRawPtr->getNextPacketToSend(), nullptr)
      << "no cancel may leave where no HRNR was sent; bring-up cancels only "
         "backoff this receiver requested";
}

TEST_F(ReceiverTest, HrnrAfterSetupFlowsBeforeRtrIsCancelledOnBringUp) {
  constexpr uint32_t raceQpn = 794;
  struct ibv_qp raceIbvQp{};
  auto raceQp = std::make_unique<Qp>(
      raceQpn, *retxTimer, *arbiter, executor, mrs, cq.get(), &raceIbvQp);
  raceQp->setMtu(4096);
  raceQp->addPortPair(
      folly::IPAddress("fc00::1"), folly::IPAddress("fc00::101"));
  raceQp->setRemoteQpNum(srcQp);
  const bool configured =
      raceQp->getTag(kMetaRoceInitialTag)
          ->setReceiveSequenceNumbers(
              {.nextMsn = kFixtureCdmsn + 1, .nextCsn = kFixtureRxCsn});
  ASSERT_TRUE(configured)
      << "precondition: the queue pair must hold the sequencing the "
         "packets are written against";

  auto congestionController =
      std::make_unique<NiceMock<MockCongestionController>>();
  ON_CALL(*congestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100));
  raceQp->setCongestionController(std::move(congestionController));

  auto* qpRawPtr = raceQp.get();
  qpRawPtr->setIbvQpState(IBV_QPS_INIT);
  qpNumToQp_.wlock()->emplace(raceQpn, std::move(raceQp));

  LimitedTestSender raceMockSender(*arbiter, mockUDPSocketMaker);
  qpRawPtr->setupFlows(1, 1, raceMockSender);
  EXPECT_EQ(qpRawPtr->getNextPacketToSend(), nullptr)
      << "no RNR cancel is pending before any HRNR is sent, so setup "
         "alone must schedule none";

  std::vector<AckStatus> replies;
  recordReplyStatuses(replies);
  for (int i = 0; i < 3; ++i) {
    SCOPED_TRACE(i);
    mockReceiver_->simulateReceivePacket(
        buildTestDataPacket(srcQp, raceQpn, /*flowId=*/0, fsn, msn), kEcnECT0);
  }
  EXPECT_EQ(replies, std::vector<AckStatus>(3, AckStatus::HRNR))
      << "an INIT QP must send HRNR even after building its flows";
  EXPECT_EQ(qpRawPtr->getNextPacketToSend(), nullptr)
      << "the cancel must wait for RTR publication, not be sent while the "
         "QP is still in INIT";

  qpRawPtr->setIbvQpState(IBV_QPS_RTR);
  auto egressPacket = qpRawPtr->getNextPacketToSend();
  ASSERT_TRUE(egressPacket)
      << "bring-up must send an RNR cancel for the HRNR sent after "
         "setup; without it the sender waits out the full HRNR backoff";
  auto* rnrCancelPacket =
      dynamic_cast<RnrCancelPacket*>(egressPacket->packet.get());
  ASSERT_NE(rnrCancelPacket, nullptr) << "Packet should be an RnrCancelPacket";
  EXPECT_EQ(rnrCancelPacket->getRnrCancelHeader().getTag(), kMetaRoceInitialTag)
      << "HRNR cancel should target the initial tag";
  EXPECT_EQ(qpRawPtr->getNextPacketToSend(), nullptr)
      << "bring-up sends one cancel; a second visit must find none";

  constexpr uint32_t kRecvBufferSize = 4;
  char recvBuffer[kRecvBufferSize] = {};
  const uint32_t recvLkey =
      mrs.reg_mr(
             nullptr,
             recvBuffer,
             kRecvBufferSize,
             IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE)
          ->lkey;
  postToTag(
      *qpRawPtr->getTag(kMetaRoceInitialTag),
      std::make_unique<ReceiveWqe>(
          /*workReqId=*/42,
          oneSge(recvBuffer, kRecvBufferSize, recvLkey),
          qpRawPtr->getMtu()),
      qpRawPtr->getMtu());
  char payload[1] = {'S'};
  EXPECT_CALL(*mockSocket_, write(_, _)).Times(0);
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp,
          raceQpn,
          /*flowId=*/0,
          fsn,
          msn,
          /*tag=*/0,
          /*posn=*/0,
          payload,
          sizeof(payload),
          BaseHeader::Opcode::OperationType::SEND_IMM_P,
          /*maybeImmData=*/0x12345678,
          /*padding=*/0),
      kEcnECT0);
  EXPECT_TRUE(qpRawPtr->hasCompletedReceiveSetup())
      << "receive setup stays complete once the RTR transition publishes it";
  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "the data arriving after RTR should complete the posted receive";
  const auto cqe = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(cqe.status, kSuccess)
      << "the data arriving after RTR should complete successfully";
  EXPECT_EQ(cqe.workReqId, 42)
      << "the completion should correspond to the posted receive WQE";
  EXPECT_EQ(std::memcmp(recvBuffer, payload, sizeof(payload)), 0)
      << "the receiver should deliver the payload arriving after RTR";
}

TEST_F(ReceiverTest, HrnrCancelWaitsForInFlightStartupHrnrReply) {
  constexpr uint32_t delayedQpn = 796;
  struct ibv_qp delayedIbvQp{};
  auto delayedQp = std::make_unique<Qp>(
      delayedQpn, *retxTimer, *arbiter, executor, mrs, cq.get(), &delayedIbvQp);
  delayedQp->setMtu(4096);
  delayedQp->addPortPair(
      folly::IPAddress("fc00::1"), folly::IPAddress("fc00::101"));
  delayedQp->setRemoteQpNum(srcQp);
  ASSERT_TRUE(delayedQp->getTag(kMetaRoceInitialTag)
                  ->setReceiveSequenceNumbers(
                      {.nextMsn = kFixtureCdmsn + 1, .nextCsn = kFixtureRxCsn}))
      << "precondition: the queue pair must hold the receive sequencing "
         "expected in the cancel";

  auto congestionController =
      std::make_unique<NiceMock<MockCongestionController>>();
  ON_CALL(*congestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100));
  delayedQp->setCongestionController(std::move(congestionController));

  auto* qpRawPtr = delayedQp.get();
  qpRawPtr->setIbvQpState(IBV_QPS_INIT);
  qpNumToQp_.wlock()->emplace(delayedQpn, std::move(delayedQp));

  folly::Baton<> replyEntered;
  folly::Baton<> allowReply;
  std::atomic<bool> hrnrSent{false};
  Receiver gatedReceiver(
      qpNumToQp_,
      *pingController_,
      kMetaRoceSendToPort,
      [&](const folly::IPAddress&,
          const ibv_gid_entry&,
          const folly::SocketAddress&,
          std::unique_ptr<Packet> reply) {
        const auto* ack = dynamic_cast<const AckPacket*>(reply.get());
        EXPECT_NE(ack, nullptr)
            << "precondition: a data packet before RTR must produce an "
               "AckPacket";
        if (ack != nullptr) {
          EXPECT_EQ(ack->getAckHeader().getAckStatus(), AckStatus::HRNR)
              << "precondition: the held reply must be a startup HRNR";
        }
        replyEntered.post();
        allowReply.wait();
        hrnrSent.store(true, std::memory_order_release);
      });

  std::thread recvThread([&] {
    auto ingress = std::make_unique<IngressPacket>(
        buildTestDataPacket(srcQp, delayedQpn, /*flowId=*/0, fsn, msn),
        folly::SocketAddress("2001:db8::1", 12345),
        kEcnECT0);
    gatedReceiver.onPacket(
        std::move(ingress), folly::IPAddress("fc00::1"), ibv_gid_entry{});
  });

  replyEntered.wait();

  LimitedTestSender delayedSender(*arbiter, mockUDPSocketMaker);
  qpRawPtr->setupFlows(1, 1, delayedSender);
  qpRawPtr->setIbvQpState(IBV_QPS_RTR);

  EXPECT_EQ(qpRawPtr->getNextPacketToSend(), nullptr)
      << "an RNR-Cancel must not be scheduled before the startup HRNR reply "
         "finishes writing, or a peer drops the early cancel and waits out "
         "the full HRNR backoff";

  allowReply.post();
  recvThread.join();

  ASSERT_TRUE(hrnrSent.load(std::memory_order_acquire))
      << "precondition: the startup HRNR reply must finish before checking "
         "for its cancel";
  auto egressPacket = qpRawPtr->getNextPacketToSend();
  ASSERT_TRUE(egressPacket)
      << "a startup HRNR whose reply finishes after RTR must schedule its "
         "RNR-Cancel so the peer does not wait out the full backoff";
  auto* rnrCancelPacket =
      dynamic_cast<RnrCancelPacket*>(egressPacket->packet.get());
  ASSERT_NE(rnrCancelPacket, nullptr)
      << "the post-HRNR egress packet must be an RnrCancelPacket";
  EXPECT_EQ(rnrCancelPacket->getRnrCancelHeader().getTag(), kMetaRoceInitialTag)
      << "an HRNR cancel must target the initial tag";
  EXPECT_EQ(
      rnrCancelPacket->getRnrCancelHeader().getPostedCsn(),
      static_cast<uint16_t>(kFixtureRxCsn - 1))
      << "the cancel must report tag 0's posted CSN";
  EXPECT_EQ(qpRawPtr->getNextPacketToSend(), nullptr)
      << "one delayed HRNR must schedule one cancel";
}

TEST_F(ReceiverTest, StartupHrnrCompletingAfterErrorSchedulesNoCancel) {
  constexpr uint32_t erroredQpn = 797;
  struct ibv_qp erroredIbvQp{};
  auto erroredQp = std::make_unique<Qp>(
      erroredQpn, *retxTimer, *arbiter, executor, mrs, cq.get(), &erroredIbvQp);
  erroredQp->setMtu(4096);
  erroredQp->addPortPair(
      folly::IPAddress("fc00::1"), folly::IPAddress("fc00::101"));
  erroredQp->setRemoteQpNum(srcQp);

  auto congestionController =
      std::make_unique<NiceMock<MockCongestionController>>();
  ON_CALL(*congestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100));
  erroredQp->setCongestionController(std::move(congestionController));

  auto* qpRawPtr = erroredQp.get();
  qpRawPtr->setIbvQpState(IBV_QPS_INIT);
  qpNumToQp_.wlock()->emplace(erroredQpn, std::move(erroredQp));

  folly::Baton<> replyEntered;
  folly::Baton<> allowReply;
  Receiver gatedReceiver(
      qpNumToQp_,
      *pingController_,
      kMetaRoceSendToPort,
      [&](const folly::IPAddress&,
          const ibv_gid_entry&,
          const folly::SocketAddress&,
          std::unique_ptr<Packet>) {
        replyEntered.post();
        allowReply.wait();
      });

  std::thread recvThread([&] {
    auto ingress = std::make_unique<IngressPacket>(
        buildTestDataPacket(srcQp, erroredQpn, /*flowId=*/0, fsn, msn),
        folly::SocketAddress("2001:db8::1", 12345),
        kEcnECT0);
    gatedReceiver.onPacket(
        std::move(ingress), folly::IPAddress("fc00::1"), ibv_gid_entry{});
  });

  replyEntered.wait();

  LimitedTestSender erroredSender(*arbiter, mockUDPSocketMaker);
  qpRawPtr->setupFlows(1, 1, erroredSender);
  qpRawPtr->setIbvQpState(IBV_QPS_RTR);
  qpRawPtr->setIbvQpState(IBV_QPS_ERR);

  allowReply.post();
  recvThread.join();

  EXPECT_EQ(qpRawPtr->getNextPacketToSend(), nullptr)
      << "a startup HRNR finishing after every tag entered error must not "
         "schedule an RNR-Cancel on an errored QP";
}

TEST_F(ReceiverTest, DataForResetOrPreRtrErrorQpGetsNoReply) {
  qpNumToQp_.wlock()->clear();
  ibvQpStorage.state = IBV_QPS_RESET;
  auto qp = std::make_unique<Qp>(
      dstQp, *retxTimer, *arbiter, executor, mrs, cq.get(), &ibvQpStorage);
  auto* const preRtrQp = qp.get();
  qpNumToQp_.wlock()->emplace(dstQp, std::move(qp));

  std::vector<AckStatus> replies;
  recordReplyStatuses(replies);
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn), kEcnECT0);
  ASSERT_TRUE(replies.empty())
      << "a QP in RESET has not started bring-up, so the sender must not "
         "be asked to back off for it";

  preRtrQp->setIbvQpState(IBV_QPS_INIT);
  preRtrQp->setRemoteQpNum(srcQp);
  preRtrQp->setIbvQpState(IBV_QPS_ERR);
  ASSERT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "precondition: the QP entered ERR from INIT";
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn), kEcnECT0);
  EXPECT_TRUE(replies.empty())
      << "a QP that entered ERR before RTR cannot become ready, so the "
         "sender must not be asked to wait for it";
  EXPECT_EQ(preRtrQp->getNextPacketToSend(), nullptr)
      << "a QP that never reached RTR must not send an RNR-Cancel";
}

TEST_F(ReceiverTest, DataAfterSetupWithErroredTagGetsOperationalErrorNak) {
  constexpr uint32_t errQpn = 796;
  struct ibv_qp errIbvQp{};
  auto errQp = std::make_unique<Qp>(
      errQpn, *retxTimer, *arbiter, executor, mrs, cq.get(), &errIbvQp);
  errQp->setMtu(4096);
  errQp->addPortPair(
      folly::IPAddress("fc00::1"), folly::IPAddress("fc00::101"));
  errQp->setRemoteQpNum(srcQp);
  const bool configured =
      errQp->getTag(kMetaRoceInitialTag)
          ->setReceiveSequenceNumbers(
              {.nextMsn = kFixtureCdmsn + 1, .nextCsn = kFixtureRxCsn});
  ASSERT_TRUE(configured)
      << "precondition: the queue pair must hold the sequencing the "
         "packets are written against";

  auto congestionController =
      std::make_unique<NiceMock<MockCongestionController>>();
  ON_CALL(*congestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100));
  errQp->setCongestionController(std::move(congestionController));

  auto* qpRawPtr = errQp.get();
  qpNumToQp_.wlock()->emplace(errQpn, std::move(errQp));

  LimitedTestSender errMockSender(*arbiter, mockUDPSocketMaker);
  qpRawPtr->setupFlows(1, 1, errMockSender);
  qpRawPtr->setIbvQpState(IBV_QPS_INIT);
  qpRawPtr->setIbvQpState(IBV_QPS_RTR);
  EXPECT_TRUE(qpRawPtr->hasCompletedReceiveSetup())
      << "receive setup is complete once the RTR transition publishes it";

  qpRawPtr->setIbvQpState(IBV_QPS_ERR);
  EXPECT_TRUE(qpRawPtr->hasCompletedReceiveSetup())
      << "an error reached after setup completes must leave receive setup "
         "complete, so the receiver still answers with an error NAK";

  expectReplyStatus(
      AckStatus::NAK_OPERATIONAL_ERROR,
      "the queue pair entered the error state after completing receive setup, "
      "and that error is terminal rather than not-ready");
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(srcQp, errQpn, /*flowId=*/0, fsn, msn), kEcnECT0);
  EXPECT_TRUE(qpRawPtr->hasCompletedReceiveSetup())
      << "error handling must not unpublish completed setup";
}

TEST_F(ReceiverTest, HrnrCancelCarriesThePostedCsn) {
  constexpr uint32_t noFlowsQpn = 792;
  constexpr int kReceivesPosted = 3;
  struct ibv_qp noFlowsIbvQp{};
  auto noFlowsQp = std::make_unique<Qp>(
      noFlowsQpn, *retxTimer, *arbiter, executor, mrs, cq.get(), &noFlowsIbvQp);
  noFlowsQp->setMtu(4096);
  noFlowsQp->addPortPair(
      folly::IPAddress("fc00::1"), folly::IPAddress("fc00::101"));
  noFlowsQp->setRemoteQpNum(srcQp);

  auto congestionController =
      std::make_unique<NiceMock<MockCongestionController>>();
  ON_CALL(*congestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100));
  noFlowsQp->setCongestionController(std::move(congestionController));

  auto* qpRawPtr = noFlowsQp.get();
  qpRawPtr->setIbvQpState(IBV_QPS_INIT);
  qpNumToQp_.wlock()->emplace(noFlowsQpn, std::move(noFlowsQp));

  auto tag = qpRawPtr->getTag(kMetaRoceInitialTag);
  for (int i = 0; i < kReceivesPosted; ++i) {
    postToTag(
        *tag,
        std::make_unique<ReceiveWqe>(
            /*workReqId=*/42,
            oneSge(nullptr, 0, /*lkey=*/0),
            qpRawPtr->getMtu()),
        qpRawPtr->getMtu());
  }

  auto dataPacket =
      buildTestDataPacket(srcQp, noFlowsQpn, /*flowId=*/0, fsn, msn);
  EXPECT_CALL(*mockSocket_, write(_, _))
      .WillOnce([](const folly::SocketAddress&,
                   const std::unique_ptr<folly::IOBuf>& buf) {
        return buf->computeChainDataLength();
      });
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  LimitedTestSender hrnrMockSender(*arbiter, mockUDPSocketMaker);
  qpRawPtr->setupFlows(1, 1, hrnrMockSender);
  qpRawPtr->setIbvQpState(IBV_QPS_RTR);

  auto egressPacket = qpRawPtr->getNextPacketToSend();
  ASSERT_TRUE(egressPacket)
      << "bring-up must send an RNR cancel for the HRNR sent before the "
         "flows existed";
  auto* rnrCancelPacket =
      dynamic_cast<RnrCancelPacket*>(egressPacket->packet.get());
  ASSERT_NE(rnrCancelPacket, nullptr);

  // Three receives from an initial CSN of zero leave two as the highest CSN
  // with a receive behind it.
  EXPECT_EQ(rnrCancelPacket->getRnrCancelHeader().getPostedCsn(), 2)
      << "the posted CSN bounds how much the peer may send before risking "
         "another RNR, so a cancel raised by the QP coming up carries the same "
         "number as one raised by a receive post; a zero here withholds three "
         "messages' worth of room the receiver already has";
}

TEST_F(ReceiverTest, RnrCancelIsHandedToTheSenderNotAppliedOnReceipt) {
  constexpr uint32_t cancelQpn = 791;
  struct ibv_qp cancelIbvQp{};
  auto cancelQp = std::make_unique<Qp>(
      cancelQpn, *retxTimer, *arbiter, executor, mrs, cq.get(), &cancelIbvQp);
  cancelQp->setMtu(4096);
  cancelQp->addPortPair(
      folly::IPAddress("fc00::1"), folly::IPAddress("fc00::101"));
  cancelQp->setRemoteQpNum(srcQp);

  auto congestionController =
      std::make_unique<NiceMock<MockCongestionController>>();
  ON_CALL(*congestionController, getAvailableWindowSize(_))
      .WillByDefault(Return(100));
  cancelQp->setCongestionController(std::move(congestionController));

  auto* qpRawPtr = cancelQp.get();
  qpNumToQp_.wlock()->emplace(cancelQpn, std::move(cancelQp));
  LimitedTestSender cancelMockSender(*arbiter, mockUDPSocketMaker);
  qpRawPtr->setupFlows(1, 1, cancelMockSender);
  qpRawPtr->setIbvQpState(IBV_QPS_INIT);
  qpRawPtr->setIbvQpState(IBV_QPS_RTR);
  ASSERT_TRUE(qpRawPtr->usesSingleOwnerRxRing())
      << "the ring must exist for the receiver to defer the cancel onto it";

  qpRawPtr->enterHrnrBlock(60 * 1000 * 1000 /*60s*/);

  using OperationType = BaseHeader::Opcode::OperationType;
  const BaseHeader baseHeader =
      BaseHeader::BaseHeaderBuilder()
          .setOpcode(BaseHeader::Opcode(OperationType::RNR_CANCEL))
          .setVersion(kMetaRoceProtocolVersion)
          .setFlowId(0)
          .setDstQp(cancelQpn)
          .setSrcQp(srcQp)
          .build();
  const RnrCancelHeader rnrCancelHeader =
      RnrCancelHeader::RnrCancelHeaderBuilder()
          .setTag(kMetaRoceInitialTag)
          .setPostedCsn(0)
          .setFlowsAvailable(1)
          .build();
  mockReceiver_->simulateReceivePacket(
      std::make_unique<RnrCancelPacket>(baseHeader, rnrCancelHeader), kEcnECT0);

  EXPECT_EQ(qpRawPtr->getHrnrState(), HrnrState::HRNR_BLOCKED_TX)
      << "the reader thread must hand the cancel to the sender rather than "
         "apply it, so that it stays ordered behind any queued ack";

  // A sender visit, as the arbiter callback runs it: drain what the receiver
  // handed off, then send.
  qpRawPtr->applyHandedOffAcks();
  qpRawPtr->getNextPacketToSend();
  EXPECT_EQ(qpRawPtr->getHrnrState(), HrnrState::NORMAL_TX)
      << "the sender's visit must drain the cancel and lift the block";
}

TEST_F(ReceiverTest, InlineRnrCancelWaitsForProbeRearm) {
  gflags::FlagSaver flags;
  gflags::SetCommandLineOption("libsoftmetaroce_single_owner_tx", "false");
  qpNumToQp_.wlock()->erase(kFixtureQpNum);
  buildQp();
  auto& qp = *qpNumToQp_.rlock()->at(kFixtureQpNum);
  ASSERT_FALSE(qp.usesSingleOwnerRxRing())
      << "precondition: the receiver must apply the cancel inline";

  constexpr uint32_t kBackoffUs = 60'000'000;
  qp.enterHrnrBlock(kBackoffUs);
  auto cancel = qp.buildRnrCancelPacket(
      0, srcQp, kFixtureQpNum, kMetaRoceInitialTag, /*postedCsn=*/0);

  // Hold the sender's turn between choosing the probe and re-arming backoff.
  auto sendGuard = qp.lockForInlineAckApply();
  qp.setHrnrState(HrnrState::HRNR_PROBING);
  folly::Baton<> dispatchingCancel;
  folly::Baton<> cancelApplied;
  std::thread receiver([this,
                        &dispatchingCancel,
                        &cancelApplied,
                        cancel = std::move(cancel)]() mutable {
    dispatchingCancel.post();
    mockReceiver_->simulateReceivePacket(std::move(cancel), kEcnECT0);
    cancelApplied.post();
  });
  dispatchingCancel.wait();
  const bool appliedBeforeRearm =
      cancelApplied.try_wait_for(std::chrono::seconds(1));
  qp.enterHrnrBlock(kBackoffUs);
  sendGuard.unlock();
  receiver.join();

  EXPECT_FALSE(appliedBeforeRearm)
      << "an inline cancel must wait until the sender finishes its probe";
  EXPECT_EQ(qp.getHrnrState(), HrnrState::NORMAL_TX)
      << "the probe must not re-arm the hold after the receiver cancels it";
}

TEST_F(ReceiverTest, RnrCancelBeforeFlowsExistIsDropped) {
  constexpr uint32_t cancelQpn = 792;
  struct ibv_qp cancelIbvQp{};
  auto cancelQp = std::make_unique<Qp>(
      cancelQpn, *retxTimer, *arbiter, executor, mrs, cq.get(), &cancelIbvQp);
  cancelQp->setRemoteQpNum(srcQp);
  auto* qpRawPtr = cancelQp.get();
  qpNumToQp_.wlock()->emplace(cancelQpn, std::move(cancelQp));
  ASSERT_EQ(qpRawPtr->getNumTxFlows(), 0u)
      << "precondition: the QP is still being set up, so a Tag may be added";
  qpRawPtr->enterHrnrBlock(60 * 1000 * 1000 /*60s*/);

  using OperationType = BaseHeader::Opcode::OperationType;
  const BaseHeader baseHeader =
      BaseHeader::BaseHeaderBuilder()
          .setOpcode(BaseHeader::Opcode(OperationType::RNR_CANCEL))
          .setVersion(kMetaRoceProtocolVersion)
          .setFlowId(0)
          .setDstQp(cancelQpn)
          .setSrcQp(srcQp)
          .build();
  const RnrCancelHeader rnrCancelHeader =
      RnrCancelHeader::RnrCancelHeaderBuilder()
          .setTag(kMetaRoceInitialTag)
          .setPostedCsn(0)
          .setFlowsAvailable(1)
          .build();
  mockReceiver_->simulateReceivePacket(
      std::make_unique<RnrCancelPacket>(baseHeader, rnrCancelHeader), kEcnECT0);

  EXPECT_EQ(qpRawPtr->getHrnrState(), HrnrState::HRNR_BLOCKED_TX)
      << "a cancel reaching a QP that may still gain a Tag must be dropped "
         "before its tag is looked up without the lock that adds Tags";
}

TEST_F(ReceiverTest, DirectIngressDeliversReplyOnCallersThreadWithoutSockets) {
  folly::Synchronized<folly::F14FastMap<uint32_t, std::unique_ptr<Qp>>>
      emptyQpMap;
  std::vector<std::tuple<
      folly::IPAddress,
      folly::SocketAddress,
      std::thread::id,
      std::unique_ptr<Packet>>>
      replies;
  Receiver receiver(
      emptyQpMap,
      *pingController_,
      kMetaRoceSendToPort,
      [&replies](
          const folly::IPAddress& localAddr,
          const ibv_gid_entry&,
          const folly::SocketAddress& dest,
          std::unique_ptr<Packet> reply) {
        replies.emplace_back(
            localAddr, dest, std::this_thread::get_id(), std::move(reply));
      });

  const folly::IPAddress localAddr("fc00::1");
  const folly::SocketAddress sourceAddr("fc00::9", 50000);
  receiver.onPacket(
      std::make_unique<IngressPacket>(IngressPacket{
          buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn),
          sourceAddr,
          kEcnECT0}),
      localAddr,
      ibv_gid_entry{});

  ASSERT_EQ(replies.size(), 1u)
      << "delivering a data packet for an unknown QP must produce one HRNR "
         "reply through the injected reply sender";
  EXPECT_EQ(std::get<0>(replies[0]), localAddr)
      << "the reply sender must receive the local address passed to "
         "onPacket";
  EXPECT_EQ(
      std::get<1>(replies[0]),
      folly::SocketAddress(sourceAddr.getIPAddress(), kMetaRoceSendToPort))
      << "the HRNR must target the peer's MetaRoCE receive port";
  EXPECT_EQ(std::get<2>(replies[0]), std::this_thread::get_id())
      << "a Receiver runs inline on the caller's thread with no background "
         "reader threads";
  const auto* hrnr =
      dynamic_cast<const AckPacket*>(std::get<3>(replies[0]).get());
  ASSERT_NE(hrnr, nullptr);
  EXPECT_EQ(hrnr->getAckHeader().getAckStatus(), AckStatus::HRNR)
      << "an unknown QP gets an HRNR so the sender backs off";
}

TEST_F(ReceiverTest, EmptyReplySenderFailsCheck) {
  folly::Synchronized<folly::F14FastMap<uint32_t, std::unique_ptr<Qp>>>
      emptyQpMap;
  EXPECT_DEATH(
      Receiver(
          emptyQpMap,
          *pingController_,
          kMetaRoceSendToPort,
          Receiver::ReplySender{}),
      "a Receiver needs a reply sender")
      << "an empty reply sender would fail inside noexcept onPacket on "
         "the first NAK, HRNR, or ping reply";
}

TEST_F(ReceiverTest, ConcurrentOnPacketSerializesPerQpReceiveState) {
  constexpr uint16_t kMessages = 64;
  std::array<char, kMessages> recvBuffers{};
  const uint32_t lkey = mrs.reg_mr(
                               nullptr,
                               recvBuffers.data(),
                               recvBuffers.size(),
                               IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE)
                            ->lkey;
  {
    auto lockedMap = qpNumToQp_.rlock();
    auto* qp = lockedMap->at(dstQp).get();
    auto tag = qp->getTag(kMetaRoceInitialTag);
    for (uint16_t i = 0; i < kMessages; ++i) {
      auto rwqe = std::make_unique<ReceiveWqe>(
          /*workReqId=*/i, oneSge(&recvBuffers[i], 1, lkey), qp->getMtu());
      postToTag(*tag, std::move(rwqe), qp->getMtu());
    }
  }

  std::array<char, kMessages> sendPayloads{};
  std::vector<std::unique_ptr<DataPacket>> evenPackets;
  std::vector<std::unique_ptr<DataPacket>> oddPackets;
  evenPackets.reserve(kMessages / 2);
  oddPackets.reserve(kMessages / 2);
  for (uint16_t i = 0; i < kMessages; ++i) {
    sendPayloads[i] = static_cast<char>(i);
    auto packet = buildTestDataPacket(
        srcQp,
        dstQp,
        flowId,
        /*fsn=*/static_cast<uint16_t>(fsn + i),
        /*msn=*/static_cast<uint16_t>(msn + i),
        /*tag=*/0,
        /*posn=*/0,
        &sendPayloads[i],
        /*payloadSize=*/1,
        BaseHeader::Opcode::OperationType::SEND_IMM_P,
        /*maybeImmData=*/static_cast<uint32_t>(i),
        /*padding=*/0,
        /*csn=*/static_cast<uint16_t>(kFixtureRxCsn + i),
        /*una=*/fsn);
    if (i % 2 == 0) {
      evenPackets.push_back(std::move(packet));
    } else {
      oddPackets.push_back(std::move(packet));
    }
  }

  EXPECT_CALL(*mockSocket_, write(_, _)).Times(0);

  std::latch start(2);
  auto deliver = [&](std::vector<std::unique_ptr<DataPacket>>& packets) {
    start.arrive_and_wait();
    for (auto& packet : packets) {
      mockReceiver_->simulateReceivePacket(std::move(packet), kEcnECT0);
    }
  };
  std::thread evenThread(deliver, std::ref(evenPackets));
  std::thread oddThread(deliver, std::ref(oddPackets));
  evenThread.join();
  oddThread.join();

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "concurrent onPacket calls on the same QP must stay serialized "
         "without faulting the QP";
  ASSERT_EQ(cq->getNumCompletedWqes(), kMessages)
      << "every message delivered across concurrent threads must complete";
  for (uint16_t i = 0; i < kMessages; ++i) {
    const auto cqe = folly::coro::blockingWait(cq->pollCq());
    EXPECT_EQ(cqe.status, kSuccess)
        << "message " << i << " must complete without error";
    EXPECT_EQ(cqe.workReqId, i)
        << "completions must retire in message order at index " << i;
    EXPECT_EQ(cqe.maybeImmData, static_cast<uint32_t>(i))
        << "immediate data must match the message at index " << i;
    EXPECT_EQ(recvBuffers[i], static_cast<char>(i))
        << "payload byte must land in receive buffer " << i;
  }
}

/*
 * Tests that setPendingAck accumulates CE counts when coalescing ACKs.
 * When a new ACK overwrites a pending one, the CE counts should be summed
 * to prevent congestion notification loss.
 */
TEST_F(ReceiverTest, SetPendingAckAccumulatesCeCount) {
  auto lockedMap = qpNumToQp_.rlock();
  auto& qp = lockedMap->at(dstQp);
  auto* rxFlow = qp->getRxFlowById(flowId);

  auto ackBuilder1 = AckHeader::AckHeaderBuilder()
                         .setCnpCE(3)
                         .setTag(0)
                         .setCumulativeFsn(5)
                         .setMaxRcvdFsn(5)
                         .setAckStatus(AckStatus::ACK)
                         .setCumulRespDeliveredMsn(0)
                         .setRateHints(0)
                         .setTimestamp(0);
  rxFlow->setPendingAck(std::move(ackBuilder1).build(), kIngressSourcePortA);

  auto ackBuilder2 = AckHeader::AckHeaderBuilder()
                         .setCnpCE(2)
                         .setTag(0)
                         .setCumulativeFsn(6)
                         .setMaxRcvdFsn(6)
                         .setAckStatus(AckStatus::ACK)
                         .setCumulRespDeliveredMsn(0)
                         .setRateHints(0)
                         .setTimestamp(0);
  rxFlow->setPendingAck(std::move(ackBuilder2).build(), kIngressSourcePortA);

  auto egressPacket = rxFlow->getNextAckToSend();
  ASSERT_NE(egressPacket, nullptr) << "a coalesced ACK should be pending";

  auto* ackPacket = dynamic_cast<AckPacket*>(egressPacket->packet.get());
  ASSERT_NE(ackPacket, nullptr);

  EXPECT_EQ(ackPacket->getAckHeader().getCnpCE(), 5)
      << "coalesced ACK should sum CE counts (3 + 2 = 5)";
  EXPECT_EQ(ackPacket->getAckHeader().getCumulativeFsn(), 6)
      << "coalesced ACK should carry the newer cumulative FSN";
}

/*
 * Two acks each carrying the count that asked for them can coalesce into one,
 * and their sum is past what the four-bit CNP field holds.
 */
TEST_F(ReceiverTest, SetPendingAckSaturatesACoalescedCeCount) {
  auto lockedMap = qpNumToQp_.rlock();
  auto& qp = lockedMap->at(dstQp);
  auto* rxFlow = qp->getRxFlowById(flowId);

  auto atThreshold = AckHeader::AckHeaderBuilder()
                         .setCnpCE(kCeCountAckThreshold)
                         .setTag(0)
                         .setCumulativeFsn(5)
                         .setMaxRcvdFsn(5)
                         .setAckStatus(AckStatus::ACK)
                         .setCumulRespDeliveredMsn(0)
                         .setRateHints(0)
                         .setTimestamp(0);
  rxFlow->setPendingAck(std::move(atThreshold).build(), kIngressSourcePortA);

  auto alsoAtThreshold = AckHeader::AckHeaderBuilder()
                             .setCnpCE(kCeCountAckThreshold)
                             .setTag(0)
                             .setCumulativeFsn(6)
                             .setMaxRcvdFsn(6)
                             .setAckStatus(AckStatus::ACK)
                             .setCumulRespDeliveredMsn(0)
                             .setRateHints(0)
                             .setTimestamp(0);
  rxFlow->setPendingAck(
      std::move(alsoAtThreshold).build(), kIngressSourcePortA);

  auto egressPacket = rxFlow->getNextAckToSend();
  ASSERT_NE(egressPacket, nullptr) << "a coalesced ACK should be pending";
  auto* ackPacket = dynamic_cast<AckPacket*>(egressPacket->packet.get());
  ASSERT_NE(ackPacket, nullptr);

  EXPECT_EQ(ackPacket->getAckHeader().getCnpCE(), kMaxCnpCeCount)
      << "sixteen marks reach the wire as none through a four-bit field, so "
         "the sender would be told of no congestion in the middle of it";
}

/*
 * Tests the full ACK slot lifecycle: empty → set → drain → empty.
 */
TEST_F(ReceiverTest, AckSlotLifecycle) {
  auto lockedMap = qpNumToQp_.rlock();
  auto& qp = lockedMap->at(dstQp);
  auto* rxFlow = qp->getRxFlowById(flowId);

  EXPECT_EQ(rxFlow->getNextAckToSend(), nullptr)
      << "fresh slot should be empty";

  auto ackBuilder = AckHeader::AckHeaderBuilder()
                        .setCnpCE(0)
                        .setTag(0)
                        .setCumulativeFsn(10)
                        .setMaxRcvdFsn(10)
                        .setAckStatus(AckStatus::ACK)
                        .setCumulRespDeliveredMsn(0)
                        .setRateHints(0)
                        .setTimestamp(0);
  rxFlow->setPendingAck(std::move(ackBuilder).build(), kIngressSourcePortA);

  auto first = rxFlow->getNextAckToSend();
  ASSERT_NE(first, nullptr) << "drain should return the pending ACK";

  EXPECT_EQ(rxFlow->getNextAckToSend(), nullptr)
      << "slot should be empty after drain";
}

/*
 * Tests the NAK Invalid Request mechanism when the receiver gets a packet
 * with an unsupported opcode (spec 5.5).
 *
 * ATOMIC_RESERVED_0 is a defined opcode that is not implemented.
 * The receiver must send NAK_INVALID_REQUEST back to the sender.
 */
TEST_F(ReceiverTest, SendNakInvalidRequestForUnsupportedOpcode) {
  auto dataPacket = buildTestUnsupportedPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      BaseHeader::Opcode::OperationType::ATOMIC_RESERVED_0);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "ATOMIC_RESERVED_0 is a defined opcode the responder does not implement");

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "an unsupported opcode must move the QP to the error state";
}

TEST_F(ReceiverTest, ErrorNakLeavesTheReservedRateHintZero) {
  auto dataPacket = buildTestUnsupportedPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      BaseHeader::Opcode::OperationType::ATOMIC_RESERVED_0);

  EXPECT_CALL(*mockSocket_, write(_, _))
      .WillOnce([](const folly::SocketAddress&,
                   const std::unique_ptr<folly::IOBuf>& buf) {
        folly::io::Cursor cursor(buf.get());
        BaseHeader baseHeader(cursor);
        AckHeader ackHeader(cursor);

        EXPECT_EQ(ackHeader.getRateHints(), 0u)
            << "the rate hint is reserved on an error NAK, so sending a rate "
               "here would occupy bits a later revision may define";

        return buf->computeChainDataLength();
      });

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);
}

/*
 * An undefined data opcode (BTH 110, op-type 0b00011, wire 0xC3) -- absent from
 * OperationType -- must draw a NAK-Invalid-Request and move the QP to the error
 * state.
 */
TEST_F(ReceiverTest, SendNakAndErrorQpForUndefinedOpcode) {
  auto dataPacket = buildTestUnsupportedPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/0,
      static_cast<BaseHeader::Opcode::OperationType>(0b00011));

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "the responder must reject an undefined opcode");

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "an undefined opcode must move the QP to the error state";
}

/*
 * An unsupported opcode whose tag is not present on the QP is NAK'd but leaves
 * the QP operational -- with no matching tag, there is nothing to move to
 * error.
 */
TEST_F(ReceiverTest, NakButNoErrorForUnsupportedOpcodeWithUnknownTag) {
  auto dataPacket = buildTestUnsupportedPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      /*tag=*/5,
      static_cast<BaseHeader::Opcode::OperationType>(0b00011));

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "the responder must reject an undefined opcode even when its tag is not "
      "on the queue pair");

  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "with no matching tag there is nothing to error; the QP stays alive";
}

/*
 * A packet with a non-MetaRoCE BTH prefix (e.g., RoCEv2 RC = 0b000) is
 * silently dropped: no NAK is sent and no QP state change occurs.
 */
TEST_F(ReceiverTest, NonMetaRoceBthPrefixSilentlyDropped) {
  auto dataPacket = buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn);

  // Overwrite the opcode to a RoCEv2 RC BTH prefix (000) with SEND lower bits.
  dataPacket->getBaseHeader().setOpcode(BaseHeader::Opcode(0x00));

  EXPECT_CALL(*mockSocket_, write(_, _)).Times(0);
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "a non-MetaRoCE BTH prefix should not affect QP state";
}

/*
 * A packet with an undefined BTH prefix (e.g., 0b001) is also silently
 * dropped, not NAK'd.
 */
TEST_F(ReceiverTest, UndefinedBthPrefixSilentlyDropped) {
  auto dataPacket = buildTestDataPacket(srcQp, dstQp, flowId, fsn, msn);

  // BTH prefix 001 (0x20) is undefined.
  dataPacket->getBaseHeader().setOpcode(BaseHeader::Opcode(0x20));

  EXPECT_CALL(*mockSocket_, write(_, _)).Times(0);
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  EXPECT_NE(ibvQpStorage.state, IBV_QPS_ERR)
      << "an undefined BTH prefix should not affect QP state";
}

// Cases asserting which UDP source port a drained ACK leaves from. Each
// rebuilds the QP on a recording socket maker and posts a receive per flow.
class AckSourcePortTest : public ReceiverTest {
 protected:
  // `extraSockets` join the setup's socket on the flow's local address.
  void rebuild(
      unsigned socketLimit,
      unsigned extraSockets,
      uint32_t rxFlowCount = 1) {
    qpNumToQp_.wlock()->clear();
    mockSender_.reset();
    buildQp(nullptr, ports_.socketMaker(), socketLimit, rxFlowCount);
    for (unsigned i = 0; i < extraSockets; ++i) {
      mockSender_->selectSendChannelId(
          folly::IPAddress("fc00::1"), ibv_gid_entry{});
    }
    for (uint32_t i = 0; i < rxFlowCount; ++i) {
      postReceiveWqe(recvBuffers_[i].data(), kBufferSize);
    }
  }

  // Injects flow `id`'s SEND as if from `sourcePort`. Each flow has its own
  // message, so flow 1 takes the msn and csn after flow 0's.
  void
  injectSend(uint16_t sourcePort, uint8_t tos = kEcnECT0, uint16_t id = 0) {
    mockReceiver_->simulateReceivePacket(
        buildTestDataPacket(
            srcQp,
            dstQp,
            id,
            fsn,
            static_cast<uint16_t>(msn + id),
            /*tag=*/0,
            /*posn=*/0,
            payload_.data(),
            kBufferSize,
            BaseHeader::Opcode::OperationType::SEND,
            /*maybeImmData=*/std::nullopt,
            /*padding=*/0,
            static_cast<uint16_t>(kFixtureRxCsn + id)),
        tos,
        sourcePort);
  }

  // The QP map is untouched while a case runs, so the pointer stays valid
  // after the lookup's lock is released.
  RxFlow* rxFlowById(uint16_t id) {
    return qpNumToQp_.rlock()->at(dstQp)->getRxFlowById(id);
  }

  uint16_t ackSourcePortOf(const std::unique_ptr<EgressPacket>& egress) const {
    return ports_.portBySocket.at(egress->socketToSendOn->getSocket());
  }

  // The UDP source port flow `id`'s next ACK leaves from.
  uint16_t selectedAckSourcePort(uint16_t id = 0) {
    return ports_.portBySocket.at(mockSender_->getSocketById(
        rxFlowById(id)->getSocketId(), EgressPacket::Kind::Ack));
  }

  // Injects flow `id`'s SEND as if from `sourcePort` and returns the UDP
  // source port of the ACK for it, or 0 when no ACK was left to drain.
  uint16_t ackSourcePortAfterSend(uint16_t sourcePort, uint16_t id = 0) {
    injectSend(sourcePort, kEcnECT0, id);
    const auto egress = rxFlowById(id)->getNextAckToSend();
    EXPECT_NE(egress, nullptr)
        << "every SEND, retransmitted or not, must be acknowledged";
    return egress == nullptr ? 0 : ackSourcePortOf(egress);
  }

  static const AckHeader& ackHeaderOf(
      const std::unique_ptr<EgressPacket>& egress) {
    return CHECK_NOTNULL(dynamic_cast<AckPacket*>(egress->packet.get()))
        ->getAckHeader();
  }

  SourcePortRecorder ports_;
  static constexpr uint32_t kBufferSize = 64;
  std::array<std::array<char, kBufferSize>, 2> recvBuffers_{};
  std::array<char, kBufferSize> payload_{};
};

/*
 * After the sender repaths, retransmitted data arrives from a new UDP source
 * port. The ACK for it must leave from a different UDP source port,
 * even though the retransmission's FSN was already received.
 */
TEST_F(AckSourcePortTest, MovesOnDuplicateFromNewSourcePort) {
  rebuild(LimitedTestSender::kMaxSocketsNoLimit, /*extraSockets=*/1);
  const uint16_t firstPort = ackSourcePortAfterSend(kIngressSourcePortA);

  // The same FSN again: the peer's RTO repath retransmits what the lost ACK
  // covered, from the new source port.
  injectSend(kIngressSourcePortB);
  const auto second = rxFlowById(flowId)->getNextAckToSend();
  ASSERT_NE(second, nullptr)
      << "a retransmission must be acknowledged even though its FSN was received";
  EXPECT_NE(ackSourcePortOf(second), firstPort)
      << "the ACK for data from a new source port must take a "
         "different path back";
  EXPECT_EQ(ackHeaderOf(second).getAckStatus(), AckStatus::ACK)
      << "the moved ACK acknowledges an ordinary retransmission";
  EXPECT_EQ(ackHeaderOf(second).getCumulativeFsn(), fsn)
      << "the move must not disturb the ACK's coverage";
}

TEST_F(AckSourcePortTest, KeepsSourcePortWhileIngressSourcePortStable) {
  rebuild(LimitedTestSender::kMaxSocketsNoLimit, /*extraSockets=*/1);
  const uint16_t firstPort = ackSourcePortAfterSend(kIngressSourcePortA);

  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(ackSourcePortAfterSend(kIngressSourcePortA), firstPort)
        << "with the ingress source port unchanged, the ACK keeps its path";
  }
}

/*
 * With a drain at each step, every ingress source-port change moves the ACK.
 * Two sockets cycle back to the first on the third drain.
 */
TEST_F(AckSourcePortTest, MovesAtEachDrainedChange) {
  rebuild(/*socketLimit=*/2, /*extraSockets=*/1);
  const uint16_t firstPort = ackSourcePortAfterSend(kIngressSourcePortA);
  const uint16_t secondPort = ackSourcePortAfterSend(kIngressSourcePortB);
  EXPECT_NE(secondPort, firstPort)
      << "the first change must move the ACK source port";

  const uint16_t thirdPort = ackSourcePortAfterSend(kIngressSourcePortA);
  EXPECT_NE(thirdPort, secondPort)
      << "the second change must move the ACK source port again";
  EXPECT_EQ(thirdPort, firstPort)
      << "with two sockets, the cycle returns to the first";
}

TEST_F(AckSourcePortTest, CoalescedChangesMoveOnce) {
  rebuild(LimitedTestSender::kMaxSocketsNoLimit, /*extraSockets=*/1);
  const uint16_t setupPort = selectedAckSourcePort();

  injectSend(kIngressSourcePortA, kEcnCE);
  injectSend(kIngressSourcePortB, kEcnCE);
  injectSend(kIngressSourcePortA, kEcnCE);

  const auto only = rxFlowById(flowId)->getNextAckToSend();
  ASSERT_NE(only, nullptr) << "the three packets must leave one ACK to drain";
  EXPECT_NE(ackSourcePortOf(only), setupPort)
      << "a change that returns to the first source port still moves the ACK";
  EXPECT_EQ(ackHeaderOf(only).getCnpCE(), 3)
      << "every coalesced packet's CE mark must survive";
  EXPECT_EQ(ackHeaderOf(only).getCumulativeFsn(), fsn)
      << "the emitted ACK must describe the latest packet";
  EXPECT_EQ(rxFlowById(flowId)->getNextAckToSend(), nullptr)
      << "coalesced publications drain as a single ACK";
}

TEST_F(AckSourcePortTest, OtherFlowKeepsItsSourcePort) {
  rebuild(
      LimitedTestSender::kMaxSocketsNoLimit,
      /*extraSockets=*/1,
      /*rxFlowCount=*/2);
  const uint16_t firstFlowPort =
      ackSourcePortAfterSend(kIngressSourcePortA, /*id=*/0);
  const uint16_t secondFlowPort =
      ackSourcePortAfterSend(kIngressSourcePortA, /*id=*/1);

  ASSERT_NE(
      ackSourcePortAfterSend(kIngressSourcePortB, /*id=*/0), firstFlowPort)
      << "precondition: the first flow's source-port change moves its ACK";
  EXPECT_EQ(
      ackSourcePortAfterSend(kIngressSourcePortA, /*id=*/1), secondFlowPort)
      << "another flow's source-port change must not move this flow's ACK";
}

TEST_F(AckSourcePortTest, CreatesSocketWhenAloneWithRoom) {
  rebuild(LimitedTestSender::kMaxSocketsNoLimit, /*extraSockets=*/0);
  ASSERT_EQ(ports_.bound.size(), 2u)
      << "precondition: setup leaves one socket id, a data/ACK pair";
  const uint16_t firstPort = ackSourcePortAfterSend(kIngressSourcePortA);

  EXPECT_NE(ackSourcePortAfterSend(kIngressSourcePortB), firstPort)
      << "with no other socket, the move must create one";
  EXPECT_EQ(
      mockSender_->getAddressFromSocketId(rxFlowById(flowId)->getSocketId()),
      folly::IPAddress("fc00::1"))
      << "the ACK keeps the flow's local address while its source port moves";
}

TEST_F(AckSourcePortTest, KeepsSourcePortAtSocketLimit) {
  rebuild(/*socketLimit=*/1, /*extraSockets=*/0);
  ASSERT_EQ(ports_.bound.size(), 2u)
      << "precondition: the limit leaves one socket id";
  const uint16_t firstPort = ackSourcePortAfterSend(kIngressSourcePortA);

  EXPECT_EQ(ackSourcePortAfterSend(kIngressSourcePortB), firstPort)
      << "with no other socket and no room for one, the ACK keeps its socket";
}

// Under ThreadSanitizer, this checks that the publisher and the drainer share
// the source-port change flag without a race.
TEST_F(AckSourcePortTest, ConcurrentPublishAndDrainShareChangeFlag) {
  rebuild(LimitedTestSender::kMaxSocketsNoLimit, /*extraSockets=*/1);
  // Deliver first, so every racing packet is a duplicate re-ack; delivery
  // itself is not what races here.
  ASSERT_NE(ackSourcePortAfterSend(kIngressSourcePortA), 0)
      << "precondition: the first packet must leave an ACK to drain";

  constexpr int kPackets = 200;
  // A gate per thread: a Baton takes a single waiter.
  folly::Baton<> publisherStart;
  folly::Baton<> drainerStart;
  std::atomic<int> published{0};
  std::atomic<bool> publisherDone{false};
  std::atomic<int> drained{0};
  std::atomic<int> badHeaders{0};

  std::thread publisher([&] {
    publisherStart.wait();
    for (int i = 0; i < kPackets; ++i) {
      injectSend(i % 2 == 0 ? kIngressSourcePortA : kIngressSourcePortB);
      ++published;
    }
    publisherDone.store(true, std::memory_order_release);
  });

  // The slot coalesces, so fewer drains than publications is expected; what
  // must hold is that every drained ACK is well-formed and draining ends.
  std::thread drainer([&] {
    drainerStart.wait();
    bool done = false;
    std::unique_ptr<EgressPacket> egress;
    do {
      // Read completion before the slot, so the drain that ends the loop
      // follows the final publication.
      done = publisherDone.load(std::memory_order_acquire);
      egress = rxFlowById(flowId)->getNextAckToSend();
      if (egress != nullptr) {
        const auto& header = ackHeaderOf(egress);
        if (header.getCumulativeFsn() != fsn || header.getMaxRcvdFsn() != fsn ||
            egress->socketToSendOn == nullptr) {
          ++badHeaders;
        }
        ++drained;
      }
    } while (!done || egress != nullptr);
  });

  publisherStart.post();
  drainerStart.post();
  publisher.join();
  drainer.join();

  EXPECT_EQ(published.load(), kPackets)
      << "the publisher must have run, or the drainer raced nobody";
  EXPECT_GT(drained.load(), 0)
      << "the racing publications must leave ACKs to drain";
  EXPECT_EQ(badHeaders.load(), 0)
      << "every drained ACK must carry the retransmitted FSN on a socket";
  EXPECT_EQ(rxFlowById(flowId)->getNextAckToSend(), nullptr)
      << "the slot must be empty once the race is over";
}

struct ReceiverFinalPaddingCase {
  bool enabled;
  uint32_t expected;
  uint32_t actual;
  uint8_t padding;
  bool accepted;
};

class ReceiverFinalPaddingTest : public ReceiverTest {
 protected:
  void checkDelivery(const ReceiverFinalPaddingCase& testCase);
};

void ReceiverFinalPaddingTest::checkDelivery(
    const ReceiverFinalPaddingCase& testCase) {
  const gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_accept_undeclared_final_padding = testCase.enabled;
  std::vector<char> buffer(testCase.expected + 3, 'R');
  std::vector<char> payload(testCase.actual, 'P');
  std::fill_n(
      payload.begin(), std::min(testCase.expected, testCase.actual), 'D');
  postReceiveWqe(buffer.data(), testCase.expected);
  auto packet = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      0,
      0,
      payload.data(),
      testCase.actual,
      BaseHeader::Opcode::OperationType::SEND,
      std::nullopt,
      testCase.padding);
  if (!testCase.accepted) {
    expectReplyStatus(
        AckStatus::NAK_INVALID_REQUEST,
        "a final payload outside the accepted span must be refused");
  }
  mockReceiver_->simulateReceivePacket(std::move(packet), kEcnECT0);
  if (testCase.accepted) {
    ASSERT_NE(ibvQpStorage.state, IBV_QPS_ERR)
        << "an accepted final span must keep the queue pair healthy";
    ASSERT_EQ(cq->getNumCompletedWqes(), 1)
        << "a final packet must complete the matched receive";
    const auto completion = folly::coro::blockingWait(cq->pollCq());
    EXPECT_EQ(completion.status, kSuccess)
        << "accepted final padding must preserve receive success";
    EXPECT_EQ(completion.sizeBytes, testCase.expected)
        << "completion must count business bytes, excluding excess";
    EXPECT_EQ(
        std::string(buffer.data(), testCase.expected),
        std::string(testCase.expected, 'D'))
        << "only the expected payload prefix may reach application memory";
  } else {
    EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
        << "invalid payload sizes must still fail the receive";
    EXPECT_EQ(buffer, std::vector<char>(buffer.size(), 'R'))
        << "rejected excess must not change application memory";
  }
  EXPECT_EQ(std::string(buffer.data() + testCase.expected, 3), "RRR")
      << "payload excess must not write beyond the expected span";
}

TEST_F(ReceiverFinalPaddingTest, ExcessRejectedByDefault) {
  checkDelivery(
      {.enabled = false,
       .expected = 4,
       .actual = 13,
       .padding = 0,
       .accepted = false});
}

TEST_F(ReceiverFinalPaddingTest, ExcessDeliversOnlyExpectedBytesWhenEnabled) {
  checkDelivery(
      {.enabled = true,
       .expected = 4,
       .actual = 13,
       .padding = 0,
       .accepted = true});
}

TEST_F(ReceiverFinalPaddingTest, UndersizedPayloadRejectedWhenEnabled) {
  checkDelivery(
      {.enabled = true,
       .expected = 4,
       .actual = 3,
       .padding = 0,
       .accepted = false});
}

TEST_F(
    ReceiverFinalPaddingTest,
    ExcessWithNonzeroPaddingFieldRejectedWhenEnabled) {
  checkDelivery(
      {.enabled = true,
       .expected = 4,
       .actual = 13,
       .padding = 1,
       .accepted = false});
}

TEST_F(ReceiverTest, FinalPaddingFlagRejectsNonFinalExcess) {
  const gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_accept_undeclared_final_padding = true;
  constexpr uint32_t kReceiveSize = 4096 + 4;
  constexpr uint32_t kPayloadSize = 4096 + 3;
  std::vector<char> buffer(kReceiveSize, 'R');
  std::vector<char> payload(kPayloadSize, 'P');
  postReceiveWqe(buffer.data(), kReceiveSize);
  auto packet = buildTestDataPacket(
      srcQp, dstQp, flowId, fsn, msn, 0, 0, payload.data(), kPayloadSize);
  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "the final-only flag must not admit excess on a non-final packet");
  mockReceiver_->simulateReceivePacket(std::move(packet), kEcnECT0);
  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "the final-only flag must not relax non-final MTU spans";
  EXPECT_EQ(buffer, std::vector<char>(buffer.size(), 'R'))
      << "a rejected non-final packet must leave every destination span untouched";
}

TEST_F(ReceiverTest, FinalPaddingDeliversFinalPosnBeforeEarlierPosn) {
  const gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_accept_undeclared_final_padding = true;
  std::vector<char> buffer(4096 + 4 + 3, 'R');
  postReceiveWqe(buffer.data(), 4096 + 4);
  const std::string last = "DDDDPPPPPPPPP";
  auto lastPacket = buildTestDataPacket(
      srcQp,
      dstQp,
      flowId,
      fsn + 1,
      msn,
      0,
      1,
      last.data(),
      static_cast<uint32_t>(last.size()),
      BaseHeader::Opcode::OperationType::SEND,
      std::nullopt,
      0,
      kFixtureRxCsn,
      fsn);
  mockReceiver_->simulateReceivePacket(std::move(lastPacket), kEcnECT0);
  EXPECT_EQ(cq->getNumCompletedWqes(), 0)
      << "a padded final POSN must wait for its missing predecessor";
  constexpr uint32_t kMtu = 4096;
  const std::vector<char> first(kMtu, 'A');
  mockReceiver_->simulateReceivePacket(
      buildTestDataPacket(
          srcQp, dstQp, flowId, fsn, msn, 0, 0, first.data(), kMtu),
      kEcnECT0);
  ASSERT_EQ(cq->getNumCompletedWqes(), 1)
      << "all unique POSNs must complete exactly one receive";
  const auto completion = folly::coro::blockingWait(cq->pollCq());
  EXPECT_EQ(completion.status, kSuccess)
      << "padded out-of-order delivery must preserve receive success";
  EXPECT_EQ(completion.sizeBytes, 4096 + 4)
      << "the completion must exclude the final packet's excess bytes";
  EXPECT_EQ(std::string(buffer.data(), 4096), std::string(4096, 'A'))
      << "the first packet must land at POSN zero";
  EXPECT_EQ(std::string(buffer.data() + 4096, 7), "DDDDRRR")
      << "the final prefix must land at its POSN without copying the suffix";
}
struct ReceiverZeroLengthWriteFramingTestCase {
  BaseHeader::Opcode::OperationType opType;
  uint32_t actualPayloadSizeBytes;
  bool accepted;
};

class ReceiverZeroLengthWriteFramingTest : public ReceiverTest {
 protected:
  void checkDelivery(const ReceiverZeroLengthWriteFramingTestCase& testCase);
};

void ReceiverZeroLengthWriteFramingTest::checkDelivery(
    const ReceiverZeroLengthWriteFramingTestCase& testCase) {
  const gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_accept_undeclared_final_padding = true;
  using OperationType = BaseHeader::Opcode::OperationType;
  char regionBuffer[3] = {'R', 'R', 'R'};
  auto* mr = mrs.reg_mr(
      nullptr,
      regionBuffer,
      sizeof(regionBuffer),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
  ASSERT_NE(mr, nullptr);
  if (testCase.opType != OperationType::WRITE) {
    postReceiveWqe(/*buffer=*/nullptr, /*bufferSize=*/0);
  }

  constexpr uint32_t kImmediateData = 0xABCD;
  const std::optional<uint32_t> immediateData =
      testCase.opType == OperationType::WRITE_IMM_P
      ? std::make_optional(kImmediateData)
      : std::nullopt;
  std::vector<char> payload(testCase.actualPayloadSizeBytes, 'P');
  auto dataPacket = buildTestWritePacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      reinterpret_cast<uint64_t>(regionBuffer),
      mr->rkey,
      payload.data(),
      testCase.actualPayloadSizeBytes,
      testCase.opType,
      /*posn=*/0,
      immediateData,
      /*messageLength=*/0);
  dataPacket->getDataHeader().setCsn(kFixtureRxCsn);

  if (!testCase.accepted) {
    expectReplyStatus(
        AckStatus::NAK_INVALID_REQUEST,
        "trailing bytes cannot stand in for a required write payload");
  }
  mockReceiver_->simulateReceivePacket(std::move(dataPacket), kEcnECT0);

  if (testCase.accepted) {
    ASSERT_NE(ibvQpStorage.state, IBV_QPS_ERR)
        << "a permitted zero-length write accepts framing padding";
    ASSERT_EQ(cq->getNumCompletedWqes(), 1)
        << "a zero-length write with immediate must complete its receive";
    const auto completion = folly::coro::blockingWait(cq->pollCq());
    EXPECT_EQ(completion.status, WorkCompletionStatus::kSuccess)
        << "valid framing must preserve the zero-length completion";
    EXPECT_EQ(completion.sizeBytes, 0)
        << "framing padding contributes no application bytes";
    EXPECT_EQ(completion.maybeImmData, immediateData)
        << "discarding framing padding must preserve the immediate data";
  } else {
    EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
        << "padding cannot satisfy an opcode's required application payload";
  }
  EXPECT_EQ(std::string(regionBuffer, sizeof(regionBuffer)), "RRR")
      << "a zero-length message must leave its remote region unchanged";
}

TEST_F(ReceiverZeroLengthWriteFramingTest, WriteWithExcessRejected) {
  checkDelivery(
      {.opType = BaseHeader::Opcode::OperationType::WRITE,
       .actualPayloadSizeBytes = 13,
       .accepted = false});
}

TEST_F(ReceiverZeroLengthWriteFramingTest, WriteImmWithExcessRejected) {
  checkDelivery(
      {.opType = BaseHeader::Opcode::OperationType::WRITE_IMM,
       .actualPayloadSizeBytes = 13,
       .accepted = false});
}

TEST_F(ReceiverZeroLengthWriteFramingTest, WriteImmPresentWithExcessAccepted) {
  checkDelivery(
      {.opType = BaseHeader::Opcode::OperationType::WRITE_IMM_P,
       .actualPayloadSizeBytes = 5,
       .accepted = true});
}

TEST_F(ReceiverTest, FinalPaddingFlagRejectsReadImmRequestFramePayload) {
  const gflags::FlagSaver flagSaver;
  FLAGS_libsoftmetaroce_accept_undeclared_final_padding = true;
  std::string source(16, 'R');
  auto* mr = mrs.reg_mr(
      nullptr,
      source.data(),
      source.size(),
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ);
  ASSERT_NE(mr, nullptr);
  postReceiveWqe(/*buffer=*/nullptr, /*bufferSize=*/0);
  constexpr uint32_t kImmediateData = 0xABCD;
  constexpr uint32_t kPayloadSizeBytes = 5;
  std::vector<char> payload(kPayloadSizeBytes, 'P');
  auto packet = buildTestWritePacket(
      srcQp,
      dstQp,
      flowId,
      fsn,
      msn,
      reinterpret_cast<uint64_t>(source.data()),
      mr->rkey,
      payload.data(),
      kPayloadSizeBytes,
      BaseHeader::Opcode::OperationType::READ_IMM_P,
      0,
      kImmediateData,
      /*messageLength=*/source.size());
  packet->getDataHeader().setCsn(kFixtureRxCsn);

  expectReplyStatus(
      AckStatus::NAK_INVALID_REQUEST,
      "a read request frame carrying a payload must be refused");
  mockReceiver_->simulateReceivePacket(std::move(packet), kEcnECT0);
  EXPECT_EQ(ibvQpStorage.state, IBV_QPS_ERR)
      << "the final-data flag must reject payload on a read request frame";
}

} // namespace libsoftmetaroce
