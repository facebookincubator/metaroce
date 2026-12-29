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

#include <folly/Executor.h>
#include <folly/IPAddress.h>
#include <folly/ScopeGuard.h>
#include <folly/SocketAddress.h>
#include <folly/coro/Baton.h>
#include <folly/io/async/EventBase.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <infiniband/verbs.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/DatagramSocket.h>
#include <libsoftmetaroce/Ecn.h>
#include <libsoftmetaroce/IngressPacket.h>
#include <libsoftmetaroce/MetaRoceVerbs.h>
#include <libsoftmetaroce/Timer.h>
#include <libsoftmetaroce/WireChannel.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <libsoftmetaroce/codec/AckHeader.h>
#include <libsoftmetaroce/codec/Packet.h>
#include <libsoftmetaroce/modifier/Modifier.h>
#include <libsoftmetaroce/modifier/ModifierConfig.h>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

namespace libsoftmetaroce {

namespace {

// Single-threaded queue executor for driving MetaRoceVerbs deterministically.
// Call release() before destroying objects whose destructors join coroutines on
// this executor.
class DrainableExecutor final : public folly::Executor {
 public:
  void add(folly::Func func) override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!inlineMode_) {
        queue_.push_back(std::move(func));
        return;
      }
    }
    func();
  }

  size_t drain() {
    auto popNext = [this]() -> folly::Func {
      std::lock_guard<std::mutex> lock(mutex_);
      if (queue_.empty()) {
        return {};
      }
      folly::Func next = std::move(queue_.front());
      queue_.pop_front();
      return next;
    };
    size_t ran = 0;
    for (folly::Func next = popNext(); next; next = popNext()) {
      next();
      ++ran;
    }
    return ran;
  }

  void release() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      inlineMode_ = true;
    }
    drain();
  }

 private:
  std::mutex mutex_;
  std::deque<folly::Func> queue_;
  bool inlineMode_{false};
};

// Fd-free UDP backend that records its bound address for the paired modifier.
class FdFreeBoundSocket final : public DatagramSocket {
 public:
  explicit FdFreeBoundSocket(std::shared_ptr<folly::SocketAddress> boundAddress)
      : boundAddress_(std::move(boundAddress)) {}

  void resumeRead(ReadHandler*) override {}
  void pauseRead() override {}

  ssize_t write(const folly::SocketAddress&, std::unique_ptr<folly::IOBuf>)
      override {
    ADD_FAILURE() << "TX modifier must intercept packets before serialization";
    return -1;
  }

  void bind(const folly::SocketAddress& address) override {
    *boundAddress_ = address;
  }

  void close() override {}

 private:
  const std::shared_ptr<folly::SocketAddress> boundAddress_;
};

struct CapturedFrame {
  folly::SocketAddress source;
  folly::SocketAddress destination;
  std::unique_ptr<Packet> packet;
};

// Intercepts every outgoing packet on a WireChannel before serialization and
// hands it directly to the simulated link callback.
class CaptureTxModifier final : public Modifier {
 public:
  using OnFrameFn = std::function<void(CapturedFrame)>;

  CaptureTxModifier(
      std::shared_ptr<folly::SocketAddress> boundAddress,
      OnFrameFn onFrame)
      : Modifier(
            std::make_unique<ModifierConfig>(
                ModifierConfig::ModifierType::Unknown,
                ModifierConfig::ModifierFilter(
                    ModifierConfig::ModifierFilter::Direction::Tx,
                    ModifierConfig::ModifierFilter::PacketType::Data,
                    {}),
                std::nullopt)),
        boundAddress_(std::move(boundAddress)),
        onFrame_(std::move(onFrame)) {}

  ssize_t modifyTxPacketIfMatches(
      SendPacketFn&,
      std::unique_ptr<TxPacketWithMetadata> txPacketData) override {
    onFrame_(
        CapturedFrame{
            .source = *boundAddress_,
            .destination = txPacketData->remoteSocketAddr,
            .packet = std::move(txPacketData->packet),
        });
    return 1;
  }

  ssize_t modifyTxPacket(SendPacketFn&, std::unique_ptr<TxPacketWithMetadata>)
      override {
    return 1;
  }

  void modifyRxPacket(
      ReceivePacketFn& receiveFn,
      std::unique_ptr<IngressPacket> ingress) override {
    receiveFn(std::move(ingress));
  }

  void onPacketSent() override {}

 private:
  const std::shared_ptr<folly::SocketAddress> boundAddress_;
  const OnFrameFn onFrame_;
};

// Counts every packet delivered through WireChannel::deliver() before passing
// it on to Receiver::onPacket().
class CountingRxModifier final : public Modifier {
 public:
  explicit CountingRxModifier(size_t& deliveredCount)
      : Modifier(
            std::make_unique<ModifierConfig>(
                ModifierConfig::ModifierType::Unknown,
                ModifierConfig::ModifierFilter(
                    ModifierConfig::ModifierFilter::Direction::Rx,
                    ModifierConfig::ModifierFilter::PacketType::Data,
                    {}),
                std::nullopt)),
        deliveredCount_(deliveredCount) {}

  void modifyRxPacketIfMatches(
      ReceivePacketFn& receiveFn,
      std::unique_ptr<IngressPacket> ingress) override {
    ++deliveredCount_;
    receiveFn(std::move(ingress));
  }

  ssize_t modifyTxPacket(SendPacketFn&, std::unique_ptr<TxPacketWithMetadata>)
      override {
    return 1;
  }

  void modifyRxPacket(
      ReceivePacketFn& receiveFn,
      std::unique_ptr<IngressPacket> ingress) override {
    receiveFn(std::move(ingress));
  }

  void onPacketSent() override {}

 private:
  size_t& deliveredCount_;
};

ibv_gid_entry makeUdpGidEntry(const folly::IPAddressV6& address) {
  ibv_gid_entry entry{
      .gid_index = 0,
      .port_num = 1,
      .gid_type = kGidTypeMetaRoceUdp,
  };
  std::memcpy(entry.gid.raw, address.bytes(), sizeof(entry.gid.raw));
  return entry;
}

// Counts scheduled timeouts without running them.
class CountingTimer final : public Timer {
 public:
  void scheduleTimeout(
      const std::chrono::microseconds& /*newTimeoutUs*/,
      Callback* /*callback*/) override {
    ++timeoutsScheduled_;
  }
  void cancelCallback(Callback* /*callback*/) override {}
  void fenceCallbacks() override {}

  [[nodiscard]] int timeoutsScheduled() const {
    return timeoutsScheduled_;
  }

 private:
  int timeoutsScheduled_{0};
};

// One simulated endpoint owning a MetaRoceVerbs driven through fd-free
// WireChannels on a DrainableExecutor, with no SocketReceiveLoop threads.
struct SimulatedHost {
  const folly::IPAddressV6 address;
  const ibv_gid_entry gidEntry;
  CountingTimer timer;
  DrainableExecutor executor;
  folly::EventBase rxEvb;
  std::deque<CapturedFrame> outbox;
  size_t txCapturedCount{0};
  size_t rxDeliveredCount{0};
  std::unique_ptr<MetaRoceVerbs> verbs;
  std::unique_ptr<WireChannel> rxChannel;
  struct ibv_context* ctx{nullptr};
  struct ibv_pd* pd{nullptr};
  struct ibv_cq* cq{nullptr};
  struct ibv_qp* qp{nullptr};
  struct ibv_mr* mr{nullptr};
  std::vector<char> buffer;

  explicit SimulatedHost(
      const char* addrStr,
      Sender::SendWaiter waitToSend = {},
      Sender::SendWaiter waitToSendAck = {},
      std::vector<std::optional<uint8_t>> localApsBitsByGid = {uint8_t{0}})
      : address(addrStr), gidEntry(makeUdpGidEntry(address)), buffer(8192, 0) {
    verbs = std::make_unique<MetaRoceVerbs>(VerbsRuntime{
        .timer = &timer,
        .executor = folly::getKeepAliveToken(executor),
        .gidTable = std::vector<ibv_gid_entry>{gidEntry},
        .localApsBitsByGid = std::move(localApsBitsByGid),
        .socketMaker = [this](folly::EventBase*) -> DatagramSocketWithModifier {
          auto boundAddress = std::make_shared<folly::SocketAddress>();
          auto socket = std::make_unique<FdFreeBoundSocket>(boundAddress);
          auto modifier = std::make_unique<CaptureTxModifier>(
              std::move(boundAddress), [this](CapturedFrame frame) {
                ++txCapturedCount;
                outbox.push_back(std::move(frame));
              });
          return {std::move(socket), std::move(modifier)};
        },
        .receiveLoops = ReceiveLoops::OMIT,
        .waitToSend = std::move(waitToSend),
        .waitToSendAck = std::move(waitToSendAck),
    });

    rxChannel = makeWireChannel(
        &rxEvb,
        gidEntry,
        [this](folly::EventBase*) -> DatagramSocketWithModifier {
          auto boundAddress = std::make_shared<folly::SocketAddress>();
          return {
              std::make_unique<FdFreeBoundSocket>(std::move(boundAddress)),
              std::make_unique<CountingRxModifier>(rxDeliveredCount)};
        });
    const folly::IPAddress localIp(address);
    rxChannel->resumeRead(
        [this, localIp](std::unique_ptr<IngressPacket> ingress) {
          verbs->receiver().onPacket(std::move(ingress), localIp, gidEntry);
        });
  }

  ~SimulatedHost() {
    executor.release();
    if (rxChannel) {
      rxChannel->close();
      rxChannel.reset();
    }
    if (verbs) {
      if (qp != nullptr) {
        EXPECT_EQ(verbs->ibv_destroy_qp(qp), 0);
      }
      if (mr != nullptr) {
        EXPECT_EQ(verbs->ibv_dereg_mr(mr), 0);
      }
      if (cq != nullptr) {
        EXPECT_EQ(verbs->ibv_destroy_cq(cq), 0);
      }
      if (pd != nullptr) {
        EXPECT_EQ(verbs->ibv_dealloc_pd(pd), 0);
      }
      if (ctx != nullptr) {
        EXPECT_EQ(verbs->ibv_close_device(ctx), 0);
      }
      verbs.reset();
    }
  }

  void createResources() {
    int numDevices = 0;
    struct ibv_device** devs = verbs->ibv_get_device_list(&numDevices);
    ASSERT_EQ(numDevices, 1)
        << "precondition: MetaRoceVerbs exposes one device";
    ctx = verbs->ibv_open_device(devs[0]);
    ASSERT_NE(ctx, nullptr);
    pd = verbs->ibv_alloc_pd(ctx);
    ASSERT_NE(pd, nullptr);
    cq = verbs->ibv_create_cq(ctx, 64, nullptr, nullptr, 0);
    ASSERT_NE(cq, nullptr);
    mr = verbs->ibv_reg_mr_internal(
        pd,
        buffer.data(),
        buffer.size(),
        IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE |
            IBV_ACCESS_REMOTE_READ);
    ASSERT_NE(mr, nullptr);

    struct ibv_qp_init_attr initAttr{
        .send_cq = cq,
        .recv_cq = cq,
        .cap =
            {
                .max_send_wr = 32,
                .max_recv_wr = 32,
                .max_send_sge = 1,
                .max_recv_sge = 1,
            },
        .qp_type = IBV_QPT_RC,
        .sq_sig_all = 1,
    };
    qp = verbs->ibv_create_qp(pd, &initAttr);
    ASSERT_NE(qp, nullptr);
  }

  void connectTo(const folly::IPAddressV6& peerAddr, uint32_t peerQpNum) {
    ASSERT_NO_FATAL_FAILURE(moveToInit())
        << "precondition: a connected QP starts from INIT";
    ASSERT_NO_FATAL_FAILURE(moveToRtr(peerAddr, peerQpNum))
        << "precondition: a connected QP accepts the peer's data";
    ASSERT_NO_FATAL_FAILURE(moveToRts())
        << "precondition: a connected QP can send";
  }

  void moveToInit() {
    struct ibv_qp_attr initAttr{
        .qp_state = IBV_QPS_INIT,
        .port_num = 1,
    };
    ASSERT_EQ(
        verbs->ibv_modify_qp(qp, &initAttr, IBV_QP_STATE | IBV_QP_PORT), 0)
        << "precondition: QP transitions to INIT";
  }

  void moveToRtr(const folly::IPAddressV6& peerAddr, uint32_t peerQpNum) {
    struct ibv_qp_attr rtrAttr{
        .qp_state = IBV_QPS_RTR,
        .path_mtu = IBV_MTU_4096,
        .dest_qp_num = peerQpNum,
        .ah_attr = {.grh = {.sgid_index = 0}},
    };
    std::memcpy(
        rtrAttr.ah_attr.grh.dgid.raw,
        peerAddr.bytes(),
        sizeof(rtrAttr.ah_attr.grh.dgid.raw));
    ASSERT_EQ(
        verbs->ibv_modify_qp(
            qp,
            &rtrAttr,
            IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN),
        0)
        << "precondition: QP transitions to RTR";
  }

  void moveToRts() {
    struct ibv_qp_attr rtsAttr{.qp_state = IBV_QPS_RTS};
    ASSERT_EQ(verbs->ibv_modify_qp(qp, &rtsAttr, IBV_QP_STATE), 0)
        << "precondition: QP transitions to RTS";
  }

  void postReceive(uint64_t wrId) {
    struct ibv_sge sge{
        .addr = reinterpret_cast<uintptr_t>(buffer.data()),
        .length = static_cast<uint32_t>(buffer.size()),
        .lkey = mr->lkey,
    };
    struct ibv_recv_wr wr{
        .wr_id = wrId,
        .sg_list = &sge,
        .num_sge = 1,
    };
    struct ibv_recv_wr* bad = nullptr;
    ASSERT_EQ(verbs->ibv_post_recv(qp, &wr, &bad), 0)
        << "precondition: receive posts cleanly";
  }

  void postSend(uint64_t wrId) {
    struct ibv_sge sge{
        .addr = reinterpret_cast<uintptr_t>(buffer.data()),
        .length = static_cast<uint32_t>(buffer.size()),
        .lkey = mr->lkey,
    };
    struct ibv_send_wr wr{
        .wr_id = wrId,
        .sg_list = &sge,
        .num_sge = 1,
        .opcode = IBV_WR_SEND,
        .send_flags = IBV_SEND_SIGNALED,
    };
    struct ibv_send_wr* bad = nullptr;
    ASSERT_EQ(verbs->ibv_post_send(qp, &wr, &bad), 0)
        << "precondition: send posts cleanly";
  }
};

// Drains both hosts' executors and delivers every queued frame through the
// peer's receive WireChannel until neither host has work left.
void pumpLink(SimulatedHost& a, SimulatedHost& b) {
  for (int round = 0; round < 64; ++round) {
    const size_t ran = a.executor.drain() + b.executor.drain();
    size_t delivered = 0;
    while (!a.outbox.empty()) {
      CapturedFrame frame = std::move(a.outbox.front());
      a.outbox.pop_front();
      b.rxChannel->deliver(
          std::make_unique<IngressPacket>(
              std::move(frame.packet), frame.source, kEcnECT0));
      ++delivered;
    }
    while (!b.outbox.empty()) {
      CapturedFrame frame = std::move(b.outbox.front());
      b.outbox.pop_front();
      a.rxChannel->deliver(
          std::make_unique<IngressPacket>(
              std::move(frame.packet), frame.source, kEcnECT0));
      ++delivered;
    }
    if (ran == 0 && delivered == 0) {
      break;
    }
  }
}

} // namespace

TEST(DirectDriveTest, TwoHostSendAndAckThroughWireChannelModifiers) {
  SimulatedHost senderHost("fc00::1");
  SimulatedHost receiverHost("fc00::2");

  ASSERT_NO_FATAL_FAILURE(senderHost.createResources());
  ASSERT_NO_FATAL_FAILURE(receiverHost.createResources());

  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(receiverHost.address, receiverHost.qp->qp_num));
  ASSERT_NO_FATAL_FAILURE(
      receiverHost.connectTo(senderHost.address, senderHost.qp->qp_num));

  senderHost.buffer.assign(senderHost.buffer.size(), 'm');
  ASSERT_NO_FATAL_FAILURE(receiverHost.postReceive(/*wrId=*/200));
  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/100));

  pumpLink(senderHost, receiverHost);

  struct ibv_wc sendWc{};
  ASSERT_EQ(senderHost.verbs->ibv_poll_cq(senderHost.cq, 1, &sendWc), 1)
      << "ACK delivery must complete the sender's SEND work request";
  EXPECT_EQ(sendWc.wr_id, 100u)
      << "callers match each send completion to its posted work request via "
         "wr_id";
  EXPECT_EQ(sendWc.status, IBV_WC_SUCCESS)
      << "an acknowledged send must report success rather than a transport or "
         "flush error";

  struct ibv_wc recvWc{};
  ASSERT_EQ(receiverHost.verbs->ibv_poll_cq(receiverHost.cq, 1, &recvWc), 1)
      << "delivered SEND frames must complete the receiver's posted receive";
  EXPECT_EQ(recvWc.wr_id, 200u)
      << "callers match each receive completion to its posted buffer via wr_id";
  EXPECT_EQ(recvWc.status, IBV_WC_SUCCESS)
      << "a receive that took every frame must report success rather than a "
         "flush or length error";
  EXPECT_EQ(recvWc.byte_len, senderHost.buffer.size())
      << "receive completion must report the full 8 KiB payload length";
  EXPECT_EQ(receiverHost.buffer, senderHost.buffer)
      << "receiver buffer must hold the exact bytes sent by the peer";

  EXPECT_GE(senderHost.txCapturedCount, 2u)
      << "8 KiB SEND at 4 KiB MTU must emit at least two frames through the "
         "channel TX modifier";
  EXPECT_GE(receiverHost.txCapturedCount, 1u)
      << "receiver must emit at least one ACK through its channel TX modifier";
  EXPECT_EQ(receiverHost.rxDeliveredCount, senderHost.txCapturedCount)
      << "every frame sent by host A must pass through host B's RX modifier";
  EXPECT_EQ(senderHost.rxDeliveredCount, receiverHost.txCapturedCount)
      << "every ACK sent by host B must pass through host A's RX modifier";
  EXPECT_GT(senderHost.timer.timeoutsScheduled(), 0)
      << "sending frames must arm retransmit timeouts on the supplied Timer";
}

TEST(DirectDriveTest, UnknownQpReplyRoutesThroughControlSenderAndWireChannel) {
  SimulatedHost senderHost("fc00::1");
  SimulatedHost receiverHost("fc00::2");

  ASSERT_NO_FATAL_FAILURE(senderHost.createResources());
  // Address a QP number that does not exist on receiverHost; receiverHost needs
  // no QP or verbs resources to reply with HRNR.
  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(receiverHost.address, /*peerQpNum=*/999));

  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/101));
  senderHost.executor.drain();
  ASSERT_FALSE(senderHost.outbox.empty())
      << "precondition: sender must emit at least one data frame";

  CapturedFrame firstFrame = std::move(senderHost.outbox.front());
  senderHost.outbox.pop_front();
  receiverHost.rxChannel->deliver(
      std::make_unique<IngressPacket>(
          std::move(firstFrame.packet), firstFrame.source, kEcnECT0));

  ASSERT_EQ(receiverHost.outbox.size(), 1u)
      << "unknown-QP packet must trigger an immediate reply through "
         "ControlSender and its WireChannel TX modifier";
  const auto* replyAck =
      dynamic_cast<const AckPacket*>(receiverHost.outbox.front().packet.get());
  ASSERT_NE(replyAck, nullptr)
      << "unknown-QP reply must be an AckPacket (HRNR)";
  EXPECT_EQ(replyAck->getAckHeader().getAckStatus(), AckStatus::HRNR)
      << "receiver must answer an unknown QP with HRNR";
  EXPECT_EQ(
      receiverHost.outbox.front().destination.getIPAddress(),
      folly::IPAddress(senderHost.address))
      << "HRNR reply must be addressed back to the sending host";
}

TEST(DirectDriveTest, HrnrProbeSurvivesALocalPortOutage) {
  SimulatedHost senderHost("fc00::1");
  senderHost.buffer.resize(1);
  ASSERT_NO_FATAL_FAILURE(senderHost.createResources())
      << "precondition: the sender has a QP";
  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(folly::IPAddressV6("fc00::2"), /*peerQpNum=*/10))
      << "precondition: the sender can transmit data";
  Qp* const senderQp = senderHost.verbs->getQpByNum(
      MetaRoceVerbs::qpAndTagToQp(senderHost.qp->qp_num));
  ASSERT_NE(senderQp, nullptr);
  ASSERT_TRUE(senderQp->usesSingleOwnerRxRing())
      << "precondition: the sender owns HRNR state";
  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/103))
      << "precondition: the sender has a frame to probe with";
  senderHost.executor.drain();
  ASSERT_EQ(senderHost.outbox.size(), 1u)
      << "precondition: one data frame is outstanding before backoff";
  const auto* frame =
      dynamic_cast<const DataPacket*>(senderHost.outbox.front().packet.get());
  ASSERT_NE(frame, nullptr);
  const auto fsn = frame->getDataHeader().getFsn();
  senderHost.outbox.clear();

  senderQp->enterHrnrBlock(/*backoffUs=*/0);
  senderHost.verbs->setActivePortSet(0);
  (*senderQp->getHrnrTimerCallback())();
  senderHost.executor.drain();
  EXPECT_TRUE(senderHost.outbox.empty())
      << "an expired HRNR backoff must not let a probe use a known-down port";

  senderHost.verbs->setActivePortSet(0x1);
  senderHost.executor.drain();
  ASSERT_EQ(senderHost.outbox.size(), 1u)
      << "the expired backoff must yield one probe by the time the port "
         "recovers";
  const auto* probe =
      dynamic_cast<const DataPacket*>(senderHost.outbox.front().packet.get());
  ASSERT_NE(probe, nullptr);
  EXPECT_EQ(probe->getDataHeader().getFsn(), fsn)
      << "the probe must retry the outstanding frame";
  EXPECT_EQ(senderQp->getHrnrState(), HrnrState::HRNR_BLOCKED_TX)
      << "the probe must re-arm backoff before another probe can be sent";
}

TEST(DirectDriveTest, RuntimeForwardsSendWaiterToSender) {
  int waiterCalls = 0;
  SimulatedHost senderHost(
      "fc00::1", [&waiterCalls]() -> folly::coro::movable_task<bool> {
        ++waiterCalls;
        co_return false;
      });

  ASSERT_NO_FATAL_FAILURE(senderHost.createResources());
  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(folly::IPAddressV6("fc00::2"), /*peerQpNum=*/10));
  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/102));

  senderHost.executor.drain();
  EXPECT_EQ(waiterCalls, 1)
      << "VerbsRuntime must forward waitToSend into Sender's send loop on the "
         "supplied executor";
  EXPECT_TRUE(senderHost.outbox.empty())
      << "a send waiter returning false must stop Sender before claiming or "
         "emitting any frame";
}

TEST(DirectDriveTest, SuppliedExecutorOverridesSendingThreadsFlag) {
  const gflags::FlagSaver flagSaver;
  ASSERT_FALSE(
      gflags::SetCommandLineOption("libsoftmetaroce_sending_threads", "2")
          .empty())
      << "precondition: flag accepts 2 sending threads";
  SimulatedHost senderHost("fc00::1");
  ASSERT_NO_FATAL_FAILURE(senderHost.createResources());
  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(folly::IPAddressV6("fc00::2"), /*peerQpNum=*/10));
  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/103));

  EXPECT_TRUE(senderHost.outbox.empty())
      << "with a supplied executor, no background send thread may emit frames "
         "before the caller drains the executor";
  senderHost.executor.drain();
  EXPECT_FALSE(senderHost.outbox.empty())
      << "draining the supplied executor must drive the single send loop even "
         "when --libsoftmetaroce_sending_threads >= 2";
}

TEST(DirectDriveTest, AckWaiterGatesAcksIndependentlyOfDataWaiter) {
  int dataWaiterCalls = 0;
  int ackWaiterCalls = 0;
  bool allowAck = false;
  folly::coro::Baton ackGate;

  // Sender has its ACK waiter closed while data sends freely.
  SimulatedHost senderHost(
      "fc00::1", {}, []() -> folly::coro::movable_task<bool> {
        co_return false;
      });
  // Receiver has its data waiter closed while ACKs wait on ackGate.
  SimulatedHost receiverHost(
      "fc00::2",
      [&dataWaiterCalls]() -> folly::coro::movable_task<bool> {
        ++dataWaiterCalls;
        co_return false;
      },
      [&ackWaiterCalls,
       &allowAck,
       &ackGate]() -> folly::coro::movable_task<bool> {
        ++ackWaiterCalls;
        while (!allowAck) {
          ackGate.reset();
          co_await ackGate;
        }
        co_return true;
      });
  SCOPE_EXIT {
    allowAck = true;
    ackGate.post();
  };

  ASSERT_NO_FATAL_FAILURE(senderHost.createResources());
  ASSERT_NO_FATAL_FAILURE(receiverHost.createResources());
  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(receiverHost.address, receiverHost.qp->qp_num));
  ASSERT_NO_FATAL_FAILURE(
      receiverHost.connectTo(senderHost.address, senderHost.qp->qp_num));

  ASSERT_NO_FATAL_FAILURE(receiverHost.postReceive(/*wrId=*/201));
  receiverHost.executor.drain();
  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/104));

  senderHost.executor.drain();
  ASSERT_FALSE(senderHost.outbox.empty())
      << "closing waitToSendAck must not block data transmission";

  CapturedFrame dataFrame = std::move(senderHost.outbox.front());
  senderHost.outbox.pop_front();
  receiverHost.rxChannel->deliver(
      std::make_unique<IngressPacket>(
          std::move(dataFrame.packet), dataFrame.source, kEcnECT0));
  receiverHost.executor.drain();

  EXPECT_EQ(dataWaiterCalls, 1)
      << "data send loop exits after its initial waiter rejection and is not "
         "consulted again for outbound ACKs";
  EXPECT_EQ(ackWaiterCalls, 1) << "ACK send loop must wait on waitToSendAck";
  EXPECT_TRUE(receiverHost.outbox.empty())
      << "blocked waitToSendAck must hold the ACK";

  allowAck = true;
  ackGate.post();
  receiverHost.executor.drain();
  ASSERT_EQ(receiverHost.outbox.size(), 1u)
      << "opening waitToSendAck must release the ACK while data waiter is "
         "closed";
  EXPECT_TRUE(
      receiverHost.outbox.front().packet->getBaseHeader().getOpcode().isAnAck())
      << "waitToSendAck must release only ACK-class frames";
}

TEST(DirectDriveTest, ReadResponseWakesDataArbiterWithAckWaiterClosed) {
  SimulatedHost requesterHost("fc00::1");
  SimulatedHost responderHost(
      "fc00::2", {}, []() -> folly::coro::movable_task<bool> {
        co_return false;
      });

  ASSERT_NO_FATAL_FAILURE(requesterHost.createResources());
  ASSERT_NO_FATAL_FAILURE(responderHost.createResources());
  ASSERT_NO_FATAL_FAILURE(
      requesterHost.connectTo(responderHost.address, responderHost.qp->qp_num));
  ASSERT_NO_FATAL_FAILURE(
      responderHost.connectTo(requesterHost.address, requesterHost.qp->qp_num));

  struct ibv_sge sge{
      .addr = reinterpret_cast<uintptr_t>(requesterHost.buffer.data()),
      .length = 4096,
      .lkey = requesterHost.mr->lkey,
  };
  struct ibv_send_wr readWr{};
  readWr.wr_id = 301;
  readWr.sg_list = &sge;
  readWr.num_sge = 1;
  readWr.opcode = IBV_WR_RDMA_READ;
  readWr.send_flags = IBV_SEND_SIGNALED;
  readWr.wr.rdma.remote_addr =
      reinterpret_cast<uintptr_t>(responderHost.buffer.data());
  readWr.wr.rdma.rkey = responderHost.mr->rkey;
  struct ibv_send_wr* bad = nullptr;
  ASSERT_EQ(
      requesterHost.verbs->ibv_post_send(requesterHost.qp, &readWr, &bad), 0)
      << "precondition: RDMA READ posts cleanly";

  requesterHost.executor.drain();
  ASSERT_EQ(requesterHost.outbox.size(), 1u)
      << "precondition: requester emits the READ request frame";

  CapturedFrame readReq = std::move(requesterHost.outbox.front());
  requesterHost.outbox.pop_front();
  responderHost.rxChannel->deliver(
      std::make_unique<IngressPacket>(
          std::move(readReq.packet), readReq.source, kEcnECT0));
  responderHost.executor.drain();

  ASSERT_EQ(responderHost.outbox.size(), 1u)
      << "receiving a READ request frame must wake the data arbiter to emit "
         "READ_RESP even when waitToSendAck is closed";
  EXPECT_EQ(
      responderHost.outbox.front()
          .packet->getBaseHeader()
          .getOpcode()
          .operationType(),
      BaseHeader::Opcode::OperationType::READ_RESP)
      << "the responder frame emitted by the data arbiter must be READ_RESP";
}

TEST(DirectDriveTest, SetActivePortSetPropagatesToQpAndOutgoingAcks) {
  SimulatedHost senderHost("fc00::1");
  SimulatedHost receiverHost("fc00::2");

  ASSERT_NO_FATAL_FAILURE(senderHost.createResources());
  ASSERT_NO_FATAL_FAILURE(receiverHost.createResources());
  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(receiverHost.address, receiverHost.qp->qp_num));
  ASSERT_NO_FATAL_FAILURE(
      receiverHost.connectTo(senderHost.address, senderHost.qp->qp_num));

  constexpr uint16_t kSenderMask = 0x5;
  constexpr uint16_t kReceiverMask = 0x3;
  senderHost.verbs->setActivePortSet(kSenderMask);
  receiverHost.verbs->setActivePortSet(kReceiverMask);

  const uint32_t senderQpn = senderHost.qp->qp_num & kQpIdMask;
  const auto* senderQp = senderHost.verbs->getQpByNum(senderQpn);
  ASSERT_NE(senderQp, nullptr);
  EXPECT_EQ(senderQp->getLocalActivePortSet(), kSenderMask)
      << "QPs created by MetaRoceVerbs must observe updates to its active port "
         "set";

  ASSERT_NO_FATAL_FAILURE(receiverHost.postReceive(/*wrId=*/201));
  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/202));
  pumpLink(senderHost, receiverHost);

  EXPECT_EQ(senderQp->getRemoteActivePortSet(), kReceiverMask & 0x1)
      << "receiver ACKs must carry the active port set configured via "
         "setActivePortSet() so the sender updates remoteActivePortSet_";
}

TEST(DirectDriveTest, OnLocalEgressDropReplaysFrameWithoutWaitingForRto) {
  SimulatedHost senderHost("fc00::1");
  SimulatedHost receiverHost("fc00::2");

  ASSERT_NO_FATAL_FAILURE(senderHost.createResources());
  ASSERT_NO_FATAL_FAILURE(receiverHost.createResources());
  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(receiverHost.address, receiverHost.qp->qp_num));
  ASSERT_NO_FATAL_FAILURE(
      receiverHost.connectTo(senderHost.address, senderHost.qp->qp_num));

  ASSERT_NO_FATAL_FAILURE(receiverHost.postReceive(/*wrId=*/301));
  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/302));
  senderHost.executor.drain();
  ASSERT_FALSE(senderHost.outbox.empty())
      << "precondition: sender emits the initial data frames";

  const uint32_t localQpNum = senderHost.qp->qp_num & kQpIdMask;
  while (!senderHost.outbox.empty()) {
    CapturedFrame dropped = std::move(senderHost.outbox.front());
    senderHost.outbox.pop_front();
    const auto* droppedData =
        dynamic_cast<const DataPacket*>(dropped.packet.get());
    ASSERT_NE(droppedData, nullptr);
    const uint16_t flowId = droppedData->getBaseHeader().getFlowId();
    const uint16_t fsn = droppedData->getDataHeader().getFsn();
    senderHost.verbs->onLocalEgressDrop(localQpNum, flowId, fsn);
  }
  pumpLink(senderHost, receiverHost);

  ibv_wc wc{};
  ASSERT_EQ(senderHost.verbs->ibv_poll_cq(senderHost.cq, 1, &wc), 1)
      << "the replayed frame must complete the send without waiting for an RTO";
  EXPECT_EQ(wc.wr_id, 302u)
      << "the completion must report the posted send work request's id";
  EXPECT_EQ(wc.status, IBV_WC_SUCCESS)
      << "local-drop replay must deliver the send cleanly rather than flushing "
         "it in error";
}

TEST(DirectDriveTest, AReceivePostedBeforeRtrTakesDataArrivingAtTheRtrCommit) {
  SimulatedHost senderHost("fc00::1");
  SimulatedHost receiverHost("fc00::2");

  ASSERT_NO_FATAL_FAILURE(senderHost.createResources())
      << "precondition: the sender has a QP to send from";
  ASSERT_NO_FATAL_FAILURE(receiverHost.createResources())
      << "precondition: the receiver has a QP to receive on";
  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(receiverHost.address, receiverHost.qp->qp_num))
      << "precondition: the sender can send to the receiver's QP";
  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/402))
      << "precondition: the sender has a SEND to deliver";
  senderHost.executor.drain();
  ASSERT_FALSE(senderHost.outbox.empty())
      << "precondition: the sender emits the SEND's data frames";

  // The receiver's executor is drained only after the data is delivered, so
  // the WQE processing that RTR starts has not run when the data arrives.
  ASSERT_NO_FATAL_FAILURE(receiverHost.moveToInit())
      << "precondition: the receiver's QP accepts receives in INIT";
  ASSERT_NO_FATAL_FAILURE(receiverHost.postReceive(/*wrId=*/401))
      << "precondition: the receive is posted before RTR";
  ASSERT_NO_FATAL_FAILURE(
      receiverHost.moveToRtr(senderHost.address, senderHost.qp->qp_num))
      << "precondition: the RTR commit admits the sender's data";
  while (!senderHost.outbox.empty()) {
    CapturedFrame frame = std::move(senderHost.outbox.front());
    senderHost.outbox.pop_front();
    receiverHost.rxChannel->deliver(
        std::make_unique<IngressPacket>(
            std::move(frame.packet), frame.source, kEcnECT0));
  }

  receiverHost.executor.drain();
  ASSERT_FALSE(receiverHost.outbox.empty())
      << "precondition: the receiver replies to the SEND";
  for (const CapturedFrame& reply : receiverHost.outbox) {
    const auto* ack = dynamic_cast<const AckPacket*>(reply.packet.get());
    if (ack == nullptr) {
      continue;
    }
    const AckStatus status = ack->getAckHeader().getAckStatus();
    EXPECT_NE(status, AckStatus::HRNR)
        << "an HRNR backs the sender off for milliseconds though the queue "
           "pair had reached RTR";
    EXPECT_NE(status, AckStatus::BRNR)
        << "a BRNR backs the sender off though the client had posted the "
           "receive the SEND needs";
  }

  ibv_wc wc{};
  ASSERT_EQ(receiverHost.verbs->ibv_poll_cq(receiverHost.cq, 1, &wc), 1)
      << "a client that posts a receive before RTR expects data arriving as "
         "soon as RTR commits to land in it";
  EXPECT_EQ(wc.wr_id, 401u)
      << "the SEND has to complete the receive the client posted before RTR";
  EXPECT_EQ(wc.status, IBV_WC_SUCCESS)
      << "the receive posted before RTR has to take the SEND cleanly";
}

TEST(DirectDriveTest, AdvisoryMaskDoesNotHoldDataOnTheSelectedPort) {
  SimulatedHost senderHost("fc00::1", {}, {}, /*localApsBitsByGid=*/{});
  ASSERT_NO_FATAL_FAILURE(senderHost.createResources())
      << "precondition: the sender has a QP";
  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(folly::IPAddressV6("fc00::2"), /*peerQpNum=*/10))
      << "precondition: the sender has one configured port";

  senderHost.verbs->setActivePortSet(0x2);
  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/401))
      << "precondition: the sender has work to transmit";
  senderHost.executor.drain();

  EXPECT_FALSE(senderHost.outbox.empty())
      << "an advisory mask cannot prove that the QP's only port is down";
  EXPECT_EQ(senderHost.verbs->getActivePortSet(), 0x2)
      << "advisory readiness still supplies the advertised mask";
}

TEST(DirectDriveTest, LocalReadinessUsesTheSelectedGidsBit) {
  SimulatedHost senderHost(
      "fc00::1", {}, {}, /*localApsBitsByGid=*/{uint8_t{1}});
  ASSERT_NO_FATAL_FAILURE(senderHost.createResources())
      << "precondition: the sender has a QP";
  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(folly::IPAddressV6("fc00::2"), /*peerQpNum=*/10))
      << "precondition: the GID supplies the QP's first configured port";

  senderHost.verbs->setActivePortSet(0x1);
  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/401))
      << "precondition: the sender has work to transmit";
  senderHost.executor.drain();
  EXPECT_TRUE(senderHost.outbox.empty())
      << "bit 0 cannot make a port mapped to bit 1 ready";

  senderHost.verbs->setActivePortSet(0x2);
  senderHost.executor.drain();
  EXPECT_FALSE(senderHost.outbox.empty())
      << "when bit 1 comes up, the QP must send without another post";
}

TEST(DirectDriveTest, SetActivePortSetZeroHoldsTrafficUntilAPortRecovers) {
  SimulatedHost senderHost("fc00::1");
  SimulatedHost receiverHost("fc00::2");

  ASSERT_NO_FATAL_FAILURE(senderHost.createResources());
  ASSERT_NO_FATAL_FAILURE(receiverHost.createResources());
  ASSERT_NO_FATAL_FAILURE(
      senderHost.connectTo(receiverHost.address, receiverHost.qp->qp_num));
  ASSERT_NO_FATAL_FAILURE(
      receiverHost.connectTo(senderHost.address, senderHost.qp->qp_num));

  // Mark all local ports known down before posting work.
  senderHost.verbs->setActivePortSet(0);

  ASSERT_NO_FATAL_FAILURE(receiverHost.postReceive(/*wrId=*/401));
  ASSERT_NO_FATAL_FAILURE(senderHost.postSend(/*wrId=*/402));
  senderHost.executor.drain();

  EXPECT_TRUE(senderHost.outbox.empty())
      << "when all local ports are known down, lsmr must not emit frames onto "
         "a down port";

  // Bringing port 0 back up must wake the idle QP and complete the send.
  senderHost.verbs->setActivePortSet(0x1);
  pumpLink(senderHost, receiverHost);

  ibv_wc wc{};
  ASSERT_EQ(senderHost.verbs->ibv_poll_cq(senderHost.cq, 1, &wc), 1)
      << "recovering a local port via setActivePortSet must wake the held QP "
         "and complete the send";
  EXPECT_EQ(wc.wr_id, 402u)
      << "the completion must report the posted send work request's id";
  EXPECT_EQ(wc.status, IBV_WC_SUCCESS)
      << "the resumed send must complete cleanly once port 0 returns";
}

} // namespace libsoftmetaroce
