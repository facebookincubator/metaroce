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
#include <folly/IPAddressV6.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/MetaRoceVerbs.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/Timer.h>
#include <libsoftmetaroce/UdpDatagramSocket.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>

#include <chrono>
#include <cstring>
#include <deque>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>

namespace libsoftmetaroce {

namespace {

// Runs no timeout, so no result depends on how long the host takes.
class ManualTimer final : public Timer {
 public:
  void scheduleTimeout(
      const std::chrono::microseconds& /*newTimeoutUs*/,
      Callback* /*callback*/) override {}

  void cancelCallback(Callback* /*callback*/) override {}

  void fenceCallbacks() override {}
};

// Holds work until the case releases it. Once released it runs work as it is
// added, which destroying the instance needs: a queue pair's destructor waits
// for its coroutines to finish.
class HeldExecutor final : public folly::Executor {
 public:
  void add(folly::Func func) override {
    if (released_) {
      func();
      return;
    }
    held_.push_back(std::move(func));
  }

  [[nodiscard]] size_t heldCount() const {
    return held_.size();
  }

  // Runs held work, and the work it adds, until none is left.
  void release() {
    released_ = true;
    while (!held_.empty()) {
      folly::Func func = std::move(held_.front());
      held_.pop_front();
      func();
    }
  }

 private:
  std::deque<folly::Func> held_;
  bool released_{false};
};

// Makes sockets that bind no real address, since the GIDs are not the host's.
DatagramSocketWithModifier mockSocketMaker(folly::EventBase* evb) {
  return {
      std::make_unique<UdpDatagramSocket>(
          std::make_unique<::testing::NiceMock<MockUDPSocket>>(evb)),
      nullptr};
}

ibv_gid_entry gidFor(const folly::IPAddressV6& addr) {
  ibv_gid_entry entry{};
  std::memcpy(entry.gid.raw, addr.bytes(), sizeof(entry.gid.raw));
  entry.gid_type = kGidTypeMetaRoceUdp;
  return entry;
}

const folly::IPAddressV6 kLocalAddr("fc00::1");
const folly::IPAddressV6 kPeerAddr("fc00::2");

} // namespace

// An instance on the case's timer and executor, with one GID and the verbs
// objects a queue pair needs.
class VerbsRuntimeTest : public ::testing::Test {
 protected:
  void TearDown() override {
    // Destroying a queue pair waits for its coroutines, which the released
    // executor then runs inline.
    executor_.release();
    if (qp_ != nullptr) {
      EXPECT_EQ(verbs_->ibv_destroy_qp(qp_), 0);
    }
    if (pd_ != nullptr) {
      EXPECT_EQ(verbs_->ibv_dealloc_pd(pd_), 0);
    }
    if (cq_ != nullptr) {
      EXPECT_EQ(verbs_->ibv_destroy_cq(cq_), 0);
    }
    verbs_.reset();
  }

  // Builds the instance from `runtime` with the fixture's timer and executor,
  // and with the local address as its GID table and mock sockets unless
  // `runtime` has its own.
  void build(VerbsRuntime runtime) {
    runtime.timer = &timer_;
    runtime.executor = folly::getKeepAliveToken(executor_);
    if (!runtime.gidTable.has_value()) {
      runtime.gidTable = std::vector<ibv_gid_entry>{gidFor(kLocalAddr)};
    }
    if (!runtime.socketMaker) {
      runtime.socketMaker = mockSocketMaker;
    }
    verbs_ = std::make_unique<MetaRoceVerbs>(std::move(runtime));
  }

  // Creates a queue pair on a completion queue and protection domain of its
  // own.
  void createQp() {
    cq_ = verbs_->ibv_create_cq(&context_, 8, nullptr, nullptr, 0);
    ASSERT_NE(cq_, nullptr);
    pd_ = verbs_->ibv_alloc_pd(&context_);
    ASSERT_NE(pd_, nullptr);
    struct ibv_qp_init_attr initAttr{};
    initAttr.send_cq = cq_;
    initAttr.recv_cq = cq_;
    qp_ = verbs_->ibv_create_qp(pd_, &initAttr);
    ASSERT_NE(qp_, nullptr);
  }

  // Moves the queue pair to RTR, addressed from the local address to the peer.
  void moveQpToRtr() {
    struct ibv_qp_attr attr{};
    std::memcpy(attr.ah_attr.grh.dgid.raw, kPeerAddr.bytes(), 16);
    attr.ah_attr.grh.sgid_index = 0;
    attr.dest_qp_num = qp_->qp_num;
    attr.path_mtu = IBV_MTU_4096;
    attr.qp_state = IBV_QPS_INIT;
    ASSERT_EQ(
        verbs_->ibv_modify_qp(
            qp_,
            &attr,
            IBV_QP_DEST_QPN | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_STATE),
        0)
        << "precondition: the queue pair accepts the peer's address";
    attr.qp_state = IBV_QPS_RTR;
    ASSERT_EQ(verbs_->ibv_modify_qp(qp_, &attr, IBV_QP_STATE), 0)
        << "precondition: the queue pair reaches RTR";
  }

  ManualTimer timer_;
  HeldExecutor executor_;
  std::unique_ptr<MetaRoceVerbs> verbs_;
  struct ibv_context context_{};
  struct ibv_cq* cq_{nullptr};
  struct ibv_pd* pd_{nullptr};
  struct ibv_qp* qp_{nullptr};
};

TEST_F(VerbsRuntimeTest, TheInstanceReportsTheSuppliedGidTable) {
  build(
      VerbsRuntime{
          .gidTable =
              std::vector<ibv_gid_entry>{gidFor(kLocalAddr), gidFor(kPeerAddr)},
      });

  struct ibv_gid_entry entry{};
  ASSERT_EQ(verbs_->ibv_query_gid_ex(&context_, 1, 1, &entry, 0), 0)
      << "a client finds the address of each GID index by querying it";
  EXPECT_EQ(
      MetaRoceVerbs::gidEntryToIPAddress(entry), folly::IPAddress(kPeerAddr))
      << "a queue pair's sgid_index identifies a supplied entry by its "
         "position, so the second index has to read back the second address";
  EXPECT_EQ(entry.gid_index, 1u)
      << "a client that keeps a queried entry passes its gid_index back as "
         "the sgid_index, which has to be the entry's position";
}

TEST_F(VerbsRuntimeTest, AnEmptySuppliedGidTableIsRefused) {
  EXPECT_THAT(
      [this] { build(VerbsRuntime{.gidTable = std::vector<ibv_gid_entry>{}}); },
      ::testing::ThrowsMessage<std::invalid_argument>(
          ::testing::HasSubstr("at least one entry")))
      << "an instance without a GID refuses every queue pair's address later";
}

TEST_F(VerbsRuntimeTest, WithoutReceiveLoopsNoSocketIsRead) {
  int socketsMade = 0;
  build(
      VerbsRuntime{
          .socketMaker = [&socketsMade](folly::EventBase* evb)
              -> DatagramSocketWithModifier {
            ++socketsMade;
            auto socket =
                std::make_unique<::testing::NiceMock<MockUDPSocket>>(evb);
            EXPECT_CALL(*socket, resumeRead(::testing::_)).Times(0);
            return {
                std::make_unique<UdpDatagramSocket>(std::move(socket)),
                nullptr};
          },
          .receiveLoops = ReceiveLoops::OMIT,
      });
  ASSERT_NO_FATAL_FAILURE(createQp());

  ASSERT_NO_FATAL_FAILURE(moveQpToRtr());

  EXPECT_GT(socketsMade, 0)
      << "precondition: the instance made the queue pair's sockets with the "
         "supplied socket maker, or none of them could show a read";
}

TEST_F(VerbsRuntimeTest, AQueuePairAtRtrQueuesItsWorkOnTheSuppliedExecutor) {
  build(VerbsRuntime{.receiveLoops = ReceiveLoops::OMIT});
  ASSERT_NO_FATAL_FAILURE(createQp());
  const size_t heldBeforeRtr = executor_.heldCount();

  ASSERT_NO_FATAL_FAILURE(moveQpToRtr());

  EXPECT_GT(executor_.heldCount(), heldBeforeRtr)
      << "a queue pair starts consuming its work requests at RTR, and a "
         "caller on its own threads needs that consumer on its executor";
}

TEST_F(VerbsRuntimeTest, TheSuppliedClockDecidesWhenAQueuePairWatchdogExpires) {
  // Shared with the clock, which the instance keeps until TearDown().
  const auto clockReading =
      std::make_shared<std::chrono::steady_clock::time_point>(
          std::chrono::hours(1));
  build(
      VerbsRuntime{
          .watchdogClock = [clockReading] { return *clockReading; },
          .receiveLoops = ReceiveLoops::OMIT,
      });
  ASSERT_NO_FATAL_FAILURE(createQp());
  const Qp* const queuePair = verbs_->getQpByNum(qp_->qp_num);
  ASSERT_NE(queuePair, nullptr);

  EXPECT_FALSE(queuePair->hasWatchdogExpired())
      << "the supplied clock has not moved, so a caller on simulated time "
         "needs the queue pair to stay unexpired however long the host takes";

  *clockReading +=
      queuePair->getWatchdogIntervalMs() + std::chrono::milliseconds(1);

  EXPECT_TRUE(queuePair->hasWatchdogExpired())
      << "the supplied clock passed the watchdog interval without progress, "
         "and a stalled queue pair on simulated time fails only if its "
         "watchdog sees that on the caller's clock";
}

} // namespace libsoftmetaroce
