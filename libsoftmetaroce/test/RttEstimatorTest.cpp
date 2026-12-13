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

#include <folly/CancellationToken.h>
#include <folly/Executor.h>
#include <folly/coro/AsyncScope.h>
#include <folly/coro/BlockingWait.h>
#include <folly/executors/ManualExecutor.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/CompletionQueue.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/HighResTimer.h>
#include <libsoftmetaroce/MemoryRegions.h>
#include <libsoftmetaroce/Qp.h>
#include <libsoftmetaroce/QpArbiter.h>
#include <libsoftmetaroce/TxFlow.h>
#include <libsoftmetaroce/test/LimitedTestSender.h>
#include <libsoftmetaroce/test/MockCongestionController.h>
#include <libsoftmetaroce/test/MockUDPSocket.h>
#include <libsoftmetaroce/test/OneSge.h>
#include <array>
#include <limits>
#include <string>

// NOLINTNEXTLINE(facebook-hte-PreventUseOfDeclareGflag)
DECLARE_bool(libsoftmetaroce_slow_receiver);
// NOLINTNEXTLINE(facebook-hte-PreventUseOfDeclareGflag)
DECLARE_uint32(libsoftmetaroce_initial_est_rtt_us);
// NOLINTNEXTLINE(facebook-hte-PreventUseOfDeclareGflag)
DECLARE_uint32(libsoftmetaroce_initial_mdev_rtt_us);
// NOLINTNEXTLINE(facebook-hte-PreventUseOfDeclareGflag)
DECLARE_uint32(libsoftmetaroce_rto_rho_us);
// NOLINTNEXTLINE(facebook-hte-PreventUseOfDeclareGflag)
DECLARE_uint32(libsoftmetaroce_min_rto_us);
// NOLINTNEXTLINE(facebook-hte-PreventUseOfDeclareGflag)
DECLARE_uint32(libsoftmetaroce_linear_rto_retries);

using namespace testing;
namespace libsoftmetaroce {

namespace {

constexpr uint16_t kMetaRoceSendToPort = 0xace;

// A send timestamp must be nonzero: updateRtt treats zero as "not set".
constexpr uint32_t kSentAtNs = 1'000;

// 50ms. Far enough above the 200us assumed RTT that a filtered-in sample and a
// seeded one cannot be confused, and low enough that 3x it stays under the
// 200ms max RTO.
constexpr uint32_t kRttNs = 50'000'000;

std::pair<std::unique_ptr<folly::AsyncUDPSocket>, std::unique_ptr<Modifier>>
mockUDPSocketMaker(folly::EventBase* evb) {
  return std::make_pair(
      std::make_unique<NiceMock<MockUDPSocket>>(evb), nullptr);
}

} // namespace

class RttEstimatorTest : public Test {
 protected:
  void SetUp() override {
    FLAGS_libsoftmetaroce_slow_receiver = false;
  }

  void TearDown() override {
    if (qp_) {
      if (auto* flow = qp_->getTxFlowById(0)) {
        retxTimer_.cancelCallback(flow->getRetxTimerCallback());
      }
    }
    qp_ = nullptr;
    sender_ = nullptr;
  }

  // Both the QP and the flows read the initial-value flags when they are
  // constructed, so tests set those before building either.
  Qp& makeQp() {
    qp_ = std::make_unique<Qp>(
        10, retxTimer_, arbiter_, executorKeepAlive_, mrs_, &cq_, &ibvQp_);
    qp_->addPortPair(localAddr_, remoteAddr_);
    qp_->setRemoteQpNum(100);
    qp_->setMtu(1000);
    auto cc = std::make_unique<NiceMock<MockCongestionController>>();
    ON_CALL(*cc, getAvailableWindowSize(_)).WillByDefault(Return(10));
    qp_->setCongestionController(std::move(cc));
    return *qp_;
  }

  TxFlow* makeFlow() {
    if (!qp_) {
      makeQp();
    }
    sender_ = std::make_unique<LimitedTestSender>(
        arbiter_,
        mockUDPSocketMaker,
        kMetaRoceSendToPort,
        /*disableSendLoop=*/true);
    qp_->setupFlows(1, 1, *sender_);
    return qp_->getTxFlowById(0);
  }

  void sendOneUnackedFrame(TxFlow& flow) {
    auto wqe = std::make_unique<SendWqe>(
        /*workReqId=*/1,
        oneSge(payload_),
        qp_->getMtu(),
        /*send_flags=*/IBV_SEND_INLINE);
    ASSERT_TRUE(qp_->postWqe(kMetaRoceInitialTag, std::move(wqe)))
        << "precondition: posting a one-frame send succeeds";
    folly::CancellationSource cancel;
    folly::coro::AsyncScope scope;
    scope.add(
        folly::coro::co_withExecutor(
            executorKeepAlive_,
            folly::coro::co_withCancellation(
                cancel.getToken(), qp_->processWqes())));
    executor_.drain();
    cancel.requestCancellation();
    executor_.drain();
    folly::coro::blockingWait(scope.joinAsync());
    ASSERT_TRUE(flow.getNextPacketToSend())
        << "precondition: the flow transmits the frame so it becomes unacked";
    retxTimer_.cancelCallback(flow.getRetxTimerCallback());
  }

  void fireTimeoutAndDrainRetx(TxFlow& flow) {
    auto* const callback = flow.getRetxTimerCallback();
    retxTimer_.cancelCallback(callback);
    flow.setRtoExpiryNsForTest(getNowNs64());
    (*callback)();
    retxTimer_.cancelCallback(callback);
    ASSERT_TRUE(flow.getNextPacketToSend())
        << "precondition: draining the queued retransmission leaves the flow "
           "ready to record the next timeout";
  }

  // Declared first so it outlives the QP and restores every flag a test set.
  gflags::FlagSaver flagSaver_;
  HighResTimer retxTimer_;
  QpArbiter arbiter_;
  folly::ManualExecutor executor_;
  const folly::Executor::KeepAlive<> executorKeepAlive_{
      folly::getKeepAliveToken<folly::Executor>(&executor_)};
  MemoryRegions mrs_;
  folly::IPAddress localAddr_{"fc00::1"};
  folly::IPAddress remoteAddr_{"fc00::101"};
  CompletionQueue cq_;
  struct ibv_qp ibvQp_{};
  std::array<char, 1000> payload_{};
  std::unique_ptr<Qp> qp_;
  std::unique_ptr<LimitedTestSender> sender_;
};

TEST_F(RttEstimatorTest, FirstSampleReplacesTheAssumedEstimate) {
  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr)
      << "the fixture must produce flow 0, or the rest of this test crashes "
         "instead of reporting a setup failure";

  flow->updateRtt(kSentAtNs, kSentAtNs + kRttNs);

  const auto& txState = flow->getTxState();
  EXPECT_EQ(txState.rtt.estRttNs, kRttNs)
      << "the values a flow starts with are an assumption, so the first "
         "measurement must replace srtt outright; filtering it in leaves the "
         "estimate chasing a flow this slow for ~16 acks";
  EXPECT_EQ(txState.rtt.mdevRttNs, kRttNs / 2)
      << "RFC 6298 seeds mdev at half the first sample, which is what places "
         "the cold-start rto at 3x the measured rtt";
}

TEST_F(RttEstimatorTest, FirstSamplePutsRtoAtThreeTimesTheMeasurement) {
  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr)
      << "the fixture must produce flow 0, or the rest of this test crashes "
         "instead of reporting a setup failure";

  flow->updateRtt(kSentAtNs, kSentAtNs + kRttNs);

  EXPECT_EQ(flow->computeRtoIntervalUs(), 3 * kRttNs / kNsPerUs)
      << "rto is srtt + 4*mdev, so seeding R and R/2 must land on exactly 3R; "
         "anything shorter retransmits into a receiver already measured to be "
         "this slow";
}

TEST_F(RttEstimatorTest, RhoIsAddedToTheEstimate) {
  constexpr uint32_t kRhoUs = 3'000;
  FLAGS_libsoftmetaroce_rto_rho_us = kRhoUs;
  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr);

  flow->updateRtt(kSentAtNs, kSentAtNs + kRttNs);

  EXPECT_EQ(flow->computeRtoIntervalUs(), 3 * kRttNs / kNsPerUs + kRhoUs)
      << "the timeout is srtt + 4*mdev plus the configured rho; leaving rho "
         "out retransmits earlier than the operator configured";
}

TEST_F(RttEstimatorTest, RtoIsNoShorterThanTheLatestSample) {
  constexpr uint32_t kSteadyRttNs = 1'000'000;
  constexpr uint32_t kJumpRttNs = 10'000'000;
  FLAGS_libsoftmetaroce_min_rto_us = 1;
  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr);
  flow->updateRtt(kSentAtNs, kSentAtNs + kSteadyRttNs);

  flow->updateRtt(kSentAtNs, kSentAtNs + kJumpRttNs);

  const auto& txState = flow->getTxState();
  ASSERT_LT(
      uint64_t{txState.rtt.estRttNs} + 4 * uint64_t{txState.rtt.mdevRttNs},
      kJumpRttNs)
      << "precondition: the filtered estimate must trail the jump, or the "
         "estimate alone already covers the sample";
  EXPECT_EQ(flow->computeRtoIntervalUs(), kJumpRttNs / kNsPerUs)
      << "the rto is never shorter than the latest sample; a timer shorter "
         "than the round trip just measured retransmits every packet still in "
         "flight at that delay";
}

TEST_F(RttEstimatorTest, SubMicrosecondRtoRoundsUpToMicroseconds) {
  constexpr uint32_t kSteadyRttNs = 1'000;
  constexpr uint32_t kSubUsSampleNs = 9'954;
  FLAGS_libsoftmetaroce_min_rto_us = 1;
  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr);
  flow->updateRtt(kSentAtNs, kSentAtNs + kSteadyRttNs);
  flow->updateRtt(kSentAtNs, kSentAtNs + kSubUsSampleNs);

  const auto& txState = flow->getTxState();
  ASSERT_LT(
      uint64_t{txState.rtt.estRttNs} + 4 * uint64_t{txState.rtt.mdevRttNs},
      kSubUsSampleNs)
      << "precondition: the latest sample must govern baseRtoNs so its "
         "sub-microsecond remainder reaches the microsecond conversion";
  EXPECT_EQ(flow->computeRtoIntervalUs(), 10u)
      << "truncating a 9,954 ns RTO down to 9 us arms a timer shorter than the "
         "measured RTT and triggers spurious retransmissions on clean links";
}

TEST_F(RttEstimatorTest, LaterSamplesAreFilteredRatherThanAdopted) {
  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr)
      << "the fixture must produce flow 0, or the rest of this test crashes "
         "instead of reporting a setup failure";
  flow->updateRtt(kSentAtNs, kSentAtNs + kRttNs);

  flow->updateRtt(kSentAtNs, kSentAtNs + 2 * kRttNs);

  const auto estRttNs = flow->getTxState().rtt.estRttNs;
  EXPECT_GT(estRttNs, kRttNs)
      << "a second, larger sample must still move the estimate upward";
  EXPECT_LT(estRttNs, 2 * kRttNs)
      << "only the first sample is adopted outright; letting every sample "
         "replace the estimate would hand the rto to a single outlier";
}

TEST_F(RttEstimatorTest, InitialEstimateFlagsDecideTheColdStartRto) {
  constexpr uint32_t kInitialEstRttUs = 5'000;
  constexpr uint32_t kInitialMdevRttUs = 10'000;
  FLAGS_libsoftmetaroce_initial_est_rtt_us = kInitialEstRttUs;
  FLAGS_libsoftmetaroce_initial_mdev_rtt_us = kInitialMdevRttUs;

  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr)
      << "the fixture must produce flow 0, or the rest of this test crashes "
         "instead of reporting a setup failure";

  EXPECT_EQ(
      flow->computeRtoIntervalUs(), kInitialEstRttUs + 4 * kInitialMdevRttUs)
      << "before any sample the flags are the only thing deciding how long a "
         "flow waits to retransmit, so they must reach the rto unmodified";
}

TEST_F(RttEstimatorTest, SlowReceiverSuppliesTheMdevPriorWhenNoneWasSet) {
  FLAGS_libsoftmetaroce_slow_receiver = true;

  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr)
      << "the fixture must produce flow 0, or the rest of this test crashes "
         "instead of reporting a setup failure";

  EXPECT_EQ(
      flow->computeRtoIntervalUs(),
      FLAGS_libsoftmetaroce_initial_est_rtt_us +
          4 * kSlowReceiverMdevRttNs / kNsPerUs)
      << "this is the shipped configuration, so the ~1s cold-start rto it "
         "produces must stay pinned even as the initial-value flags move";
}

TEST_F(RttEstimatorTest, ExplicitMdevFlagBeatsTheSlowReceiverPrior) {
  FLAGS_libsoftmetaroce_slow_receiver = true;
  constexpr uint32_t kMdevUs = 10'000;
  // gflags only marks a flag non-default when it is set through the registry;
  // assigning FLAGS_... directly would leave is_default true and this test
  // would pass for the wrong reason.
  gflags::SetCommandLineOption(
      "libsoftmetaroce_initial_mdev_rtt_us", std::to_string(kMdevUs).c_str());

  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr)
      << "the fixture must produce flow 0, or the rest of this test crashes "
         "instead of reporting a setup failure";

  EXPECT_EQ(
      flow->computeRtoIntervalUs(),
      FLAGS_libsoftmetaroce_initial_est_rtt_us + 4 * kMdevUs)
      << "slow-receiver mode only supplies a prior for a deployment that set "
         "no mdev; silently replacing an operator's mdev with 250ms would make "
         "the flag inert in the one configuration that ships";
}

TEST_F(RttEstimatorTest, ExplicitMaxRtoFlagBeatsTheSlowReceiverCap) {
  FLAGS_libsoftmetaroce_slow_receiver = true;
  constexpr uint32_t kMaxRtoUs = 200'000;
  const auto flagSetResult = gflags::SetCommandLineOption(
      "libsoftmetaroce_max_rto_us", std::to_string(kMaxRtoUs).c_str());
  ASSERT_FALSE(flagSetResult.empty())
      << "precondition: gflags must accept the explicit cap so the test exercises "
         "operator configuration";
  ASSERT_FALSE(
      gflags::GetCommandLineFlagInfoOrDie("libsoftmetaroce_max_rto_us")
          .is_default)
      << "precondition: explicitly setting even the compiled default must "
         "override the slow-receiver cap";

  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr);
  const auto& txState = flow->getTxState();
  ASSERT_GT(
      (txState.rtt.estRttNs + 4 * txState.rtt.mdevRttNs) / kNsPerUs, kMaxRtoUs)
      << "precondition: the initial estimate must exceed the explicit cap so "
         "the test exercises RTO limiting without backoff";

  EXPECT_EQ(flow->computeRtoIntervalUs(), kMaxRtoUs)
      << "an explicit maximum must bound retransmission delays even in "
         "slow-receiver mode; substituting the 2s cap makes operator "
         "configuration ineffective";
}

TEST_F(RttEstimatorTest, InitialRttFlagsRejectValuesThatOverflowNanoseconds) {
  constexpr uint32_t kMaxUs = std::numeric_limits<uint32_t>::max() / kNsPerUs;

  for (const auto* flag :
       {"libsoftmetaroce_initial_est_rtt_us",
        "libsoftmetaroce_initial_mdev_rtt_us"}) {
    EXPECT_EQ(
        gflags::SetCommandLineOption(flag, std::to_string(kMaxUs + 1).c_str()),
        "")
        << flag
        << " must reject a value whose nanosecond conversion wraps; accepting "
           "it would silently seed the estimator with a tiny rtt";
    EXPECT_NE(
        gflags::SetCommandLineOption(flag, std::to_string(kMaxUs).c_str()), "")
        << flag << " must still accept the largest value that converts cleanly";
  }
}

TEST_F(RttEstimatorTest, RhoFlagRejectsAValueThatOverflowsNanoseconds) {
  constexpr uint32_t kMaxUs = std::numeric_limits<uint32_t>::max() / kNsPerUs;

  EXPECT_EQ(
      gflags::SetCommandLineOption(
          "libsoftmetaroce_rto_rho_us", std::to_string(kMaxUs + 1).c_str()),
      "")
      << "rho is held in nanoseconds in 32 bits; accepting a larger value "
         "would wrap it to a short offset";
  EXPECT_NE(
      gflags::SetCommandLineOption(
          "libsoftmetaroce_rto_rho_us", std::to_string(kMaxUs).c_str()),
      "")
      << "the largest rho that converts cleanly must still be accepted";
}

TEST_F(RttEstimatorTest, QpEstimatorTakesItsInitialValueFromTheFlag) {
  constexpr uint32_t kInitialEstRttUs = 7'000;
  FLAGS_libsoftmetaroce_initial_est_rtt_us = kInitialEstRttUs;

  auto& qp = makeQp();

  EXPECT_EQ(qp.getEstQpRttNs(), kInitialEstRttUs * kNsPerUs)
      << "the qp estimate drives low-delay flow balancing, so it has to start "
         "from the same assumption the flows do, not a separate constant";
}

TEST_F(RttEstimatorTest, QpEstimatorAdoptsItsFirstSample) {
  auto& qp = makeQp();

  qp.updateQpRtt(kRttNs);

  EXPECT_EQ(qp.getEstQpRttNs(), kRttNs)
      << "the qp estimate had the same cold-start defect as the flow estimate; "
         "filtering its first sample leaves flow balancing ranking real delays "
         "against an assumed one";
}

TEST_F(RttEstimatorTest, QpEstimatorFiltersLaterSamples) {
  auto& qp = makeQp();
  qp.updateQpRtt(kRttNs);

  qp.updateQpRtt(2 * kRttNs);

  EXPECT_GT(qp.getEstQpRttNs(), kRttNs)
      << "a second, larger sample must still move the qp estimate upward";
  EXPECT_LT(qp.getEstQpRttNs(), 2 * kRttNs)
      << "only the first qp sample is adopted outright; letting every sample "
         "replace the estimate would make flow balancing track the last ack";
}

TEST_F(RttEstimatorTest, LinearRtoRetriesHoldBaseRtoBeforeExponentialBackoff) {
  FLAGS_libsoftmetaroce_linear_rto_retries = 2;
  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr);

  constexpr uint32_t kShortRttNs = 10'000'000;
  flow->updateRtt(kSentAtNs, kSentAtNs + kShortRttNs);
  const uint32_t baseRtoUs = 3 * kShortRttNs / kNsPerUs;
  ASSERT_EQ(flow->computeRtoIntervalUs(), baseRtoUs)
      << "precondition: base RTO starts at 3x the sampled RTT";

  sendOneUnackedFrame(*flow);

  fireTimeoutAndDrainRetx(*flow);
  EXPECT_EQ(flow->computeRtoIntervalUs(), baseRtoUs)
      << "the first timeout must stay at the linear base RTO while within "
         "libsoftmetaroce_linear_rto_retries";

  fireTimeoutAndDrainRetx(*flow);
  EXPECT_EQ(flow->computeRtoIntervalUs(), baseRtoUs)
      << "the second timeout must still stay at the linear base RTO";

  fireTimeoutAndDrainRetx(*flow);
  EXPECT_EQ(flow->computeRtoIntervalUs(), 2 * baseRtoUs)
      << "the first timeout past the linear retry count must double the base "
         "RTO";

  fireTimeoutAndDrainRetx(*flow);
  EXPECT_EQ(flow->computeRtoIntervalUs(), 4 * baseRtoUs)
      << "each subsequent timeout past the linear retry count must keep "
         "doubling the RTO";
}

TEST_F(RttEstimatorTest, ZeroLinearRtoRetriesBacksOffFromFirstTimeout) {
  FLAGS_libsoftmetaroce_linear_rto_retries = 0;
  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr);

  constexpr uint32_t kShortRttNs = 10'000'000;
  flow->updateRtt(kSentAtNs, kSentAtNs + kShortRttNs);
  const uint32_t baseRtoUs = 3 * kShortRttNs / kNsPerUs;
  sendOneUnackedFrame(*flow);

  fireTimeoutAndDrainRetx(*flow);
  EXPECT_EQ(flow->computeRtoIntervalUs(), 2 * baseRtoUs)
      << "setting libsoftmetaroce_linear_rto_retries to zero must back off on "
         "the first timeout";

  fireTimeoutAndDrainRetx(*flow);
  EXPECT_EQ(flow->computeRtoIntervalUs(), 4 * baseRtoUs)
      << "setting libsoftmetaroce_linear_rto_retries to zero must continue "
         "doubling on subsequent timeouts";
}

TEST_F(RttEstimatorTest, QpEstimatorTracksMeanDeviationAndLatestSample) {
  auto& qp = makeQp();

  qp.updateQpRtt(kRttNs);
  const auto afterFirst = qp.getQpRttEstimate();
  EXPECT_EQ(afterFirst.mdevRttNs, kRttNs / 2)
      << "seeding QP mean deviation at half the first sample places an "
         "unsampled flow's initial RTO at 3x the measured RTT instead of "
         "leaving the cold-start prior in place";
  EXPECT_EQ(afterFirst.latestRttSampleNs, kRttNs)
      << "baseRtoNs floors RTO at the latest sample, so an unsampled flow "
         "needs the QP's latest RTT recorded from the first ACK";

  qp.updateQpRtt(2 * kRttNs);
  const auto afterSecond = qp.getQpRttEstimate();
  EXPECT_GT(afterSecond.mdevRttNs, afterFirst.mdevRttNs)
      << "filtering variation into QP mean deviation widens the fallback RTO "
         "when round-trip latency varies across flows";
  EXPECT_EQ(afterSecond.latestRttSampleNs, 2 * kRttNs)
      << "updating the latest sample on each ACK lets an unsampled flow floor "
         "its RTO at a latency spike before the smoothed average catches up";
}

TEST_F(RttEstimatorTest, UnsampledFlowInheritsQpRttEstimateForRto) {
  FLAGS_libsoftmetaroce_min_rto_us = 1;
  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr);

  qp_->updateQpRtt(kRttNs);

  EXPECT_EQ(flow->computeRtoIntervalUs(), 3 * kRttNs / kNsPerUs)
      << "an unsampled flow must inherit the QP's converged RTT and mdev "
         "rather than retaining the cold-start prior";
}

TEST_F(RttEstimatorTest, UnsampledFlowRtoRespectsLatestQpRttSpike) {
  FLAGS_libsoftmetaroce_min_rto_us = 1;
  constexpr uint32_t kBaselineRttNs = 10'000'000;
  constexpr uint32_t kJumpRttNs = 80'000'000;
  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr);

  qp_->updateQpRtt(kBaselineRttNs);
  qp_->updateQpRtt(kJumpRttNs);

  const auto qpRtt = qp_->getQpRttEstimate();
  ASSERT_LT(
      uint64_t{qpRtt.estRttNs} + 4 * uint64_t{qpRtt.mdevRttNs}, kJumpRttNs)
      << "precondition: the filtered QP estimate trails the jump so the "
         "latest-sample floor decides the RTO";
  EXPECT_EQ(flow->computeRtoIntervalUs(), kJumpRttNs / kNsPerUs)
      << "an unsampled flow must inherit the QP's latest-sample floor so a "
         "sudden fabric latency spike widens its RTO immediately";
}

TEST_F(RttEstimatorTest, FlowUsesOwnRttEstimateOnceSampled) {
  FLAGS_libsoftmetaroce_min_rto_us = 1;
  constexpr uint32_t kFlowRttNs = 20'000'000;
  auto* flow = makeFlow();
  ASSERT_NE(flow, nullptr);

  qp_->updateQpRtt(kRttNs);
  flow->updateRtt(kSentAtNs, kSentAtNs + kFlowRttNs);

  EXPECT_EQ(flow->computeRtoIntervalUs(), 3 * kFlowRttNs / kNsPerUs)
      << "once a flow measures its own RTT, its RTO must reflect its own path "
         "rather than the QP-wide estimate";
}

} // namespace libsoftmetaroce
