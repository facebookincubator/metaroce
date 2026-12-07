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

#include <folly/Function.h>
#include <folly/executors/ExecutionObserver.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>
#include <libsoftmetaroce/ClockSource.h>
#include <libsoftmetaroce/HighResTimer.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <memory>
#include <thread>
#include <utility>

namespace libsoftmetaroce {

namespace {

class DeferredRearmCancellationTest {
 public:
  struct Result {
    bool invocationFinished;
    bool completionPrecededRelease;
    bool rearmScheduled;
    size_t notificationsBeforeRearm;
  };

  DeferredRearmCancellationTest(HighResTimer& timer, folly::EventBase& evb)
      : timer_(timer), evb_(evb), callback_([this] { finishAndRearm(); }) {}

  Result run() {
    timer_.scheduleTimeout(std::chrono::hours(1), &callback_);
    timer_.cancelCallback(&callback_);
    observer_.invocation = [this] { callback_.timeoutExpired(); };
    folly::Baton<> installed;
    evb_.runInEventBaseThread([this, &installed] {
      evb_.runInLoop([this, &installed] {
        evb_.addExecutionObserver(&observer_);
        installed.post();
      });
    });
    installed.wait();
    bool completionPrecededRelease = false;
    std::thread releaser([this, &completionPrecededRelease] {
      entered_.wait();
      completionPrecededRelease = canceled_.load();
      release_.post();
    });
    const std::array callbacks{std::ref(callback_)};
    // The batch's own notification invokes the callback before consumption, so
    // its submission is already published when the callback defers its rearm.
    timer_.cancelCallbacks(callbacks);
    const bool invocationFinished = finished_.load();
    canceled_ = true;
    releaser.join();
    const bool scheduled = observeScheduledAfterRearm();
    timer_.cancelCallback(&callback_);
    return {
        .invocationFinished = invocationFinished,
        .completionPrecededRelease = completionPrecededRelease,
        .rearmScheduled = scheduled,
        .notificationsBeforeRearm = observer_.notificationsBeforeRearm};
  }

 private:
  struct RearmOrderObserver : folly::ExecutionObserver,
                              folly::EventBase::LoopCallback {
    folly::Function<void()> invocation;
    size_t notificationCount{0};
    size_t notificationsBeforeRearm{0};

    void starting(uintptr_t, CallbackType type) noexcept override {
      if (type == CallbackType::NotificationQueue) {
        ++notificationCount;
      }
      if (type == CallbackType::Event && invocation) {
        auto invokeOnce = std::move(invocation);
        invokeOnce();
      }
    }
    void stopped(uintptr_t, CallbackType) noexcept override {}
    void runLoopCallback() noexcept override {
      notificationsBeforeRearm = notificationCount;
    }
  };

  void finishAndRearm() {
    entered_.post();
    release_.wait();
    evb_.runInLoop(&observer_);
    timer_.scheduleTimeout(std::chrono::hours(1), &callback_);
    finished_ = true;
  }

  bool observeScheduledAfterRearm() {
    folly::Baton<> observed;
    bool scheduled = false;
    evb_.runInEventBaseThread([this, &scheduled, &observed] {
      // A notification can run before deferred rearms; observe behind them.
      evb_.runInLoop([this, &scheduled, &observed] {
        scheduled = callback_.isScheduled();
        evb_.removeExecutionObserver(&observer_);
        observed.post();
      });
    });
    observed.wait();
    return scheduled;
  }

  // Injected dependencies.
  HighResTimer& timer_;
  folly::EventBase& evb_;

  // Test scenario state.
  RearmOrderObserver observer_;
  folly::Baton<> entered_;
  folly::Baton<> release_;
  std::atomic<bool> finished_{false};
  std::atomic<bool> canceled_{false};
  HighResTimer::Callback callback_;
};

} // namespace

TEST(HighResTimerTest, ReportsWheelResolutionWithPtpClock) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(
      {
        setClockSourceFactory(
            [] { return std::make_unique<PTPClockSource>("/dev/null"); });
        const auto resolutionNs = HighResTimer{}.minResolutionNs();
        const auto tickNs = std::chrono::nanoseconds(
            std::chrono::microseconds(
                folly::HHWheelTimerHighRes::DEFAULT_TICK_INTERVAL));
        if (resolutionNs != static_cast<uint64_t>(tickNs.count())) {
          std::fprintf(
              stderr,
              "reported %llu ns\n",
              static_cast<unsigned long long>(resolutionNs));
          std::_Exit(EXIT_FAILURE);
        }
        std::_Exit(EXIT_SUCCESS);
      },
      ::testing::ExitedWithCode(EXIT_SUCCESS),
      "")
      << "a PTP clock changes how the wheel is armed, but the wheel still "
         "sets callback granularity";
}

TEST(HighResTimerTest, CancelAllDoesNotExecuteValueCallbacks) {
  std::atomic<bool> executed{false};
  {
    HighResTimer timer;
    timer.scheduleTimeout(
        std::chrono::microseconds(10'000'000),
        HighResTimer::Callback([&] { executed = true; }));
  }
  EXPECT_FALSE(executed)
      << "Value callback should not execute during cancelAll";
}

TEST(HighResTimerTest, CancelAllDoesNotExecutePointerCallbacks) {
  std::atomic<bool> executed{false};
  HighResTimer::Callback cb([&] { executed = true; });
  {
    HighResTimer timer;
    timer.scheduleTimeout(std::chrono::microseconds(10'000'000), &cb);
  }
  EXPECT_FALSE(executed)
      << "Pointer callback should not execute during cancelAll";
}

TEST(HighResTimerTest, AQueuedArmingReadsAsScheduled) {
  HighResTimer timer;
  HighResTimer::Callback cb([] {});
  timer.scheduleTimeout(std::chrono::hours(1), &cb);
  EXPECT_TRUE(timer.isScheduled(&cb))
      << "a caller must be able to read the timeout it just asked for as "
         "armed, without waiting on the timer thread itself";
  timer.cancelCallback(&cb);
  EXPECT_FALSE(timer.isScheduled(&cb))
      << "and must read it as disarmed once cancelled, or the read above "
         "proves nothing beyond returning true";
}

TEST(HighResTimerTest, BatchCancellationDisarmsArmedCallbacks) {
  std::atomic<size_t> executed{0};
  std::array callbacks{
      HighResTimer::Callback([&] { ++executed; }),
      HighResTimer::Callback([&] { ++executed; }),
      HighResTimer::Callback([&] { ++executed; })};
  const std::array refs{
      std::ref(callbacks[0]), std::ref(callbacks[1]), std::ref(callbacks[2])};
  {
    HighResTimer timer;
    for (HighResTimer::Callback& callback : refs) {
      timer.scheduleTimeout(std::chrono::hours(1), &callback);
    }
    timer.cancelCallbacks(refs);
    for (HighResTimer::Callback& callback : refs) {
      EXPECT_FALSE(timer.isScheduled(&callback))
          << "batch cleanup must leave every callback safe to destroy";
    }
  }
  EXPECT_EQ(executed.load(), 0)
      << "cancellation must not execute a user callback";
}

TEST(HighResTimerTest, BatchCancellationAcceptsMixedCallbackStates) {
  folly::Baton<> expired;
  HighResTimer::Callback expiredCallback([&] { expired.post(); });
  std::atomic<bool> executed{false};
  HighResTimer::Callback armed([&] { executed = true; });
  HighResTimer::Callback neverScheduled([&] { executed = true; });
  {
    HighResTimer timer;
    timer.scheduleTimeout(std::chrono::microseconds(0), &expiredCallback);
    expired.wait();
    timer.scheduleTimeout(std::chrono::hours(1), &armed);
    const std::array callbacks{
        std::ref(expiredCallback), std::ref(armed), std::ref(neverScheduled)};
    timer.cancelCallbacks(callbacks);
    for (HighResTimer::Callback& callback : callbacks) {
      EXPECT_FALSE(timer.isScheduled(&callback))
          << "expired and never-scheduled entries must not prevent batch "
             "cleanup";
    }
  }
  EXPECT_FALSE(executed.load())
      << "canceling a mixed batch must not invoke an armed or unused callback";
}

TEST(HighResTimerTest, BatchCancellationAcceptsUnusedCallbacks) {
  HighResTimer timer;
  HighResTimer::Callback callback([] {});
  const std::array callbacks{std::ref(callback)};
  timer.cancelCallbacks(callbacks);
  EXPECT_FALSE(timer.isScheduled(&callback))
      << "an unused callback must remain safe to destroy after batch cleanup";
}

TEST(HighResTimerTest, BatchCancellationWaitsForRunningInvocation) {
  HighResTimer timer;
  folly::Baton<> entered;
  folly::Baton<> release;
  std::atomic<bool> finished{false};
  HighResTimer::Callback callback([&] {
    entered.post();
    release.wait();
    finished = true;
  });
  timer.scheduleTimeout(std::chrono::microseconds(0), &callback);
  entered.wait();
  const std::array callbacks{std::ref(callback)};
  std::thread canceler([&] {
    timer.cancelCallbacks(callbacks);
    EXPECT_TRUE(finished.load())
        << "batch completion must wait for an executing callback to return";
  });
  release.post();
  canceler.join();
  EXPECT_FALSE(timer.isScheduled(&callback))
      << "an expired callback must be safe to destroy when batch cleanup returns";
}

TEST(HighResTimerTest, BatchCancellationWaitsForDeferredRearm) {
  HighResTimer timer;
  DeferredRearmCancellationTest test(timer, timer.evb_);
  const auto result = test.run();
  EXPECT_FALSE(result.completionPrecededRelease)
      << "batch completion must wait for the paused invocation";
  EXPECT_TRUE(result.invocationFinished)
      << "batch completion must include the invocation's final rearm request";
  ASSERT_GE(result.notificationsBeforeRearm, 1u)
      << "precondition: the batch submission must execute before the deferred rearm";
  EXPECT_FALSE(result.rearmScheduled)
      << "batch cleanup must cancel a rearm deferred by an executing invocation";
}

} // namespace libsoftmetaroce
