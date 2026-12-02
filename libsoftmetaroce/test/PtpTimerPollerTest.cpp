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

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

#include <folly/Function.h>
#include <folly/ScopeGuard.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/HHWheelTimer.h>
#include <folly/io/async/Request.h>
#include <folly/synchronization/Baton.h>

#include "libsoftmetaroce/ClockSource.h"
#include "libsoftmetaroce/PtpTimerPoller.h"

namespace libsoftmetaroce {

class PtpTimerPollerTestPeer {
 public:
  static void guardedFire(
      PtpTimerPoller& poller,
      PtpTimerPoller::Callback* callback,
      uint64_t scheduleId) {
    PtpTimerPoller::guardedFire(poller.dispatchState_, callback, scheduleId);
  }

  static uint64_t liveScheduleId(
      PtpTimerPoller& poller,
      PtpTimerPoller::Callback* callback) {
    auto state = poller.dispatchState_->state.lock();
    auto it = state->scheduled.find(callback);
    return it == state->scheduled.end() ? 0 : it->second.scheduleId;
  }

  static bool waitUntilPosted(
      PtpTimerPoller& poller,
      PtpTimerPoller::Callback* callback,
      std::chrono::seconds timeout) {
    auto state = poller.dispatchState_->state.lock();
    return poller.dispatchState_->dispatchPosted.wait_for(
        state.as_lock(), timeout, [&state, callback] {
          auto it = state->scheduled.find(callback);
          return it == state->scheduled.end() || it->second.posted;
        });
  }

  static bool waitUntilClosing(
      PtpTimerPoller& poller,
      uint64_t handleId,
      std::chrono::seconds timeout) {
    auto state = poller.dispatchState_->state.lock();
    return poller.dispatchState_->callbacksComplete.wait_for(
        state.as_lock(), timeout, [&state, handleId] {
          auto it = state->handles.find(handleId);
          return it == state->handles.end() || it->second.closing;
        });
  }

  static bool waitUntilUnscheduled(
      PtpTimerPoller& poller,
      PtpTimerPoller::Callback* callback,
      std::chrono::seconds timeout) {
    auto state = poller.dispatchState_->state.lock();
    return poller.dispatchState_->callbacksComplete.wait_for(
        state.as_lock(), timeout, [&state, callback] {
          return !state->scheduled.contains(callback);
        });
  }

  static bool isExecuting(
      PtpTimerPoller& poller,
      PtpTimerPoller::Callback* callback) {
    return poller.dispatchState_->state.lock()->executingCallbacks.contains(
        callback);
  }

  static size_t activeHandleCount(PtpTimerPoller& poller) {
    return poller.dispatchState_->state.lock()->handles.size();
  }

  static size_t handleBucketCount(PtpTimerPoller& poller) {
    return poller.dispatchState_->state.lock()->handles.bucket_count();
  }

  static bool isExecutingThrough(PtpTimerPoller& poller, uint64_t handleId) {
    return PtpTimerPoller::executingDispatchState_ ==
        poller.dispatchState_.get() &&
        PtpTimerPoller::executingHandleId_ == handleId;
  }
};

namespace {

class ControllableClock : public ClockSource {
 public:
  time_point now() override {
    return time_point(duration(nowNs_.load()));
  }
  void setNs(int64_t ns) {
    nowNs_.store(ns);
  }

 private:
  std::atomic<int64_t> nowNs_{0};
};

// Throws from now() until recover() supplies a reading.
class RecoverableClock : public ClockSource {
 public:
  time_point now() override {
    if (!recovered_.load()) {
      if (!failedOnce_.exchange(true)) {
        firstFailure_.post();
      }
      throw std::runtime_error("injected clock failure");
    }
    return time_point(duration(nowNs_.load()));
  }
  void recover(int64_t ns) {
    nowNs_.store(ns);
    recovered_.store(true);
  }
  bool waitForFailure(std::chrono::seconds timeout) {
    return firstFailure_.try_wait_for(timeout);
  }

 private:
  std::atomic<bool> recovered_{false};
  std::atomic<bool> failedOnce_{false};
  std::atomic<int64_t> nowNs_{0};
  folly::Baton<> firstFailure_;
};

ClockSource::time_point tp(int64_t ns) {
  return ClockSource::time_point(ClockSource::duration(ns));
}

struct TestCallback : folly::HHWheelTimerHighRes::Callback {
  explicit TestCallback(
      folly::Function<void()> onTimeout,
      folly::Function<void()> onCanceled = [] {})
      : onTimeout_(std::move(onTimeout)), onCanceled_(std::move(onCanceled)) {}

  void timeoutExpired() noexcept override {
    onTimeout_();
  }
  void callbackCanceled() noexcept override {
    onCanceled_();
    ++canceled;
  }

  folly::Function<void()> onTimeout_;
  folly::Function<void()> onCanceled_;
  std::atomic<int> canceled{0};
};

constexpr auto kWaitTimeout = std::chrono::seconds(5);
const folly::RequestToken kContextToken("ptp-timer-test");

} // namespace

class PtpTimerPollerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    loopThread_ = std::thread([this] { eventBase_.loopForever(); });
    auto clock = std::make_unique<ControllableClock>();
    clock_ = clock.get();
    poller_ = std::make_unique<PtpTimerPoller>(std::move(clock));
    handle_ = poller_->registerHandle(eventBase_);
  }

  void TearDown() override {
    if (handle_ != 0) {
      poller_->closeHandleAndWait(handle_);
    }
    poller_.reset();
    eventBase_.terminateLoopSoon();
    loopThread_.join();
  }

  void closeHandle() {
    poller_->closeHandleAndWait(handle_);
    handle_ = 0;
  }

  folly::EventBase eventBase_;
  std::thread loopThread_;
  ControllableClock* clock_{nullptr};
  std::unique_ptr<PtpTimerPoller> poller_;
  uint64_t handle_{0};
};

TEST_F(PtpTimerPollerTest, FiresInDeadlineOrder) {
  std::mutex mutex;
  std::vector<int> fired;
  std::atomic<int> count{0};
  folly::Baton<> bothDone;
  auto record = [&](int which) {
    {
      std::lock_guard<std::mutex> lock(mutex);
      fired.push_back(which);
    }
    if (++count == 2) {
      bothDone.post();
    }
  };
  TestCallback late([&] { record(1); });
  TestCallback early([&] { record(2); });

  poller_->schedule(late, tp(200), handle_);
  poller_->schedule(early, tp(100), handle_);
  clock_->setNs(300);

  ASSERT_TRUE(bothDone.try_wait_for(kWaitTimeout))
      << "both timers should fire once their deadlines pass";
  std::lock_guard<std::mutex> lock(mutex);
  EXPECT_EQ(fired, (std::vector<int>{2, 1}))
      << "the earlier deadline should dispatch first";
}

TEST_F(PtpTimerPollerTest, CancelIsSilentAndIdempotent) {
  std::atomic<bool> fired{false};
  folly::Baton<> markerDone;
  TestCallback canceled([&] { fired = true; });
  TestCallback neverScheduled([] {});
  TestCallback marker([&] { markerDone.post(); });

  poller_->schedule(canceled, tp(100), handle_);
  poller_->schedule(marker, tp(200), handle_);
  poller_->cancel(neverScheduled);
  poller_->cancel(canceled);
  poller_->cancel(canceled);
  clock_->setNs(300);

  ASSERT_TRUE(markerDone.try_wait_for(kWaitTimeout))
      << "the later marker should establish that the canceled deadline passed";
  EXPECT_FALSE(fired) << "an individually canceled callback must not fire";
  EXPECT_EQ(canceled.canceled.load(), 0)
      << "individual cancellation must not call callbackCanceled";
}

TEST_F(PtpTimerPollerTest, RescheduleReplacesEarlierGeneration) {
  std::atomic<int> fireCount{0};
  folly::Baton<> done;
  TestCallback callback([&] {
    ++fireCount;
    done.post();
  });

  poller_->schedule(callback, tp(1'000'000), handle_);
  poller_->schedule(callback, tp(100), handle_);
  clock_->setNs(150);

  ASSERT_TRUE(done.try_wait_for(kWaitTimeout))
      << "the replacement deadline should fire";
  folly::Baton<> markerDone;
  TestCallback marker([&] { markerDone.post(); });
  poller_->schedule(marker, tp(1'500'000), handle_);
  clock_->setNs(2'000'000);
  ASSERT_TRUE(markerDone.try_wait_for(kWaitTimeout))
      << "the marker should pass the superseded deadline";
  EXPECT_EQ(fireCount.load(), 1)
      << "a superseded schedule must not fire a second time";
}

TEST_F(PtpTimerPollerTest, StaleDispatchSkipsIdenticalDeadlineReschedule) {
  std::atomic<int> fireCount{0};
  folly::Baton<> done;
  TestCallback callback([&] {
    ++fireCount;
    done.post();
  });

  poller_->schedule(callback, tp(100), handle_);
  const uint64_t staleId =
      PtpTimerPollerTestPeer::liveScheduleId(*poller_, &callback);
  poller_->cancel(callback);
  poller_->schedule(callback, tp(100), handle_);

  PtpTimerPollerTestPeer::guardedFire(*poller_, &callback, staleId);
  EXPECT_EQ(fireCount.load(), 0)
      << "a stale dispatch must not claim an identical replacement deadline";
  clock_->setNs(150);
  ASSERT_TRUE(done.try_wait_for(kWaitTimeout))
      << "the replacement should survive the stale dispatch";
  EXPECT_EQ(fireCount.load(), 1) << "the replacement should fire exactly once";
}

TEST_F(PtpTimerPollerTest, PausedClockWaitsAndForwardJumpFiresAllDue) {
  std::atomic<int> count{0};
  folly::Baton<> markerDone;
  folly::Baton<> allDone;
  TestCallback first([&] {
    if (++count == 3) {
      allDone.post();
    }
  });
  TestCallback second([&] {
    if (++count == 3) {
      allDone.post();
    }
  });
  TestCallback third([&] {
    if (++count == 3) {
      allDone.post();
    }
  });
  TestCallback marker([&] { markerDone.post(); });

  poller_->schedule(first, tp(1000), handle_);
  poller_->schedule(second, tp(1100), handle_);
  poller_->schedule(third, tp(1200), handle_);
  poller_->schedule(marker, tp(200), handle_);
  clock_->setNs(400);
  ASSERT_TRUE(markerDone.try_wait_for(kWaitTimeout))
      << "the marker below the paused clock should fire";
  EXPECT_EQ(count.load(), 0)
      << "later callbacks must wait while the clock remains below their deadlines";

  clock_->setNs(2000);
  ASSERT_TRUE(allDone.try_wait_for(kWaitTimeout))
      << "a forward jump should fire every callback now due";
  EXPECT_EQ(count.load(), 3)
      << "all callbacks crossed by the forward jump should fire";
}

TEST_F(PtpTimerPollerTest, CloseCancelsEveryPendingCallback) {
  std::atomic<int> fired{0};
  TestCallback first([&] { ++fired; });
  TestCallback second([&] { ++fired; });
  poller_->schedule(first, tp(1000), handle_);
  poller_->schedule(second, tp(2000), handle_);

  const size_t canceledCount = poller_->closeHandleAndWait(handle_);
  handle_ = 0;

  EXPECT_EQ(canceledCount, 2)
      << "close should count every callback that had not begun execution";
  EXPECT_EQ(first.canceled.load(), 1)
      << "close should call callbackCanceled on every pending callback";
  EXPECT_EQ(second.canceled.load(), 1)
      << "close should call callbackCanceled on every pending callback";
  EXPECT_EQ(fired.load(), 0) << "a canceled callback must not also expire";
}

TEST_F(PtpTimerPollerTest, CloseCancelsInCallerContext) {
  std::atomic<int> observed{0};
  TestCallback callback(
      [] {},
      [&] {
        auto* data = dynamic_cast<folly::ImmutableRequestData<int>*>(
            folly::RequestContext::get()->getContextData(kContextToken));
        if (data != nullptr) {
          observed = data->value();
        }
      });
  {
    folly::RequestContextScopeGuard scheduleContext;
    folly::RequestContext::get()->setContextData(
        kContextToken, std::make_unique<folly::ImmutableRequestData<int>>(42));
    poller_->schedule(callback, tp(1000), handle_);
  }

  eventBase_.runInEventBaseThreadAndWait([&] {
    folly::RequestContextScopeGuard cancellationContext;
    folly::RequestContext::get()->setContextData(
        kContextToken, std::make_unique<folly::ImmutableRequestData<int>>(7));
    poller_->closeHandleAndWait(handle_);
  });
  handle_ = 0;

  EXPECT_EQ(callback.canceled.load(), 1)
      << "close should deliver cancellation exactly once";
  EXPECT_EQ(observed.load(), 7)
      << "callbackCanceled should use its caller context, not schedule context";
}

TEST_F(PtpTimerPollerTest, CancelWaitsForExecutingCallback) {
  folly::Baton<> started;
  folly::Baton<> release;
  folly::Baton<> completed;
  std::atomic<int> invocations{0};
  TestCallback* callbackPtr = nullptr;
  TestCallback callback([&] {
    ++invocations;
    poller_->schedule(*callbackPtr, tp(1000), handle_);
    started.post();
    release.wait();
    completed.post();
  });
  callbackPtr = &callback;
  poller_->schedule(callback, tp(100), handle_);
  clock_->setNs(200);
  ASSERT_TRUE(started.try_wait_for(kWaitTimeout))
      << "precondition: the callback reschedules before blocking";

  std::atomic<bool> cancelReturned{false};
  std::thread canceler([&] {
    poller_->cancel(callback);
    cancelReturned = true;
  });
  ASSERT_TRUE(
      PtpTimerPollerTestPeer::waitUntilUnscheduled(
          *poller_, &callback, kWaitTimeout))
      << "cancel should remove the self-rescheduled pending generation";
  EXPECT_TRUE(PtpTimerPollerTestPeer::isExecuting(*poller_, &callback))
      << "precondition: cancel removes the replacement while the callback runs";
  EXPECT_FALSE(cancelReturned)
      << "cancel must wait while the callback is still executing";

  release.post();
  canceler.join();

  EXPECT_TRUE(completed.ready())
      << "cancel must not return before an executing callback completes";
  EXPECT_EQ(callback.canceled.load(), 0)
      << "quiescing individual cancellation must remain silent";
  clock_->setNs(2000);
  eventBase_.runInEventBaseThreadAndWait([] {});
  EXPECT_TRUE(cancelReturned)
      << "cancel should return after the executing invocation completes";
  EXPECT_EQ(invocations.load(), 1)
      << "cancel should remove the generation scheduled by the executing callback";
}

TEST_F(PtpTimerPollerTest, CloseWaitsForExecutingCallback) {
  folly::Baton<> started;
  folly::Baton<> release;
  TestCallback callback([&] {
    started.post();
    release.wait();
  });
  poller_->schedule(callback, tp(100), handle_);
  clock_->setNs(200);
  ASSERT_TRUE(started.try_wait_for(kWaitTimeout))
      << "precondition: the callback begins before close";

  std::atomic<bool> closeReturned{false};
  std::thread closer([&] {
    poller_->closeHandleAndWait(handle_);
    closeReturned = true;
  });
  ASSERT_TRUE(
      PtpTimerPollerTestPeer::waitUntilClosing(*poller_, handle_, kWaitTimeout))
      << "precondition: close begins while the callback blocks";
  EXPECT_FALSE(closeReturned)
      << "close must wait while the handle has an executing callback";

  release.post();
  closer.join();
  handle_ = 0;
  EXPECT_TRUE(closeReturned)
      << "close should return after the executing callback completes";
  EXPECT_EQ(callback.canceled.load(), 0)
      << "close should not cancel a callback that already began execution";
}

TEST_F(PtpTimerPollerTest, CloseCancelsRearmFromExecutingCallback) {
  folly::Baton<> started;
  folly::Baton<> allowRearm;
  folly::Baton<> rearmed;
  folly::Baton<> release;
  std::atomic<int> invocations{0};
  TestCallback* callbackPtr = nullptr;
  TestCallback callback([&] {
    ++invocations;
    started.post();
    allowRearm.wait();
    poller_->schedule(*callbackPtr, tp(1000), handle_);
    rearmed.post();
    release.wait();
  });
  callbackPtr = &callback;
  poller_->schedule(callback, tp(100), handle_);
  clock_->setNs(200);
  ASSERT_TRUE(started.try_wait_for(kWaitTimeout))
      << "precondition: the callback begins before close";

  std::atomic<bool> closeReturned{false};
  std::thread closer([&] {
    poller_->closeHandleAndWait(handle_);
    closeReturned = true;
  });
  ASSERT_TRUE(
      PtpTimerPollerTestPeer::waitUntilClosing(*poller_, handle_, kWaitTimeout))
      << "precondition: close begins before the callback re-arms";

  allowRearm.post();
  ASSERT_TRUE(rearmed.try_wait_for(kWaitTimeout))
      << "an executing callback should re-arm while close waits";
  EXPECT_FALSE(closeReturned)
      << "close must wait for the callback after it re-arms";

  release.post();
  closer.join();
  handle_ = 0;

  EXPECT_TRUE(closeReturned)
      << "close should return after the executing callback completes";
  EXPECT_EQ(callback.canceled.load(), 1)
      << "close should cancel the generation re-armed during its wait";
  clock_->setNs(2000);
  eventBase_.runInEventBaseThreadAndWait([] {});
  EXPECT_EQ(invocations.load(), 1)
      << "the generation re-armed during close must not execute";
}

TEST_F(PtpTimerPollerTest, CloseSurvivesConcurrentHandleRegistryRehash) {
  folly::Baton<> started;
  folly::Baton<> release;
  TestCallback callback([&] {
    started.post();
    release.wait();
  });
  poller_->schedule(callback, tp(100), handle_);
  clock_->setNs(200);
  ASSERT_TRUE(started.try_wait_for(kWaitTimeout))
      << "precondition: the callback begins before close";

  std::atomic<bool> closeReturned{false};
  std::thread closer([&] {
    poller_->closeHandleAndWait(handle_);
    closeReturned = true;
  });
  const bool closeStarted =
      PtpTimerPollerTestPeer::waitUntilClosing(*poller_, handle_, kWaitTimeout);

  const size_t initialBucketCount =
      PtpTimerPollerTestPeer::handleBucketCount(*poller_);
  std::vector<uint64_t> newHandles;
  constexpr size_t kMaxHandlesBeforeRehash = 10'000;
  while (closeStarted &&
         PtpTimerPollerTestPeer::handleBucketCount(*poller_) ==
             initialBucketCount &&
         newHandles.size() < kMaxHandlesBeforeRehash) {
    newHandles.push_back(poller_->registerHandle(eventBase_));
  }
  const bool rehashed =
      PtpTimerPollerTestPeer::handleBucketCount(*poller_) != initialBucketCount;

  release.post();
  closer.join();
  handle_ = 0;

  EXPECT_TRUE(closeStarted)
      << "precondition: close waits after marking the original handle closed";
  EXPECT_TRUE(rehashed)
      << "precondition: concurrent registration rehashes the handle registry";
  EXPECT_TRUE(closeReturned)
      << "close should complete after registry rehash and callback completion";
  EXPECT_EQ(
      PtpTimerPollerTestPeer::activeHandleCount(*poller_), newHandles.size())
      << "close must erase only its original handle after registry rehash";

  for (const uint64_t newHandle : newHandles) {
    poller_->closeHandleAndWait(newHandle);
  }
  EXPECT_EQ(PtpTimerPollerTestPeer::activeHandleCount(*poller_), 0)
      << "all concurrently registered handles should remain valid and close cleanly";
}

TEST_F(PtpTimerPollerTest, ClosePreventsQueuedCallbackFromBeginning) {
  folly::EventBase blockedEventBase;
  const uint64_t blockedHandle = poller_->registerHandle(blockedEventBase);
  std::atomic<bool> fired{false};
  TestCallback callback([&] { fired = true; });
  poller_->schedule(callback, tp(100), blockedHandle);
  clock_->setNs(200);
  ASSERT_TRUE(
      PtpTimerPollerTestPeer::waitUntilPosted(
          *poller_, &callback, kWaitTimeout))
      << "precondition: expiry posts the callback before close";

  poller_->closeHandleAndWait(blockedHandle);
  EXPECT_EQ(callback.canceled.load(), 1)
      << "close should cancel a posted callback that has not begun";
  blockedEventBase.loopOnce();
  EXPECT_FALSE(fired) << "a queued callback must not begin after close returns";
}

TEST(PtpTimerPollerLifetimeTest, QueuedDispatchOutlivesPoller) {
  folly::EventBase eventBase;
  auto clock = std::make_unique<ControllableClock>();
  ControllableClock* clockPtr = clock.get();
  auto poller = std::make_unique<PtpTimerPoller>(std::move(clock));
  const uint64_t handle = poller->registerHandle(eventBase);
  std::atomic<bool> fired{false};
  TestCallback callback([&] { fired = true; });
  poller->schedule(callback, tp(100), handle);
  clockPtr->setNs(200);
  ASSERT_TRUE(
      PtpTimerPollerTestPeer::waitUntilPosted(*poller, &callback, kWaitTimeout))
      << "precondition: a dispatch is queued before poller destruction";

  EXPECT_EQ(poller->closeHandleAndWait(handle), 1)
      << "close should cancel the queued callback";
  poller.reset();
  eventBase.loopOnce();

  EXPECT_FALSE(fired)
      << "a queued closure must not dereference or fire through a destroyed poller";
}

TEST_F(PtpTimerPollerTest, SelfRescheduleIsAllowed) {
  std::atomic<int> fireCount{0};
  folly::Baton<> firstDone;
  folly::Baton<> done;
  TestCallback* callbackPtr = nullptr;
  TestCallback callback([&] {
    if (++fireCount == 1) {
      poller_->schedule(*callbackPtr, tp(200), handle_);
      firstDone.post();
    } else {
      done.post();
    }
  });
  callbackPtr = &callback;

  poller_->schedule(callback, tp(100), handle_);
  clock_->setNs(150);
  ASSERT_TRUE(firstDone.try_wait_for(kWaitTimeout))
      << "the first generation should reschedule itself";
  clock_->setNs(250);

  ASSERT_TRUE(done.try_wait_for(kWaitTimeout))
      << "a callback should be able to schedule its next generation";
  EXPECT_EQ(fireCount.load(), 2)
      << "self-rescheduling should produce exactly the requested generations";
}

TEST_F(PtpTimerPollerTest, RestoresScheduleTimeRequestContext) {
  folly::Baton<> done;
  std::atomic<int> observed{0};
  TestCallback callback([&] {
    auto* data = dynamic_cast<folly::ImmutableRequestData<int>*>(
        folly::RequestContext::get()->getContextData(kContextToken));
    if (data != nullptr) {
      observed = data->value();
    }
    done.post();
  });

  {
    folly::RequestContextScopeGuard context;
    folly::RequestContext::get()->setContextData(
        kContextToken, std::make_unique<folly::ImmutableRequestData<int>>(42));
    poller_->schedule(callback, tp(100), handle_);
  }
  clock_->setNs(200);

  ASSERT_TRUE(done.try_wait_for(kWaitTimeout))
      << "the callback should execute with its captured request context";
  EXPECT_EQ(observed.load(), 42)
      << "timeoutExpired should observe the context active at schedule time";
}

TEST_F(PtpTimerPollerTest, RearmOnAnotherHandleWaitsForTheExecutingInvocation) {
  folly::EventBase otherEventBase;
  std::thread otherLoop([&otherEventBase] { otherEventBase.loopForever(); });
  const uint64_t otherHandle = poller_->registerHandle(otherEventBase);
  std::atomic<int> invocations{0};
  std::atomic<bool> firstReturned{false};
  std::atomic<bool> secondSawFirstReturn{false};
  folly::Baton<> firstStarted;
  folly::Baton<> releaseFirst;
  folly::Baton<> secondDone;
  auto stopOtherLoop = folly::makeGuard([&] {
    if (!releaseFirst.ready()) {
      releaseFirst.post();
    }
    poller_->closeHandleAndWait(otherHandle);
    otherEventBase.terminateLoopSoon();
    otherLoop.join();
  });
  TestCallback callback([&] {
    if (++invocations == 1) {
      firstStarted.post();
      releaseFirst.wait();
      firstReturned = true;
      return;
    }
    secondSawFirstReturn = firstReturned.load();
    secondDone.post();
  });

  poller_->schedule(callback, tp(100), handle_);
  clock_->setNs(150);
  ASSERT_TRUE(firstStarted.try_wait_for(kWaitTimeout))
      << "precondition: the first invocation starts on the fixture's event "
         "base";
  ASSERT_TRUE(poller_->schedule(callback, tp(160), otherHandle))
      << "precondition: the other handle accepts the re-arm";
  clock_->setNs(200);
  ASSERT_TRUE(
      PtpTimerPollerTestPeer::waitUntilPosted(
          *poller_, &callback, kWaitTimeout))
      << "precondition: the poll thread posts the re-armed generation";
  // The dispatch posted before this barrier has run on the other event base.
  otherEventBase.runInEventBaseThreadAndWait([] {});
  EXPECT_EQ(invocations.load(), 1)
      << "the re-armed generation should not start while the first invocation "
         "executes on another event base";

  releaseFirst.post();
  ASSERT_TRUE(secondDone.try_wait_for(kWaitTimeout))
      << "the re-armed generation should run once the first invocation returns";
  EXPECT_TRUE(secondSawFirstReturn)
      << "the poller should never run one callback twice at once";
}

TEST_F(PtpTimerPollerTest, CloseWaitsForAPendingCallbackExecutingElsewhere) {
  folly::EventBase otherEventBase;
  std::thread otherLoop([&otherEventBase] { otherEventBase.loopForever(); });
  const uint64_t otherHandle = poller_->registerHandle(otherEventBase);
  folly::Baton<> started;
  folly::Baton<> release;
  std::atomic<bool> returned{false};
  std::atomic<bool> canceledAfterReturn{false};
  auto stopOtherLoop = folly::makeGuard([&] {
    if (!release.ready()) {
      release.post();
    }
    poller_->closeHandleAndWait(otherHandle);
    otherEventBase.terminateLoopSoon();
    otherLoop.join();
  });
  TestCallback* callbackPtr = nullptr;
  TestCallback callback(
      [&] {
        poller_->schedule(*callbackPtr, tp(10'000), handle_);
        started.post();
        release.wait();
        returned = true;
      },
      [&returned, &canceledAfterReturn] {
        canceledAfterReturn = returned.load();
      });
  callbackPtr = &callback;

  poller_->schedule(callback, tp(100), otherHandle);
  clock_->setNs(150);
  ASSERT_TRUE(started.try_wait_for(kWaitTimeout))
      << "precondition: the callback runs for the other handle and re-arms "
         "onto the fixture's";
  std::atomic<size_t> canceledCount{0};
  std::atomic<bool> closeReturned{false};
  std::thread closer([&] {
    canceledCount = poller_->closeHandleAndWait(handle_);
    closeReturned = true;
  });
  ASSERT_TRUE(
      PtpTimerPollerTestPeer::waitUntilClosing(*poller_, handle_, kWaitTimeout))
      << "precondition: close begins while the callback blocks";
  EXPECT_FALSE(closeReturned)
      << "close must wait while a callback pending on the handle executes for "
         "another handle";

  release.post();
  closer.join();
  handle_ = 0;
  EXPECT_EQ(canceledCount.load(), 1)
      << "close should cancel the generation the callback re-armed";
  EXPECT_TRUE(canceledAfterReturn)
      << "callbackCanceled() should run only after the invocation on the "
         "other handle returns, so the two never run at once";
}

TEST_F(PtpTimerPollerTest, CloseOfUnregisteredHandleReturnsZero) {
  const uint64_t closedHandle = poller_->registerHandle(eventBase_);
  ASSERT_EQ(poller_->closeHandleAndWait(closedHandle), 0)
      << "precondition: the first close of a handle without callbacks cancels "
         "none";
  constexpr uint64_t kNeverIssuedHandle = 1'000;

  EXPECT_EQ(poller_->closeHandleAndWait(closedHandle), 0)
      << "a second close of a handle should do nothing rather than abort the "
         "process";
  EXPECT_EQ(poller_->closeHandleAndWait(kNeverIssuedHandle), 0)
      << "closing a handle registerHandle() never issued should do nothing";
  EXPECT_EQ(PtpTimerPollerTestPeer::activeHandleCount(*poller_), 1)
      << "closing an unregistered handle should leave the open handle in place";
}

TEST_F(PtpTimerPollerTest, ScheduleOnClosedHandleIsRejected) {
  const uint64_t closedHandle = poller_->registerHandle(eventBase_);
  ASSERT_EQ(poller_->closeHandleAndWait(closedHandle), 0)
      << "precondition: the handle closes before the schedule it refuses";
  std::atomic<bool> fired{false};
  TestCallback rejected([&fired] { fired = true; });
  folly::Baton<> markerDone;
  TestCallback marker([&markerDone] { markerDone.post(); });

  EXPECT_FALSE(poller_->schedule(rejected, tp(100), closedHandle))
      << "schedule() should return false, which tells the caller that the "
         "handle has closed";
  ASSERT_TRUE(poller_->schedule(marker, tp(200), handle_))
      << "precondition: the open handle accepts the marker";
  clock_->setNs(300);

  EXPECT_TRUE(markerDone.try_wait_for(kWaitTimeout))
      << "the open handle should keep firing after a closed one rejects a "
      << "schedule";
  EXPECT_FALSE(fired) << "a rejected schedule must not fire";
  EXPECT_EQ(rejected.canceled.load(), 0)
      << "a schedule the closed handle refused should never reach "
         "callbackCanceled()";
}

TEST_F(PtpTimerPollerTest, ScheduleOnNeverIssuedHandleIsRejected) {
  constexpr uint64_t kNeverIssuedHandle = 1'000;
  TestCallback rejected([] {});

  EXPECT_FALSE(poller_->schedule(rejected, tp(100), kNeverIssuedHandle))
      << "schedule() should return false for a handle id registerHandle() "
         "never issued, which leaves the poller running for its other handles";
  EXPECT_EQ(rejected.canceled.load(), 0)
      << "a schedule the poller refused should never reach "
         "callbackCanceled()";
}

TEST_F(PtpTimerPollerTest, ClosedHandlesDoNotAccumulate) {
  closeHandle();
  EXPECT_EQ(PtpTimerPollerTestPeer::activeHandleCount(*poller_), 0)
      << "closing the fixture handle should leave the registry empty";

  uint64_t previousHandle = 0;
  for (size_t i = 0; i < 1'000; ++i) {
    const uint64_t handle = poller_->registerHandle(eventBase_);
    EXPECT_GT(handle, previousHandle)
        << "registerHandle should never reuse a closed handle's id";
    previousHandle = handle;
    poller_->closeHandleAndWait(handle);
    ASSERT_EQ(PtpTimerPollerTestPeer::activeHandleCount(*poller_), 0)
        << "closed handles must not retain per-handle registry state";
  }
}

TEST_F(PtpTimerPollerTest, NestedCallbackRestoresOuterExecutionState) {
  const uint64_t innerHandle = poller_->registerHandle(eventBase_);
  bool innerStateSet = false;
  bool outerStateRestored = false;
  TestCallback inner([&] {
    innerStateSet =
        PtpTimerPollerTestPeer::isExecutingThrough(*poller_, innerHandle);
  });
  uint64_t innerScheduleId = 0;
  TestCallback outer([&] {
    PtpTimerPollerTestPeer::guardedFire(*poller_, &inner, innerScheduleId);
    outerStateRestored =
        PtpTimerPollerTestPeer::isExecutingThrough(*poller_, handle_);
  });
  poller_->schedule(inner, tp(200), innerHandle);
  innerScheduleId = PtpTimerPollerTestPeer::liveScheduleId(*poller_, &inner);
  poller_->schedule(outer, tp(100), handle_);
  const uint64_t outerScheduleId =
      PtpTimerPollerTestPeer::liveScheduleId(*poller_, &outer);

  PtpTimerPollerTestPeer::guardedFire(*poller_, &outer, outerScheduleId);

  EXPECT_TRUE(innerStateSet)
      << "the nested callback should observe its own execution state";
  EXPECT_TRUE(outerStateRestored)
      << "the outer callback should recover its execution state after nesting";
  poller_->closeHandleAndWait(innerHandle);
}

TEST(PtpTimerPollerDeathTest, ConcurrentCloseFailsBeforeWaiting) {
  EXPECT_DEATH(
      {
        folly::EventBase eventBase;
        auto clock = std::make_unique<ControllableClock>();
        PtpTimerPoller poller(std::move(clock));
        const uint64_t handle = poller.registerHandle(eventBase);
        folly::Baton<> started;
        folly::Baton<> release;
        TestCallback callback([&] {
          started.post();
          release.wait();
        });
        poller.schedule(callback, tp(100), handle);
        const uint64_t scheduleId =
            PtpTimerPollerTestPeer::liveScheduleId(poller, &callback);
        std::thread executor([&] {
          PtpTimerPollerTestPeer::guardedFire(poller, &callback, scheduleId);
        });
        started.wait();
        std::thread closer([&] { poller.closeHandleAndWait(handle); });
        const bool firstCloseIsWaiting =
            PtpTimerPollerTestPeer::waitUntilClosing(
                poller, handle, kWaitTimeout);
        if (!firstCloseIsWaiting) {
          std::abort();
        }
        poller.closeHandleAndWait(handle);
      },
      "concurrent close of a PTP timer handle is unsupported")
      << "a second close must fail before retaining an in-progress handle state";
}

TEST(PtpTimerPollerDeathTest, CallbackCannotCloseItsOwnHandle) {
  EXPECT_DEATH(
      {
        folly::EventBase eventBase;
        auto clock = std::make_unique<ControllableClock>();
        PtpTimerPoller poller(std::move(clock));
        const uint64_t handle = poller.registerHandle(eventBase);
        TestCallback callback([&] { poller.closeHandleAndWait(handle); });
        poller.schedule(callback, tp(100), handle);
        const uint64_t scheduleId =
            PtpTimerPollerTestPeer::liveScheduleId(poller, &callback);
        PtpTimerPollerTestPeer::guardedFire(poller, &callback, scheduleId);
      },
      "callback cannot close its own handle")
      << "self-close would deadlock waiting for the current callback";
}

TEST(PtpTimerPollerDeathTest, CallbackCannotCancelThroughItsPoller) {
  EXPECT_DEATH(
      {
        folly::EventBase eventBase;
        auto clock = std::make_unique<ControllableClock>();
        PtpTimerPoller poller(std::move(clock));
        const uint64_t handle = poller.registerHandle(eventBase);
        TestCallback target([] {});
        TestCallback executing([&] { poller.cancel(target); });
        poller.schedule(target, tp(200), handle);
        poller.schedule(executing, tp(100), handle);
        const uint64_t scheduleId =
            PtpTimerPollerTestPeer::liveScheduleId(poller, &executing);
        PtpTimerPollerTestPeer::guardedFire(poller, &executing, scheduleId);
      },
      "callback cannot cancel through its own poller")
      << "reciprocal cancellation through the same poller is unsupported";
}

TEST(PtpTimerPollerClockFailureTest, RetriesClockReadAfterFailure) {
  folly::EventBase eventBase;
  std::thread loopThread([&eventBase] { eventBase.loopForever(); });
  auto clock = std::make_unique<RecoverableClock>();
  RecoverableClock* clockPtr = clock.get();
  auto poller = std::make_unique<PtpTimerPoller>(std::move(clock));
  const uint64_t handle = poller->registerHandle(eventBase);
  folly::Baton<> fired;
  TestCallback callback([&fired] { fired.post(); });

  poller->schedule(callback, tp(100), handle);
  EXPECT_TRUE(clockPtr->waitForFailure(kWaitTimeout))
      << "precondition: the poll thread reads the failing clock";
  clockPtr->recover(200);

  EXPECT_TRUE(fired.try_wait_for(kWaitTimeout))
      << "the poll thread should retry a failed clock read and fire the "
      << "callback once the clock recovers";
  EXPECT_EQ(poller->closeHandleAndWait(handle), 0);
  poller.reset();
  eventBase.terminateLoopSoon();
  loopThread.join();
}

} // namespace libsoftmetaroce
