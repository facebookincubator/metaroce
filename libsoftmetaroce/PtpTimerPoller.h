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

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <thread>
#include <vector>

#include <folly/CppAttributes.h>
#include <folly/Synchronized.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/HHWheelTimer.h>
#include <folly/io/async/Request.h>

#include <libsoftmetaroce/ClockSource.h>

namespace libsoftmetaroce {

// A min-heap timer poller for dynamic clocks. One poll thread detects expiry
// against the injected ClockSource and dispatches callbacks to the EventBase
// registered for each handle. While a timer is pending, the poll thread reads
// the clock continuously, since a dynamic clock can run at a rate far from the
// steady clock's, as an emulated clock does.
//
// Cancellation follows HHWheelTimer, with two differences. The poller does not
// mark a callback scheduled: Callback::isScheduled() stays false, and neither
// Callback::cancelTimeout() nor the callback's destructor removes a schedule
// the poller holds, so the owner cancels a scheduled callback through the
// poller before destroying it. And because cancel() and closeHandleAndWait()
// may be called from any thread, each waits for an invocation already
// executing on the handle's EventBase.
//
// Teardown: the owner closes every handle with closeHandleAndWait() before it
// destroys that handle's EventBase or the poller; the two may then be
// destroyed in either order. The poller cannot withdraw a dispatch already
// queued on an EventBase. That dispatch holds only state shared with the
// poller, finds its schedule removed by the close, and returns without running
// the callback, even after the poller is destroyed.
class PtpTimerPoller {
 public:
  using Callback = folly::HHWheelTimerHighRes::Callback;

  explicit PtpTimerPoller(std::unique_ptr<ClockSource> clock);
  ~PtpTimerPoller();

  PtpTimerPoller(const PtpTimerPoller&) = delete;
  PtpTimerPoller& operator=(const PtpTimerPoller&) = delete;
  PtpTimerPoller(PtpTimerPoller&&) = delete;
  PtpTimerPoller& operator=(PtpTimerPoller&&) = delete;

  uint64_t registerHandle(folly::EventBase& eventBase);

  // Closes the handle. Waits for the handle's executing callbacks, then calls
  // callbackCanceled() on the calling thread for every callback that had not
  // started, as HHWheelTimer::cancelAll() does, and returns their count. That
  // count includes a callback that re-armed itself during the wait. Once the
  // close returns, no timeoutExpired() on the handle can begin. Closing a
  // handle that is not registered, because it already closed or was never
  // issued, returns zero. A handle is not closed from one of its own callbacks,
  // nor by two threads at once. Callbacks on two handles must not close each
  // other's handles, since each close would wait for the other callback to
  // return. A callback the close cancels receives callbackCanceled() before
  // the close returns, even after a concurrent cancel() of it returns, so its
  // owner keeps it alive until the close returns.
  size_t closeHandleAndWait(uint64_t handleId);

  // Schedules or reschedules a callback on its handle's EventBase. A closing
  // handle accepts the schedule, and the close then cancels the callback. A
  // handle that is not registered, because it closed or was never issued,
  // refuses the schedule, and schedule() returns false.
  bool schedule(
      Callback& callback,
      ClockSource::time_point deadline,
      uint64_t handleId);

  // Cancels a pending callback without calling callbackCanceled(), as
  // HHWheelTimer::Callback::cancelTimeout() does, and waits for an invocation
  // that is executing. A callback this poller dispatched cannot call cancel(),
  // whose wait could then deadlock.
  void cancel(Callback& callback);

 private:
  struct HeapEntry {
    ClockSource::time_point deadline;
    Callback* callback{};
    uint64_t scheduleId{};
  };
  struct EarliestDeadlineFirst {
    bool operator()(const HeapEntry& a, const HeapEntry& b) const {
      if (a.deadline != b.deadline) {
        return a.deadline > b.deadline;
      }
      return a.scheduleId > b.scheduleId;
    }
  };
  using Heap = std::
      priority_queue<HeapEntry, std::vector<HeapEntry>, EarliestDeadlineFirst>;
  struct ScheduledTimer {
    ClockSource::time_point deadline;
    uint64_t scheduleId;
    uint64_t handleId;
    std::shared_ptr<folly::RequestContext> requestContext;
    bool posted{false};
    // Set when its dispatch found the callback executing. The end of that
    // invocation posts the dispatch again.
    bool deferred{false};
  };
  struct HandleState {
    std::reference_wrapper<folly::EventBase> eventBase;
    folly::F14FastSet<Callback*> callbacks;
    folly::F14FastSet<Callback*> executingCallbacks;
    bool closing{false};
  };

  struct State {
    Heap heap;
    folly::F14FastMap<Callback*, ScheduledTimer> scheduled;
    folly::F14FastSet<Callback*> executingCallbacks;
    folly::F14NodeMap<uint64_t, HandleState> handles;
    uint64_t nextHandleId{1};
    uint64_t nextScheduleId{1};
  };
  using LockedState = folly::Synchronized<State, std::mutex>::LockedPtr;
  struct DispatchState {
    folly::Synchronized<State, std::mutex> state;
    std::condition_variable callbacksComplete;
    std::condition_variable dispatchPosted;
  };

  void pollLoop();
  // Returns the clock reading at which `deadline` had passed or the heap had
  // changed since `generation` was read, or no reading once a read fails.
  std::optional<ClockSource::time_point> waitUntilDue(
      ClockSource::time_point deadline,
      uint64_t generation);
  void sleepUntilHeapChanges(
      uint64_t generation,
      std::chrono::nanoseconds timeoutNs);
  // Logs a failed read at a bounded rate and returns no reading.
  std::optional<ClockSource::time_point> tryReadClock() const noexcept;
  static void guardedFire(
      std::shared_ptr<DispatchState> dispatchState,
      Callback* callback,
      uint64_t scheduleId);
  static void postDeferredDispatch(
      const std::shared_ptr<DispatchState>& dispatchState,
      State& state,
      Callback* callback);
  static void unschedule(State& state, Callback* callback);
  static ScheduledTimer* FOLLY_NULLABLE
  liveTimer(State& state, const HeapEntry& entry);
  static void popStaleTops(State& state);
  // Advances generation_ while the caller's lock is still held, then releases
  // that lock and notifies the poll thread.
  void wakePollLoop(LockedState state);

  // Injected dependencies.
  const std::unique_ptr<ClockSource> clock_;

  // Runtime state.
  std::shared_ptr<DispatchState> dispatchState_;
  std::condition_variable pollCv_;
  // Advanced under the state lock on every heap change. A sleeping poll thread
  // reads it under that lock; a spinning one reads it without.
  std::atomic<uint64_t> generation_{0};
  std::atomic<bool> running_{true};

  // Declared last: the thread starts during construction and reads every
  // member above.
  std::thread pollThread_;

  static thread_local DispatchState* executingDispatchState_;
  static thread_local uint64_t executingHandleId_;
  static thread_local Callback* executingCallback_;

  friend class PtpTimerPollerTestPeer;
};

} // namespace libsoftmetaroce
