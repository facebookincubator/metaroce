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

#include "libsoftmetaroce/PtpTimerPoller.h"

#include <algorithm>
#include <chrono>
#include <exception>
#include <limits>
#include <thread>
#include <utility>

#include <folly/ScopeGuard.h>
#include <folly/io/async/Request.h>
#include <folly/system/ThreadName.h>

#include <glog/logging.h>

namespace libsoftmetaroce {

namespace {

// A failed clock read is retried after this long, or sooner when a timer
// changes. Logging one failure in this many bounds the log while the clock
// keeps failing.
constexpr auto kClockRetryMs = std::chrono::milliseconds(10);
constexpr int kClockFailuresPerLog = 100;

} // namespace

thread_local PtpTimerPoller::DispatchState*
    PtpTimerPoller::executingDispatchState_ = nullptr;
thread_local uint64_t PtpTimerPoller::executingHandleId_ = 0;
thread_local PtpTimerPoller::Callback* PtpTimerPoller::executingCallback_ =
    nullptr;

PtpTimerPoller::PtpTimerPoller(std::unique_ptr<ClockSource> clock)
    : clock_(std::move(clock)),
      dispatchState_(std::make_shared<DispatchState>()),
      pollThread_([this] {
        folly::setThreadName("ptpTimer");
        pollLoop();
      }) {}

PtpTimerPoller::~PtpTimerPoller() {
  auto state = dispatchState_->state.lock();
  CHECK(state->handles.empty())
      << "PtpTimerPoller destroyed before all handles were closed";
  running_.store(false);
  wakePollLoop(std::move(state));
  if (pollThread_.joinable()) {
    pollThread_.join();
  }
}

uint64_t PtpTimerPoller::registerHandle(folly::EventBase& eventBase) {
  auto state = dispatchState_->state.lock();
  CHECK_NE(state->nextHandleId, std::numeric_limits<uint64_t>::max())
      << "PTP timer handle IDs exhausted";
  const uint64_t handleId = state->nextHandleId++;
  auto [it, inserted] =
      state->handles.emplace(handleId, HandleState{.eventBase = eventBase});
  CHECK(inserted);
  return handleId;
}

size_t PtpTimerPoller::closeHandleAndWait(uint64_t handleId) {
  CHECK(
      executingDispatchState_ != dispatchState_.get() ||
      executingHandleId_ != handleId)
      << "PtpTimerPoller callback cannot close its own handle";

  std::vector<Callback*> pendingCallbacks;
  {
    auto state = dispatchState_->state.lock();
    auto handleIt = state->handles.find(handleId);
    if (handleIt == state->handles.end()) {
      return 0;
    }
    CHECK(!handleIt->second.closing)
        << "concurrent close of a PTP timer handle is unsupported";
    HandleState& handle = handleIt->second;
    handle.closing = true;
    // A callback that re-armed onto this handle may still be executing for
    // another one; its callbackCanceled() waits for that invocation to return.
    const Callback* const callerCallback =
        executingDispatchState_ == dispatchState_.get() ? executingCallback_
                                                        : nullptr;
    auto executesElsewhere = [&state, callerCallback](Callback* pending) {
      return pending != callerCallback &&
          state->executingCallbacks.contains(pending);
    };
    dispatchState_->callbacksComplete.notify_all();
    dispatchState_->callbacksComplete.wait(
        state.as_lock(), [&handle, &executesElsewhere] {
          return handle.executingCallbacks.empty() &&
              std::none_of(
                     handle.callbacks.begin(),
                     handle.callbacks.end(),
                     executesElsewhere);
        });

    pendingCallbacks.reserve(handle.callbacks.size());
    for (Callback* callback : handle.callbacks) {
      auto scheduledIt = state->scheduled.find(callback);
      CHECK(scheduledIt != state->scheduled.end());
      pendingCallbacks.push_back(callback);
      state->scheduled.erase(scheduledIt);
    }
    handle.callbacks.clear();
    const size_t erased = state->handles.erase(handleId);
    CHECK_EQ(erased, 1);
    wakePollLoop(std::move(state));
  }
  for (Callback* callback : pendingCallbacks) {
    CHECK_NOTNULL(callback)->callbackCanceled();
  }
  return pendingCallbacks.size();
}

bool PtpTimerPoller::schedule(
    Callback& callback,
    ClockSource::time_point deadline,
    uint64_t handleId) {
  auto state = dispatchState_->state.lock();
  auto handleIt = state->handles.find(handleId);
  if (handleIt == state->handles.end()) {
    return false;
  }
  unschedule(*state, &callback);
  const uint64_t scheduleId = state->nextScheduleId++;
  state->scheduled.emplace(
      &callback,
      ScheduledTimer{
          .deadline = deadline,
          .scheduleId = scheduleId,
          .handleId = handleId,
          .requestContext = folly::RequestContext::saveContext(),
          .posted = false,
      });
  handleIt->second.callbacks.insert(&callback);
  state->heap.push(
      HeapEntry{
          .deadline = deadline,
          .callback = &callback,
          .scheduleId = scheduleId,
      });
  wakePollLoop(std::move(state));
  return true;
}

void PtpTimerPoller::cancel(Callback& callback) {
  CHECK_NE(executingDispatchState_, dispatchState_.get())
      << "PtpTimerPoller callback cannot cancel through its own poller";

  auto state = dispatchState_->state.lock();
  unschedule(*state, &callback);
  dispatchState_->callbacksComplete.notify_all();
  dispatchState_->callbacksComplete.wait(state.as_lock(), [&state, &callback] {
    return !state->executingCallbacks.contains(&callback);
  });
  // The executing callback may reschedule itself during the wait; removing
  // that generation guarantees no invocation starts after cancel returns.
  unschedule(*state, &callback);
  wakePollLoop(std::move(state));
}

void PtpTimerPoller::unschedule(State& state, Callback* callback) {
  auto scheduledIt = state.scheduled.find(callback);
  if (scheduledIt == state.scheduled.end()) {
    return;
  }
  auto handleIt = state.handles.find(scheduledIt->second.handleId);
  CHECK(handleIt != state.handles.end());
  handleIt->second.callbacks.erase(callback);
  state.scheduled.erase(scheduledIt);
}

PtpTimerPoller::ScheduledTimer* FOLLY_NULLABLE
PtpTimerPoller::liveTimer(State& state, const HeapEntry& entry) {
  auto it = state.scheduled.find(entry.callback);
  // A missing lookup is a canceled or superseded stale heap entry.
  if (it == state.scheduled.end() ||
      it->second.scheduleId != entry.scheduleId) {
    return nullptr;
  }
  return &it->second;
}

void PtpTimerPoller::popStaleTops(State& state) {
  while (!state.heap.empty() && liveTimer(state, state.heap.top()) == nullptr) {
    state.heap.pop();
  }
}

void PtpTimerPoller::wakePollLoop(LockedState state) {
  generation_.fetch_add(1);
  state.unlock();
  pollCv_.notify_one();
}

void PtpTimerPoller::guardedFire(
    std::shared_ptr<DispatchState> dispatchState,
    Callback* callback,
    uint64_t scheduleId) {
  uint64_t handleId = 0;
  std::shared_ptr<folly::RequestContext> requestContext;
  {
    auto state = dispatchState->state.lock();
    auto scheduledIt = state->scheduled.find(callback);
    if (scheduledIt == state->scheduled.end() ||
        scheduledIt->second.scheduleId != scheduleId) {
      return;
    }
    handleId = scheduledIt->second.handleId;
    auto handleIt = state->handles.find(handleId);
    CHECK(handleIt != state->handles.end());
    if (handleIt->second.closing) {
      return;
    }
    // A callback re-armed onto another handle, or dispatched from a loop it
    // drives, can come due while it executes. It runs once at a time, so the
    // end of the executing invocation posts this dispatch again.
    if (state->executingCallbacks.contains(callback)) {
      scheduledIt->second.deferred = true;
      return;
    }
    requestContext = std::move(scheduledIt->second.requestContext);
    const bool inserted = state->executingCallbacks.insert(callback).second;
    CHECK(inserted);
    const bool handleInserted =
        handleIt->second.executingCallbacks.insert(callback).second;
    CHECK(handleInserted);
    unschedule(*state, callback);
  }

  {
    DispatchState* const previousDispatchState = executingDispatchState_;
    const uint64_t previousHandleId = executingHandleId_;
    Callback* const previousCallback = executingCallback_;
    auto restoreExecutingState = folly::makeGuard(
        [previousDispatchState, previousHandleId, previousCallback] {
          executingDispatchState_ = previousDispatchState;
          executingHandleId_ = previousHandleId;
          executingCallback_ = previousCallback;
        });
    executingDispatchState_ = dispatchState.get();
    executingHandleId_ = handleId;
    executingCallback_ = callback;
    folly::RequestContextScopeGuard requestContextGuard(requestContext);
    static_assert(
        noexcept(callback->timeoutExpired()),
        "the executing callbacks below are erased without a guard");
    CHECK_NOTNULL(callback)->timeoutExpired();
  }

  {
    auto state = dispatchState->state.lock();
    auto handleIt = state->handles.find(handleId);
    CHECK(handleIt != state->handles.end());
    const size_t handleErased =
        handleIt->second.executingCallbacks.erase(callback);
    CHECK_EQ(handleErased, 1);
    const size_t stateErased = state->executingCallbacks.erase(callback);
    CHECK_EQ(stateErased, 1);
    postDeferredDispatch(dispatchState, *state, callback);
  }
  dispatchState->callbacksComplete.notify_all();
}

void PtpTimerPoller::postDeferredDispatch(
    const std::shared_ptr<DispatchState>& dispatchState,
    State& state,
    Callback* callback) {
  auto scheduledIt = state.scheduled.find(callback);
  if (scheduledIt == state.scheduled.end() || !scheduledIt->second.deferred) {
    return;
  }
  ScheduledTimer& timer = scheduledIt->second;
  timer.deferred = false;
  auto handleIt = state.handles.find(timer.handleId);
  CHECK(handleIt != state.handles.end());
  handleIt->second.eventBase.get().runInEventBaseThread(
      [dispatchState, callback, scheduleId = timer.scheduleId] {
        guardedFire(dispatchState, callback, scheduleId);
      });
}

std::optional<ClockSource::time_point> PtpTimerPoller::tryReadClock()
    const noexcept {
  try {
    return clock_->now();
  } catch (const std::exception& ex) {
    LOG_EVERY_N(ERROR, kClockFailuresPerLog)
        << "PTP timer poller failed to read its clock: " << ex.what();
  } catch (...) {
    LOG_EVERY_N(ERROR, kClockFailuresPerLog)
        << "PTP timer poller failed to read its clock: unknown exception";
  }
  return std::nullopt;
}

void PtpTimerPoller::sleepUntilHeapChanges(
    uint64_t generation,
    std::chrono::nanoseconds timeoutNs) {
  auto state = dispatchState_->state.lock();
  pollCv_.wait_for(state.as_lock(), timeoutNs, [this, generation] {
    return generation_.load() != generation;
  });
}

std::optional<ClockSource::time_point> PtpTimerPoller::waitUntilDue(
    ClockSource::time_point deadline,
    uint64_t generation) {
  const auto heapUnchanged = [this, generation] {
    return generation_.load() == generation;
  };
  std::optional<ClockSource::time_point> now = tryReadClock();
  while (now && *now < deadline && heapUnchanged()) {
    std::this_thread::yield();
    now = tryReadClock();
  }
  return now;
}

void PtpTimerPoller::pollLoop() {
  while (running_.load()) {
    HeapEntry earliest{};
    uint64_t generation = 0;
    {
      auto state = dispatchState_->state.lock();
      // The predicate prunes stale entries, so a timer canceled during the
      // wait cannot end the wait with no live timer on the heap.
      pollCv_.wait(state.as_lock(), [this, &state] {
        popStaleTops(*state);
        return !state->heap.empty() || !running_.load();
      });
      if (!running_.load()) {
        break;
      }
      earliest = state->heap.top();
      generation = generation_.load();
    }

    const std::optional<ClockSource::time_point> now =
        waitUntilDue(earliest.deadline, generation);
    if (!now) {
      sleepUntilHeapChanges(generation, kClockRetryMs);
      continue;
    }

    auto state = dispatchState_->state.lock();
    while (!state->heap.empty() && state->heap.top().deadline <= *now) {
      const HeapEntry earliestDue = state->heap.top();
      state->heap.pop();
      ScheduledTimer* live = liveTimer(*state, earliestDue);
      if (live == nullptr) {
        continue;
      }
      auto handleIt = state->handles.find(live->handleId);
      CHECK(handleIt != state->handles.end());
      folly::EventBase& eventBase = handleIt->second.eventBase.get();
      live->posted = true;
      eventBase.runInEventBaseThread([dispatchState = dispatchState_,
                                      callback = earliestDue.callback,
                                      scheduleId = earliestDue.scheduleId] {
        guardedFire(dispatchState, callback, scheduleId);
      });
      dispatchState_->dispatchPosted.notify_all();
    }
  }
}

} // namespace libsoftmetaroce
