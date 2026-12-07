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

#include <folly/Function.h>
#include <folly/io/async/HHWheelTimer.h>
#include <libsoftmetaroce/Constants.h>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <span>
#include <utility>

namespace libsoftmetaroce {

class HighResTimer;

class Timer {
 public:
  class Callback : public folly::HHWheelTimerHighRes::Callback {
   public:
    explicit Callback(folly::Function<void()> callback)
        : callback_(std::move(callback)) {}

    Callback(Callback&& other) noexcept
        : callback_(std::move(other.callback_)),
          everScheduled_(other.everScheduled_.load(std::memory_order_relaxed)) {
    }

    Callback& operator=(Callback&& other) noexcept {
      if (this != &other) {
        callback_ = std::move(other.callback_);
        everScheduled_.store(
            other.everScheduled_.load(std::memory_order_relaxed),
            std::memory_order_relaxed);
      }
      return *this;
    }

    Callback(const Callback&) = delete;
    Callback& operator=(const Callback&) = delete;
    ~Callback() override = default;

    void timeoutExpired() noexcept override {
      callback_();
    }

    // The default callbackCanceled() calls timeoutExpired(), which would
    // execute the callback during HHWheelTimer::cancelAll(). The callback may
    // capture references to objects that are being destroyed, so we override
    // to make cancellation a no-op.
    void callbackCanceled() noexcept override {}

    void operator()() noexcept {
      callback_();
    }

   private:
    // HighResTimer sets everScheduled_ on schedule and reads it on cancel.
    friend class HighResTimer;

    folly::Function<void()> callback_;
    // allows skipping expensive cancel for never scheduled callbacks
    std::atomic<bool> everScheduled_{false};
  };

  virtual ~Timer() = default;

  // Scheduling an armed callback replaces its deadline.
  virtual void scheduleTimeout(
      const std::chrono::microseconds& newTimeoutUs,
      Callback* callback) = 0;

  // On return, the callback is neither armed nor running.
  virtual void cancelCallback(Callback* callback) = 0;

  // Cancels each callback as cancelCallback() does. Call off the timer thread
  // after stopping further scheduling and rearming.
  virtual void cancelCallbacks(
      std::span<const std::reference_wrapper<Callback>> callbacks) {
    fenceCallbacks();
    for (Callback& callback : callbacks) {
      cancelCallback(&callback);
    }
  }

  // Returns once every callback running at the call has returned. A timeout
  // armed before the call still expires.
  virtual void fenceCallbacks() = 0;

  // Callback wakeup granularity in nanoseconds. Defaults to the microsecond
  // precision of scheduleTimeout.
  [[nodiscard]] virtual uint64_t minResolutionNs() const {
    return kNsPerUs;
  }
};

} // namespace libsoftmetaroce
