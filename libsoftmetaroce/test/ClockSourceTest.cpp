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
#include <libsoftmetaroce/ClockSource.h>

#include <fcntl.h>
#include <unistd.h>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <memory>
#include <string>
#include <system_error>

namespace libsoftmetaroce {
// we declare the flag here so we can set it and test getClocSourceInstance()
// and getNowNs()

// NOLINTNEXTLINE(facebook-hte-PreventUseOfDeclareGflag)
DECLARE_string(libsoftmetaroce_ptp_dev);
} // namespace libsoftmetaroce

namespace libsoftmetaroce {

class ClockSourceTest : public ::testing::Test {
 protected:
  void SetUp() override {}
  void TearDown() override {}
  void setClockSourceSystem() {
    FLAGS_libsoftmetaroce_ptp_dev = "";
  }
  void setClockSourcePTP() {
    FLAGS_libsoftmetaroce_ptp_dev = ptpDev;
  }
  // PTPClockSource constructor should throw if fd isn't a valid ptp device
  // since we do not have a /dev/ptp device on test machines, just use /dev/null
  // so open doesn't complain. A valid device is covered by the
  // clocksource_timerfd_vmtest target, which runs against /dev/ptp_kvm.
  const std::string ptpDev = "/dev/null";
};

// Test ClockSource base class
TEST_F(ClockSourceTest, BaseClockSource) {
  // set flag
  auto const clockSource = std::make_unique<ClockSource>();
  ASSERT_NE(clockSource, nullptr);

  // The returned clock should have CLOCK_REALTIME when no PTP is configured
  EXPECT_EQ(clockSource->GetClockId(), CLOCK_REALTIME);

  // check that the clock is valid
  auto before = std::chrono::high_resolution_clock::now();
  auto now = clockSource->now();
  auto after = std::chrono::high_resolution_clock::now();

  // The time from ClockSource should be between before and after
  auto nowNs = now.time_since_epoch().count();
  auto beforeNs = std::chrono::duration_cast<std::chrono::nanoseconds>(
                      before.time_since_epoch())
                      .count();
  auto afterNs = std::chrono::duration_cast<std::chrono::nanoseconds>(
                     after.time_since_epoch())
                     .count();

  EXPECT_GE(nowNs, beforeNs);
  EXPECT_LE(nowNs, afterNs);
}

TEST_F(ClockSourceTest, PTPClockSource) {
  auto clockSource = std::make_unique<PTPClockSource>(ptpDev);
  ASSERT_NE(clockSource, nullptr);

  // clockid would be anything but CLOCK_REALTIME (i.e. 0)
  ASSERT_NE(clockSource->GetClockId(), CLOCK_REALTIME);

  // this should cause exception since we don't have a ptp device
  EXPECT_THROW(clockSource->now(), std::runtime_error);
}

// validate getClockSourceInstance() returns the correct clock source instance
TEST_F(ClockSourceTest, GetClockSourceInstanceDefault) {
  setClockSourceSystem();
  const auto clockSource = getClockSourceInstance();
  ASSERT_NE(clockSource, nullptr);
  const auto& ref = *clockSource;
  EXPECT_EQ(typeid(ref), typeid(ClockSource));
}

TEST_F(ClockSourceTest, GetNowNsDefault) {
  setClockSourceSystem();
  EXPECT_NO_THROW(getNowNs());
}

TEST_F(ClockSourceTest, PtpFlagSelectsTheProtocolClock) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(
      {
        setClockSourcePTP();
        const auto clock = getClockSourceInstance();
        if (dynamic_cast<PTPClockSource*>(clock.get()) == nullptr) {
          std::fputs("the selector did not return a PTPClockSource\n", stderr);
          std::_Exit(EXIT_FAILURE);
        }
        try {
          (void)getNowNs();
        } catch (const std::runtime_error&) {
          std::_Exit(EXIT_SUCCESS);
        }
        std::fputs(
            "getNowNs() read a time instead of throwing for the PTP device\n",
            stderr);
        std::_Exit(EXIT_FAILURE);
      },
      ::testing::ExitedWithCode(EXIT_SUCCESS),
      "")
      << "the selector and protocol reads must both use the configured "
         "PTP device, whose clock cannot be read through /dev/null";
}

TEST(NonZeroWireTimestampTest, ReplacesZeroAndPreservesNonZeroValues) {
  constexpr uint32_t kMax = std::numeric_limits<uint32_t>::max();
  const uint32_t replaced = nonZeroWireTimestamp(0u);
  EXPECT_TRUE(replaced == 1u || replaced == kMax)
      << "a zero clock reading must be replaced with +1 or -1 (got " << replaced
      << ") so sent data packets never stamp zero";
  EXPECT_EQ(nonZeroWireTimestamp(1u), 1u)
      << "a non-zero reading must be preserved unchanged";
  EXPECT_EQ(nonZeroWireTimestamp(42u), 42u)
      << "a non-zero reading must be preserved unchanged";
  EXPECT_EQ(nonZeroWireTimestamp(kMax), kMax)
      << "the maximum 32-bit reading before wrap must be preserved unchanged";
}

// Reads the /proc/self/fd target of a descriptor, or "" when unreadable.
std::string readFdLinkTarget(int fd) {
  const std::string path = "/proc/self/fd/" + std::to_string(fd);
  char target[64];
  const ssize_t len = ::readlink(path.c_str(), target, sizeof(target) - 1);
  if (len <= 0) {
    return "";
  }
  target[len] = '\0';
  return std::string(target);
}

// Parks standard input so descriptor 0 is free and the next new descriptor
// takes value 0, then restores the original descriptor 0 on destruction.
class DescriptorZeroGuard {
 public:
  DescriptorZeroGuard() {
    saved_ = ::dup(0);
    if (saved_ >= 0) {
      ::close(0);
    } else if (errno != EBADF) {
      throw std::system_error(
          errno, std::generic_category(), "save stdin to free descriptor 0");
    }
  }
  ~DescriptorZeroGuard() {
    if (::fcntl(0, F_GETFD) != -1) {
      ::close(0);
    }
    if (saved_ >= 0) {
      ::dup2(saved_, 0);
      ::close(saved_);
    }
  }

  DescriptorZeroGuard(const DescriptorZeroGuard&) = delete;
  DescriptorZeroGuard& operator=(const DescriptorZeroGuard&) = delete;

 private:
  int saved_{-1};
};

class TestTimer : public TimerFD {
 public:
  using TimerFD::TimerFD;
  void onTimeout() noexcept override {}
};

TEST_F(ClockSourceTest, PtpDestroysDescriptorZero) {
  for (int i = 0; i < 5; ++i) {
    SCOPED_TRACE(i);
    DescriptorZeroGuard parked;
    ASSERT_EQ(::fcntl(0, F_GETFD), -1)
        << "precondition: descriptor 0 is free, so the opened device takes "
           "value 0";
    {
      PTPClockSource clock(ptpDev);
      ASSERT_NE(::fcntl(0, F_GETFD), -1)
          << "precondition: the opened device took descriptor 0";
      ASSERT_EQ(readFdLinkTarget(0), "/dev/null")
          << "precondition: descriptor 0 identifies the opened device, so the leak "
             "check below reads the clock's descriptor";
    }
    EXPECT_EQ(::fcntl(0, F_GETFD), -1)
        << "the destroyed clock must close descriptor 0; a leaked descriptor "
           "stays open in the process table";
  }
}

TEST_F(ClockSourceTest, TimerDestroysDescriptorZero) {
  folly::EventBase eventBase;
  for (int i = 0; i < 5; ++i) {
    SCOPED_TRACE(i);
    DescriptorZeroGuard parked;
    ASSERT_EQ(::fcntl(0, F_GETFD), -1)
        << "precondition: descriptor 0 is free, so the new timer takes "
           "value 0";
    {
      TestTimer timer(&eventBase);
      ASSERT_NE(::fcntl(0, F_GETFD), -1)
          << "precondition: the new timer took descriptor 0";
      ASSERT_EQ(readFdLinkTarget(0), "anon_inode:[timerfd]")
          << "precondition: descriptor 0 identifies the timer, so the checks below "
             "read the timer's descriptor";
      timer.schedule(std::chrono::microseconds(1000));
      EXPECT_TRUE(timer.isHandlerRegistered())
          << "a scheduled timer must arm descriptor 0 like any other value";
    }
    EXPECT_EQ(::fcntl(0, F_GETFD), -1)
        << "the destroyed timer must close descriptor 0; a leaked descriptor "
           "stays open in the process table";
  }
}

TEST_F(ClockSourceTest, TimeoutManagerDestroysDescriptorZero) {
  folly::EventBase eventBase;
  for (int i = 0; i < 5; ++i) {
    SCOPED_TRACE(i);
    DescriptorZeroGuard parked;
    ASSERT_EQ(::fcntl(0, F_GETFD), -1)
        << "precondition: descriptor 0 is free, so the new manager takes "
           "value 0";
    {
      TimeoutManager manager(&eventBase);
      ASSERT_NE(::fcntl(0, F_GETFD), -1)
          << "precondition: the new manager took descriptor 0";
      ASSERT_EQ(readFdLinkTarget(0), "anon_inode:[timerfd]")
          << "precondition: descriptor 0 identifies the manager's timer, so the "
             "leak check below reads the manager's descriptor";
    }
    EXPECT_EQ(::fcntl(0, F_GETFD), -1)
        << "the destroyed manager must close descriptor 0; a leaked "
           "descriptor stays open in the process table";
  }
}

} // namespace libsoftmetaroce
