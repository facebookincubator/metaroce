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
#include <libsoftmetaroce/RingDeque.h>
#include <memory>
#include <stdexcept>
#include <vector>

namespace libsoftmetaroce {

namespace {

struct CountingValue {
  static inline int liveCount = 0;
  static inline int throwsAfter = -1;

  int value;

  explicit CountingValue(int v) : value(v) {
    ++liveCount;
  }
  CountingValue(const CountingValue& other) : value(other.value) {
    if (throwsAfter == 0) {
      throw std::runtime_error("copy failed");
    }
    if (throwsAfter > 0) {
      --throwsAfter;
    }
    ++liveCount;
  }
  CountingValue& operator=(const CountingValue&) = default;
  ~CountingValue() {
    --liveCount;
  }
};

} // namespace

TEST(RingDequeTest, DefaultConstructedIsCompactAndAllocatesNoStorage) {
  static_assert(sizeof(RingDeque<int>) == 16);
  RingDeque<int> ring;
  EXPECT_TRUE(ring.empty()) << "a fresh RingDeque must start empty";
  EXPECT_EQ(ring.size(), 0u) << "a fresh RingDeque must report size 0";
  EXPECT_EQ(ring.capacity(), 0u)
      << "an empty RingDeque must not allocate heap storage";

  ring.push_back(1);
  EXPECT_EQ(ring.capacity(), 16u)
      << "first insertion for 4-byte elements must allocate 64 bytes";

  RingDeque<uint8_t> bytes;
  bytes.push_back(1);
  EXPECT_EQ(bytes.capacity(), 64u)
      << "first insertion for 1-byte elements must allocate 64 bytes";
}

TEST(RingDequeTest, PushPopWrapAroundAndGrowthPreserveOrder) {
  RingDeque<int> ring;
  for (int i = 0; i < 6; ++i) {
    ring.push_back(i);
  }
  for (int i = 0; i < 4; ++i) {
    EXPECT_EQ(ring.front(), i)
        << "pop_front must release elements in FIFO order";
    ring.pop_front();
  }
  for (int i = 6; i < 40; ++i) {
    ring.push_back(i);
  }
  std::vector<int> expected(36);
  for (size_t i = 0; i < expected.size(); ++i) {
    expected[i] = static_cast<int>(i + 4);
  }
  const std::vector<int> actual(ring.begin(), ring.end());
  EXPECT_EQ(actual, expected)
      << "elements must remain in FIFO order across wrap-around growth";
  EXPECT_EQ(ring[0], 4) << "indexed front must match after wrap-around growth";
  EXPECT_EQ(ring.at(35), 39)
      << "checked tail access must match after wrap-around growth";
  EXPECT_THROW((void)ring.at(ring.size()), std::out_of_range)
      << "out-of-bounds at() must throw std::out_of_range";
}

TEST(RingDequeTest, ExtendAndClearMatchFifoWindowUsage) {
  RingDeque<int> ring;
  ring.push_back(5);
  ring.push_back(10);
  ring.extend(5, 99);
  const std::vector<int> grown(ring.begin(), ring.end());
  const std::vector<int> expected{5, 10, 99, 99, 99};
  EXPECT_EQ(grown, expected)
      << "extend must append fill values up to the target size";

  ring.extend(2, 0);
  EXPECT_EQ(ring.size(), 5u)
      << "extend below current size must leave existing elements intact";

  ring.clear();
  EXPECT_TRUE(ring.empty()) << "clear must remove all elements";
}

TEST(RingDequeTest, SupportsMoveOnlyElementsAndRandomAccessIterators) {
  RingDeque<std::unique_ptr<int>> ring;
  for (int i = 0; i < 12; ++i) {
    ring.emplace_back(std::make_unique<int>(i));
  }
  ring.pop_front();
  ring.pop_front();

  ASSERT_EQ(ring.size(), 10u) << "precondition: 10 move-only elements remain";
  EXPECT_EQ(*ring.front(), 2)
      << "pop_front must advance the head across move-only elements";
  EXPECT_EQ(**std::next(ring.begin(), 5), 7)
      << "random-access std::next must advance across wrapped storage";

  RingDeque<std::unique_ptr<int>> moved(std::move(ring));
  EXPECT_EQ(moved.size(), 10u) << "moved-to RingDeque must keep all elements";
  EXPECT_EQ(*moved.front(), 2) << "moved-to RingDeque must preserve head value";
  EXPECT_EQ(*moved.back(), 11) << "moved-to RingDeque must preserve tail value";
}

TEST(RingDequeTest, SelfAliasingPushBackAndExtendOnGrowth) {
  RingDeque<int> ring;
  ring.push_back(100);
  const size_t initialCap = ring.capacity();
  for (size_t i = 1; i < initialCap; ++i) {
    ring.push_back(100 + static_cast<int>(i));
  }
  ring.pop_front();
  ring.push_back(100 + static_cast<int>(initialCap));
  ASSERT_EQ(ring.size(), ring.capacity())
      << "precondition: ring is full with wrapped head before self-aliasing push";

  ring.push_back(ring.front());
  EXPECT_EQ(ring.back(), 101)
      << "growing push_back must read a self-aliased argument before freeing old storage";

  const size_t extendedSize = ring.capacity() * 2;
  ring.extend(extendedSize, ring.front());
  ASSERT_EQ(ring.size(), extendedSize)
      << "extend must reach target size across growth";
  EXPECT_EQ(ring.back(), 101)
      << "growing extend must copy a self-aliased fill value before freeing old storage";
}

TEST(RingDequeTest, MaxCapacityWrapAroundAndOverflowRejected) {
  RingDeque<uint32_t> ring;
  for (uint32_t i = 0; i < 100; ++i) {
    ring.push_back(i);
  }
  for (uint32_t i = 0; i < 100; ++i) {
    ring.pop_front();
  }
  for (uint32_t i = 0; i < RingDeque<uint32_t>::kMaxSize; ++i) {
    ring.push_back(i);
  }
  ASSERT_EQ(ring.size(), RingDeque<uint32_t>::kMaxSize)
      << "ring must reach kMaxSize (65,535) elements with wrapped head";
  EXPECT_EQ(ring.capacity(), RingDeque<uint32_t>::kMaxCapacity)
      << "backing buffer at kMaxSize must be 65,536 slots";
  EXPECT_EQ(ring.front(), 0u) << "front element must survive wrap at max size";
  EXPECT_EQ(ring.back(), RingDeque<uint32_t>::kMaxSize - 1)
      << "back element must survive wrap at max size";

  // Pop and push past kMaxCapacity so head_ wraps past 65,535 back through 0.
  constexpr uint32_t kWrapOps = RingDeque<uint32_t>::kMaxCapacity + 200;
  for (uint32_t i = 0; i < kWrapOps; ++i) {
    ASSERT_EQ(ring.front(), i)
        << "popping across full 16-bit head wrap must preserve FIFO order";
    ring.pop_front();
    ring.push_back(RingDeque<uint32_t>::kMaxSize + i);
  }
  EXPECT_EQ(ring.size(), RingDeque<uint32_t>::kMaxSize)
      << "steady-state wrap at max capacity must preserve size";
  EXPECT_EQ(ring.front(), kWrapOps)
      << "front must advance across the 16-bit wrap boundary";
  EXPECT_EQ(ring.back(), RingDeque<uint32_t>::kMaxSize + kWrapOps - 1)
      << "back must track elements inserted across the 16-bit wrap boundary";

  EXPECT_THROW(ring.push_back(0u), std::length_error)
      << "push_back beyond kMaxSize must throw std::length_error";
  EXPECT_THROW(
      ring.extend(RingDeque<uint32_t>::kMaxSize + 1, 0u), std::length_error)
      << "extend beyond kMaxSize must throw std::length_error";
  EXPECT_EQ(ring.size(), RingDeque<uint32_t>::kMaxSize)
      << "rejected overflow must leave existing contents intact";
}

TEST(RingDequeTest, ExceptionDuringGrowthAndInitializerListCleansUp) {
  CountingValue::liveCount = 0;
  CountingValue::throwsAfter = -1;

  {
    RingDeque<CountingValue> ring;
    ring.emplace_back(0);
    const size_t initialCap = ring.capacity();
    for (size_t i = 1; i < initialCap; ++i) {
      ring.emplace_back(static_cast<int>(i));
    }
    ASSERT_EQ(ring.size(), ring.capacity())
        << "precondition: ring is full before throwing growth";
    ASSERT_EQ(CountingValue::liveCount, static_cast<int>(initialCap))
        << "precondition: live elements match initial capacity before growth";

    // Trigger copy failure during relocation in growAndEmplaceBack (after
    // appending the new element and relocating 3 existing elements).
    CountingValue::throwsAfter = 3;
    EXPECT_THROW(
        ring.emplace_back(static_cast<int>(initialCap)), std::runtime_error)
        << "copy failure during relocation must propagate";
    CountingValue::throwsAfter = -1;
    EXPECT_EQ(CountingValue::liveCount, static_cast<int>(initialCap))
        << "failed growth must destroy partially constructed elements";
    ASSERT_EQ(ring.size(), initialCap)
        << "failed growth must leave ring size unchanged";
    std::vector<int> values;
    values.reserve(ring.size());
    for (const auto& elem : ring) {
      values.push_back(elem.value);
    }
    std::vector<int> expected(initialCap);
    for (size_t i = 0; i < initialCap; ++i) {
      expected[i] = static_cast<int>(i);
    }
    EXPECT_EQ(values, expected)
        << "failed growth must preserve existing elements in order";

    // Trigger copy failure during growTo inside extend().
    CountingValue::throwsAfter = 2;
    const CountingValue fill(99);
    EXPECT_THROW(ring.extend(initialCap * 2, fill), std::runtime_error)
        << "copy failure during extend growth must propagate";
    CountingValue::throwsAfter = -1;
    EXPECT_EQ(CountingValue::liveCount, static_cast<int>(initialCap) + 1)
        << "failed extend growth must leave only ring elements plus fill";
  }
  EXPECT_EQ(CountingValue::liveCount, 0)
      << "destroying RingDeque must destroy all remaining elements";

  // Trigger copy failure partway through the initializer_list constructor.
  CountingValue::throwsAfter = 2;
  EXPECT_THROW(
      (RingDeque<CountingValue>{
          CountingValue(10),
          CountingValue(20),
          CountingValue(30),
          CountingValue(40)}),
      std::runtime_error)
      << "copy failure in initializer_list constructor must propagate";
  CountingValue::throwsAfter = -1;
  EXPECT_EQ(CountingValue::liveCount, 0)
      << "failed initializer_list constructor must destroy constructed elements";
}

} // namespace libsoftmetaroce
