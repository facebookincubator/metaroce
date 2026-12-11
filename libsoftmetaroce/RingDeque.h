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

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <memory>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace libsoftmetaroce {

// Compact circular FIFO ring of at most 65,535 elements (16 bytes inline: a
// pointer and three 16-bit indices) that allocates no storage until the first
// insertion. Growth reallocates the backing buffer and invalidates references
// and iterators.
template <typename T>
class RingDeque {
 public:
  using value_type = T;
  using size_type = size_t;
  using difference_type = ptrdiff_t;
  using reference = T&;
  using const_reference = const T&;

  static constexpr size_t kMaxSize = std::numeric_limits<uint16_t>::max();
  static constexpr size_t kMaxCapacity = kMaxSize + 1;

  template <bool IsConst>
  class Iterator {
   public:
    using iterator_category = std::random_access_iterator_tag;
    using value_type = T;
    using difference_type = ptrdiff_t;
    using pointer = std::conditional_t<IsConst, const T*, T*>;
    using reference = std::conditional_t<IsConst, const T&, T&>;
    using Container = std::conditional_t<IsConst, const RingDeque*, RingDeque*>;

    Iterator() = default;
    Iterator(Container owner, size_t index) : owner_(owner), index_(index) {}

    template <bool OtherConst>
      requires(IsConst && !OtherConst)
    /* implicit */ Iterator(const Iterator<OtherConst>& other)
        : owner_(other.owner_), index_(other.index_) {}

    reference operator*() const {
      return (*owner_)[index_];
    }
    pointer operator->() const {
      return std::addressof((*owner_)[index_]);
    }
    reference operator[](difference_type n) const {
      return (*owner_)[static_cast<size_t>(
          static_cast<difference_type>(index_) + n)];
    }

    Iterator& operator++() {
      ++index_;
      return *this;
    }
    Iterator operator++(int) {
      Iterator tmp = *this;
      ++index_;
      return tmp;
    }
    Iterator& operator--() {
      --index_;
      return *this;
    }
    Iterator operator--(int) {
      Iterator tmp = *this;
      --index_;
      return tmp;
    }
    Iterator& operator+=(difference_type n) {
      index_ = static_cast<size_t>(static_cast<difference_type>(index_) + n);
      return *this;
    }
    Iterator& operator-=(difference_type n) {
      index_ = static_cast<size_t>(static_cast<difference_type>(index_) - n);
      return *this;
    }

    friend Iterator operator+(Iterator it, difference_type n) {
      it += n;
      return it;
    }
    friend Iterator operator+(difference_type n, Iterator it) {
      it += n;
      return it;
    }
    friend Iterator operator-(Iterator it, difference_type n) {
      it -= n;
      return it;
    }
    friend difference_type operator-(const Iterator& a, const Iterator& b) {
      return static_cast<difference_type>(a.index_) -
          static_cast<difference_type>(b.index_);
    }

    friend bool operator==(const Iterator& a, const Iterator& b) {
      return a.index_ == b.index_;
    }
    friend auto operator<=>(const Iterator& a, const Iterator& b) {
      return a.index_ <=> b.index_;
    }

   private:
    friend class Iterator<!IsConst>;
    Container owner_{nullptr};
    size_t index_{0};
  };

  using iterator = Iterator<false>;
  using const_iterator = Iterator<true>;

  RingDeque() noexcept = default;

  explicit RingDeque(std::initializer_list<T> init) : RingDeque() {
    if (init.size() > 0) {
      growTo(nextCapacityFor(init.size()));
      for (const T& item : init) {
        emplace_back(item);
      }
    }
  }

  RingDeque(RingDeque&& other) noexcept
      : data_(std::exchange(other.data_, nullptr)),
        head_(std::exchange(other.head_, 0)),
        size_(std::exchange(other.size_, 0)),
        mask_(std::exchange(other.mask_, 0)) {}

  RingDeque& operator=(RingDeque&& other) noexcept {
    if (this != &other) {
      destroyAndDeallocate();
      data_ = std::exchange(other.data_, nullptr);
      head_ = std::exchange(other.head_, 0);
      size_ = std::exchange(other.size_, 0);
      mask_ = std::exchange(other.mask_, 0);
    }
    return *this;
  }

  RingDeque(const RingDeque&) = delete;
  RingDeque& operator=(const RingDeque&) = delete;

  ~RingDeque() {
    destroyAndDeallocate();
  }

  [[nodiscard]] bool empty() const noexcept {
    return size_ == 0;
  }
  [[nodiscard]] size_t size() const noexcept {
    return size_;
  }
  [[nodiscard]] size_t capacity() const noexcept {
    return data_ == nullptr ? 0 : static_cast<size_t>(mask_) + 1;
  }

  T& operator[](size_t index) noexcept {
    return data_[physicalIndex(index)];
  }
  const T& operator[](size_t index) const noexcept {
    return data_[physicalIndex(index)];
  }

  T& at(size_t index) {
    if (index >= size_) {
      throw std::out_of_range("RingDeque::at index out of range");
    }
    return (*this)[index];
  }
  const T& at(size_t index) const {
    if (index >= size_) {
      throw std::out_of_range("RingDeque::at index out of range");
    }
    return (*this)[index];
  }

  T& front() noexcept {
    return data_[head_];
  }
  const T& front() const noexcept {
    return data_[head_];
  }
  T& back() noexcept {
    return data_[physicalIndex(size_ - 1)];
  }
  const T& back() const noexcept {
    return data_[physicalIndex(size_ - 1)];
  }

  iterator begin() noexcept {
    return iterator(this, 0);
  }
  iterator end() noexcept {
    return iterator(this, size_);
  }
  const_iterator begin() const noexcept {
    return const_iterator(this, 0);
  }
  const_iterator end() const noexcept {
    return const_iterator(this, size_);
  }

  template <typename... Args>
  T& emplace_back(Args&&... args) {
    if (size_ == kMaxSize) {
      throw std::length_error("RingDeque exceeds maximum size");
    }
    if (size_ == capacity()) {
      return growAndEmplaceBack(
          data_ == nullptr ? kMinCapacity : capacity() * 2,
          std::forward<Args>(args)...);
    }
    T* slot = data_ + physicalIndex(size_);
    std::construct_at(slot, std::forward<Args>(args)...);
    ++size_;
    return *slot;
  }

  void push_back(const T& value) {
    emplace_back(value);
  }
  void push_back(T&& value) {
    emplace_back(std::move(value));
  }

  // Appends copies of `value` until size() reaches `targetSize`.
  void extend(size_t targetSize, const T& value) {
    if (targetSize <= size_) {
      return;
    }
    if (targetSize > kMaxSize) {
      throw std::length_error("RingDeque exceeds maximum size");
    }
    if (targetSize > capacity()) {
      // Copy before growing so a reference into the current buffer stays valid.
      const T fillValue = value;
      growTo(nextCapacityFor(targetSize));
      while (size_ < targetSize) {
        std::construct_at(data_ + physicalIndex(size_), fillValue);
        ++size_;
      }
      return;
    }
    while (size_ < targetSize) {
      std::construct_at(data_ + physicalIndex(size_), value);
      ++size_;
    }
  }

  void pop_front() noexcept {
    if constexpr (!std::is_trivially_destructible_v<T>) {
      std::destroy_at(data_ + head_);
    }
    head_ = static_cast<uint16_t>((head_ + 1) & mask_);
    --size_;
  }

  void clear() noexcept {
    if constexpr (!std::is_trivially_destructible_v<T>) {
      for (size_t i = 0; i < size_; ++i) {
        std::destroy_at(data_ + physicalIndex(i));
      }
    }
    head_ = 0;
    size_ = 0;
  }

 private:
  static constexpr size_t kMinCapacity = []() constexpr {
    size_t cap = 8;
    while (cap * sizeof(T) < 64 && cap < kMaxCapacity) {
      cap <<= 1;
    }
    return cap;
  }();

  static size_t nextCapacityFor(size_t needed) {
    if (needed > kMaxSize) {
      throw std::length_error("RingDeque exceeds maximum size");
    }
    size_t cap = kMinCapacity;
    while (cap < needed) {
      cap <<= 1;
    }
    return cap;
  }

  [[nodiscard]] size_t physicalIndex(size_t logicalIndex) const noexcept {
    return (head_ + logicalIndex) & mask_;
  }

  template <typename... Args>
  T& growAndEmplaceBack(size_t newCapacity, Args&&... args) {
    std::allocator<T> alloc;
    T* newData =
        std::allocator_traits<std::allocator<T>>::allocate(alloc, newCapacity);
    // Construct the new element while old storage is still live so arguments
    // aliasing an existing element remain valid.
    bool appended = false;
    size_t constructed = 0;
    try {
      std::construct_at(newData + size_, std::forward<Args>(args)...);
      appended = true;
      for (; constructed < size_; ++constructed) {
        std::construct_at(
            newData + constructed,
            std::move_if_noexcept(data_[physicalIndex(constructed)]));
      }
    } catch (...) {
      if constexpr (!std::is_trivially_destructible_v<T>) {
        if (appended) {
          std::destroy_at(newData + size_);
        }
        for (size_t i = 0; i < constructed; ++i) {
          std::destroy_at(newData + i);
        }
      }
      std::allocator_traits<std::allocator<T>>::deallocate(
          alloc, newData, newCapacity);
      throw;
    }
    if constexpr (!std::is_trivially_destructible_v<T>) {
      for (size_t i = 0; i < size_; ++i) {
        std::destroy_at(data_ + physicalIndex(i));
      }
    }
    if (data_ != nullptr) {
      std::allocator_traits<std::allocator<T>>::deallocate(
          alloc, data_, capacity());
    }
    data_ = newData;
    head_ = 0;
    mask_ = static_cast<uint16_t>(newCapacity - 1);
    ++size_;
    return data_[size_ - 1];
  }

  void growTo(size_t newCapacity) {
    std::allocator<T> alloc;
    T* newData =
        std::allocator_traits<std::allocator<T>>::allocate(alloc, newCapacity);
    size_t constructed = 0;
    try {
      for (; constructed < size_; ++constructed) {
        std::construct_at(
            newData + constructed,
            std::move_if_noexcept(data_[physicalIndex(constructed)]));
      }
    } catch (...) {
      if constexpr (!std::is_trivially_destructible_v<T>) {
        for (size_t i = 0; i < constructed; ++i) {
          std::destroy_at(newData + i);
        }
      }
      std::allocator_traits<std::allocator<T>>::deallocate(
          alloc, newData, newCapacity);
      throw;
    }
    if constexpr (!std::is_trivially_destructible_v<T>) {
      for (size_t i = 0; i < size_; ++i) {
        std::destroy_at(data_ + physicalIndex(i));
      }
    }
    if (data_ != nullptr) {
      std::allocator_traits<std::allocator<T>>::deallocate(
          alloc, data_, capacity());
    }
    data_ = newData;
    head_ = 0;
    mask_ = static_cast<uint16_t>(newCapacity - 1);
  }

  void destroyAndDeallocate() noexcept {
    clear();
    if (data_ != nullptr) {
      std::allocator<T> alloc;
      std::allocator_traits<std::allocator<T>>::deallocate(
          alloc, data_, capacity());
      data_ = nullptr;
      mask_ = 0;
    }
  }

  T* data_{nullptr};
  uint16_t head_{0};
  uint16_t size_{0};
  uint16_t mask_{0};
};

} // namespace libsoftmetaroce
