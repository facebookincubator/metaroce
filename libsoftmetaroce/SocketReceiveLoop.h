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

#include <folly/IPAddress.h>
#include <folly/Utility.h>
#include <folly/io/async/AsyncUDPSocket.h>
#include <folly/io/async/EventBase.h>
#include <gflags/gflags_declare.h>
#include <infiniband/verbs.h>
#include <libsoftmetaroce/Receiver.h>
#include <libsoftmetaroce/WireChannel.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <deque>
#include <functional>
#include <memory>
#include <thread>
#include <vector>

DECLARE_uint32(libsoftmetaroce_recv_threads);

namespace libsoftmetaroce {

// Runs reader EventBase threads that bind receive WireChannels for one or more
// local addresses and deliver each decoded packet to a Receiver.
class SocketReceiveLoop : public folly::NonCopyableNonMovable {
 public:
  // The receiver must outlive this loop.
  explicit SocketReceiveLoop(
      std::vector<folly::IPAddress> localAddrs,
      Receiver& receiver,
      const DatagramSocketMaker& socketMaker,
      uint16_t metaRoceBindToPort,
      const ibv_gid_entry& gidEntry = ibv_gid_entry{});

  explicit SocketReceiveLoop(
      std::vector<folly::IPAddress> localAddrs,
      Receiver& receiver,
      const UdpSocketMaker& socketMaker,
      uint16_t metaRoceBindToPort,
      const ibv_gid_entry& gidEntry = ibv_gid_entry{})
      : SocketReceiveLoop(
            std::move(localAddrs),
            receiver,
            wrapUdpSocketMaker(std::cref(socketMaker)),
            metaRoceBindToPort,
            gidEntry) {}

  explicit SocketReceiveLoop(
      folly::IPAddress localAddr,
      Receiver& receiver,
      const DatagramSocketMaker& socketMaker,
      uint16_t metaRoceBindToPort,
      const ibv_gid_entry& gidEntry = ibv_gid_entry{});

  explicit SocketReceiveLoop(
      folly::IPAddress localAddr,
      Receiver& receiver,
      const UdpSocketMaker& socketMaker,
      uint16_t metaRoceBindToPort,
      const ibv_gid_entry& gidEntry = ibv_gid_entry{})
      : SocketReceiveLoop(
            std::move(localAddr),
            receiver,
            wrapUdpSocketMaker(std::cref(socketMaker)),
            metaRoceBindToPort,
            gidEntry) {}

  SocketReceiveLoop(SocketReceiveLoop&&) = delete;
  SocketReceiveLoop& operator=(SocketReceiveLoop&&) = delete;

  ~SocketReceiveLoop();

  // Adds a local address to every reader thread. Rolls back partial binds on
  // failure. Callers must serialize addLocalAddress() and hasLocalAddress().
  void addLocalAddress(
      folly::IPAddress localAddr,
      const DatagramSocketMaker& socketMaker,
      uint16_t metaRoceBindToPort,
      const ibv_gid_entry& entry = ibv_gid_entry{});

  void addLocalAddress(
      folly::IPAddress localAddr,
      const UdpSocketMaker& socketMaker,
      uint16_t metaRoceBindToPort,
      const ibv_gid_entry& entry = ibv_gid_entry{}) {
    addLocalAddress(
        std::move(localAddr),
        wrapUdpSocketMaker(std::cref(socketMaker)),
        metaRoceBindToPort,
        entry);
  }

  [[nodiscard]] bool hasLocalAddress(const folly::IPAddress& addr) const;

  // Waits out callbacks running on every reader thread, so a caller that
  // removed a QP from the map can destroy it without racing a reader thread.
  // Does not wait for deliveries deferred to a modifier's timer thread, which
  // are quiesced only when the channel closes. Call from off the reader
  // threads.
  void drainInFlightReceives();

  // Test-only: a reader's EventBase, so tests can run callbacks on a reader
  // thread or synchronize with drainInFlightReceives().
  folly::EventBase& readerEventBaseForTest(size_t index = 0) {
    return readerThreads_[index].evb;
  }

 private:
  // Owns one receive channel per local address.
  struct ReaderThread {
    folly::EventBase evb;
    std::thread thread;
    std::vector<std::unique_ptr<WireChannel>> sockets;
  };

  void createSocketForAddress(
      ReaderThread& reader,
      folly::IPAddress localAddr,
      const DatagramSocketMaker& socketMaker,
      uint16_t metaRoceBindToPort,
      const ibv_gid_entry& entry);

  Receiver& receiver_;
  std::vector<folly::IPAddress> localAddrs_;
  // An EventBase cannot be moved and a deque never relocates; [0] always
  // exists.
  std::deque<ReaderThread> readerThreads_;
};

} // namespace libsoftmetaroce
