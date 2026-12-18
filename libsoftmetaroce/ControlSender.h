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
#include <folly/IPAddress.h>
#include <folly/SocketAddress.h>
#include <folly/Synchronized.h>
#include <folly/Utility.h>
#include <folly/container/F14Map.h>
#include <folly/io/async/AsyncUDPSocket.h>
#include <folly/io/async/EventBase.h>
#include <infiniband/verbs.h>
#include <libsoftmetaroce/SourcePortCounter.h>
#include <libsoftmetaroce/WireChannel.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <libsoftmetaroce/codec/Packet.h>
#include <functional>
#include <memory>
#include <mutex>

namespace libsoftmetaroce {

// Thread-safe synchronous sender for outbound pings and stateless receiver
// replies (NAK, HRNR, ping response), pooling one send-only wire channel per
// local address.
class ControlSender : public folly::NonCopyableNonMovable {
 public:
  explicit ControlSender(DatagramSocketMaker socketMaker);

  // Creates and binds the send-only channel for localAddr if it does not yet
  // exist. Throws if channel creation or binding fails.
  void prepareChannel(
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& entry = ibv_gid_entry{});

  // Sends packet to dest from the send-only channel bound to localAddr,
  // creating and binding that channel on first use. Throws if channel creation
  // or binding fails; otherwise returns WireChannel::write()'s result.
  ssize_t send(
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& entry,
      const folly::SocketAddress& dest,
      std::unique_ptr<Packet> packet);

  // Logs send failures instead of propagating them.
  void sendReply(
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& entry,
      const folly::SocketAddress& dest,
      std::unique_ptr<Packet> reply) noexcept;

  // Returns a callback forwarding to sendReply(). This object must outlive the
  // callback.
  folly::Function<void(
      const folly::IPAddress&,
      const ibv_gid_entry&,
      const folly::SocketAddress&,
      std::unique_ptr<Packet>)>
  makeReplySender();

 private:
  struct ChannelPool {
    folly::F14FastMap<folly::IPAddress, std::unique_ptr<WireChannel>> channels;
    SourcePortCounter sourcePorts;
  };
  using LockedChannelPool =
      folly::Synchronized<ChannelPool, std::mutex>::LockedPtr;

  WireChannel& getChannelForAddress(
      LockedChannelPool& pool,
      const folly::IPAddress& localAddr,
      const ibv_gid_entry& entry);

  const DatagramSocketMaker socketMaker_;
  // EventBase for channel construction (not looped; WireChannel::write() is
  // synchronous). Declared before channels_ so channels are destroyed first.
  folly::EventBase evb_;
  folly::Synchronized<ChannelPool, std::mutex> channels_;
};

} // namespace libsoftmetaroce
