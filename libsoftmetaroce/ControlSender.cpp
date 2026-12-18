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

#include <libsoftmetaroce/ControlSender.h>
#include <libsoftmetaroce/Ecn.h>
#include <libsoftmetaroce/WireChannelFactory.h>

#include <folly/String.h>
#include <glog/logging.h>
#include <cerrno>
#include <exception>

namespace libsoftmetaroce {

ControlSender::ControlSender(DatagramSocketMaker socketMaker)
    : socketMaker_(std::move(socketMaker)) {}

folly::Function<void(
    const folly::IPAddress&,
    const ibv_gid_entry&,
    const folly::SocketAddress&,
    std::unique_ptr<Packet>)>
ControlSender::makeReplySender() {
  return [this](
             const folly::IPAddress& localAddr,
             const ibv_gid_entry& gidEntry,
             const folly::SocketAddress& dest,
             std::unique_ptr<Packet> reply) {
    sendReply(localAddr, gidEntry, dest, std::move(reply));
  };
}

WireChannel& ControlSender::getChannelForAddress(
    LockedChannelPool& pool,
    const folly::IPAddress& localAddr,
    const ibv_gid_entry& entry) {
  if (auto it = pool->channels.find(localAddr); it != pool->channels.end()) {
    // Only non-null channels are inserted below.
    return *CHECK_NOTNULL(it->second.get());
  }

  auto channel = makeWireChannel(&evb_, entry, socketMaker_);
  // makeWireChannel throws instead of returning null.
  WireChannel& channelRef = *CHECK_NOTNULL(channel.get());

  pool->sourcePorts.bindNext(channelRef, localAddr);
  channelRef.setDontFragment();
  // Control shares the ACK traffic class.
  channelRef.setTosOrTrafficClass(
      static_cast<uint8_t>((FLAGS_libsoftmetaroce_ack_dscp << 2) | kEcnECT0));
  channelRef.setEsunCos(
      static_cast<uint8_t>(FLAGS_libsoftmetaroce_esun_ack_cos));
  pool->channels.emplace(localAddr, std::move(channel));
  LOG(INFO) << "ControlSender channel created on " << localAddr;

  return channelRef;
}

void ControlSender::prepareChannel(
    const folly::IPAddress& localAddr,
    const ibv_gid_entry& entry) {
  auto pool = channels_.lock();
  getChannelForAddress(pool, localAddr, entry);
}

ssize_t ControlSender::send(
    const folly::IPAddress& localAddr,
    const ibv_gid_entry& entry,
    const folly::SocketAddress& dest,
    std::unique_ptr<Packet> packet) {
  auto pool = channels_.lock();
  WireChannel& channel = getChannelForAddress(pool, localAddr, entry);
  return channel.write(dest, std::move(packet));
}

void ControlSender::sendReply(
    const folly::IPAddress& localAddr,
    const ibv_gid_entry& entry,
    const folly::SocketAddress& dest,
    std::unique_ptr<Packet> reply) noexcept {
  try {
    const ssize_t ret = send(localAddr, entry, dest, std::move(reply));
    if (ret <= 0) {
      LOG_FIRST_N(WARNING, 10)
          << "Failed to send reply from " << localAddr << " to " << dest << ": "
          << folly::errnoStr(errno);
    }
  } catch (const std::exception& ex) {
    LOG_FIRST_N(WARNING, 10) << "Failed to send reply from " << localAddr
                             << " to " << dest << ": " << ex.what();
  }
}

} // namespace libsoftmetaroce
