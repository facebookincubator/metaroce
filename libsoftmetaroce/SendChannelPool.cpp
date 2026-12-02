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

#include <libsoftmetaroce/SendChannelPool.h>

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <libsoftmetaroce/Ecn.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <algorithm>
#include <stdexcept>

DEFINE_bool(
    libsoftmetaroce_dont_fragment,
    false,
    "Disable fragmentation and ignore path MTU "
    "updates (IP_PMTUDISC_PROBE / IPV6_PMTUDISC_PROBE).");

namespace libsoftmetaroce {

SendChannelPool::SendChannelPool(
    std::function<std::pair<
        std::unique_ptr<folly::AsyncUDPSocket>,
        std::unique_ptr<Modifier>>(folly::EventBase*)> socketMaker,
    bool parallelSend)
    : socketMaker_{std::move(socketMaker)}, parallelSend_{parallelSend} {}

SendChannelPool::~SendChannelPool() {
  // Socket creation populates both per-CoS entries or throws.
  const uint16_t socketCount = socketAssignment_.lock()->socketCount;
  for (uint16_t socketId = 0; socketId < socketCount; ++socketId) {
    // Installed only by createSocketWithLocalAddr, from a throwing factory.
    CHECK_NOTNULL(sockets_[socketId].data.get())->close();
    CHECK_NOTNULL(sockets_[socketId].ack.get())->close();
  }
}

uint16_t SendChannelPool::getSocketIdFromAddress(
    const folly::IPAddress& localAddr,
    const ibv_gid_entry& entry) {
  // Socket creation/selection can run concurrently (verbs-thread setup vs
  // retx-timer repath), so serialize the whole check-then-create/select.
  auto assignment = socketAssignment_.lock();
  if (hasRoomForSocket(assignment)) {
    return createSocketWithLocalAddr(assignment, localAddr, entry);
  }
  return getLeastUsedSocketId(assignment, localAddr);
}

void SendChannelPool::setSocketLimit(size_t limit) {
  auto assignment = socketAssignment_.lock();
  assignment->maxSockets =
      std::clamp<size_t>(limit, 1, static_cast<size_t>(kMaxNumSockets));
}

bool SendChannelPool::hasRoomForSocket(
    const LockedSocketAssignment& assignment) const {
  return assignment->socketCount <
      std::min<size_t>(assignment->maxSockets, kMaxNumSockets);
}

folly::IPAddress SendChannelPool::getAddressFromSocketId(
    const uint16_t socketId) {
  const auto assignment = socketAssignment_.lock();
  return getAddressFromSocketIdLocked(assignment, socketId);
}

uint16_t SendChannelPool::getAlternateSocket(const uint16_t socketId) {
  return getAlternateSocketImpl(socketId, EgressPacket::Kind::Data);
}

uint16_t SendChannelPool::getAlternateAckSocket(const uint16_t socketId) {
  return getAlternateSocketImpl(socketId, EgressPacket::Kind::Ack);
}

uint16_t SendChannelPool::getAlternateSocketImpl(
    const uint16_t socketId,
    EgressPacket::Kind kind) {
  auto assignment = socketAssignment_.lock();
  CHECK_LT(socketId, assignment->socketCount) << "socket id out of range";
  // Socket creation populates both per-CoS entries or throws.
  auto& socket = *CHECK_NOTNULL(socketForKind(sockets_[socketId], kind));
  // A raw transport has no UDP source port to vary.
  if (socket.getSocket() == nullptr) {
    return socketId;
  }
  const folly::IPAddress& localAddr =
      getAddressFromSocketIdLocked(assignment, socketId);
  const auto it = assignment->localAddrToSocketIds.find(localAddr);
  CHECK(it != assignment->localAddrToSocketIds.end())
      << "socket has no registered address";
  const auto& ids = it->second;
  auto next = ids.find(socketId);
  CHECK(next != ids.end()) << "socket id not registered under its address";
  if (++next == ids.end()) {
    next = ids.begin();
  }
  if (*next != socketId) {
    return *next;
  }
  if (!hasRoomForSocket(assignment)) {
    return socketId;
  }
  return createSocketWithLocalAddr(assignment, localAddr, ibv_gid_entry{});
}

const folly::IPAddress& SendChannelPool::getAddressFromSocketIdLocked(
    const LockedSocketAssignment& assignment,
    const uint16_t socketId) {
  for (const auto& [addr, socketIds] : assignment->localAddrToSocketIds) {
    if (socketIds.find(socketId) != socketIds.end()) {
      return addr;
    }
  }
  LOG(FATAL) << "getAddressFromSocketId: no address found for socket ID "
             << socketId;
}

uint16_t SendChannelPool::getLeastUsedSocketId(
    LockedSocketAssignment& assignment,
    const folly::IPAddress& localAddr) {
  auto it = assignment->localAddrToSocketIds.find(localAddr);
  if (it == assignment->localAddrToSocketIds.end()) {
    throw std::length_error(
        "No sockets available for address " + localAddr.str() +
        " and no more sockets can be created.");
  }
  // Iterate over the set of socket ids for the given address and find the
  // one with the lowest frequency
  uint16_t leastUsedSocketId = *it->second.begin();
  for (auto socketId : it->second) {
    if (assignment->flowsPerSocket[socketId] <
        assignment->flowsPerSocket[leastUsedSocketId]) {
      leastUsedSocketId = socketId;
    }
  }
  // Increment the frequency of the least used socket id
  assignment->flowsPerSocket[leastUsedSocketId]++;
  return leastUsedSocketId;
}

uint16_t SendChannelPool::createSocketWithLocalAddr(
    LockedSocketAssignment& assignment,
    folly::IPAddress localAddr,
    const ibv_gid_entry& entry) {
  // The caller checked hasRoomForSocket() under this lock; sockets_ is fixed
  // storage.
  CHECK_LT(assignment->socketCount, kMaxNumSockets);
  auto makeSocket = [&](uint8_t dscp, uint8_t esunCos) {
    auto owned = makeWireChannel(&evb_, entry, socketMaker_);
    // makeWireChannel throws instead of returning null.
    auto& socket = *CHECK_NOTNULL(owned.get());
    socket.sizeSndBufBeforeBind();
    assignment->sourcePorts.bindNext(socket, localAddr);
    socket.checkSndBuf();
    if (FLAGS_libsoftmetaroce_dont_fragment) {
      socket.setDontFragment();
    }
    // Place the DSCP code point in the upper 6 bits of the TOS byte and
    // OR in ECT(0) in the lower 2 (ECN) bits to keep the socket
    // ECN-capable. No-op for raw Ethernet, which has no IP TOS.
    socket.setTosOrTrafficClass(static_cast<uint8_t>((dscp << 2) | kEcnECT0));
    socket.setEsunCos(esunCos);
    // Under parallel send, consumers sharing this socket serialize on its
    // own write mutex.
    if (parallelSend_) {
      socket.enableWriteMutex();
    }
    return owned;
  };

  PerCosSockets perCosSockets{
      .data = makeSocket(
          static_cast<uint8_t>(FLAGS_libsoftmetaroce_data_dscp),
          static_cast<uint8_t>(FLAGS_libsoftmetaroce_esun_data_cos)),
      .ack = makeSocket(
          static_cast<uint8_t>(FLAGS_libsoftmetaroce_ack_dscp),
          static_cast<uint8_t>(FLAGS_libsoftmetaroce_esun_ack_cos)),
  };

  // Store the socket pair and track which address it's bound to. socketId is
  // the new entry's index; entries are never removed.
  uint16_t socketId = assignment->socketCount;
  sockets_[socketId] = std::move(perCosSockets);
  ++assignment->socketCount;
  assignment->flowsPerSocket[socketId] = 1;
  assignment->localAddrToSocketIds[localAddr].insert(socketId);
  return socketId;
}

} // namespace libsoftmetaroce
