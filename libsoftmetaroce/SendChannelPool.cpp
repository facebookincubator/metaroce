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
#include <libsoftmetaroce/EgressProfile.h>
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
    DatagramSocketMaker socketMaker,
    bool parallelSend)
    : socketMaker_{std::move(socketMaker)}, parallelSend_{parallelSend} {}

SendChannelPool::~SendChannelPool() {
  // Channel creation populates both per-CoS entries or throws.
  const uint16_t channelCount = channelAssignment_.lock()->channelCount;
  for (uint16_t channelId = 0; channelId < channelCount; ++channelId) {
    // Installed only by createChannelWithLocalAddr, from a throwing factory.
    CHECK_NOTNULL(channels_[channelId].data.get())->close();
    CHECK_NOTNULL(channels_[channelId].ack.get())->close();
  }
}

SendChannelPool::ChannelKey SendChannelPool::makeChannelKey(
    const folly::IPAddress& localAddr,
    const ibv_gid_entry& entry) {
  const uint32_t resolvedGidType =
      defaultEgressRegistry().resolveGidType(entry.gid_type);
  const uint32_t ifindex =
      resolvedGidType == kGidTypeMetaRoceUdp ? 0u : entry.ndev_ifindex;
  return ChannelKey{localAddr, resolvedGidType, ifindex};
}

uint16_t SendChannelPool::selectChannelId(
    const folly::IPAddress& localAddr,
    const ibv_gid_entry& entry) {
  const ChannelKey key = makeChannelKey(localAddr, entry);
  // Channel creation/selection can run concurrently (verbs-thread setup vs
  // retx-timer repath), so serialize the whole check-then-create/select.
  auto assignment = channelAssignment_.lock();
  if (hasRoomForChannel(assignment)) {
    return createChannelWithLocalAddr(assignment, key, entry);
  }
  return selectNextChannelId(findAddressChannels(assignment, key));
}

std::optional<uint16_t> SendChannelPool::trySelectChannelId(
    const folly::IPAddress& localAddr,
    const ibv_gid_entry& entry) {
  const ChannelKey key = makeChannelKey(localAddr, entry);
  auto assignment = channelAssignment_.lock();
  if (auto* const existing = findAddressChannelsOrNull(assignment, key)) {
    return selectNextChannelId(*existing);
  }
  if (!hasRoomForChannel(assignment)) {
    LOG_FIRST_N(WARNING, 10)
        << "No send channel available for " << localAddr << " (gid_type "
        << key.resolvedGidType << ", ifindex " << entry.ndev_ifindex
        << ") and pool is at capacity";
    return std::nullopt;
  }
  try {
    return createChannelWithLocalAddr(assignment, key, entry);
  } catch (const std::exception& ex) {
    LOG_FIRST_N(WARNING, 10) << "Unable to create send channel for "
                             << localAddr << ": " << ex.what();
    return std::nullopt;
  }
}

void SendChannelPool::setMaxChannels(size_t maxChannels) {
  auto assignment = channelAssignment_.lock();
  assignment->maxChannels =
      std::clamp<size_t>(maxChannels, 1, static_cast<size_t>(kMaxChannels));
}

bool SendChannelPool::hasRoomForChannel(
    const LockedChannelAssignment& assignment) const {
  return assignment->channelCount <
      std::min<size_t>(assignment->maxChannels, kMaxChannels);
}

folly::IPAddress SendChannelPool::getAddressFromChannelId(
    const uint16_t channelId) {
  auto assignment = channelAssignment_.lock();
  return getAddressChannelsFromChannelId(assignment, channelId).key.localAddr;
}

uint16_t SendChannelPool::getAlternateChannel(const uint16_t channelId) {
  return getAlternateChannelImpl(channelId, EgressPacket::Kind::Data);
}

uint16_t SendChannelPool::getAlternateAckChannel(const uint16_t channelId) {
  return getAlternateChannelImpl(channelId, EgressPacket::Kind::Ack);
}

uint16_t SendChannelPool::getAlternateChannelImpl(
    const uint16_t channelId,
    EgressPacket::Kind kind) {
  auto assignment = channelAssignment_.lock();
  CHECK_LT(channelId, assignment->channelCount) << "channel id out of range";
  // Channel creation populates both per-CoS entries or throws.
  auto& channel = *CHECK_NOTNULL(channelForKind(channels_[channelId], kind));
  // A raw transport has no UDP source port to vary.
  if (channel.isRaw()) {
    return channelId;
  }
  auto& byAddress = getAddressChannelsFromChannelId(assignment, channelId);
  if (byAddress.channelIds.size() < 2) {
    if (!hasRoomForChannel(assignment)) {
      return channelId;
    }
    const auto key = byAddress.key;
    const auto gid = byAddress.firstGid;
    return createChannelWithLocalAddr(assignment, key, gid);
  }
  uint16_t nextChannelId = selectNextChannelId(byAddress);
  if (nextChannelId == channelId) {
    nextChannelId = selectNextChannelId(byAddress);
  }
  return nextChannelId;
}

SendChannelPool::AddressChannels&
SendChannelPool::getAddressChannelsFromChannelId(
    LockedChannelAssignment& assignment,
    uint16_t channelId) {
  CHECK_LT(channelId, assignment->channelCount)
      << "No address found for channel ID " << channelId;
  const uint16_t addressIdx = assignment->addressIdxByChannel[channelId];
  // createChannelWithLocalAddr records a valid index for every channelId.
  CHECK_LT(addressIdx, assignment->addressChannels.size());
  return assignment->addressChannels[addressIdx];
}

SendChannelPool::AddressChannels* FOLLY_NULLABLE
SendChannelPool::findAddressChannelsOrNull(
    LockedChannelAssignment& assignment,
    const ChannelKey& key) {
  const auto it = std::ranges::find(
      assignment->addressChannels, key, &AddressChannels::key);
  return it == assignment->addressChannels.end() ? nullptr : &*it;
}

SendChannelPool::AddressChannels& SendChannelPool::findAddressChannels(
    LockedChannelAssignment& assignment,
    const ChannelKey& key) {
  if (auto* const found = findAddressChannelsOrNull(assignment, key)) {
    return *found;
  }
  throw std::length_error(
      "No sockets available for address " + key.localAddr.str() +
      " and no more sockets can be created.");
}

uint16_t SendChannelPool::selectNextChannelId(AddressChannels& byAddress) {
  // createChannelWithLocalAddr inserts at least one channel id per address.
  CHECK_LT(byAddress.nextReuseIdx, byAddress.channelIds.size());
  const uint16_t channelId = byAddress.channelIds[byAddress.nextReuseIdx];
  byAddress.nextReuseIdx =
      (byAddress.nextReuseIdx + 1) % byAddress.channelIds.size();
  return channelId;
}

uint16_t SendChannelPool::createChannelWithLocalAddr(
    LockedChannelAssignment& assignment,
    const ChannelKey& key,
    const ibv_gid_entry& entry) {
  // The caller checked hasRoomForChannel() under this lock; channels_ is fixed
  // storage.
  CHECK_LT(assignment->channelCount, kMaxChannels);
  // Store the channel pair and track which address it's bound to. channelId is
  // the new entry's index; entries are never removed.
  const uint16_t channelId = assignment->channelCount;
  channels_[channelId] =
      makeChannelPair(assignment->sourcePorts, key.localAddr, entry);
  ++assignment->channelCount;
  const auto it = std::ranges::find(
      assignment->addressChannels, key, &AddressChannels::key);
  if (it == assignment->addressChannels.end()) {
    assignment->addressIdxByChannel[channelId] =
        static_cast<uint16_t>(assignment->addressChannels.size());
    assignment->addressChannels.push_back(
        AddressChannels{key, entry, {channelId}, 0});
  } else {
    assignment->addressIdxByChannel[channelId] =
        static_cast<uint16_t>(it - assignment->addressChannels.begin());
    it->channelIds.push_back(channelId);
  }
  return channelId;
}

SendChannelPool::PerCosChannels SendChannelPool::makeChannelPair(
    SourcePortCounter& sourcePorts,
    const folly::IPAddress& localAddr,
    const ibv_gid_entry& entry) {
  auto makeChannel = [&](uint8_t dscp, uint8_t esunCos) {
    auto owned = makeWireChannel(&evb_, entry, socketMaker_);
    // makeWireChannel throws instead of returning null.
    auto& channel = *CHECK_NOTNULL(owned.get());
    channel.sizeSndBufBeforeBind();
    sourcePorts.bindNext(channel, localAddr);
    channel.checkSndBuf();
    if (FLAGS_libsoftmetaroce_dont_fragment) {
      channel.setDontFragment();
    }
    // Place the DSCP code point in the upper 6 bits of the TOS byte and
    // OR in ECT(0) in the lower 2 (ECN) bits to keep the channel
    // ECN-capable. No-op for raw Ethernet, which has no IP TOS.
    channel.setTosOrTrafficClass(static_cast<uint8_t>((dscp << 2) | kEcnECT0));
    channel.setEsunCos(esunCos);
    // Under parallel send, consumers sharing this channel serialize on its
    // own write mutex.
    if (parallelSend_) {
      channel.enableWriteMutex();
    }
    return owned;
  };

  return PerCosChannels{
      .data = makeChannel(
          static_cast<uint8_t>(FLAGS_libsoftmetaroce_data_dscp),
          static_cast<uint8_t>(FLAGS_libsoftmetaroce_esun_data_cos)),
      .ack = makeChannel(
          static_cast<uint8_t>(FLAGS_libsoftmetaroce_ack_dscp),
          static_cast<uint8_t>(FLAGS_libsoftmetaroce_esun_ack_cos)),
  };
}

} // namespace libsoftmetaroce
