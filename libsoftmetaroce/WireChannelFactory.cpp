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

#include <fmt/core.h>
#include <net/if.h>
#include <libsoftmetaroce/EgressProfile.h>
#include <libsoftmetaroce/RawDatagramSocket.h>
#include <libsoftmetaroce/UdpDatagramSocket.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <stdexcept>

namespace libsoftmetaroce {

DatagramSocketMaker wrapUdpSocketMaker(UdpSocketMaker udpSocketMaker) {
  return [udpSocketMaker = std::move(udpSocketMaker)](
             folly::EventBase* evb) -> DatagramSocketWithModifier {
    auto [udpSocket, modifier] = udpSocketMaker(evb);
    return {
        std::make_unique<UdpDatagramSocket>(std::move(udpSocket)),
        std::move(modifier)};
  };
}

DatagramSocketMaker defaultUdpDatagramSocketMaker() {
  return [](folly::EventBase* evb) -> DatagramSocketWithModifier {
    return {
        std::make_unique<UdpDatagramSocket>(
            std::make_unique<folly::AsyncUDPSocket>(evb)),
        nullptr};
  };
}

std::unique_ptr<WireChannel> makeWireChannel(
    folly::EventBase* evb,
    const ibv_gid_entry& entry,
    const DatagramSocketMaker& datagramSocketMaker) {
  const auto profile = defaultEgressRegistry().getProfile(entry.gid_type);

  char ifName[IF_NAMESIZE]{};
  if (profile.socketKind == SocketKind::RAW) {
    if (!if_indextoname(entry.ndev_ifindex, ifName)) {
      throw std::runtime_error(
          fmt::format(
              "if_indextoname failed for ifindex {}", entry.ndev_ifindex));
    }
  } else if (profile.socketKind != SocketKind::UDP) {
    // Guards a SocketKind added later that this factory does not yet assemble.
    throw std::runtime_error(
        fmt::format(
            "unhandled SocketKind {} for gid_type {}",
            static_cast<int>(profile.socketKind),
            entry.gid_type));
  }

  auto encapsulation = profile.makeEncapsulation(entry);
  auto codec = profile.makeCodec();
  if (!encapsulation) {
    throw std::runtime_error(
        fmt::format("no encapsulation for gid_type {}", entry.gid_type));
  }
  if (!codec) {
    throw std::runtime_error(
        fmt::format("no codec for gid_type {}", entry.gid_type));
  }

  if (profile.socketKind == SocketKind::RAW) {
    auto* rawEncapsulation =
        dynamic_cast<RawEncapsulation*>(encapsulation.get());
    if (!rawEncapsulation) {
      throw std::runtime_error("raw profile requires a RawEncapsulation");
    }
    if (!profile.rawEthertype) {
      throw std::runtime_error(
          fmt::format(
              "raw profile for gid_type {} has no EtherType", entry.gid_type));
    }
    const auto ethertype = *profile.rawEthertype;
    // The socket borrows the encapsulation moved in below; member order
    // destroys the socket first.
    auto datagramSocket = std::make_unique<RawDatagramSocket>(
        std::make_unique<RawEthernetSocket>(evb, ifName, ethertype),
        rawEncapsulation,
        ethertype);
    return std::make_unique<WireChannel>(
        evb,
        std::move(datagramSocket),
        std::move(encapsulation),
        std::move(codec));
  }

  auto [datagramSocket, modifier] = datagramSocketMaker(evb);
  if (!datagramSocket) {
    throw std::invalid_argument(
        "datagramSocketMaker returned a null DatagramSocket");
  }
  return std::make_unique<WireChannel>(
      evb,
      std::move(datagramSocket),
      std::move(encapsulation),
      std::move(codec),
      std::move(modifier));
}

std::unique_ptr<WireChannel> makeWireChannel(
    folly::EventBase* evb,
    const ibv_gid_entry& entry,
    const UdpSocketMaker& udpSocketMaker) {
  return makeWireChannel(
      evb, entry, wrapUdpSocketMaker(std::cref(udpSocketMaker)));
}

bool validateMtuForEntry(const ibv_gid_entry& entry, uint16_t mtu) {
  return defaultEgressRegistry().validateMtu(entry, mtu);
}

} // namespace libsoftmetaroce
