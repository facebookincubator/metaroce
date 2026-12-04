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

#include <libsoftmetaroce/SocketReceiveLoop.h>

#include <folly/system/ThreadName.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <libsoftmetaroce/EgressProfile.h>
#include <libsoftmetaroce/WireChannelFactory.h>
#include <algorithm>
#include <atomic>
#include <exception>
#include <fstream>
#include <string_view>

DECLARE_uint32(libsoftmetaroce_socket_rcvbuf);

DEFINE_uint32(
    libsoftmetaroce_recv_threads,
    1,
    "Number of receive threads. Each binds one SO_REUSEPORT socket per local "
    "GID on the shared MetaRoCE port, and the kernel load-balances a GID's "
    "datagrams across the threads by 4-tuple so recvmsg/CRC/parse run in "
    "parallel; 1 (default) is a single receive thread. Each QP's cross-flow "
    "receive state is guarded by a per-QP lock.");
static bool validateRecvThreads(const char* /*name*/, uint32_t value) {
  return value >= 1;
}
DEFINE_validator(libsoftmetaroce_recv_threads, &validateRecvThreads);

DEFINE_uint32(
    libsoftmetaroce_socket_max_reads_per_event,
    0,
    "Datagrams to drain from a receive socket per event-loop wakeup. 0 means "
    "drain until EAGAIN. folly's AsyncUDPSocket defaults to 1, which caps "
    "receive throughput at the event-loop iteration rate (one epoll round-trip "
    "per packet) regardless of available CPU.");
// AsyncUDPSocket::setMaxReadsPerEvent takes a uint16_t, so reject values that
// would silently wrap when narrowed (e.g. 65536 -> 0 = "drain until EAGAIN")
// rather than apply a surprising cap.
static bool validateMaxReadsPerEvent(const char* /*name*/, uint32_t value) {
  return value <= 0xFFFFu;
}
DEFINE_validator(
    libsoftmetaroce_socket_max_reads_per_event,
    &validateMaxReadsPerEvent);

namespace libsoftmetaroce {

namespace {
std::atomic<uint32_t> nextReaderId{0};

// net.core.rmem_default: the SO_RCVBUF a fresh socket gets. 0 if unreadable,
// so the caller falls back to always raising the buffer.
int systemDefaultRcvBuf() {
  static const int bytes = [] {
    std::ifstream f("/proc/sys/net/core/rmem_default");
    int b = 0;
    return (f >> b) ? b : 0;
  }();
  return bytes;
}

std::string_view socketKindName(SocketKind kind) {
  switch (kind) {
    case SocketKind::UDP:
      return "UDP";
    case SocketKind::RAW:
      return "RAW";
  }
  return "unknown"; // unreachable; satisfies -Wreturn-type
}
} // namespace

SocketReceiveLoop::SocketReceiveLoop(
    std::vector<folly::IPAddress> localAddrs,
    Receiver& receiver,
    const DatagramSocketMaker& socketMaker,
    const uint16_t metaRoceBindToPort,
    const ibv_gid_entry& gidEntry)
    : receiver_(receiver), localAddrs_{std::move(localAddrs)} {
  const uint32_t numReaders = FLAGS_libsoftmetaroce_recv_threads;
  for (uint32_t i = 0; i < numReaders; ++i) {
    readerThreads_.emplace_back();
  }
  for (auto& reader : readerThreads_) {
    for (const auto& localAddr : localAddrs_) {
      createSocketForAddress(
          reader, localAddr, socketMaker, metaRoceBindToPort, gidEntry);
    }
  }
  try {
    for (auto& reader : readerThreads_) {
      auto name = "lsmrRecv" +
          std::to_string(nextReaderId.fetch_add(1, std::memory_order_relaxed));
      reader.thread = std::thread([r = &reader, name = std::move(name)]() {
        folly::setThreadName(name);
        r->evb.loopForever();
      });
    }
  } catch (...) {
    // A throw mid-startup (e.g. thread-resource exhaustion) would unwind the
    // constructor with already-started joinable threads, whose destructors call
    // std::terminate. Stop and join the ones started so far before propagating.
    for (auto& reader : readerThreads_) {
      if (reader.thread.joinable()) {
        reader.evb.terminateLoopSoon();
        reader.thread.join();
      }
    }
    throw;
  }
}

SocketReceiveLoop::SocketReceiveLoop(
    folly::IPAddress localAddr,
    Receiver& receiver,
    const DatagramSocketMaker& socketMaker,
    const uint16_t metaRoceBindToPort,
    const ibv_gid_entry& gidEntry)
    : SocketReceiveLoop(
          std::vector<folly::IPAddress>{std::move(localAddr)},
          receiver,
          socketMaker,
          metaRoceBindToPort,
          gidEntry) {}

SocketReceiveLoop::~SocketReceiveLoop() {
  for (auto& reader : readerThreads_) {
    reader.evb.runInEventBaseThreadAndWait([&]() {
      for (auto& ownedSocket : reader.sockets) {
        WireChannel& socket = *CHECK_NOTNULL(ownedSocket.get());
        socket.pauseRead();
        socket.close();
      }
      reader.evb.terminateLoopSoon();
    });
  }
  for (auto& reader : readerThreads_) {
    if (reader.thread.joinable()) {
      reader.thread.join();
    }
  }
}

void SocketReceiveLoop::createSocketForAddress(
    ReaderThread& reader,
    folly::IPAddress localAddr,
    const DatagramSocketMaker& socketMaker,
    const uint16_t metaRoceBindToPort,
    const ibv_gid_entry& entry) {
  auto ownedSocket = makeWireChannel(&reader.evb, entry, socketMaker);
  // makeWireChannel throws instead of returning null.
  auto& socket = *CHECK_NOTNULL(ownedSocket.get());
  // Read ToS from MSG_ERRQUEUE for received packets. This must come before
  // bind(). This allows reading ECN marks; we do not write on this socket.
  socket.setRecvTos(true);
  // Bind several reader sockets to the same port so the kernel load-balances
  // datagrams across them by 4-tuple. Must precede bind().
  if (readerThreads_.size() > 1) {
    socket.setReusePort(true);
  }
  // Raise SO_RCVBUF to the target; leaves it alone if the default is known to
  // be larger.
  const uint32_t desiredRcvBuf = FLAGS_libsoftmetaroce_socket_rcvbuf;
  if (desiredRcvBuf > 0 &&
      systemDefaultRcvBuf() < 2 * static_cast<int64_t>(desiredRcvBuf)) {
    socket.setRcvBuf(static_cast<int>(desiredRcvBuf));
  }
  // Drain multiple datagrams per wakeup instead of folly's one-per-event
  // default, so the receive rate is not pinned to the event-loop iteration
  // rate while CPU sits idle.
  socket.setMaxReadsPerEvent(
      static_cast<uint16_t>(FLAGS_libsoftmetaroce_socket_max_reads_per_event));
  try {
    socket.bind(folly::SocketAddress(localAddr, metaRoceBindToPort));
  } catch (...) {
    LOG(ERROR) << "Exception when binding receiver socket to " << localAddr
               << ":" << metaRoceBindToPort << ". "
               << "Maybe there is another MetaRoCE implementation running.";
    throw;
  }
  // socket buffer size is set during bind(), check actual size
  socket.checkRcvBuf();
  socket.setRxZeroChksum6(true);
  socket.resumeRead(
      [this, localAddr, entry](std::unique_ptr<IngressPacket> ingressPacket) {
        receiver_.onPacket(std::move(ingressPacket), localAddr, entry);
      });
  LOG(INFO)
      << "Receiver listening on " << localAddr << " ("
      << socketKindName(
             defaultEgressRegistry().getProfile(entry.gid_type).socketKind)
      << ")";
  reader.sockets.push_back(std::move(ownedSocket));
}

void SocketReceiveLoop::addLocalAddress(
    folly::IPAddress localAddr,
    const DatagramSocketMaker& socketMaker,
    const uint16_t metaRoceBindToPort,
    const ibv_gid_entry& entry) {
  if (hasLocalAddress(localAddr)) {
    LOG(INFO) << "Receiver already listening on " << localAddr;
    return;
  }
  std::exception_ptr ex;
  size_t created = 0;
  for (auto& reader : readerThreads_) {
    reader.evb.runInEventBaseThreadAndWait([&, socketMaker]() {
      try {
        createSocketForAddress(
            reader, localAddr, socketMaker, metaRoceBindToPort, entry);
      } catch (...) {
        ex = std::current_exception();
      }
    });
    if (ex) {
      break;
    }
    ++created;
  }
  if (ex) {
    // Roll back the sockets already bound on earlier readers so a failed add
    // releases what it partially bound, keeping readers all-or-nothing and a
    // retry clean.
    for (size_t i = 0; i < created; ++i) {
      auto& reader = readerThreads_[i];
      reader.evb.runInEventBaseThreadAndWait([&reader]() {
        reader.sockets.back()->pauseRead();
        reader.sockets.back()->close();
        reader.sockets.pop_back();
      });
    }
    std::rethrow_exception(ex);
  }
  localAddrs_.push_back(localAddr);
}

bool SocketReceiveLoop::hasLocalAddress(const folly::IPAddress& addr) const {
  return std::find(localAddrs_.begin(), localAddrs_.end(), addr) !=
      localAddrs_.end();
}

void SocketReceiveLoop::drainInFlightReceives() {
  // A round-trip through every reader EventBase finishes only after callbacks
  // already running on those threads return.
  for (auto& reader : readerThreads_) {
    // Must run off the reader threads: runInEventBaseThreadAndWait would
    // otherwise block waiting on the very thread it needs to run the drain.
    CHECK(!reader.evb.inRunningEventBaseThread());
    reader.evb.runInEventBaseThreadAndWait([] {});
  }
}

} // namespace libsoftmetaroce
