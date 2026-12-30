////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/internal/endian.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/session.hpp"
#include "server/network/auth/scram.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::network {

// A stoppable session, as the registry sees it (Transport implements it).
class TransportBase {
 public:
  virtual void Stop() = 0;
  virtual void Terminate() { Stop(); }

  virtual ~TransportBase() = default;
};

class CancelToken final {
 public:
  CancelToken() = default;
  explicit CancelToken(std::weak_ptr<TransportBase> client)
    : _client{std::move(client)}, _has_client{true} {}

  void Enter(duckdb::ClientContext& context) ABSL_LOCKS_EXCLUDED(_mutex) {
    _role.store(ConnectionContext::Get(context).Session().LoggedIn().role,
                std::memory_order_relaxed);
    absl::MutexLock lock{&_mutex};
    _context = &context;
    if (_terminated) {
      _context->Terminate();
    }
  }
  void Leave() ABSL_LOCKS_EXCLUDED(_mutex) {
    absl::MutexLock lock{&_mutex};
    _context = nullptr;
  }
  void End() ABSL_LOCKS_EXCLUDED(_mutex) {
    absl::MutexLock lock{&_mutex};
    _context = nullptr;
    _client.reset();
  }

  void Cancel() ABSL_LOCKS_EXCLUDED(_mutex) {
    if (!_has_client) {
      return Terminate();
    }
    absl::MutexLock lock{&_mutex};
    if (_context) {
      _context->Interrupt();
    }
  }
  void Terminate() ABSL_LOCKS_EXCLUDED(_mutex) {
    std::shared_ptr<TransportBase> client;
    bool logged_in = false;
    {
      absl::MutexLock lock{&_mutex};
      _terminated = true;
      logged_in = static_cast<bool>(_context);
      client = _client.lock();
    }
    if (client) {
      logged_in ? client->Terminate() : client->Stop();
    }
    absl::MutexLock lock{&_mutex};
    if (_context) {
      _context->Terminate();
    }
  }

  catalog::Oid Role() const noexcept {
    return _role.load(std::memory_order_relaxed);
  }

 private:
  absl::Mutex _mutex;
  std::weak_ptr<TransportBase> _client ABSL_GUARDED_BY(_mutex);
  duckdb::ClientContext* _context ABSL_GUARDED_BY(_mutex) = nullptr;
  bool _terminated ABSL_GUARDED_BY(_mutex) = false;
  const bool _has_client = false;
  std::atomic<catalog::Oid> _role = 0;
};

// Maps the pid of a session to its CancelToken. The 64-bit key is split into
// the pid/secret halves sent in BackendKeyData; a CancelRequest must present
// both halves to match, so a guessed pid alone cannot cancel a query.
class CancelRegistry {
 public:
  uint64_t Register(const std::shared_ptr<CancelToken>& token) {
    bool terminating = false;
    uint64_t key = 0;
    for (bool first = true; key == 0; first = false) {
      std::array<uint8_t, sizeof(uint64_t)> entropy;
      SDB_IF_FAILURE("cancel_key_random_fails") { return 0; }
      if (!irs::pg::RandomBytes(entropy)) {
        return 0;
      }
      // The high 32 bits are the "pid" reported by pg_backend_pid() and sent
      // in BackendKeyData; PG pids are positive int32, so keep that half in
      // [1, INT32_MAX]. The low 32 bits stay the full-entropy secret.
      uint32_t pid = absl::big_endian::Load32(entropy.data()) & 0x7fffffffu;
      if (pid == 0) {
        pid = 1;
      }
      const uint32_t secret = absl::big_endian::Load32(entropy.data() + 4);
      absl::MutexLock lock{&_mu};
      SDB_IF_FAILURE("cancel_registry_reuse_pid") {
        if (first && !_tokens.empty()) {
          pid = _tokens.begin()->first;
        }
      }
      if (_tokens.try_emplace(pid, Entry{.secret = secret, .token = token})
            .second) {
        key = (static_cast<uint64_t>(pid) << 32) | secret;
        terminating = _terminating;
      }
    }
    if (terminating) {
      // Server shutdown already broadcast: this session raced past it.
      token->Terminate();
    }
    return key;
  }

  void Unregister(uint64_t key) {
    absl::MutexLock lock{&_mu};
    if (const auto it = Find(key); it != _tokens.end()) {
      _tokens.erase(it);
    }
  }

  void Cancel(uint64_t key) {
    std::shared_ptr<CancelToken> token;
    {
      absl::MutexLock lock{&_mu};
      if (const auto it = Find(key); it != _tokens.end()) {
        token = it->second.token;
      }
    }
    // Never hold the registry lock across Interrupt(): the token keeps the
    // target alive for the duration of the call.
    if (token) {
      token->Cancel();
    }
  }

  // Server shutdown: terminate every session. Latches, so a session
  // registering after the broadcast is terminated in Register().
  void TerminateAll() {
    std::vector<std::shared_ptr<CancelToken>> tokens;
    {
      absl::MutexLock lock{&_mu};
      _terminating = true;
      tokens.reserve(_tokens.size());
      for (const auto& [pid, entry] : _tokens) {
        tokens.push_back(entry.token);
      }
    }
    for (const auto& token : tokens) {
      token->Terminate();
    }
  }

  // Find by the pid half of the key alone (the high 32 bits sent in
  // BackendKeyData / reported by pg_backend_pid). Unlike Cancel(), this needs
  // no secret -- it backs the SQL pg_cancel_backend()/pg_terminate_backend(),
  // which check the caller's role against the backend's, not the cancel key.
  std::shared_ptr<CancelToken> FindByPid(uint32_t pid) {
    absl::MutexLock lock{&_mu};
    const auto it = _tokens.find(pid);
    return it == _tokens.end() ? nullptr : it->second.token;
  }

 private:
  struct Entry {
    uint32_t secret = 0;
    std::shared_ptr<CancelToken> token;
  };
  using Tokens = irs::containers::FlatHashMap<uint32_t, Entry>;

  Tokens::iterator Find(uint64_t key) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mu) {
    const auto it = _tokens.find(static_cast<uint32_t>(key >> 32));
    if (it == _tokens.end() ||
        it->second.secret != static_cast<uint32_t>(key)) {
      return _tokens.end();
    }
    return it;
  }

  absl::Mutex _mu;
  Tokens _tokens ABSL_GUARDED_BY(_mu);
  bool _terminating = false;
};

inline int32_t ProcessOf(uint64_t key) noexcept {
  return static_cast<int32_t>(key >> 32);
}

}  // namespace sdb::network
