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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <span>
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

  void Reveal(size_t secret_bytes) noexcept {
    _revealed.store(secret_bytes, std::memory_order_relaxed);
  }
  size_t Revealed() const noexcept {
    return _revealed.load(std::memory_order_relaxed);
  }

 private:
  absl::Mutex _mutex;
  std::weak_ptr<TransportBase> _client ABSL_GUARDED_BY(_mutex);
  duckdb::ClientContext* _context ABSL_GUARDED_BY(_mutex) = nullptr;
  bool _terminated ABSL_GUARDED_BY(_mutex) = false;
  const bool _has_client = false;
  std::atomic<catalog::Oid> _role = 0;
  std::atomic<size_t> _revealed = 0;
};

struct CancelKey {
  static constexpr size_t kShortSecret = 4;
  static constexpr size_t kLongSecret = 32;
  using Secret = std::array<uint8_t, kLongSecret>;

  int32_t Process() const noexcept { return static_cast<int32_t>(pid); }

  uint32_t pid = 0;
  Secret secret{};
};

enum class CancelOutcome : uint8_t {
  Sent,
  WrongKey,
  NoProcess,
};

class CancelRegistry {
 public:
  CancelKey Register(const std::shared_ptr<CancelToken>& token) {
    bool terminating = false;
    CancelKey key;
    for (bool first = true; key.pid == 0; first = false) {
      std::array<uint8_t, sizeof(uint32_t) + CancelKey::kLongSecret> entropy;
      SDB_IF_FAILURE("cancel_key_random_fails") { return {}; }
      if (!irs::pg::RandomBytes(entropy)) {
        return {};
      }
      absl::c_copy(std::span{entropy}.subspan(sizeof(uint32_t)),
                   key.secret.begin());
      uint32_t pid = absl::big_endian::Load32(entropy.data()) & 0x7fffffffu;
      if (pid == 0) {
        pid = 1;
      }
      absl::MutexLock lock{&_mu};
      SDB_IF_FAILURE("cancel_registry_reuse_pid") {
        if (first && !_tokens.empty()) {
          pid = _tokens.begin()->first;
        }
      }
      if (_tokens.try_emplace(pid, Entry{.secret = key.secret, .token = token})
            .second) {
        key.pid = pid;
        terminating = _terminating;
      }
    }
    if (terminating) {
      // Server shutdown already broadcast: this session raced past it.
      token->Terminate();
    }
    return key;
  }

  void Unregister(uint32_t pid) {
    absl::MutexLock lock{&_mu};
    _tokens.erase(pid);
  }

  CancelOutcome Cancel(uint32_t pid, std::span<const uint8_t> secret) {
    std::shared_ptr<CancelToken> token;
    {
      absl::MutexLock lock{&_mu};
      const auto it = _tokens.find(pid);
      if (it == _tokens.end()) {
        return CancelOutcome::NoProcess;
      }
      const auto& entry = it->second;
      const std::span revealed{entry.secret.data(), entry.token->Revealed()};
      if (revealed.empty() || !irs::pg::ConstantTimeEqual(revealed, secret)) {
        return CancelOutcome::WrongKey;
      }
      token = entry.token;
    }
    // Never hold the registry lock across Interrupt(): the token keeps the
    // target alive for the duration of the call.
    token->Cancel();
    return CancelOutcome::Sent;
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

  // Unlike Cancel(), this needs no secret -- it backs the SQL
  // pg_cancel_backend()/pg_terminate_backend(), which check the caller's role
  // against the backend's, not the cancel key.
  std::shared_ptr<CancelToken> FindByPid(uint32_t pid) {
    absl::MutexLock lock{&_mu};
    const auto it = _tokens.find(pid);
    return it == _tokens.end() ? nullptr : it->second.token;
  }

 private:
  struct Entry {
    CancelKey::Secret secret{};
    std::shared_ptr<CancelToken> token;
  };

  absl::Mutex _mu;
  irs::containers::FlatHashMap<uint32_t, Entry> _tokens ABSL_GUARDED_BY(_mu);
  bool _terminating = false;
};

}  // namespace sdb::network
