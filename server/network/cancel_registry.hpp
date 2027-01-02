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
  static constexpr size_t kShortSecret = 4;
  static constexpr size_t kLongSecret = 32;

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

  void SetSecret(std::span<const uint8_t, kShortSecret> secret) {
    absl::c_copy(secret, _secret.begin());
  }
  std::span<const uint8_t> Reveal(size_t size) {
    const std::span secret{_secret};
    if (size > kShortSecret &&
        !irs::pg::RandomBytes(secret.first(size).subspan(kShortSecret))) {
      return {};
    }
    _revealed.store(size, std::memory_order_release);
    return secret.first(size);
  }
  bool IsSecret(std::span<const uint8_t> secret) const {
    const auto size = _revealed.load(std::memory_order_acquire);
    return size != 0 &&
           irs::pg::ConstantTimeEqual(std::span{_secret}.first(size), secret);
  }

 private:
  absl::Mutex _mutex;
  std::weak_ptr<TransportBase> _client ABSL_GUARDED_BY(_mutex);
  duckdb::ClientContext* _context ABSL_GUARDED_BY(_mutex) = nullptr;
  bool _terminated ABSL_GUARDED_BY(_mutex) = false;
  const bool _has_client = false;
  std::atomic<catalog::Oid> _role = 0;
  std::array<uint8_t, kLongSecret> _secret{};
  std::atomic<size_t> _revealed = 0;
};

enum class CancelOutcome : uint8_t {
  Sent,
  WrongKey,
  NoProcess,
};

class CancelRegistry {
 public:
  uint32_t Register(const std::shared_ptr<CancelToken>& token) {
    bool terminating = false;
    uint32_t registered = 0;
    for (bool first = true; registered == 0; first = false) {
      std::array<uint8_t, sizeof(uint32_t) + CancelToken::kShortSecret> entropy;
      SDB_IF_FAILURE("cancel_key_random_fails") { return 0; }
      if (!irs::pg::RandomBytes(entropy)) {
        return 0;
      }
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
      if (_tokens.try_emplace(pid, token).second) {
        token->SetSecret(std::span{entropy}.last<CancelToken::kShortSecret>());
        registered = pid;
        terminating = _terminating;
      }
    }
    if (terminating) {
      // Server shutdown already broadcast: this session raced past it.
      token->Terminate();
    }
    return registered;
  }

  void Unregister(uint32_t pid) {
    absl::MutexLock lock{&_mu};
    _tokens.erase(pid);
  }

  CancelOutcome Cancel(uint32_t pid, std::span<const uint8_t> secret) {
    // Never hold the registry lock across Interrupt(): the token keeps the
    // target alive for the duration of the call.
    const auto token = FindByPid(pid);
    if (!token) {
      return CancelOutcome::NoProcess;
    }
    if (!token->IsSecret(secret)) {
      return CancelOutcome::WrongKey;
    }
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
      for (const auto& [pid, token] : _tokens) {
        tokens.push_back(token);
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
    return it == _tokens.end() ? nullptr : it->second;
  }

 private:
  absl::Mutex _mu;
  irs::containers::FlatHashMap<uint32_t, std::shared_ptr<CancelToken>> _tokens
    ABSL_GUARDED_BY(_mu);
  bool _terminating = false;
};

inline int32_t ProcessOf(uint32_t pid) noexcept {
  return static_cast<int32_t>(pid);
}

}  // namespace sdb::network
