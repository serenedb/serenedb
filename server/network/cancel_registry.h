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
#include <iresearch/common/fault_points.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/client_context_state.hpp>
#include <iresearch/pg/scram.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <memory>
#include <utility>
#include <vector>

namespace sdb::network {

// A stoppable session, as the registry sees it (Transport implements it).
class TransportBase {
 public:
  virtual void Stop() = 0;

  virtual ~TransportBase() = default;
};

// Cross-thread cancellation handle for one connection (pg and http alike). A
// CancelRequest arrives on a DIFFERENT connection (any io thread) and calls
// Cancel() while the target session's query runs on a DuckDB worker thread;
// the only synchronization needed is to stop a foreign thread from touching the
// ClientContext once the owning session begins tearing down -- Detach() nulls
// it under the same mutex Cancel() takes. The token is shared (shared_ptr) by
// the registry and the session, so it outlives either.
struct CancelToken final : duckdb::ClientContextState {
  void Cancel() {
    absl::MutexLock lock{&mu};
    canceled = true;
    if (ctx) {
      ctx->Interrupt();
    }
  }
  // pg_terminate_backend / server shutdown: interrupt the in-flight query and
  // stop the whole session. Stop runs outside `mu` (its OnStop re-enters
  // Cancel()) on a locked shared_ptr, so a session mid-teardown is kept alive
  // for the call and a torn-down one is skipped.
  void Terminate() {
    std::shared_ptr<TransportBase> locked;
    {
      absl::MutexLock lock{&mu};
      canceled = true;
      if (ctx) {
        ctx->Interrupt();
      }
      locked = session.lock();
    }
    if (locked) {
      locked->Stop();
    }
  }
  void Attach(duckdb::ClientContext& context, duckdb::idx_t login_role) {
    role.store(login_role, std::memory_order_relaxed);
    absl::MutexLock lock{&mu};
    ctx = &context;
  }
  void Detach() {
    absl::MutexLock lock{&mu};
    ctx = nullptr;
    session.reset();
  }
  void QueryBegin(duckdb::ClientContext& context) final {
    if (canceled) {
      context.Interrupt();
    }
  }

  absl::Mutex mu;
  duckdb::ClientContext* ctx = nullptr;
  std::atomic<duckdb::idx_t> role = 0;
  std::atomic<bool> canceled = false;
  std::weak_ptr<TransportBase> session;
};

// Process-wide registry mapping a connection's pid to its CancelToken.
// One instance per server, handed to sessions via the listener contexts, like
// ssl/credentials, and to jobs by the scheduler. The 64-bit key is split into
// the pid/secret halves sent in BackendKeyData; a CancelRequest must present
// both halves to match, so a guessed pid alone cannot cancel a query.
class CancelRegistry {
 public:
  uint64_t Register(std::shared_ptr<CancelToken> token) {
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

}  // namespace sdb::network
