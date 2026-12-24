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

#include <absl/base/thread_annotations.h>
#include <absl/cleanup/cleanup.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <algorithm>
#include <cstdint>
#include <iresearch/runtime/async_runtime.hpp>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

namespace sdb::remote {

struct PoolLimits {
  uint64_t max_connections =
    std::clamp<uint64_t>(std::thread::hardware_concurrency() * 3 / 2, 4, 32);
  absl::Duration idle_timeout = absl::Minutes(1);
  absl::Duration max_lifetime = absl::InfiniteDuration();
};

template<typename Connection>
class ConnectionPool final
  : public std::enable_shared_from_this<ConnectionPool<Connection>> {
 public:
  class Lease final {
   public:
    Lease() = default;
    Lease(std::shared_ptr<ConnectionPool> pool,
          std::unique_ptr<Connection> connection, absl::Time opened) noexcept
      : _pool{std::move(pool)},
        _connection{std::move(connection)},
        _opened{opened} {}
    Lease(Lease&& other) noexcept = default;
    Lease& operator=(Lease&& other) noexcept {
      std::swap(_pool, other._pool);
      std::swap(_connection, other._connection);
      std::swap(_opened, other._opened);
      return *this;
    }
    ~Lease() {
      if (_connection) {
        _pool->Give(std::move(_connection), _opened);
      }
    }

    explicit operator bool() const noexcept { return _connection != nullptr; }
    Connection& operator*() const noexcept { return *_connection; }
    Connection* operator->() const noexcept { return _connection.get(); }

   private:
    std::shared_ptr<ConnectionPool> _pool;
    std::unique_ptr<Connection> _connection;
    absl::Time _opened;
  };

  explicit ConnectionPool(PoolLimits limits) noexcept : _limits{limits} {}

  template<typename Open>
  Lease Take(Open&& open) ABSL_LOCKS_EXCLUDED(_mutex) {
    if (auto lease = Reuse()) {
      return lease;
    }
    {
      absl::MutexLock lock{&_mutex};
      ++_open;
    }
    return Opened(open);
  }

  template<typename Open>
  Lease TryTake(Open&& open) ABSL_LOCKS_EXCLUDED(_mutex) {
    if (auto lease = Reuse()) {
      return lease;
    }
    {
      absl::MutexLock lock{&_mutex};
      if (_open >= _limits.max_connections) {
        return {};
      }
      ++_open;
    }
    return Opened(open);
  }

 private:
  struct Idle {
    std::unique_ptr<Connection> connection;
    absl::Time opened;
    absl::Time since;
  };

  Lease Reuse() ABSL_LOCKS_EXCLUDED(_mutex) {
    for (;;) {
      const auto now = absl::Now();
      std::vector<Idle> expired;
      Idle idle;
      {
        absl::MutexLock lock{&_mutex};
        TakeExpired(now, expired);
        if (_idle.empty()) {
          return {};
        }
        idle = std::move(_idle.back());
        _idle.pop_back();
      }
      if (idle.connection->Alive()) {
        return {this->shared_from_this(), std::move(idle.connection),
                idle.opened};
      }
      Forget();
    }
  }

  template<typename Open>
  Lease Opened(Open& open) ABSL_LOCKS_EXCLUDED(_mutex) {
    absl::Cleanup failed = [&] { Forget(); };
    Lease lease{this->shared_from_this(), open(), absl::Now()};
    std::move(failed).Cancel();
    return lease;
  }

  void Forget() noexcept ABSL_LOCKS_EXCLUDED(_mutex) {
    absl::MutexLock lock{&_mutex};
    --_open;
  }

  void Give(std::unique_ptr<Connection> connection,
            absl::Time opened) noexcept ABSL_LOCKS_EXCLUDED(_mutex) {
    const auto now = absl::Now();
    const bool keep =
      now - opened < _limits.max_lifetime && connection->Reset();
    absl::MutexLock lock{&_mutex};
    if (!keep || _open > _limits.max_connections) {
      --_open;
      return;
    }
    _idle.push_back(
      {.connection = std::move(connection), .opened = opened, .since = now});
    CloseLater(now);
  }

  absl::Time Expires(const Idle& idle) const noexcept {
    return std::min(idle.since + _limits.idle_timeout,
                    idle.opened + _limits.max_lifetime);
  }

  void TakeExpired(absl::Time now, std::vector<Idle>& expired)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    const auto begin =
      std::stable_partition(_idle.begin(), _idle.end(), [&](const Idle& idle) {
        return now < Expires(idle);
      });
    expired.insert(expired.end(), std::make_move_iterator(begin),
                   std::make_move_iterator(_idle.end()));
    _open -= expired.size();
    _idle.erase(begin, _idle.end());
  }

  void CloseLater(absl::Time now) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    if (_closing || _idle.empty()) {
      return;
    }
    auto next = absl::InfiniteFuture();
    for (const auto& idle : _idle) {
      next = std::min(next, Expires(idle));
    }
    if (next == absl::InfiniteFuture()) {
      return;
    }
    _closing = true;
    auto& runtime = irs::AsyncRuntime::Get();
    runtime.Delay(absl::ToChronoNanoseconds(next - now))
      .Then(runtime.Background(),
            [weak = this->weak_from_this()] {
              if (const auto self = weak.lock()) {
                self->CloseExpired();
              }
            })
      .Detach();
  }

  void CloseExpired() ABSL_LOCKS_EXCLUDED(_mutex) {
    const auto now = absl::Now();
    std::vector<Idle> expired;
    absl::MutexLock lock{&_mutex};
    _closing = false;
    TakeExpired(now, expired);
    CloseLater(now);
  }

  const PoolLimits _limits;
  absl::Mutex _mutex;
  std::vector<Idle> _idle ABSL_GUARDED_BY(_mutex);
  uint64_t _open ABSL_GUARDED_BY(_mutex) = 0;
  bool _closing ABSL_GUARDED_BY(_mutex) = false;
};

}  // namespace sdb::remote
