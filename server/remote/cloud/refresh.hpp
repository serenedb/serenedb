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

#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>

#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/task_scheduler_token.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/remote/cloud/command.hpp"

namespace irs::cloud {

inline constexpr int64_t kRefreshBefore = 5 * 60;
inline constexpr int64_t kRetryAfter = 10;

template<typename T>
class Refreshing {
 public:
  virtual ~Refreshing() = default;

  std::shared_ptr<const T> Current() { return Get(nullptr, false); }

  std::shared_ptr<const T> Refresh(const T* stale) { return Get(stale, true); }

 protected:
  virtual std::optional<T> Fetch() = 0;

 private:
  static bool Lasts(const T& value, int64_t now, int64_t margin) noexcept {
    return value.expiration == 0 || now + margin < value.expiration;
  }

  std::shared_ptr<const T> Get(const T* stale, bool force) {
    if (!force) {
      absl::ReaderMutexLock lock{&_mutex};
      if (_current && Lasts(*_current, UnixNow(), kRefreshBefore)) {
        return _current;
      }
    }
    const auto account = duckdb::TaskScheduler::CurrentAccount();
    duckdb::InterruptFlag interrupted{account ? &account->interrupts : nullptr,
                                      _mutex};
    while (true) {
      std::shared_ptr<const T> previous;
      {
        absl::MutexLock lock{&_mutex};
        const auto now = UnixNow();
        const bool valid = _current && Lasts(*_current, now, 0);
        if (force && _current.get() != stale && valid) {
          return _current;
        }
        if (!force && _current && Lasts(*_current, now, kRefreshBefore)) {
          return _current;
        }
        if (_fetching) {
          if (valid && !force) {
            return _current;
          }
          auto idle = [&]() ABSL_SHARED_LOCKS_REQUIRED(_mutex) {
            return !_fetching || interrupted.Raised();
          };
          duckdb::TaskScheduler::Await(_mutex, idle);
          if (_fetching) {
            throw duckdb::InterruptException();
          }
          force = force && _current.get() == stale;
          continue;
        }
        if (now < _retry_at) {
          if (valid || !_failure) {
            return valid ? _current : nullptr;
          }
          std::rethrow_exception(_failure);
        }
        _fetching = true;
        if (valid) {
          previous = _current;
        }
      }
      std::optional<T> fetched;
      std::exception_ptr error;
      try {
        duckdb::TaskScheduler::InterruptScope held;
        fetched = Fetch();
      } catch (...) {
        error = std::current_exception();
      }
      absl::MutexLock lock{&_mutex};
      _fetching = false;
      if (fetched) {
        _current = std::make_shared<const T>(std::move(*fetched));
        _retry_at = 0;
        _backoff = kRetryAfter;
        _failure = nullptr;
        return _current;
      }
      _retry_at = UnixNow() + _backoff;
      if (!error) {
        _failure = nullptr;
        _backoff = std::min(_backoff * 2, kRefreshBefore);
        return previous;
      }
      _failure = error;
      if (previous) {
        return previous;
      }
      std::rethrow_exception(error);
    }
  }

  absl::Mutex _mutex;
  std::shared_ptr<const T> _current ABSL_GUARDED_BY(_mutex);
  bool _fetching ABSL_GUARDED_BY(_mutex) = false;
  int64_t _retry_at ABSL_GUARDED_BY(_mutex) = 0;
  int64_t _backoff ABSL_GUARDED_BY(_mutex) = kRetryAfter;
  std::exception_ptr _failure ABSL_GUARDED_BY(_mutex);
};

template<typename Key, typename Source>
class SharedSources {
 public:
  template<typename Make>
  std::shared_ptr<Source> Get(const Key& key, Make&& make) {
    {
      absl::MutexLock lock{&_mutex};
      if (auto source = _sources[key].lock()) {
        return source;
      }
    }
    auto source = make();
    absl::MutexLock lock{&_mutex};
    auto& slot = _sources[key];
    if (auto existing = slot.lock()) {
      return existing;
    }
    slot = source;
    return source;
  }

 private:
  absl::Mutex _mutex;
  containers::NodeHashMap<Key, std::weak_ptr<Source>> _sources
    ABSL_GUARDED_BY(_mutex);
};

}  // namespace irs::cloud
