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
#include <absl/container/inlined_vector.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

class ClientContext;

class ClientContextState {
 public:
  virtual ~ClientContextState() = default;

  virtual void QueryBegin(ClientContext& context) {}
  virtual void QueryEnd(ClientContext& context) {}
  virtual void WriteProfilingInformation(std::string* out) {}
};

class RegisteredStateManager final {
 public:
  template<typename T, typename... Args>
  std::shared_ptr<T> GetOrCreate(std::string_view key, Args&&... args) {
    absl::MutexLock lock{_mutex};
    auto& state = _states[key];
    if (!state) {
      state = std::make_shared<T>(std::forward<Args>(args)...);
    }
    return irs::utils::downCast<T>(state);
  }

  template<typename T>
  std::shared_ptr<T> Get(std::string_view key) const {
    absl::ReaderMutexLock lock{_mutex};
    const auto found = _states.find(key);
    return found == _states.end() ? nullptr
                                  : irs::utils::downCast<T>(found->second);
  }

  void Insert(std::string_view key, std::shared_ptr<ClientContextState> state) {
    absl::MutexLock lock{_mutex};
    _states.try_emplace(key, std::move(state));
  }

  void Remove(std::string_view key) {
    absl::MutexLock lock{_mutex};
    _states.erase(key);
  }

  auto States() const {
    absl::ReaderMutexLock lock{_mutex};
    absl::InlinedVector<std::shared_ptr<ClientContextState>, 8> states;
    states.reserve(_states.size());
    for (const auto& [key, state] : _states) {
      states.push_back(state);
    }
    return states;
  }

 private:
  mutable absl::Mutex _mutex;
  irs::containers::FlatHashMap<std::string, std::shared_ptr<ClientContextState>>
    _states ABSL_GUARDED_BY(_mutex);
};

}  // namespace duckdb
