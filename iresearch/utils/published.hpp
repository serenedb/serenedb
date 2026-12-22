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

#include <atomic>
#include <cstdint>
#include <deque>
#include <utility>

namespace irs {

template<typename T>
class Published {
 public:
  struct Newest {
    uint64_t version = 0;
    const T* value = nullptr;
  };

  Newest Get() const {
    const Entry* const entry = _newest.load(std::memory_order_acquire);
    return entry ? Newest{entry->version, &entry->value} : Newest{};
  }

  void Add(T value) {
    const Entry& entry = _entries.emplace_back(++_versions, std::move(value));
    _newest.store(&entry, std::memory_order_release);
  }

  void Reset() {
    _newest.store(nullptr, std::memory_order_release);
    _entries.clear();
  }

 private:
  struct Entry {
    uint64_t version;
    T value;
  };

  std::deque<Entry> _entries;
  uint64_t _versions = 0;
  std::atomic<const Entry*> _newest{nullptr};
};

}  // namespace irs
