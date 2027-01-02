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
#include <absl/synchronization/mutex.h>

#include <array>
#include <atomic>
#include <bit>
#include <cstdint>
#include <forward_list>
#include <span>
#include <vector>

#include "iresearch/runtime/setting_info.hpp"
#include "iresearch/types/value.hpp"

namespace duckdb {

inline constexpr size_t kMaxSettings = 512;

class GlobalUserSettings final {
 public:
  explicit GlobalUserSettings(std::span<const ConfigurationOption> options);

  const StoredSetting& Get(uint32_t index) const noexcept {
    return *_current[index].load(std::memory_order_acquire);
  }
  bool IsSet(uint32_t index) const noexcept {
    return &Get(index) != &_options[index].initial;
  }
  uint64_t Version() const noexcept {
    return _version.load(std::memory_order_acquire);
  }

  void Set(uint32_t index, Value value);
  void Clear(uint32_t index);

 private:
  void Publish(uint32_t index, const StoredSetting& value)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  std::span<const ConfigurationOption> _options;
  std::vector<std::atomic<const StoredSetting*>> _current;
  std::atomic<uint64_t> _version{0};
  absl::Mutex _mutex;
  std::vector<std::forward_list<StoredSetting>> _used ABSL_GUARDED_BY(_mutex);
};

class LocalUserSettings final {
 public:
  bool IsSet(uint32_t index) const noexcept {
    return (_set[index / kBits] >> (index % kBits)) & 1;
  }
  const StoredSetting* Find(uint32_t index) const noexcept {
    return IsSet(index) ? &_values[Rank(index)] : nullptr;
  }

  void Set(uint32_t index, Value value);
  void Clear(uint32_t index);

  bool IsChosen(uint32_t index) const noexcept {
    return (_chosen[index / kBits] >> (index % kBits)) & 1;
  }
  void Choose(uint32_t index, bool chosen) noexcept {
    auto& word = _chosen[index / kBits];
    const auto bit = uint64_t{1} << (index % kBits);
    word = chosen ? word | bit : word & ~bit;
  }

 private:
  static constexpr size_t kBits = 64;

  size_t Rank(uint32_t index) const noexcept {
    size_t rank = std::popcount(_set[index / kBits] &
                                ((uint64_t{1} << (index % kBits)) - 1));
    for (size_t word = 0; word != index / kBits; ++word) {
      rank += std::popcount(_set[word]);
    }
    return rank;
  }

  std::array<uint64_t, kMaxSettings / kBits> _set{};
  std::array<uint64_t, kMaxSettings / kBits> _chosen{};
  std::vector<StoredSetting> _values;
};

}  // namespace duckdb
