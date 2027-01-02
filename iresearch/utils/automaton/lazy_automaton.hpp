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

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <new>
#include <type_traits>

#include "iresearch/utils/automaton/row_arena.hpp"
#include "iresearch/utils/containers/find_or_make.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

struct LazyRow {
  template<typename Self>
  auto* Next(this Self& self) noexcept {
    using Link = std::atomic<const Self*>;
    return reinterpret_cast<
      std::conditional_t<std::is_const_v<Self>, const Link, Link>*>(&self + 1);
  }
};

template<typename RowType>
class LazyAutomaton {
 public:
  using Row = RowType;
  using State = const Row*;

  static constexpr uint32_t kMaxLabel = 255;
  static constexpr bool kMayBeUnknown = true;

  using ByteClasses = std::array<uint8_t, kMaxLabel + 1>;

  LazyAutomaton(const LazyAutomaton&) = delete;
  LazyAutomaton& operator=(const LazyAutomaton&) = delete;

  State Start() const noexcept { return _start; }

  static bool Alive(State state) noexcept { return !state->dead; }

  static bool Unknown(State state) noexcept { return state->unknown; }

  const ByteClasses& Bytemap() const noexcept { return _bytemap; }

  State Step(this const auto& self, State from, byte_type label) {
    const auto c = self._bytemap[label];
    if (const auto* next = from->Next()[c].load(std::memory_order_acquire))
      [[likely]] {
      return next;
    }
    return self.StepSlow(from, c);
  }

 protected:
  explicit LazyAutomaton(size_t max_mem) noexcept : _max_mem{max_mem} {}

  void SetClasses(const uint8_t* bytemap) noexcept {
    for (uint32_t label = 0; label <= kMaxLabel; ++label) {
      _bytemap[label] = bytemap[label];
      if (bytemap[label] == _classes) {
        _representative[_classes++] = static_cast<uint8_t>(label);
      }
    }
  }

  template<typename KeyOf>
  void SplitClasses(KeyOf&& key_of) {
    containers::FlatHashMap<uint64_t, uint8_t> ids;
    for (uint32_t label = 0; label <= kMaxLabel; ++label) {
      const auto [it, inserted] =
        ids.try_emplace(key_of(label), static_cast<uint8_t>(_classes));
      if (inserted) {
        _representative[_classes++] = static_cast<uint8_t>(label);
      }
      _bytemap[label] = it->second;
    }
  }

  size_t RowBytes(size_t extra = 0) const noexcept {
    const size_t bytes =
      sizeof(Row) + size_t{_classes} * sizeof(std::atomic<State>) + extra;
    return (bytes + alignof(Row) - 1) & ~(alignof(Row) - 1);
  }

  Row* NewRow(size_t extra = 0) const {
    auto* row = new (_arena.Allocate(RowBytes(extra))) Row{};
    auto* next = row->Next();
    for (uint32_t c = 0; c != _classes; ++c) {
      new (next + c) std::atomic<State>{nullptr};
    }
    return row;
  }

  template<typename Key>
  State Intern(auto& rows, const Key& key, size_t extra,
               const auto& make) const {
    if (_arena.Size() + RowBytes(extra) > _max_mem) {
      const auto known = rows.find(key);
      return known == rows.end() ? _unknown : known->second;
    }
    return containers::FindOrMake(rows, key, make)->second;
  }

  Row* NewTrap() const {
    auto* row = NewRow();
    for (uint32_t c = 0; c != _classes; ++c) {
      row->Next()[c].store(row, std::memory_order_relaxed);
    }
    return row;
  }

  ByteClasses _bytemap{};
  ByteClasses _representative{};
  uint32_t _classes{0};
  size_t _max_mem;
  Row* _dead{nullptr};
  Row* _unknown{nullptr};
  State _start{nullptr};
  mutable absl::Mutex _mutex;
  mutable RowArena _arena;
};

}  // namespace irs
