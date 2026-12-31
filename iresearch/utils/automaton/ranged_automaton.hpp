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

#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>

#include "iresearch/utils/automaton/lazy_automaton.hpp"
#include "iresearch/utils/bits/byte_set.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

struct RangedRow : LazyRow {
  ByteSet loop;
  std::atomic_bool built{false};
  bool accept{false};
  bool dead{false};
  bool unknown{false};
  uint8_t lo{1};
  uint8_t hi{0};
};

template<typename RowType>
class RangedAutomaton : public LazyAutomaton<RowType> {
  using Base = LazyAutomaton<RowType>;

 public:
  using typename Base::Row;
  using typename Base::State;
  using PayloadType = byte_type;

  static constexpr bool kHasPayload = false;
  static constexpr bool kCheapRuns = true;

  static size_t Stay(const ByteSet& loop, const byte_type* p,
                     size_t n) noexcept {
    constexpr size_t kBlock = 16;
    constexpr uint32_t kAll = (uint32_t{1} << kBlock) - 1;
    if (n == 0 || !loop.Contains(p[0])) {
      return 0;
    }
    size_t i = 1;
    for (; i + kBlock <= n; i += kBlock) {
      const auto stays = ClassifyByteSet16(p + i, loop);
      if (stays != kAll) {
        return i + static_cast<size_t>(std::countr_one(stays));
      }
    }
    for (; i != n; ++i) {
      if (!loop.Contains(p[i])) {
        return i;
      }
    }
    return n;
  }

  size_t StepRun(this const auto& self, State from, const byte_type* p,
                 size_t n, State& out) {
    const auto i = Stay(self.Built(from).loop, p, n);
    out = i == n ? from : self.Step(from, p[i]);
    return i;
  }

  State StepSlow(this const auto& self, State from, uint8_t c) {
    return self.Built(from).Next()[c].load(std::memory_order_acquire);
  }

  bool Accept(State state, PayloadType& payload) const noexcept {
    payload = 0;
    return state->accept;
  }

  bool LiveRange(this const auto& self, State state, uint32_t& lo,
                 uint32_t& hi) {
    const auto& row = self.Built(state);
    lo = row.lo;
    hi = row.hi;
    return row.lo <= row.hi;
  }

 protected:
  using Base::Base;

  const Row& Built(this const auto& self, State state) {
    if (!state->built.load(std::memory_order_acquire)) [[unlikely]] {
      self.Build(const_cast<Row&>(*state));
    }
    return *state;
  }

  IRS_NO_INLINE void Build(this const auto& self, Row& row) {
    absl::MutexLock lock{&self._mutex};
    self.BuildLocked(row);
  }

  void BuildLocked(this const auto& self, Row& row) {
    if (row.built.load(std::memory_order_relaxed)) {
      return;
    }
    auto* next = row.Next();
    for (uint32_t c = 0; c != self._classes; ++c) {
      next[c].store(self.TargetLocked(row, self._representative[c]),
                    std::memory_order_release);
    }
    for (uint32_t label = 0; label <= Base::kMaxLabel; ++label) {
      const auto* target =
        next[self._bytemap[label]].load(std::memory_order_relaxed);
      if (target->dead) {
        continue;
      }
      if (row.lo > row.hi) {
        row.lo = static_cast<uint8_t>(label);
      }
      row.hi = static_cast<uint8_t>(label);
      if (target == &row) {
        row.loop.Add(static_cast<byte_type>(label));
      }
    }
    row.built.store(true, std::memory_order_release);
  }

  void AddTraps() {
    this->_dead = this->NewTrap();
    this->_dead->dead = true;
    this->_unknown = this->NewTrap();
    this->_unknown->unknown = true;
    this->_unknown->lo = 0;
    this->_unknown->hi = Base::kMaxLabel;
    this->_unknown->loop.words.fill(~uint64_t{0});
    this->_dead->built.store(true, std::memory_order_relaxed);
    this->_unknown->built.store(true, std::memory_order_relaxed);
  }
};

}  // namespace irs
