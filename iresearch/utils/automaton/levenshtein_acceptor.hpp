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

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/automaton/levenshtein_description.hpp"
#include "iresearch/utils/bits/byte_set.hpp"
#include "iresearch/utils/distance/string/unit_table.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/utils/string/text_unit.hpp"

namespace irs {

using FuzzyUnitAxis =
  ArrayAxis<std::array{TextUnit::Character, TextUnit::Byte}>;

// A state is a parametric state plus the offset into the target's code points,
// plus whatever of a multi-byte code point has already been consumed, so the
// language stays code-point-based exactly as the compiled automaton's is while
// the term iterator driving it walks bytes. Where the unit is a byte, every
// byte is a symbol of its own.
//
// The description is referenced, not copied: every producer takes it from a
// `pdp_f` provider whose descriptions outlive the query (`DefaultPDP` returns
// statics).
class LevenshteinAcceptor {
 public:
  // The edit distance of the accepted key, which similarity scoring ranks by,
  // so a walk publishes it.
  using PayloadType = byte_type;
  static constexpr bool kHasPayload = true;

  static constexpr uint32_t kDeadState = 0;

  struct State {
    uint32_t pstate;  // parametric state, `kDeadState` is the sink
    uint32_t offset;  // symbols of the target already consumed
    uint32_t acc;
    // 0 -- ready for a lead byte, which is the whole hot path; 1..3 --
    // continuation bytes still expected; `kPrefixPhase + n` -- n bytes of the
    // literal prefix matched. One field so a step tests one register.
    uint32_t phase;

    bool operator==(const State& other) const noexcept {
      return std::bit_cast<std::array<uint32_t, 4>>(*this) ==
             std::bit_cast<std::array<uint32_t, 4>>(other);
    }

    template<typename H>
    friend H AbslHashValue(H h, const State& state) {
      return H::combine(std::move(h),
                        std::bit_cast<std::array<uint32_t, 4>>(state));
    }
  };

  template<typename F>
  decltype(auto) Visit(F&& f) const;

 protected:
  LevenshteinAcceptor(const ParametricDescription& description,
                      bytes_view prefix, bytes_view target, TextUnit unit);

 public:
  State Start() const noexcept {
    return {1, 0, 0, _prefix.empty() ? 0U : kPrefixPhase};
  }

  // The literal prefix every match starts with; empty when unbounded. What
  // lets a dictionary scan restrict itself to `[prefix, UpperBoundOf(prefix))`
  // instead of walking the whole field.
  bytes_view LowerBound() const noexcept { return _prefix; }

  uint32_t MaxDistance() const noexcept { return _no_distance - 1U; }

  const KeyBytes& Bytes() const noexcept { return _bytes; }

  static bool Alive(const State& state) noexcept {
    return state.pstate != kDeadState;
  }

  // A fuzzy state carries how much of the target it has consumed, so there is
  // no test for "this byte leaves the state where it is" short of taking the
  // step: a run of bytes costs exactly what stepping it costs. A caller that
  // would spend a run test to avoid a walk has nothing to gain here.
  static constexpr bool kCheapRuns = false;
  static constexpr bool kMayBeUnknown = false;

  static bool Unknown(const State&) noexcept { return false; }

  // The edit distance the state reports, or a value above `max_distance` when
  // it does not accept. A key ending inside a multi-byte code point accepts
  // with the distance of the boundary before it (the trailing bytes are a
  // symbol that does not exist); an unfinished literal prefix never accepts.
  PayloadType Distance(const State& state) const noexcept {
    if (state.phase >= kPrefixPhase || state.offset > _target.size()) {
      return _no_distance;
    }
    return _description->distance(state.pstate, _target.size() - state.offset);
  }

  bool Accept(const State& state, PayloadType& payload) const noexcept {
    const auto distance = Distance(state);
    if (distance >= _no_distance) {
      return false;
    }
    payload = distance;
    return true;
  }

  size_t MaxStates() const noexcept;

  std::array<uint8_t, 256> Bytemap() const;

  // Smallest and largest label that leaves `state` alive; the range is empty
  // (`lo > hi`, which is also what the `false` return says) when none does.
  // Evaluated once per dictionary block, which is what makes the window scan
  // below worth taking over stepping the block's every entry.
  bool LiveRange(const State& state, uint32_t& lo,
                 uint32_t& hi) const noexcept {
    if (state.phase >= kPrefixPhase) {
      lo = hi = _prefix[state.phase - kPrefixPhase];
      return true;
    }
    if (state.phase != 0) {
      lo = 0x80;
      hi = 0xBF;
      return true;
    }
    // A code point matching nothing in the window has an all-zero
    // characteristic vector; when that keeps the state alive so does every
    // byte, and there is no bound to give.
    if (Transition(state.pstate, 0).first != kDeadState) {
      lo = 0;
      hi = std::numeric_limits<byte_type>::max();
      return true;
    }
    // Otherwise only the window's own code points survive -- at most
    // `chi_size` of them -- so their leading bytes are the whole live
    // alphabet, which is the bound a generic arc list cannot give.
    uint32_t best_lo = std::numeric_limits<uint32_t>::max();
    uint32_t best_hi = 0;
    const size_t end = Window(state.offset);
    for (size_t i = state.offset; i != end; ++i) {
      const auto& target = _chars[i];
      if (Transition(state.pstate, ChiAt(target.slot, state.offset)).first ==
          kDeadState) {
        continue;
      }
      best_lo = std::min<uint32_t>(best_lo, target.lead);
      best_hi = std::max<uint32_t>(best_hi, target.lead);
    }
    lo = best_lo;
    hi = best_hi;
    return best_lo <= best_hi;
  }

 protected:
  static constexpr uint32_t kPrefixPhase = 4;
  static constexpr uint32_t kZeroSlot = 0;
  static constexpr size_t kWordBits = 64;
  static constexpr uint32_t kOffsetMask = 0xFFFF;
  static constexpr uint32_t kUnknownStep = std::numeric_limits<uint32_t>::max();
  static constexpr uint32_t kForeign = std::numeric_limits<uint32_t>::max();

  static constexpr State Dead() noexcept { return {kDeadState, 0, 0, 0}; }

  State StepSlow(State state, byte_type label) const noexcept {
    if (state.phase >= kPrefixPhase) {
      const size_t pos = state.phase - kPrefixPhase;
      if (label != _prefix[pos]) {
        return Dead();
      }
      state.phase = pos + 1 == _prefix.size()
                      ? 0
                      : static_cast<uint32_t>(kPrefixPhase + pos + 1);
      return state;
    }
    if (state.phase != 0) {
      if (!irs::utf8_utils::IsContinuation(label)) {
        return Dead();
      }
      const uint32_t acc = (state.acc << 6) | (label & 0x3FU);
      if (--state.phase == 0) {
        return StepChar(state, acc);
      }
      state.acc = state.acc == kForeign ? kForeign : Partial(acc, state.phase);
      return state;
    }
    if (label < 0xC2 || label > 0xF4) {
      return Dead();
    }
    if (label < 0xE0) {
      state.acc = Lead(label, 0x1FU);
      state.phase = 1;
    } else if (label < 0xF0) {
      state.acc = Lead(label, 0x0FU);
      state.phase = 2;
    } else {
      state.acc = Lead(label, 0x07U);
      state.phase = 3;
    }
    return state;
  }

  static constexpr uint64_t PartialKey(uint32_t acc, uint32_t phase) noexcept {
    return (uint64_t{phase} << 32) | acc;
  }

  uint32_t Lead(byte_type label, uint32_t mask) const noexcept {
    return _leads[label] ? label & mask : kForeign;
  }

  uint32_t Partial(uint32_t acc, uint32_t phase) const noexcept {
    return absl::c_contains(_partials, PartialKey(acc, phase)) ? acc : kForeign;
  }

  size_t Window(uint32_t offset) const noexcept {
    return std::min<size_t>(size_t{offset} + _chi_size, _target.size());
  }

  uint32_t Slot(uint32_t c) const noexcept {
    return c <= utf8_utils::kMaxChar32 ? _slot_of.Find(c) : kZeroSlot;
  }

  // `chi_max` is `1 << chi_size`, so the row offset is a shift here where
  // `ParametricDescription::transition` has to multiply by a runtime value.
  const ParametricDescription::transition_t& Transition(
    uint32_t pstate, uint64_t chi) const noexcept {
    SDB_ASSERT(chi <= _mask);
    return _transitions[(size_t{pstate} << _chi_size) | chi];
  }

  // The first byte of `c`'s UTF-8 form, without encoding the rest of it.
  static constexpr byte_type LeadByte(uint32_t c) noexcept {
    if (c < 0x80) {
      return static_cast<byte_type>(c);
    }
    if (c < 0x800) {
      return static_cast<byte_type>(((c >> 6) & 0x1FU) | 0xC0U);
    }
    if (c < 0x10000) {
      return static_cast<byte_type>(((c >> 12) & 0x0FU) | 0xE0U);
    }
    return static_cast<byte_type>(((c >> 18) & 0x07U) | 0xF0U);
  }

  uint64_t ChiAt(uint32_t slot, uint32_t offset) const noexcept {
    const uint64_t* bits = _chi.data() + size_t{slot} * _words;
    const size_t word = offset / kWordBits;
    const size_t align = offset % kWordBits;
    return ((bits[word] >> align) |
            ((bits[word + 1] << 1) << (kWordBits - 1 - align))) &
           _mask;
  }

  State StepChar(State state, uint32_t c) const noexcept {
    const auto slot = Slot(c);
    if (state.offset < _offsets) [[likely]] {
      std::atomic_ref<uint32_t> step{
        _steps[size_t{state.pstate} * _stride + size_t{state.offset} * _slots +
               slot]};
      auto packed = step.load(std::memory_order_relaxed);
      if (packed == kUnknownStep) [[unlikely]] {
        const auto& transition =
          Transition(state.pstate, ChiAt(slot, state.offset));
        packed = (transition.first << 16) | (state.offset + transition.second);
        step.store(packed, std::memory_order_relaxed);
      }
      state.pstate = packed >> 16;
      state.offset = packed & kOffsetMask;
      state.acc = 0;
      return state;
    }
    const auto& transition =
      Transition(state.pstate, ChiAt(slot, state.offset));
    state.pstate = transition.first;
    state.offset += transition.second;
    state.acc = 0;
    return state;
  }

  using Slots = string_distance::UnitTable<char32_t, uint32_t>;

  // Per code point of the target: the first byte of its UTF-8 form, which is
  // what bounds the live alphabet, and the characteristic-vector slot it
  // shares with its repeats.
  struct TargetChar {
    byte_type lead;
    uint32_t slot;
  };

  const ParametricDescription* _description;
  std::span<const ParametricDescription::transition_t> _transitions;
  bstring _prefix;
  std::vector<char32_t> _target;
  std::unique_ptr<uint32_t[]> _slot_values;
  Slots _slot_of;
  std::vector<TargetChar> _chars;
  std::vector<uint64_t> _chi;
  std::vector<uint64_t> _partials;
  std::array<bool, 256> _leads{};
  uint32_t _chi_size;
  byte_type _no_distance;
  TextUnit _unit;
  KeyBytes _bytes;
  mutable std::vector<uint32_t> _steps;
  size_t _slots{0};
  size_t _offsets{0};
  size_t _stride{0};
  size_t _words{0};
  uint64_t _mask;
};

template<TextUnit kTextUnit>
class BasicLevenshteinAcceptor final : public LevenshteinAcceptor {
 public:
  static constexpr TextUnit kUnit = kTextUnit;

  BasicLevenshteinAcceptor(const ParametricDescription& description,
                           bytes_view prefix, bytes_view target)
    : LevenshteinAcceptor{description, prefix, target, kUnit} {}
  BasicLevenshteinAcceptor(const ParametricDescription&&, bytes_view,
                           bytes_view) = delete;

  State Step(const State& state, byte_type label) const noexcept {
    if constexpr (kUnit == TextUnit::Byte) {
      if (state.phase == 0) [[likely]] {
        return StepChar(state, label);
      }
    } else if (state.phase == 0) {
      if (label < 0x80) [[likely]] {
        return StepChar(state, label);
      }
      if (label >= 0xC2 && label < 0xE0) {
        return {state.pstate, state.offset, Lead(label, 0x1FU), 1};
      }
    } else if (state.phase == 1 && irs::utf8_utils::IsContinuation(label)) {
      return StepChar({state.pstate, state.offset, 0, 0},
                      (state.acc << 6) | (label & 0x3FU));
    }
    return StepSlow(state, label);
  }

  // Whole-term acceptance, for callers that test one key at a time instead of
  // walking a dictionary.
  bool Matches(bytes_view term) const noexcept {
    PayloadType payload{};
    return Matches(term, payload);
  }

  bool Matches(bytes_view term, PayloadType& payload) const noexcept {
    auto state = Start();
    for (const auto label : term) {
      state = Step(state, label);
      if (!Alive(state)) {
        return false;
      }
    }
    return Accept(state, payload);
  }
};

template<typename F>
decltype(auto) LevenshteinAcceptor::Visit(F&& f) const {
  return Resolve<FuzzyUnitAxis>(_unit, [&]<TextUnit kUnit> -> decltype(auto) {
    return f(static_cast<const BasicLevenshteinAcceptor<kUnit>&>(*this));
  });
}

inline std::shared_ptr<const LevenshteinAcceptor> MakeLevenshteinAcceptor(
  const ParametricDescription& description, bytes_view prefix,
  bytes_view target, TextUnit unit) {
  return Resolve<FuzzyUnitAxis>(
    unit, [&]<TextUnit kUnit> -> std::shared_ptr<const LevenshteinAcceptor> {
      return std::make_shared<const BasicLevenshteinAcceptor<kUnit>>(
        description, prefix, target);
    });
}

std::shared_ptr<const LevenshteinAcceptor> MakeLevenshteinAcceptor(
  const ParametricDescription&&, bytes_view, bytes_view, TextUnit) = delete;

class LevenshteinPrefixAcceptor {
 public:
  using PayloadType = LevenshteinAcceptor::PayloadType;
  static constexpr bool kHasPayload = true;
  static constexpr bool kCheapRuns = false;
  static constexpr bool kMayBeUnknown = false;

  struct State {
    LevenshteinAcceptor::State inner;
    PayloadType best;

    bool operator==(const State&) const = default;

    template<typename H>
    friend H AbslHashValue(H h, const State& state) {
      return H::combine(std::move(h), state.inner, state.best);
    }
  };

  template<typename F>
  decltype(auto) Visit(F&& f) const;

 protected:
  explicit LevenshteinPrefixAcceptor(
    std::shared_ptr<const LevenshteinAcceptor> inner) noexcept
    : _inner{std::move(inner)} {}

 public:
  const std::shared_ptr<const LevenshteinAcceptor>& Inner() const noexcept {
    return _inner;
  }

  State Start() const noexcept { return Settle({_inner->Start(), kNone}); }

  bytes_view LowerBound() const noexcept { return _inner->LowerBound(); }

  const KeyBytes& Bytes() const noexcept { return _inner->Bytes(); }

  std::array<uint8_t, 256> Bytemap() const { return _inner->Bytemap(); }

  size_t MaxStates() const noexcept {
    return (_inner->MaxStates() + 1) * (_inner->MaxDistance() + 1);
  }

  static bool Alive(const State& state) noexcept {
    return state.best != kNone || LevenshteinAcceptor::Alive(state.inner);
  }

  static bool Accept(const State& state, PayloadType& payload) noexcept {
    payload = state.best;
    return state.best != kNone;
  }

  bool LiveRange(const State& state, uint32_t& lo,
                 uint32_t& hi) const noexcept {
    if (state.best != kNone) {
      lo = 0;
      hi = std::numeric_limits<byte_type>::max();
      return true;
    }
    return _inner->LiveRange(state.inner, lo, hi);
  }

 protected:
  static constexpr PayloadType kNone = std::numeric_limits<PayloadType>::max();

  static bool Settled(const State& state) noexcept {
    return state.best == 0 || !LevenshteinAcceptor::Alive(state.inner);
  }

  State Settle(State state) const noexcept {
    PayloadType distance{};
    if (_inner->Accept(state.inner, distance) && distance < state.best) {
      state.best = distance;
    }
    if (Settled(state)) {
      state.inner = {};
    }
    return state;
  }

  std::shared_ptr<const LevenshteinAcceptor> _inner;
};

template<TextUnit kTextUnit>
class BasicLevenshteinPrefixAcceptor final : public LevenshteinPrefixAcceptor {
 public:
  using Fuzzy = BasicLevenshteinAcceptor<kTextUnit>;
  static constexpr TextUnit kUnit = kTextUnit;

  explicit BasicLevenshteinPrefixAcceptor(
    std::shared_ptr<const Fuzzy> inner) noexcept
    : LevenshteinPrefixAcceptor{std::move(inner)} {}

  State Step(const State& state, byte_type label) const noexcept {
    if (Settled(state)) {
      return state;
    }
    return Settle({static_cast<const Fuzzy&>(*_inner).Step(state.inner, label),
                   state.best});
  }

  bool Matches(bytes_view term) const noexcept {
    PayloadType payload{};
    return Matches(term, payload);
  }

  bool Matches(bytes_view term, PayloadType& payload) const noexcept {
    auto state = Start();
    for (const auto label : term) {
      if (Settled(state)) {
        break;
      }
      state = Step(state, label);
    }
    return Accept(state, payload);
  }
};

template<typename F>
decltype(auto) LevenshteinPrefixAcceptor::Visit(F&& f) const {
  return _inner->Visit(
    [&]<TextUnit kUnit>(
      const BasicLevenshteinAcceptor<kUnit>&) -> decltype(auto) {
      return f(
        static_cast<const BasicLevenshteinPrefixAcceptor<kUnit>&>(*this));
    });
}

inline std::shared_ptr<const LevenshteinPrefixAcceptor>
MakeLevenshteinPrefixAcceptor(
  std::shared_ptr<const LevenshteinAcceptor> inner) {
  return inner->Visit(
    [&]<TextUnit kUnit>(const BasicLevenshteinAcceptor<kUnit>& fuzzy)
      -> std::shared_ptr<const LevenshteinPrefixAcceptor> {
      return std::make_shared<const BasicLevenshteinPrefixAcceptor<kUnit>>(
        std::shared_ptr<const BasicLevenshteinAcceptor<kUnit>>{inner, &fuzzy});
    });
}

}  // namespace irs
