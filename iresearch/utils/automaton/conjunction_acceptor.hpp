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

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/automaton/lazy_automaton.hpp"
#include "iresearch/utils/automaton/levenshtein_acceptor.hpp"
#include "iresearch/utils/automaton/ranged_automaton.hpp"
#include "iresearch/utils/automaton/regexp_acceptor.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/utils/string/text_unit.hpp"

namespace irs {

class PatternConjunction {
 public:
  static constexpr size_t kMaxPatterns = 4;

  using Parts = std::array<RegexpAcceptor::State, kMaxPatterns>;

  bytes_view LowerBound() const noexcept { return _lower; }

  std::span<const bstring> RequiredSuffixes() const noexcept {
    return _suffixes;
  }

  std::span<const RegexpAcceptor::ExemptKey> ExemptKeys() const noexcept {
    return {};
  }

  bytes_view RequiredInfix() const noexcept { return _infix; }

  const KeyBytes& Bytes() const noexcept { return _bytes; }

  bool Matches(bytes_view term) const;

 protected:
  PatternConjunction(
    std::span<const std::shared_ptr<const RegexpAcceptor>> patterns,
    bytes_view lower, const KeyBytes& bytes);

  uint64_t ClassKey(uint32_t label) const noexcept;
  Parts StartParts() const noexcept;
  bool StepParts(const Parts& from, byte_type label, Parts& to) const;
  bool AnyDead(const Parts& parts) const noexcept;
  void SetParts(auto& row, const Parts& parts) const noexcept;

  std::array<std::shared_ptr<const RegexpAcceptor>, kMaxPatterns> _patterns;
  size_t _size;

 private:
  bytes_view _lower;
  std::span<const bstring> _suffixes;
  bytes_view _infix;
  KeyBytes _bytes;
};

struct RegexpConjunctionRow : RangedRow {
  PatternConjunction::Parts parts{};
};

class RegexpConjunction : public PatternConjunction,
                          public RangedAutomaton<RegexpConjunctionRow> {
 public:
  explicit RegexpConjunction(
    std::span<const std::shared_ptr<const RegexpAcceptor>> patterns,
    size_t max_mem = RegexpAcceptor::kDefaultMaxDfaMem);

  State TargetLocked(const Row& from, byte_type label) const;

 private:
  State InternLocked(const Parts& parts) const;

  mutable containers::FlatHashMap<Parts, Row*> _rows;
};

struct FuzzyConjunctionRow : LazyRow {
  PatternConjunction::Parts parts{};
  LevenshteinAcceptor::State fuzzy{};
  std::atomic<uint32_t> range{0};
  bool accept{false};
  bool dead{false};
  bool unknown{false};
  LevenshteinAcceptor::PayloadType distance{0};
};

class FuzzyConjunction : public PatternConjunction,
                         public LazyAutomaton<FuzzyConjunctionRow> {
 public:
  virtual ~FuzzyConjunction() = default;

  using PayloadType = LevenshteinAcceptor::PayloadType;
  static constexpr bool kHasPayload = true;
  static constexpr bool kCheapRuns = false;

  State StepSlow(State from, uint8_t c) const;

  bool Accept(State state, PayloadType& payload) const noexcept {
    payload = state->distance;
    return state->accept;
  }

  bool LiveRange(State state, uint32_t& lo, uint32_t& hi) const {
    auto range = state->range.load(std::memory_order_acquire);
    if (range == 0) [[unlikely]] {
      range = Range(const_cast<Row&>(*state));
    }
    lo = (range >> 8) & 0xFFU;
    hi = range & 0xFFU;
    return lo <= hi;
  }

  bool Matches(bytes_view term) const;

  bool Matches(bytes_view term, PayloadType& payload) const;

  bool HasPatterns() const noexcept { return _size != 0; }

  template<typename F>
  IRS_FORCE_INLINE decltype(auto) Visit(F&& f) const;

 protected:
  FuzzyConjunction(
    std::span<const std::shared_ptr<const RegexpAcceptor>> patterns,
    bytes_view lower, const KeyBytes& bytes, const ByteClasses& fuzzy_bytemap,
    size_t max_mem, bool starts_with, TextUnit unit);

  void InternStart();

  static constexpr uint32_t PackRange(uint32_t lo, uint32_t hi) noexcept {
    return kRanged | (lo << 8) | hi;
  }

  IRS_FORCE_INLINE State Link(State from, uint8_t c, bool alive,
                              auto&& intern) const;

 private:
  static constexpr uint32_t kRanged = uint32_t{1} << 16;

  uint32_t Range(Row& row) const;

  bool _starts_with;
  TextUnit _unit;
};

template<typename A>
class FuzzyConjunctionOf final : public FuzzyConjunction {
 public:
  FuzzyConjunctionOf(
    std::span<const std::shared_ptr<const RegexpAcceptor>> patterns,
    std::shared_ptr<const A> fuzzy,
    size_t max_mem = RegexpAcceptor::kDefaultMaxDfaMem)
    : FuzzyConjunction{
        patterns,       fuzzy->LowerBound(),
        fuzzy->Bytes(), fuzzy->Bytemap(),
        max_mem,        std::is_base_of_v<LevenshteinPrefixAcceptor, A>,
        A::kUnit},
      _fuzzy{std::move(fuzzy)} {
    InternStart();
  }

  static std::unique_ptr<const FuzzyConjunction> Make(
    std::shared_ptr<const A> fuzzy,
    size_t max_mem = RegexpAcceptor::kDefaultMaxDfaMem) {
    auto dfa = std::make_unique<const FuzzyConjunctionOf>(
      std::span<const std::shared_ptr<const RegexpAcceptor>>{},
      std::move(fuzzy), max_mem);
    if ((dfa->_fuzzy->MaxStates() + 2) * dfa->RowBytes() > max_mem) {
      return nullptr;
    }
    return dfa;
  }

  const A& Fuzzy() const noexcept { return *_fuzzy; }

  State StartLocked() const;
  IRS_FORCE_INLINE State StepMissed(State from, uint8_t c) const;
  IRS_FORCE_INLINE uint32_t RangeOf(Row& row) const;
  IRS_FORCE_INLINE bool MatchesOf(bytes_view term, PayloadType& payload) const;

 private:
  using AcceptorState = A::State;

  struct Key {
    Parts parts;
    AcceptorState state;

    bool operator==(const Key&) const = default;

    template<typename H>
    friend H AbslHashValue(H h, const Key& key) {
      return H::combine(std::move(h), key.parts, key.state);
    }
  };

  State InternLocked(const Parts& parts, const AcceptorState& state) const;

  std::shared_ptr<const A> _fuzzy;
  mutable containers::FlatHashMap<Key, Row*> _rows;
};

template<typename F>
IRS_FORCE_INLINE decltype(auto) FuzzyConjunction::Visit(F&& f) const {
  return Resolve(
    _starts_with, [&]<bool kStartsWith> IRS_FORCE_INLINE -> decltype(auto) {
      return Resolve<FuzzyUnitAxis>(
        _unit, [&]<TextUnit kUnit> IRS_FORCE_INLINE -> decltype(auto) {
          using Fuzzy =
            std::conditional_t<kStartsWith,
                               BasicLevenshteinPrefixAcceptor<kUnit>,
                               BasicLevenshteinAcceptor<kUnit>>;
          return f(static_cast<const FuzzyConjunctionOf<Fuzzy>&>(*this));
        });
    });
}

}  // namespace irs
