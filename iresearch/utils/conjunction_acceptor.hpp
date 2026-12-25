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
#include <memory>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/levenshtein_acceptor.hpp"
#include "iresearch/utils/regexp_acceptor.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/text_unit.hpp"

namespace irs {

class RowArena {
 public:
  std::byte* Allocate(size_t bytes);

  size_t Size() const noexcept { return _size; }

 private:
  static constexpr size_t kFirstChunkBytes = size_t{4} << 10;
  static constexpr size_t kChunkBytes = size_t{64} << 10;

  std::vector<std::unique_ptr<std::byte[]>> _chunks;
  size_t _used{0};
  size_t _capacity{0};
  size_t _size{0};
};

class RegexpConjunction {
 public:
  static constexpr size_t kMaxPatterns = 4;

  using PayloadType = RegexpAcceptor::PayloadType;
  static constexpr bool kHasPayload = false;
  static constexpr bool kCheapRuns = true;
  static constexpr bool kMayBeUnknown = true;

  using Parts = std::array<RegexpAcceptor::State, kMaxPatterns>;

  struct Row {
    RegexpAcceptor::Mask loop;
    Parts parts{};
    std::atomic_bool built{false};
    bool accept{false};
    bool dead{false};
    bool unknown{false};
    uint8_t lo{1};
    uint8_t hi{0};

    std::atomic<const Row*>* Next() noexcept {
      return reinterpret_cast<std::atomic<const Row*>*>(this + 1);
    }
    const std::atomic<const Row*>* Next() const noexcept {
      return reinterpret_cast<const std::atomic<const Row*>*>(this + 1);
    }
  };

  using State = const Row*;

  explicit RegexpConjunction(
    std::span<const std::shared_ptr<const RegexpAcceptor>> patterns,
    size_t max_mem = RegexpAcceptor::kDefaultMaxDfaMem);
  RegexpConjunction(const RegexpConjunction&) = delete;
  RegexpConjunction& operator=(const RegexpConjunction&) = delete;

  State Start() const noexcept { return _start; }

  bytes_view LowerBound() const noexcept { return _lower; }

  std::span<const bstring> RequiredSuffixes() const noexcept {
    return _suffixes;
  }

  std::span<const RegexpAcceptor::ExemptKey> ExemptKeys() const noexcept {
    return {};
  }

  bytes_view RequiredInfix() const noexcept { return _infix; }

  const KeyBytes& Bytes() const noexcept { return _bytes; }

  static bool Alive(State state) noexcept { return !state->dead; }

  static bool Unknown(State state) noexcept { return state->unknown; }

  State Step(State from, byte_type label) const {
    const auto c = _bytemap[label];
    if (const auto* next = from->Next()[c].load(std::memory_order_acquire))
      [[likely]] {
      return next;
    }
    return StepSlow(from, c);
  }

  size_t StepRun(State from, const byte_type* p, size_t n, State& out) const {
    const auto i = RegexpAcceptor::Stay(Built(from).loop, p, n);
    out = i == n ? from : Step(from, p[i]);
    return i;
  }

  bool Accept(State state, PayloadType& payload) const noexcept {
    payload = 0;
    return state->accept;
  }

  bool LiveRange(State state, uint32_t& lo, uint32_t& hi) const {
    const auto& row = Built(state);
    lo = row.lo;
    hi = row.hi;
    return row.lo <= row.hi;
  }

  bool Matches(bytes_view term) const;

 private:
  const Row& Built(State state) const {
    if (!state->built.load(std::memory_order_acquire)) [[unlikely]] {
      Build(const_cast<Row*>(state));
    }
    return *state;
  }

  State StepSlow(State from, uint8_t c) const;
  void Build(Row* row) const;
  void BuildLocked(Row* row) const;
  State InternLocked(const Parts& parts) const;

  std::array<std::shared_ptr<const RegexpAcceptor>, kMaxPatterns> _patterns;
  size_t _size;
  std::array<uint8_t, RegexpAcceptor::kMaxLabel + 1> _bytemap{};
  std::array<uint8_t, RegexpAcceptor::kMaxLabel + 1> _representative{};
  uint32_t _classes{0};
  bytes_view _lower;
  std::span<const bstring> _suffixes;
  bytes_view _infix;
  KeyBytes _bytes;
  size_t _max_mem;
  mutable absl::Mutex _mutex;
  mutable containers::FlatHashMap<Parts, Row*> _rows;
  mutable RowArena _arena;
  Row* _dead{nullptr};
  Row* _unknown{nullptr};
  State _start{nullptr};
};

class FuzzyConjunction {
 public:
  virtual ~FuzzyConjunction() = default;

  using PayloadType = LevenshteinAcceptor::PayloadType;
  static constexpr bool kHasPayload = true;
  static constexpr bool kCheapRuns = false;
  static constexpr bool kMayBeUnknown = true;

  using Parts = RegexpConjunction::Parts;

  struct Row {
    Parts parts{};
    LevenshteinAcceptor::State fuzzy{};
    std::atomic<uint32_t> range{0};
    bool accept{false};
    bool dead{false};
    bool unknown{false};
    PayloadType distance{0};

    std::atomic<const Row*>* Next() noexcept {
      return reinterpret_cast<std::atomic<const Row*>*>(this + 1);
    }
    const std::atomic<const Row*>* Next() const noexcept {
      return reinterpret_cast<const std::atomic<const Row*>*>(this + 1);
    }
  };

  using State = const Row*;

  FuzzyConjunction(const FuzzyConjunction&) = delete;
  FuzzyConjunction& operator=(const FuzzyConjunction&) = delete;

  State Start() const noexcept { return _start; }

  bytes_view LowerBound() const noexcept { return _lower; }

  std::span<const bstring> RequiredSuffixes() const noexcept {
    return _suffixes;
  }

  std::span<const RegexpAcceptor::ExemptKey> ExemptKeys() const noexcept {
    return {};
  }

  bytes_view RequiredInfix() const noexcept { return _infix; }

  const KeyBytes& Bytes() const noexcept { return _bytes; }

  static bool Alive(State state) noexcept { return !state->dead; }

  static bool Unknown(State state) noexcept { return state->unknown; }

  State Step(State from, byte_type label) const {
    const auto c = _bytemap[label];
    if (const auto* next = from->Next()[c].load(std::memory_order_acquire))
      [[likely]] {
      return next;
    }
    return StepSlow(from, c);
  }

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
    bytes_view lower, const KeyBytes& bytes,
    const std::array<uint8_t, 256>& fuzzy_bytemap, size_t max_mem,
    bool starts_with, TextUnit unit);

  void InternStart();

  static constexpr uint32_t PackRange(uint32_t lo, uint32_t hi) noexcept {
    return kRanged | (lo << 8) | hi;
  }

  Parts StartParts() const noexcept;
  size_t RowSize() const noexcept;
  Row* NewRowLocked() const;
  IRS_FORCE_INLINE State Link(State from, uint8_t c, bool alive,
                              auto&& intern) const;

  std::array<std::shared_ptr<const RegexpAcceptor>,
             RegexpConjunction::kMaxPatterns>
    _patterns;
  size_t _size;
  std::array<uint8_t, RegexpAcceptor::kMaxLabel + 1> _representative{};
  mutable absl::Mutex _mutex;
  Row* _dead{nullptr};
  Row* _unknown{nullptr};
  State _start{nullptr};

 private:
  static constexpr uint32_t kRanged = uint32_t{1} << 16;

  State StepSlow(State from, uint8_t c) const;
  uint32_t Range(Row& row) const;

  bool _starts_with;
  TextUnit _unit;
  std::array<uint8_t, RegexpAcceptor::kMaxLabel + 1> _bytemap{};
  uint32_t _classes{0};
  bytes_view _lower;
  std::span<const bstring> _suffixes;
  bytes_view _infix;
  KeyBytes _bytes;
  size_t _max_mem;
  mutable RowArena _arena;
};

template<typename A>
class FuzzyConjunctionOf final : public FuzzyConjunction {
 public:
  FuzzyConjunctionOf(
    std::span<const std::shared_ptr<const RegexpAcceptor>> patterns,
    std::shared_ptr<const A> fuzzy,
    size_t max_mem = RegexpAcceptor::kDefaultMaxDfaMem)
    : FuzzyConjunction{patterns,
                       fuzzy->LowerBound(),
                       fuzzy->Bytes(),
                       fuzzy->Bytemap(),
                       max_mem,
                       std::is_base_of_v<LevenshteinPrefixAcceptor, A>,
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
    if ((dfa->_fuzzy->MaxStates() + 2) * dfa->RowSize() > max_mem) {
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
  using AcceptorState = typename A::State;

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
  mutable containers::NodeHashMap<Key, Row*> _rows;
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
