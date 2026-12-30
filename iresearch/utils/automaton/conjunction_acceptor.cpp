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

#include "iresearch/utils/automaton/conjunction_acceptor.hpp"

#include <algorithm>
#include <new>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {
namespace {

const LevenshteinAcceptor::State& AutomatonState(
  const LevenshteinAcceptor::State& state) noexcept {
  return state;
}

const LevenshteinAcceptor::State& AutomatonState(
  const LevenshteinPrefixAcceptor::State& state) noexcept {
  return state.inner;
}

const LevenshteinAcceptor::State& StateOf(
  const LevenshteinAcceptor&, const FuzzyConjunction::Row& row) noexcept {
  return row.fuzzy;
}

LevenshteinPrefixAcceptor::State StateOf(
  const LevenshteinPrefixAcceptor&, const FuzzyConjunction::Row& row) noexcept {
  return {row.fuzzy, row.distance};
}

}  // namespace

PatternConjunction::PatternConjunction(
  std::span<const std::shared_ptr<const RegexpAcceptor>> patterns,
  bytes_view lower, const KeyBytes& bytes)
  : _size{patterns.size()}, _lower{lower}, _bytes{bytes} {
  SDB_ASSERT(_size <= kMaxPatterns);
  const auto shortest = [](std::span<const bstring> set) {
    size_t size = set.empty() ? 0 : std::numeric_limits<size_t>::max();
    for (const auto& suffix : set) {
      size = std::min(size, suffix.size());
    }
    return size;
  };
  for (size_t i = 0; i != _size; ++i) {
    const auto& pattern = *patterns[i];
    SDB_ASSERT(pattern.ok());
    _patterns[i] = patterns[i];
    _lower = std::max(_lower, pattern.LowerBound());
    if (pattern.ExemptKeys().empty() &&
        shortest(pattern.RequiredSuffixes()) > shortest(_suffixes)) {
      _suffixes = pattern.RequiredSuffixes();
    }
    if (pattern.RequiredInfix().size() > _infix.size()) {
      _infix = pattern.RequiredInfix();
    }
    Join(_bytes, pattern.Bytes());
  }
}

bool PatternConjunction::Matches(bytes_view term) const {
  for (size_t i = 0; i != _size; ++i) {
    if (!_patterns[i]->Matches(term)) {
      return false;
    }
  }
  return true;
}

uint64_t PatternConjunction::ClassKey(uint32_t label) const noexcept {
  uint64_t key = 0;
  for (size_t i = 0; i != _size; ++i) {
    key = (key << 8) | _patterns[i]->Bytemap()[label];
  }
  return key;
}

PatternConjunction::Parts PatternConjunction::StartParts() const noexcept {
  Parts start{};
  for (size_t i = 0; i != _size; ++i) {
    start[i] = _patterns[i]->Start();
  }
  return start;
}

IRS_FORCE_INLINE bool PatternConjunction::StepParts(const Parts& from,
                                                    byte_type label,
                                                    Parts& to) const {
  for (size_t i = 0; i != _size; ++i) {
    to[i] = _patterns[i]->Step(from[i], label);
    if (to[i]->dead) {
      return false;
    }
  }
  return true;
}

IRS_FORCE_INLINE bool PatternConjunction::AnyDead(
  const Parts& parts) const noexcept {
  for (size_t i = 0; i != _size; ++i) {
    if (parts[i]->dead) {
      return true;
    }
  }
  return false;
}

IRS_FORCE_INLINE void PatternConjunction::SetParts(
  auto& row, const Parts& parts) const noexcept {
  row.parts = parts;
  for (size_t i = 0; i != _size; ++i) {
    row.accept = row.accept && parts[i]->accept;
    row.unknown = row.unknown || parts[i]->unknown;
  }
}

RegexpConjunction::RegexpConjunction(
  std::span<const std::shared_ptr<const RegexpAcceptor>> patterns,
  size_t max_mem)
  : PatternConjunction{patterns, {}, {.dead = {}}}, RangedAutomaton{max_mem} {
  SplitClasses([&](uint32_t label) { return ClassKey(label); });
  AddTraps();
  _start = InternLocked(StartParts());
}

RegexpConjunction::State RegexpConjunction::TargetLocked(
  const Row& from, byte_type label) const {
  Parts parts{};
  return StepParts(from.parts, label, parts) ? InternLocked(parts) : _dead;
}

RegexpConjunction::State RegexpConjunction::InternLocked(
  const Parts& parts) const {
  if (AnyDead(parts)) {
    return _dead;
  }
  const auto [it, inserted] = _rows.try_emplace(parts, nullptr);
  if (!inserted) {
    return it->second;
  }
  Row* row = TryNewRow();
  if (!row) {
    _rows.erase(it);
    return _unknown;
  }
  row->accept = true;
  SetParts(*row, parts);
  it->second = row;
  return row;
}

FuzzyConjunction::FuzzyConjunction(
  std::span<const std::shared_ptr<const RegexpAcceptor>> patterns,
  bytes_view lower, const KeyBytes& bytes, const ByteClasses& fuzzy_bytemap,
  size_t max_mem, bool starts_with, TextUnit unit)
  : PatternConjunction{patterns, lower, bytes},
    LazyAutomaton{max_mem},
    _starts_with{starts_with},
    _unit{unit} {
  if (patterns.empty()) {
    SetClasses(fuzzy_bytemap.data());
  } else {
    SplitClasses([&](uint32_t label) {
      return (ClassKey(label) << 8) | fuzzy_bytemap[label];
    });
  }
  _dead = NewTrap();
  _dead->dead = true;
  _dead->range.store(PackRange(1, 0), std::memory_order_relaxed);
  _unknown = NewTrap();
  _unknown->unknown = true;
  _unknown->range.store(PackRange(0, kMaxLabel), std::memory_order_relaxed);
}

IRS_FORCE_INLINE FuzzyConjunction::State FuzzyConjunction::Link(
  State from, uint8_t c, bool alive, auto&& intern) const {
  auto& slot = const_cast<Row*>(from)->Next()[c];
  if (!alive) {
    slot.store(_dead, std::memory_order_release);
    return _dead;
  }
  absl::MutexLock lock{&_mutex};
  if (const auto* next = slot.load(std::memory_order_relaxed)) {
    return next;
  }
  const State next = intern();
  slot.store(next, std::memory_order_release);
  return next;
}

template<typename A>
FuzzyConjunction::State FuzzyConjunctionOf<A>::StartLocked() const {
  return InternLocked(StartParts(), _fuzzy->Start());
}

template<typename A>
IRS_FORCE_INLINE FuzzyConjunction::State FuzzyConjunctionOf<A>::StepMissed(
  State from, uint8_t c) const {
  const auto label = _representative[c];
  const auto state = _fuzzy->Step(StateOf(*_fuzzy, *from), label);
  Parts parts{};
  const bool alive =
    _fuzzy->Alive(state) && StepParts(from->parts, label, parts);
  return Link(from, c, alive, [&] { return InternLocked(parts, state); });
}

template<typename A>
IRS_FORCE_INLINE uint32_t FuzzyConjunctionOf<A>::RangeOf(Row& row) const {
  uint32_t lo = 1;
  uint32_t hi = 0;
  _fuzzy->LiveRange(StateOf(*_fuzzy, row), lo, hi);
  for (size_t i = 0; i != _size && lo <= hi; ++i) {
    uint32_t part_lo = 1;
    uint32_t part_hi = 0;
    _patterns[i]->LiveRange(row.parts[i], part_lo, part_hi);
    lo = std::max(lo, part_lo);
    hi = std::min(hi, part_hi);
  }
  if (lo > hi) {
    lo = 1;
    hi = 0;
  }
  const auto range = PackRange(lo, hi);
  row.range.store(range, std::memory_order_release);
  return range;
}

template<typename A>
IRS_FORCE_INLINE bool FuzzyConjunctionOf<A>::MatchesOf(
  bytes_view term, PayloadType& payload) const {
  return PatternConjunction::Matches(term) && _fuzzy->Matches(term, payload);
}

template<typename A>
FuzzyConjunction::State FuzzyConjunctionOf<A>::InternLocked(
  const Parts& parts, const AcceptorState& state) const {
  SDB_ASSERT(_fuzzy->Alive(state));
  if (AnyDead(parts)) {
    return _dead;
  }
  const auto [it, inserted] = _rows.try_emplace(Key{parts, state}, nullptr);
  if (!inserted) {
    return it->second;
  }
  Row* row = TryNewRow();
  if (!row) {
    _rows.erase(it);
    return _unknown;
  }
  row->fuzzy = AutomatonState(state);
  row->accept = _fuzzy->Accept(state, row->distance);
  SetParts(*row, parts);
  it->second = row;
  return row;
}

void FuzzyConjunction::InternStart() {
  absl::MutexLock lock{&_mutex};
  _start = Visit([](const auto& typed) { return typed.StartLocked(); });
}

bool FuzzyConjunction::Matches(bytes_view term) const {
  PayloadType payload{};
  return Matches(term, payload);
}

bool FuzzyConjunction::Matches(bytes_view term, PayloadType& payload) const {
  return Visit([&](const auto& typed)
                 IRS_FORCE_INLINE { return typed.MatchesOf(term, payload); });
}

FuzzyConjunction::State FuzzyConjunction::StepSlow(State from,
                                                   uint8_t c) const {
  return Visit([&](const auto& typed)
                 IRS_FORCE_INLINE { return typed.StepMissed(from, c); });
}

uint32_t FuzzyConjunction::Range(Row& row) const {
  return Visit([&](const auto& typed)
                 IRS_FORCE_INLINE { return typed.RangeOf(row); });
}

}  // namespace irs
