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

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <span>

#include "iresearch/formats/term_dict/index.hpp"
#include "iresearch/utils/bits/byte_set.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs::term_dict {

struct LabelRange {
  uint32_t lo;
  uint32_t hi;
};

template<typename A>
LabelRange LiveRangeOf(const A& a, const typename A::State& state) {
  LabelRange range{.lo = 1, .hi = 0};
  a.LiveRange(state, range.lo, range.hi);
  return range;
}

inline constexpr size_t kMaxGuess = 4;

using Tail = std::array<byte_type, kMaxGuess>;

template<typename A>
size_t Continuation(const A& a, const typename A::State& state,
                    std::span<byte_type> tail) {
  if constexpr (A::kMayBeUnknown) {
    if (A::Unknown(state)) {
      return 0;
    }
  }
  typename A::PayloadType payload{};
  if (tail.empty() || a.Accept(state, payload)) {
    return 0;
  }
  const auto range = LiveRangeOf(a, state);
  for (uint32_t label = range.lo; label <= range.hi; ++label) {
    const auto next = a.Step(state, static_cast<byte_type>(label));
    if (!A::Alive(next)) {
      continue;
    }
    if (label == 0) {
      return 0;
    }
    const size_t rest = Continuation(a, next, tail.subspan(1));
    tail[0] = static_cast<byte_type>(label);
    return rest + 1;
  }
  return 0;
}

struct Branch {
  size_t extra;
  Tail tail;
  uint32_t label;
};

template<typename A>
Branch NextBranch(const A& a, const typename A::State& state, uint32_t from,
                  LabelRange range) {
  Branch branch{.extra = 0, .tail = {}, .label = kNoLabel};
  for (uint32_t label = std::max(from, range.lo); label <= range.hi; ++label) {
    const auto next = a.Step(state, static_cast<byte_type>(label));
    if (A::Alive(next)) {
      branch.label = label;
      branch.extra = Continuation(a, next, branch.tail);
      return branch;
    }
  }
  return branch;
}

template<typename A>
class Targeter {
 public:
  using State = typename A::State;

  Targeter(const A& a, size_t k)
    : _a{&a}, _states(k + 1, a.Start()), _ranges(k + 1) {}

  const State& StateAt(size_t depth) const noexcept { return _states[depth]; }
  void SetState(size_t depth, const State& state) {
    Reserve(depth);
    _states[depth] = state;
    _ranged = std::min(_ranged, depth);
  }
  void Assign(bytes_view prefix, bytes_view key) {
    _target.Assign(prefix, key);
  }
  bytes_view Key() const noexcept { return _target.Key(); }
  Probe View() const noexcept { return _target.View(); }

  LabelRange LiveRange(size_t depth) {
    if (depth >= _ranged) {
      for (size_t i = _ranged; i <= depth; ++i) {
        _ranges[i].hi = kUnranged;
      }
      _ranged = depth + 1;
    }
    auto& range = _ranges[depth];
    if (range.hi == kUnranged) {
      range = LiveRangeOf(*_a, _states[depth]);
    }
    return range;
  }

  size_t StepAlong(bytes_view path, size_t depth) {
    Reserve(path.size());
    _ranged = std::min(_ranged, depth + 1);
    if constexpr (A::kCheapRuns) {
      while (depth != path.size()) {
        const auto from = _states[depth];
        State next{};
        const size_t run =
          _a->StepRun(from, path.data() + depth, path.size() - depth, next);
        std::fill_n(_states.begin() + depth + 1, run, from);
        depth += run;
        if (depth == path.size()) {
          break;
        }
        if (!A::Alive(next)) {
          return depth;
        }
        _states[++depth] = next;
      }
      return depth;
    }
    for (; depth != path.size(); ++depth) {
      const auto next = _a->Step(_states[depth], path[depth]);
      if (!A::Alive(next)) {
        return depth;
      }
      _states[depth + 1] = next;
    }
    return depth;
  }

  bool NextTarget(bytes_view path, size_t& depth, size_t floor) {
    SDB_ASSERT(depth >= floor && depth < path.size());
    for (;;) {
      const auto branch =
        NextBranch(*_a, _states[depth], path[depth] + 1u, LiveRange(depth));
      if (branch.label != kNoLabel) {
        auto* target = Retarget(path, depth, 1 + branch.extra);
        target[0] = static_cast<byte_type>(branch.label);
        std::memcpy(target + 1, branch.tail.data(), branch.extra);
        return true;
      }
      if (depth == floor) {
        return false;
      }
      --depth;
    }
  }

  bool TargetFrom(bytes_view key, size_t& valid, size_t floor) {
    size_t depth = StepAlong(key, valid);
    if (depth == key.size()) {
      Tail tail;
      const size_t extra = Continuation(*_a, _states[depth], tail);
      std::memcpy(Retarget(key, key.size(), extra), tail.data(), extra);
      valid = depth;
      return true;
    }
    if (!NextTarget(key, depth, floor)) {
      return false;
    }
    valid = depth;
    return true;
  }

 private:
  static constexpr uint32_t kUnranged = std::numeric_limits<uint32_t>::max();

  IRS_FORCE_INLINE void Reserve(size_t depth) {
    if (_states.size() <= depth) [[unlikely]] {
      Grow(depth);
    }
  }

  IRS_NO_INLINE void Grow(size_t depth) {
    _states.resize(depth + 1);
    _ranges.resize(depth + 1);
  }

  byte_type* Retarget(bytes_view path, size_t keep, size_t extra) {
    const bool own = path.data() == _target.Data();
    auto* target = _target.Resize(keep + extra);
    if (!own) {
      std::memcpy(target, path.data(), keep);
    }
    return target + keep;
  }

  const A* _a;
  size_t _ranged = 0;
  containers::SmallVector<State, 64> _states;
  containers::SmallVector<LabelRange, 64> _ranges;
  PaddedKey _target;
};

template<typename A>
bool MatchesByLiteral(const A& a) noexcept {
  if constexpr (requires { a.MatchesByLiteral(); }) {
    return a.MatchesByLiteral();
  } else {
    return false;
  }
}

template<typename A>
bool UsesTrie(const DictIndex& index, const A& a) noexcept {
  return index.Gated() && !index.Trie().Empty() && !MatchesByLiteral(a) &&
         index.MayHoldAny(a.Bytes().dead);
}

struct BlockRange {
  static constexpr uint32_t kLast = std::numeric_limits<uint32_t>::max();

  uint32_t begin = 0;
  uint32_t end = kLast;
};

template<typename A>
class BlockMasks {
 public:
  BlockMasks(const DictIndex& index, const A& a, BlockRange part) noexcept
    : _index{&index},
      _a{&a},
      _part{
        .begin = part.begin,
        .end = std::min(part.end, index.Blocks()),
      } {}

  uint32_t End() const noexcept { return _part.end; }

  void StopAt(uint32_t block) noexcept {
    _part.end = std::min(_part.end, block);
  }

  bool Holds(uint32_t block) noexcept {
    return block >= _part.begin && block < _part.end &&
           _index->Holds(block, Need());
  }

  bool Prunes() noexcept {
    const auto& need = Need();
    return need.bits != 0 || need.impossible || _part.begin != 0 ||
           _part.end != _index->Blocks();
  }

  uint32_t NextHolding(uint32_t block) noexcept {
    const auto& need = Need();
    const uint32_t blocks = _index->Blocks();
    if (need.impossible) {
      return blocks;
    }
    block = std::max(block, _part.begin);
    while (block < _part.end && !_index->Holds(block, need)) {
      ++block;
    }
    return block < _part.end ? block : blocks;
  }

 private:
  const BlockNeed& Need() noexcept {
    if (!_needed) [[unlikely]] {
      _need = _index->NeedOf(_a->Bytes().required);
      _needed = true;
    }
    return _need;
  }

  const DictIndex* _index;
  const A* _a;
  BlockRange _part;
  BlockNeed _need;
  bool _needed = false;
};

class HoldingCursor {
 public:
  template<typename A>
  bool Any(BlockMasks<A>& masks, uint32_t lo, uint32_t hi) noexcept {
    if (lo < _from || lo > _next) {
      _from = lo;
      _next = masks.NextHolding(lo);
    }
    return _next <= hi;
  }

  uint32_t Next() const noexcept { return _next; }

 private:
  uint32_t _from = 1;
  uint32_t _next = 0;
};

}  // namespace irs::term_dict
