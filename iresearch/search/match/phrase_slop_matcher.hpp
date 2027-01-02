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
#include <compare>
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/posting/iterator_pos.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/search/match/phrase_matcher.hpp"
#include "iresearch/search/match/phrase_scaled_matcher.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs {
namespace detail::slop {

struct MatchScratch {
  std::vector<int64_t> shift;
  std::vector<size_t> cursor;
  std::vector<PosAttr::value_t> snap;
  std::vector<uint32_t> snap_start;
  std::vector<uint32_t> snap_end;
  std::vector<score_t> snap_boost;
};

struct GroupPair {
  uint32_t a;
  uint32_t b;
};

template<typename Parent>
uint32_t FindGroup(Parent&& parent, uint32_t x) noexcept {
  while (parent(x) != x) {
    parent(x) = parent(parent(x));
    x = parent(x);
  }
  return x;
}

template<typename Group>
void BuildGroupPairs(size_t n, Group&& group, std::vector<GroupPair>& out) {
  out.clear();
  for (size_t a = 0; a != n; ++a) {
    for (size_t b = a + 1; b != n; ++b) {
      if (group(a) == group(b)) {
        out.push_back({static_cast<uint32_t>(a), static_cast<uint32_t>(b)});
      }
    }
  }
}

template<size_t N, bool Enforce, typename Cursors, typename Collect>
MatchResult SweepOf(Cursors& cur, std::span<const int64_t> offsets,
                    int64_t slop, std::span<const GroupPair> pairs,
                    MatchScratch& scratch, bool early_exit, Collect&& collect) {
  MatchResult res{};
  constexpr bool kStatic = N != kAnyArity;
  const size_t n = kStatic ? N : offsets.size();
  SDB_ASSERT(n == offsets.size());

  [[maybe_unused]] std::array<int64_t, kStatic ? N : 1> inplace;
  auto& shift = [&] -> auto& {
    if constexpr (kStatic) {
      return inplace;
    } else {
      scratch.shift.resize(n);
      return scratch.shift;
    }
  }();

  const auto emit = [&](int64_t width) {
    CountMatch(res, width, cur.Boost());
    collect();
    return !early_exit;
  };

  for (size_t i = 0; i != n; ++i) {
    const auto pos = cur.Start(i);
    if (pos_limits::eof(pos)) {
      return res;
    }
    shift[i] = static_cast<int64_t>(pos) - offsets[i];
  }
  int64_t end = *std::max_element(shift.data(), shift.data() + n);

  const auto take = [&](size_t i, PosAttr::value_t pos) {
    if (pos_limits::eof(pos)) {
      return false;
    }
    shift[i] = static_cast<int64_t>(pos) - offsets[i];
    end = std::max(end, shift[i]);
    return true;
  };
  const auto advance = [&](size_t i) { return take(i, cur.Advance(i)); };

  const auto resolve = [&] {
    if constexpr (!Enforce) {
      return true;
    } else {
      for (;;) {
        size_t a = n;
        size_t b = n;
        for (const auto& pair : pairs) {
          if (shift[pair.a] + offsets[pair.a] ==
              shift[pair.b] + offsets[pair.b]) {
            a = pair.a;
            b = pair.b;
            break;
          }
        }
        if (a == n) {
          return true;
        }
        const size_t lesser = (shift[a] < shift[b] || (shift[a] == shift[b] &&
                                                       offsets[a] < offsets[b]))
                                ? a
                                : b;
        if (!advance(lesser)) {
          return false;
        }
      }
    }
  };

  size_t least = 0;
  int64_t runner = 0;
  int64_t window = 0;
  const auto refresh = [&] {
    runner = std::numeric_limits<int64_t>::max();
    for (size_t i = 0; i != n; ++i) {
      if (i != least) {
        runner = std::min(runner, shift[i]);
      }
    }
  };
  const auto pick = [&] {
    least = 0;
    for (size_t i = 1; i != n; ++i) {
      if (shift[i] < shift[least]) {
        least = i;
      }
    }
    refresh();
  };

  const auto step = [&](size_t i) {
    if (window > slop) {
      int64_t target = std::min(end - slop, runner + 1);
      if constexpr (Enforce) {
        const int64_t here = shift[i] + offsets[i];
        for (const auto& pair : pairs) {
          const size_t peer = pair.a == i ? pair.b : (pair.b == i ? pair.a : i);
          if (peer == i) {
            continue;
          }
          const int64_t at = shift[peer] + offsets[peer];
          if (at > here) {
            target = std::min(target, at - offsets[i]);
          }
        }
      }
      const int64_t pos = target + offsets[i];
      if (pos > shift[i] + offsets[i]) {
        return take(i, cur.Seek(i, static_cast<PosAttr::value_t>(pos)));
      }
    }
    return advance(i);
  };

  if (!resolve()) {
    return res;
  }
  pick();
  window = end - shift[least];
  cur.Capture();

  for (;;) {
    if (!step(least)) {
      break;
    }
    if (!resolve()) {
      break;
    }
    refresh();
    if (shift[least] > runner) {
      if (window <= slop && !emit(window)) {
        return res;
      }
      pick();
      window = end - shift[least];
      cur.Capture();
    } else {
      const auto tightened = end - shift[least];
      if (tightened < window) {
        window = tightened;
        cur.Capture();
      }
    }
  }
  if (window <= slop) {
    emit(window);
  }
  return res;
}

template<size_t N, typename Cursors, typename Collect>
MatchResult Sweep(Cursors& cur, std::span<const int64_t> offsets, int64_t slop,
                  std::span<const GroupPair> pairs, MatchScratch& scratch,
                  bool early_exit, Collect&& collect) {
  if (!pairs.empty()) {
    return SweepOf<N, true>(cur, offsets, slop, pairs, scratch, early_exit,
                            std::forward<Collect>(collect));
  }
  return SweepOf<N, false>(cur, offsets, slop, pairs, scratch, early_exit,
                           std::forward<Collect>(collect));
}

class SpanCursors {
 public:
  SpanCursors(const TrackedVector<TrackedVector<PosAttr::value_t>>& slots,
              MatchScratch& scratch, std::span<const size_t> first = {})
    : _slots{&slots},
      _first{first},
      _idx{&scratch.cursor},
      _snap{&scratch.snap} {
    _idx->assign(slots.size(), 0);
    _snap->resize(slots.size());
  }

  PosAttr::value_t Start(size_t i) {
    const auto idx = (*_idx)[i] = _first.empty() ? 0 : _first[i];
    const auto& slot = (*_slots)[i];
    return idx < slot.size() ? slot[idx] : pos_limits::eof();
  }

  PosAttr::value_t Advance(size_t i) {
    const auto& slot = (*_slots)[i];
    const auto idx = ++(*_idx)[i];
    return idx < slot.size() ? slot[idx] : pos_limits::eof();
  }

  PosAttr::value_t Seek(size_t i, PosAttr::value_t target) {
    const auto& slot = (*_slots)[i];
    auto& idx = (*_idx)[i];
    while (idx != slot.size() && slot[idx] < target) {
      ++idx;
    }
    return idx != slot.size() ? slot[idx] : pos_limits::eof();
  }

  PosAttr::value_t Value(size_t i) const { return (*_slots)[i][(*_idx)[i]]; }

  void Capture() {
    for (size_t i = 0; i != _slots->size(); ++i) {
      (*_snap)[i] = Value(i);
    }
  }

  score_t Boost() const noexcept { return kNoBoost; }

  const std::vector<PosAttr::value_t>& Snapshot() const noexcept {
    return *_snap;
  }

 private:
  const TrackedVector<TrackedVector<PosAttr::value_t>>* _slots;
  std::span<const size_t> _first;
  std::vector<size_t>* _idx;
  std::vector<PosAttr::value_t>* _snap;
};

struct MatchSpan {
  auto operator<=>(const MatchSpan&) const noexcept = default;

  PosAttr::value_t leftmost;
  PosAttr::value_t rightmost;
  uint32_t leftmost_slot;
  uint32_t rightmost_slot;
};

inline MatchSpan SpanOf(std::span<const PosAttr::value_t> snap) noexcept {
  SDB_ASSERT(!snap.empty());
  MatchSpan span{snap[0], snap[0], 0, 0};
  for (size_t i = 1; i != snap.size(); ++i) {
    if (snap[i] < span.leftmost) {
      span.leftmost = snap[i];
      span.leftmost_slot = static_cast<uint32_t>(i);
    } else if (snap[i] > span.rightmost) {
      span.rightmost = snap[i];
      span.rightmost_slot = static_cast<uint32_t>(i);
    }
  }
  return span;
}

template<typename Positions, bool Offs, bool HasBoost>
class IterCursors : public PositionCursors<Positions> {
  using Base = PositionCursors<Positions>;
  using Base::_pos;

 public:
  static constexpr bool kSnapshots = Offs || HasBoost;

  IterCursors(Positions& pos, MatchScratch& scratch)
    : Base{pos}, _scratch{&scratch} {
    if constexpr (kSnapshots) {
      scratch.snap.resize(pos.size());
    }
    if constexpr (Offs) {
      scratch.snap_start.resize(pos.size());
      scratch.snap_end.resize(pos.size());
    }
    if constexpr (HasBoost) {
      scratch.snap_boost.resize(pos.size());
    }
  }

  void Capture() {
    if constexpr (kSnapshots) {
      for (size_t i = 0; i != _pos->size(); ++i) {
        _scratch->snap[i] = Base::Value(i);
        if constexpr (Offs) {
          const auto& offs = Base::Offsets(i);
          _scratch->snap_start[i] = offs.start;
          _scratch->snap_end[i] = offs.end;
        }
        if constexpr (HasBoost) {
          _scratch->snap_boost[i] = Base::Boost(i);
        }
      }
    }
  }

  score_t Boost() const noexcept {
    if constexpr (HasBoost) {
      return *absl::c_min_element(_scratch->snap_boost);
    } else {
      return kNoBoost;
    }
  }

  const std::vector<PosAttr::value_t>& Snapshot() const noexcept {
    return _scratch->snap;
  }

  uint32_t StartOffset(uint32_t slot) const noexcept
    requires(Offs)
  {
    return _scratch->snap_start[slot];
  }

  uint32_t EndOffset(uint32_t slot) const noexcept
    requires(Offs)
  {
    return _scratch->snap_end[slot];
  }

 private:
  MatchScratch* _scratch;
};

#ifdef SDB_DEV
inline std::atomic<bool> gStaticArityDisabled{false};

inline bool StaticArityDisabled() noexcept {
  return gStaticArityDisabled.load(std::memory_order_relaxed);
}
#endif

struct MatchRecord {
  auto operator<=>(const MatchRecord&) const noexcept = default;

  MatchSpan span;
  uint32_t start_offset;
  uint32_t end_offset;
};

}  // namespace detail::slop

template<typename TermPositionT, bool Offs, bool HasFreq, size_t N = 0,
         bool HasBoost = false>
class PhraseSlopMatcher
  : public detail::ScaledPhraseMatcher<TermPositionT, Offs, HasFreq, N,
                                       HasBoost, detail::slop::MatchRecord> {
  using Base = detail::ScaledPhraseMatcher<TermPositionT, Offs, HasFreq, N,
                                           HasBoost, detail::slop::MatchRecord>;
  using Base::_occurrences;
  using Base::_pos;

 public:
  using TermPosition = Base::TermPosition;

  PhraseSlopMatcher(size_t size, PosAttr::value_t max_slop)
    : Base{size}, _max_slop{max_slop}, _offsets{size} {}

  void Finish() {
    SDB_ASSERT(_pos.size() >= 2);
    SDB_ASSERT(_max_slop > 0);
    const auto first = _pos.front().second.lead_offset;
    for (size_t i = 0; i != _pos.size(); ++i) {
      SDB_ASSERT(_pos[i].second.lead_offset >= first);
      _offsets[i] = _pos[i].second.lead_offset - first;
    }
    detail::slop::BuildGroupPairs(
      _pos.size(), [&](size_t i) { return _pos[i].second.term_group; }, _pairs);
  }

  IRS_FORCE_INLINE bool Match() {
    Base::Reset();

#ifdef SDB_DEV
    if (detail::slop::StaticArityDisabled()) [[unlikely]] {
      return Run<0>();
    }
#endif
    if constexpr (N == kAnyArity) {
      return Resolve<ArityAxis<detail::kSlotArity, detail::kSlotFloor>>(
        _pos.size(),
        [&]<size_t Arity> IRS_FORCE_INLINE { return Run<Arity>(); });
    } else {
      return Run<N>();
    }
  }

 private:
  template<size_t Arity>
  bool Run() {
    if constexpr (N == kAnyArity && Arity != kAnyArity) {
      containers::Fixed<TermPosition, Arity> slots{
        Arity, [&](TermPosition& slot, size_t i) noexcept { slot = _pos[i]; }};
      return Run<Arity>(slots);
    } else {
      return Run<Arity>(_pos);
    }
  }

  template<size_t Arity, typename Slots>
  bool Run(Slots& slots) {
    detail::slop::IterCursors<Slots, Offs, HasBoost> cur{slots, _match_scratch};
    const auto res = detail::slop::Sweep<Arity>(
      cur, {_offsets.data(), _offsets.size()}, _max_slop, _pairs,
      _match_scratch, !HasFreq, [&] {
        if constexpr (Offs) {
          const auto span = detail::slop::SpanOf(cur.Snapshot());
          _occurrences.push_back({span, cur.StartOffset(span.leftmost_slot),
                                  cur.EndOffset(span.rightmost_slot)});
        }
      });
    if constexpr (Offs) {
      absl::c_sort(_occurrences);
    }
    return Base::Take(res);
  }

  PosAttr::value_t _max_slop;
  containers::Fixed<int64_t, N> _offsets;
  std::vector<detail::slop::GroupPair> _pairs;
  detail::slop::MatchScratch _match_scratch;
};

template<typename Input, bool Offs, bool HasFreq, size_t N = 0>
using FixedPhraseSlopMatcher =
  PhraseSlopMatcher<FixedTermPosition<Offs, Input>, Offs, HasFreq, N>;

}  // namespace irs
