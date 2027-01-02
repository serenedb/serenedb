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
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/search/match/phrase_matcher.hpp"
#include "iresearch/search/match/phrase_scaled_matcher.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs {
namespace detail::open_gap {

struct Chain {
  PosAttr::value_t start = pos_limits::invalid();
  PosAttr::value_t end = pos_limits::invalid();
  uint32_t start_offset = 0;
  score_t boost = kNoBoost;
};

class StrongestChains {
 public:
  void Clear() noexcept {
    _chains.clear();
    _head = 0;
  }

  void Add(const Chain& chain) {
    if (_start != chain.start) {
      Clear();
      _start = chain.start;
    }
    while (_chains.size() != _head && _chains.back().boost <= chain.boost) {
      _chains.pop_back();
    }
    _chains.push_back(chain);
  }

  score_t Boost(PosAttr::value_t to, PosAttr::value_t reach) noexcept {
    while (to - _chains[_head].end > reach) {
      ++_head;
      SDB_ASSERT(_head < _chains.size());
    }
    return _chains[_head].boost;
  }

 private:
  TrackedVector<Chain> _chains;
  size_t _head = 0;
  PosAttr::value_t _start = pos_limits::invalid();
};

template<bool HasBoost>
struct Slot {
  PosAttr::value_t next = pos_limits::eof();
  Chain chain;
  [[no_unique_address]] utils::Need<HasBoost, StrongestChains> strongest;
};

template<typename Cursors>
PosAttr::value_t SeekTo(Cursors& cur, size_t i, uint64_t target) {
  return target < pos_limits::eof()
           ? cur.Seek(i, static_cast<PosAttr::value_t>(target))
           : pos_limits::eof();
}

constexpr PosAttr::value_t SpanOf(PosAttr::value_t max_width) noexcept {
  return max_width != 0 ? max_width - 1 : pos_limits::eof();
}

template<typename Cursors, typename GapOf>
bool Exists(Cursors& cur, size_t size, GapOf&& gap_of) {
  auto pos = cur.Start(0);
  for (size_t i = 1; i != size && !pos_limits::eof(pos); ++i) {
    pos = SeekTo(cur, i, uint64_t{pos} + gap_of(i).offs_min);
  }
  return !pos_limits::eof(pos);
}

template<bool Offs, bool HasBoost, typename Cursors, typename GapOf,
         typename Collect>
IRS_FORCE_INLINE MatchResult Match(Cursors& cur,
                                   std::span<Slot<HasBoost>> slots,
                                   GapOf&& gap_of, PosAttr::value_t max_span,
                                   bool early_exit, Collect&& collect) {
  SDB_ASSERT(slots.size() > 1);
  const auto last = slots.size() - 1;
  PosAttr::value_t least_span = 0;
  for (size_t i = 0; i <= last; ++i) {
    auto& slot = slots[i];
    slot.next = cur.Start(i);
    slot.chain = {};
    if constexpr (HasBoost) {
      slot.strongest.Clear();
    }
    least_span += gap_of(i).offs_min;
  }

  MatchResult res;
  auto counted = pos_limits::invalid();
  for (auto i = last; !pos_limits::eof(slots[last].next);) {
    auto& prev = slots[i - 1];
    auto& slot = slots[i];
    const auto& gap = gap_of(i);
    const auto pos = slot.next;
    auto reach = uint64_t{prev.next} + gap.offs_min;
    if (i == 1) {
      for (; reach <= pos; reach = uint64_t{prev.next} + gap.offs_min) {
        prev.chain.start = prev.chain.end = prev.next;
        if constexpr (Offs) {
          prev.chain.start_offset = cur.Offsets(0).start;
        }
        if constexpr (HasBoost) {
          prev.chain.boost = cur.Boost(0);
          prev.strongest.Add(prev.chain);
        }
        prev.next = cur.Advance(0);
      }
    } else if (reach <= pos) {
      --i;
      continue;
    }
    bool seek = true;
    if (prev.chain.start > counted && pos - prev.chain.end <= gap.offs_max) {
      auto chain = prev.chain;
      chain.end = pos;
      if constexpr (HasBoost) {
        chain.boost =
          std::min(prev.strongest.Boost(pos, gap.offs_max), cur.Boost(i));
      }
      if (i == last) {
        if (pos - chain.start <= max_span) {
          counted = chain.start;
          CountMatch(res, pos - chain.start - least_span, chain.boost);
          collect(chain);
          if (early_exit) {
            break;
          }
        }
      } else {
        slot.chain = chain;
        if constexpr (HasBoost) {
          slot.strongest.Add(chain);
        }
        seek = !HasBoost && pos_limits::IsOpenGap(gap_of(i + 1).offs_max);
      }
    }
    slot.next = seek ? SeekTo(cur, i, reach) : cur.Advance(i);
    i += i != last;
  }
  return res;
}

struct OffsetSpan {
  uint32_t start_offset;
  uint32_t end_offset;
};

}  // namespace detail::open_gap

template<typename TermPositionT, bool Offs, bool HasFreq, size_t N = 0,
         bool HasBoost = false>
class PhraseOpenGapMatcher
  : public detail::ScaledPhraseMatcher<TermPositionT, Offs, HasFreq, N,
                                       HasBoost, detail::open_gap::OffsetSpan> {
  using Base =
    detail::ScaledPhraseMatcher<TermPositionT, Offs, HasFreq, N, HasBoost,
                                detail::open_gap::OffsetSpan>;
  using Base::_occurrences;
  using Base::_pos;

 public:
  using Traits = Base::Traits;

  explicit PhraseOpenGapMatcher(size_t size, PosAttr::value_t max_width)
    : Base{size},
      _max_span{detail::open_gap::SpanOf(max_width)},
      _slots{size} {}

  void Finish() {
    SDB_ASSERT(_pos.size() >= 2);
    _all_open = absl::c_all_of(
      std::span{_pos.begin(), _pos.end()}.subspan(1), [](const auto& slot) {
        return pos_limits::IsOpenGap(slot.second.offs_max);
      });
  }

  template<bool Ordered = false>
  IRS_FORCE_INLINE bool Match() {
    this->Reset();
    detail::PositionCursors cur{_pos};
    const auto gap_of = [&](size_t i) -> const TermInterval& {
      return _pos[i].second;
    };
    if constexpr (!HasFreq) {
      if (_all_open) {
        const auto any = detail::open_gap::Exists(cur, _pos.size(), gap_of);
        return this->Take({.freq = any, .any = any});
      }
    }
    return this->Take(detail::open_gap::Match<Offs, HasBoost>(
      cur, std::span{_slots.data(), _slots.size()}, gap_of, _max_span, !HasFreq,
      [&](const detail::open_gap::Chain& chain) {
        if constexpr (Offs) {
          _occurrences.push_back(
            {chain.start_offset, Traits::Offsets(_pos.back()).end});
        }
      }));
  }

  uint32_t DocFreqBound()
    requires(HasFreq)
  {
    auto bound = std::numeric_limits<uint32_t>::max();
    for (const auto& slot : _pos) {
      bound = std::min(bound, slot.first->DocFreq());
    }
    return bound;
  }

  uint32_t FreqBoundOf(uint32_t freq) const noexcept
    requires(HasFreq)
  {
    return freq;
  }

 private:
  PosAttr::value_t _max_span;
  bool _all_open = false;
  containers::Fixed<detail::open_gap::Slot<HasBoost>, N> _slots;
};

template<typename Input, bool Offs, bool HasFreq, size_t N = 0>
using FixedPhraseOpenGapMatcher =
  PhraseOpenGapMatcher<FixedTermPosition<Offs, Input>, Offs, HasFreq, N>;

}  // namespace irs
