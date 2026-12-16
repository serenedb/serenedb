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
#include <cstdint>
#include <numeric>
#include <utility>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/search/detail/phrase_matcher.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/query_memory.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::detail {

struct MatchResult {
  uint64_t freq = 0;
  double weight = 0.0;
  score_t boost = 0.f;
  bool any = false;
};

inline void CountMatch(MatchResult& res, int64_t extra,
                       score_t boost) noexcept {
  ++res.freq;
  res.weight += 1.0 / (1.0 + static_cast<double>(extra));
  res.boost = std::max(res.boost, boost);
  res.any = true;
}

inline uint32_t FreqOf(const MatchResult& res) noexcept {
  return std::saturating_cast<uint32_t>(res.freq);
}

inline score_t ScaleOf(const MatchResult& res) noexcept {
  return static_cast<score_t>(res.weight / static_cast<double>(res.freq));
}

template<typename Positions>
class PositionCursors {
 public:
  using Traits = TermPositionTraits<typename Positions::value_type>;

  explicit PositionCursors(Positions& pos) noexcept : _pos{&pos} {}

  PosAttr::value_t Start(size_t i) { return Advance(i); }

  PosAttr::value_t Advance(size_t i) {
    auto& it = *(*_pos)[i].first;
    return it.next() ? it.value() : pos_limits::eof();
  }

  PosAttr::value_t Seek(size_t i, PosAttr::value_t target) {
    return (*_pos)[i].first->seek(target);
  }

  PosAttr::value_t Value(size_t i) const { return (*_pos)[i].first->value(); }

  const OffsAttr& Offsets(size_t i) const noexcept {
    return Traits::Offsets((*_pos)[i]);
  }

  score_t Boost(size_t i) const noexcept { return Traits::Boost((*_pos)[i]); }

 protected:
  Positions* _pos;
};

template<typename TermPositionT, bool Offs, bool HasFreq, size_t N,
         bool HasBoost, typename Occurrence>
class ScaledPhraseMatcher {
 public:
  using TermPosition = TermPositionT;
  using Traits = TermPositionTraits<TermPosition>;
  using Positions = containers::Fixed<TermPosition, N>;

  static constexpr bool kHasScale = HasFreq;
  static constexpr bool kOffsets = Offs;

  static_assert(HasFreq || !(HasBoost || Offs));

  TermPosition& Position(size_t i) noexcept {
    SDB_ASSERT(i < _pos.size());
    return _pos[i];
  }

  uint32_t GetFreq() const noexcept { return _phrase_freq; }

  score_t GetScale() const noexcept
    requires(kHasScale)
  {
    if constexpr (HasBoost) {
      return _phrase_scale * _phrase_boost;
    } else {
      return _phrase_scale;
    }
  }

  std::pair<uint32_t, uint32_t> Offsets() const noexcept
    requires(Offs)
  {
    const auto& occurrence = _occurrences.View()[_occurrence];
    return {occurrence.start_offset, occurrence.end_offset};
  }

  bool NextAlignment()
    requires(Offs)
  {
    return ++_occurrence < _occurrences.size();
  }

 protected:
  ScaledPhraseMatcher(PlanMemory& memory, size_t size)
    : _pos{memory, size}, _occurrences{memory} {}

  void Reset() noexcept {
    if constexpr (Offs) {
      _occurrences.clear();
      _occurrence = 0;
    }
  }

  bool Take(const MatchResult& res) noexcept {
    _phrase_freq = FreqOf(res);
    if (!res.any) {
      return false;
    }
    if constexpr (HasFreq) {
      _phrase_scale = ScaleOf(res);
    }
    if constexpr (HasBoost) {
      _phrase_boost = res.boost;
    }
    if constexpr (Offs) {
      SDB_ASSERT(_occurrences.size() == _phrase_freq);
    }
    return true;
  }

  Positions _pos;
  [[no_unique_address]] utils::Need<Offs, ArenaAppender<Occurrence>>
    _occurrences;

 private:
  [[no_unique_address]] utils::Need<Offs, size_t> _occurrence{};
  uint32_t _phrase_freq = 0;
  [[no_unique_address]] utils::Need<HasFreq, score_t> _phrase_scale{};
  [[no_unique_address]] utils::Need<HasBoost, score_t> _phrase_boost{};
};

}  // namespace irs::detail
