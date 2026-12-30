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
#include <bit>
#include <concepts>
#include <cstdint>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/search/probe/concept.hpp"
#include "iresearch/search/probe/impl.hpp"
#include "iresearch/search/scorers/make_conjunction.hpp"
#include "iresearch/search/scorers/make_probe.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::probe {

inline constexpr size_t kFewLeaves = simd::kLanes<simd::I32x8>;

class NextDocs {
 public:
  explicit NextDocs(size_t size)
    : _docs{size + kFewLeaves - 1, [size](doc_id_t& doc, size_t i) {
              doc = i < size ? doc_limits::kInvalid : doc_limits::kEOF;
            }} {}

  template<typename Leaves, typename Found>
  IRS_FORCE_INLINE doc_id_t Find(Leaves& leaves, size_t from, doc_id_t target,
                                 Found&& found) {
    auto* const all = leaves.data();
    auto* const docs = _docs.data();
    const auto load = [&](size_t i) IRS_FORCE_INLINE {
      return simd::Load<simd::I32x8>(docs + i);
    };
    auto least = doc_limits::kEOF;
    const auto stops = [&](size_t i) IRS_FORCE_INLINE {
      const auto doc = all[i].Probe(target);
      docs[i] = doc;
      least = std::min(least, doc);
      return doc == target && found(i);
    };
    const auto size = leaves.size();
    SDB_ASSERT(size > kFewLeaves);
    if (simd::AllLanes(load(size - kFewLeaves) <= target)) {
      for (; from != size; ++from) {
        if (stops(from)) {
          return target;
        }
      }
      return least;
    }
    auto rest = simd::I32x8{} + doc_limits::kEOF;
    while (from < size) {
      uint32_t due = 0;
      for (; from < size && due == 0; from += kFewLeaves) {
        const auto next = load(from);
        rest = __builtin_elementwise_min(rest, next <= target ? rest : next);
        due = simd::MoveMask(next <= target);
      }
      for (; due != 0; due = PopBit(due)) {
        if (stops(from - kFewLeaves + std::countr_zero(due))) {
          return target;
        }
      }
    }
    return std::min(least, __builtin_reduce_min(rest));
  }

  template<typename Leaves, typename Held>
  IRS_NO_INLINE doc_id_t Gather(Leaves& leaves, Held& held, size_t from,
                                doc_id_t doc, uint32_t slot) {
    return Find(leaves, from, doc, [&](size_t i) IRS_FORCE_INLINE {
      SetBit(held[i], slot);
      leaves[i].FetchScoreArgs(slot);
      return false;
    });
  }

  template<typename Leaves, typename Held>
  IRS_FORCE_INLINE void GatherFew(Leaves& leaves, Held& held, doc_id_t doc,
                                  uint32_t slot) {
    auto* const all = leaves.data();
    auto* const docs = _docs.data();
    for (size_t i = 0, count = leaves.size(); i != count; ++i) {
      if (docs[i] > doc) {
        continue;
      }
      docs[i] = all[i].Probe(doc);
      if (docs[i] == doc) {
        SetBit(held[i], slot);
        all[i].FetchScoreArgs(slot);
      }
    }
  }

 private:
  containers::Fixed<doc_id_t> _docs;
};

template<typename Leaves, typename Held>
IRS_FORCE_INLINE void GatherHeld(Leaves& leaves, Held& held, size_t from,
                                 doc_id_t doc, uint32_t slot) {
  auto* const all = leaves.data();
  for (size_t i = from, count = leaves.size(); i != count; ++i) {
    if (all[i].Probe(doc) == doc) {
      SetBit(held[i], slot);
      all[i].FetchScoreArgs(slot);
    }
  }
}

template<Type Leaf, size_t N = 0>
class AndLeaves {
 public:
  template<typename Init>
  AndLeaves(size_t size, Init&& init)
    : _leaves{size, std::forward<Init>(init)} {
    SDB_ASSERT(_leaves.size() > 1);
  }

  template<typename... Args>
  explicit AndLeaves(std::piecewise_construct_t, Args&&... args)
    : _leaves{std::piecewise_construct, std::forward<Args>(args)...} {
    static_assert(N > 1);
  }

  AndLeaves(AndLeaves&&) = delete;
  AndLeaves& operator=(AndLeaves&&) = delete;

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    for (auto& leaf : _leaves) {
      if (const auto probe = leaf.Probe(target); probe != target) {
        return probe;
      }
    }
    return target;
  }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot) {
    for (auto& leaf : _leaves) {
      leaf.FetchScoreArgs(slot);
    }
  }

  void CollectScorers(std::vector<ScoreFunction>& out) {
    for (auto& leaf : _leaves) {
      leaf.CollectScorers(out);
    }
  }

 private:
  containers::Fixed<Leaf, N> _leaves;
};

template<Type Leaf, size_t N = 0, bool Scored = false, bool Remembers = false>
class OrLeaves {
 public:
  static constexpr bool kDecides = true;
  static constexpr bool kBounded = requires(Leaf& leaf, doc_id_t doc) {
    { leaf.AdvanceBlock(doc) } -> std::same_as<doc_id_t>;
    { leaf.MaxScore(doc) } -> std::same_as<score_t>;
  };

  template<typename Init>
  OrLeaves(size_t size, Init&& init)
    : _leaves{size, std::forward<Init>(init)}, _held{size} {
    SDB_ASSERT(!_leaves.empty());
  }

  OrLeaves(OrLeaves&&) = delete;
  OrLeaves& operator=(OrLeaves&&) = delete;

  doc_id_t Probe(doc_id_t target) {
    auto next = doc_limits::kEOF;
    if constexpr (Scored) {
      _hit = false;
    }
    if constexpr (Remembers) {
      if (target < _least) {
        return _least;
      }
      return _least = _next.Find(_leaves, 0, target, [&](size_t i) {
        if constexpr (Scored) {
          _doc = target;
          _first = static_cast<uint32_t>(i);
          _hit = true;
        }
        return true;
      });
    }
    for (size_t i = 0, count = _leaves.size(); i != count; ++i) {
      const auto doc = _leaves[i].Probe(target);
      if (doc == target) {
        if constexpr (Scored) {
          _doc = target;
          _first = static_cast<uint32_t>(i);
          _hit = true;
        }
        return target;
      }
      next = std::min(next, doc);
    }
    return next;
  }

  uint32_t Drop(doc_id_t* IRS_RESTRICT docs, score_t* IRS_RESTRICT scores,
                uint32_t n)
    requires requires(Leaf& leaf) { leaf.Drop(docs, scores, n); }
  {
    for (auto& leaf : _leaves) {
      if (n == 0) {
        break;
      }
      n = leaf.Drop(docs, scores, n);
    }
    return n;
  }

  doc_id_t AdvanceBlock(doc_id_t target)
    requires kBounded
  {
    auto end = doc_limits::kEOF;
    for (auto& leaf : _leaves) {
      end = std::min(end, leaf.AdvanceBlock(target));
    }
    return end;
  }

  score_t MaxScore(doc_id_t last) noexcept
    requires kBounded
  {
    score_t bound = 0;
    for (auto& leaf : _leaves) {
      bound += leaf.MaxScore(last);
    }
    return bound;
  }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot)
    requires Scored
  {
    SDB_ASSERT(slot < kScoreBlock);
    if (!_hit) {
      return;
    }
    SetBit(_held[_first], slot);
    _leaves[_first].FetchScoreArgs(slot);
    if constexpr (Remembers) {
      _next.Gather(_leaves, _held, _first + 1, _doc, slot);
    } else {
      GatherHeld(_leaves, _held, _first + 1, _doc, slot);
    }
  }

  ScoreFunction PrepareScore(ScoreMergeType inner, score_t absorbed)
    requires Scored
  {
    return detail::MakeProbeOf(inner, _leaves, _held, absorbed);
  }

 private:
  containers::Fixed<Leaf, N> _leaves;
  [[no_unique_address]] utils::Need<Scored, containers::Fixed<ScoreMask, N>>
    _held;
  [[no_unique_address]] utils::Need<Scored, doc_id_t> _doc =
    doc_limits::kInvalid;
  [[no_unique_address]] utils::Need<Scored, uint32_t> _first = 0;
  [[no_unique_address]] utils::Need<Scored, bool> _hit = false;
  [[no_unique_address]] utils::Need<Remembers, doc_id_t> _least =
    doc_limits::kInvalid;
  [[no_unique_address]] utils::Need<Remembers, NextDocs> _next{_leaves.size()};
};

template<Type Leaf, size_t N = 0, bool Scored = false>
class ThresholdLeaves {
 public:
  static constexpr bool kDecides = true;

  template<typename Init>
  ThresholdLeaves(size_t size, Init&& init, uint32_t min_match)
    : _probes{size, std::forward<Init>(init)},
      _held{size},
      _matched{min_match},
      _min_match{min_match} {
    SDB_ASSERT(_min_match > 1);
    SDB_ASSERT(_probes.size() >= _min_match);
  }

  ThresholdLeaves(ThresholdLeaves&&) = delete;
  ThresholdLeaves& operator=(ThresholdLeaves&&) = delete;

  doc_id_t Probe(doc_id_t target) {
    if constexpr (Scored) {
      auto next = doc_limits::kEOF;
      uint32_t hits = 0;
      auto left = static_cast<uint32_t>(_probes.size());
      for (size_t i = 0, count = _probes.size(); i != count; ++i) {
        const auto doc = _probes[i].Probe(target);
        if (doc == target) {
          _matched[hits++] = static_cast<uint32_t>(i);
          if (hits == _min_match) {
            _doc = target;
            return target;
          }
        } else {
          next = std::min(next, doc);
        }
        if (hits + --left < _min_match) {
          return target + 1;
        }
      }
      return next;
    } else {
      uint32_t hits = 0;
      uint32_t left = static_cast<uint32_t>(_probes.size());
      for (auto& probe : _probes) {
        hits += static_cast<uint32_t>(probe.Probe(target) == target);
        if (hits == _min_match) {
          return target;
        }
        --left;
        if (hits + left < _min_match) {
          break;
        }
      }
      return target + 1;
    }
  }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot)
    requires Scored
  {
    SDB_ASSERT(slot < kScoreBlock);
    for (const auto matched : _matched) {
      SetBit(_held[matched], slot);
      _probes[matched].FetchScoreArgs(slot);
    }
    GatherHeld(_probes, _held, _matched[_min_match - 1] + 1, _doc, slot);
  }

  ScoreFunction PrepareScore(ScoreMergeType inner, score_t absorbed)
    requires Scored
  {
    return detail::MakeProbeOf(inner, _probes, _held, absorbed);
  }

 private:
  containers::Fixed<Leaf, N> _probes;
  [[no_unique_address]] utils::Need<Scored, containers::Fixed<ScoreMask, N>>
    _held;
  [[no_unique_address]] utils::Need<Scored, containers::Fixed<uint32_t, N>>
    _matched;
  [[no_unique_address]] utils::Need<Scored, doc_id_t> _doc =
    doc_limits::kInvalid;
  uint32_t _min_match;
};

template<Type Leaf, size_t N = 0>
class BoostLeaves {
 public:
  static constexpr bool kDecides = false;
  static constexpr bool kDefers =
    requires(Leaf& leaf, const doc_id_t* targets, uint32_t n) {
      { leaf.Hits(targets, n) } -> std::same_as<ScoreMask>;
    };
  static constexpr bool kNotes = N == 0 && std::is_same_v<Leaf, Erased>;

  template<typename Init>
  BoostLeaves(size_t size, Init&& init, bool own_sum = false)
    : _leaves{size, std::forward<Init>(init)}, _held{size}, _own_sum{own_sum} {
    SDB_ASSERT(!_leaves.empty());
  }

  BoostLeaves(BoostLeaves&&) = delete;
  BoostLeaves& operator=(BoostLeaves&&) = delete;

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    _doc = target;
    return target;
  }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot) {
    FetchScoreArgs(slot, _doc);
  }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot, doc_id_t doc) {
    SDB_ASSERT(slot < kScoreBlock);
    if constexpr (kDefers) {
      if (_deferred) {
        SDB_ASSERT(slot == _pending_size);
        _pending[slot] = doc;
        _pending_size = slot + 1;
        return;
      }
    }
    if constexpr (!kNotes) {
      GatherHeld(_leaves, _held, 0, doc, slot);
    } else if (_leaves.size() <= kFewLeaves) {
      _next.GatherFew(_leaves, _held, doc, slot);
    } else if (doc >= _least) {
      _least = _next.Gather(_leaves, _held, 0, doc, slot);
    }
  }

  void DeferScoreArgs() noexcept
    requires kDefers
  {
    _deferred = true;
  }

  void GatherScoreArgs()
    requires kDefers
  {
    const auto n = std::exchange(_pending_size, 0);
    SDB_ASSERT(n != 0);
    std::fill(_pending.begin() + n, _pending.end(), doc_limits::kEOF);
    for (size_t i = 0, count = _leaves.size(); i != count; ++i) {
      _held[i] = _leaves[i].Hits(_pending.data(), n);
    }
  }

  ScoreFunction PrepareScore(ScoreMergeType inner) {
    return detail::MakeProbeOf(inner, _leaves, _held);
  }

  ScoreFunction PrepareScore(ScoreMergeType inner, ScoreFunction&& required,
                             score_t absorbed) {
    if (_own_sum) {
      std::vector<ScoreFunction> own;
      detail::AppendScorer(own, PrepareScore(inner));
      std::vector<ScoreFunction> scorers;
      detail::AppendScorer(scorers, std::move(required));
      detail::AppendScorer(
        scorers, detail::MakeConjunctionScore(inner, std::move(own), absorbed));
      return detail::MakeConjunctionScore(inner, std::move(scorers));
    }
    std::vector<ScoreFunction> probed;
    probed.reserve(_leaves.size());
    for (auto& leaf : _leaves) {
      probed.emplace_back(leaf.PrepareScore());
    }
    return detail::MakeProbeScore(inner, std::move(required), std::move(probed),
                                  _held.data(), absorbed);
  }

 private:
  containers::Fixed<Leaf, N> _leaves;
  containers::Fixed<ScoreMask, N> _held;
  [[no_unique_address]] utils::Need<kDefers, std::array<doc_id_t, kScoreBlock>>
    _pending;
  [[no_unique_address]] utils::Need<kDefers, uint32_t> _pending_size{};
  doc_id_t _doc = doc_limits::kInvalid;
  [[no_unique_address]] utils::Need<kDefers, bool> _deferred{};
  bool _own_sum;
  [[no_unique_address]] utils::Need<kNotes, doc_id_t> _least =
    doc_limits::kInvalid;
  [[no_unique_address]] utils::Need<kNotes, NextDocs> _next{_leaves.size()};
};

class NoLeaves {
 public:
  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) noexcept { return target; }
  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t) noexcept {}
  void CollectScorers(std::vector<ScoreFunction>&) const noexcept {}
};

}  // namespace irs::probe
