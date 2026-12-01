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

#include <absl/base/optimization.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/search/detail/column_collector.hpp"
#include "iresearch/search/detail/score_filter.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::top {

struct LeafHits {
  ABSL_CACHELINE_ALIGNED uint32_t slots[doc_limits::kBlockSize];
  ABSL_CACHELINE_ALIGNED doc_id_t docs[doc_limits::kBlockSize];
  ABSL_CACHELINE_ALIGNED uint32_t freqs[doc_limits::kBlockSize];
  ABSL_CACHELINE_ALIGNED score_t scores[doc_limits::kBlockSize];
};

template<typename Leaf, size_t N = 0>
class PrunedLeaves {
 public:
  using LeafType = Leaf;

  template<typename Init>
  PrunedLeaves(PlanMemory& memory, ColumnArgsFetcher& fetcher, size_t size,
               Init&& init)
    : _fetcher{fetcher},
      _leaves{memory.Arena(), size, std::forward<Init>(init)},
      _scorers{memory.Arena(), size,
               [&](ScoreFunction& scorer, size_t i) {
                 scorer = Scorer(memory, _leaves[i]);
               }},
      _remaining{memory.Arena(), size},
      _suffix{memory.Arena(), size},
      _order{memory.Arena(), size},
      _required{memory.Arena(), size},
      _held{memory.Arena(), size},
      _rows{memory.Arena(), size} {}

  template<typename Args>
  PrunedLeaves(PlanMemory& memory, ColumnArgsFetcher& fetcher, size_t size,
               std::piecewise_construct_t, Args&& args)
    : _fetcher{fetcher},
      _leaves{memory.Arena(), size, std::piecewise_construct,
              std::forward<Args>(args)},
      _scorers{memory.Arena(), size,
               [&](ScoreFunction& scorer, size_t i) {
                 scorer = Scorer(memory, _leaves[i]);
               }},
      _remaining{memory.Arena(), size},
      _suffix{memory.Arena(), size},
      _order{memory.Arena(), size},
      _required{memory.Arena(), size},
      _held{memory.Arena(), size},
      _rows{memory.Arena(), size} {}

  PrunedLeaves(PrunedLeaves&&) = delete;
  PrunedLeaves& operator=(PrunedLeaves&&) = delete;

  size_t size() const noexcept { return _leaves.size(); }

  uint32_t TakeDropped() noexcept { return std::exchange(_dropped, 0); }

  uint32_t TakeReads() noexcept {
    uint32_t reads = 0;
    if constexpr (requires(Leaf& leaf) { leaf.TakeReads(); }) {
      for (auto& leaf : _leaves) {
        reads += leaf.TakeReads();
      }
    }
    return reads;
  }

  score_t RootMax() const noexcept {
    if constexpr (requires(const Leaf& leaf) { leaf.RootScore(); }) {
      score_t total = 0;
      for (const auto& leaf : _leaves) {
        total += leaf.RootScore();
      }
      return total;
    } else {
      return std::numeric_limits<score_t>::max();
    }
  }

  void AdvanceTo(doc_id_t min) {
    for (auto& leaf : _leaves) {
      leaf.AdvanceBlock(min);
    }
  }

  score_t OpenWindow(doc_id_t min, doc_id_t last) {
    const auto count = _leaves.size();
    for (size_t i = 0; i != count; ++i) {
      auto& leaf = _leaves[i];
      _order[i] = static_cast<uint32_t>(i);
      _remaining[i] = leaf.MaxScore(last);
    }
    absl::c_sort(_order, [&](uint32_t a, uint32_t b) noexcept {
      return _remaining[a] > _remaining[b];
    });
    score_t total = 0;
    for (size_t i = count; i-- != 0;) {
      total += _remaining[_order[i]];
      _suffix[i] = total;
    }
    return total;
  }

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    auto* leaf = _leaves.begin();
    const auto* const end = _leaves.end();
    do {
      if (const auto probe = leaf->Probe(target); probe != target) {
        return probe;
      }
    } while (++leaf != end);
    return target;
  }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t slot) {
    for (auto& leaf : _leaves) {
      leaf.FetchScoreArgs(slot);
    }
  }

  void Fetch(const doc_id_t* docs, uint32_t len) {
    if (len == kScoreBlock) {
      _fetcher.FetchBlock(docs);
    } else {
      _fetcher.Fetch(docs, static_cast<scores_size_t>(len));
    }
  }

  void Score(score_t* scores, uint32_t len) {
    if (len == kScoreBlock) {
      for (auto& scorer : _scorers) {
        scorer.template ScoreBlock<ScoreMergeType::Sum>(scores);
      }
    } else {
      for (auto& scorer : _scorers) {
        scorer.template Score<ScoreMergeType::Sum>(
          scores, static_cast<scores_size_t>(len));
      }
    }
  }

  uint32_t Apply(doc_id_t* IRS_RESTRICT docs, score_t* IRS_RESTRICT scores,
                 uint32_t len, score_t threshold) {
    const auto count = _leaves.size();
    uint32_t fetched = 0;
    for (size_t i = 0; i != count && len != 0; ++i) {
      if (const auto required = threshold - _suffix[i]; required > 0) {
        const auto kept =
          irs::detail::FilterScores(docs, scores, len, required);
        _dropped += len - kept;
        len = kept;
        if (len == 0) {
          break;
        }
      }
      len = Keep(_leaves[_order[i]], docs, scores, len);
      if (len == 0) {
        break;
      }
      if (fetched != len) {
        _fetcher.Fetch(docs, static_cast<scores_size_t>(len));
        fetched = len;
      }
      _scorers[_order[i]].template Score<ScoreMergeType::Sum>(
        scores, static_cast<scores_size_t>(len));
    }
    return len;
  }

  size_t Drivers(score_t lead_max, score_t threshold) const noexcept {
    if (lead_max > threshold) {
      return 0;
    }
    const auto count = _leaves.size();
    size_t k = 1;
    while (k != count && lead_max + _suffix[k] > threshold) {
      ++k;
    }
    return k;
  }

  size_t Required(score_t lead_max, score_t threshold, uint64_t lead_cost) {
    const auto count = _leaves.size();
    if (count < 2 ||
        lead_max + _remaining[_order[0]] + (count != 2 ? _suffix[2] : 0) >
          threshold) {
      return 0;
    }
    score_t before = 0;
    size_t required = 0;
    size_t sparse = 0;
    while (required != count &&
           lead_max + before +
               (required + 1 != count ? _suffix[required + 1] : score_t{0}) <=
             threshold) {
      const auto leaf = _order[required];
      before += _remaining[leaf];
      if (_leaves[leaf].Cost() < lead_cost) {
        _required[sparse++] = leaf;
      }
      ++required;
    }
    std::sort(_required.begin(), _required.begin() + sparse,
              [&](uint32_t a, uint32_t b) noexcept {
                return _leaves[a].Cost() < _leaves[b].Cost();
              });
    return sparse;
  }

  uint64_t DriverCost(size_t drivers) const noexcept {
    uint64_t cost = 0;
    for (size_t i = 0; i != drivers; ++i) {
      cost += _leaves[_order[i]].Cost();
    }
    return cost;
  }

  uint64_t RequiredCost() const noexcept {
    return _leaves[_required[0]].Cost();
  }

  IRS_FORCE_INLINE doc_id_t FirstOf(size_t drivers, doc_id_t target) {
    auto first = _leaves[_order[0]].Probe(target);
    for (size_t i = 1; i != drivers; ++i) {
      first = std::min(first, _leaves[_order[i]].Probe(target));
    }
    return first;
  }

  IRS_FORCE_INLINE doc_id_t AllOf(size_t sparse, doc_id_t target) {
    SDB_ASSERT(sparse != 0);
    if (sparse == 1) {
      return _leaves[_required[0]].Probe(target);
    }
    for (size_t i = 0, agreed = 0; agreed != sparse;
         i = i + 1 != sparse ? i + 1 : 0) {
      const auto doc = _leaves[_required[i]].Probe(target);
      agreed = doc == target ? agreed + 1 : 1;
      target = doc;
    }
    return target;
  }

  IRS_FORCE_INLINE void Gather(doc_id_t doc, uint32_t slot) {
    for (size_t c = 0, count = _leaves.size(); c != count; ++c) {
      auto& leaf = _leaves[c];
      _held[c] |= static_cast<ScoreMask>(leaf.Probe(doc) == doc) << slot;
      leaf.FetchScoreArgs(slot);
    }
  }

  void ScoreHeld(score_t* IRS_RESTRICT scores, uint32_t len) {
    for (size_t c = 0, count = _leaves.size(); c != count; ++c) {
      if (_held[c] != 0) {
        _scorers[c].Score(_rows[c].data(), static_cast<scores_size_t>(len));
      }
    }
    AddHeld(scores, len);
  }

  uint32_t AddOptional(doc_id_t* IRS_RESTRICT docs,
                       score_t* IRS_RESTRICT scores, uint32_t len,
                       score_t threshold, LeafHits& matched) {
    SDB_ASSERT(len <= doc_limits::kBlockSize);
    for (size_t i = 0, count = _leaves.size(); i != count && len != 0; ++i) {
      if (const auto required = threshold - _suffix[i]; required > 0) {
        len = irs::detail::FilterScores(docs, scores, len, required);
        if (len == 0) {
          break;
        }
      }
      const auto c = _order[i];
      auto& leaf = _leaves[c];
      uint32_t hits = 0;
      for (uint32_t off = 0; off < len; off += kScoreBlock) {
        const auto n = std::min<uint32_t>(kScoreBlock, len - off);
        uint32_t freqs[kScoreBlock];
        ForEachSetBit(leaf.Hits(docs + off, n, freqs),
                      [&](uint32_t j) IRS_FORCE_INLINE {
                        matched.slots[hits] = off + j;
                        matched.docs[hits] = docs[off + j];
                        matched.freqs[hits] = freqs[j];
                        ++hits;
                      });
      }
      if (hits == 0) {
        continue;
      }
      _fetcher.Fetch(matched.docs, static_cast<scores_size_t>(hits));
      leaf.ScoreWith(_scorers[c], matched.freqs, matched.scores, hits);
      for (uint32_t h = 0; h != hits; ++h) {
        scores[matched.slots[h]] += matched.scores[h];
      }
    }
    return len == 0 ? 0
                    : irs::detail::FilterScores(docs, scores, len, threshold);
  }

 private:
  IRS_FORCE_INLINE static uint32_t Keep(Leaf& leaf, doc_id_t* IRS_RESTRICT docs,
                                        score_t* IRS_RESTRICT scores,
                                        uint32_t len) {
    if constexpr (requires { leaf.Keep(docs, scores, len); }) {
      return leaf.Keep(docs, scores, len);
    } else {
      uint32_t out = 0;
      for (uint32_t j = 0; j != len; ++j) {
        const auto doc = docs[j];
        const bool hit = leaf.Probe(doc) == doc;
        docs[out] = doc;
        scores[out] = scores[j];
        if (hit) {
          leaf.FetchScoreArgs(out);
        }
        out += static_cast<uint32_t>(hit);
      }
      return out;
    }
  }

  static ScoreFunction Scorer(PlanMemory& memory, Leaf& leaf) {
    if constexpr (requires { leaf.PrepareScore(); }) {
      return leaf.PrepareScore();
    } else if constexpr (requires { leaf.PrepareScore(memory); }) {
      return leaf.PrepareScore(memory);
    } else {
      return leaf.PrepareScore(memory, ScoreMergeType::Sum, score_t{0});
    }
  }

  void AddHeld(score_t* IRS_RESTRICT scores, uint32_t len) {
    for (size_t c = 0, count = _leaves.size(); c != count; ++c) {
      const auto held = std::exchange(_held[c], 0);
      if (held == 0) {
        continue;
      }
      const auto* const row = _rows[c].data();
      for (uint32_t j = 0; j != len; ++j) {
        scores[j] += ((held >> j) & 1) != 0 ? row[j] : score_t{0};
      }
    }
  }

  ColumnArgsFetcher& _fetcher;
  irs::containers::Fixed<Leaf, N> _leaves;
  irs::containers::Fixed<ScoreFunction, N> _scorers;
  irs::containers::Fixed<score_t, N> _remaining;
  irs::containers::Fixed<score_t, N> _suffix;
  irs::containers::Fixed<uint32_t, N> _order;
  irs::containers::Fixed<uint32_t, N> _required;
  irs::containers::Fixed<ScoreMask, N> _held;
  irs::containers::Fixed<std::array<score_t, kScoreBlock>, N> _rows;
  uint32_t _dropped = 0;
};

}  // namespace irs::top
