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
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/index/iterators.hpp"
#include "iresearch/search/bitset/exclude_block.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/boolean/clause_rank.hpp"
#include "iresearch/search/top/admit.hpp"
#include "iresearch/search/top/pruned_union.hpp"
#include "iresearch/search/top/score_filter.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/sort/top_k.hpp"

namespace irs::top {

template<typename Leaf, typename Excludes, typename Table>
class PrunedDisjunction : public PrunedUnion {
 public:
  static constexpr doc_id_t kExhaustiveWindowsMin = 2;
  static constexpr doc_id_t kExhaustiveWindowsMax = 16;
  static_assert(irs::detail::kWindowDocs * kExhaustiveWindowsMax <=
                doc_limits::kHeadroom);
  static constexpr bool kExcludes = !std::is_same_v<Excludes, utils::Empty>;
  static constexpr bool kCoarse =
    requires(const Leaf& leaf) { leaf.RootScore(); };

  template<typename Init, typename ExcludesArgs>
  PrunedDisjunction(Table table, size_t size, doc_id_t docs, Init&& init,
                    ExcludesArgs&& excludes)
    : PrunedUnion{size, docs},
      _entries{size,
               [&](Entry& entry, size_t i) {
                 entry.cost = std::max<uint32_t>(1, init(entry.leaf, i));
                 _postings += entry.cost;
                 _sorted[i] = &entry;
               }},
      _excludes{
        std::make_from_tuple<Excludes>(std::forward<ExcludesArgs>(excludes))},
      _admit{table} {
    if constexpr (kCoarse) {
      irs::TrackedVector<irs::detail::LeafBound> roots;
      roots.reserve(size);
      for (size_t i = 0; i != size; ++i) {
        roots.emplace_back(_entries[i].leaf.RootScore(),
                           static_cast<uint32_t>(i));
      }
      RankRoots(roots);
    }
  }

  void Run(doc_id_t begin, doc_id_t max, LoserScoreCollector& collector) final {
    _collector = &collector;
    doc_id_t window_min = begin;

  outer:
    while (window_min < max) {
      doc_id_t window_max = ComputeOuterWindow(window_min);

      for (;;) {
        const auto threshold = collector.ScoreThreshold();
        UpdateWindowScores(window_min, window_max, threshold);
        auto split = Split(threshold);
        if constexpr (kCoarse) {
          if (split && _coarse_window && _refining && Refines(threshold)) {
            const auto non_essential = _first_essential;
            Refine(window_min, window_max);
            split = Split(threshold);
            _useful_refines += static_cast<uint32_t>(
              !split || _first_essential != non_essential);
            if (++_refines == kRefineSample) {
              _refining = _useful_refines * kRefineUseful >= kRefineSample;
            }
          }
        }
        if (!split) {
          window_min = SkipAlone(window_max, threshold);
          goto outer;
        }
        const doc_id_t next = ComputeOuterWindow(window_min);
        if (next >= window_max) {
          break;
        }
        window_max = next;
      }
      if (_first_essential != 0 && ++_promote_ticks % kSampleEvery != 0 &&
          Promote(window_max - window_min, kExcludes)) {
        Finish(collector.ScoreThreshold());
        if (_first_essential == 0 && !doc_limits::eof(window_max)) {
          window_max =
            std::max(window_max, window_min + irs::detail::kWindowDocs *
                                                _exhaustive_windows);
        }
      }
      if (_first_essential == 0) {
        if (window_max <= _docs_end - irs::detail::kWindowDocs &&
            Saturating()) {
          window_max =
            std::max(window_max, window_min + irs::detail::kWindowDocs);
        }
        _exhaustive_windows =
          std::min(2 * _exhaustive_windows, kExhaustiveWindowsMax);
      } else {
        _exhaustive_windows = kExhaustiveWindowsMin;
      }

      if (window_max > max) [[unlikely]] {
        window_max = max;
      }

      window_min = _first_essential == 0
                     ? CollectAll(collector, window_min, window_max)
                     : CollectEssential(collector, window_min, window_max);
      ++_num_outer_windows;
    }
    _admit.Flush(collector);
  }

 private:
  static constexpr double kCoarseShare = 0.125;
  static constexpr uint32_t kRefineSample = 64;
  static constexpr uint32_t kRefineUseful = 8;
  static constexpr uint32_t kSampleEvery = 32;

  struct Entry : Clause {
    static constexpr bool kDefaultInit = true;

    Leaf leaf;
  };

  IRS_FORCE_INLINE static Leaf& LeafOf(Clause* clause) noexcept {
    return static_cast<Entry*>(clause)->leaf;
  }

  IRS_FORCE_INLINE static doc_id_t ValueOf(const Clause* clause) noexcept {
    return static_cast<const Entry*>(clause)->leaf.Value();
  }

  IRS_FORCE_INLINE doc_id_t Top() const noexcept {
    return ValueOf(_sorted[_first_essential]);
  }

  IRS_FORCE_INLINE doc_id_t SecondEssentialDoc() const noexcept {
    SDB_ASSERT(_num_essential >= 2);
    const auto* const first = _sorted.data() + _first_essential;
    if (_num_essential == 2) {
      return ValueOf(first[1]);
    }
    return std::min(ValueOf(first[1]), ValueOf(first[2]));
  }

  static bool Ahead(const Clause* lhs, const Clause* rhs) noexcept {
    return ValueOf(lhs) > ValueOf(rhs);
  }

  void UpdateHeapTop() {
    auto* const begin = _sorted.data() + _first_essential;
    auto* const end = _sorted.data() + _sorted.size();
    Clause* const top = *begin;
    ordering::ReplaceWorst(std::span{begin, end}, top, Ahead);
  }

  template<typename Visitor>
  void ProcessEssential(Visitor&& visit) {
    auto* const begin = _sorted.data() + _first_essential;
    auto* const end = _sorted.data() + _sorted.size();
    std::for_each(begin, end, visit);
    std::make_heap(begin, end, Ahead);
  }

  void UpdateWindowScores(doc_id_t min, doc_id_t max, score_t threshold) {
    if constexpr (kCoarse) {
      const auto budget = static_cast<double>(threshold) * kCoarseShare;
      while (_coarse_cut != _coarse_sums.size() &&
             _coarse_sums[_coarse_cut] <= budget) {
        ++_coarse_cut;
      }
      _coarse_window = false;
    }
    for (auto& entry : _entries) {
      if constexpr (kCoarse) {
        entry.coarse = false;
      }
      if (entry.leaf.Value() >= max) {
        entry.max_score = 0;
        entry.ratio = 0;
        continue;
      }
      if constexpr (kCoarse) {
        if (entry.coarse_rank < _coarse_cut) {
          entry.coarse = true;
          _coarse_window = true;
          entry.max_score = entry.leaf.RootScore();
          entry.ratio = static_cast<double>(entry.max_score) / entry.cost;
          continue;
        }
      }
      UpdateWindowScore(entry, min, max);
    }
  }

  IRS_FORCE_INLINE void UpdateWindowScore(Entry& entry, doc_id_t min,
                                          doc_id_t max) {
    if (entry.leaf.Value() < min) {
      entry.leaf.AdvanceBlock(min);
    }
    entry.max_score = entry.leaf.MaxScore(max - 1);
    entry.ratio = static_cast<double>(entry.max_score) / entry.cost;
  }

  IRS_NO_INLINE void Refine(doc_id_t min, doc_id_t max) {
    for (auto& entry : _entries) {
      if (entry.coarse) {
        entry.coarse = false;
        UpdateWindowScore(entry, min, max);
      }
    }
    _coarse_window = false;
  }

  doc_id_t SkipAlone(doc_id_t min, score_t threshold) {
    const auto lead = FindLead(min);
    if (lead.first == lead.second) {
      return lead.first;
    }
    return lead.entry->leaf.SkipNonCompetitive(lead.first, lead.second,
                                               threshold);
  }

  doc_id_t ComputeOuterWindow(doc_id_t min) {
    doc_id_t max = doc_limits::kEOF;
    for (size_t i = _first_essential; i != _sorted.size(); ++i) {
      auto& leaf = LeafOf(_sorted[i]);
      const doc_id_t block_max = leaf.AdvanceBlock(std::max(leaf.Value(), min));
      if (!doc_limits::eof(block_max)) {
        max = std::min(block_max + 1, max);
      }
    }

    if (_num_essential > 1) {
      const auto sparse =
        32U * _num_outer_windows * static_cast<uint32_t>(_sorted.size());
      if (_num_candidates < sparse) {
        _min_window_size =
          std::min<doc_id_t>(2 * _min_window_size, irs::detail::kWindowDocs);
      } else {
        _min_window_size = 1;
      }
      if (!doc_limits::eof(max)) {
        max = std::max(max, min + _min_window_size);
      }
    }
    return max;
  }

  struct Lead {
    Entry* entry = nullptr;
    doc_id_t first = doc_limits::kEOF;
    doc_id_t second = doc_limits::kEOF;
  };

  Lead FindLead(doc_id_t min = 0) noexcept {
    Lead lead;
    for (auto& entry : _entries) {
      const auto doc = std::max(entry.leaf.Value(), min);
      if (doc < lead.first) {
        lead.second = lead.first;
        lead.first = doc;
        lead.entry = &entry;
      } else if (doc < lead.second) {
        lead.second = doc;
      }
    }
    return lead;
  }

  doc_id_t CollectAll(LoserScoreCollector& collector, doc_id_t min,
                      doc_id_t max) {
    for (auto& entry : _entries) {
      if (entry.leaf.Value() < min) {
        entry.leaf.Seek(min);
      }
    }
    for (auto lead = FindLead(); lead.first < max; lead = FindLead()) {
      if (lead.second >= lead.first + irs::detail::kWindowDocs / 2) {
        ProcessSingleEssential(collector, lead.entry->leaf,
                               std::min(max, lead.second));
      } else {
        CollectWindow(collector, lead.first,
                      std::min(lead.first + irs::detail::kWindowDocs, max));
      }
      if (collector.ScoreThreshold() >= _next_threshold) {
        break;
      }
    }
    return std::min(FindLead().first, max);
  }

  IRS_NO_INLINE void CollectWindow(LoserScoreCollector& collector, doc_id_t min,
                                   doc_id_t max) {
    for (auto& entry : _entries) {
      if (entry.leaf.Value() < max) {
        entry.leaf.Fill(min, max, _mask, _scores);
      }
    }
    if constexpr (kExcludes) {
      _excludes.Remove(min, max, _mask, _scores, score_t{0});
    }
    const auto before = collector.TotalMatches();
    _admit.Window(collector, _scores, _mask, min, irs::detail::kWindowWords);
    _num_candidates += static_cast<uint32_t>(collector.TotalMatches() - before);
  }

  doc_id_t CollectEssential(LoserScoreCollector& collector, doc_id_t min,
                            doc_id_t max) {
    ProcessEssential([&](Clause* clause) {
      if (auto& leaf = LeafOf(clause); leaf.Value() < min) {
        leaf.Seek(min);
      }
    });
    for (auto doc = Top(); doc < max; doc = Top()) {
      ScoreAndCollectWindow(collector, doc, max);
      if (collector.ScoreThreshold() >= _next_threshold) {
        break;
      }
    }
    return std::min(Top(), max);
  }

  void ProcessSingleEssential(LoserScoreCollector& collector, Leaf& leaf,
                              doc_id_t max) {
    leaf.ForEachScoredBlock(
      max, [&](doc_id_t* IRS_RESTRICT docs, uint32_t len,
               score_t* IRS_RESTRICT scores) IRS_FORCE_INLINE {
        if constexpr (kExcludes) {
          len = irs::detail::ExcludeBlock(_excludes, docs, scores, len);
        }
        if (_has_non_essential) {
          len = ProcessNonEssential(docs, scores, len);
        } else {
          _num_candidates += len;
        }
        if (len != 0) {
          _admit.AddDocs(collector, docs, len, scores);
        }
      });
  }

  void ScoreAndCollectWindow(LoserScoreCollector& collector, doc_id_t min,
                             doc_id_t max) {
    SDB_ASSERT(_has_non_essential);
    auto& top = LeafOf(_sorted[_first_essential]);
    if (_num_essential == 1) {
      ProcessSingleEssential(collector, top, max);
      return;
    }
    if (const auto second = SecondEssentialDoc();
        second >= min + irs::detail::kWindowDocs / 2) {
      ProcessSingleEssential(collector, top, std::min(max, second));
      UpdateHeapTop();
      return;
    }

    max = std::min(min + irs::detail::kWindowDocs, max);
    ProcessEssential([&](Clause* clause) IRS_FORCE_INLINE {
      LeafOf(clause).Fill(min, max, _mask, _scores);
    });
    if constexpr (kExcludes) {
      _excludes.Remove(min, max, _mask, _scores, score_t{0});
    }

    const auto count = ProcessNonEssential(
      _cand_docs, _cand_scores, static_cast<uint32_t>(DrainCandidates(min)));
    if (count != 0) {
      _admit.AddDocs(collector, _cand_docs, count, _cand_scores);
    }
  }

  uint32_t ProcessNonEssential(doc_id_t* docs, score_t* scores,
                               uint32_t count) {
    const auto candidates = count;
    if (candidates == 0) {
      return 0;
    }
    _num_candidates += candidates;
    const score_t threshold = _collector->ScoreThreshold();
    const auto give_up = [&](size_t i) {
      Observe(*_sorted[i], candidates, 0);
      while (i-- != 0) {
        Observe(*_sorted[i], candidates, 0);
      }
    };

    for (size_t i = _first_essential; i-- != 0;) {
      auto& clause = *_sorted[i];
      const auto score_threshold =
        threshold - static_cast<score_t>(clause.prefix_score_sum);
      if (score_threshold > 0) {
        count = irs::detail::FilterScores(docs, scores, count, score_threshold);
        if (count == 0) {
          give_up(i);
          return 0;
        }
      }
      Observe(clause, candidates, count);
      count = LeafOf(&clause).ScoreCandidates(docs, scores, count,
                                              i >= _first_required);
    }
    return count;
  }

  LoserScoreCollector* _collector = nullptr;
  irs::containers::Fixed<Entry> _entries;
  [[no_unique_address]] Excludes _excludes;
  uint32_t _num_candidates = 0;
  uint32_t _num_outer_windows = 0;
  doc_id_t _min_window_size = 1;
  [[no_unique_address]] Admit<Table> _admit;
  doc_id_t _exhaustive_windows = kExhaustiveWindowsMin;
  size_t _coarse_cut = 0;
  uint32_t _refines = 0;
  uint32_t _useful_refines = 0;
  bool _coarse_window = false;
  bool _refining = true;
};

}  // namespace irs::top
