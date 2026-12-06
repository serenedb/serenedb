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
#include <bit>
#include <limits>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/index/iterators.hpp"
#include "iresearch/search/detail/boolean_groups.hpp"
#include "iresearch/search/detail/exclude_block.hpp"
#include "iresearch/search/detail/score_filter.hpp"
#include "iresearch/search/detail/window.hpp"
#include "iresearch/search/top/admit.hpp"
#include "iresearch/search/top/root.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::top {

template<typename Leaf, typename Excludes, typename Table>
class PrunedDisjunction : public Root {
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
    : _entries{size,
               [&](Entry& entry, size_t i) {
                 entry.cost = std::max<uint32_t>(1, init(entry.leaf, i));
               }},
      _sorted{size, [this](Entry*& entry,
                           size_t i) noexcept { entry = &_entries[i]; }},
      _excludes{
        std::make_from_tuple<Excludes>(std::forward<ExcludesArgs>(excludes))},
      _admit{table},
      _docs_count{static_cast<double>(std::max<doc_id_t>(1, docs))},
      _docs_end{std::max<doc_id_t>(1, docs)} {
    for (const auto& entry : _entries) {
      _postings += entry.cost;
    }
    if constexpr (kCoarse) {
      std::vector<std::pair<score_t, size_t>> roots;
      roots.reserve(size);
      for (size_t i = 0; i != size; ++i) {
        roots.emplace_back(_entries[i].leaf.RootScore(), i);
      }
      absl::c_sort(roots);
      _coarse_sums.reserve(size);
      double sum = 0;
      for (size_t rank = 0; rank != size; ++rank) {
        sum += roots[rank].first;
        _coarse_sums.push_back(sum);
        _entries[roots[rank].second].coarse_rank = static_cast<uint32_t>(rank);
      }
    }
  }

  PrunedDisjunction(PrunedDisjunction&&) = delete;
  PrunedDisjunction& operator=(PrunedDisjunction&&) = delete;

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
          Promote(window_max - window_min)) {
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
  struct Entry {
    static constexpr bool kDefaultInit = true;

    Leaf leaf;
    uint32_t cost = 1;
    score_t max_score = 0;
    double prefix_score_sum = 0;
    double ratio = 0;
    uint64_t candidates = 0;
    uint64_t probes = 0;
    uint32_t coarse_rank = 0;
    bool coarse = false;
  };

  template<typename T>
  struct View {
    T* data;
    size_t count;

    size_t size() const noexcept { return count; }
    bool empty() const noexcept { return count == 0; }
    void resize(size_t n) noexcept { count = n; }
    T& operator[](size_t i) const noexcept { return data[i]; }
  };

  IRS_FORCE_INLINE doc_id_t Top() const noexcept {
    return _sorted[_first_essential]->leaf.Value();
  }

  IRS_FORCE_INLINE doc_id_t SecondEssentialDoc() const noexcept {
    SDB_ASSERT(_num_essential >= 2);
    const auto* const first = _sorted.data() + _first_essential;
    if (_num_essential == 2) {
      return first[1]->leaf.Value();
    }
    return std::min(first[1]->leaf.Value(), first[2]->leaf.Value());
  }

  static bool Ahead(const Entry* lhs, const Entry* rhs) noexcept {
    return lhs->leaf.Value() > rhs->leaf.Value();
  }

  void UpdateHeapTop() {
    auto* const begin = _sorted.data() + _first_essential;
    auto* const end = _sorted.data() + _sorted.size();
    std::pop_heap(begin, end, Ahead);
    std::push_heap(begin, end, Ahead);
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

  bool Refines(score_t threshold) const noexcept {
    double exact = 0;
    for (size_t i = 0; i != _first_essential; ++i) {
      exact += _sorted[i]->coarse ? 0 : _sorted[i]->max_score;
    }
    const auto& next = *_sorted[_first_essential];
    return exact + (next.coarse ? 0 : next.max_score) <
           static_cast<double>(threshold);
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

  bool Split(score_t score_threshold) {
    absl::c_sort(_sorted, [](const Entry* lhs, const Entry* rhs) noexcept {
      return lhs->ratio < rhs->ratio;
    });

    const auto threshold = static_cast<double>(score_threshold);
    const auto size = _sorted.size();
    double max_score_sum = 0;
    _first_essential = 0;
    _next_threshold = std::numeric_limits<score_t>::max();

    for (size_t i = 0; i != size; ++i) {
      const double sum = max_score_sum + _sorted[i]->max_score;
      if (sum < threshold) {
        max_score_sum = sum;
        if (i != _first_essential) {
          std::swap(_sorted[i], _sorted[_first_essential]);
        }
        _sorted[_first_essential]->prefix_score_sum = max_score_sum;
        ++_first_essential;
      } else {
        _next_threshold = std::min(_next_threshold, static_cast<score_t>(sum));
      }
    }

    if (_first_essential == size) {
      return false;
    }
    Finish(threshold);
    return true;
  }

  void Finish(double threshold) noexcept {
    _num_essential = _sorted.size() - _first_essential;
    _has_non_essential = _first_essential != 0;

    _first_required = _first_essential;
    if (_num_essential == 1) {
      double required = _sorted[_first_essential]->max_score;
      while (_first_required != 0) {
        double without = required;
        if (_first_required > 1) {
          without += _sorted[_first_required - 2]->prefix_score_sum;
        }
        if (without >= threshold) {
          break;
        }
        --_first_required;
        required += _sorted[_first_required]->max_score;
      }
    }
  }

  static constexpr double kCoarseShare = 0.125;
  static constexpr uint32_t kRefineSample = 64;
  static constexpr uint32_t kRefineUseful = 8;
  static constexpr double kDrainCost = 1.5;
  static constexpr double kAdmitCost = 0.3;
  static constexpr double kProbeCost = 6;
  static constexpr double kDecodeCost = 0.2;
  static constexpr double kCallCost = 15;
  static constexpr double kDenseSecond = 2;
  static constexpr double kDenseWindowPostings = 96;
  static constexpr double kDenseSinglePostings = 400;
  static constexpr double kSingleSurvival = 0.75;
  static constexpr double kPromoteGain = 0.75;
  static constexpr uint32_t kSampleEvery = 32;
  static constexpr uint32_t kSingleSampleEvery = 4;
  static constexpr uint64_t kMinCandidates = doc_limits::kBlockSize;
  static constexpr uint64_t kSurvivalWindow = 16 * doc_limits::kBlockSize;

  static double Survival(const Entry& entry) noexcept {
    if (entry.candidates < kMinCandidates) {
      return 0.0;
    }
    return static_cast<double>(entry.probes) /
           static_cast<double>(entry.candidates);
  }

  static void Observe(Entry& entry, uint32_t candidates,
                      size_t probed) noexcept {
    entry.candidates += candidates;
    entry.probes += probed;
    if (entry.candidates > kSurvivalWindow) {
      entry.candidates /= 2;
      entry.probes /= 2;
    }
  }

  bool WindowPath(size_t first) const noexcept {
    if (_sorted.size() - first < 2) {
      return false;
    }
    uint32_t largest = 0;
    uint32_t second = 0;
    for (size_t i = first; i != _sorted.size(); ++i) {
      const auto cost = _sorted[i]->cost;
      if (cost > largest) {
        second = largest;
        largest = cost;
      } else if (cost > second) {
        second = cost;
      }
    }
    return second * (irs::detail::kWindowDocs / 2.0) >=
           kDenseSecond * _docs_count;
  }

  bool DensePromotion(size_t first, bool single) const noexcept {
    if constexpr (kExcludes) {
      return false;
    }
    const double postings = _postings * irs::detail::kWindowDocs / _docs_count;
    if (!single) {
      return postings >= kDenseWindowPostings;
    }
    return postings >= kDenseSinglePostings &&
           _promote_ticks % kSingleSampleEvery != 0 &&
           Survival(*_sorted[first - 1]) >= kSingleSurvival;
  }

  double Cost(double fill, size_t first, double scale, double windows,
              bool single) const noexcept {
    if (first == 0) {
      return fill * (1 + kAdmitCost);
    }
    double cost = fill * (1 + (single ? kAdmitCost : kDrainCost));
    for (size_t i = 0; i != first; ++i) {
      const auto& entry = *_sorted[i];
      const double probes = fill * Survival(entry);
      const double docs = entry.cost * scale;
      cost += probes * kProbeCost + windows * kCallCost +
              std::min(docs, probes * doc_limits::kBlockSize) * kDecodeCost;
    }
    return cost;
  }

  bool Promote(doc_id_t span) noexcept {
    const size_t scored = _first_essential;
    const bool single = _sorted.size() - scored == 1;
    if (!WindowPath(scored) && !DensePromotion(scored, single)) {
      return false;
    }
    const double scale = static_cast<double>(span) / _docs_count;
    const double windows = static_cast<double>(span) / irs::detail::kWindowDocs;
    double fill = 0;
    for (size_t i = scored; i != _sorted.size(); ++i) {
      fill += _sorted[i]->cost * scale;
    }
    double best = Cost(fill, scored, scale, windows, single) * kPromoteGain;
    for (size_t first = scored; first != 0;) {
      --first;
      if (_sorted[first]->max_score == 0) {
        break;
      }
      fill += _sorted[first]->cost * scale;
      const double cost = Cost(fill, first, scale, windows, false);
      if (cost < best) {
        best = cost;
        _first_essential = first;
      }
    }
    return _first_essential != scored;
  }

  bool Saturating() const noexcept {
    uint64_t postings = 0;
    for (size_t i = _first_essential; i != _sorted.size(); ++i) {
      postings += _sorted[i]->cost;
    }
    return postings >= static_cast<uint32_t>(_docs_end);
  }

  doc_id_t ComputeOuterWindow(doc_id_t min) {
    doc_id_t max = doc_limits::kEOF;
    for (size_t i = _first_essential; i != _sorted.size(); ++i) {
      auto& leaf = _sorted[i]->leaf;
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
    ProcessEssential([&](Entry* entry) {
      if (entry->leaf.Value() < min) {
        entry->leaf.Seek(min);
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
          View<doc_id_t> cand_docs{docs, len};
          View<score_t> cand_scores{scores, len};
          ProcessNonEssential(cand_docs, cand_scores);
          len = static_cast<uint32_t>(cand_docs.count);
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
    auto& top = _sorted[_first_essential]->leaf;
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
    ProcessEssential([&](Entry* entry) IRS_FORCE_INLINE {
      entry->leaf.Fill(min, max, _mask, _scores);
    });
    if constexpr (kExcludes) {
      _excludes.Remove(min, max, _mask, _scores, score_t{0});
    }

    const auto count = DrainCandidates(min);
    View<doc_id_t> cand_docs{_cand_docs, count};
    View<score_t> cand_scores{_cand_scores, count};
    ProcessNonEssential(cand_docs, cand_scores);
    if (cand_docs.count != 0) {
      _admit.AddDocs(collector, _cand_docs, cand_docs.count, _cand_scores);
    }
  }

  static constexpr uint32_t kDrainBits = 4;
  static constexpr uint32_t kDrainLanes = 16;
  static_assert(kDrainLanes >= kDrainBits);

  size_t DrainCandidates(doc_id_t min) {
    constexpr auto kBits = irs::detail::kWindowBits;
    uint64_t live = 0;
    for (size_t i = 0; i != irs::detail::kWindowWords; ++i) {
      live |= static_cast<uint64_t>(_mask[i] != 0) << i;
    }
#ifdef __AVX2__
    if (_dense_drain) {
      const auto count = DrainCompress(min, live);
      _dense_drain = DenseDrain(count, live);
      return count;
    }
#endif
    size_t count = 0;
    ForEachSetBit(live, [&](uint32_t i) IRS_FORCE_INLINE {
      auto word = std::exchange(_mask[i], 0);
      const auto base = static_cast<doc_id_t>(i * kBits);
      auto* const scores = _scores + base;
      auto* const docs_out = _cand_docs + count;
      auto* const scores_out = _cand_scores + count;
      const auto bits = static_cast<uint32_t>(std::popcount(word));
      for (uint32_t j = 0; j != kDrainBits; ++j) {
        const auto bit =
          std::min(static_cast<uint32_t>(std::countr_zero(word)), kBits - 1);
        docs_out[j] = min + base + static_cast<doc_id_t>(bit);
        scores_out[j] = scores[bit];
        word &= word - 1;
      }
      for (uint32_t j = kDrainBits; word != 0; ++j) {
        const auto bit = static_cast<uint32_t>(std::countr_zero(word));
        docs_out[j] = min + base + static_cast<doc_id_t>(bit);
        scores_out[j] = scores[bit];
        word &= word - 1;
      }
      std::fill_n(scores, kBits, 0.f);
      count += bits;
    });
#ifdef __AVX2__
    _dense_drain = DenseDrain(count, live) && HasAvx512();
#endif
    return count;
  }

#ifdef __AVX2__
  static bool DenseDrain(size_t count, uint64_t live) noexcept {
    return count > kDrainBits * static_cast<size_t>(std::popcount(live));
  }

  IRS_TARGET_AVX512 size_t DrainCompress(doc_id_t min, uint64_t live) {
    constexpr auto kBits = irs::detail::kWindowBits;
    const __m512i lanes =
      _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
    size_t count = 0;
    for (; live != 0; live = PopBit(live)) {
      const auto i = static_cast<uint32_t>(std::countr_zero(live));
      const auto word = std::exchange(_mask[i], 0);
      const auto base = i * kBits;
      for (uint32_t q = 0; q != kBits / kDrainLanes; ++q) {
        const auto keep = static_cast<__mmask16>(word >> (q * kDrainLanes));
        auto* const scores = _scores + base + q * kDrainLanes;
        _mm512_storeu_si512(
          _cand_docs + count,
          _mm512_maskz_compress_epi32(
            keep, _mm512_add_epi32(lanes, _mm512_set1_epi32(static_cast<int>(
                                            min + base + q * kDrainLanes)))));
        _mm512_storeu_ps(_cand_scores + count, _mm512_maskz_compress_ps(
                                                 keep, _mm512_load_ps(scores)));
        _mm512_store_ps(scores, _mm512_setzero_ps());
        count +=
          static_cast<uint32_t>(std::popcount(static_cast<uint32_t>(keep)));
      }
    }
    return count;
  }
#endif

  template<typename Docs, typename Scores>
  static void FilterCompetitive(Docs& docs, Scores& scores,
                                score_t score_threshold) {
    SDB_ASSERT(score_threshold > 0);
    const auto out = irs::detail::FilterScores(
      docs.data, scores.data, static_cast<uint32_t>(docs.size()),
      score_threshold);
    docs.resize(out);
    scores.resize(out);
  }

  template<typename Docs, typename Scores>
  void ProcessNonEssential(Docs& cand_docs, Scores& cand_scores) {
    const auto candidates = static_cast<uint32_t>(cand_docs.size());
    if (candidates == 0) {
      return;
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
      auto& entry = *_sorted[i];
      const auto score_threshold =
        threshold - static_cast<score_t>(entry.prefix_score_sum);
      if (score_threshold > 0) {
        FilterCompetitive(cand_docs, cand_scores, score_threshold);
        if (cand_docs.empty()) {
          give_up(i);
          return;
        }
      }
      Observe(entry, candidates, cand_docs.size());
      entry.leaf.ScoreCandidates(cand_docs, cand_scores, i >= _first_required);
    }
  }

  ABSL_CACHELINE_ALIGNED uint64_t _mask[irs::detail::kWindowWords]{};
  ABSL_CACHELINE_ALIGNED score_t _scores[irs::detail::kWindowDocs]{};
  ABSL_CACHELINE_ALIGNED doc_id_t
    _cand_docs[irs::detail::kWindowDocs + kDrainLanes];
  ABSL_CACHELINE_ALIGNED score_t
    _cand_scores[irs::detail::kWindowDocs + kDrainLanes];

  LoserScoreCollector* _collector = nullptr;
  irs::containers::Fixed<Entry> _entries;
  irs::containers::Fixed<Entry*> _sorted;
  [[no_unique_address]] Excludes _excludes;
  size_t _first_essential = 0;
  size_t _first_required = 0;
  size_t _num_essential = 0;
  bool _has_non_essential = false;
  bool _dense_drain = false;
  uint32_t _num_candidates = 0;
  uint32_t _num_outer_windows = 0;
  doc_id_t _min_window_size = 1;
  score_t _next_threshold = std::numeric_limits<score_t>::lowest();
  [[no_unique_address]] Admit<Table> _admit;
  const double _docs_count;
  const doc_id_t _docs_end;
  double _postings = 0;
  uint32_t _promote_ticks = 0;
  doc_id_t _exhaustive_windows = kExhaustiveWindowsMin;
  std::vector<double> _coarse_sums;
  size_t _coarse_cut = 0;
  uint32_t _refines = 0;
  uint32_t _useful_refines = 0;
  bool _coarse_window = false;
  bool _refining = true;
};

}  // namespace irs::top
