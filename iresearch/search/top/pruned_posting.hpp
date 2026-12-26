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
#include <atomic>
#include <functional>
#include <limits>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/index/iterators.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/exclude_block.hpp"
#include "iresearch/search/top/admit.hpp"
#include "iresearch/search/top/pruned_leaf.hpp"
#include "iresearch/search/top/root.hpp"
#include "iresearch/utils/empty.hpp"

namespace irs::top {

template<typename InputType, typename Excludes, typename Table>
class PrunedPosting : public Root, public PrunedLeafBase<InputType, true> {
  using Base = PrunedLeafBase<InputType, true>;

  using Base::_doc;
  using Base::_docs;
  using Base::_freqs;
  using Base::_last;
  using Base::_left_in_leaf;
  using Base::_left_in_list;
  using Base::_len;
  using Base::_provider;
  using Base::_score;
  using Base::_threshold;
  using Base::_walk;
  using Base::BoundScore;
  using Base::Emit;
  using Base::ReadLeaf;
  using Base::SeekCursor;

 public:
  static constexpr bool kExcludes = !std::is_same_v<Excludes, utils::Empty>;

  template<typename ExcludesArgs, typename... Args>
  PrunedPosting(Table table, ExcludesArgs&& excludes, Args&&... args)
    : _excludes{
        std::make_from_tuple<Excludes>(std::forward<ExcludesArgs>(excludes))},
      _admit{table} {
    Prepare(std::forward<Args>(args)...);
  }

  PrunedPosting(PrunedPosting&&) = delete;
  PrunedPosting& operator=(PrunedPosting&&) = delete;

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, const SegmentView& segment,
               const TermReader& field, const irs::detail::ScoreArgs& args) {
    SDB_ASSERT(!IsInline(meta), "an inline posting has its own root");
    Base::PrepareCommon(meta, doc_in, layout, segment, field, args);
    _least_score = irs::detail::DensePosting(meta.docs_count, segment.Docs())
                     ? std::numeric_limits<score_t>::max()
                     : BoundScore({.freq = 1, .norm = 1});
    if (_walk.Armed()) {
      _most_freq = meta.best_freq;
    }
  }

  void Run(doc_id_t min, doc_id_t max, LoserScoreCollector& collector) final {
    const auto emit = [&](doc_id_t* IRS_RESTRICT docs, uint32_t len,
                          score_t* IRS_RESTRICT scores) IRS_FORCE_INLINE {
      if constexpr (kExcludes) {
        len = FilterBlock(docs, scores, len, collector.ScoreThreshold());
      }
      if (len != 0) {
        _admit.AddDocs(collector, docs, len, scores);
      }
      const auto threshold = collector.ScoreThreshold();
      _threshold = threshold;
      return _least_score <= threshold;
    };

    if (_left_in_list == 0 && _left_in_leaf == 0) {
      if (doc_limits::valid(_doc) && _doc >= min && _doc < max) {
        Emit(std::end(_docs) - 1, 1, emit);
      }
      _doc = doc_limits::kEOF;
      _admit.Flush(collector);
      return;
    }
    if (_least_freq != 1 || Blocks<false>(min, max, emit)) {
      FilteredBlocks(min, max, emit);
    }
    _doc = doc_limits::kEOF;
    _admit.Flush(collector);
  }

  score_t KthOfBestBlocks(uint32_t k, uint32_t need, score_t bar) {
    constexpr auto kNone = std::numeric_limits<score_t>::lowest();
    SDB_ASSERT(_walk.Armed());
    const auto& index = _walk.Index();
    const auto blocks = index.Size();
    std::vector<std::pair<score_t, uint32_t>> runs;
    runs.reserve(index.Runs());
    for (uint32_t r = 0, end = index.Runs(); r != end; ++r) {
      if (const auto score = BoundScore(index.RunBound(r)); score > bar) {
        runs.emplace_back(score, r);
      }
    }
    std::sort(runs.begin(), runs.end(), std::greater<>{});
    std::vector<std::pair<score_t, uint32_t>> best;
    best.reserve(need);
    for (const auto& [run_score, r] : runs) {
      if (best.size() == need && run_score <= best.front().first) {
        break;
      }
      const auto end = std::min(blocks, (r + 1) * BlockIndex::kRun);
      for (auto b = r * BlockIndex::kRun; b != end; ++b) {
        const auto score = BoundScore(index.Bound(b));
        if (score <= bar) {
          continue;
        }
        if (best.size() != need) {
          best.emplace_back(score, b);
          std::push_heap(best.begin(), best.end(), std::greater<>{});
        } else if (score > best.front().first) {
          std::pop_heap(best.begin(), best.end(), std::greater<>{});
          best.back() = {score, b};
          std::push_heap(best.begin(), best.end(), std::greater<>{});
        }
      }
    }
    uint64_t docs = 0;
    std::vector<uint32_t> chosen;
    chosen.reserve(best.size());
    for (const auto& [score, b] : best) {
      chosen.push_back(b);
      docs += b + 1 != blocks
                ? doc_limits::kBlockSize
                : this->Cost() - (blocks - 1) * doc_limits::kBlockSize;
    }
    if (docs < k) {
      return kNone;
    }
    std::sort(chosen.begin(), chosen.end());
    std::atomic<score_t> threshold{bar};
    std::vector<ScoreDoc> hits(k);
    LoserScoreCollector collector{threshold, hits};
    _threshold = bar;
    for (const auto b : chosen) {
      Run(index.First(b), index.Last(b) + 1, collector);
    }
    return collector.AcceptedCount() == k ? collector.ScoreThreshold() : kNone;
  }

 private:
  static constexpr bool kHintsExcluded =
    requires(Excludes& excludes, std::span<const detail::DocSpan> spans) {
      excludes.HintSpans(spans);
    };

  uint32_t HintCompetitive(std::span<uint32_t, detail::kMostSpans> blocks) {
    const auto& index = _walk.Index();
    const auto n = index.Size();
    const auto b = _walk.Block();
    SDB_ASSERT(b < n);
    if (b < _hint_at || (_hint_at == 0 && this->InMemory(b))) {
      return 0;
    }
    const auto count = CompetitiveBlocks(
      index, b, _threshold, [&](uint32_t r) { return this->RunScore(r); },
      [&](uint32_t c) { return this->BlockScore(c); }, blocks);
    if (this->InMemory(blocks[count - 1])) {
      _hint_at = 0;
      return 0;
    }
    _hint_at = count == detail::kMostSpans ? blocks[count / 2] : n;
    this->HintBlocks(blocks.first(count));
    HintNorms(index, blocks.first(count));
    return count;
  }

  IRS_NO_INLINE void HintNorms(const BlockIndex& index,
                               std::span<const uint32_t> blocks) noexcept {
    if (!_score.norms) {
      return;
    }
    for (const auto b : blocks) {
      _score.norms->Hint(index.First(b), index.Last(b));
    }
  }

  IRS_FORCE_INLINE void Hint() {
    uint32_t blocks[detail::kMostSpans];
    const auto count = HintCompetitive(blocks);
    if constexpr (kHintsExcluded) {
      if (count != 0) {
        HintExcluded({blocks, count});
      }
    }
  }

  IRS_NO_INLINE void HintExcluded(std::span<const uint32_t> blocks) {
    const auto& index = _walk.Index();
    detail::DocSpan spans[detail::kMostSpans];
    for (size_t i = 0; i != blocks.size(); ++i) {
      spans[i] = {.first = index.First(blocks[i]),
                  .last = index.Last(blocks[i])};
    }
    _excludes.HintSpans({spans, blocks.size()});
  }

  IRS_NO_INLINE uint32_t FilterBlock(doc_id_t* IRS_RESTRICT docs,
                                     score_t* IRS_RESTRICT scores, uint32_t len,
                                     score_t threshold) {
    len = irs::detail::FilterScores(docs, scores, len, threshold);
    return irs::detail::ExcludeBlock(_excludes, docs, scores, len);
  }

  template<typename Visitor>
  IRS_NO_INLINE void FilteredBlocks(doc_id_t min, doc_id_t max, Visitor& emit) {
    Blocks<true>(min, max, emit);
  }

  template<bool Filter, typename Visitor>
  IRS_FORCE_INLINE bool Blocks(doc_id_t min, doc_id_t max, Visitor& emit) {
    auto* const end = std::end(_docs);
    [[maybe_unused]] bool raised = !Filter && _least_score <= _threshold;
    for (;;) {
      if constexpr (!Filter) {
        if (raised) {
          return true;
        }
      }
      if (_left_in_leaf == 0) {
        if (_left_in_list == 0) {
          break;
        }
        auto last = _last;
        const auto target = std::max<doc_id_t>(last + 1, min);
        if (target >= max) {
          break;
        }
        if (target > _walk.UpperBound()) {
          _left_in_list = SeekCursor(target);
          if (_left_in_list == 0) {
            break;
          }
          Hint();
          last = this->SeekLanding().doc;
        }
        ReadLeaf(last);
      }
      auto* first = end - _left_in_leaf;
      auto* stop = end;
      if (*first < min) [[unlikely]] {
        first = ScanNotBelow(first, stop, min);
      }
      const bool straddles = _last >= max;
      if (straddles) [[unlikely]] {
        stop =
          LeafLowerBound<doc_limits::kBlockSize>(end - _len, end, first, max);
      }
      _left_in_leaf = static_cast<uint32_t>(end - stop);
      if (stop != first) {
        if constexpr (Filter) {
          EmitKept(first, static_cast<uint32_t>(stop - first), emit);
        } else {
          raised = Emit(first, static_cast<uint32_t>(stop - first), emit);
        }
      }
      if (straddles) {
        break;
      }
    }
    return false;
  }

  template<typename Visitor>
  IRS_FORCE_INLINE void EmitKept(doc_id_t* docs, uint32_t len, Visitor& visit) {
    const auto least =
      _least_score > _threshold ? _least_freq : RaiseLeastFreq();
    ABSL_CACHELINE_ALIGNED doc_id_t kept_docs[doc_limits::kBlockSize];
    ABSL_CACHELINE_ALIGNED score_t kept_scores[doc_limits::kBlockSize];
    const auto kept = this->ScoreKept(docs, len, least, kept_docs, kept_scores);
    if (kept == 0) {
      return;
    }
    visit(kept_docs, kept, kept_scores);
  }

  IRS_NO_INLINE uint32_t RaiseLeastFreq() {
    while (_least_freq <= _most_freq) {
      ++_least_freq;
      _least_score = BoundScore({.freq = _least_freq, .norm = _least_freq});
      if (_least_score > _threshold) {
        break;
      }
    }
    return _least_freq;
  }

  [[no_unique_address]] Excludes _excludes;
  [[no_unique_address]] Admit<Table> _admit;
  score_t _least_score = std::numeric_limits<score_t>::lowest();
  uint32_t _least_freq = 1;
  uint32_t _most_freq = 0;
  uint32_t _hint_at = 0;
};

}  // namespace irs::top
