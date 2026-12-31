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

#include <bit>
#include <utility>
#include <vector>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/lead/posting_docs.hpp"
#include "iresearch/search/leaf/posting_count.hpp"
#include "iresearch/search/leaf/posting_fill.hpp"
#include "iresearch/search/leaf/posting_probe.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

template<typename InputType>
score_t PrepareConstant(PostingFill<InputType>& leaf, const PostingMeta& meta,
                        const duckdb::InputFile* doc_in, bool has_score_bounds,
                        const SegmentView& segment, const TermReader& field,
                        const ScoreArgs& args) {
  const auto features = field.meta().index_features;
  leaf.Prepare(meta, doc_in, features, has_score_bounds,
               FeaturesHaveFreq(features));
  return ConstantTermOf(segment, field, args);
}

template<typename InputType, typename Visit>
IRS_FORCE_INLINE doc_id_t VisitWords(PostingFill<InputType>& leaf, doc_id_t min,
                                     doc_id_t max, uint64_t* IRS_RESTRICT mask,
                                     Visit&& visit) {
  const auto words = WindowWords(min, max);
  Scratch own;
  Clear(own.data(), words);
  const auto next = leaf.FillOr(min, max, own.data());
  for (size_t w = 0; w != words; ++w) {
    const auto word = own[w];
    if (word == 0) {
      continue;
    }
    mask[w] |= word;
    visit(w * kWindowBits, word);
  }
  return next;
}

template<typename InputType>
class PlainFillScored {
 public:
  static constexpr bool kDefaultInit = true;

  PlainFillScored() = default;

  PlainFillScored(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                  IndexFeatures layout, bool has_score_bounds, bool has_freq) {
    Prepare(meta, doc_in, layout, has_score_bounds, has_freq);
  }

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, bool has_score_bounds, bool has_freq) {
    _leaf.Prepare(meta, doc_in, layout, has_score_bounds, has_freq);
  }

  doc_id_t Fill(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                score_t* IRS_RESTRICT) {
    return _leaf.FillOr(min, max, mask);
  }

 private:
  PostingFill<InputType> _leaf;
};

template<typename InputType, ScoreMergeType MergeType>
class ConstFillScored {
  static_assert(
    MergeType != ScoreMergeType::Noop,
    "a clause of a disjunction is merged into what the others said");

 public:
  static constexpr bool kDefaultInit = true;

  ConstFillScored() = default;

  ConstFillScored(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                  bool has_score_bounds, const SegmentView& segment,
                  const TermReader& field, const ScoreArgs& args) {
    Prepare(meta, doc_in, has_score_bounds, segment, field, args);
  }

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               bool has_score_bounds, const SegmentView& segment,
               const TermReader& field, const ScoreArgs& args) {
    _value = PrepareConstant(_leaf, meta, doc_in, has_score_bounds, segment,
                             field, args);
  }

  doc_id_t Fill(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
                score_t* IRS_RESTRICT window) {
    constexpr auto kMerge = MergeType == ScoreMergeType::Max
                              ? ScoreMergeType::Max
                              : ScoreMergeType::Sum;
    return _leaf.template FillMerge<kMerge>(min, max, mask, window, _value);
  }

 private:
  PostingFill<InputType> _leaf;
  score_t _value = 0;
};

template<typename InputType>
class PlainCountScored {
 public:
  static constexpr bool kDefaultInit = true;

  PlainCountScored() = default;

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, bool has_score_bounds, bool has_freq) {
    _leaf.Prepare(meta, doc_in, layout, has_score_bounds, has_freq);
  }

  doc_id_t Count(doc_id_t min, doc_id_t max, uint32_t* IRS_RESTRICT counts,
                 uint64_t* IRS_RESTRICT mask, score_t* IRS_RESTRICT) {
    return VisitWords(
      _leaf, min, max, mask, [&](size_t base, uint64_t word) IRS_FORCE_INLINE {
        auto* const tally = counts + base;
        ForEachSetBit(word,
                      [&](uint32_t bit) IRS_FORCE_INLINE { ++tally[bit]; });
      });
  }

 private:
  PostingFill<InputType> _leaf;
};

template<typename InputType, ScoreMergeType MergeType>
class ConstCountScored {
  static_assert(
    MergeType != ScoreMergeType::Noop,
    "a clause of a disjunction is merged into what the others said");

 public:
  static constexpr bool kDefaultInit = true;

  ConstCountScored() = default;

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               bool has_score_bounds, const SegmentView& segment,
               const TermReader& field, const ScoreArgs& args) {
    _value = PrepareConstant(_leaf, meta, doc_in, has_score_bounds, segment,
                             field, args);
  }

  doc_id_t Count(doc_id_t min, doc_id_t max, uint32_t* IRS_RESTRICT counts,
                 uint64_t* IRS_RESTRICT mask, score_t* IRS_RESTRICT window) {
    return VisitWords(_leaf, min, max, mask,
                      [&](size_t base, uint64_t word) IRS_FORCE_INLINE {
                        auto* const tally = counts + base;
                        auto* const scores = window + base;
                        ForEachSetBit(word, [&](uint32_t bit) IRS_FORCE_INLINE {
                          ++tally[bit];
                          irs::Merge<MergeType>(scores[bit], _value);
                        });
                      });
  }

 private:
  PostingFill<InputType> _leaf;
  score_t _value = 0;
};

template<typename InputType>
class PlainProbeScored {
 public:
  static constexpr bool kDefaultInit = true;

  PlainProbeScored() = default;

  PlainProbeScored(const PostingMeta& meta, const duckdb::InputFile* doc_in,
                   IndexFeatures layout, bool bounds) {
    Prepare(meta, doc_in, layout, bounds);
  }

  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, bool bounds) {
    _docs_count = meta.docs_count;
    _leaf.Prepare(meta, doc_in, layout, bounds);
  }

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    return _leaf.Probe(target);
  }

  IRS_FORCE_INLINE void FetchScoreArgs(uint32_t) noexcept {}

  ScoreFunction PrepareScore() { return ScoreFunction::Default(); }

  void CollectScorers(std::vector<ScoreFunction>&) const noexcept {}

 private:
  PostingProbe<InputType> _leaf;
  uint32_t _docs_count = 0;
};

}  // namespace irs::detail
