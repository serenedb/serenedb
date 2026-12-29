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

#include <optional>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/plan/scored_context.hpp"
#include "iresearch/search/queries/term_state.hpp"
#include "iresearch/search/scorers/column_collector.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/score_provider.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/meta/attribute_provider.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::detail {

inline AttributeProvider& NoAttributes() noexcept {
  static struct Provider final : AttributeProvider {
    Attribute* GetMutable(TypeInfo::type_id) noexcept final { return nullptr; }
  } provider;
  return provider;
}

inline const FieldMeta& NoField() noexcept { return FieldMeta::kEmpty; }

inline score_t AllDocsScore(const SegmentView& segment,
                            const AllDocsClause& clause,
                            ColumnArgsFetcher* fetcher) {
  const auto& record = clause.stats;
  if (record.stats == nullptr) {
    return 0;
  }
  return PrepareScore(ArgsOf(record, fetcher, clause.boost), segment, NoField(),
                      NoAttributes())
    .Score();
}

template<typename Query>
score_t AllDocsScoreOf(const Query& query, const ScoredCtx& ctx) {
  return AllDocsScore(query.Segment(),
                      {.boost = query.Boost(), .stats = query.Stats(ctx)},
                      ctx.fetcher);
}

inline score_t ConstantTermScore(const SegmentView& segment,
                                 const TermReader& field,
                                 const ScoreArgs& args) {
  LeafProvider provider;
  static constinit uint32_t gFreq = 1;
  provider.freq.value = &gFreq;
  return PrepareScore(args, segment, field.meta(), provider).Score();
}

inline std::optional<score_t> ScorerConstant(const SegmentView& segment,
                                             const TermReader& field,
                                             const ScoreArgs& args) {
  if (args.scorer == nullptr || args.stats == nullptr) {
    return score_t{0};
  }
  return args.scorer->Constant({
    .segment = segment,
    .field = field.meta(),
    .doc_attrs = NoAttributes(),
    .fetcher = *args.fetcher,
    .stats = args.stats,
    .boost = args.boost,
  });
}

inline std::optional<score_t> ConstantOf(const SegmentView& segment,
                                         const TermReader& field,
                                         const ScoreArgs& args) {
  if (const auto value = ScorerConstant(segment, field, args)) {
    return value;
  }
  const auto features = field.meta().index_features;
  if (!FeaturesHaveFreq(features) &&
      IndexFeatures::None !=
        (args.scorer->GetIndexFeatures() & IndexFeatures::Freq)) {
    SDB_ASSERT(IndexFeatures::None == (features & IndexFeatures::Norm));
    return ConstantTermScore(segment, field, args);
  }
  return std::nullopt;
}

inline std::optional<score_t> ConstantOf(const SegmentView& segment,
                                         const TermReader& field,
                                         const ScoreArgs& args,
                                         bool row_scaled) {
  if (row_scaled && args.scorer != nullptr && args.stats != nullptr) {
    return std::nullopt;
  }
  return ConstantOf(segment, field, args);
}

inline score_t ConstantTermOf(const SegmentView& segment,
                              const TermReader& field, const ScoreArgs& args) {
  const auto value = ScorerConstant(segment, field, args);
  return value ? *value : ConstantTermScore(segment, field, args);
}

inline score_t SingleDocScore(const SegmentView& segment,
                              const TermReader& field, doc_id_t doc,
                              uint32_t freq, const ScoreArgs& args) {
  if (args.stats == nullptr) {
    return 0;
  }
  LeafProvider provider;
  if (IndexFeatures::None ==
      (field.meta().index_features & IndexFeatures::Freq)) {
    freq = 1;
  }
  provider.freq.value = &freq;
  auto score = PrepareScore(args, segment, field.meta(), provider);
  args.fetcher->Fetch(doc);
  return score.Score();
}

inline std::optional<score_t> ConstantOf(const SegmentView& segment,
                                         const PostingClause& posting,
                                         const ScoreArgs& args) {
  if (args.stats == nullptr) {
    return score_t{0};
  }
  SDB_ASSERT(posting.state.reader != nullptr);
  const auto& meta = posting.state.cookie;
  const auto& field = *posting.state.reader;
  return meta.docs_count == 1
           ? SingleDocScore(segment, field, meta.first, meta.freq, args)
           : ConstantOf(segment, field, args);
}

inline uint32_t InlineScores(const SegmentView& segment,
                             const TermReader& field, const PostingMeta& meta,
                             const ScoreArgs& args, doc_id_t* IRS_RESTRICT docs,
                             score_t* IRS_RESTRICT scores) {
  SDB_ASSERT(args.stats);
  uint32_t freqs[doc_limits::kBlockSize];
  const auto n =
    InlineDocs<true>(meta, docs + meta.docs_count, freqs + meta.docs_count);
  LeafProvider provider;
  provider.freq.value = freqs;
  const auto score = PrepareScore(args, segment, field.meta(), provider);
  FetchAndScore(*args.fetcher, score, docs, scores, n);
  return n;
}

}  // namespace irs::detail
