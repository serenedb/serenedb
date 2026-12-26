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

#include "iresearch/search/detail/bitset_of.hpp"

namespace irs::detail {
namespace {

uint64_t FoldReadClause(std::span<const PostingClause> terms,
                        doc_id_t docs_count, uint64_t words) noexcept {
  uint64_t cost = 0;
  for (const auto& term : terms) {
    cost += FoldRead(CookieOf(term).docs_count, docs_count, words);
  }
  return cost;
}

ClauseCost BitsetClauseCost(uint64_t docs, doc_id_t docs_count) noexcept {
  const auto d = static_cast<double>(docs);
  const auto fill =
    kFoldWordCost * static_cast<double>(SegmentWords(docs_count));
  return {
    .docs = docs,
    .matches = d,
    .sparse = d,
    .fill = fill,
    .lazy_fill = fill,
    .probe = kMaskWordProbeCost,
    .block_probe = kMaskBlockProbeCost,
    .hit = 0.0,
    .leaves = 1,
    .exact = false,
    .nested = false,
    .mask = true,
  };
}

}  // namespace

ClauseCost MaskClauseCost(const SegmentView& segment,
                          doc_id_t docs_count) noexcept {
  const auto* mask = segment.Deleted();
  double fill = 0;
  double spans = 0;
  bool words = false;
  uint64_t masked = 0;
  if (mask != nullptr && !mask->Empty()) {
    masked = mask->Count();
    const auto runs = static_cast<double>(mask->RunsBound());
    spans += runs;
    const auto chunk_words =
      static_cast<double>(DocumentMask::kChunkDocs / kWindowBits);
    const auto chunks = static_cast<double>(mask->ContainerCount());
    switch (docs_mask::Plural(mask->Kind())) {
      case MaskKind::Bitsets:
        words = true;
        [[fallthrough]];
      case MaskKind::Mixed:
        fill += chunks * chunk_words * kFoldWordCost;
        break;
      case MaskKind::Arrays:
        fill += static_cast<double>(masked) * kMaskScatterCost;
        break;
      case MaskKind::Runs:
        fill += runs * kMaskRunCost;
        break;
      default:
        SDB_UNREACHABLE();
    }
  }
  return {
    .docs = masked,
    .matches = static_cast<double>(masked),
    .sparse = spans,
    .fill = fill,
    .lazy_fill = fill,
    .probe = words ? kMaskWordProbeCost : kMaskCursorProbeCost,
    .block_probe = kMaskBlockProbeCost,
    .hit = 0.0,
    .leaves = 1,
    .exact = false,
    .nested = false,
    .mask = true,
  };
}

ClauseCost ChildClauseCost(const QueryBuilder& child,
                           doc_id_t docs_count) noexcept {
  const uint64_t docs = child.EstimateMax();
  const auto d = static_cast<double>(docs);
  const uint64_t leaves = std::max<uint32_t>(child.Leaves(), 1);
  const auto l = static_cast<double>(leaves);
  switch (child.Kind()) {
    case QueryKind::Term:
    case QueryKind::All:
      return TermClauseCost(docs, docs_count);
    case QueryKind::Terms:
      return {.docs = docs,
              .matches = d,
              .sparse = d,
              .fill = PostingBuildCost(docs, docs_count, kBuildCost),
              .lazy_fill = kLazyFillCost * d,
              .probe = kSparseProbeCost + kMultiProbeCost * l,
              .block_probe = kMultiProbeCost * l,
              .hit = kHitCost,
              .leaves = leaves,
              .exact = true,
              .nested = false};
    case QueryKind::CollectedTerms:
      return BitsetClauseCost(docs, docs_count);
    case QueryKind::DocsMask:
      return MaskClauseCost(child.Segment(), docs_count);
    case QueryKind::Phrase: {
      const auto matches = static_cast<double>(child.EstimateMatches());
      const auto fill =
        kPositionalMatchCost * matches + kPositionalLeastCost * d;
      return {.docs = docs,
              .matches = matches,
              .sparse = matches / static_cast<double>(kPhraseMatchShare),
              .fill = fill,
              .lazy_fill = fill,
              .probe = kSparseProbeCost + kErasedProbeCost * l,
              .block_probe = kBlockPhraseProbeCost,
              .hit = kPositionalMatchCost,
              .leaves = leaves,
              .exact = false,
              .nested = false};
    }
    default: {
      const auto postings =
        kBooleanFillWeight * static_cast<double>(child.Postings());
      return {.docs = docs,
              .matches = d,
              .sparse = d,
              .fill = postings,
              .lazy_fill = postings,
              .probe = kSparseProbeCost + kErasedProbeCost * l,
              .block_probe = kBlockChildProbeCost,
              .hit = kBooleanHitCost * std::max(l - 1.0, 1.0),
              .leaves = leaves,
              .exact = false,
              .nested = true};
    }
  }
}

uint64_t FoldConjunctionCost(
  std::span<const std::vector<PostingClause>> clauses, size_t lead, size_t seed,
  doc_id_t docs_count) noexcept {
  const auto words = SegmentWords(docs_count);
  uint64_t cost = words;
  for (size_t i = 0; i != clauses.size(); ++i) {
    const std::span<const PostingClause> clause{clauses[i]};
    if (i != lead) {
      cost += FoldReadClause(clause, docs_count, words);
    }
    if (i != seed) {
      cost += AppliedInPlace(clause, docs_count) ? words : 2 * words;
    }
  }
  return cost;
}

uint64_t WalkConjunctionCost(
  std::span<const std::vector<PostingClause>> clauses, size_t lead,
  uint64_t candidates) noexcept {
  uint64_t terms = 0;
  for (size_t i = 0; i != clauses.size(); ++i) {
    if (i != lead) {
      terms += clauses[i].size();
    }
  }
  return candidates * terms;
}

bool TakeTermsFold(const BitsetBuckets& buckets, const duckdb::InputFile* doc,
                   doc_id_t docs_count) noexcept {
  SDB_ASSERT(!buckets.NeedsSet());
  const std::span clauses{buckets.must};
  const auto docs_of = [&](size_t i) -> uint64_t {
    return CookieOf(clauses[i].front()).docs_count;
  };
  return TakeFold(FoldBeatsWindow(clauses.size(), docs_of, docs_count),
                  clauses.size() + buckets.must_not.size(), doc, docs_count);
}

bool TakeConjunctionFold(const BitsetBuckets& buckets,
                         const duckdb::InputFile* doc, doc_id_t docs_count,
                         uint64_t candidates) noexcept {
  const std::span clauses{buckets.must};
  SDB_ASSERT(clauses.size() > 1);
  if (!buckets.NeedsSet()) {
    return TakeTermsFold(buckets, doc, docs_count);
  }
  const auto cost =
    FoldConjunctionCost(clauses, 0, buckets.Seed(docs_count), docs_count);
  size_t terms = 0;
  for (const auto& clause : clauses) {
    terms += clause.size();
  }
  return TakeFold(WalkConjunctionCost(clauses, 0, candidates) >= cost, terms,
                  doc, docs_count);
}

}  // namespace irs::detail
