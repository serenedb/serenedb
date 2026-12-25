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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/make_query.hpp"
#include "iresearch/search/detail/with_mask.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/search/top/family.hpp"
#include "iresearch/search/top/make.hpp"
#include "iresearch/search/top/seeded.hpp"

namespace irs::top {
namespace {

inline constexpr doc_id_t kRareLedMaxDocs = doc_id_t{1} << 17;
inline constexpr doc_id_t kRareLedRatio = 16;
inline constexpr size_t kRareLedMaxTerms = 17;
inline constexpr uint32_t kBestBlocksMinK = 64;
inline constexpr uint32_t kBestBlocksDepth = 4;
inline constexpr uint32_t kBestBlocksSpan = 128;
inline constexpr uint32_t kBestBlocksMostBlocks = 4096;
inline constexpr uint64_t kSparedPostings = 8;

Root::ptr MakePruned(const BooleanQuery& query, const Context& ctx);

std::vector<irs::detail::PostingClause> OthersOf(
  std::span<const irs::detail::PostingClause> should, size_t rare) {
  std::vector<irs::detail::PostingClause> others;
  others.reserve(should.size() - 1);
  for (size_t i = 0; i != should.size(); ++i) {
    if (i != rare) {
      others.push_back(should[i]);
    }
  }
  return others;
}

SeedRest MakeSeedRest(const BooleanQuery& query, const Context& ctx,
                      size_t rare) {
  const std::span should = query.Terms(Occur::Should);
  const auto others = OthersOf(should, rare);
  const auto& segment = query.Segment();
  const std::span excludes{&should[rare], 1};
  auto rest = others.size() == 1
                ? MakePrunedPosting(others.front(), excludes, {}, segment, ctx)
                : irs::detail::ResolveExcludePins(
                    std::span<const QueryBuilder::ptr>{}, segment,
                    [&]<typename P> -> Root::ptr {
                      return PrunedDisjunctionMaker<true, irs::detail::PostingClause,
                                                    P>::Make(others, {},
                                                             query.Uniformity(
                                                               Occur::Should),
                                                             nullptr, nullptr, kNoBoost,
                                                             excludes, {}, segment, ctx,
                                                             ScoreMergeType::Sum);
                    });
  if (rest) {
    return {.root = std::move(rest)};
  }
  return {.root = MakePruned(query, ctx), .covers_exact = true};
}

Root::ptr SeedByBestBlocks(const BooleanQuery& query, const Context& ctx) {
  if (ctx.k < kBestBlocksMinK) {
    return {};
  }
  auto root = MakePruned(query, ctx);
  if (!root) {
    return {};
  }
  const auto need =
    kBestBlocksDepth * ((ctx.k + kBestBlocksSpan - 1) / kBestBlocksSpan + 1);
  return std::make_unique<ThresholdSeeded>(std::move(root), [&query, ctx,
                                                             need] {
    constexpr auto kNone = std::numeric_limits<score_t>::lowest();
    const auto& segment = query.Segment();
    const std::span should = query.Terms(Occur::Should);
    struct Term {
      score_t max;
      uint64_t docs;
      size_t at;
    };
    std::vector<Term> terms;
    terms.reserve(should.size());
    uint64_t kept = 0;
    for (size_t i = 0; i != should.size(); ++i) {
      const uint64_t docs = irs::detail::CookieOf(should[i]).docs_count;
      terms.push_back({MaxScoreOf(should[i], segment, ctx), docs, i});
      kept += docs;
    }
    absl::c_sort(terms, [](const Term& lhs, const Term& rhs) noexcept {
      return lhs.max < rhs.max;
    });
    double bar = 0;
    uint64_t spared = 0;
    for (size_t i = 0; i + 1 != terms.size(); ++i) {
      bar += terms[i].max;
      spared += terms[i].docs;
      kept -= terms[i].docs;
      if (i + 2 == terms.size() || spared >= kSparedPostings * kept) {
        break;
      }
    }
    for (auto it = terms.rbegin(); it != terms.rend() && it->max > bar; ++it) {
      if (SeedsFromBestBlocks(should[it->at], ctx, kBestBlocksMostBlocks)) {
        const auto kth = KthOfBestBlocks(should[it->at], segment, ctx, need,
                                         static_cast<score_t>(bar));
        return kth > bar ? kth : kNone;
      }
    }
    return kNone;
  });
}

Root::ptr SeedUnion(const BooleanQuery& query, const Context& ctx) {
  const std::span should = query.Terms(Occur::Should);
  if (!ctx.seeding || !PruneByBounds(ctx) || ctx.k == 0 ||
      query.MergeType() != ScoreMergeType::Sum ||
      query.Absorbed(ctx.fetcher) != 0 || should.size() < 2 ||
      should.size() > kRareLedMaxTerms || query.MinShouldMatch() > 1 ||
      query.Uniformity(Occur::Should) != irs::detail::Terms::Bounded ||
      !query.Terms(Occur::Must).empty() ||
      !query.Queries(Occur::Must).empty() ||
      !query.Queries(Occur::Should).empty() ||
      !query.Terms(Occur::MustNot).empty() ||
      !query.Queries(Occur::MustNot).empty()) {
    return {};
  }
  const auto docs = [&](size_t i) {
    return irs::detail::CookieOf(should[i]).docs_count;
  };
  size_t rare = 0;
  for (size_t i = 1; i != should.size(); ++i) {
    if (docs(i) < docs(rare)) {
      rare = i;
    }
  }
  bool much_rarer = true;
  for (size_t i = 0; i != should.size(); ++i) {
    much_rarer &= i == rare || docs(i) / kRareLedRatio >= docs(rare);
  }
  if (!much_rarer || docs(rare) > kRareLedMaxDocs || docs(rare) < ctx.k) {
    return SeedByBestBlocks(query, ctx);
  }
  auto exact = MakePrunedReqOpt(should[rare], OthersOf(should, rare),
                                query.Segment(), ctx, ScoreMergeType::Sum);
  if (!exact) {
    return SeedByBestBlocks(query, ctx);
  }
  return std::make_unique<Seeded>(ctx.k, std::move(exact), [&query, ctx, rare] {
    return MakeSeedRest(query, ctx, rare);
  });
}

Root::ptr PinnedConjunction(const BooleanQuery& query, const Context& ctx) {
  const std::span exclude_filters = query.Queries(Occur::MustNot);
  return irs::detail::ResolveExcludePins(
    exclude_filters, query.Segment(), [&]<typename P> -> Root::ptr {
      return PrunedConjunctionMaker<P>::Make(
        query.Terms(Occur::Must), query.Queries(Occur::Must),
        query.Uniformity(Occur::Must), query.Terms(Occur::MustNot),
        exclude_filters, query.Segment(), ctx, query.MergeType());
    });
}

Root::ptr PinnedDisjunction(const BooleanQuery& query, const Context& ctx) {
  const std::span exclude_filters = query.Queries(Occur::MustNot);
  return irs::detail::ResolveExcludePins(
    exclude_filters, query.Segment(), [&]<typename P> -> Root::ptr {
      return PrunedDisjunctionMaker<true, irs::detail::PostingClause, P>::Make(
        query.Terms(Occur::Should), query.Queries(Occur::Should),
        query.Uniformity(Occur::Should), nullptr, nullptr, kNoBoost,
        query.Terms(Occur::MustNot), exclude_filters, query.Segment(), ctx,
        query.MergeType(), query.MinShouldMatch());
    });
}

Root::ptr MakePruned(const BooleanQuery& query, const Context& ctx) {
  const auto merge = query.MergeType();
  if (!PruneByBounds(ctx) || merge != ScoreMergeType::Sum ||
      query.Absorbed(ctx.fetcher) != 0) {
    return {};
  }
  const auto& segment = query.Segment();
  const std::span must = query.Terms(Occur::Must);
  const std::span must_filters = query.Queries(Occur::Must);
  const std::span should = query.Terms(Occur::Should);
  const std::span should_filters = query.Queries(Occur::Should);
  const std::span excludes = query.Terms(Occur::MustNot);
  const std::span exclude_filters = query.Queries(Occur::MustNot);
  const auto min_match = query.MinShouldMatch();
  const bool optional = !should.empty() || !should_filters.empty();
  if (must.empty() && must_filters.empty()) {
    if (!optional || min_match == 0) {
      return {};
    }
    if ((!excludes.empty() || !exclude_filters.empty()) &&
        should.size() + should_filters.size() == 1) {
      return {};
    }
    return PinnedDisjunction(query, ctx);
  }
  if (!optional) {
    if (must.size() == 1 && must_filters.empty() &&
        (!excludes.empty() || !exclude_filters.empty())) {
      return MakePrunedPosting(must.front(), excludes, exclude_filters, segment,
                               ctx);
    }
    return PinnedConjunction(query, ctx);
  }
  if (excludes.empty() && exclude_filters.empty() && min_match == 0 &&
      must.size() == 1 && must_filters.empty() && should_filters.empty() &&
      query.Uniformity(Occur::Must) == irs::detail::Terms::Bounded &&
      query.Uniformity(Occur::Should) == irs::detail::Terms::Bounded) {
    return MakePrunedReqOpt(must.front(), should, segment, ctx, merge);
  }
  return {};
}

Root::ptr MakeDenseConjunction(const BooleanQuery& query, const Context& ctx) {
  const auto merge = query.MergeType();
  const auto& segment = query.Segment();
  const std::span must = query.Terms(Occur::Must);
  const std::span must_filters = query.Queries(Occur::Must);
  if (PruneByBounds(ctx) || merge != ScoreMergeType::Sum ||
      query.Absorbed(ctx.fetcher) != 0 || !must_filters.empty() ||
      !query.Terms(Occur::Should).empty() ||
      !query.Queries(Occur::Should).empty() ||
      !irs::detail::DenseConjunction(must,
                                     static_cast<doc_id_t>(segment.Docs()))) {
    return {};
  }
  return PinnedConjunction(query, ctx);
}

}  // namespace

Root::ptr Family::Make(const BooleanQuery& query, const Context& ctx) {
  if (auto seeded = SeedUnion(query, ctx)) {
    return seeded;
  }
  if (auto pruned = MakePruned(query, ctx)) {
    return pruned;
  }
  if (auto dense = MakeDenseConjunction(query, ctx)) {
    return dense;
  }
  return irs::detail::MakeQuery<Family>(query, ctx);
}

}  // namespace irs::top
