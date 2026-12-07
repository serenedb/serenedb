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

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <limits>
#include <span>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/bitset_of.hpp"
#include "iresearch/search/detail/boolean_bitset.hpp"
#include "iresearch/search/detail/boolean_groups.hpp"
#include "iresearch/search/detail/collect.hpp"
#include "iresearch/search/detail/conjunction.hpp"
#include "iresearch/search/detail/exclusion_of.hpp"
#include "iresearch/search/detail/plan.hpp"
#include "iresearch/search/detail/posting_count.hpp"
#include "iresearch/search/detail/posting_fill.hpp"
#include "iresearch/search/detail/window.hpp"
#include "iresearch/search/detail/window_set.hpp"
#include "iresearch/search/detail/with_mask.hpp"
#include "iresearch/search/fill/all_docs.hpp"
#include "iresearch/search/fill/impl.hpp"
#include "iresearch/search/fill/leaves.hpp"
#include "iresearch/search/fill/set_leaves.hpp"
#include "iresearch/search/lead/disjoint_disjunction.hpp"
#include "iresearch/search/lead/make.hpp"
#include "iresearch/search/lead/posting_docs.hpp"
#include "iresearch/search/probe/plan.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/owned.hpp"

namespace irs::detail::builder {

template<typename Family>
using Result = typename Family::Result;

template<typename Family, typename Ctx>
ScoreRecipe RecipeOf(const SegmentView& segment, const Ctx& ctx) noexcept {
  return {.memory = &Family::MemoryOf(ctx),
          .segment = &segment,
          .fetcher = Family::Scoring(ctx).fetcher};
}

template<typename Family, typename Scoring>
consteval bool LazyGroups() {
  if constexpr (kScores<Scoring>) {
    return Family::kLazyGroups;
  } else {
    return false;
  }
}

template<typename Family, typename P = NoPins, typename Ctx>
Result<Family> MakeBitset(const BooleanGroups& groups,
                          const SegmentView& segment, const Ctx& ctx) {
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  return MakeBooleanBitset<Result<Family>, P>(
    Family::MemoryOf(ctx), groups, segment, Family::BitsetTable(ctx),
    Family::BitsetSpan(ctx, docs_count));
}

template<typename Family, typename Excludes, typename P = NoPins,
         typename ExcludesArgs, typename Ctx>
Result<Family> MakeWindowOfTerms(std::span<const PostingClause> terms,
                                 const duckdb::InputFile* doc, bool batches,
                                 ExcludesArgs&& excludes, const Ctx& ctx) {
  SDB_ASSERT(terms.size() >= 2);
  return Resolve<P>(doc, [&]<typename Input> -> Result<Family> {
    using Leaf = PostingFill<Input>;
    using Others = fill::AndLeaves<Leaf>;
    const auto& own = FieldOf(terms.front(), nullptr);
    const auto& front = CookieOf(terms.front());
    return Family::template MakeWindow<Leaf, Others, utils::Empty, Excludes>(
      ctx, ScoreMergeType::Noop, utils::Empty{},
      std::forward_as_tuple(front, doc, LayoutOf(own),
                            front.docs_count != 1 && BoundsOf(own),
                            front.docs_count != 1 && FreqOf(own), batches),
      std::forward_as_tuple(
        Family::MemoryOf(ctx), terms.size() - 1,
        [&](Leaf& leaf, size_t i) {
          const auto& other = FieldOf(terms[i + 1], nullptr);
          const auto& meta = CookieOf(terms[i + 1]);
          leaf.Prepare(meta, doc, LayoutOf(other),
                       meta.docs_count != 1 && BoundsOf(other),
                       meta.docs_count != 1 && FreqOf(other));
        }),
      std::forward_as_tuple(), std::forward<ExcludesArgs>(excludes));
  });
}

template<typename Family, typename P = NoPins, typename Term, typename Ctx>
Result<Family> MakeWindowDisjunctionOfTerms(std::span<const Term> terms,
                                            const TermReader* field,
                                            const duckdb::InputFile* doc,
                                            const Ctx& ctx) {
  SDB_ASSERT(terms.size() > 1);
  return Resolve<P>(doc, [&]<typename Input> -> Result<Family> {
    using Leaf = PostingFill<Input>;
    using Optional = OrGroup<fill::SetLeaves<Leaf>>;
    return Family::template MakeWindow<utils::Empty, utils::Empty, Optional,
                                       utils::Empty>(
      ctx, ScoreMergeType::Noop, utils::Empty{}, std::forward_as_tuple(),
      std::forward_as_tuple(),
      std::forward_as_tuple(Family::MemoryOf(ctx), terms.size(),
                            [&](Leaf& leaf, size_t i) {
                              const auto& own = FieldOf(terms[i], field);
                              const auto& meta = CookieOf(terms[i]);
                              SDB_ASSERT(meta.docs_count != 0);
                              leaf.Prepare(
                                meta, doc, LayoutOf(own),
                                meta.docs_count != 1 && BoundsOf(own),
                                meta.docs_count != 1 && FreqOf(own));
                            }),
      std::forward_as_tuple());
  });
}

inline bool DisjointDisjunctionIsCheaper(size_t terms, uint64_t docs,
                                         doc_id_t docs_count) noexcept {
  const uint64_t windows = docs_count / kWindowDocs + 1;
  return docs * std::bit_width(terms) <=
         std::min(SegmentWords(docs_count), terms * windows);
}

template<typename Family, typename P = NoPins, typename Term, typename Ctx>
Result<Family> MakeDisjointDisjunctionOfTerms(std::span<const Term> terms,
                                              const TermReader* field,
                                              const duckdb::InputFile* doc,
                                              doc_id_t docs_count,
                                              const Ctx& ctx) {
  if (!DisjointDisjunctionIsCheaper(terms.size(), SumDocs(terms), docs_count)) {
    return {};
  }
  return Resolve<P>(doc, [&]<typename Input> -> Result<Family> {
    using Leaf = PostingLead<Input>;
    return Family::template Docs<lead::DisjointDisjunction<Leaf>>(
      ctx, Family::MemoryOf(ctx), terms.size(), [&](Leaf& leaf, size_t i) {
        const auto& own = FieldOf(terms[i], field);
        const auto& meta = CookieOf(terms[i]);
        SDB_ASSERT(meta.docs_count != 0);
        leaf.Prepare(meta, doc, LayoutOf(own),
                     meta.docs_count != 1 && BoundsOf(own));
      });
  });
}

template<typename Family, typename P = NoPins, typename Term, typename Ctx>
Result<Family> MakeDisjunctionOfTerms(std::span<const Term> terms,
                                      const TermReader* field,
                                      const duckdb::InputFile* doc,
                                      doc_id_t docs_count, const Ctx& ctx) {
  SDB_ASSERT(terms.size() > 1);
  if (auto merged = MakeDisjointDisjunctionOfTerms<Family, P>(
        terms, field, doc, docs_count, ctx)) {
    return merged;
  }
  if (Family::BitsetSpan(ctx, docs_count) >= docs_count) {
    if (auto folded = MakeBitsetOf<Result<Family>, P>(
          Family::MemoryOf(ctx), terms, field, doc, docs_count,
          Family::BitsetTable(ctx))) {
      return folded;
    }
  }
  return MakeWindowDisjunctionOfTerms<Family, P>(terms, field, doc, ctx);
}

template<typename Family, typename Ctx>
Result<Family> MakeWindowOfNodes(std::span<const PostingClause> terms,
                                 std::span<const QueryBuilder* const> filters,
                                 const SegmentView& segment, const Ctx& ctx) {
  auto& memory = Family::MemoryOf(ctx);
  auto local = ArenaAllocator{memory.Account()};
  ArenaVector<FillNode*> nodes{local};
  absl::Cleanup drop = [&] noexcept { DestroyEach(nodes); };
  const auto take = [&](FillNode::ptr node) {
    if (!node) {
      return false;
    }
    PushOwned(nodes, std::move(node));
    return true;
  };
  if (!VisitOrderedOf(
        terms, filters, true, 0, std::numeric_limits<size_t>::max(),
        [&](const PostingClause& term) {
          return take(FillOf(memory, term, nullptr, segment));
        },
        [&](const QueryBuilder& child) {
          return take(child.PlanFill({.memory = memory}, ScoreMergeType::Noop));
        })) {
    return {};
  }
  using Others = fill::AndLeaves<fill::Erased>;
  return Family::template MakeWindow<fill::Erased, Others, utils::Empty,
                                     utils::Empty>(
    ctx, ScoreMergeType::Noop, utils::Empty{},
    std::forward_as_tuple(FillNode::ptr{std::exchange(nodes.front(), nullptr)}),
    std::forward_as_tuple(memory, nodes.size() - 1,
                          [&](fill::Erased& leaf, size_t i) {
                            leaf = fill::Erased{FillNode::ptr{
                              std::exchange(nodes[i + 1], nullptr)}};
                          }),
    std::forward_as_tuple(), std::forward_as_tuple());
}

template<typename Family, typename Scoring, typename Ctx>
FillNode::ptr PlanFillOf(const QueryBuilder& child, const Ctx& ctx,
                         const Scoring& scoring) {
  if constexpr (kScores<Scoring>) {
    return child.PlanFill(Family::Scoring(ctx), scoring.merge);
  } else {
    return child.PlanFill({.memory = Family::MemoryOf(ctx)},
                          ScoreMergeType::Noop);
  }
}

template<typename Family, typename Ctx>
TermScoring ScoringOf(const SegmentView& segment, const Ctx& ctx,
                      ScoreMergeType merge, Terms uniformity = Terms::Mixed) {
  return {.scorer = nullptr,
          .boost = kNoBoost,
          .uniformity = uniformity,
          .recipe = RecipeOf<Family>(segment, ctx),
          .merge = merge};
}

template<typename Family, typename P = NoPins, typename Term, typename Scoring,
         typename Ctx>
Result<Family> MakeWindowDisjunction(std::span<const Term> terms,
                                     const TermReader* field,
                                     const duckdb::InputFile* doc,
                                     ArenaVector<FillNode*>& rest,
                                     const Scoring& scoring, const Ctx& ctx,
                                     score_t absorbed) {
  return BuildWindowSet<Result<Family>, P>(
    Family::MemoryOf(ctx), terms, field, doc, rest, scoring,
    [&]<typename Set>(auto&&... args) -> Result<Family> {
      return Family::template MakeWindow<utils::Empty, utils::Empty,
                                         OrGroup<Set>, utils::Empty>(
        ctx, scoring.merge, ScoreOf(scoring, absorbed), std::forward_as_tuple(),
        std::forward_as_tuple(),
        std::forward_as_tuple(std::forward<decltype(args)>(args)...),
        std::forward_as_tuple());
    });
}

template<typename Family>
inline constexpr bool kScoredLeadWindow =
  requires { requires Family::kScoredLeadWindow; };

inline constexpr uint64_t kScoredScanValues = 2;
inline constexpr uint64_t kWindowPasses = 2;
inline constexpr uint64_t kMaskWordsPerLeadDoc = 2;

template<typename Family, typename P = NoPins, typename Scoring, typename Ctx>
Result<Family> MakeScoredLeadWindow(std::span<const PostingClause> must,
                                    std::span<const PostingClause> should,
                                    const SegmentView& segment,
                                    const Scoring& scoring, const Ctx& ctx,
                                    score_t absorbed) {
  if (must.size() != 1 || should.empty()) {
    return {};
  }
  const auto& lead = must.front();
  if (!ScoresPerDocTerm(lead)) {
    return {};
  }
  const uint64_t lead_docs = CookieOf(lead).docs_count;
  if (lead_docs * kMaskWordsPerLeadDoc * kWindowBits < segment.Docs()) {
    return {};
  }
  const auto* const doc = DocOf(FieldOf(lead, nullptr));
  const uint64_t windows = std::min<uint64_t>(
    lead_docs, (segment.Docs() + kWindowDocs - 1) / kWindowDocs);
  uint64_t scanned = windows * kWindowWords * kWindowPasses;
  uint64_t probed = 0;
  for (const auto& term : should) {
    if (DocOf(FieldOf(term, nullptr)) != doc || !ScoresPerDocTerm(term)) {
      return {};
    }
    const uint64_t docs = CookieOf(term).docs_count;
    scanned += docs * kScoredScanValues;
    probed += std::min(lead_docs, docs) * kProbeSteps + lead_docs;
  }
  if (scanned >= probed) {
    return {};
  }
  return Resolve<P>(doc, [&]<typename Input> -> Result<Family> {
    const auto make = [&]<ScoreMergeType M> -> Result<Family> {
      using Leaf = PostingFillScored<Input, M>;
      const auto clause =
        ClauseOf(lead, nullptr, scoring.scorer, scoring.boost);
      const auto args = scoring.recipe.Args(clause.stats, clause.boost);
      return Family::template MakeWindow<
        Leaf, utils::Empty, OrGroup<fill::SetLeaves<Leaf>>, utils::Empty>(
        ctx, scoring.merge, ScoreOf(scoring, absorbed),
        std::forward_as_tuple(
          clause.state.cookie, doc, BoundsOf(*clause.state.reader),
          *scoring.recipe.segment, *clause.state.reader, args),
        std::forward_as_tuple(),
        std::forward_as_tuple(Family::MemoryOf(ctx), should.size(),
                              [&](Leaf& leaf, size_t i) {
                                PrepareScored(leaf, should[i], nullptr, doc,
                                              scoring);
                              }),
        std::forward_as_tuple());
    };
    return Resolve<P>(scoring.merge, make);
  });
}

template<typename Family>
inline constexpr bool kWindowBatches =
  requires { requires Family::kWindowBatches; };

template<typename Family, typename P = NoPins, typename Ctx>
Result<Family> MakeWindowConjunction(
  std::span<const PostingClause> terms,
  std::span<const QueryBuilder* const> filters, const SegmentView& segment,
  const Ctx& ctx) {
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  if constexpr (Family::kWindowNodes) {
    if (!filters.empty()) {
      if (HeadEstimate(terms, filters) <
          docs_count / kDensityThresholdInverse) {
        return {};
      }
      return MakeWindowOfNodes<Family>(terms, filters, segment, ctx);
    }
  }
  const duckdb::InputFile* doc = nullptr;
  if (!WindowTerms(terms, filters, nullptr, doc)) {
    return {};
  }
  if (kWindowBatches<Family> ? !BatchedConjunction(terms, docs_count)
                             : !DenseConjunction(terms, docs_count)) {
    return {};
  }
  return MakeWindowOfTerms<Family, utils::Empty, P>(
    terms, doc, !DenseConjunction(terms, docs_count), std::forward_as_tuple(),
    ctx);
}

template<typename Result, typename P = NoPins, typename Term, typename Make>
Result BuildNegationWindow(PlanMemory& memory, std::span<const Term> terms,
                           std::span<const QueryBuilder* const> filters,
                           const SegmentView& segment, Make&& make) {
  SDB_ASSERT(!terms.empty() || !filters.empty());
  using Excludes = fill::FilledAndNot<fill::SetLeaves<fill::Erased>>;
  const auto split = SplitMask(filters);
  const auto with_lead = [&]<typename Lead>(auto&& lead) -> Result {
    if (terms.empty() && split.rest.empty()) {
      return make.template operator()<Lead, utils::Empty>(
        std::forward<decltype(lead)>(lead), std::forward_as_tuple());
    }
    auto local = ArenaAllocator{memory.Account()};
    ArenaVector<FillNode*> nodes{local};
    absl::Cleanup drop = [&] noexcept { DestroyEach(nodes); };
    if (!CollectFills(memory, terms, split.rest, nullptr, segment, nodes)) {
      return {};
    }
    return make.template operator()<Lead, Excludes>(
      std::forward<decltype(lead)>(lead),
      std::forward_as_tuple(
        std::piecewise_construct,
        std::forward_as_tuple(
          memory, nodes.size(), [&](fill::Erased& leaf, size_t i) {
            leaf =
              fill::Erased{FillNode::ptr{std::exchange(nodes[i], nullptr)}};
          })));
  };
  return ResolveMask<P, Result>(
    split.masked, segment,
    [&] {
      return with_lead.template operator()<fill::AllDocs>(
        std::forward_as_tuple(segment));
    },
    [&]<DocsMaskType Mask>(Mask docs_mask) -> Result {
      return with_lead.template operator()<fill::LiveDocs<Mask>>(
        std::forward_as_tuple(std::move(docs_mask), LiveEnd(segment)));
    });
}

template<typename Family, typename Ctx>
Result<Family> MakeWindowNegation(
  std::span<const PostingClause> exclude_terms,
  std::span<const QueryBuilder* const> exclude_filters,
  const SegmentView& segment, const Ctx& ctx) {
  return BuildNegationWindow<Result<Family>>(
    Family::MemoryOf(ctx), exclude_terms, exclude_filters, segment,
    [&]<typename Lead, typename Excludes>(auto&& lead,
                                          auto&& excludes) -> Result<Family> {
      return Family::template MakeWindow<Lead, utils::Empty, utils::Empty,
                                         Excludes>(
        ctx, ScoreMergeType::Noop, utils::Empty{},
        std::forward<decltype(lead)>(lead), std::forward_as_tuple(),
        std::forward_as_tuple(), std::forward<decltype(excludes)>(excludes));
    });
}

template<typename Family, typename P, typename Ctx>
Result<Family> MakeWindowExclusion(
  std::span<const PostingClause> terms,
  std::span<const QueryBuilder* const> filters,
  std::span<const PostingClause> exclude_terms,
  std::span<const QueryBuilder* const> exclude_filters,
  const SegmentView& segment, uint64_t candidates, const Ctx& ctx) {
  SDB_ASSERT(!terms.empty() || !filters.empty());
  auto& memory = Family::MemoryOf(ctx);
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  if (terms.size() + filters.size() == 1) {
    if (HeadIsTerm(terms, filters)) {
      const ExcludeCosts<PostingClause> costs{
        exclude_terms, exclude_filters, candidates,
        candidates,    docs_count,      ExcludeUse::PerDoc};
      if (!costs.TakesWindowLead(Family::kWindowLeadDrains,
                                 Family::kSparseLeadCost,
                                 Family::kWindowLeadRefills, candidates)) {
        return {};
      }
      const auto& own = FieldOf(terms.front(), nullptr);
      const auto* const doc = DocOf(own);
      const auto& front = CookieOf(terms.front());
      return Resolve<P>(doc, [&]<typename Input> -> Result<Family> {
        return BuildWindowExcludes<Result<Family>, P>(
          memory, exclude_terms, exclude_filters, nullptr, segment, candidates,
          [&]<typename Excludes>(auto&& excludes) -> Result<Family> {
            return Family::template MakeWindow<PostingFill<Input>, utils::Empty,
                                               utils::Empty, Excludes>(
              ctx, ScoreMergeType::Noop, utils::Empty{},
              std::forward_as_tuple(front, doc, LayoutOf(own),
                                    front.docs_count != 1 && BoundsOf(own),
                                    front.docs_count != 1 && FreqOf(own)),
              std::forward_as_tuple(), std::forward_as_tuple(),
              std::forward<decltype(excludes)>(excludes));
          });
      });
    }
    auto node =
      filters.front()->PlanFill({.memory = memory}, ScoreMergeType::Noop);
    if (!node) {
      return {};
    }
    return BuildWindowExcludes<Result<Family>, P>(
      memory, exclude_terms, exclude_filters, nullptr, segment, candidates,
      [&]<typename Excludes>(auto&& excludes) -> Result<Family> {
        return Family::template MakeWindow<fill::Erased, utils::Empty,
                                           utils::Empty, Excludes>(
          ctx, ScoreMergeType::Noop, utils::Empty{},
          std::forward_as_tuple(std::move(node)), std::forward_as_tuple(),
          std::forward_as_tuple(), std::forward<decltype(excludes)>(excludes));
      });
  }
  const duckdb::InputFile* doc = nullptr;
  if (!WindowTerms(terms, filters, nullptr, doc)) {
    return {};
  }
  if (kWindowBatches<Family> ? !BatchedConjunction(terms, docs_count)
                             : !DenseConjunction(terms, docs_count)) {
    return {};
  }
  return BuildWindowExcludes<Result<Family>, P>(
    memory, exclude_terms, exclude_filters, nullptr, segment, candidates,
    [&]<typename Excludes>(auto&& excludes) -> Result<Family> {
      return MakeWindowOfTerms<Family, Excludes, P>(
        terms, doc, !DenseConjunction(terms, docs_count),
        std::forward<decltype(excludes)>(excludes), ctx);
    });
}

template<typename Family, typename P = NoPins, typename Scoring, typename Ctx>
Result<Family> MakeWindowThreshold(std::span<const PostingClause> terms,
                                   const duckdb::InputFile* doc,
                                   ArenaVector<FillNode*>& rest,
                                   uint32_t min_match, const Scoring& scoring,
                                   const Ctx& ctx, score_t absorbed) {
  auto& memory = Family::MemoryOf(ctx);
  SDB_ASSERT(min_match > 1);
  SDB_ASSERT(terms.size() + rest.size() >= min_match);
  const score_t base = [&] {
    if constexpr (kScores<Scoring>) {
      return Family::Base(absorbed);
    } else {
      return score_t{0};
    }
  }();
  const auto window =
    [&]<template<typename, bool> typename Group, typename Set>(
      auto&&... args) -> Result<Family> {
    return Family::template MakeWindow<
      utils::Empty, utils::Empty, Group<Set, LazyGroups<Family, Scoring>()>,
      utils::Empty>(
      ctx, scoring.merge, ScoreOf(scoring, absorbed), std::forward_as_tuple(),
      std::forward_as_tuple(),
      std::forward_as_tuple(
        memory, std::piecewise_construct,
        std::forward_as_tuple(std::forward<decltype(args)>(args)...), min_match,
        base),
      std::forward_as_tuple());
  };
  if (min_match > kBitplaneMaxMatch && rest.empty() &&
      scoring.uniformity != Terms::Mixed) {
    auto counted = ResolveCountLeaves<Result<Family>, P>(
      doc, scoring, [&]<typename Leaf, typename Plain> -> Result<Family> {
        return BuildWindowTerms<Result<Family>, Leaf, Plain>(
          memory, terms, nullptr, doc, scoring,
          [&]<typename Set>(auto&&... args) -> Result<Family> {
            return window.template operator()<TallyGroup, Set>(
              std::forward<decltype(args)>(args)...);
          });
      });
    if (counted) {
      return counted;
    }
  }
  return BuildWindowSet<Result<Family>, P>(
    memory, terms, nullptr, doc, rest, scoring,
    [&]<typename Set>(auto&&... args) -> Result<Family> {
      return window.template operator()<ThresholdGroup, Set>(
        std::forward<decltype(args)>(args)...);
    });
}

template<typename Family, typename P = NoPins, typename Scoring, typename Make,
         typename Ctx>
Result<Family> BuildSparseConjunction(
  std::span<const PostingClause> terms,
  std::span<const QueryBuilder* const> filters, const SegmentView& segment,
  const Ctx& ctx, const Scoring& scoring, Make&& make) {
  auto& memory = Family::MemoryOf(ctx);
  if constexpr (kScores<Scoring>) {
    const auto& child = Family::Scoring(ctx);
    return BuildConjunction<Result<Family>, P>(
      memory, terms, filters, nullptr, segment, scoring,
      probe::ScoredClauseOf(segment, child, scoring.recipe),
      [&](const QueryBuilder& filter) -> LeadNode::ptr {
        return filter.PlanLead(child);
      },
      std::forward<Make>(make));
  } else {
    return BuildConjunction<Result<Family>, P>(
      memory, terms, filters, nullptr, segment, scoring,
      ProbeClauseOf(memory, segment), PlanLeadDocs(memory),
      std::forward<Make>(make));
  }
}

template<typename Family, typename P = NoPins, typename Scoring, typename Score,
         typename Ctx>
Result<Family> MakeSparseConjunction(
  std::span<const PostingClause> terms,
  std::span<const QueryBuilder* const> filters, const SegmentView& segment,
  const Ctx& ctx, const Scoring& scoring, Score score) {
  return BuildSparseConjunction<Family, P>(
    terms, filters, segment, ctx, scoring,
    [&]<typename Head, typename Tail>(auto&& head,
                                      auto&& tail) -> Result<Family> {
      return Family::template MakeSparse<Head, Tail, utils::Empty,
                                         utils::Empty>(
        ctx, scoring.merge, score, std::forward<decltype(head)>(head),
        std::forward<decltype(tail)>(tail), std::forward_as_tuple(),
        std::forward_as_tuple());
    });
}

template<typename Family, typename P = NoPins, typename Score, typename Ctx>
Result<Family> MakeSparseExclusionOf(
  LeadNode::ptr include, std::span<const PostingClause> exclude_terms,
  std::span<const QueryBuilder* const> exclude_filters,
  const SegmentView& segment, uint64_t candidates, const Ctx& ctx,
  ScoreMergeType merge, Score score) {
  SDB_ASSERT(include);
  return BuildExcludeSide<Result<Family>, P>(
    Family::MemoryOf(ctx), exclude_terms, exclude_filters, nullptr, segment,
    candidates, [&]<typename Exclude>(auto&& exclude) -> Result<Family> {
      return Family::template MakeSparse<lead::Erased, utils::Empty,
                                         utils::Empty, Exclude>(
        ctx, merge, score, std::forward_as_tuple(std::move(include)),
        std::forward_as_tuple(), std::forward_as_tuple(),
        std::forward<decltype(exclude)>(exclude));
    });
}

template<typename Family, typename Ctx>
Result<Family> MakeSparseNegation(
  std::span<const PostingClause> exclude_terms,
  std::span<const QueryBuilder* const> exclude_filters,
  const SegmentView& segment, uint64_t candidates, const Ctx& ctx) {
  if (OnlyMask(exclude_terms, exclude_filters)) {
    return MakeWindowNegation<Family>(exclude_terms, exclude_filters, segment,
                                      ctx);
  }
  auto& memory = Family::MemoryOf(ctx);
  const auto split = SplitMask(exclude_filters);
  if (!split.masked) {
    auto driven = lead::MakeAllDocs(memory, segment);
    if (!driven) {
      return {};
    }
    return MakeSparseExclusionOf<Family>(
      std::move(driven), exclude_terms, exclude_filters, segment, candidates,
      ctx, ScoreMergeType::Noop, utils::Empty{});
  }
  return ResolveDocsMask(
    segment, [&]<DocsMaskType Mask>(Mask docs_mask) -> Result<Family> {
      using Lead = LiveDocs<Mask>;
      return BuildRestExcludes<Result<Family>, void, false>(
        memory, ExcludeUse::PerDoc, exclude_terms, split.rest, exclude_filters,
        nullptr, segment, candidates, candidates, kNoMaskFold,
        [&]<typename Exclude>(auto&& exclude) -> Result<Family> {
          return Family::template MakeSparse<Lead, utils::Empty, utils::Empty,
                                             Exclude>(
            ctx, ScoreMergeType::Noop, utils::Empty{},
            std::forward_as_tuple(std::move(docs_mask), LiveEnd(segment)),
            std::forward_as_tuple(), std::forward_as_tuple(),
            std::forward<decltype(exclude)>(exclude));
        });
    });
}

template<typename Family, typename P, typename Ctx>
Result<Family> MakeSparseExclusion(
  std::span<const PostingClause> terms,
  std::span<const QueryBuilder* const> filters,
  std::span<const PostingClause> exclude_terms,
  std::span<const QueryBuilder* const> exclude_filters,
  const SegmentView& segment, uint64_t candidates, const Ctx& ctx) {
  SDB_ASSERT(!terms.empty() || !filters.empty());
  auto& memory = Family::MemoryOf(ctx);
  if (terms.size() + filters.size() > 1) {
    if (auto folded = MakeConjunctionBitset<LeadNode::ptr, P>(
          memory, terms, filters, nullptr, segment, nullptr)) {
      return MakeSparseExclusionOf<Family, P>(
        std::move(folded), exclude_terms, exclude_filters, segment, candidates,
        ctx, ScoreMergeType::Noop, utils::Empty{});
    }
    return BuildSparseConjunction<Family, P>(
      terms, filters, segment, ctx, NoScoring{},
      [&]<typename Head, typename Tail>(auto&& head,
                                        auto&& tail) -> Result<Family> {
        return BuildExcludeSide<Result<Family>, P>(
          memory, exclude_terms, exclude_filters, nullptr, segment, candidates,
          [&]<typename Exclude>(auto&& exclude) -> Result<Family> {
            return Family::template MakeSparse<Head, Tail, utils::Empty,
                                               Exclude>(
              ctx, ScoreMergeType::Noop, utils::Empty{},
              std::forward<decltype(head)>(head),
              std::forward<decltype(tail)>(tail), std::forward_as_tuple(),
              std::forward<decltype(exclude)>(exclude));
          });
      });
  }
  if (!HeadIsTerm(terms, filters)) {
    auto lead = filters.front()->PlanLead({.memory = memory});
    if (!lead) {
      return {};
    }
    return MakeSparseExclusionOf<Family, P>(
      std::move(lead), exclude_terms, exclude_filters, segment, candidates, ctx,
      ScoreMergeType::Noop, utils::Empty{});
  }
  const auto& own = *terms.front().state.reader;
  const auto& meta = terms.front().state.cookie;
  return Resolve<P>(DocOf(own), [&]<typename Input> -> Result<Family> {
    using Include = PostingLead<Input>;
    return BuildExcludeSideOf<Result<Family>, Input, P>(
      memory, exclude_terms, exclude_filters, nullptr, segment, candidates,
      [&]<typename Exclude>(auto&& exclude) -> Result<Family> {
        return Family::template MakeSparse<Include, utils::Empty, utils::Empty,
                                           Exclude>(
          ctx, ScoreMergeType::Noop, utils::Empty{},
          std::forward_as_tuple(meta, DocOf(own), LayoutOf(own), BoundsOf(own)),
          std::forward_as_tuple(), std::forward_as_tuple(),
          std::forward<decltype(exclude)>(exclude));
      });
  });
}

template<typename Family, typename P = NoPins, typename Term, typename Scoring,
         typename Ctx>
Result<Family> MakeDisjunction(std::span<const Term> terms,
                               std::span<const QueryBuilder* const> filters,
                               const TermReader* field,
                               const SegmentView& segment,
                               const Scoring& scoring, const Ctx& ctx,
                               score_t absorbed) {
  SDB_ASSERT(terms.size() + filters.size() > 1);
  const duckdb::InputFile* doc = nullptr;
  ArenaVector<FillNode*> rest{Family::MemoryOf(ctx)};
  absl::Cleanup drop = [&] noexcept { DestroyEach(rest); };
  if (!CollectDense(terms, filters, field, doc, rest,
                    [&](const QueryBuilder& child) {
                      return PlanFillOf<Family>(child, ctx, scoring);
                    })) {
    return {};
  }
  if constexpr (!kScores<Scoring>) {
    if (filters.empty()) {
      if (auto merged = MakeDisjointDisjunctionOfTerms<Family, P>(
            terms, field, doc, static_cast<doc_id_t>(segment.Docs()), ctx)) {
        return merged;
      }
    }
    if (auto folded = MakeBitset<Family, P>(
          {.should = terms, .should_filters = filters, .should_fills = &rest},
          segment, ctx)) {
      return folded;
    }
  }
  return MakeWindowDisjunction<Family, P>(terms, field, doc, rest, scoring, ctx,
                                          absorbed);
}

template<typename Family, typename P = NoPins, typename Scoring, typename Ctx>
Result<Family> MakeThreshold(std::span<const PostingClause> terms,
                             std::span<const QueryBuilder* const> filters,
                             const SegmentView& segment, uint32_t min_match,
                             const Scoring& scoring, const Ctx& ctx,
                             score_t absorbed) {
  SDB_ASSERT(min_match > 1);
  const duckdb::InputFile* doc = nullptr;
  auto local = ArenaAllocator{Family::MemoryOf(ctx).Account()};
  ArenaVector<FillNode*> rest{local};
  absl::Cleanup drop = [&] noexcept { DestroyEach(rest); };
  if (!CollectDense(terms, filters, nullptr, doc, rest,
                    [&](const QueryBuilder& child) {
                      return PlanFillOf<Family>(child, ctx, scoring);
                    })) {
    return {};
  }
  return MakeWindowThreshold<Family, P>(terms, doc, rest, min_match, scoring,
                                        ctx, absorbed);
}

}  // namespace irs::detail::builder
