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

inline constexpr double kNestedMatchesPerHit = 30.0;
inline constexpr uint64_t kNestedOthersOverLead = 8;
inline constexpr uint64_t kConstantLeadDensity = 16;
inline bool BoundedPosting(const irs::detail::PostingClause& posting) noexcept {
  return irs::detail::ScoresOf(posting, nullptr) &&
         irs::detail::BoundsOf(*posting.state.reader);
}

inline bool BoundedDisjunction(const QueryBuilder& child,
                               NestedClause& out) noexcept {
  if (child.Kind() != QueryKind::Boolean) {
    return false;
  }
  const auto& nested = irs::utils::downCast<BooleanQuery>(child);
  const auto& should = nested.Bucket(Occur::Should);
  if (nested.MergeType() != ScoreMergeType::Sum ||
      nested.MinShouldMatch() != 1 || !nested.Bucket(Occur::Must).empty() ||
      !nested.Bucket(Occur::MustNot).empty() || !should.filters.empty() ||
      !should.all_docs.empty() ||
      nested.Uniformity(Occur::Should) != irs::detail::Terms::Bounded) {
    return false;
  }
  const std::span<const irs::detail::PostingClause> terms{should.postings};
  if (terms.size() < 2) {
    return false;
  }
  out = {.terms = terms, .docs = nested.EstimateMax()};
  return true;
}

inline bool ConstantTerms(const QueryBuilder& child, const SegmentView& segment,
                   const Context& ctx, NestedClause& out) {
  if (child.Kind() != QueryKind::Terms) {
    return false;
  }
  const auto& query = irs::utils::downCast<MultiTermQuery>(child);
  const auto& state = query.State();
  const auto* const field = state.Reader();
  const auto* const scorer = query.Stats(ScoredOf(ctx)).scorer;
  const auto merge = query.MergeType();
  if (merge == ScoreMergeType::Noop || field == nullptr || scorer == nullptr ||
      irs::detail::UniformityOf(*field, scorer) !=
        irs::detail::Terms::Constant) {
    return false;
  }
  const auto boost = query.Boost();
  score_t bound = 0;
  for (const auto& entry : state.Terms()) {
    if (entry.stats == nullptr) {
      return false;
    }
    const auto score = irs::detail::ConstantTermOf(
      segment, *field,
      irs::detail::ScoreArgs{.scorer = scorer,
                             .stats = entry.stats,
                             .fetcher = &ctx.fetcher,
                             .boost = entry.boost * boost});
    bound =
      merge == ScoreMergeType::Max ? std::max(bound, score) : bound + score;
  }
  out = {.docs = query.EstimateMax(), .constant = &child, .bound = bound};
  return true;
}

inline bool PhraseOf(const QueryBuilder& child, NestedClause& out) noexcept {
  if (child.Kind() != QueryKind::Phrase) {
    return false;
  }
  out = {.docs = child.EstimateMax(), .phrase = &child};
  return true;
}

  std::span<const irs::detail::PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters,
  std::span<const irs::detail::PostingClause> excludes,
  std::span<const QueryBuilder::ptr> exclude_filters,
  const SegmentView& segment, const Context& ctx, ScoreMergeType merge) {
  SDB_ASSERT(!filters.empty());
  if (merge != ScoreMergeType::Sum || terms.size() + filters.size() < 2) {
    return {};
  }
  std::vector<NestedClause> clauses;
  clauses.reserve(terms.size() + filters.size());
  if (!irs::detail::VisitOrderedOf(
        terms, filters, true, 0, std::numeric_limits<size_t>::max(),
        [&](const irs::detail::PostingClause& term) {
          if (!BoundedPosting(term)) {
            return false;
          }
          clauses.push_back({.terms = std::span{&term, 1},
                             .docs = term.state.cookie.docs_count});
          return true;
        },
        [&](const QueryBuilder& child) {
          auto& clause = clauses.emplace_back();
          return BoundedDisjunction(child, clause) ||
                 ConstantTerms(child, segment, ctx, clause) ||
                 PhraseOf(child, clause);
        })) {
    return {};
  }
  const auto lead = std::find_if(
    clauses.begin(), clauses.end(), [](const NestedClause& clause) {
      return clause.constant == nullptr && clause.phrase == nullptr;
    });
  if (lead == clauses.end() ||
      std::any_of(clauses.begin(), lead, [](const NestedClause& clause) {
        return clause.phrase != nullptr;
      })) {
    return {};
  }
  std::rotate(clauses.begin(), lead, lead + 1);
  std::stable_partition(
    clauses.begin() + 1, clauses.end(),
    [](const NestedClause& clause) { return clause.phrase == nullptr; });
  const auto docs = static_cast<double>(segment.Docs());
  double share = 1.0;
  uint64_t others = 0;
  bool constants = false;
  bool phrases = false;
  for (size_t i = 1; i != clauses.size(); ++i) {
    share *= static_cast<double>(clauses[i].docs) / docs;
    others += clauses[i].docs;
    constants = constants || clauses[i].constant != nullptr;
    phrases = phrases || clauses[i].phrase != nullptr;
  }
  if (clauses.size() != 2 &&
      others < kNestedOthersOverLead * clauses.front().docs) {
    return {};
  }
  if (constants &&
      clauses.front().docs * kConstantLeadDensity < segment.Docs()) {
    return {};
  }
  const double matches =
    static_cast<double>(clauses.front().docs) * std::sqrt(share);
  if (matches < static_cast<double>(ctx.k) * kNestedMatchesPerHit) {
    return {};
  }
  std::vector<fill::Node::ptr> fills(clauses.size());
  std::vector<PrunedClause::ptr> phrase_clauses(clauses.size());
  for (size_t i = 1; i != clauses.size(); ++i) {
    if (clauses[i].phrase != nullptr) {
                          std::span<const QueryBuilder::ptr> exclude_filters,
                          const SegmentView& segment, const Context& ctx, ScoreMergeType merge,
                          uint32_t min_match) {
  SDB_ASSERT(terms.size() + filters.size() > 1);
  SDB_ASSERT(min_match != 0);
  SDB_ASSERT(kExcludes || (excludes.empty() && exclude_filters.empty()));
  if (merge != ScoreMergeType::Sum ||
      uniformity != irs::detail::Terms::Bounded || min_match != 1) {
    return {};
  }
  for (size_t i = 0; i != terms.size(); ++i) {
    if (!irs::detail::ScoresOf(terms[i], scorer)) {
    return {};
    }
  }
  SDB_IF_FAILURE("irs::PruningIterator") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  if (!filters.empty()) {
  std::vector<UnionMember::ptr> members;
  std::vector<uint32_t> costs;
    members.reserve(terms.size() + filters.size());
    costs.reserve(terms.size() + filters.size());
    uint64_t postings = 0;
    for (size_t i = 0; i != terms.size(); ++i) {
      const auto posting =
        irs::detail::ClauseOf(terms[i], field, scorer, boost);
      const auto& own = *posting.state.reader;
      const auto* const doc = irs::detail::DocOf(own);
      members.push_back(Resolve<P>(
        irs::detail::DocOf(own), [&]<typename Input> -> UnionMember::ptr {
          return std::make_unique<TermUnionMember<Input>>(
            posting.state.cookie, doc, irs::detail::LayoutOf(own), segment, own,
            posting.Args(&ctx.fetcher));
        }));
      costs.push_back(posting.state.cookie.docs_count);
      postings += costs.back();
    }
    for (const auto& filter : filters) {
      auto member = MakeUnionMember(*filter, ctx);
      if (!member) {
        return {};
      }
      members.push_back(std::move(member));
      costs.push_back(filter->EstimateMax());
      postings += costs.back();
    }
