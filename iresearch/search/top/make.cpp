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

#include "iresearch/search/top/make.hpp"

#include <memory>
#include <span>
#include <typeinfo>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/bitset_of.hpp"
#include "iresearch/search/detail/fold_reach.hpp"
#include "iresearch/search/detail/make.hpp"
#include "iresearch/search/detail/make_term.hpp"
#include "iresearch/search/detail/phrase_match.hpp"
#include "iresearch/search/filters/query_profile.hpp"
#include "iresearch/search/lead/bitset_docs.hpp"
#include "iresearch/search/lead/impl.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/search/queries/phrase_query.hpp"
#include "iresearch/search/queries/term_query.hpp"
#include "iresearch/search/queries/token_phrase_query.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/search/scorers/constant_score.hpp"
#include "iresearch/search/top/constant_union_member.hpp"
#include "iresearch/search/top/empty.hpp"
#include "iresearch/search/top/family.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::top {
namespace {

class ProfiledMember : public QueryProfile::Profiled<UnionMember> {
 public:
  ProfiledMember(UnionMember::ptr inner, QueryProfile::Executed& slot)
    : Profiled{std::move(inner), slot} {
    _doc = _inner->Value();
  }

  doc_id_t Seek(doc_id_t target) final {
    const auto doc = _counter.Sample([&] { return _inner->Seek(target); });
    _counter.Docs(doc == target);
    return _doc = doc;
  }

  doc_id_t AdvanceBlock(doc_id_t target) final {
    const auto last =
      _counter.Sample([&] { return _inner->AdvanceBlock(target); });
    _doc = _inner->Value();
    return last;
  }

  score_t MaxScore(doc_id_t last) final { return _inner->MaxScore(last); }

  doc_id_t SkipNonCompetitive(doc_id_t first, doc_id_t second,
                              score_t threshold) final {
    const auto doc = _counter.Sample(
      [&] { return _inner->SkipNonCompetitive(first, second, threshold); });
    _doc = _inner->Value();
    return doc;
  }

  void ForEachScoredBlock(doc_id_t max, Visit visit) final {
    uint64_t docs = 0;
    _counter.Time([&] {
      _inner->ForEachScoredBlock(
        max, [&](doc_id_t* block, uint32_t count, score_t* scores) {
          docs += count;
          visit(block, count, scores);
        });
    });
    _counter.Docs(docs);
    _doc = _inner->Value();
  }

  void Fill(doc_id_t min, doc_id_t max, uint64_t* mask, score_t* window) final {
    const auto before = QueryProfile::WindowDocs(mask, min, max);
    _counter.Time([&] { _inner->Fill(min, max, mask, window); });
    _counter.Docs(QueryProfile::WindowDocs(mask, min, max) - before);
    _doc = _inner->Value();
  }

  uint32_t ScoreCandidates(doc_id_t* docs, score_t* scores, uint32_t count,
                           bool required) final {
    const auto kept = _counter.Time(
      [&] { return _inner->ScoreCandidates(docs, scores, count, required); });
    _counter.Docs(kept);
    _doc = _inner->Value();
    return kept;
  }
};

class ProfiledClause : public QueryProfile::Profiled<PrunedClause> {
 public:
  using Profiled::Profiled;

  doc_id_t Probe(doc_id_t target) final {
    const auto doc = _counter.Sample([&] { return _inner->Probe(target); });
    _counter.Docs(doc == target);
    return doc;
  }

  doc_id_t AdvanceBlock(doc_id_t target) final {
    return _counter.Sample([&] { return _inner->AdvanceBlock(target); });
  }

  score_t MaxScore(doc_id_t last) final { return _inner->MaxScore(last); }

  void FetchScoreArgs(uint32_t slot) final { _inner->FetchScoreArgs(slot); }

  ScoreFunction PrepareScore() final { return _inner->PrepareScore(); }

  uint32_t TakeReads() final { return _inner->TakeReads(); }
};

template<typename Wrapper, typename Ptr>
Ptr ProfileMember(const QueryBuilder& query, Ptr node) {
  if (auto* profile = query.Profile(); profile && node) [[unlikely]] {
    return profile->WrapAs<Wrapper>(std::move(node), query.ProfileNode());
  }
  return node;
}

template<typename Query>
Root::ptr MakeAnyPhrase(const Query& query, const Context& ctx) {
  return Resolve<irs::detail::PhraseMatchAxis>(
    query, [&]<irs::detail::PhraseMatch M> -> Root::ptr {
      using Kind = irs::detail::PhraseKind<M>;
      if (ctx.prune) {
        if (auto pruned =
              irs::detail::PrunedMaker<Family, Kind, Query>::Make(query, ctx)) {
          return pruned;
        }
      }
      return irs::detail::ScoredMaker<Family, Kind, Query>::Make(query, ctx);
    });
}

template<typename Result, typename Make>
Result MakePhraseOf(const QueryBuilder& query, Make&& make) {
  if (query.Kind() != QueryKind::Phrase) {
    return {};
  }
  const auto resolve = [&]<typename Query>(const Query& phrase) {
    return Resolve<irs::detail::PhraseMatchAxis>(
      phrase, [&]<irs::detail::PhraseMatch M> -> Result {
        return make.template operator()<
          irs::detail::PrunedMaker<Family, irs::detail::PhraseKind<M>, Query>>(
          phrase);
      });
  };
  if (utils::downCast<PhraseQuery>(query).state.Fixed()) {
    return resolve(utils::downCast<FixedPhraseQuery>(query));
  }
  return resolve(utils::downCast<VariadicPhraseQuery>(query));
}

UnionMember::ptr MakeConstantMember(const QueryBuilder& query,
                                    const Context& ctx) {
  if (query.Kind() != QueryKind::Terms) {
    return {};
  }
  const auto& multi = utils::downCast<MultiTermQuery>(query);
  if (multi.MergeType() != ScoreMergeType::Max ||
      !IsConstantScore(multi.Stats(ScoredOf(ctx)).scorer)) {
    return {};
  }
  const auto score = irs::detail::AllDocsScoreOf(multi, ScoredOf(ctx));
  const auto& state = multi.State();
  const auto* const field = state.Reader();
  const std::span<const MultiTermState::Entry> terms{state.Terms()};
  const auto* const doc = irs::detail::DocOf(*field);
  const auto docs_count = static_cast<doc_id_t>(multi.Segment().Docs());
  if (irs::detail::TakeBitset(
        terms, doc, docs_count,
        irs::detail::kFoldPostings<irs::detail::LeadNode::ptr>)) {
    auto buckets = irs::detail::DisjunctionBuckets(terms, field);
    return std::make_unique<ConstantUnionMember<lead::BitsetDocs>>(
      score, irs::detail::BuildBitset(buckets, doc, docs_count));
  }
  auto docs = multi.PlanLead({});
  if (!docs) {
    return {};
  }
  return std::make_unique<ConstantUnionMember<lead::Erased>>(score,
                                                             std::move(docs));
}

}  // namespace

UnionMember::ptr MakeUnionMember(const QueryBuilder& query,
                                 const Context& ctx) {
  auto member = MakePhraseOf<UnionMember::ptr>(
    query, [&]<typename Maker>(const auto& phrase) {
      return Maker::MakeMember(phrase, ctx);
    });
  if (!member) {
    member = MakeConstantMember(query, ctx);
  }
  return ProfileMember<ProfiledMember>(query, std::move(member));
}

UnionMember::ptr MakeUnionMember(const irs::detail::PostingClause& posting,
                                 const SegmentView& segment,
                                 const Context& ctx) {
  const auto& own = *posting.state.reader;
  const auto* const doc = irs::detail::DocOf(own);
  return Resolve(doc, [&]<typename Input> -> UnionMember::ptr {
    return std::make_unique<TermUnionMember<Input>>(
      posting.state.cookie, doc, irs::detail::LayoutOf(own), segment, own,
      posting.Args(&ctx.fetcher));
  });
}

PrunedClause::ptr MakeConjunctionClause(const QueryBuilder& query,
                                        const Context& ctx) {
  return ProfileMember<ProfiledClause>(
    query, MakePhraseOf<PrunedClause::ptr>(
             query, [&]<typename Maker>(const auto& phrase) {
               return Maker::MakeClause(phrase, ctx);
             }));
}

Root::ptr MakeEmpty() { return std::make_unique<Empty>(); }

Root::ptr MakeRoot(const QueryBuilder& query, const Context& ctx) {
  if (query.Kind() == QueryKind::Empty) {
    return MakeEmpty();
  }
  const detail::FoldReachScope reach{ctx.span};
  return ProfileRoot(query, ctx, [&](const Context& profiled) {
    return query.PlanTop(profiled);
  });
}

Root::ptr Family::Make(const FixedPhraseQuery& query, const Context& ctx) {
  return MakeAnyPhrase(query, ctx);
}

Root::ptr Family::Make(const VariadicPhraseQuery& query, const Context& ctx) {
  return MakeAnyPhrase(query, ctx);
}

Root::ptr Family::Make(const TokenPhraseQuery& query, const Context& ctx) {
  if (PruneByBounds(ctx)) {
    if (auto pruned = MakeTokenPhrasePruned(query, ctx)) {
      return pruned;
    }
  }
  return irs::detail::ScoredMaker<Family, irs::detail::TokenPhraseKind,
                                  TokenPhraseQuery>::Make(query, ctx);
}

Root::ptr Family::Make(const TermQuery& query, const Context& ctx) {
  if (PruneByBounds(ctx) && !IsInline(query.State().cookie)) {
    const irs::detail::PostingClause posting{
      .state = query.State(),
      .boost = query.Boost(),
      .stats = query.Stats(ScoredOf(ctx)),
    };
    if (auto pruned = MakePrunedPosting(posting, query.Segment(), ctx)) {
      return pruned;
    }
  }
  return irs::detail::MakeQuery<Family>(query, ctx);
}

Root::ptr Family::Make(const MultiTermQuery& query, const Context& ctx) {
  const auto& state = query.State();
  const auto* const scorer = query.Stats(ScoredOf(ctx)).scorer;
  const std::span<const MultiTermState::Entry> terms{state.Terms()};
  SDB_ASSERT(terms.size() > 1);
  if (ctx.prune && query.MergeType() == ScoreMergeType::Max &&
      IsConstantScore(scorer)) {
    return irs::detail::PlanConstant<Family>(
      query, irs::detail::AllDocsScoreOf(query, ScoredOf(ctx)), ctx);
  }
  if (PruneByBounds(ctx) && query.MergeType() == ScoreMergeType::Sum) {
    const auto* const field = state.Reader();
    if (const auto uniformity = irs::detail::UniformityOf(*field, scorer);
        uniformity == irs::detail::Terms::Bounded) {
      irs::TrackedVector<irs::detail::PostingClause> clauses;
      clauses.reserve(terms.size());
      for (const auto& term : terms) {
        clauses.push_back(
          irs::detail::ClauseOf(term, field, scorer, query.Boost()));
      }
      if (auto pruned = MakePrunedUnion(clauses, {}, uniformity, {}, {},
                                        query.Segment(), ctx)) {
        return pruned;
      }
    }
  }
  return irs::detail::MakeQuery<Family>(query, ctx);
}

}  // namespace irs::top
