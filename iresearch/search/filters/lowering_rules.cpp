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

#include "iresearch/search/filters/lowering_rules.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <iterator>
#include <memory>
#include <span>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/search/filters/boolean_filter.hpp"
#include "iresearch/search/filters/boolean_rules.hpp"
#include "iresearch/search/filters/common.hpp"
#include "iresearch/search/filters/field_target.hpp"
#include "iresearch/search/filters/filter_optimizer.hpp"
#include "iresearch/search/filters/granular_range_filter.hpp"
#include "iresearch/search/filters/levenshtein_filter.hpp"
#include "iresearch/search/filters/ngram_similarity_filter.hpp"
#include "iresearch/search/filters/phrase_filter.hpp"
#include "iresearch/search/filters/range_filter.hpp"
#include "iresearch/search/filters/regexp_filter.hpp"
#include "iresearch/search/filters/term_filter.hpp"
#include "iresearch/search/filters/wildcard_filter.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs::optimizer {
namespace {

struct WildcardSimplifyRule {
  static constexpr std::string_view kName = "wildcard_simplify";
  static constexpr std::array kTargets{Type<ByWildcard>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

struct RegexpSimplifyRule {
  static constexpr std::string_view kName = "regexp_simplify";
  static constexpr std::array kTargets{Type<ByRegexp>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

struct EditDistanceSimplifyRule {
  static constexpr std::string_view kName = "edit_distance_simplify";
  static constexpr std::array kTargets{Type<ByEditDistance>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

struct PhraseLowerRule {
  static constexpr std::string_view kName = "phrase_lower";
  static constexpr std::array kTargets{Type<ByPhrase>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

struct PhraseSimplifyRule {
  static constexpr std::string_view kName = "phrase_simplify";
  static constexpr std::array kTargets{Type<ByPhrase>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

struct NGramSimilarityLowerRule {
  static constexpr std::string_view kName = "ngram_similarity_lower";
  static constexpr std::array kTargets{Type<ByNGramSimilarity>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

}  // namespace

bool WildcardSimplifyRule::Apply(Filter::ptr& slot, const OptimizeContext&) {
  auto& node = irs::utils::downCast<ByWildcard>(*slot);
  const auto target = TargetOf(node);
  bstring buf;
  auto lowered = ExecuteWildcard(
    buf, node.options().term, node.options().bytes,
    [&](bytes_view term) { return target.Term(term); },
    [&](bytes_view prefix) { return target.Prefix(prefix); },
    [](bytes_view) -> Filter::ptr { return nullptr; });
  if (lowered == nullptr) {
    return false;
  }
  slot = std::move(lowered);
  return true;
}

bool RegexpSimplifyRule::Apply(Filter::ptr& slot, const OptimizeContext&) {
  auto& node = irs::utils::downCast<ByRegexp>(*slot);
  const auto target = TargetOf(node);
  bstring buf;
  auto lowered = ExecuteRegexp(
    buf, node.options().pattern, node.options().syntax,
    [&](bytes_view term) { return target.Term(term); },
    [&](bytes_view prefix) { return target.Prefix(prefix); },
    [](bytes_view) -> Filter::ptr { return nullptr; });
  if (lowered == nullptr) {
    return false;
  }
  slot = std::move(lowered);
  return true;
}

bool EditDistanceSimplifyRule::Apply(Filter::ptr& slot,
                                     const OptimizeContext& ctx) {
  auto& node = irs::utils::downCast<ByEditDistance>(*slot);
  const auto& opts = node.options();
  if (opts.max_distance != 0 ||
      (opts.starts_with && !ScoreIsIgnored(node, ctx) &&
       !ScoreIsConstant(node, ctx))) {
    return false;
  }
  slot = LowerExactLevenshtein(TargetOf(node), opts);
  return true;
}

bool PhraseLowerRule::Apply(Filter::ptr& slot, const OptimizeContext&) {
  return irs::utils::downCast<ByPhrase>(*slot).mutable_options()->LowerParts();
}

bool PhraseSimplifyRule::Apply(Filter::ptr& slot, const OptimizeContext& ctx) {
  auto& phrase = irs::utils::downCast<ByPhrase>(*slot);
  for (const auto& word : phrase.options()) {
    const auto* const terms = std::get_if<TermSetOptions>(&word.part);
    if (terms != nullptr && terms->terms.empty()) {
      slot = std::make_unique<Empty>();
      return true;
    }
  }
  if (phrase.options().size() != 1 ||
      !phrase.options().word_separator().empty() ||
      field_limits::valid(phrase.options().text())) {
    return false;
  }
  auto& part = phrase.mutable_options()->begin()->part;
  const bool constant = ScoreIsConstant(phrase, ctx);
  if (ByPhraseOptions::KindOf(part) != SlotKind::Term && !constant &&
      !ScoreIsIgnored(phrase, ctx)) {
    return false;
  }
  auto lowered =
    PartFilter(phrase.field(), phrase.dict(), std::move(part), constant);
  lowered->SetBoost(phrase.GetBoost());
  lowered->SetScorer(phrase.GetScorer());
  slot = std::move(lowered);
  return true;
}

bool NGramSimilarityLowerRule::Apply(Filter::ptr& slot,
                                     const OptimizeContext& ctx) {
  auto& node = irs::utils::downCast<ByNGramSimilarity>(*slot);
  const auto& ngrams = node.options().ngrams;
  if (ngrams.empty()) {
    slot = std::make_unique<Empty>();
    return true;
  }
  const auto terms_count = ngrams.size();
  const auto threshold = std::clamp(node.options().threshold, 0.F, 1.F);
  const auto min_match = std::clamp(
    static_cast<size_t>(std::ceil(static_cast<float>(terms_count) * threshold)),
    size_t{1}, terms_count);
  if (terms_count == 1) {
    auto by_term = std::make_unique<ByTerm>();
    *by_term->mutable_field() = node.field();
    *by_term->mutable_dict() = node.dict();
    by_term->mutable_options()->term = ngrams.front();
    by_term->SetBoost(node.GetBoost());
    by_term->SetScorer(node.GetScorer());
    slot = std::move(by_term);
    return true;
  }
  if (ScoreIsIgnored(node, ctx) && min_match == 1) {
    auto disjunction_node = std::make_unique<BooleanFilter>();
    for (const auto& ngram : ngrams) {
      disjunction_node->Add(
        TermClause{.field = node.field(), .dict = node.dict(), .term = ngram},
        Occur::Should);
    }
    disjunction_node->SetMinShouldMatch(1);
    disjunction_node->SetBoost(node.GetBoost());
    disjunction_node->SetScorer(node.GetScorer());
    slot = std::move(disjunction_node);
    return true;
  }
  return false;
}

void InitWildcardSimplify() { RegisterRule<WildcardSimplifyRule>(); }

void InitRegexpSimplify() { RegisterRule<RegexpSimplifyRule>(); }

void InitEditDistanceSimplify() { RegisterRule<EditDistanceSimplifyRule>(); }

void InitPhraseSimplify() { RegisterRule<PhraseSimplifyRule>(); }

void InitPhraseLower() { RegisterRule<PhraseLowerRule>(); }

void InitNGramSimilarityLower() { RegisterRule<NGramSimilarityLowerRule>(); }

namespace {

const bstring& NumberOf(bool value) {
  static const auto kNumbers = [] {
    std::array<bstring, 2> numbers;
    SetGranularNumericTerm(numbers[false], 0.);
    SetGranularNumericTerm(numbers[true], 1.);
    return numbers;
  }();
  return kNumbers[value];
}

const bstring* TermIn(DictMember member, const TermClause& cast) {
  static const bstring kSlot{kSlotTerm};
  if (cast.dict.member == DictMember::CastNumbers) {
    if (IsNumberMember(member)) {
      return &cast.term;
    }
    for (const bool value : {false, true}) {
      if (member == BoolMember(value) && cast.term == NumberOf(value)) {
        return &kSlot;
      }
    }
    return nullptr;
  }
  const bool value = cast.dict.member == DictMember::CastTrue;
  if (member == DictMember::Numbers) {
    return value ? nullptr : &NumberOf(false);
  }
  return member == BoolMember(value) || member == TextBoolMember(value)
           ? &kSlot
           : nullptr;
}

void AddRange(BooleanFilter& to, Occur occur, const TermClause& target,
              DictMember member, SearchRange<bstring> range) {
  auto part = std::make_unique<ByGranularRange>();
  *part->mutable_field() = target.field;
  *part->mutable_dict() = {.layout = target.dict.layout, .member = member};
  part->mutable_options()->range = std::move(range);
  part->SetBoost(target.boost);
  part->SetScorer(target.scorer);
  to.Add(std::move(part), occur);
}

void AddCasts(BooleanFilter& to, Occur occur,
              std::span<const TermClause> casts) {
  using enum DictMember;
  for (const auto member :
       {Numbers, False, True, TextNumbers, TextFalse, TextTrue}) {
    for (const auto& cast : casts) {
      if (const auto* term = TermIn(member, cast)) {
        to.Add(
          TermClause{.field = cast.field,
                     .dict = {.layout = cast.dict.layout, .member = member},
                     .scorer = cast.scorer,
                     .term = *term,
                     .boost = cast.boost},
          occur);
      }
    }
  }
  for (const auto& cast : casts) {
    if (cast.dict.member == CastTrue) {
      AddRange(to, occur, cast, Numbers,
               {.max = NumberOf(false), .max_type = BoundType::Exclusive});
      AddRange(to, occur, cast, Numbers,
               {.min = NumberOf(false), .min_type = BoundType::Exclusive});
    }
  }
}

template<typename Add>
Filter::ptr UnionOf(DictLayout layout, score_t boost, const Scorer* scorer,
                    Add&& add) {
  auto node = std::make_unique<BooleanFilter>();
  add(*node);
  node->SetMinShouldMatch(1);
  if (IsList(layout)) {
    node->SetMergeType(ScoreMergeType::Max);
  }
  node->SetBoost(boost);
  node->SetScorer(scorer);
  return node;
}

Filter::ptr UnionOf(TermClause cast) {
  const auto boost = std::exchange(cast.boost, kNoBoost);
  return UnionOf(
    cast.dict.layout, boost, cast.scorer,
    [&](BooleanFilter& node) { AddCasts(node, Occur::Should, {&cast, 1}); });
}

Filter::ptr UnionOf(const ByGranularRange& cast) {
  const auto& range = cast.options().range;
  const TermClause target{
    .field = cast.field(), .dict = cast.dict(), .scorer = cast.GetScorer()};
  return UnionOf(
    target.dict.layout, cast.GetBoost(), target.scorer,
    [&](BooleanFilter& node) {
      for (const auto member : {DictMember::Numbers, DictMember::TextNumbers}) {
        AddRange(node, Occur::Should, target, member, range);
      }
      for (const bool value : {false, true}) {
        if (RangeAcceptor{{&range}, {&range}}(NumberOf(value))) {
          auto clause = target;
          clause.dict.member = BoolMember(value);
          node.Add(std::move(clause), Occur::Should);
        }
      }
    });
}

bool LowerCastTerms(BooleanFilter& node, const OptimizeContext& ctx) {
  bool lowered = false;
  for (const auto occur : kAllOccur) {
    auto& terms = node.Bucket(occur).terms;
    const auto tail = std::stable_partition(
      terms.begin(), terms.end(), [](const TermClause& clause) {
        return !IsCastMember(clause.dict.member);
      });
    if (tail == terms.end()) {
      continue;
    }
    std::vector<TermClause> casts{std::make_move_iterator(tail),
                                  std::make_move_iterator(terms.end())};
    terms.erase(tail, terms.end());
    lowered = true;
    const bool scored_lists =
      ctx.scored && node.MergeType() != ScoreMergeType::Max &&
      absl::c_any_of(
        casts, [](const TermClause& cast) { return IsList(cast.dict.layout); });
    if (occur == Occur::MustNot ||
        (occur == Occur::Should && node.MinShouldMatch() == 1 &&
         !scored_lists)) {
      AddCasts(node, occur, casts);
      continue;
    }
    for (auto& cast : casts) {
      node.Add(UnionOf(std::move(cast)), occur);
    }
  }
  return lowered;
}

bool LowerCast(Filter::ptr& slot, const OptimizeContext& ctx) {
  const auto type = slot->type();
  if (type == Type<BooleanFilter>::id()) {
    return LowerCastTerms(irs::utils::downCast<BooleanFilter>(*slot), ctx);
  }
  if (type == Type<ByGranularRange>::id()) {
    const auto& range = irs::utils::downCast<ByGranularRange>(*slot);
    if (!IsCastMember(range.dict().member)) {
      return false;
    }
    slot = UnionOf(range);
    return true;
  }
  if (type == Type<ByTerm>::id()) {
    auto& term = irs::utils::downCast<ByTerm>(*slot);
    if (!IsCastMember(term.dict().member)) {
      return false;
    }
    slot = UnionOf(TermClause{.field = std::move(*term.mutable_field()),
                              .dict = term.dict(),
                              .scorer = term.GetScorer(),
                              .term = std::move(term.mutable_options()->term),
                              .boost = term.GetBoost()});
    return true;
  }
  return false;
}

void LowerNode(Filter::ptr& slot) {
  const auto type = slot->type();
  if (type == Type<ByWildcard>::id()) {
    auto& node = irs::utils::downCast<ByWildcard>(*slot);
    slot =
      LowerWildcard(node.field(), node.dict(), node.options(), node.GetBoost());
  } else if (type == Type<ByRegexp>::id()) {
    auto& node = irs::utils::downCast<ByRegexp>(*slot);
    slot =
      LowerRegexp(node.field(), node.dict(), node.options(), node.GetBoost());
  } else if (type == Type<ByEditDistance>::id()) {
    auto& node = irs::utils::downCast<ByEditDistance>(*slot);
    const auto& opts = node.options();
    slot =
      opts.max_distance == 0
        ? LowerScoredExactLevenshtein(TargetOf(node), opts)
        : LowerLevenshtein(node.field(), node.dict(), opts, node.GetBoost());
  }
}

}  // namespace

bool LowerCasts(Filter::ptr& root, const OptimizeContext& ctx) {
  bool lowered = false;
  TraverseFilter(
    root, [&](Filter::ptr& slot, bool) { lowered |= LowerCast(slot, ctx); });
  return lowered;
}

void LowerAutomatons(Filter::ptr& root, const OptimizeContext& ctx) {
  TraverseFilter(root, [&](Filter::ptr& slot, bool negated) {
    LowerNode(slot);
    if (slot->type() == Type<BooleanFilter>::id()) {
      auto& node = irs::utils::downCast<BooleanFilter>(*slot);
      NormalizeTerms(node, !negated && !ScoreIsIgnored(node, ctx));
    }
  });
}

}  // namespace irs::optimizer
