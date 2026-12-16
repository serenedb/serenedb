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

#include <algorithm>
#include <cmath>
#include <memory>
#include <variant>

#include "iresearch/search/filters/boolean_filter.hpp"
#include "iresearch/search/filters/boolean_rules.hpp"
#include "iresearch/search/filters/common.hpp"
#include "iresearch/search/filters/field_target.hpp"
#include "iresearch/search/filters/filter_optimizer.hpp"
#include "iresearch/search/filters/levenshtein_filter.hpp"
#include "iresearch/search/filters/ngram_similarity_filter.hpp"
#include "iresearch/search/filters/phrase_filter.hpp"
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
  TrackedBstring buf{TrackedAllocator<byte_type>{target.alloc}};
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
  TrackedBstring buf{TrackedAllocator<byte_type>{target.alloc}};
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
      slot = MakeTrackedObject<Empty>(phrase.get_allocator());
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
  auto lowered = PartFilter(phrase.get_allocator(), phrase.field_id(),
                            phrase.dict(), std::move(part), constant);
  lowered->SetBoost(phrase.GetBoost());
  lowered->SetScorer(phrase.GetScorer());
  slot = std::move(lowered);
  return true;
}

bool NGramSimilarityLowerRule::Apply(Filter::ptr& slot,
                                     const OptimizeContext& ctx) {
  auto& node = irs::utils::downCast<ByNGramSimilarity>(*slot);
  auto& ngrams = node.mutable_options()->ngrams;
  if (ngrams.empty()) {
    slot = MakeTrackedObject<Empty>(node.get_allocator());
    return true;
  }
  const auto terms_count = ngrams.size();
  const auto threshold = std::clamp(node.options().threshold, 0.F, 1.F);
  const auto min_match = std::clamp(
    static_cast<size_t>(std::ceil(static_cast<float>(terms_count) * threshold)),
    size_t{1}, terms_count);
  if (terms_count == 1) {
    auto by_term = MakeTrackedObject<ByTerm>(node.get_allocator());
    *by_term->mutable_field_id() = node.field_id();
    *by_term->mutable_dict() = node.dict();
    by_term->mutable_options()->term = ngrams.Take(0);
    by_term->SetBoost(node.GetBoost());
    by_term->SetScorer(node.GetScorer());
    slot = std::move(by_term);
    return true;
  }
  if (ScoreIsIgnored(node, ctx) && min_match == 1) {
    auto disjunction_node =
      MakeTrackedObject<BooleanFilter>(node.get_allocator());
    for (size_t i = 0; i != ngrams.size(); ++i) {
      disjunction_node->Add(
        TermClause{.field = node.field_id(), .dict = node.dict()},
        ngrams.Take(i), Occur::Should);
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

void LowerNode(Filter::ptr& slot) {
  const auto type = slot->type();
  if (type == Type<ByWildcard>::id()) {
    auto& node = irs::utils::downCast<ByWildcard>(*slot);
    slot = LowerWildcard(node.get_allocator(), node.field_id(), node.dict(),
                         node.options(), node.GetBoost());
  } else if (type == Type<ByRegexp>::id()) {
    auto& node = irs::utils::downCast<ByRegexp>(*slot);
    slot = LowerRegexp(node.get_allocator(), node.field_id(), node.dict(),
                       node.options(), node.GetBoost());
  } else if (type == Type<ByEditDistance>::id()) {
    auto& node = irs::utils::downCast<ByEditDistance>(*slot);
    const auto& opts = node.options();
    slot = opts.max_distance == 0
             ? LowerScoredExactLevenshtein(TargetOf(node), opts)
             : LowerLevenshtein(node.get_allocator(), node.field_id(),
                                node.dict(), opts, node.GetBoost());
  }
}

}  // namespace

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
