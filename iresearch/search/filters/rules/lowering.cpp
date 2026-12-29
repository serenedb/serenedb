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

#include "iresearch/search/filters/rules/lowering.hpp"

#include <algorithm>
#include <cmath>
#include <memory>
#include <variant>

#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/field_target.hpp"
#include "iresearch/search/filters/levenshtein.hpp"
#include "iresearch/search/filters/ngram_similarity.hpp"
#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/filters/rules/boolean.hpp"
#include "iresearch/search/filters/rules/common.hpp"
#include "iresearch/search/filters/rules/optimizer.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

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

template<typename Node>
bool SimplifyPattern(Filter::ptr& slot) {
  auto lowered =
    LowerPattern(irs::utils::downCast<Node>(*slot),
                 [](const FieldTarget&, bytes_view) { return nullptr; });
  if (lowered == nullptr) {
    return false;
  }
  slot = std::move(lowered);
  return true;
}

}  // namespace

bool WildcardSimplifyRule::Apply(Filter::ptr& slot, const OptimizeContext&) {
  return SimplifyPattern<ByWildcard>(slot);
}

bool RegexpSimplifyRule::Apply(Filter::ptr& slot, const OptimizeContext&) {
  return SimplifyPattern<ByRegexp>(slot);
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
    PartFilter(phrase.field_id(), phrase.dict(), std::move(part), constant);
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
    slot = TargetOf(node).Term(ngrams.front());
    return true;
  }
  if (ScoreIsIgnored(node, ctx) && min_match == 1) {
    auto disjunction_node = std::make_unique<BooleanFilter>();
    for (const auto& ngram : ngrams) {
      disjunction_node->Add(
        TermClause{
          .field = node.field_id(), .dict = node.dict(), .term = ngram},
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

template<typename Node>
Filter::ptr LowerPatternOf(const Filter& filter) {
  const auto& node = irs::utils::downCast<Node>(filter);
  return LowerPattern(node, [&](const FieldTarget& target, bytes_view pattern) {
    return target.Automaton(pattern, PatternOf(node.options()));
  });
}

void LowerNode(Filter::ptr& slot) {
  const auto type = slot->type();
  if (type == Type<ByWildcard>::id()) {
    slot = LowerPatternOf<ByWildcard>(*slot);
  } else if (type == Type<ByRegexp>::id()) {
    slot = LowerPatternOf<ByRegexp>(*slot);
  } else if (type == Type<ByEditDistance>::id()) {
    auto& node = irs::utils::downCast<ByEditDistance>(*slot);
    const auto& opts = node.options();
    slot =
      opts.max_distance == 0
        ? LowerScoredExactLevenshtein(TargetOf(node), opts)
        : LowerLevenshtein(node.field_id(), node.dict(), opts, node.GetBoost());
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
