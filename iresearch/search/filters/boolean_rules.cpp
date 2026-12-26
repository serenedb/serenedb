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

#include "iresearch/search/filters/boolean_rules.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <array>
#include <iterator>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/term_reader.hpp"
#include "iresearch/search/detail/pattern_cache.hpp"
#include "iresearch/search/detail/term_acceptor.hpp"
#include "iresearch/search/detail/term_iterator.hpp"
#include "iresearch/search/filters/automaton_filter.hpp"
#include "iresearch/search/filters/boolean_filter.hpp"
#include "iresearch/search/filters/common.hpp"
#include "iresearch/search/filters/filter_optimizer.hpp"
#include "iresearch/search/filters/granular_range_filter.hpp"
#include "iresearch/search/filters/levenshtein_filter.hpp"
#include "iresearch/search/filters/phrase_filter.hpp"
#include "iresearch/search/filters/prefix_filter.hpp"
#include "iresearch/search/filters/range_filter.hpp"
#include "iresearch/search/filters/regexp_filter.hpp"
#include "iresearch/search/filters/term_filter.hpp"
#include "iresearch/search/filters/wildcard_filter.hpp"
#include "iresearch/search/scorers/constant_score.hpp"
#include "iresearch/utils/conjunction_acceptor.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/regexp_utils.hpp"
#include "iresearch/utils/system_compiler.hpp"

namespace irs::optimizer {
namespace {

struct BooleanNormalizeTermsRule {
  static constexpr std::string_view kName = "boolean_normalize_terms";
  static constexpr std::array kTargets{Type<BooleanFilter>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

struct BooleanMinShouldMatchRule {
  static constexpr std::string_view kName = "boolean_min_should_match";
  static constexpr std::array kTargets{Type<BooleanFilter>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

struct BooleanAbsorbRule {
  static constexpr std::string_view kName = "boolean_absorb";
  static constexpr std::array kTargets{Type<BooleanFilter>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

struct BooleanDedupRule {
  static constexpr std::string_view kName = "boolean_dedup";
  static constexpr std::array kTargets{Type<BooleanFilter>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

struct BooleanNullMarkerRule {
  static constexpr std::string_view kName = "boolean_null_marker";
  static constexpr std::array kTargets{Type<BooleanFilter>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

struct BooleanFlattenRule {
  static constexpr std::string_view kName = "boolean_flatten";
  static constexpr std::array kTargets{Type<BooleanFilter>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

struct BooleanSingleClauseRule {
  static constexpr std::string_view kName = "boolean_single_clause";
  static constexpr std::array kTargets{Type<BooleanFilter>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

bool IsEmptyFilter(const Filter& filter) noexcept {
  return filter.type() == Type<Empty>::id();
}

bool IsDisjunction(const BooleanFilter& node) noexcept {
  return node.MinShouldMatch() == 1 && node.Size(Occur::Should) != 0 &&
         node.Size(Occur::Must) == 0 && node.Size(Occur::MustNot) == 0;
}

bool IsConjunction(const BooleanFilter& node) noexcept {
  return node.MinShouldMatch() == 0 && node.Size(Occur::Should) == 0 &&
         node.Size(Occur::Must) + node.Size(Occur::MustNot) != 0;
}

bool IsNegation(const BooleanFilter& node) noexcept {
  return IsConjunction(node) && node.Size(Occur::Must) == 0;
}

bool ClauseScores(const Filter& child, Occur occur,
                  const OptimizeContext& ctx) noexcept {
  return occur != Occur::MustNot && !ScoreIsIgnored(child, ctx);
}

BooleanFilter* AsNested(Filter& child, const BooleanFilter& parent, Occur occur,
                        const OptimizeContext& ctx) noexcept {
  if (child.type() != Type<BooleanFilter>::id()) {
    return nullptr;
  }
  auto& node = irs::utils::downCast<BooleanFilter>(child);
  if (!ClauseScores(child, occur, ctx)) {
    return &node;
  }
  return node.MergeType() == parent.MergeType() ? &node : nullptr;
}

void PushDown(BooleanFilter& node) {
  const auto boost = node.GetBoost();
  const auto* const scorer = node.GetScorer();
  if (boost == kNoBoost && scorer == nullptr) {
    return;
  }
  for (const auto occur : kAllOccur) {
    auto& bucket = node.Bucket(occur);
    for (auto& term : bucket.terms) {
      term.boost *= boost;
      term.scorer = ResolveScorer(term.scorer, scorer);
    }
    for (auto& child : bucket.filters) {
      child->SetBoost(child->GetBoost() * boost);
      child->SetScorer(ResolveScorer(child->GetScorer(), scorer));
    }
  }
  node.SetBoost(kNoBoost);
  node.SetScorer(nullptr);
}

void MoveClauses(BooleanFilter& to, Occur occur, Clauses& from) {
  for (auto& term : from.terms) {
    to.Add(std::move(term), occur);
  }
  from.terms.clear();
  for (auto& filter : from.filters) {
    to.Add(std::move(filter), occur);
  }
  from.filters.clear();
}

bool Overlaps(const Clauses& lhs, const Clauses& rhs) {
  constexpr TermPostingLess kLess{};
  auto left = lhs.terms.begin();
  auto right = rhs.terms.begin();
  while (left != lhs.terms.end() && right != rhs.terms.end()) {
    if (kLess(*left, *right)) {
      ++left;
    } else if (kLess(*right, *left)) {
      ++right;
    } else {
      return true;
    }
  }
  return AnyFilter(lhs.filters, [&](const Filter& child) {
    return AnyFilter(rhs.filters,
                     [&](const Filter& other) { return child == other; });
  });
}

size_t DedupTerms(std::vector<TermClause>& terms, ScoreMergeType merge,
                  bool scored) {
  if (terms.size() < 2) {
    return 0;
  }
  const auto same = [scored](const TermClause& lhs, const TermClause& rhs) {
    return scored ? !TermClauseLess{}(lhs, rhs) : !TermPostingLess{}(lhs, rhs);
  };
  size_t kept = 0;
  for (size_t i = 1; i != terms.size(); ++i) {
    if (same(terms[kept], terms[i])) {
      if (scored) {
        MergeBoost(terms[kept].boost, terms[i].boost, merge);
      }
      continue;
    }
    if (++kept != i) {
      terms[kept] = std::move(terms[i]);
    }
  }
  const auto dropped = terms.size() - (kept + 1);
  terms.resize(kept + 1);
  return dropped;
}

bool Unreachable(const BooleanFilter& node) noexcept {
  return node.MinShouldMatch() > node.Size(Occur::Should);
}

size_t DedupFilters(std::vector<Filter::ptr>& filters) {
  const auto before = filters.size();
  for (size_t i = 0; i < filters.size(); ++i) {
    const auto& keep = *filters[i];
    filters.erase(
      std::remove_if(filters.begin() + i + 1, filters.end(),
                     [&](const Filter::ptr& child) { return *child == keep; }),
      filters.end());
  }
  return before - filters.size();
}

}  // namespace

bool NormalizeTerms(BooleanFilter& node, bool scored) {
  bool changed = false;
  const auto merge = node.MergeType();
  for (const auto occur : kAllOccur) {
    auto& filters = node.Bucket(occur).filters;
    const auto tail = std::partition(
      filters.begin(), filters.end(), [](const Filter::ptr& child) {
        return child->type() != Type<ByTerm>::id();
      });
    if (tail == filters.end()) {
      continue;
    }
    std::vector<Filter::ptr> terms{std::make_move_iterator(tail),
                                   std::make_move_iterator(filters.end())};
    filters.erase(tail, filters.end());
    for (auto& term : terms) {
      node.Add(std::move(term), occur);
    }
    if (occur != Occur::Should || node.MinShouldMatch() <= 1) {
      DedupTerms(node.Bucket(occur).terms,
                 occur == Occur::MustNot ? ScoreMergeType::Noop : merge,
                 scored);
    }
    changed = true;
  }
  return changed;
}

bool BooleanNormalizeTermsRule::Apply(Filter::ptr& slot,
                                      const OptimizeContext& ctx) {
  auto& node = irs::utils::downCast<BooleanFilter>(*slot);
  bool changed = NormalizeTerms(node, !ScoreIsIgnored(node, ctx));
  if (node.MergeType() == ScoreMergeType::Max &&
      node.Size(Occur::Must) + node.Size(Occur::Should) <= 1) {
    node.SetMergeType(ScoreMergeType::Sum);
    changed = true;
  }
  return changed;
}

bool BooleanMinShouldMatchRule::Apply(Filter::ptr& slot,
                                      const OptimizeContext&) {
  auto& node = irs::utils::downCast<BooleanFilter>(*slot);
  const auto min_should_match = node.MinShouldMatch();
  const auto size = node.Size(Occur::Should);
  if (min_should_match > size) {
    slot = std::make_unique<Empty>();
    return true;
  }
  if (min_should_match == 0 || min_should_match != size) {
    return false;
  }
  auto should = std::exchange(node.Bucket(Occur::Should), Clauses{});
  node.SetMinShouldMatch(0);
  MoveClauses(node, Occur::Must, should);
  return true;
}

bool BooleanAbsorbRule::Apply(Filter::ptr& slot, const OptimizeContext& ctx) {
  auto& node = irs::utils::downCast<BooleanFilter>(*slot);
  if (AnyFilter(node.Filters(Occur::Must), IsEmptyFilter) ||
      AnyFilter(node.Filters(Occur::MustNot), IsAllDocs)) {
    slot = std::make_unique<Empty>();
    return true;
  }
  if (node.Size(Occur::MustNot) != 0 && node.Size(Occur::Must) == 0 &&
      (node.MinShouldMatch() == 0 || node.Size(Occur::Should) == 0)) {
    slot = std::make_unique<Empty>();
    return true;
  }
  bool changed =
    EraseFilters(node.Bucket(Occur::MustNot).filters, IsEmptyFilter) != 0;
  changed |=
    EraseFilters(node.Bucket(Occur::Should).filters, IsEmptyFilter) != 0;
  if (Unreachable(node)) {
    slot = std::make_unique<Empty>();
    return true;
  }

  {
    auto& required = node.Bucket(Occur::Must);
    const auto spare = [&](const Filter& child) {
      return IsAllDocs(child) && !ClauseScores(child, Occur::Must, ctx);
    };
    const auto keeps =
      !required.terms.empty() ||
      absl::c_any_of(required.filters,
                     [&](const Filter::ptr& child) { return !spare(*child); });
    if (keeps) {
      changed |= EraseFilters(required.filters, spare) != 0;
    }
  }

  if (ScoreIsIgnored(node, ctx)) {
    auto& required = node.Bucket(Occur::Must);
    const auto includes_only_all =
      node.Size(Occur::MustNot) != 0 && required.terms.empty() &&
      (node.MinShouldMatch() == 0 || node.Size(Occur::Should) == 0) &&
      absl::c_all_of(required.filters, [](const Filter::ptr& child) {
        return IsAllDocs(*child);
      });
    if (!includes_only_all) {
      changed |= EraseFilters(required.filters, IsAllDocs) != 0;
    }
    const auto dropped =
      EraseFilters(node.Bucket(Occur::Should).filters, IsAllDocs);
    auto min_should_match = node.MinShouldMatch();
    min_should_match -=
      std::min<uint32_t>(min_should_match, static_cast<uint32_t>(dropped));
    if (dropped != 0 && min_should_match == 0 &&
        node.Size(Occur::MustNot) != 0 && node.Size(Occur::Must) == 0) {
      node.Add(std::make_unique<All>(), Occur::Must);
      changed = true;
    }
    if (min_should_match == 0 && node.Size(Occur::Should) != 0) {
      node.Bucket(Occur::Should) = {};
      changed = true;
    }
    if (min_should_match != node.MinShouldMatch()) {
      node.SetMinShouldMatch(min_should_match);
      changed = true;
    }
  }

  if (changed && node.MinShouldMatch() == 0 && node.Size(Occur::Must) == 0 &&
      node.Size(Occur::Should) == 0 && node.Size(Occur::MustNot) == 0) {
    auto all = std::make_unique<All>();
    all->SetBoost(node.GetBoost());
    all->SetScorer(node.GetScorer());
    slot = std::move(all);
    return true;
  }
  return changed;
}

bool BooleanDedupRule::Apply(Filter::ptr& slot, const OptimizeContext& ctx) {
  auto& node = irs::utils::downCast<BooleanFilter>(*slot);
  if (Overlaps(node.Bucket(Occur::Must), node.Bucket(Occur::MustNot))) {
    slot = std::make_unique<Empty>();
    return true;
  }

  bool changed = false;
  auto& should = node.Bucket(Occur::Should);
  for (const auto occur : {Occur::Must, Occur::MustNot}) {
    const bool required = occur == Occur::Must;
    const bool by_scorer = required && !ScoreIsIgnored(node, ctx);
    const auto less = [by_scorer](const TermClause& lhs,
                                  const TermClause& rhs) noexcept {
      return by_scorer ? TermClauseLess{}(lhs, rhs)
                       : TermPostingLess{}(lhs, rhs);
    };
    auto& other = node.Bucket(occur);
    size_t dropped = 0;

    auto out = should.terms.begin();
    auto match = other.terms.begin();
    for (auto it = should.terms.begin(); it != should.terms.end(); ++it) {
      while (match != other.terms.end() && less(*match, *it)) {
        ++match;
      }
      if (match != other.terms.end() && !less(*it, *match)) {
        if (by_scorer) {
          MergeBoost(match->boost, it->boost, node.MergeType());
        }
        ++dropped;
        continue;
      }
      if (out != it) {
        *out = std::move(*it);
      }
      ++out;
    }
    should.terms.erase(out, should.terms.end());

    dropped += EraseFilters(should.filters, [&](const Filter& child) {
      const auto survivor =
        absl::c_find_if(other.filters, [&](const Filter::ptr& candidate) {
          return *candidate == child &&
                 (!by_scorer || candidate->GetScorer() == child.GetScorer());
        });
      if (survivor == other.filters.end()) {
        return false;
      }
      if (by_scorer) {
        auto boost = (**survivor).GetBoost();
        MergeBoost(boost, child.GetBoost(), node.MergeType());
        (**survivor).SetBoost(boost);
      }
      return true;
    });

    if (dropped == 0) {
      continue;
    }
    changed = true;
    if (required) {
      const auto min_should_match = node.MinShouldMatch();
      node.SetMinShouldMatch(
        min_should_match -
        std::min<uint32_t>(min_should_match, static_cast<uint32_t>(dropped)));
    }
  }

  if (Unreachable(node)) {
    slot = std::make_unique<Empty>();
    return true;
  }

  const auto merge = node.MergeType();
  const bool scores = !ScoreIsIgnored(node, ctx);
  changed |= DedupTerms(node.Bucket(Occur::Must).terms, merge, scores) != 0;
  if (node.MinShouldMatch() <= 1) {
    const auto dropped = DedupTerms(should.terms, merge, scores);
    changed |= dropped != 0;
    if (Unreachable(node)) {
      slot = std::make_unique<Empty>();
      return true;
    }
  }

  changed |= DedupFilters(node.Bucket(Occur::MustNot).filters) != 0;
  if (!scores) {
    changed |= DedupFilters(node.Bucket(Occur::Must).filters) != 0;
    if (node.MinShouldMatch() <= 1) {
      changed |= DedupFilters(should.filters) != 0;
      if (Unreachable(node)) {
        slot = std::make_unique<Empty>();
        return true;
      }
    }
  }
  return changed;
}

namespace {

struct LeafField {
  field_id field = field_limits::invalid();
  DictRef dict;
};

template<typename... Ts>
LeafField AnyFieldOf(const Filter& node) {
  LeafField leaf;
  (void)((node.type() == Type<Ts>::id()
            ? (leaf = {.field = irs::utils::downCast<Ts>(node).field_id(),
                       .dict = irs::utils::downCast<Ts>(node).dict()},
               true)
            : false) ||
         ...);
  return leaf;
}

LeafField ExpansionField(const Filter& node) {
  return AnyFieldOf<ByPrefix, ByPrefixes, ByRange, ByGranularRange,
                    AutomatonFilter, LevenshteinAutomatonFilter>(node);
}

LeafField RequiringLeafFieldOf(const Filter& node) {
  const auto leaf = AnyFieldOf<ByTerm, ByPhrase>(node);
  return field_limits::valid(leaf.field) ? leaf : ExpansionField(node);
}

bool IsNullMarker(DictRef dict) noexcept {
  return dict.member == DictMember::Nulls;
}

void AddAnchor(field_id field, DictRef dict,
               irs::containers::FlatHashSet<field_id>& out) {
  if (field_limits::valid(field) && !IsNullMarker(dict)) {
    out.insert(field);
  }
}

void CollectAnchors(const Filter& node,
                    irs::containers::FlatHashSet<field_id>& out);

void CollectBucketAnchors(const BooleanFilter& node,
                          irs::containers::FlatHashSet<field_id>& out) {
  const auto& must = node.Bucket(Occur::Must);
  for (const auto& term : must.terms) {
    AddAnchor(term.field, term.dict, out);
  }
  for (const auto& child : must.filters) {
    CollectAnchors(*child, out);
  }

  const auto& should = node.Bucket(Occur::Should);
  if (node.MinShouldMatch() < 1 || should.empty()) {
    return;
  }
  irs::containers::FlatHashSet<field_id> common;
  irs::containers::FlatHashSet<field_id> branch;
  bool first = true;
  const auto fold = [&](auto&& collect) {
    if (!first && common.empty()) {
      return;
    }
    branch.clear();
    collect(branch);
    if (first) {
      first = false;
      common.swap(branch);
      return;
    }
    absl::erase_if(
      common, [&](const field_id field) { return !branch.contains(field); });
  };
  for (const auto& term : should.terms) {
    fold([&](auto& b) { AddAnchor(term.field, term.dict, b); });
  }
  for (const auto& child : should.filters) {
    fold([&](auto& b) { CollectAnchors(*child, b); });
  }
  out.insert(common.begin(), common.end());
}

void CollectAnchors(const Filter& node,
                    irs::containers::FlatHashSet<field_id>& out) {
  if (node.type() == Type<BooleanFilter>::id()) {
    CollectBucketAnchors(irs::utils::downCast<BooleanFilter>(node), out);
    return;
  }
  const auto leaf = RequiringLeafFieldOf(node);
  AddAnchor(leaf.field, leaf.dict, out);
}

}  // namespace

bool BooleanNullMarkerRule::Apply(Filter::ptr& slot, const OptimizeContext&) {
  auto& node = irs::utils::downCast<BooleanFilter>(*slot);
  auto& excluded = node.Bucket(Occur::MustNot);
  if (excluded.empty()) {
    return false;
  }
  irs::containers::FlatHashSet<field_id> anchors;
  bool ready = false;
  const auto vacuous = [&](field_id field, DictRef dict) {
    if (!IsNullMarker(dict) || !field_limits::valid(field)) {
      return false;
    }
    if (!ready) {
      ready = true;
      CollectBucketAnchors(node, anchors);
    }
    return anchors.contains(field);
  };

  const auto before = excluded.size();
  std::erase_if(excluded.terms, [&](const TermClause& clause) {
    return vacuous(clause.field, clause.dict);
  });
  std::erase_if(excluded.filters, [&](const Filter::ptr& child) {
    const auto leaf = RequiringLeafFieldOf(*child);
    return vacuous(leaf.field, leaf.dict);
  });
  return excluded.size() != before;
}

bool BooleanFlattenRule::Apply(Filter::ptr& slot, const OptimizeContext& ctx) {
  auto& node = irs::utils::downCast<BooleanFilter>(*slot);

  const auto dissolves = [&](Occur occur, const BooleanFilter& nested) {
    switch (occur) {
      case Occur::Must:
        return IsConjunction(nested) ||
               (node.MinShouldMatch() == 0 && nested.MinShouldMatch() == 0 &&
                nested.Size(Occur::Must) != 0);
      case Occur::Should:
        return node.MinShouldMatch() == 1 && IsDisjunction(nested);
      case Occur::MustNot:
        return IsDisjunction(nested) || IsNegation(nested);
    }
    SDB_UNREACHABLE();
  };

  absl::InlinedVector<std::pair<Occur, Filter::ptr>, 4> nested;
  for (const auto occur : kAllOccur) {
    for (auto& child : node.Bucket(occur).filters) {
      const auto* inner = AsNested(*child, node, occur, ctx);
      if (inner != nullptr && dissolves(occur, *inner)) {
        nested.emplace_back(occur, std::move(child));
      }
    }
  }
  if (nested.empty()) {
    return false;
  }
  for (const auto occur : kAllOccur) {
    std::erase_if(node.Bucket(occur).filters,
                  [](const Filter::ptr& child) { return child == nullptr; });
  }

  for (auto& [occur, child] : nested) {
    auto& inner = irs::utils::downCast<BooleanFilter>(*child);
    PushDown(inner);
    if (occur == Occur::Should) {
      MoveClauses(node, Occur::Should, inner.Bucket(Occur::Should));
      continue;
    }
    if (occur == Occur::Must) {
      MoveClauses(node, Occur::Must, inner.Bucket(Occur::Must));
      MoveClauses(node, Occur::MustNot, inner.Bucket(Occur::MustNot));
      MoveClauses(node, Occur::Should, inner.Bucket(Occur::Should));
      continue;
    }
    if (IsDisjunction(inner)) {
      MoveClauses(node, Occur::MustNot, inner.Bucket(Occur::Should));
      continue;
    }
    auto& excluded = inner.Bucket(Occur::MustNot);
    if (excluded.size() == 1) {
      MoveClauses(node, Occur::Must, excluded);
      continue;
    }
    inner.Bucket(Occur::Should) = std::exchange(excluded, Clauses{});
    inner.SetMinShouldMatch(1);
    node.Add(std::move(child), Occur::Must);
  }
  return true;
}

bool BooleanSingleClauseRule::Apply(Filter::ptr& slot,
                                    const OptimizeContext& ctx) {
  auto& node = irs::utils::downCast<BooleanFilter>(*slot);
  if (node.Size(Occur::MustNot) != 0) {
    return false;
  }
  const auto must = node.Size(Occur::Must);
  const auto should = node.Size(Occur::Should);
  Occur occur;
  if (must == 1 && should == 0) {
    occur = Occur::Must;
  } else if (must == 0 && should == 1 && node.MinShouldMatch() == 1) {
    occur = Occur::Should;
  } else {
    return false;
  }

  auto& bucket = node.Bucket(occur);
  if (!bucket.terms.empty()) {
    auto& clause = bucket.terms.front();
    auto by_term = std::make_unique<ByTerm>();
    *by_term->mutable_field_id() = clause.field;
    *by_term->mutable_dict() = clause.dict;
    by_term->mutable_options()->term = std::move(clause.term);
    by_term->SetBoost(node.GetBoost() * clause.boost);
    by_term->SetScorer(ResolveScorer(clause.scorer, node.GetScorer()));
    slot = std::move(by_term);
    return true;
  }
  auto& child = *bucket.filters.front();
  FoldBoost(child, node.GetBoost(), ctx.scored);
  child.SetScorer(ResolveScorer(child.GetScorer(), node.GetScorer()));
  slot = std::move(bucket.filters.front());
  return true;
}

namespace {

struct OrAcceptorFusionRule {
  static constexpr std::string_view kName = "or_acceptor_fusion";
  static constexpr std::array kTargets{Type<BooleanFilter>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);

 private:
  struct AcceptorInfo {
    field_id field;
    DictRef dict;
    score_t boost;
    std::optional<ScoreMergeType> merge;
  };

  static std::optional<AcceptorInfo> InfoOf(const Filter& child);
  static bool AppendParts(bstring& key, const Filter& child);
};

struct AndAcceptorFusionRule {
  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);

 private:
  struct Operand {
    field_id field;
    DictRef dict;
    bstring pattern;
    TermBounds bounds;
    TermAcceptorSource::ptr exact;
    std::shared_ptr<const LevenshteinAcceptor> fuzzy;
  };

  static std::optional<Operand> OperandOf(const TermClause& term);
  static std::optional<Operand> OperandOf(const Filter& child);
};

inline constexpr size_t kTermRank = 0;
inline constexpr size_t kLiteralsRank = 1;
inline constexpr size_t kPatternRank = 2;
inline constexpr size_t kRangeRank = 3;

bool IsAlternation(const BooleanFilter& node) noexcept {
  return node.MinShouldMatch() == 1 && node.Size(Occur::Must) == 0 &&
         node.Size(Occur::MustNot) == 0;
}

bool IsAllRequired(const BooleanFilter& node) noexcept {
  return node.MinShouldMatch() == 0 && node.Size(Occur::Should) == 0;
}

size_t DriverRank(const Filter& filter) noexcept {
  const auto type = filter.type();
  if (type == Type<ByTerm>::id()) {
    return kTermRank;
  }
  if (type == Type<AutomatonFilter>::id()) {
    const auto& source =
      irs::utils::downCast<AutomatonFilter>(filter).options().source;
    return source && source->Automaton() ? kPatternRank : kLiteralsRank;
  }
  if (type == Type<ByPrefix>::id() || type == Type<ByPrefixes>::id() ||
      type == Type<ByRange>::id()) {
    return kRangeRank;
  }
  return kRangeRank + 1;
}

}  // namespace

std::optional<OrAcceptorFusionRule::AcceptorInfo> OrAcceptorFusionRule::InfoOf(
  const Filter& child) {
  const auto info = [](const auto& filter) -> std::optional<AcceptorInfo> {
    std::optional<ScoreMergeType> merge;
    if constexpr (requires { filter.options().merge; }) {
      merge = filter.options().merge;
    }
    return AcceptorInfo{filter.field_id(), filter.dict(), filter.GetBoost(),
                        merge};
  };
  const auto type = child.type();
  if (type == Type<ByTerm>::id()) {
    return info(irs::utils::downCast<ByTerm>(child));
  }
  if (type == Type<ByPrefix>::id()) {
    return info(irs::utils::downCast<ByPrefix>(child));
  }
  if (type == Type<ByWildcard>::id()) {
    return info(irs::utils::downCast<ByWildcard>(child));
  }
  if (type == Type<ByRegexp>::id()) {
    return info(irs::utils::downCast<ByRegexp>(child));
  }
  if (type == Type<AutomatonFilter>::id()) {
    return info(irs::utils::downCast<AutomatonFilter>(child));
  }
  return std::nullopt;
}

bool OrAcceptorFusionRule::AppendParts(bstring& key, const Filter& child) {
  using Kind = RegexpAcceptor::PartKind;
  const auto part = [&key](Kind kind) {
    return [&key, kind](bytes_view pattern) {
      AppendUnionPart(key, kind, pattern);
      return true;
    };
  };
  const auto type = child.type();
  if (type == Type<ByTerm>::id()) {
    return part(Kind::Term)(irs::utils::downCast<ByTerm>(child).options().term);
  }
  if (type == Type<ByPrefix>::id()) {
    return part(Kind::Prefix)(
      irs::utils::downCast<ByPrefix>(child).options().term);
  }
  bstring buf;
  if (type == Type<ByWildcard>::id()) {
    const auto& options = irs::utils::downCast<ByWildcard>(child).options();
    return ExecuteWildcard(
      buf, options.term, options.bytes, part(Kind::Term), part(Kind::Prefix),
      part(options.bytes ? Kind::WildcardBytes : Kind::Wildcard));
  }
  if (type == Type<AutomatonFilter>::id()) {
    const auto& options =
      irs::utils::downCast<AutomatonFilter>(child).options();
    switch (options.kind) {
      case PatternKind::RegexpPerl:
        return part(Kind::Perl)(options.pattern);
      case PatternKind::RegexpPosixEre:
        return part(Kind::PosixEre)(options.pattern);
      case PatternKind::Wildcard:
        return part(Kind::Wildcard)(options.pattern);
      case PatternKind::RegexpPerlBytes:
        return part(Kind::PerlBytes)(options.pattern);
      case PatternKind::RegexpPosixEreBytes:
        return part(Kind::PosixEreBytes)(options.pattern);
      case PatternKind::WildcardBytes:
        return part(Kind::WildcardBytes)(options.pattern);
      case PatternKind::Union:
        key += options.pattern;
        return true;
      case PatternKind::Fused:
        return false;
    }
    return false;
  }
  SDB_ASSERT(type == Type<ByRegexp>::id());
  const auto& options = irs::utils::downCast<ByRegexp>(child).options();
  const auto kind = options.syntax == RegexpSyntax::Perl
                      ? (options.bytes ? Kind::PerlBytes : Kind::Perl)
                      : (options.bytes ? Kind::PosixEreBytes : Kind::PosixEre);
  return ExecuteRegexp(buf, options.pattern, options.syntax, part(Kind::Term),
                       part(Kind::Prefix), part(kind));
}

bool OrAcceptorFusionRule::Apply(Filter::ptr& slot,
                                 const OptimizeContext& ctx) {
  auto& node = irs::utils::downCast<BooleanFilter>(*slot);
  const auto count = node.Size(Occur::Should);
  if (count < 2 || !IsAlternation(node)) {
    return false;
  }
  const bool scores = !ScoreIsIgnored(node, ctx);
  if (scores && node.MergeType() != ScoreMergeType::Max) {
    return false;
  }
  const auto terms = node.Terms(Occur::Should);
  const auto filters = node.Filters(Occur::Should);

  field_id field;
  DictRef dict;
  score_t boost;
  const Scorer* scorer;
  if (!terms.empty()) {
    field = terms.front().field;
    dict = terms.front().dict;
    boost = terms.front().boost;
    scorer = terms.front().scorer;
  } else if (const auto head = InfoOf(*filters.front()); head) {
    field = head->field;
    dict = head->dict;
    boost = head->boost;
    scorer = filters.front()->GetScorer();
  } else {
    return false;
  }

  size_t seekable = terms.size();
  for (const auto& term : terms) {
    if (term.field != field || term.dict != dict ||
        (scores && term.scorer != scorer)) {
      return false;
    }
    if (scores && term.boost != boost) {
      return false;
    }
  }
  for (const auto& child : filters) {
    const auto info = InfoOf(*child);
    if (!info || info->field != field || info->dict != dict ||
        (scores && child->GetScorer() != scorer)) {
      return false;
    }
    if (scores && (info->boost != boost ||
                   (info->merge && *info->merge != node.MergeType()))) {
      return false;
    }
    seekable += child->type() == Type<ByPrefix>::id();
  }
  if (filters.empty()) {
    return false;
  }
  if (seekable == count && !ctx.fuse_seekable_acceptors) {
    return false;
  }

  bstring key;
  for (const auto& term : terms) {
    AppendUnionPart(key, RegexpAcceptor::PartKind::Term, term.term);
  }
  for (const auto& child : filters) {
    if (!AppendParts(key, *child)) {
      return false;
    }
  }
  AutomatonOptions options{key, PatternKind::Union};
  if (!options.source->ok()) {
    return false;
  }
  if (scores) {
    options.merge = node.MergeType();
  }
  auto fused = std::make_unique<AutomatonFilter>();
  *fused->mutable_field_id() = field;
  *fused->mutable_dict() = dict;
  *fused->mutable_options() = std::move(options);
  fused->SetBoost(scores ? node.GetBoost() * boost : node.GetBoost());
  fused->SetScorer(scorer);
  slot = std::move(fused);
  return true;
}

std::optional<AndAcceptorFusionRule::Operand> AndAcceptorFusionRule::OperandOf(
  const TermClause& term) {
  return Operand{term.field, term.dict, term.term,
                 TermBounds{term.term, AfterKey(term.term)}, nullptr};
}

std::optional<AndAcceptorFusionRule::Operand> AndAcceptorFusionRule::OperandOf(
  const Filter& child) {
  const auto leaf = RequiringLeafFieldOf(child);
  const auto type = child.type();
  if (type == Type<ByTerm>::id()) {
    const auto& filter = irs::utils::downCast<ByTerm>(child);
    const auto& term = filter.options().term;
    return Operand{filter.field_id(), leaf.dict, term,
                   TermBounds{term, AfterKey(term)}, nullptr};
  }
  if (type == Type<ByPrefix>::id()) {
    const auto& filter = irs::utils::downCast<ByPrefix>(child);
    const auto& prefix = filter.options().term;
    auto pattern = prefix;
    pattern += static_cast<byte_type>('%');
    return Operand{filter.field_id(), leaf.dict, std::move(pattern),
                   TermBounds{prefix, UpperBoundOf(prefix)}, nullptr};
  }
  if (type == Type<ByRange>::id()) {
    const auto& filter = irs::utils::downCast<ByRange>(child);
    const auto& range = filter.options().range;
    bstring pattern;
    pattern += static_cast<byte_type>(
      range.min_type == BoundType::Exclusive ? '(' : '[');
    pattern += range.min;
    pattern += static_cast<byte_type>('.');
    pattern += static_cast<byte_type>('.');
    pattern += range.max;
    pattern += static_cast<byte_type>(
      range.max_type == BoundType::Exclusive ? ')' : ']');
    TermBounds bounds;
    if (range.min_type != BoundType::Unbounded) {
      bounds.lower = range.min;
    }
    if (range.max_type != BoundType::Unbounded) {
      bounds.upper = range.max;
      if (range.max_type == BoundType::Inclusive) {
        bounds.upper += byte_type{0};
      }
    }
    return Operand{filter.field_id(), leaf.dict, std::move(pattern),
                   std::move(bounds), nullptr};
  }
  if (type == Type<AutomatonFilter>::id()) {
    const auto& filter = irs::utils::downCast<AutomatonFilter>(child);
    const auto& options = filter.options();
    if (!options.source) {
      return std::nullopt;
    }
    return Operand{filter.field_id(), leaf.dict, options.pattern, TermBounds{},
                   options.source};
  }
  if (type == Type<LevenshteinAutomatonFilter>::id()) {
    const auto& filter =
      irs::utils::downCast<LevenshteinAutomatonFilter>(child);
    const auto& options = filter.options();
    SDB_ASSERT(options.parametric);
    if (options.starts_with) {
      return std::nullopt;
    }
    auto pattern = options.target;
    pattern += static_cast<byte_type>('~');
    const auto prefix = options.parametric->LowerBound();
    return Operand{filter.field_id(),
                   leaf.dict,
                   std::move(pattern),
                   TermBounds{bstring{prefix}, UpperBoundOf(prefix)},
                   nullptr,
                   options.parametric};
  }
  return std::nullopt;
}

bool AndAcceptorFusionRule::Apply(Filter::ptr& slot,
                                  const OptimizeContext& ctx) {
  if (!ctx.fuse_acceptor_intersections) {
    return false;
  }
  auto& node = irs::utils::downCast<BooleanFilter>(*slot);
  if (!ScoreIsIgnored(node, ctx)) {
    return false;
  }
  if (node.Size(Occur::Must) < 2 || !IsAllRequired(node)) {
    return false;
  }
  auto& must = node.Bucket(Occur::Must);

  const auto term_count = must.terms.size();
  const auto is_term = [&](size_t index) { return index < term_count; };
  const auto operand_of = [&](size_t index) -> std::optional<Operand> {
    if (!is_term(index)) {
      return OperandOf(*must.filters[index - term_count]);
    }
    return OperandOf(must.terms[index]);
  };

  absl::InlinedVector<size_t, 8> ranks;
  absl::InlinedVector<size_t, 8> order;
  ranks.reserve(must.size());
  order.reserve(must.size());
  for (size_t i = 0; i < must.size(); ++i) {
    ranks.emplace_back(is_term(i) ? kTermRank
                                  : DriverRank(*must.filters[i - term_count]));
    order.emplace_back(i);
  }
  absl::c_stable_sort(
    order, [&](size_t lhs, size_t rhs) { return ranks[lhs] < ranks[rhs]; });
  if (!is_term(order.front()) &&
      must.filters[order.front() - term_count]->type() ==
        Type<LevenshteinAutomatonFilter>::id()) {
    return false;
  }
  auto driver = operand_of(order.front());
  if (!driver) {
    return false;
  }

  const auto driver_rank = ranks[order.front()];
  const bool walks = driver_rank >= kPatternRank;
  auto pattern = std::move(driver->pattern);
  auto bounds = std::move(driver->bounds);
  auto exact = std::move(driver->exact);
  absl::InlinedVector<std::shared_ptr<const RegexpAcceptor>,
                      RegexpConjunction::kMaxPatterns>
    patterns;
  if (driver_rank == kPatternRank) {
    patterns.emplace_back(exact->Automaton());
  }
  std::shared_ptr<const LevenshteinAcceptor> fuzzy;
  absl::InlinedVector<size_t, 8> checked;
  absl::InlinedVector<size_t, 8> joined;
  for (const auto index : std::span{order}.subspan(1)) {
    auto operand = operand_of(index);
    if (!operand || operand->field != driver->field ||
        operand->dict != driver->dict) {
      continue;
    }
    pattern += static_cast<byte_type>('&');
    pattern += operand->pattern;
    if (bounds.lower < operand->bounds.lower) {
      bounds.lower = std::move(operand->bounds.lower);
    }
    if (!operand->bounds.upper.empty() &&
        (bounds.upper.empty() || operand->bounds.upper < bounds.upper)) {
      bounds.upper = std::move(operand->bounds.upper);
    }
    if (walks) {
      if (auto automaton =
            operand->exact ? operand->exact->Automaton() : nullptr;
          automaton && patterns.size() != RegexpConjunction::kMaxPatterns) {
        patterns.emplace_back(std::move(automaton));
        joined.emplace_back(index);
        continue;
      }
      if (operand->fuzzy && !fuzzy) {
        fuzzy = std::move(operand->fuzzy);
        joined.emplace_back(index);
        continue;
      }
    }
    checked.emplace_back(index);
  }
  if (checked.empty() && joined.empty()) {
    return false;
  }

  if (exact) {
    joined.emplace_back(order.front());
  } else {
    checked.emplace_back(order.front());
  }
  if (patterns.size() > 1 || fuzzy) {
    exact = MakeJointSource(patterns, std::move(fuzzy));
  }
  Filter::ptr residual;
  if (!checked.empty()) {
    auto conjunction = std::make_unique<BooleanFilter>();
    for (const auto index : checked) {
      if (is_term(index)) {
        conjunction->Add(std::move(must.terms[index]), Occur::Must);
      } else {
        conjunction->Add(std::move(must.filters[index - term_count]),
                         Occur::Must);
      }
    }
    residual = std::move(conjunction);
  }

  auto fused_filter = std::make_unique<AutomatonFilter>();
  *fused_filter->mutable_field_id() = driver->field;
  *fused_filter->mutable_dict() = driver->dict;
  *fused_filter->mutable_options() = AutomatonOptions{
    pattern, MakeConjunctionSource(std::move(exact), std::move(bounds),
                                   std::move(residual))};

  std::vector<bool> dead(must.size(), false);
  for (const auto index : checked) {
    dead[index] = true;
  }
  for (const auto index : joined) {
    dead[index] = true;
  }
  auto terms_out = must.terms.begin();
  for (size_t i = 0; i != term_count; ++i) {
    if (!dead[i]) {
      if (terms_out != must.terms.begin() + static_cast<ptrdiff_t>(i)) {
        *terms_out = std::move(must.terms[i]);
      }
      ++terms_out;
    }
  }
  must.terms.erase(terms_out, must.terms.end());
  auto filters_out = must.filters.begin();
  for (size_t i = 0; i != must.filters.size(); ++i) {
    if (!dead[term_count + i]) {
      if (filters_out != must.filters.begin() + static_cast<ptrdiff_t>(i)) {
        *filters_out = std::move(must.filters[i]);
      }
      ++filters_out;
    }
  }
  must.filters.erase(filters_out, must.filters.end());

  if (must.empty() && node.Size(Occur::MustNot) == 0) {
    slot = std::move(fused_filter);
    return true;
  }
  node.Add(Filter::ptr{std::move(fused_filter)}, Occur::Must);
  return true;
}

namespace {

bool AddMember(CountTerms& out, LeafField leaf,
               CountTerms::Multiplicity count) {
  using enum CountTerms::Multiplicity;
  if (!field_limits::valid(leaf.field)) {
    return false;
  }
  auto& member = out.members[static_cast<size_t>(leaf.dict.member)];
  if (!field_limits::valid(out.field)) {
    out.field = leaf.field;
    out.layout = leaf.dict.layout;
  } else if (out.field != leaf.field || out.layout != leaf.dict.layout ||
             (IsList(out.layout) && member == None)) {
    return false;
  }
  member = member == None ? count : Many;
  return true;
}

bool AddExpansion(CountTerms& out, const Filter& filter, LeafField leaf) {
  using enum CountTerms::Multiplicity;
  const auto type = filter.type();
  out.split_for_output &= type == Type<ByGranularRange>::id();
  if (type == Type<LevenshteinAutomatonFilter>::id()) {
    const auto& options =
      irs::utils::downCast<LevenshteinAutomatonFilter>(filter).options();
    if (options.max_terms == 1 && !options.with_ties) {
      return AddMember(out, leaf, One);
    }
  }
  return AddMember(out, leaf, Many);
}

TermBounds ExpansionBounds(const Filter& filter) {
  if (filter.type() == Type<ByPrefix>::id()) {
    const auto& prefix = irs::utils::downCast<ByPrefix>(filter).options().term;
    return {prefix, UpperBoundOf(prefix)};
  }
  if (filter.type() == Type<ByRange>::id()) {
    const auto& range = irs::utils::downCast<ByRange>(filter).options().range;
    return {RangeLower(range.min, range.min_type),
            RangeUpper(range.max, range.max_type)};
  }
  return {};
}

std::optional<CountTerms> AnalyzeClauses(const BooleanFilter& node,
                                         Occur occur) {
  using enum CountTerms::Multiplicity;
  const auto& clauses = node.Bucket(occur);
  SDB_ASSERT(!clauses.empty());
  if (clauses.size() == 1) {
    return clauses.filters.empty() ? CountTerms{}
                                   : AnalyzeCount(*clauses.filters.front());
  }
  if (occur == Occur::Must && !clauses.filters.empty()) {
    return std::nullopt;
  }
  CountTerms out{.split_for_output = occur != Occur::Must};
  const auto terms = node.Terms(occur);
  for (auto rest = terms; !rest.empty();) {
    const auto& first = rest.front();
    const auto end =
      SameField(first, rest.back())
        ? rest.end()
        : absl::c_partition_point(rest, [&](const TermClause& term) {
            return SameField(first, term);
          });
    const auto size = static_cast<size_t>(end - rest.begin());
    if (!AddMember(out, {first.field, first.dict}, size == 1 ? One : Many)) {
      return std::nullopt;
    }
    rest = rest.subspan(size);
  }
  if (clauses.filters.empty()) {
    return out;
  }
  struct Span {
    DictRef dict;
    TermBounds bounds;
  };
  absl::InlinedVector<Span, 4> spans;
  spans.reserve(clauses.filters.size());
  for (const auto& child : clauses.filters) {
    const auto leaf = ExpansionField(*child);
    if (!AddExpansion(out, *child, leaf)) {
      return std::nullopt;
    }
    auto bounds = ExpansionBounds(*child);
    const auto it = absl::c_lower_bound(
      terms, bounds.lower, [&](const TermClause& term, const bstring& lower) {
        return std::tie(term.dict, term.term) < std::tie(leaf.dict, lower);
      });
    if (it != terms.end() && it->dict == leaf.dict &&
        (bounds.upper.empty() || it->term < bounds.upper)) {
      return std::nullopt;
    }
    spans.emplace_back(leaf.dict, std::move(bounds));
  }
  absl::c_sort(spans, [](const Span& a, const Span& b) {
    return std::tie(a.dict, a.bounds.lower) < std::tie(b.dict, b.bounds.lower);
  });
  for (size_t i = 1; i < spans.size(); ++i) {
    const auto& prev = spans[i - 1];
    if (prev.dict == spans[i].dict &&
        (prev.bounds.upper.empty() ||
         prev.bounds.upper > spans[i].bounds.lower)) {
      return std::nullopt;
    }
  }
  return out;
}

}  // namespace

std::optional<CountTerms> AnalyzeCount(const Filter& filter) {
  const auto type = filter.type();
  if (IsEmptyFilter(filter) || type == Type<ByTerm>::id()) {
    return CountTerms{};
  }
  if (IsAllDocs(filter)) {
    return CountTerms{.split_for_output = true};
  }
  if (type == Type<BooleanFilter>::id()) {
    const auto& node = irs::utils::downCast<BooleanFilter>(filter);
    if (IsDisjunction(node)) {
      return AnalyzeClauses(node, Occur::Should);
    }
    if (!IsConjunction(node)) {
      return std::nullopt;
    }
    const auto& must = node.Bucket(Occur::Must);
    const auto& excluded = node.Bucket(Occur::MustNot);
    if (excluded.empty()) {
      return AnalyzeClauses(node, Occur::Must);
    }
    if (must.size() != 1 || must.filters.empty() ||
        !IsAllDocs(*must.filters.front())) {
      return std::nullopt;
    }
    auto result = AnalyzeClauses(node, Occur::MustNot);
    if (result) {
      result->split_for_output = true;
    }
    return result;
  }
  CountTerms out{.split_for_output = true};
  if (!AddExpansion(out, filter, ExpansionField(filter))) {
    return std::nullopt;
  }
  return out;
}

bool CountsFromTerms(const CountTerms& terms, const SegmentView& segment) {
  using enum CountTerms::Multiplicity;
  if (!field_limits::valid(terms.field)) {
    return true;
  }
  bool disjoint = true;
  auto selected = None;
  for (const auto* reader : segment.Fields(terms.field)) {
    const auto dict = reader->meta().dict;
    const auto count = terms.members[static_cast<size_t>(dict.member)];
    if (dict.layout == terms.layout && count != None) {
      selected = selected == None ? count : Many;
      disjoint &= reader->single_valued;
    }
  }
  return selected != Many || disjoint;
}

size_t AcceptorRank(const Filter& filter) noexcept {
  const auto type = filter.type();
  if (type == Type<ByTerm>::id()) {
    return kTermRank;
  }
  if (type == Type<ByPrefix>::id() || type == Type<ByPrefixes>::id() ||
      type == Type<ByRange>::id()) {
    return 2;
  }
  if (type == Type<AutomatonFilter>::id() ||
      type == Type<LevenshteinAutomatonFilter>::id()) {
    return 3;
  }
  return 4;
}

void FuseConjunctions(Filter::ptr& root, const OptimizeContext& ctx) {
  if (!root || !ctx.fuse_acceptor_intersections) {
    return;
  }
  auto negated_ctx = ctx;
  negated_ctx.scored = false;
  TraverseFilter(root, [&](Filter::ptr& slot, bool negated) {
    if (slot->type() == Type<BooleanFilter>::id()) {
      AndAcceptorFusionRule::Apply(slot, negated ? negated_ctx : ctx);
    }
  });
}

void InitBooleanNormalizeTerms() { RegisterRule<BooleanNormalizeTermsRule>(); }

void InitBooleanMinShouldMatch() { RegisterRule<BooleanMinShouldMatchRule>(); }

void InitBooleanAbsorb() { RegisterRule<BooleanAbsorbRule>(); }

void InitBooleanDedup() { RegisterRule<BooleanDedupRule>(); }

void InitBooleanNullMarker() { RegisterRule<BooleanNullMarkerRule>(); }

void InitBooleanFlatten() { RegisterRule<BooleanFlattenRule>(); }

void InitBooleanSingleClause() { RegisterRule<BooleanSingleClauseRule>(); }

void InitOrAcceptorFusion() { RegisterRule<OrAcceptorFusionRule>(); }

}  // namespace irs::optimizer
