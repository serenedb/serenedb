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

#include <memory>

#include "iresearch/search/filters/automaton.hpp"
#include "iresearch/search/filters/prefix.hpp"
#include "iresearch/search/filters/regexp.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/filters/wildcard.hpp"
#include "iresearch/search/terms/acceptor.hpp"
#include "iresearch/search/terms/pattern_cache.hpp"

namespace irs {

struct FieldTarget {
  field_id id;
  DictRef dict;
  score_t boost;
  const Scorer* scorer = nullptr;
  ScoreMergeType merge = ScoreMergeType::Max;

  template<typename Filter>
  std::unique_ptr<Filter> Make() const {
    auto filter = std::make_unique<Filter>();
    *filter->mutable_field_id() = id;
    *filter->mutable_dict() = dict;
    filter->SetBoost(boost);
    if (scorer != nullptr) {
      filter->SetScorer(scorer);
    }
    return filter;
  }

  Filter::ptr Term(bytes_view term) const {
    auto filter = Make<ByTerm>();
    filter->mutable_options()->term = term;
    return filter;
  }

  Filter::ptr Prefix(bytes_view prefix) const {
    auto filter = Make<ByPrefix>();
    filter->mutable_options()->term = prefix;
    filter->mutable_options()->merge = merge;
    return filter;
  }

  Filter::ptr Automaton(bytes_view pattern, PatternKind kind) const {
    auto filter = Make<AutomatonFilter>();
    *filter->mutable_options() = AutomatonOptions{pattern, kind};
    filter->mutable_options()->merge = merge;
    return filter;
  }
};

template<typename Node>
FieldTarget TargetOf(const Node& node) noexcept {
  FieldTarget target{
    .id = node.field_id(),
    .dict = node.dict(),
    .boost = node.GetBoost(),
    .scorer = node.GetScorer(),
  };
  if constexpr (requires { node.options().merge; }) {
    target.merge = node.options().merge;
  }
  return target;
}

constexpr PatternKind PatternOf(const ByWildcardFilterOptions& options) {
  return WildcardPattern(options.bytes);
}

constexpr PatternKind PatternOf(const ByRegexpFilterOptions& options) {
  return RegexpPattern(options.syntax, options.bytes);
}

template<typename Node, typename Pattern>
Filter::ptr LowerPattern(const Node& node, Pattern&& on_pattern) {
  const auto target = TargetOf(node);
  bstring buf;
  return ExecutePattern(
    buf, node.options(), [&](bytes_view term) { return target.Term(term); },
    [&](bytes_view prefix) { return target.Prefix(prefix); },
    [&](bytes_view pattern) -> Filter::ptr {
      return on_pattern(target, pattern);
    });
}

template<typename Options>
TermPredicate::ptr CompilePattern(const Options& options) {
  bstring buf;
  return ExecutePattern(
    buf, options,
    [](bytes_view term) -> TermPredicate::ptr {
      return MakeTermPredicate(
        [term = bstring{term}](bytes_view key) { return key == term; });
    },
    [](bytes_view prefix) -> TermPredicate::ptr {
      return MakeTermPredicate([prefix = bstring{prefix}](bytes_view key) {
        return key.starts_with(prefix);
      });
    },
    [&](bytes_view pattern) -> TermPredicate::ptr {
      const auto source = MakePatternSource(pattern, PatternOf(options));
      return source->ok() ? source->Predicate() : nullptr;
    });
}

}  // namespace irs
