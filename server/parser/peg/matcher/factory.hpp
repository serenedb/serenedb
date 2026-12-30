////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <queue>

#include "iresearch/utils/containers/string_map_set.hpp"
#include "server/parser/peg/matcher/choice.hpp"
#include "server/parser/peg/matcher/keyword.hpp"
#include "server/parser/peg/matcher/list_matcher.hpp"
#include "server/parser/peg/matcher/optional.hpp"
#include "server/parser/peg/matcher/repeat.hpp"

namespace duckdb {

struct PEGExpression;
class MatcherFactory;
struct CompiledGrammarRule;

using compiled_rules_map_t =
  case_insensitive_map_t<std::unique_ptr<CompiledGrammarRule>>;

//! Class for building matchers
class MatcherFactory {
 private:
  struct MatcherConstructionState {
    void Register(string_t rule_name) { unconstructed.insert(rule_name); }
    void Schedule(string_t rule_name);
    bool Begin(string_t rule_name) { return unconstructed.erase(rule_name); }
    bool HasScheduled() const { return !pending.empty(); }
    string_t TakeNext();

   private:
    string_set_t unconstructed;
    string_set_t scheduled;
    std::queue<string_t> pending;
  };

 public:
  MatcherFactory(MatcherAllocator& allocator, const ParsedGrammar& grammar_p,
                 const compiled_rules_map_t& rules,
                 const PEGKeywordHelper& keyword_helper_p,
                 terminal_rule_overrides_t terminal_rule_overrides_p)
    : allocator(allocator),
      grammar(grammar_p),
      rules(rules),
      keyword_helper(keyword_helper_p),
      terminal_rule_overrides(std::move(terminal_rule_overrides_p)) {}
  virtual ~MatcherFactory() = default;

 public:
  Matcher& CreateRootMatcher(const std::string& root_rule);

 protected:
  // Base primitives
  KeywordMatcher& Keyword(std::string_view keyword) const;
  ListMatcher& List(
    std::vector<std::reference_wrapper<Matcher>> matchers = {}) const;
  ChoiceMatcher& Choice(
    std::vector<std::reference_wrapper<Matcher>>&& matchers) const;
  OptionalMatcher& Optional(Matcher& matcher) const;
  RepeatMatcher& Repeat(Matcher& matcher) const;

  void AddKeywordOverride(const char* name, KeywordInfo info) {
    keyword_overrides.emplace(name, info);
  }
  void AddRuleOverride(const char* name, std::unique_ptr<Matcher>&& matcher_p);
  void AddPackratMemoizedRule(const char* name) {
    packrat_memoized_rules.insert(name);
  }
  void SuppressSuggestions(const char* name) {
    no_suggestion_rules.insert(name);
  }
  Matcher& CreateMatcher(string_t rule_name);
  Matcher& CreateMatcher(
    string_t rule_name,
    std::vector<std::reference_wrapper<Matcher>>& parameters);
  Matcher& CreateMatcher(
    const PEGExpression& expression, const string_map_t<idx_t>& parameter_map,
    std::vector<std::reference_wrapper<Matcher>>& parameters);

 private:
  optional_ptr<const CompiledGrammarRule> GetRule(std::string_view name) const;

 private:
  MatcherAllocator& allocator;
  const ParsedGrammar& grammar;
  const compiled_rules_map_t& rules;
  const PEGKeywordHelper& keyword_helper;
  //! Keeps terminal rule names alive while the matcher graph is constructed.
  terminal_rule_overrides_t terminal_rule_overrides;
  string_map_t<std::reference_wrapper<Matcher>> matchers;
  MatcherConstructionState construction_state;
  mutable case_insensitive_map_t<std::reference_wrapper<KeywordMatcher>>
    keywords;
  case_insensitive_map_t<KeywordInfo> keyword_overrides;
  string_set_t no_suggestion_rules;
  string_set_t packrat_memoized_rules;
};

}  // namespace duckdb
