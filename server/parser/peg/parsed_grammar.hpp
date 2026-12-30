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

#include <functional>

#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "server/parser/peg/parser.hpp"
#include "server/parser/peg/transformer/rule_transform.hpp"

namespace duckdb {

class PEGKeywordHelper;
class Matcher;

using terminal_rule_overrides_t =
  case_insensitive_map_t<std::unique_ptr<Matcher>>;
using terminal_rule_matcher_factory_t =
  std::function<std::unique_ptr<Matcher>(const PEGKeywordHelper&)>;
using terminal_rule_override_callback_t =
  std::function<void(const PEGKeywordHelper&, terminal_rule_overrides_t&)>;

struct ParsedGrammarRule {
  ParsedGrammarRule(std::string name_p, PEGRule recipe_p)
    : name(std::move(name_p)), recipe(std::move(recipe_p)) {}

  std::string name;
  PEGRule recipe;
  RuleTransform transform;
  //! See ParsedGrammar::SetTransform
  bool collapsible = false;
};

//! Mutable, owning representation of a PEG grammar before matcher compilation.
class ParsedGrammar {
 public:
  ParsedGrammar() = default;
  ParsedGrammar(ParsedGrammar&& other) noexcept;
  ParsedGrammar(const ParsedGrammar&) = delete;
  ParsedGrammar& operator=(const ParsedGrammar&) = delete;

  static ParsedGrammar Parse(const char* grammar);
  static ParsedGrammar CreateDefault();

  optional_ptr<const ParsedGrammarRule> GetRule(
    std::string_view rule_name) const;
  void AddRule(const std::string& rule_definition,
               RuleTransform transform = {});
  void ReplaceRule(const std::string& rule_definition,
                   RuleTransform transform = {});
  //! A collapsible transform promises to return its only child's result
  //! unchanged whenever the rule matched no other child with a result, such as
  //! a level of the operator precedence hierarchy that matched no tail. The
  //! matcher then skips building a result for the rule and the child is
  //! transformed as itself. Setting a new transform clears that promise unless
  //! the caller repeats it, since it is a property of the transform.
  void SetTransform(std::string_view rule_name, RuleTransform transform,
                    bool collapsible = false);
  void AddTerminalRuleOverride(const std::string& rule_name,
                               terminal_rule_matcher_factory_t matcher_factory);

 private:
  friend class MatcherFactory;
  friend class GrammarLiteralTable;
  friend struct CompiledGrammar;

  void AddParsedRule(ParsedGrammarRule rule);
  void RegisterStrings(PEGRule& rule);
  ParsedGrammarRule& GetMutableRule(std::string_view rule_name);
  static ParsedGrammarRule ParseSingleRule(const std::string& rule_definition);
  static void AddTerminalRuleOverride(terminal_rule_overrides_t& overrides,
                                      const std::string& rule_name,
                                      std::unique_ptr<Matcher> matcher);
  terminal_rule_overrides_t BuildTerminalRuleOverrides(
    const PEGKeywordHelper& keyword_helper) const;

  StringHeap string_heap;
  case_insensitive_map_t<std::unique_ptr<ParsedGrammarRule>> rules;
  std::vector<terminal_rule_override_callback_t>
    terminal_rule_override_callbacks;
};

//! Immutable semantic data referenced directly by matchers and parse results.
struct CompiledGrammarRule {
  CompiledGrammarRule(std::string name_p, RuleTransform transform_p,
                      bool collapsible_p)
    : transform(transform_p),
      name(std::move(name_p)),
      collapsible(collapsible_p) {}

  RuleTransform transform;
  std::string name;
  //! See ParsedGrammar::SetTransform
  bool collapsible;
};

}  // namespace duckdb
