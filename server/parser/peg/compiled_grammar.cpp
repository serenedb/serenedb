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

#include "server/parser/peg/compiled_grammar.hpp"

#include <absl/strings/match.h>

#include "iresearch/utils/string/util.hpp"
#include "server/parser/peg/keywords/keywords.hpp"
#include "server/parser/peg/matcher/end_of_input.hpp"
#include "server/parser/peg/matcher/factory.hpp"
#include "server/parser/peg/matcher/identifier.hpp"
#include "server/parser/peg/matcher/number_literal.hpp"
#include "server/parser/peg/matcher/operator.hpp"
#include "server/parser/peg/matcher/string_literal.hpp"

namespace duckdb {

CompiledGrammar::CompiledGrammar(
  MatcherAllocator&& allocator_p,
  std::unique_ptr<PEGKeywordHelper>&& keyword_helper_p,
  std::unique_ptr<Tokenizer>&& tokenizer_p, compiled_rules_map_t&& rules_p,
  MatchProgram&& match_program_p)
  : allocator(std::move(allocator_p)),
    keyword_helper(std::move(keyword_helper_p)),
    tokenizer(std::move(tokenizer_p)),
    rules(std::move(rules_p)),
    match_program(std::move(match_program_p)) {}

static void ValidateParsedGrammarRoot(const ParsedGrammar& grammar) {
  if (!grammar.GetRule("TopLevelStatement")) {
    throw InvalidInputException(
      "Grammar is missing required root rule 'TopLevelStatement'");
  }
}

static void CheckReference(const ParsedGrammar& grammar,
                           const ParsedGrammarRule& parsed_rule,
                           const PEGExpression& expression) {
  do {
    if (expression.type != PEGExpression::Type::REFERENCE &&
        expression.type != PEGExpression::Type::FUNCTION_CALL) {
      break;
    }
    if (expression.type == PEGExpression::Type::REFERENCE &&
        parsed_rule.recipe.parameters.count(expression.text)) {
      break;
    }
    if (absl::EqualsIgnoreCase(expression.text.AsView(), "EndOfInput")) {
      break;
    }
    if (!grammar.GetRule(expression.text.AsView())) {
      throw InvalidInputException(
        "Grammar rule '%s' references missing rule '%s'", parsed_rule.name,
        expression.text.AsView());
    }
  } while (false);
  for (auto& child : expression.children) {
    CheckReference(grammar, parsed_rule, child);
  }
}

terminal_rule_overrides_t ParsedGrammar::BuildTerminalRuleOverrides(
  const PEGKeywordHelper& keyword_helper) const {
  terminal_rule_overrides_t overrides;
#include "server/parser/peg/compiled_grammar_overrides.gen.inc"

  AddTerminalRuleOverride(overrides, "EndOfInput",
                          std::make_unique<EndOfInputMatcher>());
  for (auto& callback : terminal_rule_override_callbacks) {
    callback(keyword_helper, overrides);
  }
  return overrides;
}

CompiledGrammar CompiledGrammar::Compile(ParsedGrammar& grammar) {
  ValidateParsedGrammarRoot(grammar);
  for (auto& entry : grammar.rules) {
    auto& parsed_rule = *entry.second;
    auto& expression = entry.second->recipe.expression;
    CheckReference(grammar, parsed_rule, expression);
  }

  auto keyword_helper = std::make_unique<PEGKeywordHelper>(grammar);
  auto tokenizer = std::make_unique<Tokenizer>(*keyword_helper);
  compiled_rules_map_t rules;
  rules.reserve(grammar.rules.size());
  for (auto& entry : grammar.rules) {
    auto& rule = *entry.second;
    rules.emplace(rule.name, std::make_unique<CompiledGrammarRule>(
                               rule.name, rule.transform, rule.collapsible));
  }

  MatcherAllocator allocator;
  auto terminal_rule_overrides =
    grammar.BuildTerminalRuleOverrides(*keyword_helper);
  MatcherFactory factory(allocator, grammar, rules, *keyword_helper,
                         std::move(terminal_rule_overrides));

  auto match_program =
    BuildMatchProgram(allocator, keyword_helper->GetLiteralTable(),
                      factory.CreateRootMatcher("TopLevelStatement"));

  return CompiledGrammar(std::move(allocator), std::move(keyword_helper),
                         std::move(tokenizer), std::move(rules),
                         std::move(match_program));
}

CompiledGrammar CompiledGrammar::Create() {
  auto grammar = ParsedGrammar::CreateDefault();
  return Compile(grammar);
}

const CompiledGrammar& CompiledGrammar::Base() {
  static const CompiledGrammar grammar = Create();
  return grammar;
}

}  // namespace duckdb
