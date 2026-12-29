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

#include "server/parser/peg/parsed_grammar.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/peg/inlined_grammar.hpp"
#include "server/parser/peg/matcher/matcher.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {

ParsedGrammar::ParsedGrammar(ParsedGrammar&& other) noexcept
  : rules(std::move(other.rules)),
    terminal_rule_override_callbacks(
      std::move(other.terminal_rule_override_callbacks)) {
  string_heap.Move(other.string_heap);
}

ParsedGrammar ParsedGrammar::Parse(const char* grammar) {
  PEGParser parser;
  parser.ParseRules(grammar);
  ParsedGrammar result;
  result.rules.reserve(parser.rules.size());
  for (auto& [name, rule] : parser.rules) {
    result.AddParsedRule(ParsedGrammarRule(name.GetString(), std::move(rule)));
  }
  return result;
}

ParsedGrammar ParsedGrammar::CreateDefault() {
  auto result = Parse(const_char_ptr_cast(INLINED_PEG_GRAMMAR));
  PEGTransformerFactory::RegisterDefaultTransforms(result);
  return result;
}

optional_ptr<const ParsedGrammarRule> ParsedGrammar::GetRule(
  std::string_view rule_name) const {
  auto entry = rules.find(rule_name);
  if (entry == rules.end()) {
    return nullptr;
  }
  return *entry->second;
}
ParsedGrammarRule& ParsedGrammar::GetMutableRule(std::string_view rule_name) {
  auto entry = rules.find(rule_name);
  if (entry == rules.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Grammar rule '", rule_name, "' does not exist"));
  }
  return *entry->second;
}

ParsedGrammarRule ParsedGrammar::ParseSingleRule(
  const std::string& rule_definition) {
  PEGParser parser;
  parser.ParseRules(rule_definition.c_str());
  if (parser.rules.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Expected exactly one PEG rule definition"));
  }
  auto& [name, rule] = parser.rules.front();
  return ParsedGrammarRule(name.GetString(), std::move(rule));
}

static void RegisterText(StringHeap& string_heap, PEGExpression& expression) {
  expression.text = string_heap.CopyString(expression.text);
  for (auto& child : expression.children) {
    RegisterText(string_heap, child);
  }
}

void ParsedGrammar::RegisterStrings(PEGRule& rule) {
  string_map_t<idx_t> parameters;
  for (auto& entry : rule.parameters) {
    parameters.emplace(string_heap.CopyString(entry.first), entry.second);
  }
  rule.parameters = std::move(parameters);
  RegisterText(string_heap, rule.expression);
}

void ParsedGrammar::AddParsedRule(ParsedGrammarRule rule) {
  RegisterStrings(rule.recipe);
  auto parsed = std::make_unique<ParsedGrammarRule>(std::move(rule));
  const auto& name = parsed->name;
  if (!rules.try_emplace(name, std::move(parsed)).second) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Grammar rule '", name, "' already exists"));
  }
}

void ParsedGrammar::AddRule(const std::string& rule_definition,
                            RuleTransform transform) {
  auto rule = ParseSingleRule(rule_definition);
  rule.transform = transform;
  AddParsedRule(std::move(rule));
}

void ParsedGrammar::ReplaceRule(const std::string& rule_definition,
                                RuleTransform transform) {
  auto rule = ParseSingleRule(rule_definition);
  auto entry = rules.find(rule.name);
  if (entry == rules.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Grammar rule '", rule.name, "' does not exist"));
  }
  RegisterStrings(rule.recipe);
  rule.transform = transform;
  entry->second = std::make_unique<ParsedGrammarRule>(std::move(rule));
}

void ParsedGrammar::SetTransform(std::string_view rule_name,
                                 RuleTransform transform, bool collapsible) {
  auto& rule = GetMutableRule(rule_name);
  rule.transform = transform;
  rule.collapsible = collapsible;
}

void ParsedGrammar::AddTerminalRuleOverride(
  const std::string& rule_name,
  terminal_rule_matcher_factory_t matcher_factory) {
  if (!matcher_factory) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Cannot add an empty terminal rule matcher factory for '",
              rule_name, "'"));
  }
  terminal_rule_override_callbacks.emplace_back(
    [rule_name, matcher_factory = std::move(matcher_factory)](
      const PEGKeywordHelper& keyword_helper,
      terminal_rule_overrides_t& overrides) {
      AddTerminalRuleOverride(overrides, rule_name,
                              matcher_factory(keyword_helper));
    });
}

void ParsedGrammar::AddTerminalRuleOverride(
  terminal_rule_overrides_t& overrides, const std::string& rule_name,
  std::unique_ptr<Matcher> matcher) {
  if (!matcher) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Cannot add an empty terminal rule override for '",
                            rule_name, "'"));
  }
  if (overrides.count(rule_name)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Terminal rule override for '", rule_name, "' already exists"));
  }
  overrides.emplace(rule_name, std::move(matcher));
}

}  // namespace duckdb
