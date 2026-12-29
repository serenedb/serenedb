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

#include "server/parser/peg/keywords/grammar_literal_table.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <algorithm>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/parser/peg/matcher/token.hpp"
#include "server/parser/peg/parsed_grammar.hpp"

namespace duckdb {

static uint32_t NextLiteralTableId() {
  static std::atomic<uint32_t> next_id{1};
  auto result = next_id.fetch_add(1, std::memory_order_relaxed);
  D_ASSERT(result != 0);
  return result;
}

GrammarLiteralTable::GrammarLiteralTable(
  const ParsedGrammar& grammar, std::span<const KeywordRule> keyword_rules)
  : cache_id(NextLiteralTableId()), literal_ids(INITIAL_SLOTS) {
  literals.reserve(INITIAL_SLOTS / 2);
  for (auto& entry : grammar.rules) {
    AddLiterals(entry.second->recipe.expression);
  }
  std::vector<std::string_view> active_rules;
  for (auto& keyword_rule : keyword_rules) {
    AddKeywords(grammar, keyword_rule, keyword_rule.name, active_rules);
  }
  for (auto& literal : literals) {
    max_literal_length =
      std::max<idx_t>(max_literal_length, literal.text.size());
    auto lower = static_cast<uint8_t>(absl::ascii_tolower(literal.text[0]));
    auto upper = static_cast<uint8_t>(absl::ascii_toupper(literal.text[0]));
    first_bytes[lower] = true;
    first_bytes[upper] = true;
    if (literal.text.size() == 1) {
      single_byte_literals[lower] = literal.info;
      single_byte_literals[upper] = literal.info;
    }
  }
}

void GrammarLiteralTable::AddLiterals(const PEGExpression& expression) {
  if (expression.type == PEGExpression::Type::LITERAL) {
    Add(expression.text.AsView());
  }
  for (auto& child : expression.children) {
    AddLiterals(child);
  }
}

void GrammarLiteralTable::AddKeywords(
  const ParsedGrammar& grammar, const KeywordRule& keyword_rule,
  std::string_view rule_name, std::vector<std::string_view>& active_rules) {
  if (absl::c_any_of(active_rules, [&](std::string_view name) {
        return absl::EqualsIgnoreCase(name, rule_name);
      })) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Keyword grammar rule '", keyword_rule.name,
              "' contains a recursive reference to rule '", rule_name, "'"));
  }
  auto rule = grammar.GetRule(rule_name);
  if (!rule) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("No registered data exists for keyword rule '", rule_name, "'"));
  }
  if (!rule->recipe.parameters.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Keyword grammar rule '", keyword_rule.name,
              "' references parameterized rule '", rule_name, "'"));
  }
  active_rules.push_back(rule_name);
  AddKeywords(grammar, keyword_rule, rule->recipe.expression, active_rules);
  active_rules.pop_back();
}

void GrammarLiteralTable::AddKeywords(
  const ParsedGrammar& grammar, const KeywordRule& keyword_rule,
  const PEGExpression& expression,
  std::vector<std::string_view>& active_rules) {
  switch (expression.type) {
    case PEGExpression::Type::LITERAL:
      Add(expression.text.AsView()).AddCategories(keyword_rule.category);
      break;
    case PEGExpression::Type::REFERENCE:
      AddKeywords(grammar, keyword_rule, expression.text.AsView(),
                  active_rules);
      break;
    case PEGExpression::Type::CHOICE:
      for (auto& child : expression.children) {
        AddKeywords(grammar, keyword_rule, child, active_rules);
      }
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Keyword grammar rule '", keyword_rule.name,
                "' contains unsupported token '", expression.text.AsView(),
                "' in rule '", active_rules.back(), "'"));
  }
}

LiteralInfo& GrammarLiteralTable::Add(std::string_view text) {
  auto& slot = literal_ids[FindSlot(text)];
  if (slot) {
    return literals[slot - 1].info;
  }
  if (literals.size() == TokenSymbol::MAX_LITERAL_ID) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Grammar has too many distinct literals"));
  }
  slot = static_cast<uint16_t>(literals.size() + 1);
  auto& literal = literals.emplace_back(LiteralKey(text), LiteralInfo(slot),
                                        std::string(text));
  if (2 * literals.size() > literal_ids.size()) {
    Grow();
  }
  return literal.info;
}

void GrammarLiteralTable::Grow() {
  literal_ids.assign(2 * literal_ids.size(), 0);
  for (auto& literal : literals) {
    literal_ids[FindSlot(literal.text)] = literal.info.LiteralId();
  }
}

}  // namespace duckdb
