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

#include "server/parser/peg/matcher/factory.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/peg/compiled_grammar.hpp"
#include "server/parser/peg/matcher/list.hpp"
#include "server/parser/peg/parser.hpp"

namespace duckdb {

void MatcherFactory::MatcherConstructionState::Register(string_t rule_name) {
  unconstructed.insert(rule_name);
}

void MatcherFactory::MatcherConstructionState::Schedule(string_t rule_name) {
  if (unconstructed.count(rule_name) && scheduled.insert(rule_name).second) {
    pending.push(rule_name);
  }
}

bool MatcherFactory::MatcherConstructionState::Begin(string_t rule_name) {
  return unconstructed.erase(rule_name);
}

bool MatcherFactory::MatcherConstructionState::HasScheduled() const {
  return !pending.empty();
}

string_t MatcherFactory::MatcherConstructionState::TakeNext() {
  auto rule_name = pending.front();
  pending.pop();
  scheduled.erase(rule_name);
  return rule_name;
}

Matcher& MatcherFactory::CreateMatcher(
  const PEGExpression& expression, const string_map_t<idx_t>& parameter_map,
  std::vector<std::reference_wrapper<Matcher>>& parameters) {
  switch (expression.type) {
    case PEGExpression::Type::LITERAL:
      return Keyword(expression.text.AsView());
    case PEGExpression::Type::REFERENCE: {
      auto parameter = parameter_map.find(expression.text);
      if (parameter != parameter_map.end()) {
        return parameters[parameter->second].get();
      }
      auto matcher = matchers.find(expression.text);
      if (matcher != matchers.end()) {
        construction_state.Schedule(expression.text);
        return matcher->second.get();
      }
      return CreateMatcher(expression.text);
    }
    case PEGExpression::Type::FUNCTION_CALL: {
      if (expression.children.size() != 1) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Function call '", expression.text.AsView(),
                                "' expected a single argument"));
      }
      std::vector<std::reference_wrapper<Matcher>> function_parameters;
      function_parameters.push_back(
        CreateMatcher(expression.children[0], parameter_map, parameters));
      return CreateMatcher(expression.text, function_parameters);
    }
    case PEGExpression::Type::SEQUENCE: {
      std::vector<std::reference_wrapper<Matcher>> children;
      for (auto& child : expression.children) {
        children.push_back(CreateMatcher(child, parameter_map, parameters));
      }
      return List(std::move(children));
    }
    case PEGExpression::Type::CHOICE: {
      std::vector<std::reference_wrapper<Matcher>> children;
      for (auto& child : expression.children) {
        children.push_back(CreateMatcher(child, parameter_map, parameters));
      }
      return Choice(std::move(children));
    }
    case PEGExpression::Type::OPTIONAL:
    case PEGExpression::Type::REPEAT:
    case PEGExpression::Type::OPTIONAL_REPEAT: {
      if (expression.children.size() != 1) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("PEG postfix expression expected a single child"));
      }
      auto& child =
        CreateMatcher(expression.children[0], parameter_map, parameters);
      if (expression.type == PEGExpression::Type::OPTIONAL) {
        return Optional(child);
      }
      auto& repeat = Repeat(child);
      if (expression.type == PEGExpression::Type::OPTIONAL_REPEAT) {
        return Optional(repeat);
      }
      return repeat;
    }
    case PEGExpression::Type::REGEX:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("REGEX operator not supported in PEG grammar"));
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unrecognized PEG expression type"));
  }
}

optional_ptr<const CompiledGrammarRule> MatcherFactory::GetRule(
  std::string_view rule_name) const {
  auto entry = rules.find(rule_name);
  if (entry == rules.end()) {
    return nullptr;
  }
  return *entry->second;
}

Matcher& MatcherFactory::CreateMatcher(
  string_t rule_name,
  std::vector<std::reference_wrapper<Matcher>>& parameters) {
  bool is_function_call = !parameters.empty();
  auto matcher_entry = matchers.find(rule_name);
  if (!is_function_call) {
    if (matcher_entry == matchers.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Recipe references rule ", rule_name.AsView(),
                              ", which doesn't exist in the grammar"));
    }
    if (!construction_state.Begin(rule_name)) {
      //! Already constructed, return the cached matcher
      return matcher_entry->second.get();
    }
  } else {
    matcher_entry = matchers.end();
  }
  // Named matchers are registered before any bodies are constructed so
  // recursive references can resolve immediately.
  auto& matcher = is_function_call
                    ? List()
                    : downCast<ListMatcher>(matcher_entry->second.get());

  // fill the matcher from the given set of rules
  // look up the rule
  auto entry = grammar.rules.find(rule_name.AsView());
  if (entry == grammar.rules.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to create matcher for rule ",
                            rule_name.AsView(), " - rule is missing"));
  }
  auto& rule = entry->second->recipe;
  if (rule.parameters.size() > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Only functions with a single parameter are supported"));
  }
  if (parameters.size() != rule.parameters.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Parameter count mismatch (rule ", rule_name.AsView(),
              " expected ", rule.parameters.size(), " parameters but got ",
              parameters.size(), ")"));
  }
  auto& expression_matcher =
    CreateMatcher(rule.expression, rule.parameters, parameters);
  if (rule.expression.type == PEGExpression::Type::SEQUENCE) {
    matcher.matchers =
      std::move(downCast<ListMatcher>(expression_matcher).matchers);
  } else {
    matcher.matchers.push_back(expression_matcher);
  }

  auto rule_p = GetRule(rule_name.AsView());
  if (!rule_p) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to compile rule '", rule_name.AsView(),
                            "', no registered data exists for it"));
  }
  auto& compiled_rule = *rule_p;

  matcher.SetRule(compiled_rule);
  if (packrat_memoized_rules.count(rule_name)) {
    allocator.SetPackratMemoized(matcher);
  }
  if (compiled_rule.collapsible) {
    matcher.SetCollapsible();
    if (rule.expression.type == PEGExpression::Type::CHOICE) {
      expression_matcher.SetCollapsible();
    }
  }
  matcher.suppress_suggestions = no_suggestion_rules.count(rule_name);
  matcher.comma_list = absl::EqualsIgnoreCase(compiled_rule.name, "List");
  return matcher;
}

void MatcherFactory::AddKeywordOverride(const char* name, KeywordInfo info) {
  keyword_overrides.insert(std::make_pair(name, info));
}

void MatcherFactory::AddRuleOverride(const char* name,
                                     std::unique_ptr<Matcher>&& matcher_p) {
  auto& matcher = allocator.Allocate(std::move(matcher_p));
  if (packrat_memoized_rules.count(name)) {
    allocator.SetPackratMemoized(matcher);
  }
  if (grammar.GetRule(name)) {
    auto rule_p = GetRule(name);
    if (!rule_p) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("No registered data exists for rule '", name,
                              "', failed to set RuleOverride"));
    }
    auto& rule = *rule_p;
    matcher.SetRule(rule);
  }
  matchers.emplace(name, std::reference_wrapper<Matcher>(matcher));
}

void MatcherFactory::AddPackratMemoizedRule(const char* name) {
  packrat_memoized_rules.insert(name);
}

void MatcherFactory::SuppressSuggestions(const char* name) {
  no_suggestion_rules.insert(name);
}

MatcherFactory::MatcherFactory(
  MatcherAllocator& allocator, const ParsedGrammar& grammar_p,
  const compiled_rules_map_t& rules, const PEGKeywordHelper& keyword_helper_p,
  terminal_rule_overrides_t terminal_rule_overrides_p)
  : allocator(allocator),
    grammar(grammar_p),
    rules(rules),
    keyword_helper(keyword_helper_p),
    terminal_rule_overrides(std::move(terminal_rule_overrides_p)) {}

Matcher& MatcherFactory::CreateRootMatcher(const std::string& root_rule) {
  // keyword overrides
  AddKeywordOverride("TABLE", KeywordInfo(1, ' '));
  AddKeywordOverride(".", KeywordInfo(0, '\0'));
  AddKeywordOverride("(", KeywordInfo(0, '\0'));
  // packrat memoized rules
#include "server/parser/peg/matcher/factory_packrat.gen.inc"

  for (auto& entry : terminal_rule_overrides) {
    AddRuleOverride(entry.first.c_str(), std::move(entry.second));
  }

  // suppress suggestions for catch-all rules that would pollute statement-level
  // autocomplete
  SuppressSuggestions("ExpressionStatement");

  // Register all named rules before constructing any children. Grammar changes
  // can introduce cycles through parameterized rules, so registering only the
  // current recursive path is insufficient.
  for (auto& entry : grammar.rules) {
    if (!entry.second->recipe.parameters.empty()) {
      //! Parameterized rule, can't cache
      continue;
    }
    if (matchers.count(entry.first)) {
      //! Pre-made rule, doesn't get built by the matcher factory
      continue;
    }
    auto& matcher = List();
    auto rule_name = string_t(entry.second->name);
    matchers.emplace(rule_name, std::reference_wrapper<Matcher>(matcher));
    construction_state.Register(rule_name);
  }

  // Populate the reachable rules without recursively constructing referenced
  // bodies. The queue grows as references are encountered and therefore also
  // handles cycles that pass through parameterized rules.
  auto& root = CreateMatcher(root_rule);
  while (construction_state.HasScheduled()) {
    CreateMatcher(construction_state.TakeNext());
  }
  return root;
}

KeywordMatcher& MatcherFactory::Keyword(std::string_view keyword) const {
  auto it = keywords.find(keyword);
  if (it != keywords.end()) {
    return it->second;
  }

  const auto literal_id =
    keyword_helper.GetLiteralTable().Lookup(keyword).LiteralId();
  if (!literal_id) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Grammar literal '", keyword, "' can't be matched"));
  }
  auto entry = keyword_overrides.find(keyword);
  const auto info =
    entry == keyword_overrides.end() ? KeywordInfo(0, ' ') : entry->second;
  auto& result = downCast<KeywordMatcher>(
    allocator.Allocate(std::make_unique<KeywordMatcher>(
      std::string(keyword), info, TokenSymbol::FromLiteral(literal_id))));
  keywords.emplace(keyword, result);
  return result;
}

ListMatcher& MatcherFactory::List(
  std::vector<std::reference_wrapper<Matcher>> matchers) const {
  return downCast<ListMatcher>(
    allocator.Allocate(std::make_unique<ListMatcher>(std::move(matchers))));
}

ChoiceMatcher& MatcherFactory::Choice(
  std::vector<std::reference_wrapper<Matcher>>&& matchers) const {
  return downCast<ChoiceMatcher>(
    allocator.Allocate(std::make_unique<ChoiceMatcher>(std::move(matchers))));
}

OptionalMatcher& MatcherFactory::Optional(Matcher& matcher) const {
  return downCast<OptionalMatcher>(
    allocator.Allocate(std::make_unique<OptionalMatcher>(matcher)));
}

RepeatMatcher& MatcherFactory::Repeat(Matcher& matcher) const {
  return downCast<RepeatMatcher>(
    allocator.Allocate(std::make_unique<RepeatMatcher>(matcher)));
}

Matcher& MatcherFactory::CreateMatcher(string_t rule_name) {
  std::vector<std::reference_wrapper<Matcher>> parameters;
  return CreateMatcher(rule_name, parameters);
}

}  // namespace duckdb
