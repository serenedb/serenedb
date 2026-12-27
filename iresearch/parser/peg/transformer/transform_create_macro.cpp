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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <span>

#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/parsed_data/create_function_info.hpp"
#include "iresearch/parser/peg/matcher_token.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using Type = sdb::catalog::FunctionDefinition::Type;
using Volatility = sdb::catalog::FunctionDefinition::Volatility;
using Queries = std::vector<std::shared_ptr<const QueryNode>>;

LogicalType TypeNamed(const Identifier& name) {
  return LogicalType::UNBOUND(std::make_unique<TypeExpression>(
    name, std::vector<std::unique_ptr<ParsedExpression>>{}));
}

const std::string* TextOf(const ParsedFunction& function) {
  const auto* expression = std::get_if<SharedExpression>(&function.body);
  if (!expression ||
      (*expression)->GetExpressionClass() != ExpressionClass::CONSTANT) {
    return nullptr;
  }
  const auto& literal = downCast<ConstantExpression>(**expression).GetLiteral();
  return literal.kind == LiteralKind::STRING ? &literal.text : nullptr;
}

template<typename T>
void Take(std::optional<T>& merged, const std::optional<T>& added) {
  if (!added) {
    return;
  }
  if (merged) {
    PEGTransformerFactory::ThrowRedundantOptions();
  }
  merged = added;
}

void TakeParameters(ParsedFunction& function,
                    std::vector<ParameterClause> parameters, bool positional) {
  identifier_set_t names;
  bool had_default = false;
  function.parameters.reserve(parameters.size());
  for (auto& written : parameters) {
    ParsedParameter parameter{
      .name = std::move(written.name),
      .type = std::move(written.type),
      .default_value = std::move(written.value),
      .mode = written.mode,
    };
    if (!parameter.type && positional) {
      parameter.type = TypeNamed(parameter.name);
      parameter.name = {};
    }
    if (!positional && parameter.name.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("syntax error: a parameter of a macro needs a name"));
    }
    if (!parameter.name.empty() && !names.insert(parameter.name).second) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
                      ERR_MSG("Duplicate parameter '", parameter.name,
                              "' in macro definition"));
    }
    if (parameter.mode != ParameterMode::Out) {
      if (had_default && !parameter.default_value) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
                        ERR_MSG("Parameter without a default follows "
                                "parameter with a default"));
      }
      had_default = had_default || parameter.default_value;
    }
    function.parameters.push_back(std::move(parameter));
  }
}

Type TypeOf(std::string_view keyword, const ParsedFunction& function,
            bool of_language) {
  if (keyword == "procedure") {
    return Type::Procedure;
  }
  if (of_language) {
    return Type::Function;
  }
  return std::holds_alternative<Queries>(function.body) ? Type::TableMacro
                                                        : Type::ScalarMacro;
}

}  // namespace

FunctionClause PEGTransformerFactory::Merge(
  std::vector<FunctionClause> clauses) {
  FunctionClause merged;
  for (auto& clause : clauses) {
    auto& given = merged.attributes;
    const auto& added = clause.attributes;
    Take(given.volatility, added.volatility);
    Take(given.strict, added.strict);
    Take(given.security_definer, added.security_definer);
    if (added.search_path || added.current_search_path ||
        added.reset_search_path) {
      given.search_path = added.search_path;
      given.current_search_path = added.current_search_path;
      given.reset_search_path = added.reset_search_path;
    }
    Take(merged.language, clause.language);
    Take(merged.cost, clause.cost);
    Take(merged.rows, clause.rows);
    Take(merged.parallel, clause.parallel);
    Take(merged.leakproof, clause.leakproof);
  }
  return merged;
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateMacroStmt(
  PEGTransformer& transformer, std::string_view keyword,
  const std::optional<bool>& if_not_exists, const QualifiedName& name,
  std::vector<FunctionWithType> overloads) {
  transformer.PivotEntryCheck("macro");
  auto info = std::make_unique<CreateFunctionInfo>();
  info->name = name;
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  info->overloads.reserve(overloads.size());
  for (auto& [function, text, of_language] : overloads) {
    const auto type = TypeOf(keyword, function, of_language);
    if (!info->overloads.empty() && type != info->type) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
        ERR_MSG("Cannot mix table and scalar macro function definitions"));
    }
    if (!text.empty()) {
      const bool is_value =
        std::holds_alternative<SharedExpression>(function.body);
      function.body = is_value && type != Type::ScalarMacro
                        ? absl::StrCat("SELECT ", text)
                        : std::move(text);
    }
    info->type = type;
    info->overloads.push_back(std::move(function));
  }
  return info;
}

FunctionClause PEGTransformerFactory::TransformFunctionDecorators(
  PEGTransformer& transformer, std::vector<FunctionClause> clauses) {
  return Merge(std::move(clauses));
}

FunctionWithType PEGTransformerFactory::TransformMacroDefinition(
  PEGTransformer& transformer,
  std::optional<std::vector<ParameterClause>> parameters,
  std::optional<FunctionResultClause> returned,
  std::optional<FunctionClause> before, FunctionBodyClause body,
  std::optional<FunctionClause> after) {
  std::vector<FunctionClause> clauses;
  if (before) {
    clauses.push_back(std::move(*before));
  }
  if (after) {
    clauses.push_back(std::move(*after));
  }
  auto merged = Merge(std::move(clauses));
  FunctionWithType result;
  auto& function = result.function;
  function.body = std::move(body.body);
  function.attributes = std::move(merged.attributes);
  if (returned) {
    function.result = std::move(returned->columns);
    function.returns_set = returned->is_set;
    function.returns_table = returned->is_table;
  }
  const bool in_sql = merged.language.has_value();
  const bool sql = in_sql || body.text.empty();
  if (parameters) {
    TakeParameters(function, std::move(*parameters), sql);
  }
  if (const auto* quoted =
        in_sql && !body.text.empty() ? TextOf(function) : nullptr) {
    function.body = std::string{*quoted};
  } else {
    result.text = std::move(body.text);
  }
  if (sql) {
    transformer.ClearParameters();
  }
  const bool is_query =
    function.returns_set || std::holds_alternative<Queries>(function.body);
  result.of_language = sql || (returned && is_query);
  return result;
}

FunctionBodyClause PEGTransformerFactory::TransformAsMacroBody(
  PEGTransformer& transformer, FunctionBodyClause body,
  std::span<const MatcherToken> tokens) {
  const bool after_table = std::holds_alternative<Queries>(body.body);
  const auto& first = tokens[after_table ? 2 : 1].text;
  const auto& last = tokens.back().text;
  body.text = {first.data(), last.data() + last.size()};
  return body;
}

FunctionBodyClause PEGTransformerFactory::TransformAtomicMacroBody(
  PEGTransformer& transformer, std::unique_ptr<SelectStatement> query,
  const bool& semicolon) {
  return TransformTableMacroDefinition(transformer, std::move(query));
}

FunctionBodyClause PEGTransformerFactory::TransformReturnMacroBody(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> expression) {
  return TransformScalarMacroDefinition(transformer, std::move(expression));
}

FunctionBodyClause PEGTransformerFactory::TransformScalarMacroDefinition(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> expression) {
  return {.body = SharedExpression{std::move(expression)}};
}

FunctionBodyClause PEGTransformerFactory::TransformTableMacroDefinition(
  PEGTransformer& transformer, std::unique_ptr<SelectStatement> query) {
  Queries queries;
  queries.push_back(std::move(query->node));
  return {.body = std::move(queries)};
}

ParameterClause PEGTransformerFactory::TransformDefaultParameter(
  PEGTransformer& transformer, ParameterClause parameter,
  std::unique_ptr<ParsedExpression> value) {
  parameter.value = std::move(value);
  return parameter;
}

ParameterClause PEGTransformerFactory::TransformNameModeParameter(
  PEGTransformer& transformer, const Identifier& name,
  const ParameterMode& mode, const LogicalType& type) {
  return {.name = name, .type = type, .mode = mode};
}

ParameterClause PEGTransformerFactory::TransformModeParameter(
  PEGTransformer& transformer, const ParameterMode& mode,
  ParameterClause parameter) {
  parameter.mode = mode;
  return parameter;
}

ParameterClause PEGTransformerFactory::TransformTypedParameter(
  PEGTransformer& transformer, ParameterClause parameter,
  const LogicalType& type) {
  if (parameter.name.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("syntax error: the name of a parameter is a single word"));
  }
  parameter.type = type;
  return parameter;
}

ParameterClause PEGTransformerFactory::TransformLoneParameter(
  PEGTransformer& transformer, ParameterClause parameter) {
  if (!parameter.name.empty()) {
    parameter.type.reset();
  }
  return parameter;
}

ParameterClause PEGTransformerFactory::TransformTypeOrName(
  PEGTransformer& transformer, const LogicalType& type,
  std::span<const MatcherToken> tokens) {
  ParameterClause parameter{.type = type};
  if (tokens.size() == 1) {
    parameter.name = QualifiedName::Parse(tokens.front().text).name;
  }
  return parameter;
}

ParameterClause PEGTransformerFactory::TransformSimpleParameter(
  PEGTransformer& transformer, const Identifier& name,
  const std::optional<LogicalType>& type) {
  return {.name = name, .type = type};
}

FunctionResultClause PEGTransformerFactory::TransformReturnsTable(
  PEGTransformer& transformer,
  child_list_t<std::unique_ptr<ParsedExpression>> columns) {
  FunctionResultClause result{.is_set = true, .is_table = true};
  result.columns.reserve(columns.size());
  for (auto& [name, type] : columns) {
    result.columns.push_back(
      {.name = std::move(name),
       .type = TransformType(transformer, std::move(type))});
  }
  return result;
}

FunctionResultClause PEGTransformerFactory::TransformReturnsSet(
  PEGTransformer& transformer, const LogicalType& type) {
  return {.columns = {{.type = type}}, .is_set = true};
}

FunctionResultClause PEGTransformerFactory::TransformReturnsType(
  PEGTransformer& transformer, const LogicalType& type) {
  return {.columns = {{.type = type}}};
}

FunctionClause PEGTransformerFactory::TransformVolatilityClause(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return {.attributes = {.volatility = EnumFromString<Volatility>(
                           KeywordsOf(parse_result))}};
}

FunctionClause PEGTransformerFactory::TransformStrictClause(
  PEGTransformer& transformer) {
  return {.attributes = {.strict = true}};
}

FunctionClause PEGTransformerFactory::TransformNotStrictClause(
  PEGTransformer& transformer) {
  return {.attributes = {.strict = false}};
}

FunctionClause PEGTransformerFactory::TransformLanguageClause(
  PEGTransformer& transformer, const Identifier& name) {
  if (name != "sql") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("language \"", name, "\" is not supported"));
  }
  return {.language = true};
}

FunctionClause PEGTransformerFactory::TransformSecurityClause(
  PEGTransformer& transformer, const bool& external, std::string_view role) {
  return {.attributes = {.security_definer = role == "definer"}};
}

FunctionClause PEGTransformerFactory::TransformCostClause(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return {.cost = true};
}

FunctionClause PEGTransformerFactory::TransformRowsClause(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return {.rows = true};
}

FunctionClause PEGTransformerFactory::TransformParallelClause(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return {.parallel = true};
}

FunctionClause PEGTransformerFactory::TransformLeakproofClause(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return {.leakproof = true};
}

FunctionClause PEGTransformerFactory::TransformFunctionSetting(
  PEGTransformer& transformer, const SettingsClause& setting) {
  if (setting.reset_all) {
    return {.attributes = {.reset_search_path = true}};
  }
  const auto& change = setting.change;
  if (!absl::EqualsIgnoreCase(change.name, "search_path")) {
    if (!change.value && !change.from_current) {
      return {};
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("SET of parameter \"", change.name,
                            "\" on a function is not supported"),
                    ERR_DETAIL("A function can set only search_path."));
  }
  return {.attributes = {
            .search_path = change.value,
            .current_search_path = change.from_current,
            .reset_search_path = !change.value && !change.from_current,
          }};
}

}  // namespace duckdb
