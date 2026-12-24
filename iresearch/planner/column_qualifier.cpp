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

#include "iresearch/planner/column_qualifier.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <string_view>
#include <utility>

#include "catalog/search_path.h"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/expression/lambdaref_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/positional_reference_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression_binder/having_binder.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {
namespace {

constexpr uint32_t kTableNameParts = 3;

std::string_view ValueFunction(std::string_view name) {
  static const irs::containers::FlatHashMap<std::string_view, std::string_view>
    kFunctions{
      {"current_catalog", "current_catalog"},
      {"current_date", "current_date"},
      {"current_role", "current_role"},
      {"current_schema", "current_schema"},
      {"current_time", "get_current_time"},
      {"current_timestamp", "get_current_timestamp"},
      {"current_user", "current_user"},
      {"localtime", "current_localtime"},
      {"localtimestamp", "current_localtimestamp"},
      {"session_user", "session_user"},
      {"system_user", "system_user"},
      {"user", "user"},
    };
  const auto it = kFunctions.find(name);
  return it == kFunctions.end() ? std::string_view{} : it->second;
}

sdb::catalog::ArgumentNames ArgumentsOf(const FunctionExpression& function,
                                        std::vector<std::string>& names,
                                        uint32_t more = 0) {
  names.clear();
  for (const auto& argument : function.GetArguments()) {
    if (argument.HasName()) {
      names.push_back(argument.GetName().GetIdentifierName());
    }
  }
  return {
    .count = static_cast<uint32_t>(function.GetArguments().size()) + more,
    .names = names,
  };
}

}  // namespace

std::unique_ptr<ParsedExpression> StructField(
  std::unique_ptr<ParsedExpression> base, const Identifier& field) {
  std::vector<std::unique_ptr<ParsedExpression>> children;
  children.reserve(2);
  children.push_back(std::move(base));
  children.push_back(ConstantExpression::String(field.GetIdentifierName()));
  return std::make_unique<OperatorExpression>(ExpressionType::STRUCT_EXTRACT,
                                              std::move(children));
}

std::unique_ptr<ParsedExpression> Binder::GetSQLValueFunction(
  const Identifier& column_name) {
  const auto function = ValueFunction(column_name);
  return function.empty()
           ? nullptr
           : FunctionExpression::Builtin(
               function, std::vector<std::unique_ptr<ParsedExpression>>{});
}

std::unique_ptr<ParsedExpression> ColumnQualifier::ReferenceTo(
  const ColumnRefExpression& written, const QualifiedName& table,
  const Identifier& column, uint32_t part) {
  auto reference = _binder.bind_context.CreateColumnReference(table, column);
  if (reference->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
    auto& qualified = reference->Cast<ColumnRefExpression>();
    qualified.node = written.node;
    qualified.column = written.column;
    qualified.column_part = part;
  }
  return reference;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::WholeRow(
  const ColumnRefExpression& column) {
  auto parts = column.ColumnNames();
  if (parts.size() > kTableNameParts &&
      parts.front() != sdb::catalog::kTemporarySchema) {
    return nullptr;
  }
  ErrorData error;
  auto binding = _binder.bind_context.GetBinding(
    QualifiedName::FromParts(std::move(parts)), error);
  if (!binding) {
    return nullptr;
  }
  _binder.NoteStar(*binding);
  const auto& names = binding->GetColumnNames();
  const auto& shown = binding->GetColumnDisplayNames();
  std::vector<FunctionArgument> fields;
  fields.reserve(names.size());
  for (idx_t i = 0; i < names.size(); ++i) {
    if (binding->ShownByStar(i)) {
      fields.emplace_back(shown[i],
                          _binder.bind_context.CreateColumnReference(
                            binding->GetBindingAlias(), names[i],
                            ColumnBindType::DO_NOT_EXPAND_GENERATED_COLUMNS));
    }
  }
  return FunctionExpression::Builtin("struct_pack", std::move(fields));
}

std::unique_ptr<ParsedExpression> ColumnQualifier::ResolveUnqualified(
  const ColumnRefExpression& column, ErrorData& error) {
  auto& scope = _binder.bind_context;
  const auto& name = column.ColumnNames().front();
  if (const auto merged = scope.GetUsingBinding(name)) {
    if (!merged->primary_binding.empty()) {
      return ReferenceTo(column, merged->primary_binding, name, 0);
    }
    auto coalesce =
      std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_COALESCE);
    coalesce->GetChildrenMutable().reserve(merged->bindings.size());
    for (const auto& table : merged->bindings) {
      coalesce->GetChildrenMutable().push_back(
        std::make_unique<ColumnRefExpression>(name, table));
    }
    return coalesce;
  }

  const bool parameter = column.MacroParameter().IsValid();
  if (!parameter) {
    if (auto lambda =
          LambdaRefExpression::FindMatchingBinding(_lambda_bindings, name)) {
      return lambda;
    }
  }
  if (const auto table = scope.GetMatchingBinding(name, column)) {
    return ReferenceTo(column, table->GetBindingAlias(), name, 0);
  }
  if (!parameter && _binder.macro_binding &&
      _binder.macro_binding->HasMatchingBinding(name)) {
    return ReferenceTo(column, _binder.macro_binding->GetBindingAlias(), name,
                       0);
  }
  if (report_errors) {
    error = ErrorData(
      BinderException::ColumnNotFound(name, scope.GetSimilarBindings(name)));
  }
  return nullptr;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::ResolveParameter(
  const ColumnRefExpression& column) {
  const auto& parameters = _binder.macro_binding;
  const auto& parts = column.ColumnNames();
  if (column.MacroParameter().IsValid() || !parameters ||
      !(parts[0] == parameters->dummy_name ||
        (column.column != 0 && column.column == parameters->function)) ||
      !parameters->HasMatchingBinding(parts[1])) {
    return nullptr;
  }
  if (auto recorder = _binder.GetRecorder()) {
    recorder->Column(column.node, parameters->function, 1);
  }
  return ReferenceTo(column, parameters->GetBindingAlias(), parts[1], 1);
}

std::unique_ptr<ParsedExpression> ColumnQualifier::ResolveQualified(
  const ColumnRefExpression& column, uint32_t& used_parts, ErrorData& error) {
  const auto& parts = column.ColumnNames();
  uint32_t prefix = 0;
  while (prefix + 2 < parts.size() &&
         parts[prefix] == sdb::catalog::kTemporarySchema) {
    ++prefix;
  }
  const auto& bindings = _binder.bind_context.GetBindingsList();
  int best_rank = -1;
  for (auto table_parts = std::min<uint32_t>(parts.size() - 1,
                                             prefix + kTableNameParts);
       table_parts != 0; --table_parts) {
    const auto table = QualifiedName::FromParts(
      {parts.begin(), parts.begin() + table_parts});
    const auto& name = parts[table_parts];
    ErrorData missing;
    if (const auto binding = _binder.GetMatchingBinding(table, name, missing)) {
      used_parts = table_parts + 1;
      if (column.IsMacroArgument()) {
        return column.Copy();
      }
      return ReferenceTo(column, binding->GetBindingAlias(), name, table_parts);
    }
    const int rank = [&] {
      int found = 0;
      for (const auto& binding : bindings) {
        if (binding->GetBindingAlias().EndsWith(table)) {
          return 2;
        }
        if (binding->GetAlias() == table.name) {
          found = 1;
        }
      }
      return found;
    }();
    if (rank > best_rank) {
      best_rank = rank;
      error = std::move(missing);
    }
  }
  if (auto parameter = ResolveParameter(column)) {
    used_parts = 2;
    return parameter;
  }
  ErrorData unused;
  if (auto base = ResolveUnqualified(column, unused)) {
    used_parts = 1;
    return base;
  }
  used_parts = parts.size();
  return WholeRow(column);
}

std::unique_ptr<ParsedExpression> ColumnQualifier::Resolve(
  ColumnRefExpression& column, ErrorData& error) {
  if (!column.IsQualified()) {
    if (!column.MacroParameter().IsValid()) {
      if (column.IsMacroArgument()) {
        return column.Copy();
      }
      if (auto lambda = LambdaRefExpression::FindMatchingBinding(
            _lambda_bindings, column.GetColumnName())) {
        return lambda;
      }
    }
    auto resolved = ResolveUnqualified(column, error);
    return resolved ? std::move(resolved) : WholeRow(column);
  }
  uint32_t used_parts = 0;
  auto resolved = ResolveQualified(column, used_parts, error);
  if (resolved) {
    const auto& parts = column.ColumnNames();
    for (auto i = used_parts; i < parts.size(); ++i) {
      resolved = StructField(std::move(resolved), parts[i]);
    }
  }
  return resolved;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnName(
  ColumnRefExpression& column, ErrorData& error) {
  auto qualified = Resolve(column, error);
  const bool parameter = column.MacroParameter().IsValid();
  if (!qualified) {
    return _alias_binder && !parameter ? _alias_binder->ResolveAlias(column)
                                       : nullptr;
  }
  if (_having_binder && !parameter &&
      !_having_binder->TryBindGroup(*qualified).IsValid() &&
      _having_binder->column_alias_binder.DoesColumnAliasExist(column)) {
    return nullptr;
  }
  return qualified;
}

void ColumnQualifier::QualifyColumnNames(
  std::unique_ptr<ParsedExpression>& expression,
  std::vector<identifier_set_t>& lambda_params, bool within_function) {
  bool children_within_function = false;
  switch (expression->GetExpressionType()) {
    case ExpressionType::COLUMN_REF: {
      auto& column = expression->Cast<ColumnRefExpression>();
      if (LambdaExpression::IsLambdaParameter(lambda_params,
                                              column.GetName())) {
        return;
      }
      ErrorData error;
      auto qualified = QualifyColumnName(column, error);
      if (!qualified) {
        return;
      }
      if (!expression->GetAlias().empty()) {
        qualified->SetAlias(expression->GetAlias());
      } else if (within_function) {
        qualified->ClearAlias();
      }
      qualified->SetQueryLocation(column.GetQueryLocation());
      expression = std::move(qualified);
      return;
    }
    case ExpressionType::POSITIONAL_REFERENCE: {
      auto& position = expression->Cast<PositionalReferenceExpression>();
      if (position.GetAlias().empty() && !within_function) {
        Identifier table;
        Identifier column;
        if (_binder.bind_context.BindColumn(position, table, column).empty()) {
          position.SetAlias(std::move(column));
        }
      }
      break;
    }
    case ExpressionType::FUNCTION: {
      auto& function = expression->Cast<FunctionExpression>();
      if (!ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
        QualifyFunction(function);
      }
      if (function.IsLambdaFunction()) {
        QualifyColumnNamesInLambda(function, lambda_params);
        return;
      }
      children_within_function = true;
      break;
    }
    default:
      break;
  }
  ParsedExpressionIterator::EnumerateChildren(
    *expression, [&](std::unique_ptr<ParsedExpression>& child) {
      QualifyColumnNames(child, lambda_params, children_within_function);
    });
}

void ColumnQualifier::QualifyColumnNamesInLambda(
  FunctionExpression& function, std::vector<identifier_set_t>& lambda_params) {
  for (auto& argument : function.GetArgumentsMutable()) {
    auto& expression = argument.GetExpressionMutable();
    if (expression->GetExpressionClass() != ExpressionClass::LAMBDA) {
      QualifyColumnNames(expression, lambda_params, true);
      continue;
    }
    auto& lambda = expression->Cast<LambdaExpression>();
    std::string error;
    const auto parameters = lambda.ExtractColumnRefExpressions(error);
    if (!error.empty()) {
      QualifyColumnNames(lambda.LeftMutable(), lambda_params, true);
      QualifyColumnNames(lambda.RightMutable(), lambda_params, true);
      continue;
    }
    auto& names = lambda_params.emplace_back();
    for (const auto& parameter : parameters) {
      names.insert(parameter.get().Cast<ColumnRefExpression>().GetName());
    }
    QualifyColumnNames(lambda.RightMutable(), lambda_params, true);
    lambda_params.pop_back();
  }
}

FoundFunctions ColumnQualifier::QualifyFunction(FunctionExpression& function) {
  SDB_ASSERT(!ExpressionBinder::IsUnnestFunction(function.FunctionName()));
  std::vector<std::string> names;
  const auto& written = function.GetQualifiedName();
  auto found = _binder.FindFunctions(written, function.reference,
                                     ArgumentsOf(function, names),
                                     function.GetQueryLocation());
  if (found || function.reference || written.temporary ||
      written.schema.empty()) {
    return found;
  }
  found = _binder.FindFunctions(written.name, function.reference,
                                ArgumentsOf(function, names, 1),
                                function.GetQueryLocation());
  if (!found) {
    return found;
  }
  auto column = written.place.empty()
                  ? std::make_unique<ColumnRefExpression>(written.schema)
                  : std::make_unique<ColumnRefExpression>(
                      std::vector{written.place, written.schema});
  column->SetQueryLocation(function.GetQueryLocation());
  ErrorData error;
  std::unique_ptr<ParsedExpression> argument =
    QualifyColumnName(*column, error);
  if (!argument) {
    argument = std::move(column);
  }
  argument->ClearAlias();
  if (auto recorder = _binder.GetRecorder()) {
    recorder->DotCall(function.node);
  }
  auto& arguments = function.GetArgumentsMutable();
  arguments.insert(arguments.begin(), std::move(argument));
  function.SetQualifiedName(Identifier{function.FunctionName()});
  return found;
}

}  // namespace duckdb
