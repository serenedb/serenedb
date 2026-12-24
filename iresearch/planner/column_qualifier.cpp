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
#include "iresearch/main/query_result.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/expression/lambdaref_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/positional_reference_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression_binder/having_binder.hpp"

namespace duckdb {
namespace {

constexpr uint32_t kTableNameParts = 3;

std::unique_ptr<ParsedExpression> FieldOf(
  std::unique_ptr<ParsedExpression> base, std::span<const Identifier> path) {
  for (const auto& field : path) {
    base = StructField(std::move(base), field);
  }
  return base;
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

void ReplaceColumns(
  std::unique_ptr<ParsedExpression>& expression,
  absl::FunctionRef<std::unique_ptr<ParsedExpression>(sdb::catalog::Oid)>
    replace) {
  if (expression->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
    ParsedExpressionIterator::EnumerateChildren(
      *expression, [&](std::unique_ptr<ParsedExpression>& child) {
        ReplaceColumns(child, replace);
      });
    return;
  }
  const auto& written = expression->Cast<ColumnRefExpression>();
  auto column = written.column == 0 ? nullptr : replace(written.column);
  if (!column) {
    return;
  }
  column = FieldOf(
    std::move(column),
    std::span{written.ColumnNames()}.subspan(written.column_part + 1));
  column->SetAlias(written.GetAlias());
  expression = std::move(column);
}

void QualifyParameters(Binder& binder, const DummyBinding& parameters,
                       std::unique_ptr<ParsedExpression>& body) {
  ColumnQualifier qualifier{binder};
  qualifier.body_parameters = parameters;
  std::vector<identifier_set_t> lambda_params;
  qualifier.QualifyColumnNames(body, lambda_params);
}

std::unique_ptr<ParsedExpression> ColumnQualifier::ReferenceTo(
  const ColumnRefExpression& written, const Binding& table,
  const Identifier& column, uint32_t part) {
  if (table.GetBindingType() == BindingType::TABLE) {
    const auto& relation = table.Cast<TableBinding>();
    const auto position = table.GetBindingIndex(column);
    if (relation.IsVirtualGenerated(position)) {
      _binder.NoteRead(table, position, written, part);
      auto expression = relation.ExpandGeneratedColumn(position);
      expression->SetAlias(column);
      return expression;
    }
  }
  auto reference =
    std::make_unique<ColumnRefExpression>(column, table.GetBindingAlias());
  reference->node = written.node;
  reference->column_part = part;
  return reference;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::WholeRow(
  const ColumnRefExpression& column) {
  const auto& parts = column.ColumnNames();
  if (parts.size() > kTableNameParts &&
      parts.front() != sdb::catalog::kTemporarySchema) {
    return nullptr;
  }
  const auto binding =
    _binder.bind_context.GetBinding(QualifiedNameView{parts});
  if (!binding) {
    return nullptr;
  }
  if (column.node != 0) {
    _binder.NoteStar(*binding);
  }
  const auto& keys = binding->GetColumnNames();
  auto names = binding->GetColumnDisplayNames();
  if (&binding->GetColumnDisplayNames() != &keys) {
    QueryResult::DeduplicateColumns(names);
  }
  std::vector<FunctionArgument> fields;
  fields.reserve(keys.size());
  for (idx_t i = 0; i < keys.size(); ++i) {
    if (binding->ShownByStar(i)) {
      fields.emplace_back(std::move(names[i]),
                          std::make_unique<ColumnRefExpression>(
                            keys[i], binding->GetBindingAlias()));
    }
  }
  return FunctionExpression::Builtin("struct_pack", std::move(fields));
}

std::vector<Identifier> ColumnQualifier::RowNames(
  const ParsedExpression& expression) {
  std::vector<Identifier> names;
  if (expression.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
    return names;
  }
  const auto column = expression.Copy();
  auto& name = column->Cast<ColumnRefExpression>();
  ErrorData error;
  const auto row = QualifyColumnName(name, error);
  if (!row || row->GetExpressionClass() != ExpressionClass::FUNCTION) {
    return names;
  }
  const auto binding =
    _binder.bind_context.GetBinding(QualifiedNameView{name.ColumnNames()});
  const auto& shown = binding->GetColumnDisplayNames();
  names.reserve(shown.size());
  for (idx_t i = 0; i < shown.size(); ++i) {
    if (binding->ShownByStar(i)) {
      names.push_back(shown[i]);
    }
  }
  return names;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::ResolveUnqualified(
  const ColumnRefExpression& column) {
  auto& scope = _binder.bind_context;
  const auto& name = column.ColumnNames().front();
  if (const auto merged = scope.GetUsingBinding(name)) {
    const auto primary = merged->primary.table.empty()
                           ? nullptr
                           : scope.GetBinding(merged->primary.table, name);
    if (primary) {
      return ReferenceTo(column, *primary, name, 0);
    }
    if (column.node != 0) {
      scope.NoteRead(*merged);
    }
    return MergedColumn(*merged);
  }

  const bool parameter = column.MacroParameter().IsValid();
  if (!parameter) {
    if (auto lambda =
          LambdaRefExpression::FindMatchingBinding(_lambda_bindings, name)) {
      return lambda;
    }
  }
  if (const auto table =
        scope.GetMatchingBinding(name, column.GetQueryLocation(),
                                 column.column)) {
    return ReferenceTo(column, *table, name, 0);
  }
  if (!parameter && _binder.macro_binding &&
      _binder.macro_binding->HasMatchingBinding(name)) {
    return ReferenceTo(column, *_binder.macro_binding, name, 0);
  }
  return nullptr;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::ResolveParameter(
  const ColumnRefExpression& column, const DummyBinding& parameters) {
  const auto& parts = column.ColumnNames();
  if (column.MacroParameter().IsValid() ||
      !(parts[0] == parameters.dummy_name ||
        (column.column != 0 && column.column == parameters.function)) ||
      !parameters.HasMatchingBinding(parts[1])) {
    return nullptr;
  }
  if (auto recorder = _binder.GetRecorder()) {
    recorder->Column(column.node, parameters.function, 1);
  }
  return ReferenceTo(column, parameters, parts[1], 1);
}

std::unique_ptr<ParsedExpression> ColumnQualifier::ResolveInBody(
  const ColumnRefExpression& column, uint32_t& used_parts) {
  if (column.IsQualified()) {
    used_parts = 2;
    if (auto parameter = ResolveParameter(column, *body_parameters)) {
      return parameter;
    }
  }
  used_parts = 1;
  const auto& name = column.ColumnNames().front();
  return body_parameters->HasMatchingBinding(name)
           ? ReferenceTo(column, *body_parameters, name, 0)
           : nullptr;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::ResolveQualified(
  const ColumnRefExpression& column, uint32_t& used_parts, ErrorData& error) {
  auto& scope = _binder.bind_context;
  auto macro = _binder.macro_binding;
  const std::span<const Identifier> parts{column.ColumnNames()};
  uint32_t prefix = 0;
  while (prefix + 2 < parts.size() &&
         parts[prefix] == sdb::catalog::kTemporarySchema) {
    ++prefix;
  }
  int best_rank = -1;
  uint32_t best = 0;
  for (auto table_parts = std::min<uint32_t>(parts.size() - 1,
                                             prefix + kTableNameParts);
       table_parts != 0; --table_parts) {
    const QualifiedNameView table{parts.first(table_parts)};
    const auto& name = parts[table_parts];
    const optional_ptr<Binding> binding =
      macro && !table.IsQualified() && macro->GetAlias() == table.name
        ? macro.get()
        : scope.GetBinding(table, name);
    if (binding) {
      used_parts = table_parts + 1;
      if (column.IsMacroArgument()) {
        return column.Copy();
      }
      return ReferenceTo(column, *binding, name, table_parts);
    }
    const int rank = [&] {
      int found = 0;
      for (const auto& known : scope.GetBindingsList()) {
        if (known->GetBindingAlias().EndsWith(table)) {
          return 2;
        }
        if (known->GetAlias() == table.name) {
          found = 1;
        }
      }
      return found;
    }();
    if (rank > best_rank) {
      best_rank = rank;
      best = table_parts;
    }
  }
  if (macro) {
    if (auto parameter = ResolveParameter(column, *macro)) {
      used_parts = 2;
      return parameter;
    }
  }
  auto base = ResolveUnqualified(column);
  if (base && (base->GetExpressionClass() == ExpressionClass::LAMBDA_REF ||
               !IsColumnOfEnclosingTable(parts))) {
    used_parts = 1;
    return base;
  }
  if (!base) {
    if (auto row = WholeRow(column)) {
      used_parts = parts.size();
      return row;
    }
  }
  if (report_errors) {
    error = scope.NotFound(QualifiedNameView{parts.first(best)}, parts[best]);
  }
  return nullptr;
}

bool ColumnQualifier::IsColumnOfEnclosingTable(
  std::span<const Identifier> parts) const {
  const auto& scopes = _binder.GetEnclosingScopes();
  const auto most = std::min<size_t>(parts.size() - 1, kTableNameParts);
  for (size_t used = 1; !scopes.empty() && used <= most; ++used) {
    const QualifiedNameView table{parts.first(used)};
    if (absl::c_any_of(scopes, [&](const auto& scope) {
          const auto& tables =
            scope.get().GetBinder().bind_context.GetBindingsList();
          return absl::c_any_of(tables, [&](const auto& candidate) {
            return candidate->GetBindingAlias().EndsWith(table) &&
                   candidate->HasMatchingBinding(parts[used]);
          });
        })) {
      return true;
    }
  }
  return false;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::Resolve(
  ColumnRefExpression& column, ErrorData& error) {
  if (!body_parameters && !column.IsQualified()) {
    if (!column.MacroParameter().IsValid()) {
      if (column.IsMacroArgument()) {
        return column.Copy();
      }
      if (auto lambda = LambdaRefExpression::FindMatchingBinding(
            _lambda_bindings, column.GetColumnName())) {
        return lambda;
      }
    }
    auto resolved = ResolveUnqualified(column);
    if (!resolved) {
      resolved = WholeRow(column);
    }
    if (!resolved && report_errors) {
      const auto& name = column.GetColumnName();
      error = ErrorData(BinderException::ColumnNotFound(
        name, _binder.bind_context.GetSimilarBindings(name)));
    }
    return resolved;
  }
  uint32_t used_parts = 0;
  auto resolved = body_parameters
                    ? ResolveInBody(column, used_parts)
                    : ResolveQualified(column, used_parts, error);
  return resolved ? FieldOf(std::move(resolved),
                            std::span{column.ColumnNames()}.subspan(used_parts))
                  : nullptr;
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
      if (position.GetAlias().empty() && !within_function && !body_parameters) {
        idx_t count = 0;
        const auto column =
          _binder.bind_context.TryPositionToColumn(position, count);
        if (column && !column->GetColumnName().StartsWith(kRepeatedColumn)) {
          position.SetAlias(column->GetColumnName());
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

FoundCall FindCall(Binder& binder, const FunctionExpression& call) {
  FoundCall result{binder.FindFunctions(call)};
  const auto& written = call.GetQualifiedName();
  if (result.functions || call.reference || written.temporary ||
      written.schema.empty()) {
    return result;
  }
  result.functions = binder.FindFunctions(
    written.name, call.reference, WrittenArguments{call.GetArguments(), 1},
    call.GetQueryLocation());
  result.takes_qualifier = !!result.functions;
  return result;
}

std::unique_ptr<ColumnRefExpression> QualifierOf(const FunctionExpression& call,
                                                 uint32_t node) {
  const auto& written = call.GetQualifiedName();
  auto column = written.place.empty()
                  ? std::make_unique<ColumnRefExpression>(written.schema)
                  : std::make_unique<ColumnRefExpression>(
                      std::vector{written.place, written.schema});
  column->SetQueryLocation(call.GetQueryLocation());
  column->node = node;
  return column;
}

std::unique_ptr<ColumnRefExpression> QualifierOf(
  Binder& binder, const FunctionExpression& call) {
  auto recorder = binder.GetRecorder();
  return QualifierOf(call, recorder ? recorder->DotCall(call.node) : 0);
}

void TakeQualifier(FunctionExpression& call,
                   std::unique_ptr<ParsedExpression> qualifier) {
  auto& arguments = call.GetArgumentsMutable();
  arguments.emplace(arguments.begin(), std::move(qualifier));
  call.SetQualifiedName(Identifier{call.FunctionName()});
}

FoundFunctions ColumnQualifier::QualifyFunction(FunctionExpression& function) {
  SDB_ASSERT(!ExpressionBinder::IsUnnestFunction(function.FunctionName()));
  auto found = FindCall(_binder, function);
  if (found.takes_qualifier) {
    auto column = QualifierOf(_binder, function);
    ErrorData error;
    auto argument = QualifyColumnName(*column, error);
    if (!argument) {
      argument = std::move(column);
    }
    argument->ClearAlias();
    TakeQualifier(function, std::move(argument));
  }
  return std::move(found.functions);
}

}  // namespace duckdb
