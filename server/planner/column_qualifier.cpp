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

#include "server/planner/column_qualifier.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <algorithm>
#include <bit>
#include <ranges>
#include <string_view>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/search_path.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/lambdaref.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/positional_reference.hpp"
#include "server/parser/keyword_reference.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression_binder/having.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kWholeRow = "struct_pack";

std::unique_ptr<ParsedExpression> FieldOf(
  std::unique_ptr<ParsedExpression> base, std::span<const Identifier> path) {
  for (const auto& field : path) {
    base = StructField(std::move(base), field);
  }
  return base;
}

SoughtColumn Sought(const ColumnRefExpression& written, size_t part) {
  return {
    .name = written.ColumnNames()[part],
    .oid = IsKeyword(written) ? 0 : written.column,
    .by_caller = written.scope != 0,
  };
}

const QualifiedName& NameLike(const Binding& table,
                              std::span<const Identifier> written) {
  const auto& alias = table.GetBindingAlias();
  return EndsWithIgnoringCase(alias, QualifiedNameView{written})
           ? alias
           : table.function;
}

bool HasField(const LogicalType& type, const ColumnRefExpression& written) {
  if (type.id() != LogicalTypeId::STRUCT && type.id() != LogicalTypeId::UNION) {
    return HasFields(type);
  }
  const auto field = FindField(type, written.ColumnNames()[1]);
  return field || field.is_ambiguous;
}

}  // namespace

bool HasFields(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::UNION:
    case LogicalTypeId::MAP:
    case LogicalTypeId::VARIANT:
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::SQLNULL:
      return true;
    default:
      return type.IsJSONType();
  }
}

std::unique_ptr<ParsedExpression> StructField(
  std::unique_ptr<ParsedExpression> base, const Identifier& field,
  sdb::catalog::Oid column) {
  auto name = ConstantExpression::String(field.GetIdentifierName());
  name->GetLiteralMutable().named_oid = column;
  std::vector<std::unique_ptr<ParsedExpression>> children;
  children.reserve(2);
  children.push_back(std::move(base));
  children.push_back(std::move(name));
  return std::make_unique<OperatorExpression>(ExpressionType::STRUCT_EXTRACT,
                                              std::move(children));
}

std::unique_ptr<ParsedExpression> StructField(
  std::unique_ptr<ParsedExpression> base, const ColumnRefExpression& written,
  size_t part) {
  const auto& parts = written.ColumnNames();
  auto access = StructField(std::move(base), parts[part]);
  auto& field =
    *downCast<OperatorExpression>(*access).GetChildrenMutable().back();
  field.node = written.node;
  field.parts_behind = static_cast<uint16_t>(parts.size() - 1 - part);
  return access;
}

void SpellField(Binder& binder, const LogicalType& type,
                ParsedExpression& field) {
  if (field.GetExpressionClass() != ExpressionClass::CONSTANT) {
    return;
  }
  auto& literal = downCast<ConstantExpression>(field).GetLiteralMutable();
  auto& written = literal.text;
  const auto columns = sdb::catalog::ColumnsOfRow(binder.View(), type);
  if (const auto column = std::exchange(literal.named_oid, 0)) {
    if (const auto it = absl::c_find(columns, column); it != columns.end()) {
      written = StructType::GetChildName(type, it - columns.begin())
                  .GetIdentifierName();
    }
  }
  const auto match = FindField(type, written);
  if (match.is_ambiguous) {
    ThrowAmbiguousName(written, field.GetQueryLocation());
  }
  if (!match) {
    return;
  }
  auto recorder = binder.GetRecorder();
  const bool is_recorded = recorder && field.node != 0;
  if (is_recorded && !columns.empty()) {
    recorder->Field(field.node, field.parts_behind, columns[match.position]);
  }
  if (match.name == written) {
    return;
  }
  if (is_recorded) {
    recorder->Name(field.node, field.parts_behind, Identifier{match.name});
  }
  written = match.name;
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
  const auto& written = downCast<ColumnRefExpression>(*expression);
  auto column = written.column != 0 ? replace(written.column) : nullptr;
  if (!column) {
    return;
  }
  column = FieldOf(std::move(column),
                   std::span{written.ColumnNames()}.last(written.fields));
  column->SetAlias(written.GetAlias());
  expression = std::move(column);
}

std::unique_ptr<ParsedExpression> RowOf(const Binding& binding) {
  const auto& alias = binding.GetBindingAlias();
  const auto& keys = binding.GetColumnNames();
  if (binding.row_is_value) {
    auto value = ColumnRefExpression::Resolved(keys.front(), alias);
    value->SetAlias(binding.KnownAs().name);
    return value;
  }
  auto names = binding.GetColumnDisplayNames();
  for (const auto& [column, name] : binding.renamed) {
    names[column] = name;
  }
  auto fields_of = names;
  if (&binding.GetColumnDisplayNames() != &keys) {
    QueryResult::DeduplicateColumns(fields_of);
  }
  std::vector<idx_t> columns;
  if (binding.row_follows && !binding.given.empty()) {
    columns.resize(keys.size());
    for (idx_t i = 0; i < keys.size(); ++i) {
      columns[binding.PlaceOf(i)] = i;
    }
  }
  std::vector<FunctionArgument> fields;
  fields.reserve(keys.size());
  for (idx_t place = 0; place < keys.size(); ++place) {
    const auto i = columns.empty() ? place : columns[place];
    if (!binding.row_follows && binding.IsHidden(i)) {
      continue;
    }
    auto value = ColumnRefExpression::Resolved(keys[i], alias);
    value->SetAlias(std::move(names[i]));
    fields.emplace_back(std::move(fields_of[i]), std::move(value));
  }
  return FunctionExpression::Builtin(Identifier{kWholeRow}, std::move(fields));
}

sdb::catalog::Oid RowTypeOf(const Binding& binding) {
  const auto* relation = binding.row_follows ? binding.GetRelation() : nullptr;
  return relation ? sdb::catalog::OwnTypesOf(
                      *std::get<sdb::catalog::LocalRelation>(*relation).object)
                      .type
                  : 0;
}

std::vector<Identifier> RowNames(const ParsedExpression& row) {
  if (row.GetExpressionClass() != ExpressionClass::FUNCTION) {
    return {};
  }
  const auto& function = downCast<FunctionExpression>(row);
  if (!function.IsBuiltin() || function.FunctionName() != kWholeRow) {
    return {};
  }
  std::vector<Identifier> names;
  names.reserve(function.GetArguments().size());
  for (const auto& argument : function.GetArguments()) {
    const auto& value = argument.GetExpression();
    if (value.GetExpressionType() != ExpressionType::COLUMN_REF ||
        value.GetAlias().empty()) {
      return {};
    }
    names.push_back(value.GetAlias());
  }
  return names;
}

std::span<const Identifier> TableOfRow(const ParsedExpression& row) {
  if (RowNames(row).empty()) {
    return {};
  }
  const auto& field =
    downCast<FunctionExpression>(row).GetArguments().front().GetExpression();
  const std::span<const Identifier> parts{
    downCast<ColumnRefExpression>(field).ColumnNames()};
  return parts.first(parts.size() - 1);
}

void QualifyParameters(Binder& binder, const DummyBinding& parameters,
                       std::unique_ptr<ParsedExpression>& body) {
  ColumnQualifier qualifier{binder};
  qualifier.body_parameters = parameters;
  std::vector<identifier_set_t> lambda_params;
  qualifier.QualifyColumnNames(body, lambda_params);
}

ColumnQualifier::Resolved ColumnQualifier::ReferenceTo(
  const ColumnRefExpression& written, const Binding& table,
  const SoughtColumn& sought, uint32_t part) {
  const auto& name = sought.name;
  const auto* known = table.NameOf(sought);
  const auto& column = known ? *known : name;
  const auto fields = static_cast<uint32_t>(
    written.fields + written.ColumnNames().size() - 1 - part);
  Resolved resolved{.name = name, .used_parts = part + 1};
  bool is_system = false;
  if (table.GetBindingType() == BindingType::TABLE) {
    const auto& relation = downCast<TableBinding>(table);
    const auto position = table.GetBindingIndex(column);
    if (relation.IsVirtualGenerated(position)) {
      _binder.NoteRead(table, position, written, fields);
      resolved.expression = BindContext::NullWithoutRow(
        table, relation.ExpandGeneratedColumn(position));
      resolved.expression->SetAlias(name);
      return resolved;
    }
    is_system = IsSystemColumn(position);
  }
  auto reference =
    ColumnRefExpression::Resolved(column, table.GetBindingAlias());
  reference->node = written.node;
  reference->fields = fields;
  reference->asks_presence = written.asks_presence;
  if (is_system && !written.resolved && table.IsNullExtended()) {
    resolved.expression =
      BindContext::NullWithoutRow(table, std::move(reference));
    resolved.expression->SetAlias(name);
    return resolved;
  }
  if (column != name) {
    reference->SetAlias(name);
  }
  resolved.expression = std::move(reference);
  return resolved;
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
  if (auto recorder = _binder.GetRecorder()) {
    recorder->Row(column.node, binding->row_follows ? 0 : binding->node,
                  RowTypeOf(*binding));
    RecordTable(column, parts.size(), *binding);
  }
  auto row = RowOf(*binding);
  if (const auto& name = NameLike(*binding, parts).name; name != parts.back()) {
    row->SetAlias(name);
  }
  return row;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::WholeRow(
  const StarExpression& star) {
  if (!StarExpression::IsRow(star)) {
    return nullptr;
  }
  ColumnRefExpression table{star.RelationName()};
  table.node = star.node;
  table.SetQueryLocation(star.GetQueryLocation());
  if (auto row = WholeRow(table)) {
    return row;
  }
  for (ExpressionBinder& scope : _binder.ScopesOfBody() | std::views::reverse) {
    if (auto row = scope.CreateColumnQualifier()->WholeRow(table)) {
      return row;
    }
  }
  return ResolveUnqualified(table).expression;
}

void ColumnQualifier::TakeColumnsOfRows(FunctionExpression& row) {
  std::vector<FunctionArgument> arguments;
  for (auto& argument : row.GetArgumentsMutable()) {
    const auto& value = argument.GetExpression();
    auto fields = value.GetExpressionClass() == ExpressionClass::STAR
                    ? WholeRow(downCast<StarExpression>(value))
                    : nullptr;
    if (!fields || RowNames(*fields).empty()) {
      arguments.push_back(std::move(argument));
      continue;
    }
    for (auto& field :
         downCast<FunctionExpression>(*fields).GetArgumentsMutable()) {
      arguments.emplace_back(std::move(field.GetExpressionMutable()));
    }
  }
  row.GetArgumentsMutable() = std::move(arguments);
}

void ColumnQualifier::RecordTable(const ColumnRefExpression& column,
                                  size_t table_parts,
                                  const Binding& table) const {
  auto recorder = _binder.GetRecorder();
  if (!recorder || column.node == 0 || column.resolved) {
    return;
  }
  const std::span<const Identifier> written{column.ColumnNames()};
  const auto names = NameLike(table, written.first(table_parts)).Parts();
  for (size_t i = 1; i <= std::min(table_parts, names.size()); ++i) {
    const auto part = table_parts - i;
    const auto& name = names[names.size() - i];
    if (written[part] != name) {
      recorder->Name(column.node, column.fields + written.size() - 1 - part,
                     name);
    }
  }
}

ColumnQualifier::Resolved ColumnQualifier::ResolveMerged(
  const ColumnRefExpression& column, const Identifier& name) {
  auto& scope = _binder.bind_context;
  const auto merged = scope.GetUsingBinding(name);
  if (!merged) {
    return {};
  }
  const auto& [table, primary] = merged->primary;
  const SoughtColumn sought{.name = primary};
  const auto binding =
    table.empty() ? nullptr : scope.GetBinding(table, sought);
  Resolved resolved;
  if (binding) {
    resolved = ReferenceTo(column, *binding, sought, 0);
  } else {
    if (column.node != 0) {
      scope.NoteRead(*merged);
    }
    resolved.expression = MergedColumn(*merged);
  }
  resolved.name = name;
  const auto& shown = binding ? primary : column.ColumnNames().front();
  if (merged->name != shown && absl::EqualsIgnoreCase(merged->name, shown)) {
    resolved.expression->SetAlias(merged->name);
  }
  return resolved;
}

ColumnQualifier::Resolved ColumnQualifier::ResolveInTables(
  const ColumnRefExpression& column, const SoughtColumn& sought) {
  const auto table =
    _binder.bind_context.GetMatchingBinding(sought, column.GetQueryLocation());
  return table ? ReferenceTo(column, *table, sought, 0) : Resolved{};
}

ColumnQualifier::Resolved ColumnQualifier::ResolveUnqualified(
  const ColumnRefExpression& column) {
  const auto sought = Sought(column, 0);
  const auto& name = sought.name;
  if (_binder.bind_context.IsWritten(sought)) {
    return ResolveInTables(column, sought);
  }
  if (auto merged = ResolveMerged(column, name)) {
    return merged;
  }
  if (auto found = ResolveInTables(column, sought)) {
    return found;
  }
  const auto other =
    _binder.bind_context.OtherSpelling(sought, column.GetQueryLocation());
  if (!other.empty()) {
    if (_binder.KnowsFurtherOut(column)) {
      ThrowTwoMeanings(name, other, column.GetQueryLocation());
    }
    auto merged = ResolveMerged(column, other);
    return merged ? std::move(merged)
                  : ResolveInTables(column, {.name = other,
                                             .oid = sought.oid,
                                             .by_caller = sought.by_caller});
  }
  const auto* parameter =
    !column.MacroParameter().IsValid() && _binder.macro_binding
      ? _binder.macro_binding->FindParameter(column, 0)
      : nullptr;
  return parameter ? ReferenceTo(column, *_binder.macro_binding,
                                 {.name = *parameter}, 0)
                   : Resolved{};
}

ColumnQualifier::Resolved ColumnQualifier::ResolveParameter(
  const ColumnRefExpression& column, const DummyBinding& parameters) {
  if (column.MacroParameter().IsValid() || !parameters.IsQualifier(column)) {
    return {};
  }
  const auto* name = parameters.FindParameter(column, 1);
  if (!name) {
    return {};
  }
  if (auto recorder = _binder.GetRecorder()) {
    recorder->Column(column.node, parameters.function,
                     static_cast<uint32_t>(column.ColumnNames().size() - 2));
  }
  return ReferenceTo(column, parameters, {.name = *name}, 1);
}

ColumnQualifier::Resolved ColumnQualifier::ResolveInBody(
  const ColumnRefExpression& column) {
  if (column.IsQualified()) {
    if (auto parameter = ResolveParameter(column, *body_parameters)) {
      return parameter;
    }
  }
  if (const auto* name = body_parameters->FindParameter(column, 0)) {
    return ReferenceTo(column, *body_parameters, {.name = *name}, 0);
  }
  return {.expression = KeywordFunction(column)};
}

ColumnQualifier::Resolved ColumnQualifier::ResolveQualified(
  const ColumnRefExpression& column, ColumnError& error) {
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
  for (auto table_parts =
         std::min<uint32_t>(parts.size() - 1, prefix + kTableNameParts);
       table_parts != 0; --table_parts) {
    const QualifiedNameView table{parts.first(table_parts)};
    const auto sought = Sought(column, table_parts);
    optional_ptr<Binding> binding =
      macro && !table.IsQualified() && macro->GetAlias() == table.name
        ? macro.get()
        : scope.GetBinding(table, sought);
    const auto other =
      binding ? Identifier{}
              : scope.OtherSpelling(sought, column.GetQueryLocation(), table);
    const SoughtColumn found{
      .name = other.empty() ? sought.name : other,
      .oid = sought.oid,
      .by_caller = sought.by_caller,
    };
    if (!other.empty()) {
      binding = scope.GetBinding(table, found);
    }
    if (binding) {
      if (column.IsMacroArgument()) {
        return {.expression = column.Copy(), .used_parts = table_parts + 1};
      }
      if (binding != macro) {
        RecordTable(column, table_parts, *binding);
      }
      return ReferenceTo(column, *binding, found, table_parts);
    }
    const int rank = [&] {
      if (scope.KnowsTable(table)) {
        return 2;
      }
      return absl::c_any_of(scope.GetBindingsList(),
                            [&](const auto& known) {
                              return known->GetAlias() == table.name;
                            })
               ? 1
               : 0;
    }();
    if (rank > best_rank) {
      best_rank = rank;
      best = table_parts;
    }
  }
  if (macro) {
    if (auto parameter = ResolveParameter(column, *macro)) {
      return parameter;
    }
  }
  auto base = ResolveUnqualified(column);
  if (base && !IsColumnOfEnclosingTable(column)) {
    return base;
  }
  if (!base) {
    if (auto row = WholeRow(column)) {
      return {
        .expression = std::move(row),
        .used_parts = static_cast<uint32_t>(parts.size()),
      };
    }
    if (auto parameter = ResolveLambdaParameter(column, false)) {
      return parameter;
    }
  }
  if (report_errors) {
    error = {.error = std::make_unique<irs::pg::SqlErrorData>(scope.NotFound(
               QualifiedNameView{parts.first(best)}, parts[best]))};
  }
  return {};
}

bool ColumnQualifier::IsColumnOfEnclosingTable(
  const ColumnRefExpression& column) const {
  const std::span<const Identifier> parts{column.ColumnNames()};
  const auto table_parts = parts.size() - 1;
  if (table_parts > kTableNameParts) {
    return false;
  }
  const auto table = _binder.bind_context.FindNearest(
    QualifiedNameView{parts.first(table_parts)});
  return table.only && table.binder != &_binder &&
         table.only->NameOf(Sought(column, table_parts));
}

ColumnError ColumnNotFound(const Identifier& name,
                           std::vector<Identifier> similar) {
  auto error = std::make_unique<irs::pg::SqlErrorData>(
    similar.empty()
      ? SQL_ERROR_DATA(
          ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
          ERR_MSG("Referenced column \"", name.GetIdentifierName(),
                  "\" was not found because the FROM clause is missing"))
      : SQL_ERROR_DATA(
          ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
          ERR_MSG("Referenced column \"", name.GetIdentifierName(),
                  "\" not found in FROM clause!",
                  StringUtil::CandidatesMessage(IdentifiersToStrings(similar),
                                                "Candidate bindings"))));
  return {.error = std::move(error), .similar = std::move(similar)};
}

ColumnQualifier::Resolved ColumnQualifier::Resolve(
  const ColumnRefExpression& column, ColumnError& error) {
  if (body_parameters) {
    return ResolveInBody(column);
  }
  if (auto parameter = ResolveLambdaParameter(column, true)) {
    return parameter;
  }
  if (column.IsQualified()) {
    return ResolveQualified(column, error);
  }
  if (!column.MacroParameter().IsValid() && column.IsMacroArgument()) {
    return {.expression = column.Copy()};
  }
  auto resolved = ResolveUnqualified(column);
  if (!resolved) {
    resolved.expression = WholeRow(column);
  }
  if (!resolved && report_errors) {
    const auto& name = column.GetColumnName();
    error = ColumnNotFound(name, _binder.bind_context.GetSimilarBindings(name));
  }
  return resolved;
}

ColumnQualifier::Resolved ColumnQualifier::ResolveLambdaParameter(
  const ColumnRefExpression& column, bool needs_field) {
  if (!_lambda_bindings || column.resolved ||
      column.MacroParameter().IsValid()) {
    return {};
  }
  const auto& written = column.ColumnNames().front();
  needs_field &= column.IsQualified();
  const auto find = [&](const auto& name_in) -> Resolved {
    for (auto level = _lambda_bindings->size(); level != 0; --level) {
      const auto& lambda = (*_lambda_bindings)[level - 1];
      const Identifier* name = name_in(lambda);
      if (name &&
          (!needs_field ||
           HasField(lambda.GetColumnTypes()[lambda.GetBindingIndex(*name)],
                    column))) {
        return {
          .expression = std::make_unique<LambdaRefExpression>(level - 1, *name),
          .name = *name,
        };
      }
    }
    return {};
  };
  if (auto exact = find([&](const DummyBinding& lambda) {
        return lambda.HasMatchingBinding(written) ? &written : nullptr;
      })) {
    return exact;
  }
  auto parameter = find(
    [&](const DummyBinding& lambda) { return lambda.FindParameter(written); });
  const bool is_known = parameter && (_binder.bind_context.Knows(column) ||
                                      _binder.KnowsFurtherOut(column));
  return is_known ? Resolved{} : std::move(parameter);
}

bool ColumnQualifier::SpellLambdaParameter(
  ColumnRefExpression& column,
  const std::vector<identifier_set_t>& lambda_params) const {
  if (column.resolved) {
    return false;
  }
  auto& written = column.ColumnNamesMutable().front();
  const auto* name = LambdaExpression::FindParameter(lambda_params, written);
  if (!name || !body_parameters || *name == written) {
    return name;
  }
  if (body_parameters->HasMatchingBinding(written)) {
    return false;
  }
  written = *name;
  return true;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::LambdaParameter(
  const ColumnRefExpression& column) {
  auto parameter = ResolveLambdaParameter(column, true);
  return parameter ? FieldsOf(std::move(parameter.expression), column,
                              parameter.used_parts)
                   : nullptr;
}

std::unique_ptr<ParsedExpression> ColumnQualifier::FieldsOf(
  std::unique_ptr<ParsedExpression> base, const ColumnRefExpression& column,
  uint32_t used_parts) {
  for (auto part = used_parts; part < column.ColumnNames().size(); ++part) {
    base = StructField(std::move(base), column, part);
    SpellField(*base);
  }
  return base;
}

const LogicalType* ColumnQualifier::TypeOf(
  const ParsedExpression& expression) const {
  if (expression.GetExpressionType() == ExpressionType::COLUMN_REF) {
    const auto& column = downCast<ColumnRefExpression>(expression);
    if (!column.IsQualified()) {
      return nullptr;
    }
    const std::span<const Identifier> parts{column.ColumnNames()};
    const auto& name = column.GetColumnName();
    const auto table = _binder.bind_context.GetBinding(
      QualifiedNameView{parts.first(parts.size() - 1)}, {.name = name});
    column_t position = 0;
    return table && table->TryGetBindingIndex(name, position) &&
               position < table->GetColumnCount()
             ? &table->GetColumnTypes()[position]
             : nullptr;
  }
  if (expression.GetExpressionType() != ExpressionType::STRUCT_EXTRACT) {
    return nullptr;
  }
  const auto& children = downCast<OperatorExpression>(expression).GetChildren();
  const auto* type = TypeOf(*children[0]);
  if (!type || children[1]->GetExpressionClass() != ExpressionClass::CONSTANT) {
    return nullptr;
  }
  const auto field = FindField(
    *type, downCast<ConstantExpression>(*children[1]).GetLiteral().text);
  return field ? &StructType::GetChildType(*type, field.position) : nullptr;
}

void ColumnQualifier::SpellField(ParsedExpression& access) {
  if (access.GetExpressionType() != ExpressionType::STRUCT_EXTRACT) {
    return;
  }
  auto& children = downCast<OperatorExpression>(access).GetChildrenMutable();
  if (const auto* type = TypeOf(*children[0])) {
    duckdb::SpellField(_binder, *type, *children[1]);
  }
}

std::unique_ptr<ParsedExpression> ColumnQualifier::ColumnOfRow(
  ParsedExpression& access) {
  if (access.GetExpressionType() != ExpressionType::STRUCT_EXTRACT) {
    return nullptr;
  }
  auto& children = downCast<OperatorExpression>(access).GetChildrenMutable();
  if (children[1]->GetExpressionClass() != ExpressionClass::CONSTANT ||
      RowNames(*children[0]).empty()) {
    return nullptr;
  }
  const auto& field = downCast<ConstantExpression>(*children[1]);
  auto& row = downCast<FunctionExpression>(*children[0]).GetArgumentsMutable();
  const auto column =
    FindName(row, field.GetLiteral().text,
             [](const FunctionArgument& argument) -> std::string_view {
               return downCast<ColumnRefExpression>(argument.GetExpression())
                 .GetColumnName();
             });
  if (!column) {
    return nullptr;
  }
  auto& reference = *row[column.position].GetExpressionMutable();
  reference.node = field.node;
  ColumnError error;
  return QualifyColumnName(downCast<ColumnRefExpression>(reference), error);
}

std::unique_ptr<ParsedExpression> ColumnQualifier::QualifyColumnName(
  ColumnRefExpression& column, ColumnError& error) {
  auto [qualified, name, used_parts] = Resolve(column, error);
  const bool parameter = column.MacroParameter().IsValid();
  if (!qualified) {
    return _alias_binder && !parameter
             ? _alias_binder->ResolveAlias(_binder, column)
             : nullptr;
  }
  qualified = FieldsOf(std::move(qualified), column, used_parts);
  if (_having_binder && !parameter &&
      !_having_binder->TryBindGroup(*qualified).IsValid() &&
      _having_binder->column_alias_binder.DoesColumnAliasExist(_binder,
                                                               column)) {
    return nullptr;
  }
  if (auto recorder = _binder.GetRecorder();
      recorder && column.node != 0 && !name.empty()) {
    recorder->Name(column.node,
                   column.fields + column.ColumnNames().size() - used_parts,
                   std::move(name));
  }
  return std::move(qualified);
}

void ColumnQualifier::QualifyColumnNames(
  std::unique_ptr<ParsedExpression>& expression,
  std::vector<identifier_set_t>& lambda_params, bool within_function) {
  const auto replace = [&](std::unique_ptr<ParsedExpression> by) {
    if (!expression->GetAlias().empty()) {
      by->SetAlias(expression->GetAlias());
    } else if (within_function) {
      by->ClearAlias();
    }
    by->SetQueryLocation(expression->GetQueryLocation());
    expression = std::move(by);
  };
  bool children_within_function = false;
  switch (expression->GetExpressionType()) {
    case ExpressionType::COLUMN_REF: {
      auto& column = downCast<ColumnRefExpression>(*expression);
      if (SpellLambdaParameter(column, lambda_params)) {
        return;
      }
      ColumnError error;
      if (auto qualified = QualifyColumnName(column, error)) {
        replace(std::move(qualified));
      }
      return;
    }
    case ExpressionType::POSITIONAL_REFERENCE: {
      auto& position = downCast<PositionalReferenceExpression>(*expression);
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
      auto& function = downCast<FunctionExpression>(*expression);
      if (!ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
        QualifyFunction(function, lambda_params);
      }
      if (function.FunctionName() == "row") {
        TakeColumnsOfRows(function);
      }
      children_within_function = true;
      break;
    }
    case ExpressionType::LAMBDA: {
      auto& lambda = downCast<LambdaExpression>(*expression);
      lambda_params.push_back(lambda.ParameterNames());
      QualifyColumnNames(lambda.RightMutable(), lambda_params, true);
      lambda_params.pop_back();
      return;
    }
    default:
      break;
  }
  const bool counts_rows = Binder::CountedRelation(*expression) != nullptr;
  ParsedExpressionIterator::EnumerateChildren(
    *expression, [&](std::unique_ptr<ParsedExpression>& child) {
      if (child->GetExpressionClass() == ExpressionClass::STAR &&
          !counts_rows) {
        if (auto row = WholeRow(downCast<StarExpression>(*child))) {
          child = std::move(row);
          return;
        }
      }
      QualifyColumnNames(child, lambda_params, children_within_function);
    });
  if (auto column = ColumnOfRow(*expression)) {
    replace(std::move(column));
    return;
  }
  SpellField(*expression);
}

FoundCall FindCall(Binder& binder, const FunctionExpression& call) {
  const auto& written = call.GetQualifiedName();
  if (call.reference || call.IsOperator() || written.temporary ||
      written.schema.empty()) {
    return {binder.FindFunctions(call)};
  }
  for (const bool any_case : {false, true}) {
    if (auto functions = binder.FindFunctions(call, any_case)) {
      return {std::move(functions)};
    }
    if (auto functions =
          binder.FindFunctions(written.name, call.reference,
                               WrittenArguments{call.GetArguments(), 1},
                               call.GetQueryLocation(), any_case)) {
      return {.functions = std::move(functions), .takes_qualifier = true};
    }
  }
  return {};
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

void SpellCall(FunctionExpression& call, const FoundFunctions& found) {
  if (!found || call.reference) {
    return;
  }
  const auto* function = found.function         ? found.function
                         : found.table_function ? found.table_function
                                                : found.routines.front();
  const auto& name = function->header.name;
  if (call.FunctionName() != name &&
      absl::EqualsIgnoreCase(call.FunctionName(), name)) {
    call.GetQualifiedNameMutable().name = Identifier{name};
  }
}

FoundFunctions ColumnQualifier::QualifyFunction(
  FunctionExpression& function,
  const std::vector<identifier_set_t>& lambda_params) {
  SDB_ASSERT(!ExpressionBinder::IsUnnestFunction(function.FunctionName()));
  function.DecideDivision(_binder.DividesIntegers());
  auto found = FindCall(_binder, function);
  if (found.takes_qualifier) {
    auto column = QualifierOf(_binder, function);
    std::unique_ptr<ParsedExpression> argument;
    if (!SpellLambdaParameter(*column, lambda_params)) {
      ColumnError error;
      argument = QualifyColumnName(*column, error);
    }
    if (!argument) {
      argument = std::move(column);
    }
    argument->ClearAlias();
    TakeQualifier(function, std::move(argument));
  }
  SpellCall(function, found.functions);
  return std::move(found.functions);
}

}  // namespace duckdb
