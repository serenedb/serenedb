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

#include "server/planner/table_binding.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/lambdaref.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/lambdaref.hpp"
#include "server/planner/relation/plan.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kSharedGenerated = "0_generated_";

std::vector<std::string> VisibleNames(const Binding& binding) {
  std::vector<std::string> visible;
  visible.reserve(binding.GetColumnCount());
  for (idx_t i = 0; i < binding.GetColumnCount(); ++i) {
    if (!binding.IsHidden(i)) {
      visible.push_back(binding.WrittenName(i));
    }
  }
  return visible;
}

std::string_view WithoutMark(std::string_view name, std::string_view mark) {
  return name.starts_with(mark) ? name.substr(mark.size()) : name;
}

sdb::catalog::Oid TableOid(const sdb::catalog::Relation& relation) {
  if (const auto* local = std::get_if<sdb::catalog::LocalRelation>(&relation)) {
    const auto& header = local->object->header;
    return header.kind == sdb::catalog::Kind::Index ? header.parent
                                                    : header.oid;
  }
  if (const auto* system =
        std::get_if<sdb::catalog::SystemRelation>(&relation)) {
    return system->object->header.oid;
  }
  return 0;
}

std::unique_ptr<ParsedExpression> ShareGenerated(
  const sdb::catalog::TableDefinition& table,
  std::unique_ptr<ParsedExpression> expression) {
  std::vector<idx_t> uses(table.columns.size(), 0);
  bool shares = false;
  ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
    *expression, [&](const ColumnRefExpression& colref) {
      if (colref.column == 0) {
        return;
      }
      const auto used = sdb::connector::PositionOf(table, colref.column);
      if (table.columns[used].IsGenerated()) {
        shares |= ++uses[used] == 2;
      }
    });
  if (!shares) {
    return expression;
  }
  std::vector<std::string> parameters;
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.emplace_back();
  for (size_t i = 0; i < uses.size(); ++i) {
    if (uses[i] < 2) {
      continue;
    }
    const auto& used = table.columns[i];
    parameters.push_back(absl::StrCat(kSharedGenerated, used.name));
    auto argument =
      std::make_unique<ColumnRefExpression>(Identifier{used.name});
    argument->column = used.oid;
    arguments.push_back(std::move(argument));
  }
  ReplaceColumns(
    expression,
    [&](sdb::catalog::Oid oid) -> std::unique_ptr<ParsedExpression> {
      const auto used = sdb::connector::PositionOf(table, oid);
      return uses[used] < 2
               ? nullptr
               : std::make_unique<ColumnRefExpression>(Identifier{
                   absl::StrCat(kSharedGenerated, table.columns[used].name)});
    });
  arguments[0] = std::make_unique<LambdaExpression>(std::move(parameters),
                                                    std::move(expression));
  return FunctionExpression::Builtin("invoke", std::move(arguments));
}

}  // namespace

bool IsSystemColumn(column_t id) {
  return id <= COLUMN_IDENTIFIER_TABLE_OID && id >= COLUMN_IDENTIFIER_CMAX;
}

Binding::Binding(BindingType binding_type, QualifiedName alias,
                 std::vector<LogicalType> types, ColumnNames names,
                 TableIndex index)
  : binding_type{binding_type},
    index{index},
    alias{std::move(alias)},
    types{std::move(types)},
    names{std::move(names)} {
  Initialize();
}

void Binding::Initialize() {
  auto& bound = names.bound;
  SDB_ASSERT(types.size() == bound.size());
  name_index.Reserve(bound.size());
  std::vector<idx_t> repeated;
  for (idx_t i = 0; i < bound.size(); ++i) {
    SDB_ASSERT(!bound[i].empty());
    if (!name_index.Add(bound[i], i)) {
      repeated.push_back(i);
    }
  }
  if (repeated.empty()) {
    return;
  }
  if (names.shown.empty()) {
    names.shown = bound;
  }
  for (const auto i : repeated) {
    const std::string name = bound[i].GetIdentifierName();
    const auto plain = WithoutMark(name, kHiddenColumn);
    const auto hidden =
      std::string_view{name}.substr(0, name.size() - plain.size());
    for (idx_t n = 1;; ++n) {
      const auto numbered = absl::StrCat(plain, ":", n);
      if (hidden.empty() && name_index.Contains(numbered)) {
        continue;
      }
      Identifier key{absl::StrCat(hidden, kRepeatedColumn, numbered)};
      if (name_index.Add(key, i)) {
        bound[i] = std::move(key);
        break;
      }
    }
  }
}

bool Binding::TryGetBindingIndex(const Identifier& column_name,
                                 column_t& result) const {
  const auto known = name_index.FindExactly(column_name);
  if (!known) {
    return false;
  }
  result = known.position;
  return true;
}

column_t Binding::GetBindingIndex(const Identifier& column_name) const {
  const auto known = name_index.FindExactly(column_name);
  SDB_ASSERT(known);
  return known.position;
}

const Identifier* Binding::NameOf(const SoughtColumn& sought) const {
  const auto& bound = names.bound;
  const auto& shown = names.shown;
  if (sought.by_caller && sought.oid != 0 && GetRelation()) {
    for (idx_t i = 0; i < bound.size(); ++i) {
      if (SourceOf(i).column == sought.oid) {
        return &bound[i];
      }
    }
    return nullptr;
  }
  const auto known = name_index.FindExactly(sought.name);
  if (sought.by_caller && !shown.empty()) {
    if (const auto it = absl::c_find(shown, sought.name); it != shown.end()) {
      return &bound[it - shown.begin()];
    }
    if (GetRelation() && known && known.position < bound.size() &&
        bound[known.position] == sought.name) {
      return nullptr;
    }
  }
  return known ? &sought.name : nullptr;
}

NameMatch Binding::OtherSpelling(const SoughtColumn& sought) const {
  if (!sought.by_caller || names.shown.empty()) {
    return name_index.Find(sought.name);
  }
  auto match = FindName(names.shown, sought.name);
  if (!match && !match.is_ambiguous) {
    match = name_index.Find(sought.name);
    if (GetRelation() && match.position < names.bound.size()) {
      return {};
    }
  }
  return match;
}

void Binding::AddColumnAlias(const Identifier& column_alias,
                             column_t column_index) {
  SDB_ASSERT(column_index < names.bound.size());
  name_index.Add(column_alias, column_index);
}

bool Binding::IsRepeated(idx_t column) const {
  return WithoutMark(names.bound[column].GetIdentifierName(), kHiddenColumn)
    .starts_with(kRepeatedColumn);
}

std::string Binding::NameInTree(idx_t column) const {
  const std::string_view name = names.bound[column].GetIdentifierName();
  const auto numbered = WithoutMark(name, kHiddenColumn);
  if (!numbered.starts_with(kRepeatedColumn)) {
    return std::string{name};
  }
  const auto given = WithoutMark(numbered, kRepeatedColumn);
  return absl::StrCat(name.substr(0, name.size() - numbered.size()),
                      given.substr(0, given.rfind(':')));
}

std::string Binding::WrittenName(idx_t column) const {
  return std::string{
    WithoutMark(names.bound[column].GetIdentifierName(), kRepeatedColumn)};
}

void Binding::SetBoundColumnAlias(ColumnRefExpression& colref,
                                  column_t column) const {
  if (!colref.GetAlias().empty()) {
    return;
  }
  const auto& name = colref.GetColumnName();
  colref.SetAlias(IsMarkedName(name.GetIdentifierName())
                    ? GetColumnDisplayNames()[column]
                    : name);
}

irs::pg::SqlErrorData Binding::ColumnNotFoundError(
  const Identifier& column_name) const {
  return SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
    ERR_MSG("Values list ", SQLQuotedIdentifier::ToString(KnownAs().name),
            " does not have a column named ",
            SQLQuotedIdentifier::ToString(column_name)));
}

BindResult Binding::Bind(ColumnRefExpression& colref, idx_t depth) {
  column_t column_index;
  if (!TryGetBindingIndex(colref.GetColumnName(), column_index)) {
    return BindResult(ColumnNotFoundError(colref.GetColumnName()));
  }
  SetBoundColumnAlias(colref, column_index);
  return BindResult(std::make_unique<BoundColumnRefExpression>(
    colref.GetName(), GivenType(column_index),
    ColumnBinding(index, ProjectionIndex(PlaceOf(column_index))), depth));
}

ColumnSource Binding::SourceOf(column_t column) const {
  return column < sources.size()
           ? sources[column]
           : ColumnSource{.node = node,
                          .position = static_cast<uint32_t>(column)};
}

ColumnSource Binding::PassOn(idx_t column, bool with_source) const {
  auto source = with_source ? SourceOf(column) : ColumnSource{};
  source.name = GetColumnDisplayNames()[column];
  source.key.clear();
  if (const auto& name = names.bound[column]; !IsRepeated(column)) {
    if (name != source.name) {
      source.key = name;
    }
  } else if (auto given = NameInTree(column); source.name != given) {
    source.key = Identifier{std::move(given)};
  }
  return source;
}

ColumnSource ViewBinding::SourceOf(column_t column) const {
  return {
    .column = column < oids.size() ? oids[column] : 0,
    .node = node,
    .position = static_cast<uint32_t>(column),
  };
}

TableBinding::TableBinding(QualifiedName alias, std::vector<LogicalType> types,
                           ColumnNames names, TableIndex index,
                           std::vector<ColumnIndex>& bound_column_ids,
                           std::optional<sdb::catalog::Relation> relation,
                           std::vector<sdb::connector::RelationColumn> columns,
                           virtual_column_map_t virtual_columns,
                           std::vector<column_t> row_id_columns)
  : Binding{TYPE, std::move(alias), std::move(types), std::move(names), index},
    bound_column_ids{bound_column_ids},
    relation{std::move(relation)},
    columns{std::move(columns)},
    virtual_columns{std::move(virtual_columns)},
    row_id_columns{std::move(row_id_columns)} {
  for (const auto& [id, column] : this->virtual_columns) {
    SDB_ASSERT(id >= VIRTUAL_COLUMN_START);
    if (id == COLUMN_IDENTIFIER_EMPTY || id == COLUMN_IDENTIFIER_ROW_NUMBER ||
        id == sdb::connector::kColumnIdentifierDocAddress) {
      continue;
    }
    const auto own = name_index.Find(column.name);
    if (IsSystemColumn(id) || (!own && !own.is_ambiguous)) {
      name_index.Add(column.name, id);
    }
  }
}

ColumnSource TableBinding::SourceOf(column_t column) const {
  return {
    .column = column < columns.size() ? columns[column].oid : 0,
    .node = node,
    .position = static_cast<uint32_t>(column),
  };
}

std::unique_ptr<ParsedExpression> SharedGeneratedExpression(
  const sdb::catalog::TableDefinition& table,
  const sdb::catalog::Column& column) {
  SDB_ASSERT(column.IsGenerated());
  return std::make_unique<CastExpression>(
    column.type, ShareGenerated(table, column.value->Copy()));
}

std::unique_ptr<ParsedExpression> TableBinding::ExpandGeneratedColumn(
  column_t column_index) const {
  SDB_ASSERT(IsVirtualGenerated(column_index));
  const auto& table =
    *sdb::connector::TableOf(std::get<sdb::catalog::LocalRelation>(*relation));
  auto expression =
    SharedGeneratedExpression(table, table.columns[PlaceOf(column_index)]);
  PointToColumns(expression);
  return expression;
}

void TableBinding::PointToColumns(
  std::unique_ptr<ParsedExpression>& expression) const {
  const auto row = relation ? TableOid(*relation) : 0;
  ReplaceColumns(expression, [&](sdb::catalog::Oid oid) {
    if (oid == row) {
      return RowOf(*this);
    }
    const auto used = absl::c_find_if(
      columns, [&](const auto& column) { return column.oid == oid; });
    SDB_ASSERT(used != columns.end());
    return std::unique_ptr<ParsedExpression>{ColumnRefExpression::Resolved(
      names.bound[used - columns.begin()], alias)};
  });
}

idx_t TableBinding::FindBoundColumn(column_t column_index) {
  static constexpr idx_t kLinearSearchColumns = 64;
  const auto& column_ids = bound_column_ids;
  if (column_ids.size() <= kLinearSearchColumns) {
    for (idx_t i = 0; i < column_ids.size(); ++i) {
      if (column_ids[i].GetPrimaryIndex() == column_index) {
        return i;
      }
    }
    return column_ids.size();
  }
  if (column_ids.data() != indexed_ids || column_ids.size() < indexed_count) {
    bound_positions.clear();
    indexed_ids = column_ids.data();
    indexed_count = 0;
  }
  for (; indexed_count < column_ids.size(); indexed_count++) {
    bound_positions.emplace(column_ids[indexed_count].GetPrimaryIndex(),
                            indexed_count);
  }
  const auto entry = bound_positions.find(column_index);
  return entry == bound_positions.end() ? column_ids.size() : entry->second;
}

ColumnBinding TableBinding::GetColumnBinding(column_t column_index) {
  const auto place =
    column_index < given.size() ? given[column_index].place : column_index;
  const auto position = FindBoundColumn(place);
  if (position == bound_column_ids.size()) {
    bound_column_ids.emplace_back(place);
  }
  return ColumnBinding(index, ProjectionIndex(position));
}

BindResult TableBinding::BindColumn(ColumnRefExpression& colref, idx_t depth) {
  column_t column_index;
  if (!TryGetBindingIndex(colref.GetColumnName(), column_index)) {
    return BindResult(ColumnNotFoundError(colref.GetColumnName()));
  }
  SDB_ASSERT(!IsVirtualGenerated(column_index));
  const auto virtual_column = virtual_columns.find(column_index);
  if (virtual_column == virtual_columns.end()) {
    SetBoundColumnAlias(colref, column_index);
    return BindResult(std::make_unique<BoundColumnRefExpression>(
      colref.GetName(), GivenType(column_index), GetColumnBinding(column_index),
      depth));
  }
  const auto& type = virtual_column->second.type;
  if (column_index == COLUMN_IDENTIFIER_TABLE_OID && relation) {
    auto oid = std::make_unique<BoundConstantExpression>(
      Value::BIGINT(TableOid(*relation)));
    oid->SetAlias(colref.GetName());
    return BindResult(std::move(oid));
  }
  if (column_index == COLUMN_IDENTIFIER_XMIN ||
      column_index == COLUMN_IDENTIFIER_XMAX ||
      column_index == COLUMN_IDENTIFIER_CMIN ||
      column_index == COLUMN_IDENTIFIER_CMAX) {
    auto result = BoundCastExpression::Create(
      std::make_unique<BoundConstantExpression>(Value::BIGINT(0)), type,
      BoundCastInfo(DefaultCasts::ReinterpretCast));
    result->SetAlias(colref.GetName());
    return BindResult(std::move(result));
  }
  if (column_index == COLUMN_IDENTIFIER_CTID) {
    auto result = BoundCastExpression::Create(
      std::make_unique<BoundColumnRefExpression>(
        colref.GetName(), LogicalType::ROW_TYPE,
        GetColumnBinding(RowIdColumn().GetIndex()), depth),
      type, BoundCastInfo(DefaultCasts::ReinterpretCast));
    result->SetAlias(colref.GetName());
    return BindResult(std::move(result));
  }
  return BindResult(std::make_unique<BoundColumnRefExpression>(
    colref.GetName(), type, GetColumnBinding(column_index), depth));
}

BindResult TableBinding::Bind(ColumnRefExpression& colref, idx_t depth) {
  auto column = BindColumn(colref, depth);
  if (!exists || column.HasError()) {
    return column;
  }
  auto condition = exists->Copy();
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    condition,
    [&](BoundColumnRefExpression& read, std::unique_ptr<Expression>&) {
      read.DepthMutable() = depth;
    });
  const Value missing{column.expression->GetReturnType()};
  auto result = std::make_unique<BoundCaseExpression>(
    std::move(condition), std::move(column.expression),
    std::make_unique<BoundConstantExpression>(missing));
  result->SetAlias(colref.GetName());
  return BindResult(std::move(result));
}

void TableBinding::SetExists(std::unique_ptr<Expression> condition) {
  exists = std::move(condition);
  SetNullExtended();
}

optional_idx TableBinding::RowIdColumn() const {
  if (!row_id_columns.empty()) {
    return row_id_columns[0];
  }
  if (virtual_columns.contains(COLUMN_IDENTIFIER_ROW_ID)) {
    return COLUMN_IDENTIFIER_ROW_ID;
  }
  return optional_idx();
}

irs::pg::SqlErrorData TableBinding::ColumnNotFoundError(
  const Identifier& column_name) const {
  return SQL_ERROR_DATA(
    ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
    ERR_MSG("Table ", SQLQuotedIdentifier::ToString(KnownAs().name),
            " does not have a column named ",
            SQLQuotedIdentifier::ToString(column_name),
            StringUtil::CandidatesErrorMessage(VisibleNames(*this), column_name,
                                               "Candidate bindings")));
}

DummyBinding::DummyBinding(std::vector<LogicalType> types,
                           std::vector<Identifier> names,
                           std::string_view dummy_name)
  : Binding{TYPE,
            Identifier{absl::StrCat(DUMMY_NAME, dummy_name)},
            std::move(types),
            {.bound = std::move(names)},
            TableIndex()},
    dummy_name{dummy_name} {}

BindResult DummyBinding::Bind(ColumnRefExpression& colref, idx_t depth) {
  const auto column_index = GetBindingIndex(colref.GetColumnName());
  return BindResult(std::make_unique<BoundColumnRefExpression>(
    colref.GetName(), types[column_index],
    ColumnBinding(index, ProjectionIndex(column_index)), depth));
}

BindResult DummyBinding::Bind(LambdaRefExpression& lambdaref, idx_t depth) {
  const auto column_index = GetBindingIndex(lambdaref.GetName());
  return BindResult(std::make_unique<BoundLambdaRefExpression>(
    lambdaref.GetName(), types[column_index],
    ColumnBinding(index, ProjectionIndex(column_index)),
    lambdaref.LambdaIndex(), depth));
}

const Identifier* DummyBinding::FindParameter(const Identifier& name) const {
  const auto known = name_index.Find(name);
  return known ? &names.bound[known.position] : nullptr;
}

bool DummyBinding::IsQualifier(const ColumnRefExpression& written) const {
  return absl::EqualsIgnoreCase(written.ColumnNames().front(), dummy_name) ||
         (written.column != 0 && written.column == function);
}

std::unique_ptr<ParsedExpression> DummyBinding::ParamToArg(
  ColumnRefExpression& colref) {
  const auto& name = *FindParameter(colref, colref.ColumnNames().size() - 1);
  auto argument = (*arguments)[GetBindingIndex(name)]->Copy();
  argument->SetAlias(colref.GetAlias());
  return argument;
}

void CTEBinding::Reference() {
  SDB_ASSERT(CanBeReferenced());
  if (bind_state) {
    bind_state->Bind(*this);
    names = bind_state->names;
    types = bind_state->types;
    sources = bind_state->query.sources;
    Initialize();
    bind_state.reset();
  }
  reference_count++;
}

}  // namespace duckdb
