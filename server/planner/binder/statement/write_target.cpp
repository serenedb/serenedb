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
#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <ranges>
#include <span>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/function/types/domain.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/resolved_cast.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/body_error.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/subquery.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/expression_binder/returning.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/table_binding.hpp"
#include "server/remote/plan.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

using sdb::catalog::Column;
using sdb::catalog::LocalRelation;
using sdb::catalog::Object;
using sdb::catalog::Relation;
using sdb::catalog::RemoteRelation;
using sdb::catalog::TableDefinition;
using sdb::connector::RelationColumn;

class GeneratedValues final {
 public:
  using ValueOf = absl::FunctionRef<std::unique_ptr<Expression>(uint32_t)>;

  GeneratedValues(Binder& binder, const WriteTarget& target)
    : _table{*std::get<LocalRelation>(target.relation).object},
      _binder{Binder::CreateBinder(binder.context, binder)},
      _row{downCast<TableBinding>(
        _binder->bind_context.AddBinding(std::make_unique<TableBinding>(
          QualifiedName{target.name}, TypesOf(target.columns),
          NamesOfNow(target.columns), binder.GenerateTableIndex(), _read,
          target.relation, target.columns, virtual_column_map_t{},
          std::vector<column_t>{})))},
      _expressions{*_binder, binder.context} {
    _binder->Enter(RunsIn(*_binder, binder.View().PlaceOf(_table)));
  }

  std::unique_ptr<Expression> Of(uint32_t column, ValueOf value_of) {
    const auto& definition = _table.As<TableDefinition>();
    auto expression =
      SharedGeneratedExpression(definition, definition.columns[column]);
    _row.PointToColumns(expression);
    auto value = InBody(_table, [&] { return _expressions.Bind(expression); });
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      value, [&](BoundColumnRefExpression& reference,
                 std::unique_ptr<Expression>& used) {
        if (reference.Binding().table_index == _row.GetIndex()) {
          const auto position = reference.Binding().column_index.GetIndex();
          used =
            value_of(static_cast<uint32_t>(_read[position].GetPrimaryIndex()));
        }
      });
    return value;
  }

 private:
  const Object& _table;
  std::shared_ptr<Binder> _binder;
  std::vector<ColumnIndex> _read;
  TableBinding& _row;
  ExpressionBinder _expressions;
};

bool IsEvaluatedOnce(const Expression& value) {
  return value.IsVolatile() || value.HasSubquery();
}

virtual_column_map_t VirtualReturned(const QueryNode& node,
                                     const WriteTarget& target,
                                     RowVersion version) {
  if (version == RowVersion::Missing) {
    return sdb::connector::VirtualColumnsOf(target.relation);
  }
  switch (node.type) {
    case QueryNodeType::DELETE_QUERY_NODE:
      return sdb::connector::VirtualColumnsOf(target.relation);
    case QueryNodeType::MERGE_QUERY_NODE:
      return {{VIRTUAL_COLUMN_START,
               TableColumn{"merge_action", LogicalType::VARCHAR}}};
    default:
      return {};
  }
}

}  // namespace

StoredDefault FindDefault(const sdb::catalog::CatalogView& view,
                          const Object& table, const LogicalType& type,
                          const ParsedExpression* own) {
  if (own) {
    return {.value = own, .holder = &table};
  }
  if (!type.IsDomain()) {
    return {};
  }
  const auto& domain = sdb::pg::DomainOf(view, type);
  return {
    .value =
      domain.As<sdb::catalog::TypeDefinition>().domain->default_value.get(),
    .holder = &domain,
  };
}

WriteTarget::WriteTarget(Relation written, std::vector<RelationColumn> all,
                         ColumnNames named, QualifiedName alias,
                         const SeenRelation& seen, uint32_t node)
  : relation{std::move(written)},
    columns{std::move(all)},
    names{std::move(named)},
    alias{std::move(alias)},
    name{sdb::connector::NameOf(relation)},
    node{node} {
  if (const auto* remote = std::get_if<RemoteRelation>(&relation)) {
    source = &sdb::catalog::SourceKindOf(*remote->server);
  }
  positions.reserve(columns.size());
  rows.reserve(columns.size());
  for (uint32_t i = 0; i < columns.size(); ++i) {
    positions.emplace(names.bound[i], i);
    if (columns[i].in_row != RelationColumn::kNotInRow) {
      rows.push_back(i);
      has_stored_generated |= IsGenerated(i);
    }
  }
  if (!seen.complete) {
    listed.append_range(
      std::views::iota(uint32_t{0}, static_cast<uint32_t>(columns.size())));
    return;
  }
  listed.reserve(seen.columns.size());
  for (const auto& column : seen.columns) {
    if (const auto position = Find(column.name)) {
      listed.push_back(*position);
    }
  }
}

std::optional<uint32_t> WriteTarget::Find(std::string_view column) const {
  if (const auto position = positions.find(column);
      position != positions.end()) {
    return position->second;
  }
  const auto match = FindName(names.bound, column);
  if (match.is_ambiguous) {
    ThrowAmbiguousName(column);
  }
  return match ? std::optional{static_cast<uint32_t>(match.position)}
               : std::nullopt;
}

const TableDefinition* WriteTarget::Definition() const {
  const auto* local = std::get_if<LocalRelation>(&relation);
  return local ? &local->object->As<TableDefinition>() : nullptr;
}

bool WriteTarget::HasUnknownDefault(uint32_t column) const {
  if (!ServerFills()) {
    return false;
  }
  const auto& described =
    std::get<RemoteRelation>(relation).object->columns[column];
  return described.hidden_default || described.generated;
}

uint32_t WriteTarget::Get(std::string_view column) const {
  if (const auto position = Find(column)) {
    return *position;
  }
  const auto written = absl::AsciiStrToLower(column);
  std::string_view nearest;
  double best = 0;
  for (const auto& known : names.bound) {
    if (known.StartsWith(kHiddenColumn)) {
      continue;
    }
    const auto similarity = irs::JaroSimilarity(
      irs::JaroMetric::JaroWinkler, irs::TextUnit::Character,
      absl::AsciiStrToLower(known.GetIdentifierName()), written, best);
    if (similarity > best) {
      best = similarity;
      nearest = known;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                  ERR_MSG("column \"", column, "\" of relation \"", name,
                          "\" does not exist"),
                  ERR_HINT(nearest.empty() ? std::string{}
                                           : absl::StrCat("Did you mean \"",
                                                          nearest, "\"?")));
}

void WriteTarget::RefuseInsert(uint32_t column) const {
  const std::string_view generated = columns[column].name;
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_GENERATED_ALWAYS),
    ERR_MSG("cannot insert a non-DEFAULT value into column \"", generated,
            "\""),
    ERR_DETAIL("Column \"", generated, "\" is a generated column."));
}

bool WriteTarget::KeepsOwnValue(uint32_t column,
                                InsertOverriding overriding) const {
  using enum sdb::catalog::Column::Identity;
  const auto& known = columns[column];
  if (source || known.identity == None) {
    return false;
  }
  if (known.identity == Always && overriding == InsertOverriding::NONE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_GENERATED_ALWAYS),
      ERR_MSG("cannot insert a non-DEFAULT value into column \"", known.name,
              "\""),
      ERR_DETAIL("Column \"", known.name,
                 "\" is an identity column defined as GENERATED ALWAYS."),
      ERR_HINT("Use OVERRIDING SYSTEM VALUE to override."));
  }
  return overriding == InsertOverriding::USER_VALUE;
}

void WriteTarget::RefuseValues(size_t expected, size_t given) const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("table \"", name, "\" has ", expected,
                          " columns but ", given, " values were supplied"));
}

void WriteTarget::RequireStoredColumn() const {
  if (rows.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cannot insert into table \"", name, "\" with no ",
                            columns.empty() ? "columns" : "stored columns"));
  }
}

std::vector<uint32_t> WriteTarget::Writable() const {
  return listed | std::views::filter([&](uint32_t column) {
           return !columns[column].generated;
         }) |
         std::ranges::to<std::vector>();
}

std::vector<ColumnIndex> WriteTarget::RowColumns() const {
  return {rows.begin(), rows.end()};
}

bool WriteTarget::KeepsGivenType(uint32_t column) const {
  return source && source->fill &&
         columns[column].type->id() == LogicalTypeId::STRUCT;
}

size_t AssignedValues::Add(const WriteTarget& target, uint32_t column,
                           std::unique_ptr<Expression> value) {
  const auto position = projected.size();
  columns.emplace_back(target.columns[column].in_row);
  positions.push_back(position);
  values.push_back(std::make_unique<BoundColumnRefExpression>(
    value->GetReturnType(),
    ColumnBinding{projection, ProjectionIndex(position)}));
  projected.push_back(std::move(value));
  return position;
}

void CheckWritable(std::string_view verb, const Relation& relation) {
  using sdb::catalog::Kind;
  const auto kind = sdb::connector::KindOf(relation);
  const auto name = sdb::connector::NameOf(relation);
  switch (kind) {
    case Kind::View:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                      ERR_MSG("cannot ", verb, " view \"", name, "\""));
    case Kind::Sequence:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("cannot change sequence \"", name, "\""));
    case Kind::Index:
    case Kind::Type:
      sdb::catalog::ThrowCannotOpen(name, kind);
    default:
      return;
  }
}

WriteTarget Binder::TargetOf(const BoundStatement& scan,
                             const TableRef& written, std::string_view verb) {
  const auto& binding = *bind_context.GetBinding(scan.plan->GetRootIndex());
  CheckWritable(verb, *binding.GetRelation());
  const auto& table = downCast<TableBinding>(binding);
  const SeenRelation nothing;
  WriteTarget target{
    *table.relation,
    table.columns,
    table.GetNames(),
    written.alias.empty() ? table.GetBindingAlias()
                          : QualifiedName{written.alias},
    written.type == TableReferenceType::BASE_TABLE
      ? downCast<BaseTableRef>(written).seen
      : nothing,
    table.node,
  };
  target.checks = NewRelationChecks();
  NoteWrite(target.relation);
  return target;
}

void Binder::NoteWrite(const Relation& relation) {
  auto& properties = GetStatementProperties();
  if (const auto* remote = std::get_if<RemoteRelation>(&relation)) {
    if (!remote->object->location.empty()) {
      AllowLocation(remote->object->location);
    }
    properties.Writes(remote->server->header.oid);
  } else if (const auto* local = std::get_if<LocalRelation>(&relation)) {
    const auto oid = local->object->header.oid;
    if (auto* uses = sdb::ConnectionContext::Get(context).Uses()) {
      uses->NoteList(View(), oid, sdb::catalog::Kind::Trigger);
      uses->NoteList(View(), oid, sdb::catalog::Kind::Index);
    }
    if (!sdb::catalog::IsSession(oid)) {
      properties.Writes(0);
    }
  }
}

void Binder::NoteWritten(const WriteTarget& target,
                         std::span<const uint32_t> columns,
                         std::span<const Identifier> written) {
  auto recorder = GetRecorder();
  if (!recorder || target.node == 0) {
    return;
  }
  for (const auto column : columns) {
    recorder->Read(target.node, column);
  }
  for (size_t i = 0; i < written.size(); ++i) {
    recorder->NameInList(target.node, written[i],
                         target.names.bound[columns[i]]);
  }
}

std::unique_ptr<Expression> Binder::ReadColumn(const LogicalGet& get,
                                               column_t column) {
  auto& table =
    downCast<TableBinding>(*bind_context.GetBinding(get.table_index));
  const auto virtual_column = table.virtual_columns.find(column);
  const bool is_virtual = virtual_column != table.virtual_columns.end();
  return std::make_unique<BoundColumnRefExpression>(
    is_virtual ? virtual_column->second.name
               : table.GetColumnDisplayNames()[column],
    is_virtual ? virtual_column->second.type : table.GivenType(column),
    table.GetColumnBinding(column));
}

void Binder::BindRowId(const LogicalGet& get,
                       std::vector<std::unique_ptr<Expression>>& expressions) {
  for (const auto column : sdb::connector::RowAddressOf(*get.relation)) {
    expressions.push_back(ReadColumn(get, column));
  }
}

std::vector<idx_t> Binder::BindOldRow(
  const WriteTarget& target, const LogicalGet& get,
  std::vector<std::unique_ptr<Expression>>& expressions) {
  std::vector<idx_t> positions;
  positions.reserve(target.rows.size());
  for (const auto column : target.rows) {
    positions.push_back(expressions.size());
    expressions.push_back(ReadColumn(get, column));
  }
  return positions;
}

std::unique_ptr<Expression> Binder::BindDefault(const Relation& relation,
                                                uint32_t column) {
  if (const auto* remote = std::get_if<RemoteRelation>(&relation)) {
    const auto& source = sdb::catalog::SourceKindOf(*remote->server);
    return source.fill ? source.fill(context, *remote->object, column, nullptr)
                       : nullptr;
  }
  const auto* local = std::get_if<LocalRelation>(&relation);
  if (!local) {
    return nullptr;
  }
  const auto& table = *local->object;
  const auto& definition = table.As<TableDefinition>().columns[column];
  const auto stored = FindDefault(View(), table, definition.type,
                                  definition.content == Column::Content::Default
                                    ? definition.value.get()
                                    : nullptr);
  return stored.value
           ? BindDefault(*stored.holder, *stored.value, definition.type)
           : nullptr;
}

std::unique_ptr<Expression> Binder::BindDefault(const Object& holder,
                                                const ParsedExpression& value,
                                                const LogicalType& type) {
  auto expression = value.Copy();
  const auto binder = CreateBinder(context, this);
  binder->Enter(RunsIn(*binder, View().PlaceOf(holder)));
  ConstantBinder constant{*binder, context, "DEFAULT value",
                          ERRCODE_FEATURE_NOT_SUPPORTED};
  constant.target_type = type;
  return InBody(holder, [&] { return constant.Bind(expression); });
}

std::unique_ptr<ParsedExpression> Binder::DefaultOf(const WriteTarget& target,
                                                    uint32_t column) {
  if (target.source) {
    const auto& described =
      std::get<RemoteRelation>(target.relation).object->columns[column];
    if (!described.hidden_default && !described.default_text.empty()) {
      return Parser::GetBuiltinParser().ParseSingleExpression(
        described.default_text);
    }
  } else if (auto value = BindDefault(target.relation, column)) {
    return KeepBound(std::move(value));
  }
  return ConstantExpression::FromValue(Value{*target.columns[column].type});
}

std::unique_ptr<Expression> Binder::BindValue(
  const WriteTarget& target, uint32_t column,
  std::unique_ptr<Expression> given) {
  if (target.source && target.source->fill) {
    return target.source->fill(
      context, *std::get<RemoteRelation>(target.relation).object, column,
      std::move(given));
  }
  const auto& type = *target.columns[column].type;
  if (given) {
    CastToResolvedType(*this, given, type);
    return given;
  }
  auto value = BindDefault(target.relation, column);
  return value ? std::move(value)
               : std::make_unique<BoundConstantExpression>(Value{type});
}

void Binder::BindGeneratedColumns(
  const WriteTarget& target, TableIndex row_index,
  std::vector<std::unique_ptr<Expression>>& row) {
  if (!target.has_stored_generated) {
    return;
  }
  GeneratedValues generated{*this, target};
  const auto compute = [&](this const auto& self, uint32_t column) -> void {
    auto& value = row[target.columns[column].in_row];
    if (value) {
      return;
    }
    value = generated.Of(column, [&](uint32_t used) {
      self(used);
      const auto position = target.columns[used].in_row;
      const auto& known = *row[position];
      return IsEvaluatedOnce(known)
               ? std::make_unique<BoundColumnRefExpression>(
                   known.GetReturnType(),
                   ColumnBinding{row_index, ProjectionIndex(position)})
               : known.Copy();
    });
  };
  for (const auto column : target.rows) {
    if (target.IsStoredGenerated(column)) {
      compute(column);
    }
  }
}

void Binder::BindGeneratedColumns(const WriteTarget& target,
                                  const LogicalGet& get,
                                  AssignedValues& assigned) {
  if (!target.has_stored_generated) {
    return;
  }
  const auto& definition = *target.Definition();
  enum class Change : uint8_t {
    Unknown,
    No,
    Yes,
  };
  std::vector<Change> changes(target.columns.size(), Change::Unknown);
  std::vector<optional_idx> positions(target.columns.size());
  for (size_t i = 0; i < assigned.columns.size(); ++i) {
    const auto column = target.rows[assigned.columns[i].index];
    changes[column] = Change::Yes;
    positions[column] = assigned.positions[i];
  }
  const auto is_changed = [&](this const auto& self, uint32_t column) -> bool {
    auto& change = changes[column];
    if (change == Change::Unknown) {
      const auto& known = definition.columns[column];
      const bool changed =
        known.IsGenerated() &&
        absl::c_any_of(sdb::catalog::UsesOf(*known.value),
                       [&](sdb::catalog::Oid oid) {
                         const auto* used = ColumnOf(definition, oid);
                         return used && self(static_cast<uint32_t>(
                                          used - definition.columns.data()));
                       });
      change = changed ? Change::Yes : Change::No;
    }
    return change == Change::Yes;
  };

  GeneratedValues generated{*this, target};
  const auto compute = [&](this const auto& self, uint32_t column) -> size_t {
    auto& position = positions[column];
    if (position.IsValid()) {
      return position.GetIndex();
    }
    auto value =
      generated.Of(column, [&](uint32_t used) -> std::unique_ptr<Expression> {
        if (!is_changed(used)) {
          return ReadColumn(get, used);
        }
        const ProjectionIndex place{self(used)};
        const auto& known = *assigned.projected[place];
        return IsEvaluatedOnce(known)
                 ? std::make_unique<BoundColumnRefExpression>(
                     known.GetReturnType(),
                     ColumnBinding{assigned.projection, place})
                 : known.Copy();
      });
    position = assigned.Add(target, column, std::move(value));
    return position.GetIndex();
  };
  for (const auto column : target.rows) {
    if (target.IsStoredGenerated(column) && is_changed(column)) {
      compute(column);
    }
  }
}

std::vector<std::unique_ptr<Expression>> TakeShared(
  TableIndex row, TableIndex below,
  std::span<std::unique_ptr<Expression>> values) {
  irs::containers::FlatHashMap<idx_t, idx_t> places;
  for (const auto& expression : values) {
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      *expression, [&](const BoundColumnRefExpression& reference) {
        if (reference.Binding().table_index == row) {
          places.try_emplace(reference.Binding().column_index.GetIndex(),
                             places.size());
        }
      });
  }
  std::vector<std::unique_ptr<Expression>> first(places.size());
  if (places.empty()) {
    return first;
  }
  const auto reference_to = [&](idx_t place, const LogicalType& type) {
    return std::make_unique<BoundColumnRefExpression>(
      type, ColumnBinding{below, ProjectionIndex(place)});
  };
  for (const auto& [position, place] : places) {
    auto& value = values[position];
    auto reference = reference_to(place, value->GetReturnType());
    reference->SetAlias(value->GetAlias());
    first[place] = std::exchange(value, std::move(reference));
  }
  column_binding_map_t<idx_t> passed;
  for (auto& expression : values) {
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      expression, [&](BoundColumnRefExpression& reference,
                      std::unique_ptr<Expression>& used) {
        const auto& column = reference.Binding();
        if (column.table_index == below || reference.Depth() > 0) {
          return;
        }
        if (column.table_index == row) {
          used = reference_to(places.at(column.column_index.GetIndex()),
                              reference.GetReturnType());
          return;
        }
        const auto [known, is_new] = passed.try_emplace(column, first.size());
        if (is_new) {
          first.push_back(reference.Copy());
        }
        used = reference_to(known->second, reference.GetReturnType());
      });
  }
  return first;
}

void Binder::EvaluateOnce(LogicalProjection& projection) {
  const auto below = GenerateTableIndex();
  auto shared =
    TakeShared(projection.table_index, below, projection.expressions);
  if (shared.empty()) {
    return;
  }
  auto values = std::make_unique<LogicalProjection>(below, std::move(shared));
  values->AddChild(std::move(projection.children[0]));
  projection.children[0] = std::move(values);
}

std::unique_ptr<TableBinding> Binder::WrittenRows(
  const QueryNode& node, const WriteTarget& target, TableIndex index,
  std::vector<ColumnIndex>& columns, RowVersion version) {
  const bool for_triggers = global_binder_state->trigger_bases.contains(&node);
  const bool can_be_deleted = version == RowVersion::WrittenUnlessDeleted;
  auto rows = std::make_unique<TableBinding>(
    target.alias, TypesOf(target.columns),
    for_triggers ? NamesOfNow(target.columns) : target.names, index, columns,
    target.relation, target.columns, VirtualReturned(node, target, version),
    can_be_deleted ? std::vector<column_t>{VIRTUAL_COLUMN_START}
                   : sdb::connector::RowIdOf(target.relation));
  if (can_be_deleted || version == RowVersion::Missing) {
    rows->SetNullExtended();
  }
  if (!for_triggers) {
    rows->node = target.node;
    rows->checks = ReadChecks(target.relation, target.checks);
  }
  return rows;
}

namespace {

RowVersion OldRowOf(QueryNodeType statement) {
  switch (statement) {
    case QueryNodeType::DELETE_QUERY_NODE:
      return RowVersion::Written;
    case QueryNodeType::INSERT_QUERY_NODE:
      return RowVersion::Missing;
    default:
      return RowVersion::Scanned;
  }
}

RowVersion NewRowOf(const ReturnedRows& rows) {
  const bool is_upsert = rows.scan && !rows.joined;
  switch (rows.node.type) {
    case QueryNodeType::DELETE_QUERY_NODE:
      return RowVersion::Missing;
    case QueryNodeType::MERGE_QUERY_NODE:
      return is_upsert ? RowVersion::Written : RowVersion::WrittenUnlessDeleted;
    default:
      return RowVersion::Written;
  }
}

std::unique_ptr<Expression> UnlessDeleted(std::unique_ptr<Expression> action,
                                          std::unique_ptr<Expression> value) {
  const auto type = value->GetReturnType();
  auto deleted = BoundComparisonExpression::Create(
    ExpressionType::COMPARE_EQUAL, std::move(action),
    std::make_unique<BoundConstantExpression>(Value{"DELETE"}));
  return std::make_unique<BoundCaseExpression>(
    std::move(deleted), std::make_unique<BoundConstantExpression>(Value{type}),
    std::move(value));
}

}  // namespace

BoundStatement Binder::BindReturning(ReturningClause returning,
                                     const ReturnedRows& returned) {
  const auto binder = CreateBinder(context, this);
  auto& scope = binder->bind_context;
  const auto rows_of = [&](TableIndex index, std::vector<ColumnIndex>& columns,
                           RowVersion version) {
    return WrittenRows(returned.node, returned.target, index, columns, version);
  };
  auto rows = rows_of(returned.index, returned.columns, RowVersion::Written);
  auto& written = *rows;
  std::unique_ptr<Binding> scanned;
  if (returned.joined) {
    scanned =
      bind_context.ReadWritten(returned.scan->table_index, std::move(rows));
    scope.AddContext(std::move(bind_context));
  } else {
    scope.AddBinding(std::move(rows));
    if (returned.scan) {
      scanned = bind_context.Take(returned.scan->table_index);
    }
  }
  const auto missing = GenerateTableIndex();
  const auto kept = GenerateTableIndex();
  std::vector<ColumnIndex> missing_columns;
  std::vector<ColumnIndex> kept_columns;
  const auto add = [&](const Identifier& given, std::string_view usual,
                       RowVersion row) {
    const Identifier name = given.empty() ? Identifier{usual} : given;
    if (scope.KnowsTable(QualifiedName{name})) {
      if (!given.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_ALIAS),
                        ERR_MSG("table name \"", name.GetIdentifierName(),
                                "\" specified more than once"));
      }
      return;
    }
    switch (row) {
      using enum RowVersion;
      case Written:
        scope.AddRowVersion(name,
                            rows_of(returned.index, returned.columns, row));
        break;
      case Scanned:
        if (scanned) {
          scope.AddRowVersion(name, std::move(scanned));
        }
        break;
      case WrittenUnlessDeleted:
        scope.AddRowVersion(name, rows_of(kept, kept_columns, row));
        break;
      case Missing:
        scope.AddRowVersion(name, rows_of(missing, missing_columns, row));
        break;
    }
  };
  add(returning.names.old_row, "old", OldRowOf(returned.node.type));
  add(returning.names.new_row, "new", NewRowOf(returned));
  std::vector<std::unique_ptr<ParsedExpression>> items;
  BoundStatement result;
  binder->ExpandStarExpressions(returning.list, items, result.sources);
  if (items.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("RETURNING list is empty!"));
  }
  ReturningBinder values_binder{*binder, context, written};
  std::vector<std::unique_ptr<Expression>> values;
  values.reserve(items.size());
  result.names.reserve(items.size());
  result.types.reserve(items.size());
  for (size_t i = 0; i < items.size(); ++i) {
    const bool from_star =
      !result.sources.empty() && !result.sources[i].name.empty();
    auto& name = result.names.emplace_back(items[i]->GetColumnName());
    ExpressionBinder::QualifyColumnNames(*binder, items[i]);
    name = from_star
             ? result.sources[i].name
             : binder->bind_context.ShownName(*items[i], std::move(name));
    LogicalType type;
    values.push_back(values_binder.Bind(items[i], &type));
    result.types.push_back(std::move(type));
  }
  const auto reads_other_rows = [&](const CorrelatedColumnInfo& column) {
    return column.depth == 1 && column.binding.table_index != returned.index;
  };
  for (auto& value : values) {
    ExpressionIterator::VisitExpression<BoundSubqueryExpression>(
      *value, [&](const BoundSubqueryExpression& subquery) {
        if (absl::c_any_of(subquery.GetBinder()->correlated_columns,
                           reads_other_rows)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("a subquery in RETURNING can read the returned row, but no "
                    "column of a joined table or of the other version of the "
                    "row"));
        }
      });
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      value, [&](BoundColumnRefExpression& reference,
                 std::unique_ptr<Expression>& used) {
        const auto& type = reference.GetReturnType();
        const auto& [table, column] = reference.Binding();
        if (table == missing) {
          used = std::make_unique<BoundConstantExpression>(Value{type});
        } else if (table == kept) {
          auto& columns = returned.columns;
          const auto& wanted = kept_columns[column];
          auto place = absl::c_find(columns, wanted);
          if (place == columns.end()) {
            place = columns.insert(place, wanted);
          }
          const ProjectionIndex position(place - columns.begin());
          used =
            UnlessDeleted(std::make_unique<BoundColumnRefExpression>(
                            LogicalType::VARCHAR,
                            written.GetColumnBinding(VIRTUAL_COLUMN_START)),
                          std::make_unique<BoundColumnRefExpression>(
                            type, ColumnBinding{returned.index, position}));
        }
      });
  }
  result.plan = std::make_unique<LogicalProjection>(GenerateTableIndex(),
                                                    std::move(values));

  auto& properties = GetStatementProperties();
  properties.result_eagerness = ResultEagerness::FORCED;
  properties.return_type = StatementReturnType::QUERY_RESULT;
  return result;
}

void Binder::ReturnFrom(std::unique_ptr<LogicalOperator> write,
                        BoundStatement& result) {
  for (auto& value : result.plan->expressions) {
    PlanSubqueries(value, write);
  }
  result.plan->AddChild(std::move(write));
}

std::vector<std::unique_ptr<Expression>> Binder::PassColumns(
  LogicalWrite& write, BoundStatement& result) {
  std::vector<std::unique_ptr<Expression>> passed;
  const auto first = write.GetColumnBindings().size();
  column_binding_map_t<idx_t> places;
  for (auto& value : result.plan->expressions) {
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      value,
      [&](BoundColumnRefExpression& reference, std::unique_ptr<Expression>&) {
        const auto column = reference.Binding();
        if (column.table_index == write.table_index || reference.Depth() > 0) {
          return;
        }
        const auto [place, is_new] = places.try_emplace(column, passed.size());
        if (is_new) {
          write.passed.push_back(reference.GetReturnType());
          passed.push_back(reference.Copy());
        }
        reference.BindingMutable() = {write.table_index,
                                      ProjectionIndex(first + place->second)};
      });
  }
  return passed;
}

void Binder::ReturnHidden(BoundStatement& result, std::string_view name,
                          const LogicalType& type, ColumnBinding column) {
  result.plan->expressions.push_back(
    std::make_unique<BoundColumnRefExpression>(Identifier{name}, type, column));
  result.sources.resize(result.names.size());
  result.sources.push_back({
    .name = name,
    .key = absl::StrCat(kHiddenColumn, name),
  });
  result.names.emplace_back(name);
  result.types.push_back(type);
}

void Binder::ReturnVirtual(const QueryNode& node, const WriteTarget& target,
                           TableIndex index, std::vector<ColumnIndex>& returned,
                           BoundStatement& result) {
  const auto& bases = global_binder_state->trigger_bases;
  const auto base = bases.find(&node);
  if (base == bases.end()) {
    return;
  }
  const auto columns = VirtualReturned(node, target, RowVersion::Written);
  for (const auto id : base->second.virtual_columns) {
    const auto& column = columns.at(id);
    ReturnHidden(result, column.name, column.type,
                 {index, ProjectionIndex(returned.size())});
    returned.emplace_back(id);
  }
}

BoundStatement Binder::CountOf(std::unique_ptr<LogicalOperator> write) {
  auto& properties = GetStatementProperties();
  properties.result_eagerness = ResultEagerness::FORCED;
  if (!IsInsideSubquery()) {
    properties.return_type = StatementReturnType::CHANGED_ROWS;
  }
  return {
    .plan = std::move(write),
    .types = {LogicalType::BIGINT},
    .names = {"Count"},
  };
}

TableBinding& Binder::AddRows(const Object& relation,
                              std::vector<ColumnIndex>& read) {
  const LocalRelation local{
    .version = &View().VersionOf(relation.header.oid),
    .object = &relation,
  };
  auto columns = sdb::connector::ColumnsOf(context, local);
  return downCast<TableBinding>(
    bind_context.AddBinding(std::make_unique<TableBinding>(
      QualifiedName{relation.header.name}, TypesOf(columns),
      NamesOfNow(columns), GenerateTableIndex(), read, local,
      std::move(columns), sdb::connector::VirtualColumnsOf(local),
      sdb::connector::RowIdOf(local))));
}

}  // namespace duckdb
