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

#pragma once

#include <absl/functional/function_ref.h>

#include <functional>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/column_index.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "server/catalog/table_column.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/qualified_name_set.hpp"
#include "server/parser/reference.hpp"
#include "server/planner/bound_statement.hpp"
#include "server/planner/relation/column.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

class Binder;
class ExpressionBinder;
class PositionalReferenceExpression;
class StarExpression;

struct UsingColumnSet {
  struct Column {
    QualifiedName table;
    Identifier name;

    bool operator==(const Column&) const = default;
  };

  Identifier name;
  Column primary;
  std::vector<Column> columns;
  bool has_name = true;
};

struct StarItem {
  const QualifiedName& table;
  const QualifiedName& known_as;
  const Identifier& column;
  const Binding* binding = nullptr;
  idx_t position = 0;
  const UsingColumnSet* merged = nullptr;
  bool is_merged = false;
};

struct StarColumn {
  std::unique_ptr<ParsedExpression> expression;
  ColumnSource source;
};

inline constexpr uint32_t kTableNameParts = 3;

struct FoundColumn {
  optional_ptr<Binding> table;
  Identifier name;
};

struct NearestTable {
  Binder* binder = nullptr;
  Binding* only = nullptr;
};

struct OutputItem {
  Binding* table = nullptr;
  UsingColumnSet* merged = nullptr;
};

class BindContext {
 public:
  explicit BindContext(Binder& binder) : binder(binder) {}

  bool Knows(const Identifier& column) const;
  bool Knows(const ColumnRefExpression& column) const;
  bool KnowsTable(const QualifiedNameView& table) const;
  FoundColumn FindColumn(const SoughtColumn& sought, QueryLocation location);
  Identifier OtherSpelling(const SoughtColumn& sought, QueryLocation location,
                           const QualifiedNameView& table = QualifiedName{});
  optional_ptr<Binding> GetMatchingBinding(const SoughtColumn& sought,
                                           QueryLocation location);
  std::vector<std::reference_wrapper<Binding>> GetMatchingBindings(
    const Identifier& column_name);
  std::vector<Identifier> GetSimilarBindings(const Identifier& column_name);

  BindResult BindColumn(ColumnRefExpression& colref, idx_t depth);
  Identifier GetColumnDisplayName(const ColumnRefExpression& colref);
  Identifier ShownName(const ParsedExpression& item, Identifier written);
  ColumnSource SourceOf(const ColumnRefExpression& column);
  std::unique_ptr<ColumnRefExpression> TryPositionToColumn(
    const PositionalReferenceExpression& ref, idx_t& count);
  std::unique_ptr<ColumnRefExpression> PositionToColumn(
    const PositionalReferenceExpression& ref);

  std::vector<StarColumn> ColumnsOfStar(const StarExpression& star);

  const std::vector<std::unique_ptr<Binding>>& GetBindingsList() const {
    return bindings_list;
  }
  const std::vector<OutputItem>& Output() const noexcept { return output; }
  std::vector<QualifiedName> GetBindingAliases() const;
  void GetTypesAndNames(std::vector<Identifier>& result_names,
                        std::vector<LogicalType>& result_types) const;

  Binding& AddBinding(std::unique_ptr<Binding> binding);
  std::unique_ptr<Binding> ReplaceByWritten(TableIndex target,
                                            std::unique_ptr<Binding> rows);
  void AddRowVersion(const Identifier& name, std::unique_ptr<Binding> row);
  void KeepOnly(TableIndex index);
  bool IsWritten(const SoughtColumn& column) const {
    return written && written->NameOf(column);
  }
  Binding& AddSubquery(TableIndex index, const Identifier& alias,
                       const std::vector<Identifier>& column_aliases,
                       BoundStatement& subquery);
  void AddGenericBinding(TableIndex index, const Identifier& alias,
                         const std::vector<Identifier>& names,
                         const std::vector<LogicalType>& types);

  optional_ptr<CTEBinding> GetCTEBinding(const QualifiedName& name,
                                         bool any_case);
  void AddCTEBinding(TableIndex index, const Identifier& name,
                     const std::vector<Identifier>& names,
                     const std::vector<LogicalType>& types,
                     CTEType cte_type = CTEType::CAN_BE_REFERENCED);
  void AddCTEBinding(std::unique_ptr<CTEBinding> binding);

  void AddUsingBinding(UsingColumnSet& set);
  void RemoveUsingBinding(UsingColumnSet& set);
  optional_ptr<UsingColumnSet> GetUsingBinding(const Identifier& column_name);
  optional_ptr<UsingColumnSet> GetUsingBinding(const Identifier& column_name,
                                               const QualifiedName& binding);
  void NoteRead(const UsingColumnSet& set);

  void AddContext(BindContext other);
  void RemoveContext(const std::vector<QualifiedName>& aliases);

  optional_ptr<Binding> GetBinding(const QualifiedNameView& table);
  optional_ptr<Binding> GetBinding(const QualifiedNameView& table,
                                   const SoughtColumn& column);
  optional_ptr<Binding> GetBinding(TableIndex index);
  NearestTable FindNearest(const QualifiedNameView& table);
  irs::pg::SqlErrorData NotFound(const QualifiedNameView& table) const;
  irs::pg::SqlErrorData NotFound(const QualifiedNameView& table,
                                 const Identifier& column) const;

  void SetPlan(LogicalOperator& plan) { plans.assign(1, &plan); }
  std::unique_ptr<ParsedExpression> PresenceOf(const Binding& table,
                                               ExpressionBinder* reader);
  static std::unique_ptr<ParsedExpression> NullWithoutRow(
    const Binding& table, std::unique_ptr<ParsedExpression> value);

 private:
  auto Meant(const QualifiedNameView& table) const;
  const QualifiedName& NameOf(const Binding& table) const;

  struct RowMark {
    TableIndex table;
    Identifier alias;
  };

  std::vector<StarColumn> ApplyLists(const StarExpression& star,
                                     std::span<const StarItem> items,
                                     std::span<const Identifier> path);
  optional_ptr<Binding> FindInScopes(
    absl::FunctionRef<optional_ptr<Binding>(BindContext&)> find);
  struct FoundTable {
    Binding* table = nullptr;
    bool is_only = true;
  };

  template<typename Matches>
  FoundTable FindTable(const Matches& matches) const;
  template<typename Matches>
  optional_ptr<Binding> GetOnlyTable(const QualifiedNameView& table,
                                     const Matches& matches) const;
  [[noreturn]] void ThrowAmbiguous(const QualifiedNameView& table) const;
  [[noreturn]] void ThrowAmbiguous(
    const Identifier& column,
    const reference_set_t<UsingColumnSet>& sets) const;

  Binder& binder;
  std::vector<std::unique_ptr<Binding>> bindings_list;
  std::vector<OutputItem> output;
  std::vector<std::unique_ptr<Binding>> row_versions;
  Binding* written = nullptr;
  InsertionOrderPreservingMap<reference_set_t<UsingColumnSet>, Identifier>
    using_columns;
  std::vector<std::unique_ptr<CTEBinding>> cte_bindings;
  std::vector<LogicalOperator*> plans;
  std::vector<RowMark> row_marks;
};

struct ShownColumns {
  void Append(const Identifier& name, const LogicalType& type);

  ColumnNames names;
  std::vector<LogicalType> types;
  std::vector<sdb::connector::RelationColumn> columns;
  std::vector<GivenColumn> given;
  std::vector<RenamedColumn> renamed;
};

std::unique_ptr<ParsedExpression> MergedColumn(const UsingColumnSet& set);
std::vector<LogicalType> TypesOf(
  std::span<const sdb::connector::RelationColumn> columns);
ColumnNames NamesOfNow(std::span<const sdb::connector::RelationColumn> columns);
ColumnNames ListedNames(const SeenRelation& seen,
                        std::span<const sdb::connector::RelationColumn> columns,
                        const virtual_column_map_t& virtual_columns);
ShownColumns ColumnsOfNow(std::vector<sdb::connector::RelationColumn> columns);
bool RowFollows(const sdb::catalog::Relation& relation);
ShownColumns ListedColumns(const SeenRelation& seen,
                           std::vector<sdb::connector::RelationColumn> columns,
                           const virtual_column_map_t& virtual_columns,
                           bool keeps_order);
Identifier OrdinalityName(std::span<const Identifier> names,
                          std::span<const Identifier> aliases);
ColumnNames NamesOf(const BoundStatement& statement);
bool MakeDistinct(std::vector<Identifier>& names);
void NameColumns(BoundStatement& statement, const ColumnNames& names);
ColumnNames AliasColumnNames(std::string_view alias, ColumnNames names,
                             std::span<const Identifier> column_aliases,
                             idx_t more_columns = 0,
                             std::string_view noun = "table");

}  // namespace duckdb
