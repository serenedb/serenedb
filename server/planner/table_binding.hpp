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

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/column_index.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/table_column.hpp"
#include "server/parser/marked_name.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/planner/bound_statement.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/relation/column.hpp"

namespace duckdb {

class ColumnRefExpression;
class LambdaRefExpression;
struct ColumnBinding;
struct CommonTableExpressionInfo;

enum class BindingType : uint8_t {
  BASE,
  TABLE,
  VIEW,
  DUMMY,
  CTE,
};

struct RelationChecks {
  optional_ptr<const sdb::catalog::RoleAccess> role;
  idx_t reference = 0;
};

struct ColumnNames {
  const std::vector<Identifier>& Shown() const {
    return shown.empty() ? bound : shown;
  }
  Identifier RenameFirst(const Identifier& name) {
    if (!shown.empty()) {
      shown.front() = name;
    }
    return std::exchange(bound.front(), name);
  }

  std::vector<Identifier> bound;
  std::vector<Identifier> shown;
};

struct GivenColumn {
  column_t place = 0;
  LogicalType type;
};

struct RenamedColumn {
  column_t column = 0;
  Identifier name;
};

struct SoughtColumn {
  const Identifier& name;
  sdb::catalog::Oid oid = 0;
  bool by_caller = false;
};

struct Binding {
  Binding(BindingType binding_type, QualifiedName alias,
          std::vector<LogicalType> types, ColumnNames names, TableIndex index);
  virtual ~Binding() = default;

  bool TryGetBindingIndex(const Identifier& column_name,
                          column_t& column_index) const;
  column_t GetBindingIndex(const Identifier& column_name) const;
  bool HasMatchingBinding(const Identifier& column_name) const {
    return name_index.Contains(column_name);
  }
  const Identifier* NameOf(const SoughtColumn& sought) const;
  NameMatch OtherSpelling(const SoughtColumn& sought) const;
  void AddColumnAlias(const Identifier& column_alias, column_t column_index);

  virtual irs::pg::SqlErrorData ColumnNotFoundError(
    const Identifier& column_name) const;
  virtual BindResult Bind(ColumnRefExpression& colref, idx_t depth);
  virtual const sdb::catalog::Relation* GetRelation() const { return nullptr; }
  virtual ColumnSource SourceOf(column_t column) const;
  ColumnSource PassOn(idx_t column, bool with_source) const;

  const Identifier& GetAlias() const { return alias.name; }
  const QualifiedName& GetBindingAlias() const { return alias; }
  const QualifiedName& KnownAs() const {
    return function.empty() ? alias : function;
  }
  BindingType GetBindingType() const { return binding_type; }
  TableIndex GetIndex() const { return index; }
  const std::vector<LogicalType>& GetColumnTypes() const { return types; }
  const ColumnNames& GetNames() const { return names; }
  const std::vector<Identifier>& GetColumnNames() const { return names.bound; }
  const std::vector<Identifier>& GetColumnDisplayNames() const {
    return names.Shown();
  }
  idx_t GetColumnCount() const { return names.bound.size(); }
  bool IsHidden(idx_t column) const {
    return names.bound[column].StartsWith(kHiddenColumn);
  }
  column_t PlaceOf(column_t column) const {
    return given.empty() ? column : given[column].place;
  }
  const LogicalType& GivenType(column_t column) const {
    return given.empty() ? types[column] : given[column].type;
  }
  bool IsRepeated(idx_t column) const;
  std::string NameInTree(idx_t column) const;
  std::string WrittenName(idx_t column) const;
  void SetColumnType(idx_t column, LogicalType type) {
    types[column] = std::move(type);
  }
  void SetNullExtended() { null_extended = true; }
  bool IsNullExtended() const { return null_extended; }
  void Initialize();
  void SetBoundColumnAlias(ColumnRefExpression& colref, column_t column) const;

  BindingType binding_type;
  bool null_extended = false;
  bool row_is_value = false;
  bool row_follows = false;
  uint32_t node = 0;
  TableIndex index;
  QualifiedName alias;
  QualifiedName function;
  std::vector<LogicalType> types;
  ColumnNames names;
  NameIndex name_index;
  std::vector<GivenColumn> given;
  std::vector<RenamedColumn> renamed;
  std::vector<ColumnSource> sources;
  RelationChecks checks;
};

struct ViewBinding final : public Binding {
  static constexpr auto TYPE = BindingType::VIEW;

  ViewBinding(QualifiedName alias, std::vector<LogicalType> types,
              ColumnNames names, TableIndex index,
              sdb::catalog::Relation relation,
              std::vector<sdb::catalog::Oid> oids)
    : Binding{TYPE, std::move(alias), std::move(types), std::move(names),
              index},
      relation{std::move(relation)},
      oids{std::move(oids)} {}

  const sdb::catalog::Relation* GetRelation() const final { return &relation; }
  ColumnSource SourceOf(column_t column) const final;

  sdb::catalog::Relation relation;
  std::vector<sdb::catalog::Oid> oids;
};

bool IsSystemColumn(column_t id);

struct TableBinding final : public Binding {
  static constexpr auto TYPE = BindingType::TABLE;

  TableBinding(QualifiedName alias, std::vector<LogicalType> types,
               ColumnNames names, TableIndex index,
               std::vector<ColumnIndex>& bound_column_ids,
               std::optional<sdb::catalog::Relation> relation,
               std::vector<sdb::connector::RelationColumn> columns,
               virtual_column_map_t virtual_columns,
               std::vector<column_t> row_id_columns);

  std::unique_ptr<ParsedExpression> ExpandGeneratedColumn(
    column_t column_index) const;
  void PointToColumns(std::unique_ptr<ParsedExpression>& expression) const;
  ColumnBinding GetColumnBinding(column_t column_index);
  bool IsVirtualGenerated(column_t column) const {
    return column < columns.size() && columns[column].generated &&
           columns[column].in_row == sdb::connector::RelationColumn::kNotInRow;
  }

  BindResult Bind(ColumnRefExpression& colref, idx_t depth) final;
  void SetExists(std::unique_ptr<Expression> condition);
  irs::pg::SqlErrorData ColumnNotFoundError(
    const Identifier& column_name) const final;
  const sdb::catalog::Relation* GetRelation() const final {
    return relation ? &*relation : nullptr;
  }
  ColumnSource SourceOf(column_t column) const final;
  optional_idx RowIdColumn() const;

  std::vector<ColumnIndex>& bound_column_ids;
  std::optional<sdb::catalog::Relation> relation;
  std::vector<sdb::connector::RelationColumn> columns;
  virtual_column_map_t virtual_columns;
  std::vector<column_t> row_id_columns;

 private:
  BindResult BindColumn(ColumnRefExpression& colref, idx_t depth);
  idx_t FindBoundColumn(column_t column_index);

  irs::containers::FlatHashMap<column_t, idx_t> bound_positions;
  std::unique_ptr<Expression> exists;
  const ColumnIndex* indexed_ids = nullptr;
  idx_t indexed_count = 0;
};

std::unique_ptr<ParsedExpression> SharedGeneratedExpression(
  const sdb::catalog::TableDefinition& table,
  const sdb::catalog::Column& column);

void CheckWritable(std::string_view verb,
                   const sdb::catalog::Relation& relation);

struct DummyBinding final : public Binding {
  static constexpr auto TYPE = BindingType::DUMMY;
  static constexpr std::string_view DUMMY_NAME = "0_macro_parameters";
  static constexpr std::string_view VALUES_NAME = "0_macro_values_";

  DummyBinding(std::vector<LogicalType> types, std::vector<Identifier> names,
               std::string_view dummy_name);

  BindResult Bind(ColumnRefExpression& col_ref, idx_t depth) final;
  BindResult Bind(LambdaRefExpression& lambda_ref, idx_t depth);

  const Identifier* FindParameter(const Identifier& name) const;
  const Identifier* FindParameter(const ColumnRefExpression& written,
                                  size_t part) const {
    return FindParameter(written.ColumnNames()[part]);
  }
  bool IsQualifier(const ColumnRefExpression& written) const;
  std::unique_ptr<ParsedExpression> ParamToArg(ColumnRefExpression& col_ref);

  std::vector<std::unique_ptr<ParsedExpression>>* arguments = nullptr;
  Identifier dummy_name;
  sdb::catalog::Oid function = 0;
};

enum class CTEType : uint8_t {
  CAN_BE_REFERENCED,
  CANNOT_BE_REFERENCED,
  OUTSIDE_RECURSIVE_TERM,
};
struct CTEBinding;

struct CTEBindState {
  CTEBindState(Binder& parent_binder, CommonTableExpressionInfo& cte);

  bool IsBound() const { return !!query_binder; }
  void Bind(CTEBinding& binding);

  Binder& parent_binder;
  CommonTableExpressionInfo& cte;
  idx_t active_binder_count;
  std::shared_ptr<Binder> query_binder;
  BoundStatement query;
  ColumnNames names;
  std::vector<LogicalType> types;
};

struct CTEBinding final : public Binding {
  static constexpr auto TYPE = BindingType::CTE;

  CTEBinding(QualifiedName alias, std::vector<LogicalType> types,
             ColumnNames names, TableIndex index, CTEType type)
    : Binding{TYPE, std::move(alias), std::move(types), std::move(names),
              index},
      cte_type{type} {}
  CTEBinding(QualifiedName alias, std::shared_ptr<CTEBindState> bind_state,
             TableIndex index)
    : Binding{TYPE, std::move(alias), {}, {}, index},
      cte_type{CTEType::CAN_BE_REFERENCED},
      bind_state{std::move(bind_state)} {}

  bool CanBeReferenced() const {
    return cte_type == CTEType::CAN_BE_REFERENCED;
  }
  bool IsOutsideRecursiveTerm() const {
    return cte_type == CTEType::OUTSIDE_RECURSIVE_TERM;
  }
  bool IsReferenced() const { return reference_count > 0; }
  void Reference();

  bool trigger_generated = false;

 private:
  CTEType cte_type;
  idx_t reference_count = 0;
  std::shared_ptr<CTEBindState> bind_state;
};

}  // namespace duckdb
