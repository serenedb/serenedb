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

#pragma once

#include <optional>

#include "server/catalog/definition.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/relation.hpp"
#include "server/execution/scan/row_group_order_options.hpp"
#include "server/function/table_function.hpp"
#include "server/parser/statement_type.hpp"
#include "server/parser/tableref/ordinality_request_type.hpp"
#include "server/planner/filter/set.hpp"
#include "server/planner/operator/extra_operator_info.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/tableref/at_clause.hpp"

namespace duckdb {

class DynamicTableFilterSet;
struct LogicalPlanSQLExportField;

struct FileScan {
  const sdb::catalog::RoleAccess* role = nullptr;
  sdb::catalog::SecretsOf secrets = sdb::catalog::SecretsOf::Session;
  std::vector<Identifier> names;
  StatementProperties files;
};

//! LogicalGet represents a scan operation from a data source
class LogicalGet : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_GET;

 public:
  LogicalGet(TableIndex table_index, BoundTableFunction function,
             std::unique_ptr<FunctionData> bind_data,
             std::vector<LogicalType> returned_types,
             std::vector<Identifier> returned_names,
             virtual_column_map_t virtual_columns_p = virtual_column_map_t())
    : LogicalOperator(LogicalOperatorType::LOGICAL_GET),
      table_index(table_index),
      function(std::move(function)),
      bind_data(std::move(bind_data)),
      returned_types(std::move(returned_types)),
      names(std::move(returned_names)),
      virtual_columns(std::move(virtual_columns_p)) {}

  //! Whether the source invocation requested an ordinality column
  OrdinalityType source_ordinality = OrdinalityType::WITHOUT_ORDINALITY;
  //! The scan consumed a projection whose source expression is no longer
  //! retained.
  bool has_pushed_projection = false;
  std::optional<sdb::catalog::Relation> relation;
  //! The table index in the current bind context
  TableIndex table_index;
  //! The function that is called, together with the argument types this call
  //! was bound with
  BoundTableFunction function;
  //! The bind data of the function
  std::unique_ptr<FunctionData> bind_data;
  std::unique_ptr<FileScan> file_scan;
  //! Process-local input that cannot be reconstructed from SQL parameters
  std::shared_ptr<TableFunctionInfo> bind_info;
  //! The types of ALL columns that can be returned by the table function
  std::vector<LogicalType> returned_types;
  //! The names of ALL columns that can be returned by the table function
  std::vector<Identifier> names;
  //! A mapping of column index -> type/name for all virtual columns
  virtual_column_map_t virtual_columns;
  //! Columns that are used outside the scan
  std::vector<ProjectionIndex> projection_ids;
  //! Filters pushed down for table scan
  TableFilterSet table_filters;
  //! The filters are only the known range of the other side of a join
  bool filters_implied_by_join = false;
  bool has_pending_filters = false;
  //! The set of input parameters for the table function
  std::vector<Value> parameters;
  //! The set of named input parameters for the table function
  named_argument_map_t named_parameters;
  //! The set of named input table types for the table-in table-out function
  std::vector<LogicalType> input_table_types;
  //! The set of named input table names for the table-in table-out function
  std::vector<Identifier> input_table_names;
  //! For a table-in-out function, the set of projected input columns
  std::vector<column_t> projected_input;
  idx_t estimated_rows_per_input = 1;
  //! Currently stores File Filters (as strings) applied by hive
  //! partitioning/complex filter pushdown and sample rate pushed down into the
  //! table scan Stored so the can be included in explain output
  ExtraOperatorInfo extra_info;
  //! The effective AT clause the table was looked up with, retained for SQL
  //! reconstruction
  std::unique_ptr<BoundAtClause> at_clause;
  std::shared_ptr<const sdb::catalog::RunScope> scope;
  //! Contains a reference to dynamically generated table filters (through e.g.
  //! a join up in the tree)
  std::shared_ptr<DynamicTableFilterSet> dynamic_filters;
  //! Information for WITH ORDINALITY
  optional_idx ordinality_idx;
  //! Row group order options (if set)
  std::unique_ptr<RowGroupOrderOptions> row_group_order_options;
  //! Partition indices to scan, empty means scan all
  std::vector<idx_t> scan_partition_indices;

  std::string GetName() const override;
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
  InsertionOrderPreservingMap<ExplainValue> ParamsToValue() const override;

 private:
  template<typename MAP>
  void AddScanParams(MAP& result) const;

 public:
  const sdb::catalog::TableDefinition* GetTable() const;
  //! Returns any column to query - preferably the cheapest column
  //! This is used when we are running e.g. a COUNT(*) and don't care about the
  //! contents of any columns in the table
  column_t GetAnyColumn() const;
  FieldReads GetFieldReads(const ColumnIndex& column) const;
  //! The filters in the scan as expressions over its columns
  std::vector<std::unique_ptr<Expression>> GetFilterExpressions() const;

  const LogicalType& GetColumnType(const ColumnIndex& column_index) const;
  const Identifier& GetColumnName(const ColumnIndex& column_index) const;

 public:
  void SetColumnIds(std::vector<ColumnIndex>&& column_ids) {
    this->column_ids = std::move(column_ids);
  }
  ProjectionIndex AddColumnId(column_t column_id);
  ProjectionIndex TryGetProjectionIndex(idx_t col_idx) const;
  const std::vector<ColumnIndex>& GetColumnIds() const { return column_ids; }
  std::vector<ColumnIndex>& GetMutableColumnIds() { return column_ids; }
  std::vector<ColumnBinding> GetColumnBindings() override;
  idx_t EstimateCardinality(ClientContext& context) override;
  //! Estimate cardinality from the source without using this operator's cached
  //! estimate.
  idx_t EstimateSourceCardinality(ClientContext& context);
  idx_t EstimateInOutCardinality(idx_t input_rows) const;
  bool ProjectsAllInput() const {
    return !children.empty() && !expressions.empty();
  }
  bool TryGetStorageIndex(const ColumnIndex& column_index,
                          StorageIndex& out_index) const;
  void SetScanOrder(ClientContext& context,
                    std::unique_ptr<RowGroupOrderOptions> options);
  void SetPartitionsToScan(std::vector<idx_t> partition_indices);
  bool FiltersBeforeLimit();
  bool EmitsRowsAsRead() const;

  std::vector<TableIndex> GetTableIndex() const final { return {table_index}; }
  bool SupportSerialization() const final {
    return function.verify_serialization && !bind_info;
  }

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

  const ColumnIndex& GetColumnIndex(ColumnBinding binding) const;
  const ColumnIndex& GetColumnIndex(ProjectionIndex proj_index) const {
    return GetColumnIndex(ColumnBinding(table_index, proj_index));
  }

  static optional_ptr<LogicalGet> TopNConsumer(LogicalOperator& input,
                                               idx_t order_count,
                                               const BoundLimitNode& limit,
                                               const BoundLimitNode& offset);

 protected:
  void ResolveTypes() override;

 private:
  friend class LogicalWindow;
  LogicalPlanVerificationResult<LogicalPlanSQLExportRelation> ExportSQLSource(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path,
    optional_ptr<const LogicalPlanSQLExportField> ordinality = nullptr);

 private:
  //! Bound column IDs
  std::vector<ColumnIndex> column_ids;
};

}  // namespace duckdb
