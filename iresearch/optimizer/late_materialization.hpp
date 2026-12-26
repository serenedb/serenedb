////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/table_column.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/optimizer/remove_unused_columns.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

class LogicalOperator;
class LogicalGet;
class LogicalLimit;
class Optimizer;

//! Transform
class LateMaterialization : public BaseColumnPruner {
 public:
  explicit LateMaterialization(Optimizer& optimizer);

  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);

 private:
  bool TryLateMaterialization(std::unique_ptr<LogicalOperator>& op,
                              idx_t row_count, bool semi_join,
                              bool unfiltered_lookup);
  bool SupportsLookup(LogicalGet& get, TableFunctionLookupInfo& info);
  bool TryLookupJoin(std::unique_ptr<LogicalOperator>& op, LogicalGet& get,
                     const std::vector<std::reference_wrapper<LogicalOperator>>&
                       source_operators,
                     const column_binding_set_t& required_columns,
                     const TableFunctionLookupInfo& info);
  void LoadRowIdColumns(LogicalGet& get);
  std::vector<std::unique_ptr<Expression>> ConstructFinalProjection(
    LogicalGet& lhs_get, idx_t lhs_columns,
    const std::vector<std::reference_wrapper<LogicalOperator>>&
      source_operators);

  std::unique_ptr<LogicalGet> ConstructLHS(LogicalGet& get);
  std::vector<ColumnBinding> ConstructRHS(
    std::unique_ptr<LogicalOperator>& op,
    const std::vector<ProjectionIndex>& indexes);
  std::vector<idx_t> GetOrInsertRowIds(LogicalGet& get);

  void ReplaceTopLevelTableIndex(LogicalOperator& op, TableIndex new_index);
  void ReplaceTableReferences(std::unique_ptr<Expression>& expr,
                              TableIndex new_table_index);
  std::unique_ptr<Expression> GetExpression(LogicalOperator& op,
                                            ProjectionIndex column_index);
  void ReplaceExpressionReferences(LogicalOperator& next_op,
                                   std::unique_ptr<Expression>& expr);
  bool OptimizeLargeLimit(LogicalLimit& limit, idx_t limit_val,
                          bool has_offset);

 private:
  bool lookups = true;
  Optimizer& optimizer;
  //! The max row count for which we will consider late materialization
  idx_t max_row_count;
  //! The max row count for which we will consider a lookup join
  idx_t lookup_max_row_count;
  //! The row-id column ids
  std::vector<column_t> row_id_column_ids;
  //! The row-id columns
  std::vector<TableColumn> row_id_columns;
  irs::containers::FlatHashSet<TableIndex> final_projections;
};

}  // namespace duckdb
